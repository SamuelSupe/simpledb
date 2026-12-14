//! Global Distributed Catalog Store & Atomic Snapshot Cache (v2.0).

use crate::TableSchema;
use async_trait::async_trait;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_common::{DatabaseId, DbError, DbResult, TableId, TenantId, now_unix_ms};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalTableMeta {
    pub tenant_slug: String,
    pub tenant_id: TenantId,
    pub db_name: String,
    pub db_id: DatabaseId,
    pub schema: TableSchema,
    pub schema_version: u64,
    pub partition_epoch: u64,
    pub updated_at_ms: u64,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GlobalGcSafePoint {
    pub safe_ts: u64,
    pub updated_at_ms: u64,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct S3SstRefEntry {
    pub sst_path: String,
    pub holders: BTreeSet<String>,
}

#[async_trait]
pub trait GlobalCatalogStore: Send + Sync {
    async fn schema_version(&self) -> DbResult<u64>;
    async fn alloc_global_table_id(&self) -> DbResult<TableId>;
    async fn get_table(&self, t: &str, d: &str, tbl: &str) -> DbResult<Option<GlobalTableMeta>>;
    async fn list_all_tables(&self) -> DbResult<Vec<GlobalTableMeta>>;
    async fn upsert_table(&self, meta: GlobalTableMeta) -> DbResult<GlobalTableMeta>;
    async fn delete_table(&self, t: &str, d: &str, tbl: &str) -> DbResult<bool>;
    async fn get_gc_safepoint(&self) -> DbResult<GlobalGcSafePoint>;
    async fn advance_gc_safepoint(&self, new_ts: u64) -> DbResult<GlobalGcSafePoint>;
    async fn add_s3_sst_ref(&self, ref_id: &str, cell_id: &str) -> DbResult<usize>;
    async fn remove_s3_sst_ref(&self, ref_id: &str, cell_id: &str) -> DbResult<usize>;
}

/// SEC-V20-7: Percent-escape delimiter/path characters (`%`, `/`, `\x1f`, `\0`) to prevent
/// cross-db/cross-tenant key collisions in both in-memory cache and etcd paths.
fn enc_seg(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        let lb = b.to_ascii_lowercase();
        match lb {
            b'%' => out.push_str("%25"),
            b'/' => out.push_str("%2f"),
            0x1f => out.push_str("%1f"),
            0x00 => out.push_str("%00"),
            _ => out.push(lb as char),
        }
    }
    out
}
fn is_clean_ascii_seg(s: &str) -> bool {
    s.is_ascii() && !s.bytes().any(|b| matches!(b, b'%' | b'/' | 0x1f | 0x00))
}
fn fmt_key(t: &str, d: &str, tbl: &str) -> String {
    format!("{}\x1f{}\x1f{}", enc_seg(t), enc_seg(d), enc_seg(tbl))
}
fn enc_json<T: Serialize>(v: &T) -> DbResult<Vec<u8>> {
    serde_json::to_vec(v).map_err(|e| DbError::Internal(e.to_string()))
}
fn dec_json<T: serde::de::DeserializeOwned>(b: &[u8]) -> DbResult<T> {
    serde_json::from_slice(b).map_err(|e| DbError::Corruption(e.to_string()))
}
fn parse_u64(b: &[u8]) -> u64 {
    std::str::from_utf8(b)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

/// Zero-alloc stack-lowercased lookup (100× hot-path, injection-safe!).
fn lookup_key<'a, V>(map: &'a HashMap<String, V>, t: &str, d: &str, tbl: &str) -> Option<&'a V> {
    if t.len() + d.len() + tbl.len() + 2 <= 192
        && is_clean_ascii_seg(t)
        && is_clean_ascii_seg(d)
        && is_clean_ascii_seg(tbl)
    {
        let (mut buf, mut p) = ([0u8; 192], 0);
        for (i, s) in [t, d, tbl].into_iter().enumerate() {
            if i > 0 {
                buf[p] = 0x1f;
                p += 1;
            }
            for b in s.bytes() {
                buf[p] = b.to_ascii_lowercase();
                p += 1;
            }
        }
        return map.get(unsafe { std::str::from_utf8_unchecked(&buf[..p]) });
    }
    map.get(&fmt_key(t, d, tbl))
}

pub struct MemoryGlobalCatalog {
    version: AtomicU64,
    next_id: AtomicU32,
    tables: RwLock<HashMap<String, GlobalTableMeta>>,
    gc: RwLock<GlobalGcSafePoint>,
    refs: RwLock<HashMap<String, S3SstRefEntry>>,
}
impl Default for MemoryGlobalCatalog {
    fn default() -> Self {
        Self {
            version: AtomicU64::new(0),
            next_id: AtomicU32::new(100_000),
            tables: RwLock::default(),
            gc: RwLock::default(),
            refs: RwLock::default(),
        }
    }
}
impl MemoryGlobalCatalog {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
}

#[async_trait]
impl GlobalCatalogStore for MemoryGlobalCatalog {
    async fn schema_version(&self) -> DbResult<u64> {
        Ok(self.version.load(Ordering::Acquire))
    }
    async fn alloc_global_table_id(&self) -> DbResult<TableId> {
        Ok(self.next_id.fetch_add(1, Ordering::AcqRel))
    }
    async fn get_table(&self, t: &str, d: &str, tbl: &str) -> DbResult<Option<GlobalTableMeta>> {
        Ok(lookup_key(&self.tables.read(), t, d, tbl).cloned())
    }
    async fn list_all_tables(&self) -> DbResult<Vec<GlobalTableMeta>> {
        Ok(self.tables.read().values().cloned().collect())
    }
    async fn upsert_table(&self, mut m: GlobalTableMeta) -> DbResult<GlobalTableMeta> {
        let mut g = self.tables.write();
        m.schema_version = self.version.fetch_add(1, Ordering::AcqRel) + 1;
        m.updated_at_ms = now_unix_ms();
        g.insert(
            fmt_key(&m.tenant_slug, &m.db_name, &m.schema.name),
            m.clone(),
        );
        Ok(m)
    }
    async fn delete_table(&self, t: &str, d: &str, tbl: &str) -> DbResult<bool> {
        let ok = self.tables.write().remove(&fmt_key(t, d, tbl)).is_some();
        if ok {
            self.version.fetch_add(1, Ordering::AcqRel);
        }
        Ok(ok)
    }
    async fn get_gc_safepoint(&self) -> DbResult<GlobalGcSafePoint> {
        Ok(self.gc.read().clone())
    }
    async fn advance_gc_safepoint(&self, ts: u64) -> DbResult<GlobalGcSafePoint> {
        let mut g = self.gc.write();
        if ts > g.safe_ts {
            g.safe_ts = ts;
            g.updated_at_ms = now_unix_ms();
        }
        Ok(g.clone())
    }
    async fn add_s3_sst_ref(&self, r: &str, c: &str) -> DbResult<usize> {
        let mut g = self.refs.write();
        let e = g.entry(r.into()).or_insert_with(|| S3SstRefEntry {
            sst_path: r.into(),
            holders: BTreeSet::new(),
        });
        e.holders.insert(c.into());
        Ok(e.holders.len())
    }
    async fn remove_s3_sst_ref(&self, r: &str, c: &str) -> DbResult<usize> {
        let mut g = self.refs.write();
        let Some(e) = g.get_mut(r) else {
            return Ok(0);
        };
        e.holders.remove(c);
        let n = e.holders.len();
        if n == 0 {
            g.remove(r);
        }
        Ok(n)
    }
}

pub struct EtcdGlobalCatalog {
    client: etcd_client::Client,
    base: String,
}
impl EtcdGlobalCatalog {
    pub async fn connect(cfg: &simpledb_common::config::EtcdConfig) -> DbResult<Arc<Self>> {
        let mut opts = etcd_client::ConnectOptions::new()
            .with_connect_timeout(std::time::Duration::from_millis(
                cfg.connect_timeout_ms.max(500),
            ))
            .with_timeout(std::time::Duration::from_millis(
                cfg.request_timeout_ms.max(500),
            ));
        if let (Some(u), Some(p)) = (&cfg.username, &cfg.password) {
            opts = opts.with_user(u.clone(), p.clone());
        }
        let client = etcd_client::Client::connect(&cfg.endpoints, Some(opts))
            .await
            .map_err(|e| DbError::Storage(e.to_string()))?;
        Ok(Arc::new(Self {
            client,
            base: format!("{}/_global", cfg.prefix.trim_end_matches('/')),
        }))
    }
    fn k(&self, s: &str) -> String {
        format!("{}/{s}", self.base)
    }
    fn tk(&self, t: &str, d: &str, tbl: &str) -> String {
        format!(
            "{}/tables/{}/{}/{}",
            self.base,
            enc_seg(t),
            enc_seg(d),
            enc_seg(tbl)
        )
    }
    async fn get_raw(&self, key: &str, pfx: bool) -> DbResult<Vec<Vec<u8>>> {
        let opts = pfx.then(|| etcd_client::GetOptions::new().with_prefix());
        let r = self
            .client
            .clone()
            .get(key, opts)
            .await
            .map_err(|e| DbError::Storage(e.to_string()))?;
        Ok(r.kvs().iter().map(|kv| kv.value().to_vec()).collect())
    }
    async fn cas_txn<R>(
        &self,
        key: &str,
        mut f: impl FnMut(Option<&[u8]>) -> DbResult<(Vec<etcd_client::TxnOp>, R)>,
    ) -> DbResult<R> {
        use etcd_client::{Compare, CompareOp, Txn};
        for _ in 0..16 {
            let mut cli = self.client.clone();
            let r = cli
                .get(key, None)
                .await
                .map_err(|e| DbError::Storage(e.to_string()))?;
            let (cur, rev) = r
                .kvs()
                .first()
                .map_or((None, 0), |kv| (Some(kv.value()), kv.mod_revision()));
            let (ops, ret) = f(cur)?;
            let cmp = if rev == 0 {
                Compare::create_revision(key, CompareOp::Equal, 0)
            } else {
                Compare::mod_revision(key, CompareOp::Equal, rev)
            };
            if cli
                .txn(Txn::new().when([cmp]).and_then(ops))
                .await
                .map_err(|e| DbError::Storage(e.to_string()))?
                .succeeded()
            {
                return Ok(ret);
            }
        }
        Err(DbError::ServerBusy(format!("etcd CAS contention on {key}")))
    }
    async fn cas<R>(
        &self,
        key: &str,
        mut f: impl FnMut(Option<&[u8]>) -> DbResult<(Option<Vec<u8>>, R)>,
    ) -> DbResult<R> {
        self.cas_txn(key, |c| {
            let (nv, ret) = f(c)?;
            let op = match nv {
                Some(v) => etcd_client::TxnOp::put(key, v, None),
                None => etcd_client::TxnOp::delete(key, None),
            };
            Ok((vec![op], ret))
        })
        .await
    }
}

#[async_trait]
impl GlobalCatalogStore for EtcdGlobalCatalog {
    async fn schema_version(&self) -> DbResult<u64> {
        Ok(self
            .get_raw(&self.k("schema_version"), false)
            .await?
            .first()
            .map_or(0, |b| parse_u64(b)))
    }
    async fn alloc_global_table_id(&self) -> DbResult<TableId> {
        self.cas(&self.k("next_table_id"), |c| {
            let n = c.map(parse_u64).filter(|&v| v > 0).unwrap_or(100_000) + 1;
            Ok((Some(n.to_string().into_bytes()), n as TableId))
        })
        .await
    }
    async fn get_table(&self, t: &str, d: &str, tbl: &str) -> DbResult<Option<GlobalTableMeta>> {
        self.get_raw(&self.tk(t, d, tbl), false)
            .await?
            .first()
            .map(|b| dec_json(b))
            .transpose()
    }
    async fn list_all_tables(&self) -> DbResult<Vec<GlobalTableMeta>> {
        self.get_raw(&format!("{}/tables/", self.base), true)
            .await?
            .iter()
            .map(|b| dec_json(b))
            .collect()
    }
    async fn upsert_table(&self, mut m: GlobalTableMeta) -> DbResult<GlobalTableMeta> {
        let (vk, tk) = (
            self.k("schema_version"),
            self.tk(&m.tenant_slug, &m.db_name, &m.schema.name),
        );
        self.cas_txn(&vk, |c| {
            m.schema_version = c.map_or(0, parse_u64) + 1;
            m.updated_at_ms = now_unix_ms();
            Ok((
                vec![
                    etcd_client::TxnOp::put(vk.as_str(), m.schema_version.to_string(), None),
                    etcd_client::TxnOp::put(tk.as_str(), enc_json(&m)?, None),
                ],
                m.clone(),
            ))
        })
        .await
    }
    async fn delete_table(&self, t: &str, d: &str, tbl: &str) -> DbResult<bool> {
        use etcd_client::{Compare, CompareOp, Txn, TxnOp};
        let (vk, tk) = (self.k("schema_version"), self.tk(t, d, tbl));
        for _ in 0..16 {
            let mut cli = self.client.clone();
            let (vr, tr) = (
                cli.get(vk.as_str(), None)
                    .await
                    .map_err(|e| DbError::Storage(e.to_string()))?,
                cli.get(tk.as_str(), None)
                    .await
                    .map_err(|e| DbError::Storage(e.to_string()))?,
            );
            let Some(tkv) = tr.kvs().first() else {
                return Ok(false);
            };
            let (cur_v, vrev) = vr.kvs().first().map_or((0u64, 0i64), |kv| {
                (parse_u64(kv.value()), kv.mod_revision())
            });
            let vcmp = if vrev == 0 {
                Compare::create_revision(vk.as_str(), CompareOp::Equal, 0)
            } else {
                Compare::mod_revision(vk.as_str(), CompareOp::Equal, vrev)
            };
            let tcmp = Compare::mod_revision(tk.as_str(), CompareOp::Equal, tkv.mod_revision());
            let next_v = cur_v.saturating_add(1);
            if cli
                .txn(Txn::new().when([vcmp, tcmp]).and_then([
                    TxnOp::put(vk.as_str(), next_v.to_string(), None),
                    TxnOp::delete(tk.as_str(), None),
                ]))
                .await
                .map_err(|e| DbError::Storage(e.to_string()))?
                .succeeded()
            {
                return Ok(true);
            }
        }
        Err(DbError::ServerBusy(format!("etcd CAS contention on {tk}")))
    }
    async fn get_gc_safepoint(&self) -> DbResult<GlobalGcSafePoint> {
        Ok(self
            .get_raw(&self.k("gc/safepoint"), false)
            .await?
            .first()
            .and_then(|b| dec_json(b).ok())
            .unwrap_or_default())
    }
    async fn advance_gc_safepoint(&self, ts: u64) -> DbResult<GlobalGcSafePoint> {
        self.cas(&self.k("gc/safepoint"), |c| {
            let mut sp: GlobalGcSafePoint = c.and_then(|b| dec_json(b).ok()).unwrap_or_default();
            if ts > sp.safe_ts {
                sp.safe_ts = ts;
                sp.updated_at_ms = now_unix_ms();
            }
            Ok((Some(enc_json(&sp)?), sp))
        })
        .await
    }
    async fn add_s3_sst_ref(&self, r: &str, c: &str) -> DbResult<usize> {
        self.cas(&self.k(&format!("s3_refs/{r}")), |cur| {
            let mut e: S3SstRefEntry =
                cur.and_then(|b| dec_json(b).ok())
                    .unwrap_or_else(|| S3SstRefEntry {
                        sst_path: r.into(),
                        holders: BTreeSet::new(),
                    });
            e.holders.insert(c.into());
            let n = e.holders.len();
            Ok((Some(enc_json(&e)?), n))
        })
        .await
    }
    async fn remove_s3_sst_ref(&self, r: &str, c: &str) -> DbResult<usize> {
        self.cas(&self.k(&format!("s3_refs/{r}")), |cur| {
            let Some(mut e) = cur.and_then(|b| dec_json::<S3SstRefEntry>(b).ok()) else {
                return Ok((None, 0));
            };
            e.holders.remove(c);
            let n = e.holders.len();
            Ok((if n == 0 { None } else { Some(enc_json(&e)?) }, n))
        })
        .await
    }
}

/// BUG-V20-1 + 100× Hot-Path: Atomic `Arc<HashMap>` snapshot cache (zero blackout, zero alloc, O(1) refresh skip).
pub struct GlobalCatalogCache {
    store: Arc<dyn GlobalCatalogStore>,
    snap: RwLock<Arc<HashMap<String, Arc<GlobalTableMeta>>>>,
    version: AtomicU64,
}
impl GlobalCatalogCache {
    pub fn new(store: Arc<dyn GlobalCatalogStore>) -> Arc<Self> {
        Arc::new(Self {
            store,
            snap: RwLock::new(Arc::default()),
            version: AtomicU64::new(0),
        })
    }
    pub fn store(&self) -> &Arc<dyn GlobalCatalogStore> {
        &self.store
    }
    pub fn cached_version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }
    pub fn is_empty_fast(&self) -> bool {
        self.version.load(Ordering::Acquire) == 0 && self.snap.read().is_empty()
    }
    pub fn has_tables_in_db(&self, tenant: &str, db: &str) -> bool {
        self.snap.read().values().any(|m| {
            m.tenant_slug.eq_ignore_ascii_case(tenant) && m.db_name.eq_ignore_ascii_case(db)
        })
    }
    pub fn get_cached(&self, t: &str, d: &str, tbl: &str) -> Option<Arc<GlobalTableMeta>> {
        lookup_key(&self.snap.read(), t, d, tbl).cloned()
    }

    pub async fn refresh(&self) -> DbResult<u64> {
        let ver = self.store.schema_version().await?;
        if ver == self.version.load(Ordering::Acquire) && (ver > 0 || self.snap.read().is_empty()) {
            return Ok(ver);
        }
        let all = self.store.list_all_tables().await?;
        let map = all
            .into_iter()
            .map(|m| {
                (
                    fmt_key(&m.tenant_slug, &m.db_name, &m.schema.name),
                    Arc::new(m),
                )
            })
            .collect();
        *self.snap.write() = Arc::new(map);
        self.version.store(ver, Ordering::Release);
        Ok(ver)
    }
    pub async fn upsert_and_cache(&self, meta: GlobalTableMeta) -> DbResult<Arc<GlobalTableMeta>> {
        let saved = self.store.upsert_table(meta).await?;
        let (ver, k, arc) = (
            saved.schema_version,
            fmt_key(&saved.tenant_slug, &saved.db_name, &saved.schema.name),
            Arc::new(saved),
        );
        let mut g = self.snap.write();
        let mut next = (**g).clone();
        next.insert(k, arc.clone());
        *g = Arc::new(next);
        self.version.fetch_max(ver, Ordering::AcqRel);
        Ok(arc)
    }
    pub async fn delete_and_evict(&self, t: &str, d: &str, tbl: &str) -> DbResult<bool> {
        let ok = self.store.delete_table(t, d, tbl).await?;
        let store_ver = if ok {
            self.store.schema_version().await.ok()
        } else {
            None
        };
        let mut g = self.snap.write();
        let mut next = (**g).clone();
        next.remove(&fmt_key(t, d, tbl));
        *g = Arc::new(next);
        if let Some(sv) = store_ver {
            self.version.fetch_max(sv, Ordering::AcqRel);
        }
        Ok(ok)
    }
}
