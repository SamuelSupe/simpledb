//! Global Distributed Catalog Store & Atomic Snapshot Cache (v2.0).
use crate::TableSchema;
use crate::f1_ddl::{SchemaState, TableRouteMeta};
use async_trait::async_trait;
#[cfg(feature = "etcd")]
use etcd_client::{Compare, CompareOp, GetOptions, Txn, TxnOp};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_common::{DatabaseId, DbError, DbResult, TableId, TenantId, now_unix_ms};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
macro_rules! gc_dto {
    ($($(#[$a:meta])* $n:ident { $($f:ident: $t:ty),* };)*) => {
        $(
            #[derive(Debug, Clone, Serialize, Deserialize)]
            $(#[$a])*
            pub struct $n { $(pub $f: $t,)* }
        )*
    };
}
macro_rules! m_fns {
    ($s:ident;) => {}; ($s:ident; $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        $v fn $n(&$s $(, $a: $t)*) $(-> $r)? { $b }
        m_fns!($s; $($rest)*);
    }; ($s:ident; $v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        $v async fn $n(&$s $(, $a: $t)*) -> $r { $b }
        m_fns!($s; $($rest)*);
    };
}
macro_rules! impl_gc_store {
    ($ty:ty; $s:ident; $($n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr;)*) => {
        #[async_trait]
        impl GlobalCatalogStore for $ty { $(async fn $n(&$s $(, $a: $t)*) -> DbResult<$r> { $b })* }
    };
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalTableMeta {
    pub tenant_slug: String, pub tenant_id: TenantId, pub db_name: String, pub db_id: DatabaseId,
    pub schema: TableSchema, pub schema_version: u64, pub partition_epoch: u64, pub updated_at_ms: u64,
    /// Google F1 online DDL state of this table (defaults to `Public` for legacy JSON).
    #[serde(default)]
    pub state: SchemaState,
    /// Per-index F1 online DDL states keyed by index name (absent entries default to `Public`).
    #[serde(default)]
    pub index_states: BTreeMap<String, SchemaState>,
}
gc_dto! {
    #[derive(Default)] GlobalGcSafePoint { safe_ts: u64, updated_at_ms: u64 };
    #[derive(Default)] S3SstRefEntry { sst_path: String, holders: BTreeSet<String> };
}
impl GlobalTableMeta {
    pub fn physical_id(&self) -> TableId { self.schema.partition.as_ref().map_or(self.schema.table_id, |p| { p.physical_id(self.schema.table_id) }) }
    /// Return the effective F1 state of a named index (defaults to `Public`).
    pub fn index_state(&self, name: &str) -> SchemaState { self.index_states.get(name).copied().unwrap_or(SchemaState::Public) }
}
#[async_trait]
pub trait GlobalCatalogStore: Send + Sync {
    async fn schema_version(&self) -> DbResult<u64>;
    async fn alloc_global_table_id(&self) -> DbResult<TableId>;
    async fn get_table(&self, t: &str, d: &str, tbl: &str) -> DbResult<Option<GlobalTableMeta>>;
    async fn list_all_tables(&self) -> DbResult<Vec<GlobalTableMeta>>;
    /// Atomically read `(schema_version, published_tables)` at a single consistent point.
    async fn snapshot(&self) -> DbResult<(u64, Vec<GlobalTableMeta>)> {
        for _ in 0..16 {
            let v1 = self.schema_version().await?; let ts = self.list_all_tables().await?;
            let v2 = self.schema_version().await?; if v1 == v2 { return Ok((v1, ts)); }
        }
        Err(DbError::ServerBusy("concurrent catalog updates during snapshot".into()))
    }
    async fn upsert_table(&self, meta: GlobalTableMeta) -> DbResult<GlobalTableMeta>;
    async fn delete_table(&self, t: &str, d: &str, tbl: &str) -> DbResult<bool>;
    async fn get_gc_safepoint(&self) -> DbResult<GlobalGcSafePoint>;
    async fn advance_gc_safepoint(&self, new_ts: u64) -> DbResult<GlobalGcSafePoint>;
    async fn add_s3_sst_ref(&self, ref_id: &str, cell_id: &str) -> DbResult<usize>;
    async fn remove_s3_sst_ref(&self, ref_id: &str, cell_id: &str) -> DbResult<usize>;
}
/// SEC-V20-7: Percent-escape delimiter/path characters (`%`, `/`, `\x1f`, `\0`).
pub(crate) fn enc_seg(s: &str) -> String {
    let mut out = String::with_capacity(s.len()); for b in s.bytes().map(|b| b.to_ascii_lowercase()) {
        match b {
            b'%' => out.push_str("%25"), b'/' => out.push_str("%2f"), 0x1f => out.push_str("%1f"), 0x00 => out.push_str("%00"),
            _ => out.push(b as char),
        }
    }
    out
}
fn is_clean_ascii(s: &str) -> bool { s.is_ascii() && !s.bytes().any(|b| matches!(b, b'%' | b'/' | 0x1f | 0x00)) }
fn fmt_key(t: &str, d: &str, tbl: &str) -> String { format!("{}\x1f{}\x1f{}", enc_seg(t), enc_seg(d), enc_seg(tbl)) }
fn fmt_db_key(t: &str, d: &str) -> String { format!("{}\x1f{}", enc_seg(t), enc_seg(d)) }
fn contains_tenant_key(map: &HashMap<String, usize>, t: &str) -> bool {
    if t.len() <= 128 && is_clean_ascii(t) {
        let mut buf = [0u8; 128];
        for (i, b) in t.bytes().enumerate() { buf[i] = b.to_ascii_lowercase(); }
        return map.contains_key(unsafe { std::str::from_utf8_unchecked(&buf[..t.len()]) });
    }
    map.contains_key(&enc_seg(t))
}
fn contains_db_key(map: &HashMap<String, usize>, t: &str, d: &str) -> bool {
    if t.len() + d.len() < 160 && is_clean_ascii(t) && is_clean_ascii(d) {
        let (mut buf, mut p) = ([0u8; 160], 0);
        for b in t.bytes() { buf[p] = b.to_ascii_lowercase(); p += 1; }
        buf[p] = 0x1f; p += 1;
        for b in d.bytes() { buf[p] = b.to_ascii_lowercase(); p += 1; }
        return map.contains_key(unsafe { std::str::from_utf8_unchecked(&buf[..p]) });
    }
    map.contains_key(&fmt_db_key(t, d))
}
#[cfg(feature = "etcd")]
fn enc_json<T: Serialize>(v: &T) -> DbResult<Vec<u8>> { serde_json::to_vec(v).map_err(|e| DbError::Internal(e.to_string())) }
#[cfg(feature = "etcd")]
fn dec_json<T: serde::de::DeserializeOwned>(b: &[u8]) -> DbResult<T> { serde_json::from_slice(b).map_err(|e| DbError::Corruption(e.to_string())) }
#[cfg(feature = "etcd")]
fn parse_u64(b: &[u8]) -> u64 { std::str::from_utf8(b).ok().and_then(|s| s.parse().ok()).unwrap_or(0) }
#[cfg(feature = "etcd")]
fn rev_cmp(k: &str, rev: i64) -> Compare {
    if rev == 0 { Compare::create_revision(k, CompareOp::Equal, 0) } else { Compare::mod_revision(k, CompareOp::Equal, rev) }
}
fn bump_gc(sp: &mut GlobalGcSafePoint, ts: u64) { if ts > sp.safe_ts { (sp.safe_ts, sp.updated_at_ms) = (ts, now_unix_ms()); } }
fn mod_sst_ref(cur: Option<S3SstRefEntry>, r: &str, c: &str, add: bool) -> (Option<S3SstRefEntry>, usize) {
    let mut e = match cur { Some(e) => e, None if add => S3SstRefEntry { sst_path: r.into(), holders: BTreeSet::new() }, None => return (None, 0) };
    if add { e.holders.insert(c.into()); } else { e.holders.remove(c); }
    let n = e.holders.len(); ((n > 0).then_some(e), n)
}
/// Zero-alloc stack-lowercased lookup (hot path, injection-safe).
fn lookup_key<'a, V>(map: &'a HashMap<String, V>, t: &str, d: &str, tbl: &str) -> Option<&'a V> {
    if t.len() + d.len() + tbl.len() + 2 <= 192 && is_clean_ascii(t) && is_clean_ascii(d) && is_clean_ascii(tbl)
    {
        let (mut buf, mut p) = ([0u8; 192], 0); for (i, s) in [t, d, tbl].into_iter().enumerate() {
            if i > 0 { buf[p] = 0x1f; p += 1; }
            for b in s.bytes() { buf[p] = b.to_ascii_lowercase(); p += 1; }
        }
        return map.get(unsafe { std::str::from_utf8_unchecked(&buf[..p]) });
    }
    map.get(&fmt_key(t, d, tbl))
}

pub struct MemoryGlobalCatalog {
    version: AtomicU64, next_id: AtomicU32, tables: RwLock<HashMap<String, GlobalTableMeta>>, gc: RwLock<GlobalGcSafePoint>,
    refs: RwLock<HashMap<String, S3SstRefEntry>>,
}
impl Default for MemoryGlobalCatalog {
    fn default() -> Self {
        Self {
            version: AtomicU64::new(0), next_id: AtomicU32::new((1u32 << 31) + 1), tables: RwLock::default(), gc: RwLock::default(),
            refs: RwLock::default(),
        }
    }
}
impl MemoryGlobalCatalog {
    pub fn new() -> Arc<Self> { Arc::new(Self::default()) }
    m_fns! { self;
        fn edit_ref(r: &str, c: &str, add: bool) -> usize => { let mut g = self.refs.write(); let (next, n) = mod_sst_ref(g.remove(r), r, c, add); if let Some(e) = next { g.insert(r.into(), e); } n };
    }
}
impl_gc_store! { MemoryGlobalCatalog; self;
    schema_version() -> u64 => Ok(self.version.load(Ordering::Acquire));
    alloc_global_table_id() -> TableId => self.next_id.try_update(Ordering::AcqRel, Ordering::Acquire, |cur| cur.checked_add(1)).map_err(|_| DbError::DataOutOfRange("distributed table ID overflow".into()));
    get_table(t: &str, d: &str, tbl: &str) -> Option<GlobalTableMeta> => Ok(lookup_key(&self.tables.read(), t, d, tbl).cloned());
    list_all_tables() -> Vec<GlobalTableMeta> => Ok(self.tables.read().values().cloned().collect());
    snapshot() -> (u64, Vec<GlobalTableMeta>) => { let g = self.tables.read(); Ok((self.version.load(Ordering::Acquire), g.values().cloned().collect())) };
    upsert_table(m: GlobalTableMeta) -> GlobalTableMeta => { let mut m = m; let mut g = self.tables.write(); m.schema_version = self.version.fetch_add(1, Ordering::AcqRel) + 1; m.updated_at_ms = now_unix_ms(); g.insert(fmt_key(&m.tenant_slug, &m.db_name, &m.schema.name), m.clone()); Ok(m) };
    delete_table(t: &str, d: &str, tbl: &str) -> bool => { let mut g = self.tables.write(); let ok = g.remove(&fmt_key(t, d, tbl)).is_some(); if ok { self.version.fetch_add(1, Ordering::AcqRel); } Ok(ok) };
    get_gc_safepoint() -> GlobalGcSafePoint => Ok(self.gc.read().clone());
    advance_gc_safepoint(ts: u64) -> GlobalGcSafePoint => { let mut g = self.gc.write(); bump_gc(&mut g, ts); Ok(g.clone()) };
    add_s3_sst_ref(r: &str, c: &str) -> usize => Ok(self.edit_ref(r, c, true));
    remove_s3_sst_ref(r: &str, c: &str) -> usize => Ok(self.edit_ref(r, c, false));
}
#[cfg(feature = "etcd")]
#[path = "etcd_access.rs"]
mod etcd_access;
#[cfg(feature = "etcd")]
pub(crate) use etcd_access::route_from_meta;
#[cfg(feature = "etcd")]
#[path = "managed_storage.rs"]
mod managed_storage;
#[cfg(feature = "etcd")]
pub use managed_storage::ManagedBindingIdentity;
#[cfg(feature = "etcd")]
pub(crate) use managed_storage::{build_restored_binding_json, build_stream_marker_json};
#[cfg(feature = "etcd")]
#[path = "managed_ops.rs"]
mod managed_ops;
#[cfg(feature = "etcd")]
pub use managed_ops::{ManagedSnapshot, PublishedLeader};
#[cfg(feature = "etcd")]
pub struct EtcdGlobalCatalog {
    lease: tokio::sync::Mutex<Option<(i64, std::time::Instant)>>,
    client: simpledb_common::etcd::Members,
    base: String,
    dr: std::sync::OnceLock<(Arc<crate::dr_meta::DrMetaStore>, u64)>,
}
#[cfg(feature = "etcd")]
impl EtcdGlobalCatalog {
    pub async fn connect(cfg: &simpledb_common::config::EtcdConfig) -> DbResult<Arc<Self>> {
        let client = simpledb_common::etcd::Members::connect(cfg, "schema_version").await?;
        Ok(Arc::new(Self {
            client,
            lease: Default::default(),
            base: format!("{}/_global", cfg.prefix.trim_end_matches('/')),
            dr: std::sync::OnceLock::new(),
        }))
    }
    pub fn configure_dr(&self, store: Arc<crate::dr_meta::DrMetaStore>, generation: u64) {
        let _ = self.dr.set((store, generation));
    }
    pub fn dr_meta(&self) -> Option<(Arc<crate::dr_meta::DrMetaStore>, u64)> {
        self.dr.get().cloned()
    }
    pub(crate) async fn record_dr(&self, op: simpledb_common::dr::DrMetaOp) -> DbResult<()> {
        if let Some((store, g)) = self.dr.get() {
            if store.is_strict() {
                store.append_meta_op(*g, op).await?;
            } else if let Err(e) = store.append_meta_op(*g, op).await {
                eprintln!("[simpledb-catalog] async DR meta/log append failed: {e}");
            }
        }
        Ok(())
    }
    async fn record_dr_table(&self, meta: &GlobalTableMeta) -> DbResult<()> {
        if self.dr.get().is_none() { return Ok(()); }
        self.record_dr(simpledb_common::dr::DrMetaOp::TableUpserted {
            tenant: meta.tenant_slug.clone(),
            db: meta.db_name.clone(),
            table: meta.schema.name.clone(),
            schema_version: meta.schema_version,
            meta_json: enc_json(meta)?,
        }).await
    }
    async fn record_dr_drop(&self, tenant: &str, db: &str, table: &str, schema_version: u64) -> DbResult<()> {
        if self.dr.get().is_none() { return Ok(()); }
        self.record_dr(simpledb_common::dr::DrMetaOp::TableDeleted {
            tenant: tenant.to_owned(), db: db.to_owned(), table: table.to_owned(), schema_version,
        }).await
    }
    m_fns! { self;
        fn k(s: &str) -> String => format!("{}/{s}", self.base);
        fn tk(t: &str, d: &str, tbl: &str) -> String => format!("{}/tables/{}/{}/{}", self.base, enc_seg(t), enc_seg(d), enc_seg(tbl));
        fn rk(tid: TableId) -> String => format!("{}/routes/{tid}", self.base);
        fn jk(t: &str, d: &str, tbl: &str) -> String => format!("{}/ddl/jobs/{}/{}/{}", self.base, enc_seg(t), enc_seg(d), enc_seg(tbl));
        fn nk(node_id: &str) -> String => format!("{}/nodes/{}", self.base, enc_seg(node_id));
        pub async fn bootstrap_identity(proposed: &str) -> DbResult<String> => { let k = self.k("identity"); self.cas_txn(&k, |cur| match cur { Some(b) => Ok((vec![], std::str::from_utf8(b).map_err(|e| DbError::Corruption(e.to_string()))?.into())), None => Ok((vec![TxnOp::put(k.as_str(), proposed, None)], proposed.into())) }).await };
        pub async fn verify_bootstrap(identity: &str) -> DbResult<()> => { let k = self.k("bootstrap"); self.cas_txn(&k, |cur| match cur { Some(v) if v == identity.as_bytes() => Ok((vec![], ())), Some(_) => Err(DbError::Storage("etcd is bound to a different bootstrap Cell".into())), None => Ok((vec![TxnOp::put(k.as_str(), identity, None)], ())) }).await };
        async fn get_raw(key: &str, pfx: bool) -> DbResult<Vec<Vec<u8>>> => { let opts = pfx.then(|| GetOptions::new().with_prefix()); let r = etcd_access::retry_access(|| async { self.client.active().get(key, opts.clone()).await }).await?; Ok(r.kvs().iter().map(|kv| kv.value().to_vec()).collect()) };
        async fn edit_sst_ref(r: &str, c: &str, add: bool) -> DbResult<usize> => self.cas(&self.k(&format!("s3_refs/{r}")), |cur| { let (next, n) = mod_sst_ref(cur.and_then(|b| dec_json(b).ok()), r, c, add); Ok((next.map(|e| enc_json(&e)).transpose()?, n)) }).await;
    }
    async fn cas_txn<R>(&self, key: &str, mut f: impl FnMut(Option<&[u8]>) -> DbResult<(Vec<TxnOp>, R)>) -> DbResult<R> {
        for _ in 0..16 {
            let mut cli = self.client.active(); let r = cli.get(key, None).await.map_err(etcd_access::storage)?; let (cur, rev) = r.kvs()
                .first().map_or((None, 0), |kv| (Some(kv.value()), kv.mod_revision()));
            let (ops, ret) = f(cur)?; let txn = Txn::new().when([rev_cmp(key, rev)]).and_then(ops); if cli.txn(txn)
                .await.map_err(etcd_access::storage)?.succeeded()
            { return Ok(ret); }
        }
        Err(DbError::ServerBusy(format!("etcd CAS contention on {key}")))
    }
    async fn cas<R>(&self, key: &str, mut f: impl FnMut(Option<&[u8]>) -> DbResult<(Option<Vec<u8>>, R)>) -> DbResult<R> {
        self.cas_txn(key, |c| {
            let (nv, ret) = f(c)?; let op = match nv { Some(v) => TxnOp::put(key, v, None), None => TxnOp::delete(key, None) }; Ok((vec![op], ret))
        }).await
    }
    async fn mutate_table_cas<R>(
        &self, tk: &str, require_exists: bool, conflict: impl Fn() -> DbError, mut op: impl FnMut(u64) -> DbResult<(TxnOp, R)>,
    ) -> DbResult<Option<R>> {
        let (vk, dk) = (self.k("schema_version"), self.k("ddl")); for _ in 0..16 {
            let mut cli = self.client.active(); let vr = cli.get(vk.as_str(), None).await.map_err(etcd_access::storage)?;
            let (cur_v, vrev) = vr.kvs().first().map_or((0, 0), |kv| (parse_u64(kv.value()), kv.mod_revision()));
            // STOR-P1-5: never mutate schema_version while a DdlJob is pending.
            let mut cmps = vec![rev_cmp(&vk, vrev), Compare::version(dk.as_str(), CompareOp::Equal, 0)]; if require_exists {
                let tr = cli.get(tk, None).await.map_err(etcd_access::storage)?; let Some(tkv) = tr.kvs().first() else { return Ok(None); };
                cmps.push(Compare::mod_revision(tk, CompareOp::Equal, tkv.mod_revision()));
            }
            let next_v = cur_v.saturating_add(1); let (table_op, ret) = op(next_v)?; let txn = Txn::new().when(cmps)
                .and_then([TxnOp::put(vk.as_str(), next_v.to_string(), None), table_op]);
            if cli.txn(txn).await.map_err(etcd_access::storage)?.succeeded()
            { return Ok(Some(ret)); }
        }
        Err(conflict())
    }
}
#[cfg(feature = "etcd")]
impl_gc_store! { EtcdGlobalCatalog; self;
    schema_version() -> u64 => Ok(self.get_raw(&self.k("schema_version"), false).await?.first().map_or(0, |b| parse_u64(b)));
    alloc_global_table_id() -> TableId => {
        let id = self.cas(&self.k("next_table_id"), |c| { let n = c.map_or(0, parse_u64).max(1 << 31).checked_add(1).filter(|&v| v <= u32::MAX as u64).ok_or_else(|| DbError::DataOutOfRange("distributed table ID overflow".into()))?; Ok((Some(n.to_string().into_bytes()), n as TableId)) }).await?;
        self.record_dr(simpledb_common::dr::DrMetaOp::TableIdFloor { next_table_id: id }).await?;
        Ok(id)
    };
    get_table(t: &str, d: &str, tbl: &str) -> Option<GlobalTableMeta> => Ok(self.published_tables(self.tk(t, d, tbl), false).await?.pop());
    list_all_tables() -> Vec<GlobalTableMeta> => self.published_tables(self.k("tables/"), true).await;
    snapshot() -> (u64, Vec<GlobalTableMeta>) => self.published_tables_with_version(self.k("tables/"), true).await;
    upsert_table(m: GlobalTableMeta) -> GlobalTableMeta => {
        let mut m = m; let tk = self.tk(&m.tenant_slug, &m.db_name, &m.schema.name);
        let err = || DbError::WriteConflict("pending distributed DDL or catalog CAS contention".into());
        let saved = self.mutate_table_cas(&tk, false, err, |v| { (m.schema_version, m.updated_at_ms) = (v, now_unix_ms()); Ok((TxnOp::put(tk.as_str(), enc_json(&m)?, None), m.clone())) }).await?.unwrap();
        self.record_dr_table(&saved).await?;
        Ok(saved)
    };
    delete_table(t: &str, d: &str, tbl: &str) -> bool => {
        let tk = self.tk(t, d, tbl); let err = || DbError::ServerBusy(format!("etcd CAS contention on {tk}"));
        let deleted = self.mutate_table_cas(&tk, true, err, |v| Ok((TxnOp::delete(tk.as_str(), None), v))).await?;
        if let Some(sv) = deleted {
            self.record_dr_drop(t, d, tbl, sv).await?;
            Ok(true)
        } else { Ok(false) }
    };
    get_gc_safepoint() -> GlobalGcSafePoint => Ok(self.get_raw(&self.k("gc/safepoint"), false).await?.first().and_then(|b| dec_json(b).ok()).unwrap_or_default());
    advance_gc_safepoint(ts: u64) -> GlobalGcSafePoint => {
        let sp = self.cas(&self.k("gc/safepoint"), |c| { let mut sp = c.and_then(|b| dec_json(b).ok()).unwrap_or_default(); bump_gc(&mut sp, ts); Ok((Some(enc_json(&sp)?), sp)) }).await?;
        self.record_dr(simpledb_common::dr::DrMetaOp::GcSafePoint { safe_ts: sp.safe_ts }).await?;
        Ok(sp)
    };
    add_s3_sst_ref(r: &str, c: &str) -> usize => {
        let n = self.edit_sst_ref(r, c, true).await?;
        self.record_dr(simpledb_common::dr::DrMetaOp::SstRefDelta { ref_id: r.to_owned(), cell_id: c.to_owned(), added: true }).await?;
        Ok(n)
    };
    remove_s3_sst_ref(r: &str, c: &str) -> usize => {
        let n = self.edit_sst_ref(r, c, false).await?;
        self.record_dr(simpledb_common::dr::DrMetaOp::SstRefDelta { ref_id: r.to_owned(), cell_id: c.to_owned(), added: false }).await?;
        Ok(n)
    };
}
#[derive(Default, Clone)]
struct CatalogSnapshot {
    tables: HashMap<String, Arc<GlobalTableMeta>>,
    tenant_counts: HashMap<String, usize>,
    tenant_db_counts: HashMap<String, usize>,
}
impl CatalogSnapshot {
    fn from_tables(tables: Vec<GlobalTableMeta>) -> Self {
        let mut s = Self {
            tables: HashMap::with_capacity(tables.len()),
            tenant_counts: HashMap::new(),
            tenant_db_counts: HashMap::new(),
        };
        for m in tables {
            let k = fmt_key(&m.tenant_slug, &m.db_name, &m.schema.name);
            s.insert(k, Arc::new(m));
        }
        s
    }
    fn dec_counts(&mut self, old: &GlobalTableMeta) {
        let tk = enc_seg(&old.tenant_slug);
        if let Some(c) = self.tenant_counts.get_mut(&tk) {
            if *c <= 1 { self.tenant_counts.remove(&tk); } else { *c -= 1; }
        }
        let dk = fmt_db_key(&old.tenant_slug, &old.db_name);
        if let Some(c) = self.tenant_db_counts.get_mut(&dk) {
            if *c <= 1 { self.tenant_db_counts.remove(&dk); } else { *c -= 1; }
        }
    }
    fn inc_counts(&mut self, meta: &GlobalTableMeta) {
        *self.tenant_counts.entry(enc_seg(&meta.tenant_slug)).or_insert(0) += 1;
        *self.tenant_db_counts.entry(fmt_db_key(&meta.tenant_slug, &meta.db_name)).or_insert(0) += 1;
    }
    fn insert(&mut self, key: String, meta: Arc<GlobalTableMeta>) {
        if let Some(old) = self.tables.insert(key, meta.clone()) {
            self.dec_counts(&old);
        }
        self.inc_counts(&meta);
    }
    fn remove(&mut self, key: &str) -> bool {
        if let Some(old) = self.tables.remove(key) {
            self.dec_counts(&old);
            true
        } else {
            false
        }
    }
}
/// In-place mutable `RwLock<CatalogSnapshot>` cache (O(1) incremental updates with zero CoW
/// HashMap clones, O(1) tenant/db checks & refresh skip).
pub struct GlobalCatalogCache {
    update: tokio::sync::Mutex<()>, store: Arc<dyn GlobalCatalogStore>, snap: RwLock<CatalogSnapshot>, version: AtomicU64,
    snap_gen: AtomicU64,
}
impl GlobalCatalogCache {
    pub fn new(store: Arc<dyn GlobalCatalogStore>) -> Arc<Self> {
        Arc::new(Self { store, update: Default::default(), snap: RwLock::new(CatalogSnapshot::default()), version: AtomicU64::new(0), snap_gen: AtomicU64::new(0) })
    }
    fn patch_snap(&self, ver: Option<u64>, f: impl FnOnce(&mut CatalogSnapshot)) {
        let mut g = self.snap.write(); f(&mut g);
        self.snap_gen.fetch_add(1, Ordering::AcqRel);
        if let Some(v) = ver { let _ = self.version.compare_exchange(v.saturating_sub(1), v, Ordering::AcqRel, Ordering::Acquire); }
    }
    m_fns! { self;
        pub fn store() -> &Arc<dyn GlobalCatalogStore> => &self.store;
        pub fn cached_version() -> u64 => self.version.load(Ordering::Acquire);
        pub fn snapshot_gen() -> u64 => self.snap_gen.load(Ordering::Acquire);
        pub fn is_empty_fast() -> bool => self.version.load(Ordering::Acquire) == 0 && self.snap.read().tables.is_empty();
        pub fn has_tables_in_db(tenant: &str, db: &str) -> bool => contains_db_key(&self.snap.read().tenant_db_counts, tenant, db);
        pub fn has_tables_for_tenant(tenant: &str) -> bool => contains_tenant_key(&self.snap.read().tenant_counts, tenant);
        pub fn cached_tables() -> Vec<Arc<GlobalTableMeta>> => self.snap.read().tables.values().cloned().collect();
        pub fn get_cached(t: &str, d: &str, tbl: &str) -> Option<Arc<GlobalTableMeta>> => lookup_key(&self.snap.read().tables, t, d, tbl).cloned();
        pub async fn refresh() -> DbResult<u64> => {
            let _u = self.update.lock().await;
            let ver = self.store.schema_version().await?;
            if ver == self.version.load(Ordering::Acquire) && (ver > 0 || self.snap.read().tables.is_empty()) { return Ok(ver); }
            let (snap_ver, tables) = self.store.snapshot().await?;
            let mut g = self.snap.write();
            let cur = self.version.load(Ordering::Acquire);
            if snap_ver < cur {
                return Ok(cur);
            }
            *g = CatalogSnapshot::from_tables(tables);
            self.snap_gen.fetch_add(1, Ordering::AcqRel);
            self.version.store(snap_ver, Ordering::Release);
            Ok(snap_ver)
        };
        pub async fn upsert_and_cache(meta: GlobalTableMeta) -> DbResult<Arc<GlobalTableMeta>> => { let _u = self.update.lock().await; let s = self.store.upsert_table(meta).await?; let (ver, k, arc) = (s.schema_version, fmt_key(&s.tenant_slug, &s.db_name, &s.schema.name), Arc::new(s)); self.patch_snap(Some(ver), |m| { m.insert(k, arc.clone()); }); Ok(arc) };
        pub async fn delete_and_evict(t: &str, d: &str, tbl: &str) -> DbResult<bool> => { let _u = self.update.lock().await; let ok = self.store.delete_table(t, d, tbl).await?; let sv = if ok { self.store.schema_version().await.ok() } else { None }; self.patch_snap(sv, |m| { m.remove(&fmt_key(t, d, tbl)); }); Ok(ok) };
    }
    /// Atomically replace the full catalog snapshot (cold start or compaction recovery), rejecting
    /// stale snapshots older than the already-applied monotonic schema version.
    pub fn replace_snapshot(&self, snap_ver: u64, tables: Vec<GlobalTableMeta>) {
        self.replace_snapshot_with_routes(snap_ver, tables, Vec::new());
    }
    /// Phase F2: Fold `routes` into the new `CatalogSnapshot` in O(N) before publishing once,
    /// eliminating O(N^2) per-route CoW clones and rejecting stale snapshots (`snap_ver < cur_ver`).
    pub fn replace_snapshot_with_routes(&self, snap_ver: u64, tables: Vec<GlobalTableMeta>, routes: Vec<TableRouteMeta>) {
        let mut next = CatalogSnapshot::from_tables(tables);
        let mut max_ver = snap_ver;
        for route in routes {
            let key = fmt_key(&route.tenant_slug, &route.db_name, &route.table_name);
            if let Some(existing) = next.tables.get(&key)
                && existing.schema.table_id == route.table_id
                && route.partition_epoch > existing.partition_epoch
            {
                let mut updated = (**existing).clone();
                updated.partition_epoch = route.partition_epoch;
                updated.schema.partition = route.partition;
                updated.schema_version = updated.schema_version.max(route.schema_version);
                updated.updated_at_ms = route.updated_at_ms;
                max_ver = max_ver.max(route.schema_version);
                next.insert(key, Arc::new(updated));
            }
        }
        let mut g = self.snap.write();
        if max_ver < self.version.load(Ordering::Acquire) {
            return;
        }
        *g = next;
        self.snap_gen.fetch_add(1, Ordering::AcqRel);
        self.version.store(max_ver, Ordering::Release);
    }
    /// O(1) incremental table PUT from etcd Watch stream (zero CoW clone; rejects stale versions).
    pub fn apply_incremental_put(&self, meta: GlobalTableMeta) {
        let key = fmt_key(&meta.tenant_slug, &meta.db_name, &meta.schema.name); let ver = meta.schema_version;
        let mut g = self.snap.write();
        if let Some(ex) = g.tables.get(&key)
            && ex.schema.table_id == meta.schema.table_id
            && meta.schema_version < ex.schema_version
        {
            return;
        }
        g.insert(key, Arc::new(meta));
        self.snap_gen.fetch_add(1, Ordering::AcqRel); self.version.fetch_max(ver, Ordering::AcqRel);
    }
    /// O(1) incremental table DELETE using the `{enc_t}/{enc_d}/{enc_tbl}` etcd suffix.
    pub fn apply_incremental_delete_suffix(&self, suffix: &str) -> bool {
        let mut parts = suffix.splitn(3, '/'); let (Some(t), Some(d), Some(tbl)) = (parts.next(), parts.next(), parts.next()) else { return false; };
        let key = format!("{t}\x1f{d}\x1f{tbl}"); let mut g = self.snap.write();
        let removed = g.remove(&key);
        if removed { self.snap_gen.fetch_add(1, Ordering::AcqRel); }
        removed
    }
    /// O(1) incremental table DELETE by logical identifiers.
    pub fn apply_incremental_delete(&self, t: &str, d: &str, tbl: &str) -> bool {
        let key = fmt_key(t, d, tbl); let mut g = self.snap.write();
        let removed = g.remove(&key);
        if removed { self.snap_gen.fetch_add(1, Ordering::AcqRel); }
        removed
    }
    /// O(1) dynamic partition route update from `{base}/routes/{table_id}` Watch event.
    pub fn apply_route_update(&self, route: TableRouteMeta) -> bool {
        let key = fmt_key(&route.tenant_slug, &route.db_name, &route.table_name); let mut g = self.snap.write();
        let Some(existing) = g.tables.get(&key) else { return false; }; if existing.schema.table_id != route.table_id
            || route.partition_epoch < existing.partition_epoch
        { return false; }
        let mut updated = (**existing).clone(); updated.partition_epoch = route.partition_epoch;
        updated.schema.partition = route.partition; updated.schema_version = updated.schema_version.max(route.schema_version);
        updated.updated_at_ms = route.updated_at_ms; g.insert(key, Arc::new(updated));
        self.snap_gen.fetch_add(1, Ordering::AcqRel);
        self.version.fetch_max(route.schema_version, Ordering::AcqRel); true
    }
    /// Advance cached schema version from a `{base}/schema_version` Watch event.
    pub fn apply_version(&self, ver: u64) { self.version.fetch_max(ver, Ordering::AcqRel); }
}
