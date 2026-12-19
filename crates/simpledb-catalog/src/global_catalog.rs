//! Global Distributed Catalog Store & Atomic Snapshot Cache.
use crate::TableSchema;
use async_trait::async_trait;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_common::{DatabaseId, DbError, DbResult, TableId, TenantId, now_unix_ms};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

/// Online DDL visibility state for a table or index (defaults to `Public`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaState {
    Absent,
    DeleteOnly,
    WriteOnly,
    WriteReorg,
    #[default]
    Public,
}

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
    #[serde(default)]
    pub state: SchemaState,
    #[serde(default)]
    pub index_states: BTreeMap<String, SchemaState>,
}
gc_dto! {
    #[derive(Default)] GlobalGcSafePoint { safe_ts: u64, updated_at_ms: u64 };
    #[derive(Default)] S3SstRefEntry { sst_path: String, holders: BTreeSet<String> };
}
impl GlobalTableMeta {
    pub fn physical_id(&self) -> TableId { self.schema.partition.as_ref().map_or(self.schema.table_id, |p| p.physical_id(self.schema.table_id)) }
    pub fn index_state(&self, name: &str) -> SchemaState { self.index_states.get(name).copied().unwrap_or(SchemaState::Public) }
}
#[async_trait]
pub trait GlobalCatalogStore: Send + Sync {
    async fn schema_version(&self) -> DbResult<u64>;
    async fn alloc_global_table_id(&self) -> DbResult<TableId>;
    async fn get_table(&self, t: &str, d: &str, tbl: &str) -> DbResult<Option<GlobalTableMeta>>;
    async fn list_all_tables(&self) -> DbResult<Vec<GlobalTableMeta>>;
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
/// Percent-escape delimiter/path characters (`%`, `/`, `\x1f`, `\0`).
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
fn bump_gc(sp: &mut GlobalGcSafePoint, ts: u64) { if ts > sp.safe_ts { (sp.safe_ts, sp.updated_at_ms) = (ts, now_unix_ms()); } }
fn mod_sst_ref(cur: Option<S3SstRefEntry>, r: &str, c: &str, add: bool) -> (Option<S3SstRefEntry>, usize) {
    let mut e = match cur { Some(e) => e, None if add => S3SstRefEntry { sst_path: r.into(), holders: BTreeSet::new() }, None => return (None, 0) };
    if add { e.holders.insert(c.into()); } else { e.holders.remove(c); }
    let n = e.holders.len(); ((n > 0).then_some(e), n)
}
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
    pub fn replace_snapshot(&self, snap_ver: u64, tables: Vec<GlobalTableMeta>) {
        let next = CatalogSnapshot::from_tables(tables);
        let mut g = self.snap.write();
        if snap_ver < self.version.load(Ordering::Acquire) {
            return;
        }
        *g = next;
        self.snap_gen.fetch_add(1, Ordering::AcqRel);
        self.version.store(snap_ver, Ordering::Release);
    }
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
    pub fn apply_incremental_delete(&self, t: &str, d: &str, tbl: &str) -> bool {
        let key = fmt_key(t, d, tbl); let mut g = self.snap.write();
        let removed = g.remove(&key);
        if removed { self.snap_gen.fetch_add(1, Ordering::AcqRel); }
        removed
    }
    pub fn apply_version(&self, ver: u64) { self.version.fetch_max(ver, Ordering::AcqRel); }
}
