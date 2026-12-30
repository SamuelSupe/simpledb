use crate::schema::{DatabaseSchema, ForeignKeyDef, IndexKind, TableSchema, TableStats, TriggerSchema, ViewSchema};
use bytes::{BufMut, Bytes, BytesMut};
use dashmap::DashMap;
use moka::sync::Cache;
use parking_lot::RwLock as SyncRwLock;
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{
    encode_catalog_version_key, encode_db_key, encode_db_prefix, encode_jpath_key,
    encode_jpath_prefix, encode_next_object_id_key, encode_seq_key, encode_table_db_prefix,
    encode_table_key, encode_table_stats_key, encode_trigger_db_prefix, encode_trigger_key,
    encode_trigger_table_prefix, encode_view_db_prefix, encode_view_key, prefix_end,
};
use simpledb_common::{
    DEFAULT_DATABASE, DatabaseId, DbError, DbResult, Durability, IndexId, IsolationLevel, Lsn, PathId, TableId, TenantId, TxId, dec_json, enc_json,
};
use simpledb_storage::{StorageEngine, TenantScopedStorage, WriteOp};
use simpledb_txn::{LockManager, LockMode, Transaction};
use std::borrow::{Borrow, Cow};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;
const AUTO_INC_BLOCK: u64 = 1000;
const MAX_JSON_PATHS_PER_INDEX: usize = 65_536;
const CATALOG_CACHE_CAPACITY: u64 = 65_536;
const RENAME_TABLE_MAX_PASSES: usize = 4;
const DROP_TRIGGER_MAX_RETRIES: usize = 3;
const JPATH_LOAD_MAX_RETRIES: usize = 16;
const JPATH_ALLOC_CONFLICT_RETRIES: usize = 16;
pub const DEFAULT_STATS_LOCK_WAIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
type InboundFkList = Arc<Vec<(Arc<TableSchema>, ForeignKeyDef)>>;

/// Shared per-index counter key (`jpath_seq/<tbl>/<idx>`) committed alongside new `jpath/`
/// allocations so MVCC strictly serializes cross-node `PathId` assignments.
pub fn encode_jpath_seq_key(tid: TenantId, tbl: TableId, idx: IndexId) -> Bytes {
    let mut b = BytesMut::with_capacity(28);
    b.put_u8(simpledb_common::codec::NS_TENANT);
    b.put_u64(tid);
    b.put_u8(simpledb_common::codec::TENANT_NS_CATALOG);
    b.put_slice(b"jpath_seq/");
    b.put_u32(tbl);
    b.put_u32(idx);
    b.freeze()
}

fn default_db() -> DatabaseSchema { DatabaseSchema { db_id: 1, name: DEFAULT_DATABASE.into() } }
#[inline]
fn ascii_lower_cow(s: &str) -> Cow<'_, str> {
    if s.bytes().all(|b| !b.is_ascii_uppercase()) {
        Cow::Borrowed(s)
    } else {
        Cow::Owned(s.to_ascii_lowercase())
    }
}
fn dec_u64(b: Option<Bytes>, def: u64) -> u64 { b.filter(|v| v.len() == 8).map_or(def, |v| u64::from_le_bytes(v.as_ref().try_into().unwrap())) }
fn dec_u32(b: Option<Bytes>, def: u32) -> u32 { b.filter(|v| v.len() == 4).map_or(def, |v| u32::from_le_bytes(v.as_ref().try_into().unwrap())) }
fn le_u64(v: u64) -> Bytes { Bytes::copy_from_slice(&v.to_le_bytes()) }
fn le_u32(v: u32) -> Bytes { Bytes::copy_from_slice(&v.to_le_bytes()) }
fn check_local<T: Borrow<TableSchema>>(schema: Option<T>) -> DbResult<Option<T>> {
    if schema.as_ref().is_some_and(|s| <T as Borrow<TableSchema>>::borrow(s).partition.is_some())
    { return Err(DbError::Unsupported("partitioned table requires a distributed Router plan".into())); }
    Ok(schema)
}
fn rewrite_fk_refs(fks: &mut [ForeignKeyDef], lo: &str, ln: &str) -> bool {
    let mut ch = false; for fk in fks { if fk.ref_table.eq_ignore_ascii_case(lo) { fk.ref_table = ln.into(); ch = true; } }
    ch
}

struct AutoIncState { next_val: Option<u64>, persisted_hi: u64, loaded: bool, epoch: Option<u64> }
struct PathAllocState { next_id: PathId, loaded: bool, epoch: u64, inv_gen: u64, map: HashMap<String, PathId> }
struct PathDictEntry {
    // PERF-2: in-place RwLock HashMap eliminates O(P^2) full-map cloning on every new path.
    fast_read: SyncRwLock<(u64, u64, HashMap<String, PathId>)>, inv_gen: AtomicU64, alloc_mu: AsyncMutex<PathAllocState>,
}
struct LockRel<'a>(&'a LockManager, TxId, Vec<Bytes>);
impl Drop for LockRel<'_> { fn drop(&mut self) { if !self.2.is_empty() { self.0.release_all(self.1, &self.2); } } }
#[derive(Clone, PartialEq, Eq, Hash)]
enum CatKey {
    Ver(TenantId), Db(TenantId, String), Tbl(TenantId, String, String), View(TenantId, String, String),
    Trig(TenantId, String, String), InFk(TenantId, String, String), Stats(TenantId, DatabaseId, TableId),
}
#[derive(Clone)]
enum CatVal {
    Ver(u64), Db(DatabaseSchema), Tbl(Arc<TableSchema>), View(ViewSchema),
    Trig(Arc<Vec<TriggerSchema>>), InFk(InboundFkList), Stats(Option<Arc<TableStats>>),
}
macro_rules! cached_val {
    ($s:expr, $tid:expr, $tx:expr, $ao:expr, $k:expr, $v:ident, $ld:expr) => {
        $s.cached_opt($tid, $k, $tx, $ao, |x| match x { CatVal::$v(y) => Some(y), _ => None }, CatVal::$v, $ld).await
    };
}
macro_rules! cat_fns {
    ($s:ident;) => {}; ($s:ident; static $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        $v fn $n($($a: $t),*) $(-> $r)? { $b }
        cat_fns!($s; $($rest)*);
    }; ($s:ident; $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        #[allow(clippy::possible_missing_else)] $v fn $n(&$s $(, $a: $t)*) $(-> $r)? { $b }
        cat_fns!($s; $($rest)*);
    }; ($s:ident; $v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        #[allow(clippy::too_many_arguments, clippy::possible_missing_else)]
        $v async fn $n(&$s $(, $a: $t)*) -> $r { $b }
        cat_fns!($s; $($rest)*);
    };
}

pub struct CatalogManager {
    pub table_locks: Arc<crate::table_locks::TableLocks>, engine: Arc<dyn StorageEngine>,
    auto_inc: DashMap<(TenantId, TableId), Arc<AsyncMutex<AutoIncState>>>, path_dicts: DashMap<(TenantId, TableId, IndexId), Arc<PathDictEntry>>,
    tenant_gen: DashMap<TenantId, u64>, table_stats_gen: DashMap<(TenantId, TableId), u64>, cache: Cache<CatKey, (u64, CatVal)>,
    stats_lock_timeout_ms: AtomicU64,
}

impl CatalogManager {
    pub fn new(engine: Arc<dyn StorageEngine>) -> Arc<Self> {
        Arc::new(Self {
            table_locks: Default::default(), engine, auto_inc: DashMap::new(), path_dicts: DashMap::new(),
            tenant_gen: DashMap::new(), table_stats_gen: DashMap::new(), cache: Cache::builder().max_capacity(CATALOG_CACHE_CAPACITY).build(),
            stats_lock_timeout_ms: AtomicU64::new(DEFAULT_STATS_LOCK_WAIT_TIMEOUT.as_millis() as u64),
        })
    }
    /// Configure the default lock wait timeout used by `save_table_stats_checked`.
    pub fn set_stats_lock_timeout(&self, timeout: std::time::Duration) {
        self.stats_lock_timeout_ms.store(
            timeout.as_millis().clamp(1, u64::MAX as u128) as u64,
            Ordering::Release,
        );
    }
    fn effective_stats_lock_timeout(&self) -> std::time::Duration {
        if let Ok(ms) = simpledb_txn::SESSION_LOCK_WAIT_TIMEOUT_MS.try_with(|v| *v) {
            return std::time::Duration::from_millis(ms);
        }
        std::time::Duration::from_millis(self.stats_lock_timeout_ms.load(Ordering::Acquire))
    }
    #[allow(clippy::too_many_arguments)]
    async fn cached_opt<V: Clone, Fut: Future<Output = DbResult<Option<V>>>>(
        &self, tid: TenantId, key: CatKey, tx: Option<&Transaction>,
        as_of: Option<Lsn>, extract: fn(CatVal) -> Option<V>, wrap: fn(V) -> CatVal, load: impl FnOnce() -> Fut,
    ) -> DbResult<Option<V>> {
        let (base_ep, ok) = self.cache_st(tid, tx, as_of); let ep = self.cache_epoch(tid, &key, base_ep);
        if ok && let Some((cep, val)) = self.cache.get(&key) && cep == ep && let Some(v) = extract(val)
        { return Ok(Some(v)); }
        let val = load().await?; if let Some(ref f) = val {
            let (base_ep2, ok2) = self.cache_st(tid, tx, as_of);
            if ok && ok2 && self.cache_epoch(tid, &key, base_ep2) == ep { self.cache.insert(key, (ep, wrap(f.clone()))); }
        }
        Ok(val)
    }
    async fn list_sorted<T: for<'de> Deserialize<'de>>(
        &self, tid: TenantId, pfx: &[u8], tx: Option<&Transaction>, as_of: Option<Lsn>, kf: fn(&T) -> &str,
    ) -> DbResult<Vec<T>> {
        let (end, sc) = (prefix_end(pfx).unwrap(), self.scoped(tid)); let raw = match (as_of, tx) {
            (Some(l), _) => sc.scan(pfx, &end, l).await?, (None, Some(t)) => t.scan_snapshot(&self.engine, &sc, pfx, &end).await?,
            (None, None) => sc.scan(pfx, &end, self.engine.visible_lsn()).await?,
        }; let mut out: Vec<T> = raw.into_iter().map(|(_, v)| dec_json(&v)).collect::<DbResult<_>>()?; out.sort_by(|a, b| kf(a).cmp(kf(b))); Ok(out)
    }
    async fn list_in_db_at<T: for<'de> Deserialize<'de>>(
        &self, tid: TenantId, db: &str, tx: Option<&Transaction>, as_of: Option<Lsn>, pfx: fn(TenantId, DatabaseId) -> Bytes, kf: fn(&T) -> &str,
    ) -> DbResult<Vec<T>> {
        let d = self.get_database_at(tid, db, tx, as_of).await?.ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        self.list_sorted(tid, &pfx(tid, d.db_id), tx, as_of, kf).await
    }
    async fn put_and_bump(&self, tid: TenantId, k: Bytes, v: &impl Serialize, tx: &mut Transaction, lm: &LockManager) -> DbResult<()> { tx.put(&self.engine, &self.scoped(tid), lm, k, enc_json(v)?).await?; self.bump_ver(tid, tx, lm).await?; Ok(()) }
    async fn update_auto_inc(
        &self, tid: TenantId, tbl_id: TableId, f: impl Fn(&AutoIncState) -> DbResult<(u64, Option<u64>, Option<u64>)>,
    ) -> DbResult<u64> {
        let cell = self.auto_inc.entry((tid, tbl_id))
            .or_insert_with(|| { let init = AutoIncState { next_val: Some(1), persisted_hi: 0, loaded: false, epoch: None }; Arc::new(AsyncMutex::new(init)) })
            .value().clone();
        let (mut st, sc, sk) = (cell.lock().await, self.scoped(tid), encode_seq_key(tid, tbl_id));
        let epoch = self.engine.sequence_epoch();
        // Other SQL frontends can reserve intervening blocks. Refresh at block
        // boundaries (or a schema reset), then let MVCC reject a racing reserve.
        if !st.loaded || st.epoch != epoch || (epoch.is_some() && f(&st)?.1.is_some()) {
            st.persisted_hi = dec_u64(sc.get(&sk, self.engine.visible_lsn()).await?, 0); st.next_val = st.persisted_hi.checked_add(1);
            st.loaded = true; st.epoch = epoch;
        }
        let (ret, new_hi, next_val) = f(&st)?; if let Some(hi) = new_hi {
            st.loaded = false; sc.commit_ops(vec![WriteOp::Put { key: sk, value: le_u64(hi) }], Durability::Sync)
            .await?; (st.persisted_hi, st.loaded) = (hi, true);
        }
        st.next_val = next_val; Ok(ret)
    }
    cat_fns! { self;
        fn scoped(tid: TenantId) -> TenantScopedStorage => TenantScopedStorage::new(self.engine.clone(), tid);
        fn cache_epoch(tid: TenantId, key: &CatKey, base_ep: u64) -> u64 => { let tg = self.tenant_gen.get(&tid).map_or(0, |v| *v); let sg = match *key { CatKey::Stats(t, _, tb) => self.table_stats_gen.get(&(t, tb)).map_or(0, |v| *v).wrapping_add(self.engine.stats_meta_epoch()), _ => 0 }; base_ep.wrapping_mul(0x9e3779b97f4a7c15) ^ tg.wrapping_mul(0xbf58476d1ce4e5b9) ^ sg.wrapping_mul(0x94d049bb133111eb) };
        fn cache_st(tid: TenantId, tx: Option<&Transaction>, as_of: Option<Lsn>) -> (u64, bool) => { let (ep, clsn) = self.engine.tenant_catalog_meta(tid); let ok = match (as_of, tx) { (Some(l), _) => l >= clsn, (None, Some(t)) => t.write_buffer.catalog_write_count() == 0 && t.effective_read_ts(&self.engine) >= clsn, (None, None) => self.engine.visible_lsn() >= clsn }; (ep, ok) };
        static fn staged_sequence(tx: &Transaction, table: TableId) -> DbResult<Option<u64>> => { if tx.write_buffer.catalog_write_count() == 0 { return Ok(None); } let Some(Some(raw)) = tx.write_buffer.get(&encode_seq_key(tx.tenant_id, table))? else { return Ok(None); }; let arr: [u8; 8] = raw.as_ref().try_into().map_err(|_| DbError::Corruption("bad sequence".into()))?; Ok(Some(u64::from_le_bytes(arr))) };
        async fn cleanup_table_meta(tid: TenantId, db_id: DatabaseId, ts: &TableSchema, tx: &mut Transaction, lm: &LockManager, vis: Lsn) -> DbResult<()> => { tx.delete_metadata_unchecked(lm, encode_table_stats_key(tid, db_id, ts.table_id)).await?; tx.delete_metadata_unchecked(lm, encode_seq_key(tid, ts.table_id)).await?; for idx in ts.indexes.iter().filter(|i| matches!(i.kind, IndexKind::Inverted(_))) { let jp = encode_jpath_prefix(tid, ts.table_id, idx.index_id); for (jk, _) in self.scan_pfx(tid, tx, &jp, vis).await? { tx.delete_metadata_unchecked(lm, jk).await?; } tx.delete_metadata_unchecked(lm, encode_jpath_seq_key(tid, ts.table_id, idx.index_id)).await?; } Ok(()) };
        async fn read_key(tid: TenantId, key: &[u8], tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<Bytes>> => { let sc = self.scoped(tid); match (as_of, tx) { (Some(l), _) => sc.get(key, l).await, (None, Some(t)) => t.get_snapshot(&self.engine, &sc, key).await, (None, None) => sc.get(key, self.engine.visible_lsn()).await } };
        async fn scan_pfx(tid: TenantId, tx: &Transaction, pfx: &[u8], vis: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> => tx.scan_at(&self.scoped(tid), pfx, &prefix_end(pfx).unwrap(), vis).await;
        async fn lock_ex(tid: TenantId, k: Bytes, tx: &mut Transaction, lm: &LockManager) -> DbResult<Option<Bytes>> => tx.lock_and_get_latest(&self.engine, &self.scoped(tid), lm, k, LockMode::Exclusive).await;
        async fn read_latest_in_tx(tid: TenantId, k: &Bytes, tx: &mut Transaction, lm: &LockManager) -> DbResult<Option<Bytes>> => { tx.acquire_lock(lm, k.clone(), LockMode::Exclusive).await?; match tx.write_buffer.get(k)? { Some(v) => Ok(v), None => self.scoped(tid).get(k, self.engine.visible_lsn()).await } };
        async fn alloc_object_id(tid: TenantId, tx: &mut Transaction, lm: &LockManager) -> DbResult<u32> => { let k = encode_next_object_id_key(tid); let cur = dec_u32(self.read_latest_in_tx(tid, &k, tx, lm).await?, 2); if cur >= 1 << 31 { return Err(DbError::DataOutOfRange("local object ID overflow".into())); } let nxt = cur.checked_add(1).ok_or_else(|| DbError::DataOutOfRange("catalog object_id overflow".into()))?; tx.put_metadata_unchecked(lm, k, le_u32(nxt)).await?; Ok(cur) };
        async fn bump_object_id_floor(tid: TenantId, used_id: u32, tx: &mut Transaction, lm: &LockManager) -> DbResult<()> => { let k = encode_next_object_id_key(tid); let cur = dec_u32(self.read_latest_in_tx(tid, &k, tx, lm).await?, 2); let min_next = used_id.saturating_add(1); if cur < min_next { tx.put_metadata_unchecked(lm, k, le_u32(min_next)).await?; } Ok(()) };
        async fn bump_ver(tid: TenantId, tx: &mut Transaction, lm: &LockManager) -> DbResult<u64> => { let k = encode_catalog_version_key(tid); let nxt = dec_u64(self.read_latest_in_tx(tid, &k, tx, lm).await?, 1).saturating_add(1); tx.put_metadata_unchecked(lm, k, le_u64(nxt)).await?; Ok(nxt) };
        async fn lock_db_shared(tid: TenantId, db: &str, tx: &mut Transaction, lm: &LockManager) -> DbResult<Option<DatabaseSchema>> => { let l = ascii_lower_cow(db); if l == DEFAULT_DATABASE { return Ok(Some(default_db())); } tx.lock_and_get_latest(&self.engine, &self.scoped(tid), lm, encode_db_key(tid, &l), LockMode::Shared).await?.map(|b| dec_json(&b)).transpose() };
        async fn require_db_shared(tid: TenantId, db: &str, tx: &mut Transaction, lm: &LockManager) -> DbResult<DatabaseSchema> => self.lock_db_shared(tid, db, tx, lm).await?.ok_or_else(|| DbError::DatabaseNotFound(db.into()));
        async fn stage_sequence(tid: TenantId, table: TableId, start: u64, tx: &mut Transaction, lm: &LockManager) -> DbResult<()> => { self.auto_inc.remove(&(tid, table)); tx.put_metadata_unchecked(lm, encode_seq_key(tid, table), le_u64(start.saturating_sub(1))).await };
        async fn commit_stats(tid: TenantId, stats: TableStats) -> DbResult<Arc<TableStats>> => { let sk = encode_table_stats_key(tid, stats.db_id, stats.table_id); self.scoped(tid).commit_ops(vec![WriteOp::Put { key: sk, value: enc_json(&stats)? }], Durability::Sync).await?; self.cache.invalidate(&CatKey::Stats(tid, stats.db_id, stats.table_id)); Ok(Arc::new(stats)) };
        fn path_cell(tid: TenantId, tbl: TableId, idx: IndexId) -> Arc<PathDictEntry> => self.path_dicts.entry((tid, tbl, idx)).or_insert_with(|| { let ep = self.engine.tenant_catalog_meta(tid).0; Arc::new(PathDictEntry { fast_read: SyncRwLock::new((ep, 0, HashMap::new())), inv_gen: AtomicU64::new(0), alloc_mu: AsyncMutex::new(PathAllocState { next_id: 1, loaded: false, epoch: ep, inv_gen: 0, map: HashMap::new() }) }) }).value().clone();
        pub async fn catalog_version(tid: TenantId, tx: Option<&Transaction>) -> DbResult<u64> => Ok(cached_val!(self, tid, tx, None, CatKey::Ver(tid), Ver, || async { Ok(Some(dec_u64(self.read_key(tid, &encode_catalog_version_key(tid), tx, None).await?, 1))) })?.unwrap());
        pub async fn get_database(tid: TenantId, db: &str, tx: Option<&Transaction>) -> DbResult<Option<DatabaseSchema>> => self.get_database_at(tid, db, tx, None).await;
        pub async fn get_database_at(tid: TenantId, db: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<DatabaseSchema>> => { let l = db.to_ascii_lowercase(); cached_val!(self, tid, tx, as_of, CatKey::Db(tid, l.clone()), Db, || async { Ok(match self.read_key(tid, &encode_db_key(tid, &l), tx, as_of).await? { Some(b) => Some(dec_json(&b)?), None if l == DEFAULT_DATABASE => Some(default_db()), None => None }) }) };
        pub async fn list_databases(tid: TenantId, tx: Option<&Transaction>) -> DbResult<Vec<DatabaseSchema>> => self.list_databases_at(tid, tx, None).await;
        pub async fn list_databases_at(tid: TenantId, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<DatabaseSchema>> => { let mut dbs: Vec<DatabaseSchema> = self.list_sorted(tid, &encode_db_prefix(tid), tx, as_of, |d: &DatabaseSchema| &d.name).await?; if !dbs.iter().any(|d| d.name == DEFAULT_DATABASE) { dbs.push(default_db()); dbs.sort_by(|a, b| a.name.cmp(&b.name)); } Ok(dbs) };
        pub async fn create_database(tid: TenantId, db: &str, if_ne: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<DatabaseSchema> => { let l = db.to_ascii_lowercase(); if l == "information_schema" { return Err(DbError::Forbidden("cannot create reserved database 'information_schema'".into())); } let k = encode_db_key(tid, &l); if let Some(ex) = self.lock_ex(tid, k.clone(), tx, lm).await? { return if if_ne { dec_json(&ex) } else { Err(DbError::DatabaseExists(l)) }; } if l == DEFAULT_DATABASE && !if_ne { return Err(DbError::DatabaseExists(l)); } let db_id = if l == DEFAULT_DATABASE { 1 } else { self.alloc_object_id(tid, tx, lm).await? }; let s = DatabaseSchema { db_id, name: l }; self.put_and_bump(tid, k, &s, tx, lm).await?; Ok(s) };
        pub async fn drop_database(tid: TenantId, db: &str, if_ex: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<()> => self.drop_database_returning_table_ids(tid, db, if_ex, tx, lm).await.map(|_| ());
        pub fn get_table_cached(tid: TenantId, db: &str, tbl: &str) -> Option<Arc<TableSchema>> => {
            let (ldb, lt) = (db.to_ascii_lowercase(), tbl.to_ascii_lowercase());
            let (base_ep, clsn) = self.engine.tenant_catalog_meta(tid);
            if self.engine.visible_lsn() < clsn {
                return None;
            }
            let ck = CatKey::Tbl(tid, ldb, lt);
            let ep = self.cache_epoch(tid, &ck, base_ep);
            match self.cache.get(&ck) {
                Some((cep, CatVal::Tbl(arc))) if cep == ep => Some(arc),
                _ => None,
            }
        };
        pub async fn get_table_arc(tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>) -> DbResult<Option<Arc<TableSchema>>> => self.get_table_arc_at(tid, db, tbl, tx, None).await;
        pub async fn get_local_table_arc_at(tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<Arc<TableSchema>>> => check_local(self.get_table_arc_at(tid, db, tbl, tx, as_of).await?);
        pub async fn get_table_arc_at(tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<Arc<TableSchema>>> => { let (ldb, lt) = (db.to_ascii_lowercase(), tbl.to_ascii_lowercase()); self.table_locks.check(tid, &ldb, &lt, false)?; cached_val!(self, tid, tx, as_of, CatKey::Tbl(tid, ldb.clone(), lt.clone()), Tbl, || async { let Some(d) = self.get_database_at(tid, &ldb, tx, as_of).await? else { return Ok(None); }; self.read_key(tid, &encode_table_key(tid, d.db_id, &lt), tx, as_of).await?.map(|b| dec_json(&b).map(Arc::new)).transpose() }) };
        pub async fn get_table(tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>) -> DbResult<Option<TableSchema>> => self.get_table_at(tid, db, tbl, tx, None).await;
        pub async fn get_table_at(tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<TableSchema>> => Ok(self.get_table_arc_at(tid, db, tbl, tx, as_of).await?.map(|a| (*a).clone()));
        pub async fn get_table_with_partition_at(tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<TableSchema>> => {
            let Some(mut s) = self.get_table_at(tid, db, tbl, tx, as_of).await? else { return Ok(None); };
            self.rehydrate_partition(tid, &mut s)?;
            Ok(Some(s))
        };
        pub async fn list_tables_with_partition_at(tid: TenantId, db: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<TableSchema>> => {
            let mut tables = self.list_tables_at(tid, db, tx, as_of).await?;
            for s in &mut tables { self.rehydrate_partition(tid, s)?; }
            Ok(tables)
        };
        fn rehydrate_partition(tid: TenantId, schema: &mut TableSchema) -> DbResult<()> => {
            if schema.partition.is_none()
                && let Some(raw) = self.engine.table_partition_meta_json(tid, schema.table_id)
            {
                let (part, pg) = serde_json::from_str::<(crate::partition::PartitionSpec, Option<String>)>(&raw)
                    .map_err(|e| DbError::Corruption(format!(
                        "corrupt partition metadata JSON for table '{}' (table_id={}): {e}",
                        schema.name, schema.table_id
                    )))?;
                schema.partition = Some(part);
                if schema.partition_group.is_none() {
                    schema.partition_group = pg;
                }
            }
            Ok(())
        };
        pub async fn get_table_for_update(tid: TenantId, db: &str, tbl: &str, tx: &mut Transaction, lm: &LockManager) -> DbResult<Option<TableSchema>> => self.lock_table_schema(tid, db, tbl, tx, lm, true).await;
        pub async fn lock_table_schema(tid: TenantId, db: &str, tbl: &str, tx: &mut Transaction, lm: &LockManager, write: bool) -> DbResult<Option<TableSchema>> => { let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else { return Ok(None); }; let raw = self.lock_ex(tid, encode_table_key(tid, d.db_id, &tbl.to_ascii_lowercase()), tx, lm).await?; self.table_locks.check(tid, db, tbl, write)?; check_local(raw.map(|b| dec_json::<TableSchema>(&b)).transpose()?) };
        pub async fn list_tables(tid: TenantId, db: &str, tx: Option<&Transaction>) -> DbResult<Vec<TableSchema>> => self.list_tables_at(tid, db, tx, None).await;
        pub async fn list_tables_at(tid: TenantId, db: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<TableSchema>> => self.list_in_db_at(tid, db, tx, as_of, encode_table_db_prefix, |t: &TableSchema| &t.name).await;
        pub async fn list_inbound_fks(tid: TenantId, db: &str, parent: &str, tx: Option<&Transaction>) -> DbResult<Arc<Vec<(Arc<TableSchema>, ForeignKeyDef)>>> => { let (ldb, lp) = (db.to_ascii_lowercase(), parent.to_ascii_lowercase()); Ok(cached_val!(self, tid, tx, None, CatKey::InFk(tid, ldb.clone(), lp.clone()), InFk, || async { let mut out = Vec::new(); for tbl in self.list_tables(tid, &ldb, tx).await? { let ms: Vec<_> = tbl.foreign_keys.iter().filter(|f| f.ref_table.eq_ignore_ascii_case(&lp)).cloned().collect(); if !ms.is_empty() { let a = Arc::new(tbl); out.extend(ms.into_iter().map(|fk| (a.clone(), fk))); } } Ok(Some(Arc::new(out))) })?.unwrap()) };
        pub async fn list_inbound_fks_for_dml(tid: TenantId, db_id: DatabaseId, db: &str, parent: &str, tx: &Transaction) -> DbResult<Arc<Vec<(Arc<TableSchema>, ForeignKeyDef)>>> => { let (ldb, lp) = (db.to_ascii_lowercase(), parent.to_ascii_lowercase()); let ((base_ep, clsn), vis) = (self.engine.tenant_catalog_meta(tid), self.engine.visible_lsn()); let ck = CatKey::InFk(tid, ldb, lp.clone()); let (cache_ok, ep) = (tx.write_buffer.catalog_write_count() == 0 && vis >= clsn, self.cache_epoch(tid, &ck, base_ep)); if cache_ok && let Some((cep, CatVal::InFk(val))) = self.cache.get(&ck) && cep == ep { tx.observe_read_ts(vis); return Ok(val); } let tbp = encode_table_db_prefix(tid, db_id); let mut out = Vec::new(); for (_, raw) in self.scan_pfx(tid, tx, &tbp, vis).await? { if let Ok(tbl) = dec_json::<TableSchema>(&raw) { let ms: Vec<_> = tbl.foreign_keys.iter().filter(|f| f.ref_table.eq_ignore_ascii_case(&lp)).cloned().collect(); if !ms.is_empty() { let a = Arc::new(tbl); out.extend(ms.into_iter().map(|fk| (a.clone(), fk))); } } } out.sort_by(|a, b| a.0.name.cmp(&b.0.name)); let arc = Arc::new(out); let (ep2, clsn2) = self.engine.tenant_catalog_meta(tid); if cache_ok && self.cache_epoch(tid, &ck, ep2) == ep && self.engine.visible_lsn() >= clsn2 { self.cache.insert(ck, (ep, CatVal::InFk(arc.clone()))); } Ok(arc) };
        pub async fn create_table(tid: TenantId, db: &str, s: TableSchema, if_ne: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<TableSchema> => self.create_table_with_auto_increment(tid, db, s, if_ne, None, tx, lm).await;
        pub async fn create_table_with_auto_increment(tid: TenantId, db: &str, s: TableSchema, if_ne: bool, start: Option<u64>, tx: &mut Transaction, lm: &LockManager) -> DbResult<TableSchema> => { let d = self.require_db_shared(tid, db, tx, lm).await?; let mut s = s; (s.name, s.db_id) = (s.name.to_ascii_lowercase(), d.db_id); if s.schema_version == 0 { s.schema_version = 1; } let k = encode_table_key(tid, d.db_id, &s.name); if let Some(ex) = self.lock_ex(tid, k.clone(), tx, lm).await? { return if if_ne { dec_json(&ex) } else { Err(DbError::TableExists(s.name)) }; } if s.table_id == 0 { s.table_id = self.alloc_object_id(tid, tx, lm).await?; } else if s.table_id < (1 << 31) { self.bump_object_id_floor(tid, s.table_id, tx, lm).await?; } if let Some(st) = start && s.has_visible_auto_increment() { self.stage_sequence(tid, s.table_id, st, tx, lm).await?; } self.put_and_bump(tid, k, &s, tx, lm).await?; Ok(s) };
        pub async fn save_table_schema(tid: TenantId, s: &TableSchema, tx: &mut Transaction, lm: &LockManager) -> DbResult<()> => { let mut bumped = s.clone(); bumped.schema_version = bumped.schema_version.saturating_add(1).max(1); self.put_and_bump(tid, encode_table_key(tid, bumped.db_id, &bumped.name), &bumped, tx, lm).await };
        pub async fn reset_table_storage(tid: TenantId, s: TableSchema, tx: &mut Transaction, lm: &LockManager) -> DbResult<()> => { let mut s = s; self.cleanup_table_meta(tid, s.db_id, &s, tx, lm, self.engine.visible_lsn()).await?; self.invalidate_table_caches(tid, s.table_id); s.table_id = self.alloc_object_id(tid, tx, lm).await?; if s.columns.iter().any(|c| c.auto_increment) { self.stage_sequence(tid, s.table_id, 1, tx, lm).await?; } self.save_table_schema(tid, &s, tx, lm).await };
        pub async fn drop_table(tid: TenantId, db: &str, tbl: &str, if_ex: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<Option<TableSchema>> => { let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else { return if if_ex { Ok(None) } else { Err(DbError::DatabaseNotFound(db.into())) }; }; let (l, sc) = (tbl.to_ascii_lowercase(), self.scoped(tid)); let k = encode_table_key(tid, d.db_id, &l); let Some(ex) = self.lock_ex(tid, k.clone(), tx, lm).await? else { return if if_ex { Ok(None) } else { Err(DbError::TableNotFound(l)) }; }; let (s, vis) = (dec_json::<TableSchema>(&ex)?, self.engine.visible_lsn()); self.table_locks.check(tid, db, &l, true)?; tx.delete(&self.engine, &sc, lm, k).await?; self.cleanup_table_meta(tid, d.db_id, &s, tx, lm, vis).await?; let tp = encode_trigger_table_prefix(tid, d.db_id, &l); for (gk, _) in self.scan_pfx(tid, tx, &tp, vis).await? { tx.delete(&self.engine, &sc, lm, gk).await?; } self.bump_ver(tid, tx, lm).await?; Ok(Some(s)) };
        pub async fn create_view(tid: TenantId, db: &str, v: ViewSchema, or_rep: bool, if_ne: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<ViewSchema> => { let d = self.require_db_shared(tid, db, tx, lm).await?; let mut v = v; (v.db_id, v.name) = (d.db_id, v.name.to_ascii_lowercase()); let k = encode_view_key(tid, d.db_id, &v.name); if let Some(ex) = self.lock_ex(tid, k.clone(), tx, lm).await? { if if_ne && !or_rep { return dec_json(&ex); } if !or_rep { return Err(DbError::TableExists(v.name)); } } self.put_and_bump(tid, k, &v, tx, lm).await?; Ok(v) };
        pub async fn get_view_at(tid: TenantId, db: &str, v: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<ViewSchema>> => { let (ldb, lv) = (db.to_ascii_lowercase(), v.to_ascii_lowercase()); cached_val!(self, tid, tx, as_of, CatKey::View(tid, ldb.clone(), lv.clone()), View, || async { let Some(d) = self.get_database_at(tid, &ldb, tx, as_of).await? else { return Ok(None); }; self.read_key(tid, &encode_view_key(tid, d.db_id, &lv), tx, as_of).await?.map(|b| dec_json(&b)).transpose() }) };
        pub async fn list_views_at(tid: TenantId, db: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<ViewSchema>> => self.list_in_db_at(tid, db, tx, as_of, encode_view_db_prefix, |v: &ViewSchema| &v.name).await;
        pub async fn drop_view(tid: TenantId, db: &str, v: &str, if_ex: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<bool> => { let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else { return if if_ex { Ok(false) } else { Err(DbError::DatabaseNotFound(db.into())) }; }; let l = v.to_ascii_lowercase(); let k = encode_view_key(tid, d.db_id, &l); if self.lock_ex(tid, k.clone(), tx, lm).await?.is_none() { return if if_ex { Ok(false) } else { Err(DbError::TableNotFound(l)) }; } tx.delete(&self.engine, &self.scoped(tid), lm, k).await?; self.bump_ver(tid, tx, lm).await?; Ok(true) };
        pub async fn list_triggers_at(tid: TenantId, db: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<TriggerSchema>> => self.list_in_db_at(tid, db, tx, as_of, encode_trigger_db_prefix, |t: &TriggerSchema| &t.name).await;
        pub async fn list_triggers_for_dml(tid: TenantId, db: &str, tbl: &str, tx: &Transaction) -> DbResult<Arc<Vec<TriggerSchema>>> => { let (ldb, lt) = (db.to_ascii_lowercase(), tbl.to_ascii_lowercase()); let ((base_ep, clsn), vis) = (self.engine.tenant_catalog_meta(tid), self.engine.visible_lsn()); let ck = CatKey::Trig(tid, ldb.clone(), lt.clone()); let (cache_ok, ep) = (tx.write_buffer.catalog_write_count() == 0 && vis >= clsn, self.cache_epoch(tid, &ck, base_ep)); if cache_ok && let Some((cep, CatVal::Trig(val))) = self.cache.get(&ck) && cep == ep { tx.observe_read_ts(vis); return Ok(val); } let db_opt = if ldb == DEFAULT_DATABASE { Some(default_db()) } else { tx.get_at(&self.scoped(tid), &encode_db_key(tid, &ldb), vis).await?.map(|b| dec_json(&b)).transpose()? }; let Some(d) = db_opt else { return Ok(Arc::new(Vec::new())); }; let tp = encode_trigger_table_prefix(tid, d.db_id, &lt); let mut out: Vec<TriggerSchema> = self.scan_pfx(tid, tx, &tp, vis).await?.into_iter().map(|(_, v)| dec_json(&v)).collect::<DbResult<_>>()?; out.sort_by(|a, b| a.name.cmp(&b.name)); let arc = Arc::new(out); let (ep2, clsn2) = self.engine.tenant_catalog_meta(tid); if cache_ok && self.cache_epoch(tid, &ck, ep2) == ep && self.engine.visible_lsn() >= clsn2 { self.cache.insert(ck, (ep, CatVal::Trig(arc.clone()))); } Ok(arc) };
        pub async fn get_auto_increment_persisted_hi_at(tid: TenantId, tbl_id: TableId, as_of: Lsn) -> DbResult<u64> => Ok(dec_u64(self.scoped(tid).get(&encode_seq_key(tid, tbl_id), as_of).await?, 0));
        pub async fn show_next_auto_increment(tid: TenantId, table: TableId, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<u64> => { if let Some(tx) = tx && let Some(hi) = Self::staged_sequence(tx, table)? { return Ok(hi.saturating_add(1)); } if as_of.is_none() && let Some(c) = self.auto_inc.get(&(tid, table)).map(|e| e.value().clone()) { let st = c.lock().await; if st.loaded && st.epoch == self.engine.sequence_epoch() { return Ok(st.next_val.unwrap_or(u64::MAX)); } } let at = as_of.unwrap_or_else(|| self.engine.visible_lsn()); Ok(self.get_auto_increment_persisted_hi_at(tid, table, at).await?.saturating_add(1)) };
        pub async fn advance_reset_sequence(tx: &mut Transaction, lm: &LockManager, table: TableId, explicit: Option<u64>) -> DbResult<Option<u64>> => { let Some(hi) = Self::staged_sequence(tx, table)? else { return Ok(None); }; let v = match explicit { Some(n) => n, None => hi.checked_add(1).ok_or_else(|| DbError::DataOutOfRange("AUTO_INCREMENT sequence exhausted".into()))? }; if v > hi { tx.put_metadata_unchecked(lm, encode_seq_key(tx.tenant_id, table), le_u64(v)).await?; } Ok(Some(v)) };
        pub async fn next_auto_increment(tid: TenantId, tbl_id: TableId, explicit: Option<u64>) -> DbResult<u64> => self.update_auto_inc(tid, tbl_id, |st| { let (a, hi) = match explicit { Some(ev) => (ev, (ev > st.persisted_hi).then(|| ev.saturating_add(AUTO_INC_BLOCK))), None => { let n = st.next_val.ok_or_else(|| DbError::DataOutOfRange("AUTO_INCREMENT sequence exhausted".into()))?; (n, (n > st.persisted_hi).then(|| n.saturating_add(AUTO_INC_BLOCK - 1))) } }; let nv = match explicit { None => a.checked_add(1), Some(ev) => st.next_val.zip(ev.checked_add(1)).map(|(c, n)| c.max(n)) }; Ok((a, hi, nv)) }).await;
        pub async fn raise_auto_increment(tid: TenantId, tbl_id: TableId, min_next: u64) -> DbResult<u64> => self.update_auto_inc(tid, tbl_id, |st| { let eff = st.next_val.map(|c| c.max(min_next.max(1))); let need = eff.map_or(u64::MAX, |n| n.saturating_sub(1)); Ok((eff.unwrap_or(u64::MAX), (need > st.persisted_hi).then_some(need), eff)) }).await;
        pub async fn lookup_path_id(tid: TenantId, tbl: TableId, idx: IndexId, p: &str, tx: Option<&Transaction>) -> DbResult<Option<PathId>> => self.lookup_path_id_at(tid, tbl, idx, p, tx, None).await;
        pub async fn lookup_path_id_at(tid: TenantId, tbl: TableId, idx: IndexId, p: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<PathId>> => { let (ep, clsn) = self.engine.tenant_catalog_meta(tid); if as_of.is_none() && self.engine.visible_lsn() >= clsn && let Some(c) = self.path_dicts.get(&(tid, tbl, idx)).map(|e| e.value().clone()) { let ig = c.inv_gen.load(Ordering::Acquire); let r = c.fast_read.read(); if r.0 == ep && r.1 == ig && let Some(&id) = r.2.get(p) { return Ok(Some(id)); } } let cell_before = self.path_dicts.get(&(tid, tbl, idx)).map(|e| e.value().inv_gen.load(Ordering::Acquire)); let vis = as_of.unwrap_or_else(|| { let v = self.engine.visible_lsn(); if let Some(t) = tx { t.observe_read_ts(v); } v }); let raw = self.scoped(tid).get(&encode_jpath_key(tid, tbl, idx, p), vis).await?; if let Some(raw) = raw.filter(|r| r.len() == 4) { let pid = u32::from_le_bytes(raw.as_ref().try_into().unwrap()); let (ep2, clsn2) = self.engine.tenant_catalog_meta(tid); if as_of.is_none() && ep2 == ep && vis >= clsn2 { let cell = self.path_cell(tid, tbl, idx); let ig = cell.inv_gen.load(Ordering::Acquire); if cell_before.is_none_or(|b| b == ig) { let mut w = cell.fast_read.write(); if w.0 != ep || w.1 != ig { (w.0, w.1, w.2) = (ep, ig, HashMap::new()); } w.2.entry(p.into()).or_insert(pid); } } return Ok(Some(pid)); } Ok(None) };
        pub async fn get_or_alloc_path_id(tid: TenantId, tbl: TableId, idx: IndexId, p: &str, _tx: &mut Transaction, _lm: &LockManager) -> DbResult<PathId> => Ok(self.get_or_alloc_path_ids_batch(tid, tbl, idx, &[p]).await?[0]);
        pub async fn get_table_stats(tid: TenantId, db_id: DatabaseId, tbl_id: TableId) -> DbResult<Option<Arc<TableStats>>> => Ok(cached_val!(self, tid, None, None, CatKey::Stats(tid, db_id, tbl_id), Stats, || async { Ok(Some(self.scoped(tid).get(&encode_table_stats_key(tid, db_id, tbl_id), self.engine.visible_lsn()).await?.map(|r| dec_json(&r).map(Arc::new)).transpose()?)) })?.flatten());
        pub async fn save_table_stats(tid: TenantId, stats: TableStats) -> DbResult<Arc<TableStats>> => self.commit_stats(tid, stats).await;
        pub async fn save_table_stats_checked(tid: TenantId, table_name: &str, expected_col_ids: &[u16], stats: TableStats, lm: &LockManager) -> DbResult<Option<Arc<TableStats>>> => {
            let to = self.effective_stats_lock_timeout();
            self.save_table_stats_checked_with_timeout(tid, table_name, expected_col_ids, stats, lm, to).await
        };
        pub async fn save_table_stats_checked_with_timeout(tid: TenantId, table_name: &str, expected_col_ids: &[u16], stats: TableStats, lm: &LockManager, to: std::time::Duration) -> DbResult<Option<Arc<TableStats>>> => { let (tx_id, tkey, skey) = (uuid::Uuid::new_v4(), encode_table_key(tid, stats.db_id, &table_name.to_ascii_lowercase()), encode_table_stats_key(tid, stats.db_id, stats.table_id)); let mut g = LockRel(lm, tx_id, Vec::with_capacity(2)); lm.lock(tx_id, tkey.clone(), LockMode::Shared, to).await?; g.2.push(tkey.clone()); let Some(raw) = self.scoped(tid).get(&tkey, self.engine.visible_lsn()).await? else { return Ok(None); }; let cur: TableSchema = dec_json(&raw)?; if cur.table_id != stats.table_id || !cur.columns.iter().map(|c| c.col_id).eq(expected_col_ids.iter().copied()) { return Ok(None); } lm.lock(tx_id, skey.clone(), LockMode::Exclusive, to).await?; g.2.push(skey); Ok(Some(self.commit_stats(tid, stats).await?)) };
        pub async fn save_table_stats_in_tx(tid: TenantId, stats: TableStats, tx: &mut Transaction, lm: &LockManager) -> DbResult<Arc<TableStats>> => { tx.put_metadata_unchecked(lm, encode_table_stats_key(tid, stats.db_id, stats.table_id), enc_json(&stats)?).await?; self.cache.invalidate(&CatKey::Stats(tid, stats.db_id, stats.table_id)); Ok(Arc::new(stats)) };
        pub async fn delete_table_stats_in_tx(tid: TenantId, db_id: DatabaseId, tbl_id: TableId, tx: &mut Transaction, lm: &LockManager) -> DbResult<()> => { tx.delete_metadata_unchecked(lm, encode_table_stats_key(tid, db_id, tbl_id)).await?; self.cache.invalidate(&CatKey::Stats(tid, db_id, tbl_id)); Ok(()) };
        pub fn invalidate_index_path_dict(tid: TenantId, tbl_id: TableId, idx_id: IndexId) => { self.path_dicts.remove_if(&(tid, tbl_id, idx_id), |_, v| { v.inv_gen.fetch_add(1, Ordering::AcqRel); let mut w = v.fast_read.write(); w.0 = 0; w.2.clear(); Arc::strong_count(v) == 1 }); };
        pub fn invalidate_table_caches(tid: TenantId, tbl_id: TableId) => { self.auto_inc.remove(&(tid, tbl_id)); if !self.path_dicts.is_empty() { self.path_dicts.retain(|&(t, tb, _), v| { if t == tid && tb == tbl_id { v.inv_gen.fetch_add(1, Ordering::AcqRel); let mut w = v.fast_read.write(); w.0 = 0; w.2.clear(); Arc::strong_count(v) > 1 } else { true } }); } if self.table_stats_gen.len() >= 65_536 { self.cache.invalidate_all(); self.table_stats_gen.clear(); self.tenant_gen.entry(tid).and_modify(|g| *g = g.wrapping_add(1)).or_insert(1); } self.table_stats_gen.entry((tid, tbl_id)).and_modify(|g| *g = g.wrapping_add(1)).or_insert(1); };
        pub fn invalidate_tenant_caches(tid: TenantId) => { self.tenant_gen.entry(tid).and_modify(|g| *g = g.wrapping_add(1)).or_insert(1); if !self.auto_inc.is_empty() { self.auto_inc.retain(|&(t, _), _| t != tid); } if !self.path_dicts.is_empty() { self.path_dicts.retain(|&(t, _, _), v| { if t == tid { v.inv_gen.fetch_add(1, Ordering::AcqRel); let mut w = v.fast_read.write(); w.0 = 0; w.2.clear(); Arc::strong_count(v) > 1 } else { true } }); } if !self.table_stats_gen.is_empty() { self.table_stats_gen.retain(|&(t, _), _| t != tid); } };
    }
    pub async fn drop_database_returning_table_ids(
        &self, tid: TenantId, db: &str, if_ex: bool, tx: &mut Transaction, lm: &LockManager,
    ) -> DbResult<Vec<TableId>> {
        let l = db.to_ascii_lowercase();
        if l == DEFAULT_DATABASE || l == "information_schema" { return Err(DbError::Forbidden(format!("cannot drop built-in database '{l}'"))); }
        let k = encode_db_key(tid, &l); let Some(ex) = self.lock_ex(tid, k.clone(), tx, lm).await? else {
            return if if_ex { Ok(Vec::new()) } else { Err(DbError::DatabaseNotFound(l)) };
        }; let (d, vis, mut dropped) = (dec_json::<DatabaseSchema>(&ex)?, self.engine.visible_lsn(), Vec::new());
        for (ck, cv) in self.scan_pfx(tid, tx, &encode_table_db_prefix(tid, d.db_id), vis).await?
        {
            let ts = dec_json::<TableSchema>(&cv)?; if ts.partition.is_some() {
                return Err(DbError::Unsupported("drop partitioned tables through the Router before dropping this database".into()));
            }
            self.table_locks.check(tid, db, &ts.name, true)?; tx.delete_metadata_unchecked(lm, ck).await?;
            dropped.push(ts.table_id); self.cleanup_table_meta(tid, d.db_id, &ts, tx, lm, vis).await?;
        }
        for p in [encode_view_db_prefix(tid, d.db_id), encode_trigger_db_prefix(tid, d.db_id)] {
            for (ck, _) in self.scan_pfx(tid, tx, &p, vis).await? { tx.delete_metadata_unchecked(lm, ck).await?; }
        }
        tx.delete(&self.engine, &self.scoped(tid), lm, k).await?; self.bump_ver(tid, tx, lm).await?; Ok(dropped)
    }
    pub async fn get_table_for_dml(
        &self, tid: TenantId, db: &str, tbl: &str, tx: &mut Transaction, lm: &LockManager,
    ) -> DbResult<Option<Arc<TableSchema>>> {
        // In native mode every autocommit statement is already pinned to an M-fenced schema
        // version, so serve a validated cached Arc<TableSchema> without LockManager contention
        // or cloning the raw catalog JSON on every DML statement.
        if self.engine.is_snapshot_catalog_fenced()
            && tx.write_buffer.catalog_write_count() == 0
            && tx.commit_receipt_id.is_some()
        {
            let (ldb, ltbl) = (db.to_ascii_lowercase(), tbl.to_ascii_lowercase());
            let (base_ep, clsn) = self.engine.tenant_catalog_meta(tid);
            if tx.isolation == IsolationLevel::ReadCommitted || clsn <= tx.read_ts {
                let ck = CatKey::Tbl(tid, ldb, ltbl);
                let ep = self.cache_epoch(tid, &ck, base_ep);
                if let Some((ce, CatVal::Tbl(arc))) = self.cache.get(&ck)
                    && ce == ep
                {
                    self.table_locks.check(tid, db, tbl, true)?;
                    return check_local(Some(arc));
                }
            }
        }
        let db_k = (!db.eq_ignore_ascii_case(DEFAULT_DATABASE)).then(|| encode_db_key(tid, &ascii_lower_cow(db)));
        let had_db = db_k.as_ref().is_some_and(|k| tx.held_locks.contains_key(k)); let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else {
            // BUG-62: release provisional Shared DB lock when database does not exist.
            if !had_db && let Some(ref dk) = db_k { tx.unlock_provisional(lm, dk); }
            return Ok(None);
        }; let (ldb, ltbl, sc) = (d.name, tbl.to_ascii_lowercase(), self.scoped(tid));
        let k = encode_table_key(tid, d.db_id, &ltbl); let had_tbl = tx.held_locks.contains_key(&k); let rel_prov = |tx: &mut Transaction| {
            if !had_tbl { tx.unlock_provisional(lm, &k); }
            if !had_db && let Some(ref dk) = db_k { tx.unlock_provisional(lm, dk); }
        }; let Some(raw) = tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Shared).await?
        else { rel_prov(tx); return Ok(None); }; if let Err(e) = self.table_locks.check(tid, db, tbl, true) { rel_prov(tx); return Err(e); }
        let (base_ep, clsn) = self.engine.tenant_catalog_meta(tid); let staged = tx.write_buffer.get(&k)?.is_some();
        if tx.isolation != IsolationLevel::ReadCommitted && clsn > tx.read_ts && !staged && sc
                .get_latest_commit_ts(&k, self.engine.visible_lsn()).await?.is_some_and(|c| c > tx.read_ts)
        { rel_prov(tx); return Err(DbError::WriteConflict(format!("table '{tbl}' schema changed concurrently; retry transaction"))); }
        let res = if !staged {
            let ck = CatKey::Tbl(tid, ldb, ltbl); let ep = self.cache_epoch(tid, &ck, base_ep);
            if let Some((ce, CatVal::Tbl(arc))) = self.cache.get(&ck) && ce == ep
            { check_local(Some(arc)) } else {
                let arc: Arc<TableSchema> = Arc::new(dec_json(&raw)?); let (ep2, clsn2) = self.engine.tenant_catalog_meta(tid);
                if self.cache_epoch(tid, &ck, ep2) == ep && self.engine.visible_lsn() >= clsn2 {
                    self.cache.insert(ck, (ep, CatVal::Tbl(arc.clone())));
                }
                check_local(Some(arc))
            }
        } else { check_local(Some(Arc::new(dec_json(&raw)?))) }; if res.is_err() { rel_prov(tx); }
        res
    }
    pub async fn rename_table(
        &self, tid: TenantId, db: &str, old_tbl: &str, new_tbl: &str, tx: &mut Transaction, lm: &LockManager,
    ) -> DbResult<TableSchema> {
        let d = self.require_db_shared(tid, db, tx, lm).await?;
        let (lo, ln, sc) = (old_tbl.to_ascii_lowercase(), new_tbl.to_ascii_lowercase(), self.scoped(tid));
        if lo == ln { return self.get_table_for_update(tid, db, old_tbl, tx, lm).await?.ok_or(DbError::TableNotFound(lo)); }
        let (ok, nk) = (encode_table_key(tid, d.db_id, &lo), encode_table_key(tid, d.db_id, &ln)); let (raw_old, raw_new) = if ok < nk {
            (self.lock_ex(tid, ok.clone(), tx, lm).await?, self.lock_ex(tid, nk.clone(), tx, lm).await?)
        } else { let b = self.lock_ex(tid, nk.clone(), tx, lm).await?; (self.lock_ex(tid, ok.clone(), tx, lm).await?, b) };
        self.table_locks.check(tid, db, &lo, true)?; self.table_locks.check(tid, db, &ln, true)?;
        let Some(raw) = raw_old else { return Err(DbError::TableNotFound(lo)); }; if raw_new.is_some() { return Err(DbError::TableExists(ln)); }
        let mut s: TableSchema = dec_json(&raw)?; check_local(Some(&s))?; let mut pks: Vec<Bytes> = s.foreign_keys
            .iter().map(|fk| fk.ref_table.to_ascii_lowercase()).filter(|rt| rt != &lo && rt != &ln).map(|rt| encode_table_key(tid, d.db_id, &rt))
            .collect();
        pks.sort(); pks.dedup(); for pk in pks { tx.acquire_lock(lm, pk, LockMode::Shared).await?; }
        s.name = ln.clone(); s.schema_version = s.schema_version.saturating_add(1).max(1); rewrite_fk_refs(&mut s.foreign_keys, &lo, &ln);
        tx.delete(&self.engine, &sc, lm, ok).await?; tx.put(&self.engine, &sc, lm, nk.clone(), enc_json(&s)?).await?;
        let (tbp, mut updated, mut has_in) = (encode_table_db_prefix(tid, d.db_id), HashSet::new(), s.has_inbound_fks); for pass in 0..RENAME_TABLE_MAX_PASSES {
            let mut cks = Vec::new(); for (ck, cv) in self.scan_pfx(tid, tx, &tbp, self.engine.visible_lsn()).await?
            {
                let Ok(cs) = dec_json::<TableSchema>(&cv) else { continue; }; if cs.table_id == s.table_id { continue; }
                if cs.foreign_keys.iter().any(|fk| fk.ref_table.eq_ignore_ascii_case(&lo)) && !updated.contains(&ck)
                { cks.push(ck); }
                if cs.foreign_keys.iter().any(|fk| fk.ref_table.eq_ignore_ascii_case(&ln))
                { has_in = true; }
            }
            if cks.is_empty() { break; }
            if pass + 1 == RENAME_TABLE_MAX_PASSES { return Err(DbError::WriteConflict("concurrent schema change during RENAME TABLE".into())); }
            cks.sort(); let mut rescan = false; for ck in cks {
                let Some(cv) = self.lock_ex(tid, ck.clone(), tx, lm).await? else { rescan = true; continue; };
                let mut cs: TableSchema = dec_json(&cv)?; self.table_locks.check(tid, db, &cs.name, true)?;
                if rewrite_fk_refs(&mut cs.foreign_keys, &lo, &ln) {
                    has_in = true; tx.put(&self.engine, &sc, lm, ck.clone(), enc_json(&cs)?).await?;
                }
                updated.insert(ck);
            }
            if !rescan { break; }
        }
        if has_in && !s.has_inbound_fks { s.has_inbound_fks = true; tx.put(&self.engine, &sc, lm, nk, enc_json(&s)?).await?; }
        let tp = encode_trigger_table_prefix(tid, d.db_id, &lo); for (gk, gv) in self.scan_pfx(tid, tx, &tp, self.engine.visible_lsn()).await?
        {
            let mut tr: TriggerSchema = dec_json(&gv)?; tr.table_name = ln.clone();
            tx.delete(&self.engine, &sc, lm, gk).await?; let tk = encode_trigger_key(tid, d.db_id, &ln, &tr.name);
            tx.put(&self.engine, &sc, lm, tk, enc_json(&tr)?).await?;
        }
        self.bump_ver(tid, tx, lm).await?; Ok(s)
    }
    pub async fn create_trigger(
        &self, tid: TenantId, db: &str, mut tr: TriggerSchema, or_rep: bool, tx: &mut Transaction, lm: &LockManager,
    ) -> DbResult<TriggerSchema> {
        let d = self.require_db_shared(tid, db, tx, lm).await?; tr.db_id = d.db_id;
        (tr.name, tr.table_name) = (tr.name.to_ascii_lowercase(), tr.table_name.to_ascii_lowercase());
        // BUG-62: lock DB-scoped trigger name key before uniqueness scan.
        tx.acquire_lock(lm, encode_trigger_key(tid, d.db_id, "", &tr.name), LockMode::Exclusive).await?;
        let mut tbl = self.get_table_for_update(tid, db, &tr.table_name, tx, lm).await?.ok_or_else(|| DbError::TableNotFound(tr.table_name.clone()))?;
        let (sc, k, dp) = (self.scoped(tid), encode_trigger_key(tid, d.db_id, &tr.table_name, &tr.name), encode_trigger_db_prefix(tid, d.db_id));
        let dup = || { Err(DbError::SemanticError(format!("trigger '{}' already exists", tr.name))) }; for (_, v) in self
            .scan_pfx(tid, tx, &dp, self.engine.visible_lsn()).await?
        {
            if let Ok(ex) = dec_json::<TriggerSchema>(&v) && ex.name.eq_ignore_ascii_case(&tr.name)
                && (!or_rep || !ex.table_name.eq_ignore_ascii_case(&tr.table_name))
            { return dup(); }
        }
        if self.lock_ex(tid, k.clone(), tx, lm).await?.is_some() && !or_rep { return dup(); }
        tx.put(&self.engine, &sc, lm, k, enc_json(&tr)?).await?; tbl.has_triggers = true; self.save_table_schema(tid, &tbl, tx, lm).await?; Ok(tr)
    }
    pub async fn drop_trigger(&self, tid: TenantId, db: &str, trig: &str, if_ex: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<bool> {
        let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else {
            return if if_ex { Ok(false) } else { Err(DbError::DatabaseNotFound(db.into())) };
        }; let (l, sc, dp) = (trig.to_ascii_lowercase(), self.scoped(tid), encode_trigger_db_prefix(tid, d.db_id));
        tx.acquire_lock(lm, encode_trigger_key(tid, d.db_id, "", &l), LockMode::Exclusive).await?; for _ in 0..DROP_TRIGGER_MAX_RETRIES {
            let mut found = None; for (k, v) in self.scan_pfx(tid, tx, &dp, self.engine.visible_lsn()).await?
            { let t: TriggerSchema = dec_json(&v)?; if t.name.eq_ignore_ascii_case(&l) { found = Some((k, t)); break; } }
            let Some((k, t)) = found else { break; }; let mut tbl_opt = self.get_table_for_update(tid, db, &t.table_name, tx, lm).await?;
            if self.lock_ex(tid, k.clone(), tx, lm).await?.is_none() { continue; }
            tx.delete(&self.engine, &sc, lm, k).await?; let tp = encode_trigger_table_prefix(tid, d.db_id, &t.table_name);
            let rem = self.scan_pfx(tid, tx, &tp, self.engine.visible_lsn()).await?;
            if let Some(ref mut tbl) = tbl_opt { tbl.has_triggers = !rem.is_empty(); self.save_table_schema(tid, tbl, tx, lm).await?; } else { self.bump_ver(tid, tx, lm).await?; }
            return Ok(true);
        }
        if if_ex { Ok(false) } else { Err(DbError::SemanticError(format!("trigger '{l}' does not exist"))) }
    }
    pub async fn get_or_alloc_path_ids_batch(&self, tid: TenantId, tbl: TableId, idx: IndexId, paths: &[&str]) -> DbResult<Vec<PathId>> {
        let cell = self.path_cell(tid, tbl, idx); let cur_ep = self.engine.tenant_catalog_meta(tid).0;
        let cur_ig = cell.inv_gen.load(Ordering::Acquire); {
            let (r, mut out) = (cell.fast_read.read(), Vec::with_capacity(paths.len())); let hit = r.0 == cur_ep
                && r.1 == cur_ig && paths.iter().all(|p| { r.2.get(*p).is_some_and(|&id| { out.push(id); true }) });
            if hit { return Ok(out); }
        }
        let multi_frontend = self.engine.sequence_epoch().is_some();
        let seq_key = encode_jpath_seq_key(tid, tbl, idx);
        let (mut g, sc) = (cell.alloc_mu.lock().await, self.scoped(tid));
        for conflict_attempt in 0..JPATH_ALLOC_CONFLICT_RETRIES {
            let need_refresh = multi_frontend && paths.iter().any(|p| !g.map.contains_key(*p));
            if need_refresh {
                g.loaded = false;
            }
            for attempt in 0..JPATH_LOAD_MAX_RETRIES {
                let ep_before = self.engine.tenant_catalog_meta(tid).0; let ig_before = cell.inv_gen.load(Ordering::Acquire);
                if g.loaded && g.epoch == ep_before && g.inv_gen == ig_before { break; }
                let (pfx, vis) = (encode_jpath_prefix(tid, tbl, idx), self.engine.visible_lsn());
                let scanned = sc.scan(&pfx, &prefix_end(&pfx).unwrap(), vis).await?;
                let seq_raw = sc.get(&seq_key, vis).await?;
                let (ep_after, clsn_after) = self.engine.tenant_catalog_meta(tid);
                let ig_after = cell.inv_gen.load(Ordering::Acquire); g.map.clear(); g.next_id = dec_u32(seq_raw, 1).max(1);
                for (k, v) in scanned {
                    if k.len() >= pfx.len() && v.len() == 4 {
                        let pid = u32::from_le_bytes(v.as_ref().try_into().unwrap()); g.map
                            .insert(String::from_utf8_lossy(&k[pfx.len()..]).into_owned(), pid);
                        g.next_id = g.next_id.max(pid.saturating_add(1));
                    }
                }
                // BUG-61 / INV-CAT-2: never stamp stale scan into fast_read or allocate from it
                // if catalog epoch or invalidation generation advanced concurrently.
                let loaded_ok = {
                    let mut w = cell.fast_read.write(); if ep_after == ep_before && ig_after == ig_before && vis >= clsn_after {
                        (g.loaded, g.epoch, g.inv_gen, w.0, w.1) = (true, ep_after, ig_after, ep_after, ig_after); w.2.clone_from(&g.map); true
                    } else { (g.loaded, g.epoch, g.inv_gen, w.0, w.1) = (false, 0, 0, 0, 0); w.2.clear(); false }
                }; if loaded_ok { break; }
                if attempt + 1 < JPATH_LOAD_MAX_RETRIES { tokio::task::yield_now().await; }
            }
            if !g.loaded { return Err(DbError::WriteConflict("concurrent catalog change during JSON path allocation; retry".into())); }
            let (mut ops, mut pend, mut out, mut loc, mut next_id) = (Vec::new(), Vec::new(), Vec::with_capacity(paths.len()), HashMap::new(), g.next_id);
            for &p in paths {
                if let Some(&id) = g.map.get(p).or_else(|| loc.get(p)) { out.push(id); } else {
                    let id = next_id.max(1); if g.map.len() + pend.len() >= MAX_JSON_PATHS_PER_INDEX || (id as usize) > MAX_JSON_PATHS_PER_INDEX
                    { return Err(DbError::QueryLimitExceeded("inverted index exceeded maximum distinct JSON paths (65536)".into())); }
                    next_id = id.checked_add(1).ok_or_else(|| { DbError::DataOutOfRange("inverted index path_id overflow".into()) })?;
                    ops.push(WriteOp::Put { key: encode_jpath_key(tid, tbl, idx, p), value: le_u32(id) }); pend.push((p.to_string(), id));
                    loc.insert(p, id); out.push(id);
                }
            }
            if ops.is_empty() {
                return Ok(out);
            }
            // CD-12: Commit a shared per-index counter key (`jpath_seq/<tbl>/<idx>`) alongside
            // new `jpath/` puts so MVCC strictly serializes cross-node PathId allocations.
            ops.push(WriteOp::Put { key: seq_key.clone(), value: le_u32(next_id) });
            g.loaded = false;
            // PERF-2: FIFO WAL commits persist jpath/ before subsequent Sync data commits.
            match sc.commit_ops(ops, Durability::Async).await {
                Ok(_) => {
                    g.next_id = next_id;
                    let ep_now = self.engine.tenant_catalog_meta(tid).0; let ig_now = cell.inv_gen.load(Ordering::Acquire);
                    let mut w = cell.fast_read.write(); if ep_now == g.epoch && ig_now == g.inv_gen && g.epoch != 0 {
                        if w.0 != ep_now || w.1 != ig_now { (w.0, w.1) = (ep_now, ig_now); w.2.clone_from(&g.map); }
                        for (p, id) in pend { w.2.insert(p.clone(), id); g.map.insert(p, id); }
                        g.loaded = true;
                    } else { w.0 = 0; w.2.clear(); }
                    return Ok(out);
                }
                Err(DbError::WriteConflict(_)) if conflict_attempt + 1 < JPATH_ALLOC_CONFLICT_RETRIES => {
                    {
                        let mut w = cell.fast_read.write();
                        w.0 = 0;
                        w.2.clear();
                    }
                    tokio::task::yield_now().await;
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(DbError::WriteConflict("concurrent JSON path allocation conflict; retry".into()))
    }
}
