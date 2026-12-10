use std::collections::HashMap; use std::future::Future; use std::hash::Hash; use std::sync::Arc; use bytes::Bytes; use dashmap::DashMap;
use moka::sync::Cache; use parking_lot::RwLock as SyncRwLock; use serde::Deserialize;
use simpledb_common::codec::{encode_catalog_version_key, encode_db_key, encode_db_prefix, encode_jpath_key, encode_jpath_prefix, encode_next_object_id_key, encode_seq_key, encode_table_db_prefix, encode_table_key, encode_table_stats_key, encode_trigger_db_prefix, encode_trigger_key, encode_trigger_table_prefix, encode_view_db_prefix, encode_view_key, prefix_end};
use simpledb_common::{DEFAULT_DATABASE, DatabaseId, DbError, DbResult, Durability, IndexId, IsolationLevel, Lsn, PathId, TableId, TenantId, dec_json, enc_json};
use simpledb_storage::{StorageEngine, TenantScopedStorage, WriteOp}; use simpledb_txn::{LockManager, LockMode, Transaction};
use tokio::sync::Mutex as AsyncMutex; use crate::schema::{DatabaseSchema, ForeignKeyDef, IndexKind, TableSchema, TableStats, TriggerSchema, ViewSchema};
const AUTO_INC_BLOCK: u64 = 1000;
struct AutoIncState { next_val: Option<u64>, persisted_hi: u64, loaded: bool }
struct PathDictEntry { fast_read: SyncRwLock<(u64, HashMap<String, PathId>)>, alloc_mu: AsyncMutex<(PathId, bool, u64)> }
type InboundFkList = Arc<Vec<(Arc<TableSchema>, ForeignKeyDef)>>; type ScopedKey = (TenantId, String, String); type StatsEntry = (u64, Option<Arc<TableStats>>);
pub struct CatalogManager { engine: Arc<dyn StorageEngine>, auto_inc: DashMap<(TenantId, TableId), Arc<AsyncMutex<AutoIncState>>>,
    path_dicts: DashMap<(TenantId, TableId, IndexId), Arc<PathDictEntry>>, version_cache: Cache<TenantId, (u64, u64)>,
    db_cache: Cache<(TenantId, String), (u64, DatabaseSchema)>, table_cache: Cache<ScopedKey, (u64, Arc<TableSchema>)>,
    views_cache: Cache<ScopedKey, (u64, ViewSchema)>, triggers_cache: Cache<ScopedKey, (u64, Arc<Vec<TriggerSchema>>)>,
    inbound_fk_cache: Cache<ScopedKey, (u64, InboundFkList)>,
    stats_cache: Cache<(TenantId, DatabaseId, TableId), StatsEntry>, }
fn mk_cache<K: Eq + Hash + Send + Sync + 'static, V: Clone + Send + Sync + 'static>(n: u64) -> Cache<K, V> { Cache::builder().max_capacity(n).build() }
impl CatalogManager { pub fn new(engine: Arc<dyn StorageEngine>) -> Arc<Self> {
        Arc::new(Self { engine, auto_inc: DashMap::new(), path_dicts: DashMap::new(), version_cache: mk_cache(8_192), db_cache: mk_cache(8_192), table_cache: mk_cache(32_768), views_cache: mk_cache(8_192), triggers_cache: mk_cache(8_192), inbound_fk_cache: mk_cache(8_192), stats_cache: mk_cache(16_384) })
        }
    #[inline] fn scoped(&self, tid: TenantId) -> TenantScopedStorage { TenantScopedStorage::new(self.engine.clone(), tid) }
    #[inline] fn cache_st(&self, tid: TenantId, tx: Option<&Transaction>, as_of: Option<Lsn>) -> (u64, bool) {
        let (ep, clsn) = self.engine.tenant_catalog_meta(tid); let ok = match (as_of, tx) {
            (Some(l), _) => l >= clsn,
            (None, Some(t)) => t.write_buffer.is_empty() && t.read_ts >= clsn, (None, None) => self.engine.visible_lsn() >= clsn, };
        (ep, ok) }
    async fn cached_opt<K, V, F, Fut>(&self, tid: TenantId, cache: &Cache<K, (u64, V)>, key: K, tx: Option<&Transaction>, as_of: Option<Lsn>, load: F) -> DbResult<Option<V>>
    where K: Eq + Hash + Clone + Send + Sync + 'static, V: Clone + Send + Sync + 'static, F: FnOnce() -> Fut, Fut: Future<Output = DbResult<Option<V>>> {
        let (ep, ok) = self.cache_st(tid, tx, as_of); if ok && let Some((cep, val)) = cache.get(&key) && cep == ep { return Ok(Some(val)); }
        let val = load().await?;
        if let Some(ref f) = val { let (ep2, ok2) = self.cache_st(tid, tx, as_of); if ok && ok2 && ep2 == ep { cache.insert(key, (ep, f.clone())); } }
        Ok(val) }
    async fn cached<K, V, F, Fut>(&self, tid: TenantId, cache: &Cache<K, (u64, V)>, key: K, tx: Option<&Transaction>, as_of: Option<Lsn>, load: F) -> DbResult<V>
    where K: Eq + Hash + Clone + Send + Sync + 'static, V: Clone + Send + Sync + 'static, F: FnOnce() -> Fut, Fut: Future<Output = DbResult<V>> {
        Ok(self.cached_opt(tid, cache, key, tx, as_of, || async { Ok(Some(load().await?)) }).await?.unwrap()) }
    async fn read_key(&self, tid: TenantId, key: &[u8], tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<Bytes>> {
        let sc = self.scoped(tid);
        if let Some(lsn) = as_of { return sc.get(key, lsn).await; }
        match tx { Some(t) => t.get_snapshot(&self.engine, &sc, key).await, None => sc.get(key, self.engine.visible_lsn()).await } }
    async fn list_sorted<T: for<'de> Deserialize<'de>>(&self, tid: TenantId, pfx: &[u8], tx: Option<&Transaction>, as_of: Option<Lsn>, kf: impl Fn(&T) -> &str) -> DbResult<Vec<T>> {
        let (end, sc) = (prefix_end(pfx).unwrap(), self.scoped(tid)); let raw = match (as_of, tx) {
            (Some(l), _) => sc.scan(pfx, &end, l).await?,
            (None, Some(t)) => t.scan_snapshot(&self.engine, &sc, pfx, &end).await?, (None, None) => sc.scan(pfx, &end, self.engine.visible_lsn()).await?,
            }; let mut out: Vec<T> = raw.into_iter().map(|(_, v)| dec_json(&v)).collect::<DbResult<_>>()?;
        out.sort_by(|a, b| kf(a).cmp(kf(b))); Ok(out) }
    pub async fn catalog_version(&self, tid: TenantId, tx: Option<&Transaction>) -> DbResult<u64> {
        self.cached(tid, &self.version_cache, tid, tx, None, || async {
            Ok(match self.read_key(tid, &encode_catalog_version_key(tid), tx, None).await? { Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()), _ => 1 })
            }).await } async fn alloc_object_id(&self, tid: TenantId, tx: &mut Transaction, lm: &LockManager) -> DbResult<u32> {
        let (sc, k) = (self.scoped(tid), encode_next_object_id_key(tid));
        let cur = match tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive).await? { Some(b) if b.len() == 4 => u32::from_le_bytes(b.as_ref().try_into().unwrap()), _ => 2 };
        tx.put(&self.engine, &sc, lm, k, Bytes::from((cur + 1).to_le_bytes().to_vec())).await?; Ok(cur) }
    async fn bump_ver(&self, tid: TenantId, tx: &mut Transaction, lm: &LockManager) -> DbResult<u64> {
        let (sc, k) = (self.scoped(tid), encode_catalog_version_key(tid));
        let nxt = match tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive).await? { Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()), _ => 1 } + 1;
        tx.put(&self.engine, &sc, lm, k, Bytes::from(nxt.to_le_bytes().to_vec())).await?; Ok(nxt) }
    pub async fn get_database(&self, tid: TenantId, db: &str, tx: Option<&Transaction>) -> DbResult<Option<DatabaseSchema>> { self.get_database_at(tid, db, tx, None).await }
    pub async fn get_database_at(&self, tid: TenantId, db: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<DatabaseSchema>> {
        let l = db.to_ascii_lowercase(); self.cached_opt(tid, &self.db_cache, (tid, l.clone()), tx, as_of, || async {
            Ok(match self.read_key(tid, &encode_db_key(tid, &l), tx, as_of).await? {
            Some(b) => Some(dec_json(&b)?), None if l == DEFAULT_DATABASE => Some(DatabaseSchema { db_id: 1, name: DEFAULT_DATABASE.into() }), None => None,
            }) }).await }
    pub async fn list_databases(&self, tid: TenantId, tx: Option<&Transaction>) -> DbResult<Vec<DatabaseSchema>> { self.list_databases_at(tid, tx, None).await }
    pub async fn list_databases_at(&self, tid: TenantId, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<DatabaseSchema>> {
        let mut dbs: Vec<DatabaseSchema> = self.list_sorted(tid, &encode_db_prefix(tid), tx, as_of, |d: &DatabaseSchema| &d.name).await?;
        if dbs.is_empty() { dbs.push(DatabaseSchema { db_id: 1, name: DEFAULT_DATABASE.into() }); } Ok(dbs) }
    async fn lock_db_shared(&self, tid: TenantId, db: &str, tx: &mut Transaction, lm: &LockManager) -> DbResult<Option<DatabaseSchema>> {
        let l = db.to_ascii_lowercase();
        if l == DEFAULT_DATABASE { return Ok(Some(DatabaseSchema { db_id: 1, name: DEFAULT_DATABASE.into() })); }
        let sc = self.scoped(tid);
        tx.lock_and_get_latest(&self.engine, &sc, lm, encode_db_key(tid, &l), LockMode::Shared).await?.map(|b| dec_json(&b)).transpose() }
    pub async fn create_database(&self, tid: TenantId, db: &str, if_ne: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<DatabaseSchema> {
        let (l, sc) = (db.to_ascii_lowercase(), self.scoped(tid)); let k = encode_db_key(tid, &l);
        if let Some(ex) = tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive).await? { return if if_ne { dec_json(&ex) } else { Err(DbError::DatabaseExists(l)) }; }
        let s = DatabaseSchema { db_id: if l == DEFAULT_DATABASE { 1 } else { self.alloc_object_id(tid, tx, lm).await? }, name: l };
        tx.put(&self.engine, &sc, lm, k, enc_json(&s)?).await?; self.bump_ver(tid, tx, lm).await?; Ok(s) }
    pub async fn drop_database(&self, tid: TenantId, db: &str, if_ex: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<()> {
        self.drop_database_returning_table_ids(tid, db, if_ex, tx, lm).await.map(|_| ())
    }
    pub async fn drop_database_returning_table_ids(&self, tid: TenantId, db: &str, if_ex: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<Vec<TableId>> {
        let (l, sc) = (db.to_ascii_lowercase(), self.scoped(tid));
        if l == DEFAULT_DATABASE { return Err(DbError::Forbidden("cannot drop built-in default database".into())); }
        let k = encode_db_key(tid, &l);
        let Some(ex) = tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive).await? else { return if if_ex { Ok(Vec::new()) } else { Err(DbError::DatabaseNotFound(l)) }; };
        let d: DatabaseSchema = dec_json(&ex)?; let vis = self.engine.visible_lsn();
        let mut dropped_tids = Vec::new();
        let tp = encode_table_db_prefix(tid, d.db_id);
        for (ck, cv) in tx.scan_at(&sc, &tp, &prefix_end(&tp).unwrap(), vis).await? {
            tx.delete(&self.engine, &sc, lm, ck).await?;
            if let Ok(ts) = dec_json::<TableSchema>(&cv) {
                dropped_tids.push(ts.table_id);
                tx.delete_metadata_unchecked(lm, encode_table_stats_key(tid, d.db_id, ts.table_id)).await?;
                tx.delete_metadata_unchecked(lm, encode_seq_key(tid, ts.table_id)).await?;
                for idx in &ts.indexes {
                    if matches!(idx.kind, IndexKind::Inverted(_)) {
                        let jp = encode_jpath_prefix(tid, ts.table_id, idx.index_id);
                        for (jk, _) in tx.scan_at(&sc, &jp, &prefix_end(&jp).unwrap(), vis).await? {
                            tx.delete_metadata_unchecked(lm, jk).await?;
                        }
                    }
                }
            }
        }
        for p in [encode_view_db_prefix(tid, d.db_id), encode_trigger_db_prefix(tid, d.db_id)] {
            for (ck, _) in tx.scan_at(&sc, &p, &prefix_end(&p).unwrap(), vis).await? { tx.delete(&self.engine, &sc, lm, ck).await?; } }
        tx.delete(&self.engine, &sc, lm, k).await?; self.bump_ver(tid, tx, lm).await?; Ok(dropped_tids) }
    pub async fn get_table_arc(&self, tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>) -> DbResult<Option<Arc<TableSchema>>> { self.get_table_arc_at(tid, db, tbl, tx, None).await }
    pub async fn get_table_arc_at(&self, tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<Arc<TableSchema>>> {
        let (ldb, ltbl) = (db.to_ascii_lowercase(), tbl.to_ascii_lowercase());
        self.cached_opt(tid, &self.table_cache, (tid, ldb.clone(), ltbl.clone()), tx, as_of, || async {
            let Some(d) = self.get_database_at(tid, &ldb, tx, as_of).await? else { return Ok(None); };
            self.read_key(tid, &encode_table_key(tid, d.db_id, &ltbl), tx, as_of).await?.map(|b| dec_json(&b).map(Arc::new)).transpose()
            }).await }
    pub async fn get_table(&self, tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>) -> DbResult<Option<TableSchema>> { Ok(self.get_table_arc(tid, db, tbl, tx).await?.map(|a| (*a).clone())) }
    pub async fn get_table_at(&self, tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<TableSchema>> { Ok(self.get_table_arc_at(tid, db, tbl, tx, as_of).await?.map(|a| (*a).clone())) }
    pub async fn get_table_for_update(&self, tid: TenantId, db: &str, tbl: &str, tx: &mut Transaction, lm: &LockManager) -> DbResult<Option<TableSchema>> {
        let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else { return Ok(None); };
        tx.lock_and_get_latest(&self.engine, &self.scoped(tid), lm, encode_table_key(tid, d.db_id, &tbl.to_ascii_lowercase()), LockMode::Exclusive).await?.map(|b| dec_json(&b)).transpose()
        }
    pub async fn get_table_for_dml(&self, tid: TenantId, db: &str, tbl: &str, tx: &mut Transaction, lm: &LockManager) -> DbResult<Option<Arc<TableSchema>>> {
        let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else { return Ok(None); };
        let (ldb, ltbl, sc) = (d.name, tbl.to_ascii_lowercase(), self.scoped(tid)); let k = encode_table_key(tid, d.db_id, &ltbl);
        let Some(raw) = tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Shared).await? else { return Ok(None); };
        let (ep, clsn) = self.engine.tenant_catalog_meta(tid); let staged = tx.write_buffer.get(&k)?.is_some();
        if tx.isolation != IsolationLevel::ReadCommitted && clsn > tx.read_ts && !staged
        && sc.get_latest_commit_ts(&k, self.engine.visible_lsn()).await?.is_some_and(|c| c > tx.read_ts) {
            return Err(DbError::WriteConflict(format!("table '{tbl}' schema changed concurrently; retry transaction"))); }
        if !staged { let ck = (tid, ldb, ltbl); if let Some((ce, arc)) = self.table_cache.get(&ck) && ce == ep { return Ok(Some(arc)); }
            let arc: Arc<TableSchema> = Arc::new(dec_json(&raw)?); let (ep2, clsn2) = self.engine.tenant_catalog_meta(tid);
            if ep2 == ep && self.engine.visible_lsn() >= clsn2 { self.table_cache.insert(ck, (ep, arc.clone())); } return Ok(Some(arc)); }
        Ok(Some(Arc::new(dec_json(&raw)?))) }
    pub async fn list_tables(&self, tid: TenantId, db: &str, tx: Option<&Transaction>) -> DbResult<Vec<TableSchema>> { self.list_tables_at(tid, db, tx, None).await }
    pub async fn list_tables_at(&self, tid: TenantId, db: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<TableSchema>> {
        let d = self.get_database_at(tid, db, tx, as_of).await?.ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        self.list_sorted(tid, &encode_table_db_prefix(tid, d.db_id), tx, as_of, |t: &TableSchema| &t.name).await }
    pub async fn list_inbound_fks(&self, tid: TenantId, db: &str, parent: &str, tx: Option<&Transaction>) -> DbResult<InboundFkList> {
        let (ldb, lp) = (db.to_ascii_lowercase(), parent.to_ascii_lowercase());
        self.cached(tid, &self.inbound_fk_cache, (tid, ldb.clone(), lp.clone()), tx, None, || async { let mut out = Vec::new();
            for tbl in self.list_tables(tid, &ldb, tx).await? {
            let ms: Vec<_> = tbl.foreign_keys.iter().filter(|f| f.ref_table.eq_ignore_ascii_case(&lp)).cloned().collect();
            if !ms.is_empty() { let a = Arc::new(tbl); for fk in ms { out.push((a.clone(), fk)); } } } Ok(Arc::new(out)) }).await }
    pub async fn create_table(&self, tid: TenantId, db: &str, mut s: TableSchema, if_ne: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<TableSchema> {
        let d = self.lock_db_shared(tid, db, tx, lm).await?.ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        s.name = s.name.to_ascii_lowercase(); s.db_id = d.db_id; let (sc, k) = (self.scoped(tid), encode_table_key(tid, d.db_id, &s.name));
        if let Some(ex) = tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive).await? { return if if_ne { dec_json(&ex) } else { Err(DbError::TableExists(s.name)) }; }
        s.table_id = self.alloc_object_id(tid, tx, lm).await?;
        tx.put(&self.engine, &sc, lm, k, enc_json(&s)?).await?; self.bump_ver(tid, tx, lm).await?; Ok(s) }
    pub async fn save_table_schema(&self, tid: TenantId, s: &TableSchema, tx: &mut Transaction, lm: &LockManager) -> DbResult<()> {
        tx.put(&self.engine, &self.scoped(tid), lm, encode_table_key(tid, s.db_id, &s.name), enc_json(s)?).await?;
        self.bump_ver(tid, tx, lm).await?; Ok(()) }
    pub async fn rename_table(&self, tid: TenantId, db: &str, old_tbl: &str, new_tbl: &str, tx: &mut Transaction, lm: &LockManager) -> DbResult<TableSchema> {
        let d = self.lock_db_shared(tid, db, tx, lm).await?.ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        let (lo, ln, sc) = (old_tbl.to_ascii_lowercase(), new_tbl.to_ascii_lowercase(), self.scoped(tid));
        if lo == ln { return self.get_table_for_update(tid, db, old_tbl, tx, lm).await?.ok_or(DbError::TableNotFound(lo)); }
        let (ok, nk) = (encode_table_key(tid, d.db_id, &lo), encode_table_key(tid, d.db_id, &ln));
        // Acquire locks in canonical sorted key order to prevent AB-BA deadlocks on concurrent renames.
        let (raw_old, raw_new) = if ok < nk {
            let a = tx.lock_and_get_latest(&self.engine, &sc, lm, ok.clone(), LockMode::Exclusive).await?;
            let b = tx.lock_and_get_latest(&self.engine, &sc, lm, nk.clone(), LockMode::Exclusive).await?;
            (a, b)
        } else {
            let b = tx.lock_and_get_latest(&self.engine, &sc, lm, nk.clone(), LockMode::Exclusive).await?;
            let a = tx.lock_and_get_latest(&self.engine, &sc, lm, ok.clone(), LockMode::Exclusive).await?;
            (a, b)
        };
        let Some(raw) = raw_old else { return Err(DbError::TableNotFound(lo)); };
        if raw_new.is_some() { return Err(DbError::TableExists(ln)); }
        let mut s: TableSchema = dec_json(&raw)?;
        // Acquire Shared locks on referenced parent tables (sorted) so renaming a child serializes with renaming its parent.
        let mut parent_keys: Vec<Bytes> = s.foreign_keys.iter()
            .map(|fk| fk.ref_table.to_ascii_lowercase())
            .filter(|rt| rt != &lo && rt != &ln)
            .map(|rt| encode_table_key(tid, d.db_id, &rt))
            .collect();
        parent_keys.sort();
        parent_keys.dedup();
        for pk in parent_keys { tx.acquire_lock(lm, pk, LockMode::Shared).await?; }
        s.name = ln.clone();
        for fk in &mut s.foreign_keys {
            if fk.ref_table.eq_ignore_ascii_case(&lo) { fk.ref_table = ln.clone(); }
        }
        tx.delete(&self.engine, &sc, lm, ok).await?;
        tx.put(&self.engine, &sc, lm, nk.clone(), enc_json(&s)?).await?;
        // Update inbound foreign keys in child tables so RESTRICT/CASCADE/SET NULL stay intact.
        let tbp = encode_table_db_prefix(tid, d.db_id);
        let mut updated_children: std::collections::HashSet<Bytes> = std::collections::HashSet::new();
        let mut has_inbound_for_new = s.has_inbound_fks;
        let mut pass = 0usize;
        loop {
            let vis = self.engine.visible_lsn();
            let mut child_keys: Vec<Bytes> = Vec::new();
            for (ck, cv) in tx.scan_at(&sc, &tbp, &prefix_end(&tbp).unwrap(), vis).await? {
                let Ok(cs) = dec_json::<TableSchema>(&cv) else { continue; };
                if cs.table_id == s.table_id { continue; }
                if cs.foreign_keys.iter().any(|fk| fk.ref_table.eq_ignore_ascii_case(&lo)) && !updated_children.contains(&ck) {
                    child_keys.push(ck);
                }
                if cs.foreign_keys.iter().any(|fk| fk.ref_table.eq_ignore_ascii_case(&ln)) {
                    has_inbound_for_new = true;
                }
            }
            if child_keys.is_empty() { break; }
            if pass >= 3 {
                return Err(DbError::WriteConflict("concurrent schema change during RENAME TABLE".into()));
            }
            pass += 1;
            child_keys.sort();
            let mut need_rescan = false;
            for ck in child_keys {
                if let Some(cv) = tx.lock_and_get_latest(&self.engine, &sc, lm, ck.clone(), LockMode::Exclusive).await? {
                    let mut cs: TableSchema = dec_json(&cv)?;
                    let mut changed = false;
                    for fk in &mut cs.foreign_keys {
                        if fk.ref_table.eq_ignore_ascii_case(&lo) { fk.ref_table = ln.clone(); changed = true; has_inbound_for_new = true; }
                    }
                    if changed { tx.put(&self.engine, &sc, lm, ck.clone(), enc_json(&cs)?).await?; }
                    updated_children.insert(ck);
                } else {
                    need_rescan = true;
                }
            }
            if !need_rescan { break; }
        }
        if has_inbound_for_new && !s.has_inbound_fks {
            s.has_inbound_fks = true;
            tx.put(&self.engine, &sc, lm, nk, enc_json(&s)?).await?;
        }
        let tp = encode_trigger_table_prefix(tid, d.db_id, &lo);
        let vis = self.engine.visible_lsn();
        for (gk, gv) in tx.scan_at(&sc, &tp, &prefix_end(&tp).unwrap(), vis).await? {
            let mut tr: TriggerSchema = dec_json(&gv)?;
            tr.table_name = ln.clone();
            tx.delete(&self.engine, &sc, lm, gk).await?;
            tx.put(&self.engine, &sc, lm, encode_trigger_key(tid, d.db_id, &ln, &tr.name), enc_json(&tr)?).await?;
        }
        self.bump_ver(tid, tx, lm).await?;
        Ok(s)
    }
    pub async fn drop_table(&self, tid: TenantId, db: &str, tbl: &str, if_ex: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<Option<TableSchema>> {
        let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else { return if if_ex { Ok(None) } else { Err(DbError::DatabaseNotFound(db.into())) }; };
        let (l, sc) = (tbl.to_ascii_lowercase(), self.scoped(tid)); let k = encode_table_key(tid, d.db_id, &l);
        let Some(ex) = tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive).await? else { return if if_ex { Ok(None) } else { Err(DbError::TableNotFound(l)) }; };
        let s: TableSchema = dec_json(&ex)?; tx.delete(&self.engine, &sc, lm, k).await?;
        let vis = self.engine.visible_lsn();
        tx.delete_metadata_unchecked(lm, encode_table_stats_key(tid, d.db_id, s.table_id)).await?;
        tx.delete_metadata_unchecked(lm, encode_seq_key(tid, s.table_id)).await?;
        for idx in &s.indexes {
            if matches!(idx.kind, IndexKind::Inverted(_)) {
                let jp = encode_jpath_prefix(tid, s.table_id, idx.index_id);
                for (jk, _) in tx.scan_at(&sc, &jp, &prefix_end(&jp).unwrap(), vis).await? {
                    tx.delete_metadata_unchecked(lm, jk).await?;
                }
            }
        }
        let tp = encode_trigger_table_prefix(tid, d.db_id, &l);
        for (gk, _) in tx.scan_at(&sc, &tp, &prefix_end(&tp).unwrap(), vis).await? { tx.delete(&self.engine, &sc, lm, gk).await?; }
        self.bump_ver(tid, tx, lm).await?; Ok(Some(s)) }
    #[allow(clippy::too_many_arguments)]
    pub async fn create_view(&self, tid: TenantId, db: &str, mut v: ViewSchema, or_rep: bool, if_ne: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<ViewSchema> {
        let d = self.lock_db_shared(tid, db, tx, lm).await?.ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        v.db_id = d.db_id; v.name = v.name.to_ascii_lowercase(); let (sc, k) = (self.scoped(tid), encode_view_key(tid, d.db_id, &v.name));
        if let Some(ex) = tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive).await? {
            if if_ne && !or_rep { return dec_json(&ex); }
            if !or_rep { return Err(DbError::TableExists(v.name)); } }
        tx.put(&self.engine, &sc, lm, k, enc_json(&v)?).await?; self.bump_ver(tid, tx, lm).await?; Ok(v) }
    pub async fn get_view(&self, tid: TenantId, db: &str, v: &str, tx: Option<&Transaction>) -> DbResult<Option<ViewSchema>> { self.get_view_at(tid, db, v, tx, None).await }
    pub async fn get_view_at(&self, tid: TenantId, db: &str, v: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<ViewSchema>> {
        let (ldb, lv) = (db.to_ascii_lowercase(), v.to_ascii_lowercase());
        self.cached_opt(tid, &self.views_cache, (tid, ldb.clone(), lv.clone()), tx, as_of, || async {
            let Some(d) = self.get_database_at(tid, &ldb, tx, as_of).await? else { return Ok(None); };
            self.read_key(tid, &encode_view_key(tid, d.db_id, &lv), tx, as_of).await?.map(|b| dec_json(&b)).transpose() }).await }
    pub async fn list_views(&self, tid: TenantId, db: &str, tx: Option<&Transaction>) -> DbResult<Vec<ViewSchema>> { self.list_views_at(tid, db, tx, None).await }
    pub async fn list_views_at(&self, tid: TenantId, db: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<ViewSchema>> {
        let d = self.get_database_at(tid, db, tx, as_of).await?.ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        self.list_sorted(tid, &encode_view_db_prefix(tid, d.db_id), tx, as_of, |v: &ViewSchema| &v.name).await }
    pub async fn drop_view(&self, tid: TenantId, db: &str, v: &str, if_ex: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<bool> {
        let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else { return if if_ex { Ok(false) } else { Err(DbError::DatabaseNotFound(db.into())) }; };
        let (l, sc) = (v.to_ascii_lowercase(), self.scoped(tid)); let k = encode_view_key(tid, d.db_id, &l);
        if tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive).await?.is_none() { return if if_ex { Ok(false) } else { Err(DbError::TableNotFound(l)) }; }
        tx.delete(&self.engine, &sc, lm, k).await?; self.bump_ver(tid, tx, lm).await?; Ok(true) }
    pub async fn create_trigger(&self, tid: TenantId, db: &str, mut tr: TriggerSchema, or_rep: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<TriggerSchema> {
        let d = self.lock_db_shared(tid, db, tx, lm).await?.ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        tr.db_id = d.db_id; tr.name = tr.name.to_ascii_lowercase(); tr.table_name = tr.table_name.to_ascii_lowercase();
        let mut tbl = self.get_table_for_update(tid, db, &tr.table_name, tx, lm).await?.ok_or_else(|| DbError::TableNotFound(tr.table_name.clone()))?;
        let (sc, k) = (self.scoped(tid), encode_trigger_key(tid, d.db_id, &tr.table_name, &tr.name));
        if tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive).await?.is_some() && !or_rep { return Err(DbError::SemanticError(format!("trigger '{}' already exists", tr.name))); }
        tx.put(&self.engine, &sc, lm, k, enc_json(&tr)?).await?; tbl.has_triggers = true;
        self.save_table_schema(tid, &tbl, tx, lm).await?; Ok(tr) }
    pub async fn list_triggers_at(&self, tid: TenantId, db: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<TriggerSchema>> {
        let d = self.get_database_at(tid, db, tx, as_of).await?.ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        self.list_sorted(tid, &encode_trigger_db_prefix(tid, d.db_id), tx, as_of, |t: &TriggerSchema| &t.name).await }
    pub async fn list_triggers_for_table(&self, tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>) -> DbResult<Vec<TriggerSchema>> { Ok((*self.list_triggers_for_table_arc(tid, db, tbl, tx).await?).clone()) }
    pub async fn list_triggers_for_table_arc(&self, tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>) -> DbResult<Arc<Vec<TriggerSchema>>> {
        let (ldb, lt) = (db.to_ascii_lowercase(), tbl.to_ascii_lowercase());
        self.cached(tid, &self.triggers_cache, (tid, ldb.clone(), lt.clone()), tx, None, || async {
            let Some(d) = self.get_database(tid, &ldb, tx).await? else { return Ok(Arc::new(Vec::new())); };
            Ok(Arc::new(self.list_sorted(tid, &encode_trigger_table_prefix(tid, d.db_id, &lt), tx, None, |t: &TriggerSchema| &t.name).await?))
            }).await }
    pub async fn list_triggers_for_dml(&self, tid: TenantId, db: &str, tbl: &str, tx: &Transaction) -> DbResult<Arc<Vec<TriggerSchema>>> {
        let (ldb, lt) = (db.to_ascii_lowercase(), tbl.to_ascii_lowercase());
        let (ep, clsn) = self.engine.tenant_catalog_meta(tid);
        let vis = self.engine.visible_lsn();
        let cache_ok = tx.write_buffer.is_empty() && vis >= clsn;
        let ck = (tid, ldb.clone(), lt.clone());
        if cache_ok && let Some((cep, val)) = self.triggers_cache.get(&ck) && cep == ep {
            tx.observe_read_ts(vis);
            return Ok(val);
        }
        let sc = self.scoped(tid);
        let db_opt = if ldb == DEFAULT_DATABASE {
            Some(DatabaseSchema { db_id: 1, name: DEFAULT_DATABASE.into() })
        } else {
            tx.get_at(&sc, &encode_db_key(tid, &ldb), vis).await?.map(|b| dec_json(&b)).transpose()?
        };
        let Some(d) = db_opt else { return Ok(Arc::new(Vec::new())); };
        let pfx = encode_trigger_table_prefix(tid, d.db_id, &lt);
        let raw = tx.scan_at(&sc, &pfx, &prefix_end(&pfx).unwrap(), vis).await?;
        let mut out: Vec<TriggerSchema> = raw.into_iter().map(|(_, v)| dec_json(&v)).collect::<DbResult<_>>()?;
        out.sort_by(|a, b| a.name.cmp(&b.name));
        let arc = Arc::new(out);
        let (ep2, clsn2) = self.engine.tenant_catalog_meta(tid);
        if cache_ok && ep2 == ep && self.engine.visible_lsn() >= clsn2 {
            self.triggers_cache.insert(ck, (ep, arc.clone()));
        }
        Ok(arc)
    }
    pub async fn drop_trigger(&self, tid: TenantId, db: &str, trig: &str, if_ex: bool, tx: &mut Transaction, lm: &LockManager) -> DbResult<bool> {
        let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else { return if if_ex { Ok(false) } else { Err(DbError::DatabaseNotFound(db.into())) }; };
        let (l, sc, dp) = (trig.to_ascii_lowercase(), self.scoped(tid), encode_trigger_db_prefix(tid, d.db_id));
        for _ in 0..3 {
            let mut found = None;
            for (k, v) in tx.scan_at(&sc, &dp, &prefix_end(&dp).unwrap(), self.engine.visible_lsn()).await? {
                let t: TriggerSchema = dec_json(&v)?;
                if t.name.eq_ignore_ascii_case(&l) { found = Some((k, t)); break; }
            }
            let Some((k, t)) = found else { return if if_ex { Ok(false) } else { Err(DbError::SemanticError(format!("trigger '{l}' does not exist"))) }; };
            let mut tbl_opt = self.get_table_for_update(tid, db, &t.table_name, tx, lm).await?;
            // Re-verify trigger under table Exclusive lock to avoid TOCTOU with concurrent RENAME TABLE or DROP TRIGGER.
            if tx.lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive).await?.is_none() { continue; }
            tx.delete(&self.engine, &sc, lm, k).await?;
            let tp = encode_trigger_table_prefix(tid, d.db_id, &t.table_name);
            let rem = tx.scan_at(&sc, &tp, &prefix_end(&tp).unwrap(), self.engine.visible_lsn()).await?;
            if let Some(ref mut tbl) = tbl_opt { tbl.has_triggers = !rem.is_empty(); self.save_table_schema(tid, tbl, tx, lm).await?; } else { self.bump_ver(tid, tx, lm).await?; }
            return Ok(true);
        }
        if if_ex { Ok(false) } else { Err(DbError::SemanticError(format!("trigger '{l}' does not exist"))) } } pub async fn next_auto_increment(&self, tid: TenantId, tbl_id: TableId, explicit: Option<u64>) -> DbResult<u64> {
        let cell = self.auto_inc.entry((tid, tbl_id)).or_insert_with(|| Arc::new(AsyncMutex::new(AutoIncState { next_val: Some(1), persisted_hi: 0, loaded: false }))).value().clone();
        let (mut st, sc, sk) = (cell.lock().await, self.scoped(tid), encode_seq_key(tid, tbl_id));
        if !st.loaded {
            st.persisted_hi = match sc.get(&sk, self.engine.visible_lsn()).await? { Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()), _ => 0 };
            st.next_val = st.persisted_hi.checked_add(1);
            st.loaded = true;
        }
        let (alloc, new_hi) = match explicit {
            Some(ev) => (ev, (ev > st.persisted_hi).then(|| ev.saturating_add(AUTO_INC_BLOCK))),
            None => {
                let next = st.next_val.ok_or_else(|| DbError::DataOutOfRange("AUTO_INCREMENT sequence exhausted".into()))?;
                (next, (next > st.persisted_hi).then(|| next.saturating_add(AUTO_INC_BLOCK - 1)))
            }
        };
        if let Some(hi) = new_hi {
            st.loaded = false;
            sc.commit_ops(vec![WriteOp::Put { key: sk, value: Bytes::from(hi.to_le_bytes().to_vec()) }], Durability::Sync).await?;
            st.persisted_hi = hi;
            st.loaded = true;
        }
        st.next_val = match explicit {
            None => alloc.checked_add(1),
            Some(ev) => match (st.next_val, ev.checked_add(1)) {
                (Some(cur), Some(nxt)) => Some(cur.max(nxt)),
                (None, _) | (_, None) => None,
            },
        };
        Ok(alloc) }
    pub async fn get_auto_increment_persisted_hi_at(&self, tid: TenantId, tbl_id: TableId, as_of: Lsn) -> DbResult<u64> {
        let (sc, sk) = (self.scoped(tid), encode_seq_key(tid, tbl_id));
        Ok(match sc.get(&sk, as_of).await? {
            Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()),
            _ => 0,
        })
    }
    pub async fn raise_auto_increment(&self, tid: TenantId, tbl_id: TableId, min_next: u64) -> DbResult<u64> {
        let target_next = min_next.max(1);
        let cell = self.auto_inc.entry((tid, tbl_id)).or_insert_with(|| Arc::new(AsyncMutex::new(AutoIncState { next_val: Some(1), persisted_hi: 0, loaded: false }))).value().clone();
        let (mut st, sc, sk) = (cell.lock().await, self.scoped(tid), encode_seq_key(tid, tbl_id));
        if !st.loaded {
            st.persisted_hi = match sc.get(&sk, self.engine.visible_lsn()).await? { Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()), _ => 0 };
            st.next_val = st.persisted_hi.checked_add(1);
            st.loaded = true;
        }
        let eff_next = st.next_val.map(|cur| cur.max(target_next));
        let needed_hi = eff_next.map_or(u64::MAX, |n| n.saturating_sub(1));
        if needed_hi > st.persisted_hi {
            st.loaded = false;
            sc.commit_ops(vec![WriteOp::Put { key: sk, value: Bytes::from(needed_hi.to_le_bytes().to_vec()) }], Durability::Sync).await?;
            st.persisted_hi = needed_hi;
            st.loaded = true;
        }
        st.next_val = eff_next;
        Ok(eff_next.unwrap_or(u64::MAX))
    }
    fn path_cell(&self, tid: TenantId, tbl: TableId, idx: IndexId) -> Arc<PathDictEntry> {
        self.path_dicts.entry((tid, tbl, idx)).or_insert_with(|| {
            let ep = self.engine.tenant_catalog_meta(tid).0;
            Arc::new(PathDictEntry { fast_read: SyncRwLock::new((ep, HashMap::new())), alloc_mu: AsyncMutex::new((1, false, ep)) })
        }).value().clone()
    }
    pub async fn lookup_path_id(&self, tid: TenantId, tbl: TableId, idx: IndexId, p: &str, tx: Option<&Transaction>) -> DbResult<Option<PathId>> { self.lookup_path_id_at(tid, tbl, idx, p, tx, None).await }
    pub async fn lookup_path_id_at(&self, tid: TenantId, tbl: TableId, idx: IndexId, p: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<PathId>> {
        let ep = self.engine.tenant_catalog_meta(tid).0;
        if as_of.is_none()
            && let Some(c) = self.path_dicts.get(&(tid, tbl, idx)).map(|e| e.value().clone())
        {
            let r = c.fast_read.read();
            if r.0 == ep && let Some(&id) = r.1.get(p) { return Ok(Some(id)); }
        }
        let raw = match as_of {
            Some(lsn) => self.scoped(tid).get(&encode_jpath_key(tid, tbl, idx, p), lsn).await?,
            None => {
                let vis = self.engine.visible_lsn();
                if let Some(t) = tx { t.observe_read_ts(vis); }
                self.scoped(tid).get(&encode_jpath_key(tid, tbl, idx, p), vis).await?
            }
        };
        if let Some(raw) = raw && raw.len() == 4 {
            let pid = u32::from_le_bytes(raw.as_ref().try_into().unwrap());
            if as_of.is_none() {
                let ep2 = self.engine.tenant_catalog_meta(tid).0;
                if ep2 == ep {
                    let cell = self.path_cell(tid, tbl, idx);
                    let mut w = cell.fast_read.write();
                    if w.0 != ep2 { w.1.clear(); w.0 = ep2; }
                    w.1.insert(p.into(), pid);
                }
            }
            return Ok(Some(pid));
        }
        Ok(None) }
    pub async fn get_or_alloc_path_id(&self, tid: TenantId, tbl: TableId, idx: IndexId, p: &str, _tx: &mut Transaction, _lm: &LockManager) -> DbResult<PathId> {
        let ep = self.engine.tenant_catalog_meta(tid).0;
        {
            let cell = self.path_cell(tid, tbl, idx);
            let r = cell.fast_read.read();
            if r.0 == ep && let Some(&id) = r.1.get(p) { return Ok(id); }
        }
        Ok(self.get_or_alloc_path_ids_batch(tid, tbl, idx, &[p]).await?[0]) }
    pub async fn get_or_alloc_path_ids_batch(&self, tid: TenantId, tbl: TableId, idx: IndexId, paths: &[&str]) -> DbResult<Vec<PathId>> {
        let cell = self.path_cell(tid, tbl, idx);
        let cur_ep = self.engine.tenant_catalog_meta(tid).0;
        {
            let (r, mut out) = (cell.fast_read.read(), Vec::with_capacity(paths.len()));
            if r.0 == cur_ep && paths.iter().all(|p| r.1.get(*p).is_some_and(|&id| { out.push(id); true })) { return Ok(out); }
        }
        let (mut g, sc) = (cell.alloc_mu.lock().await, self.scoped(tid));
        let ep_before = self.engine.tenant_catalog_meta(tid).0;
        if !g.1 || g.2 != ep_before {
            let pfx = encode_jpath_prefix(tid, tbl, idx);
            let scanned = sc.scan(&pfx, &prefix_end(&pfx).unwrap(), self.engine.visible_lsn()).await?;
            let ep_after = self.engine.tenant_catalog_meta(tid).0;
            let mut w = cell.fast_read.write();
            w.1.clear();
            w.0 = ep_after;
            g.0 = 1;
            for (k, v) in scanned {
                if k.len() >= pfx.len() && v.len() == 4 {
                    let pid = u32::from_le_bytes(v.as_ref().try_into().unwrap());
                    w.1.insert(String::from_utf8_lossy(&k[pfx.len()..]).into_owned(), pid);
                    g.0 = g.0.max(pid + 1);
                }
            }
            g.1 = ep_after == ep_before;
            g.2 = ep_after;
        }
        let (mut ops, mut pend, mut out) = (Vec::new(), Vec::new(), Vec::with_capacity(paths.len())); {
            let (r, mut loc) = (cell.fast_read.read(), HashMap::<&str, PathId>::new());
            for &p in paths {
                if let Some(&id) = (r.0 == g.2).then(|| r.1.get(p)).flatten().or_else(|| loc.get(p)) {
                    out.push(id);
                } else {
                    let id = g.0.max(1); g.0 = id + 1;
                    ops.push(WriteOp::Put { key: encode_jpath_key(tid, tbl, idx, p), value: Bytes::from(id.to_le_bytes().to_vec()) });
                    pend.push((p.to_string(), id)); loc.insert(p, id); out.push(id);
                }
            }
        }
        if !ops.is_empty() {
            // Mark unloaded before awaiting commit so caller cancellation or ambiguous commit error
            // forces the next allocator under `alloc_mu` to rescan storage rather than overwriting committed PathIds.
            g.1 = false;
            sc.commit_ops(ops, Durability::Sync).await?;
            let ep_now = self.engine.tenant_catalog_meta(tid).0;
            let mut w = cell.fast_read.write();
            if w.0 == ep_now && ep_now == g.2 {
                for (p, id) in pend { w.1.insert(p, id); }
                g.1 = true;
            } else {
                w.1.clear();
                w.0 = ep_now;
            }
        }
        Ok(out) }
    pub async fn get_table_stats(&self, tid: TenantId, db_id: DatabaseId, tbl_id: TableId) -> DbResult<Option<Arc<TableStats>>> {
        let key = (tid, db_id, tbl_id);
        let (ep, ok) = self.cache_st(tid, None, None);
        if ok && let Some((cep, val)) = self.stats_cache.get(&key) && cep == ep { return Ok(val); }
        let sc = self.scoped(tid);
        let loaded = match sc.get(&encode_table_stats_key(tid, db_id, tbl_id), self.engine.visible_lsn()).await? {
            Some(raw) => dec_json::<TableStats>(&raw).ok().map(Arc::new),
            None => None,
        };
        let (ep2, ok2) = self.cache_st(tid, None, None);
        if ok && ok2 && ep2 == ep { self.stats_cache.insert(key, (ep, loaded.clone())); }
        Ok(loaded)
    }
    pub async fn save_table_stats(&self, tid: TenantId, stats: TableStats) -> DbResult<Arc<TableStats>> {
        let key = (tid, stats.db_id, stats.table_id);
        let raw = enc_json(&stats)?;
        self.scoped(tid).commit_ops(vec![WriteOp::Put { key: encode_table_stats_key(tid, stats.db_id, stats.table_id), value: raw }], Durability::Sync).await?;
        let arc = Arc::new(stats);
        self.stats_cache.invalidate(&key);
        Ok(arc)
    }
    pub async fn save_table_stats_in_tx(&self, tid: TenantId, stats: TableStats, tx: &mut Transaction, lm: &LockManager) -> DbResult<Arc<TableStats>> {
        let key = (tid, stats.db_id, stats.table_id);
        let raw = enc_json(&stats)?;
        tx.put_metadata_unchecked(lm, encode_table_stats_key(tid, stats.db_id, stats.table_id), raw).await?;
        let arc = Arc::new(stats);
        self.stats_cache.invalidate(&key);
        Ok(arc)
    }
    pub async fn save_table_stats_checked(
        &self,
        tid: TenantId,
        table_name: &str,
        expected_col_ids: &[u16],
        stats: TableStats,
        lm: &LockManager,
    ) -> DbResult<Option<Arc<TableStats>>> {
        struct StatsLockGuard<'a> { lm: &'a LockManager, tx_id: simpledb_common::TxId, keys: Vec<Bytes> }
        impl Drop for StatsLockGuard<'_> {
            fn drop(&mut self) { if !self.keys.is_empty() { self.lm.release_all(self.tx_id, &self.keys); } }
        }
        let tx_id = uuid::Uuid::new_v4();
        let timeout = std::time::Duration::from_secs(5);
        let tkey = encode_table_key(tid, stats.db_id, &table_name.to_ascii_lowercase());
        let skey = encode_table_stats_key(tid, stats.db_id, stats.table_id);
        let mut guard = StatsLockGuard { lm, tx_id, keys: Vec::with_capacity(2) };
        lm.lock(tx_id, tkey.clone(), LockMode::Shared, timeout).await?;
        guard.keys.push(tkey.clone());
        let sc = self.scoped(tid);
        let Some(raw_tbl) = sc.get(&tkey, self.engine.visible_lsn()).await? else { return Ok(None); };
        let cur: TableSchema = dec_json(&raw_tbl)?;
        if cur.table_id != stats.table_id
            || cur.columns.len() != expected_col_ids.len()
            || !cur.columns.iter().map(|c| c.col_id).eq(expected_col_ids.iter().copied())
        {
            return Ok(None);
        }
        lm.lock(tx_id, skey.clone(), LockMode::Exclusive, timeout).await?;
        guard.keys.push(skey.clone());
        let raw = enc_json(&stats)?;
        sc.commit_ops(vec![WriteOp::Put { key: skey, value: raw }], Durability::Sync).await?;
        let key = (tid, stats.db_id, stats.table_id);
        let arc = Arc::new(stats);
        self.stats_cache.invalidate(&key);
        Ok(Some(arc))
    }
    pub async fn delete_table_stats_in_tx(&self, tid: TenantId, db_id: DatabaseId, tbl_id: TableId, tx: &mut Transaction, lm: &LockManager) -> DbResult<()> {
        tx.delete_metadata_unchecked(lm, encode_table_stats_key(tid, db_id, tbl_id)).await?;
        self.stats_cache.invalidate(&(tid, db_id, tbl_id));
        Ok(())
    }
    pub fn invalidate_index_path_dict(&self, tid: TenantId, tbl_id: TableId, idx_id: IndexId) {
        self.path_dicts.remove(&(tid, tbl_id, idx_id));
    }
    pub fn invalidate_table_stats(&self, tid: TenantId, db_id: DatabaseId, tbl_id: TableId) {
        self.stats_cache.invalidate(&(tid, db_id, tbl_id));
    }
    pub fn invalidate_table_caches(&self, tid: TenantId, tbl_id: TableId) {
        self.auto_inc.remove(&(tid, tbl_id));
        self.path_dicts.retain(|&(t, tb, _), _| !(t == tid && tb == tbl_id));
        for (k, _) in &self.stats_cache { if k.0 == tid && k.2 == tbl_id { self.stats_cache.invalidate(k.as_ref()); } } }
    pub fn invalidate_tenant_caches(&self, tid: TenantId) { self.version_cache.invalidate(&tid);
        for (k, _) in &self.db_cache { if k.0 == tid { self.db_cache.invalidate(k.as_ref()); } }
        fn inv<V: Clone + Send + Sync + 'static>(c: &Cache<ScopedKey, V>, tid: TenantId) { for (k, _) in c { if k.0 == tid { c.invalidate(k.as_ref()); } } }
        inv(&self.table_cache, tid); inv(&self.views_cache, tid); inv(&self.triggers_cache, tid); inv(&self.inbound_fk_cache, tid);
        for (k, _) in &self.stats_cache { if k.0 == tid { self.stats_cache.invalidate(k.as_ref()); } }
        self.auto_inc.retain(|&(t, _), _| t != tid); self.path_dicts.retain(|&(t, _, _), _| t != tid); } }
