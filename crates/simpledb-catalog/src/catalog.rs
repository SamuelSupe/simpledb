use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;

use bytes::Bytes;
use dashmap::DashMap;
use moka::sync::Cache;
use parking_lot::RwLock as SyncRwLock;
use serde::Deserialize;
use simpledb_common::codec::{
    encode_catalog_version_key, encode_db_key, encode_db_prefix, encode_jpath_key, encode_jpath_prefix,
    encode_next_object_id_key, encode_seq_key, encode_table_db_prefix, encode_table_key,
    encode_trigger_db_prefix, encode_trigger_key, encode_trigger_table_prefix, encode_view_db_prefix,
    encode_view_key, prefix_end,
};
use simpledb_common::{DEFAULT_DATABASE, DbError, DbResult, Durability, IndexId, Lsn, PathId, TableId, TenantId, dec_json, enc_json};
use simpledb_storage::{StorageEngine, TenantScopedStorage, WriteOp};
use simpledb_txn::{LockManager, LockMode, Transaction};
use tokio::sync::Mutex as AsyncMutex;

use crate::schema::{DatabaseSchema, ForeignKeyDef, TableSchema, TriggerSchema, ViewSchema};

const AUTO_INC_BLOCK_SIZE: u64 = 1000;

struct AutoIncState { next_val: u64, persisted_hi: u64, loaded: bool }
#[derive(Default)]
struct PathDictEntry { fast_read: SyncRwLock<HashMap<String, PathId>>, alloc_mu: AsyncMutex<(PathId, bool)> }

type InboundFkList = Arc<Vec<(Arc<TableSchema>, ForeignKeyDef)>>;
type ScopedNameKey = (TenantId, String, String);

pub struct CatalogManager {
    engine: Arc<dyn StorageEngine>,
    auto_inc: DashMap<(TenantId, TableId), Arc<AsyncMutex<AutoIncState>>>,
    path_dicts: DashMap<(TenantId, TableId, IndexId), Arc<PathDictEntry>>,
    version_cache: Cache<TenantId, (u64, u64)>,
    db_cache: Cache<(TenantId, String), (u64, DatabaseSchema)>,
    table_cache: Cache<ScopedNameKey, (u64, Arc<TableSchema>)>,
    views_cache: Cache<ScopedNameKey, (u64, ViewSchema)>,
    triggers_cache: Cache<ScopedNameKey, (u64, Arc<Vec<TriggerSchema>>)>,
    inbound_fk_cache: Cache<ScopedNameKey, (u64, InboundFkList)>,
}

impl CatalogManager {
    pub fn new(engine: Arc<dyn StorageEngine>) -> Arc<Self> {
        Arc::new(Self {
            engine,
            auto_inc: DashMap::new(),
            path_dicts: DashMap::new(),
            version_cache: Cache::builder().max_capacity(8_192).build(),
            db_cache: Cache::builder().max_capacity(8_192).build(),
            table_cache: Cache::builder().max_capacity(32_768).build(),
            views_cache: Cache::builder().max_capacity(8_192).build(),
            triggers_cache: Cache::builder().max_capacity(8_192).build(),
            inbound_fk_cache: Cache::builder().max_capacity(8_192).build(),
        })
    }

    #[inline] fn scoped(&self, tid: TenantId) -> TenantScopedStorage { TenantScopedStorage::new(self.engine.clone(), tid) }

    /// P1-1 / P1-15 / INV-NEW-04: Per-tenant snapshot-safe cache predicate — DDL in tenant A never invalidates tenant B!
    #[inline]
    fn tenant_cache_state(&self, tid: TenantId, tx: Option<&Transaction>, as_of: Option<Lsn>) -> (u64, bool) {
        let (ep, cat_lsn) = self.engine.tenant_catalog_meta(tid);
        let ok = if let Some(lsn) = as_of {
            tx.is_none_or(|t| t.write_buffer.is_empty()) && lsn >= cat_lsn
        } else {
            match tx {
                Some(t) => t.write_buffer.is_empty() && t.read_ts >= cat_lsn,
                None => self.engine.visible_lsn() >= cat_lsn,
            }
        };
        (ep, ok)
    }

    async fn cached_get<K, V, F, Fut>(&self, tid: TenantId, cache: &Cache<K, (u64, V)>, key: K, tx: Option<&Transaction>, as_of: Option<Lsn>, load: F) -> DbResult<V>
    where K: Eq + Hash + Clone + Send + Sync + 'static, V: Clone + Send + Sync + 'static, F: FnOnce() -> Fut, Fut: Future<Output = DbResult<V>> {
        let (ep, ok) = self.tenant_cache_state(tid, tx, as_of);
        if ok && let Some((cep, val)) = cache.get(&key) && cep == ep { return Ok(val); }
        let val = load().await?;
        let (ep2, ok2) = self.tenant_cache_state(tid, tx, as_of);
        if ok && ok2 && ep2 == ep { cache.insert(key, (ep, val.clone())); }
        Ok(val)
    }

    /// Bounded optional lookup that never caches negative (`None`) misses, preventing random missing-table queries from evicting hot schemas.
    async fn cached_get_opt<K, V, F, Fut>(&self, tid: TenantId, cache: &Cache<K, (u64, V)>, key: K, tx: Option<&Transaction>, as_of: Option<Lsn>, load: F) -> DbResult<Option<V>>
    where K: Eq + Hash + Clone + Send + Sync + 'static, V: Clone + Send + Sync + 'static, F: FnOnce() -> Fut, Fut: Future<Output = DbResult<Option<V>>> {
        let (ep, ok) = self.tenant_cache_state(tid, tx, as_of);
        if ok && let Some((cep, val)) = cache.get(&key) && cep == ep { return Ok(Some(val)); }
        let val = load().await?;
        if let Some(ref found) = val {
            let (ep2, ok2) = self.tenant_cache_state(tid, tx, as_of);
            if ok && ok2 && ep2 == ep { cache.insert(key, (ep, found.clone())); }
        }
        Ok(val)
    }

    async fn read_key(&self, tid: TenantId, key: &[u8], tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<Bytes>> {
        let sc = self.scoped(tid);
        if let Some(lsn) = as_of {
            if let Some(t) = tx && let Some(buf) = t.write_buffer.get(key)? { return Ok(buf); }
            return sc.get(key, lsn).await;
        }
        match tx { Some(t) => t.get_snapshot(&self.engine, &sc, key).await, None => sc.get(key, self.engine.visible_lsn()).await }
    }

    async fn scan_prefix(&self, tid: TenantId, prefix: &[u8], tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<(Bytes, Bytes)>> {
        let (end, sc) = (prefix_end(prefix).unwrap(), self.scoped(tid));
        if let Some(lsn) = as_of {
            return match tx { Some(t) => t.scan_at(&sc, prefix, &end, lsn).await, None => sc.scan(prefix, &end, lsn).await };
        }
        match tx { Some(t) => t.scan_snapshot(&self.engine, &sc, prefix, &end).await, None => sc.scan(prefix, &end, self.engine.visible_lsn()).await }
    }

    async fn list_json_sorted<T: for<'de> Deserialize<'de>>(&self, tid: TenantId, prefix: &[u8], tx: Option<&Transaction>, as_of: Option<Lsn>, key_fn: impl Fn(&T) -> &str) -> DbResult<Vec<T>> {
        let mut out: Vec<T> = self.scan_prefix(tid, prefix, tx, as_of).await?.into_iter().map(|(_, v)| dec_json(&v)).collect::<DbResult<_>>()?;
        out.sort_by(|a, b| key_fn(a).cmp(key_fn(b)));
        Ok(out)
    }

    pub async fn catalog_version(&self, tid: TenantId, tx: Option<&Transaction>) -> DbResult<u64> {
        self.cached_get(tid, &self.version_cache, tid, tx, None, || async {
            Ok(match self.read_key(tid, &encode_catalog_version_key(tid), tx, None).await? {
                Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()),
                _ => 1,
            })
        }).await
    }

    async fn alloc_object_id(&self, tid: TenantId, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<u32> {
        let (sc, key) = (self.scoped(tid), encode_next_object_id_key(tid));
        let cur = match tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, key.clone(), LockMode::Exclusive).await? {
            Some(b) if b.len() == 4 => u32::from_le_bytes(b.as_ref().try_into().unwrap()),
            _ => 2,
        };
        tx.put(&self.engine, &sc, lock_mgr, key, Bytes::from((cur + 1).to_le_bytes().to_vec())).await?;
        Ok(cur)
    }

    async fn bump_catalog_version(&self, tid: TenantId, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<u64> {
        let (sc, key) = (self.scoped(tid), encode_catalog_version_key(tid));
        let cur = match tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, key.clone(), LockMode::Exclusive).await? {
            Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()),
            _ => 1,
        };
        let next = cur + 1;
        tx.put(&self.engine, &sc, lock_mgr, key, Bytes::from(next.to_le_bytes().to_vec())).await?;
        Ok(next)
    }

    pub async fn get_database(&self, tid: TenantId, db_name: &str, tx: Option<&Transaction>) -> DbResult<Option<DatabaseSchema>> {
        self.get_database_at(tid, db_name, tx, None).await
    }
    pub async fn get_database_at(&self, tid: TenantId, db_name: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<DatabaseSchema>> {
        let lower = db_name.to_ascii_lowercase();
        self.cached_get_opt(tid, &self.db_cache, (tid, lower.clone()), tx, as_of, || async {
            Ok(match self.read_key(tid, &encode_db_key(tid, &lower), tx, as_of).await? {
                Some(b) => Some(dec_json(&b)?),
                None if lower == DEFAULT_DATABASE => Some(DatabaseSchema { db_id: 1, name: DEFAULT_DATABASE.into() }),
                None => None,
            })
        }).await
    }

    pub async fn list_databases(&self, tid: TenantId, tx: Option<&Transaction>) -> DbResult<Vec<DatabaseSchema>> {
        self.list_databases_at(tid, tx, None).await
    }
    pub async fn list_databases_at(&self, tid: TenantId, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<DatabaseSchema>> {
        let mut dbs: Vec<DatabaseSchema> = self.list_json_sorted(tid, &encode_db_prefix(tid), tx, as_of, |d: &DatabaseSchema| &d.name).await?;
        if dbs.is_empty() { dbs.push(DatabaseSchema { db_id: 1, name: DEFAULT_DATABASE.into() }); }
        Ok(dbs)
    }

    async fn lock_database_shared(&self, tid: TenantId, db_name: &str, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<Option<DatabaseSchema>> {
        let (lower, sc) = (db_name.to_ascii_lowercase(), self.scoped(tid));
        let key = encode_db_key(tid, &lower);
        Ok(match tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, key, LockMode::Shared).await? {
            Some(b) => Some(dec_json(&b)?),
            None if lower == DEFAULT_DATABASE => Some(DatabaseSchema { db_id: 1, name: DEFAULT_DATABASE.into() }),
            None => None,
        })
    }

    pub async fn create_database(&self, tid: TenantId, db_name: &str, if_not_exists: bool, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<DatabaseSchema> {
        let (lower, sc) = (db_name.to_ascii_lowercase(), self.scoped(tid));
        let key = encode_db_key(tid, &lower);
        if let Some(ex) = tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, key.clone(), LockMode::Exclusive).await? {
            return if if_not_exists { dec_json(&ex) } else { Err(DbError::DatabaseExists(lower)) };
        }
        let db_id = if lower == DEFAULT_DATABASE { 1 } else { self.alloc_object_id(tid, tx, lock_mgr).await? };
        let schema = DatabaseSchema { db_id, name: lower };
        tx.put(&self.engine, &sc, lock_mgr, key, enc_json(&schema)?).await?;
        self.bump_catalog_version(tid, tx, lock_mgr).await?;
        Ok(schema)
    }

    pub async fn drop_database(&self, tid: TenantId, db_name: &str, if_exists: bool, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<()> {
        let (lower, sc) = (db_name.to_ascii_lowercase(), self.scoped(tid));
        if lower == DEFAULT_DATABASE {
            return Err(DbError::Forbidden("cannot drop built-in default database".into()));
        }
        let key = encode_db_key(tid, &lower);
        let Some(ex) = tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, key.clone(), LockMode::Exclusive).await? else {
            return if if_exists { Ok(()) } else { Err(DbError::DatabaseNotFound(lower)) };
        };
        let db: DatabaseSchema = dec_json(&ex)?;
        let vis = self.engine.visible_lsn();
        for pref in [encode_table_db_prefix(tid, db.db_id), encode_view_db_prefix(tid, db.db_id), encode_trigger_db_prefix(tid, db.db_id)] {
            for (k, _) in tx.scan_at(&sc, &pref, &prefix_end(&pref).unwrap(), vis).await? { tx.delete(&self.engine, &sc, lock_mgr, k).await?; }
        }
        tx.delete(&self.engine, &sc, lock_mgr, key).await?;
        self.bump_catalog_version(tid, tx, lock_mgr).await?;
        Ok(())
    }

    pub async fn get_table_arc(&self, tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>) -> DbResult<Option<Arc<TableSchema>>> {
        self.get_table_arc_at(tid, db, tbl, tx, None).await
    }
    pub async fn get_table_arc_at(&self, tid: TenantId, db_name: &str, table_name: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<Arc<TableSchema>>> {
        let (ldb, ltbl) = (db_name.to_ascii_lowercase(), table_name.to_ascii_lowercase());
        self.cached_get_opt(tid, &self.table_cache, (tid, ldb.clone(), ltbl.clone()), tx, as_of, || async {
            let Some(db) = self.get_database_at(tid, &ldb, tx, as_of).await? else { return Ok(None); };
            Ok(match self.read_key(tid, &encode_table_key(tid, db.db_id, &ltbl), tx, as_of).await? {
                Some(b) => Some(Arc::new(dec_json(&b)?)),
                None => None,
            })
        }).await
    }

    pub async fn get_table(&self, tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>) -> DbResult<Option<TableSchema>> {
        Ok(self.get_table_arc(tid, db, tbl, tx).await?.map(|a| (*a).clone()))
    }
    pub async fn get_table_at(&self, tid: TenantId, db: &str, tbl: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<TableSchema>> {
        Ok(self.get_table_arc_at(tid, db, tbl, tx, as_of).await?.map(|a| (*a).clone()))
    }

    pub async fn get_table_for_update(&self, tid: TenantId, db_name: &str, table_name: &str, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<Option<TableSchema>> {
        let Some(db) = self.get_database(tid, db_name, Some(tx)).await? else { return Ok(None); };
        let (ltbl, sc) = (table_name.to_ascii_lowercase(), self.scoped(tid));
        tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, encode_table_key(tid, db.db_id, &ltbl), LockMode::Exclusive).await?.map(|b| dec_json(&b)).transpose()
    }

    /// Acquires a Shared metadata lock on the table catalog entry (serializing DML against concurrent DDL),
    /// rejects stale interactive snapshots when a concurrent DDL committed after `tx.read_ts`,
    /// and reuses cached `Arc<TableSchema>` without JSON deserialization when the tenant's catalog epoch is unchanged.
    pub async fn get_table_for_dml(&self, tid: TenantId, db_name: &str, table_name: &str, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<Option<Arc<TableSchema>>> {
        let Some(db) = self.get_database(tid, db_name, Some(tx)).await? else { return Ok(None); };
        let (ldb, ltbl, sc) = (db.name, table_name.to_ascii_lowercase(), self.scoped(tid));
        let key = encode_table_key(tid, db.db_id, &ltbl);
        let Some(raw) = tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, key.clone(), LockMode::Shared).await? else { return Ok(None); };
        let (_, tcat_lsn) = self.engine.tenant_catalog_meta(tid);
        let has_staged = tx.write_buffer.get(&key)?.is_some();
        if tx.isolation != simpledb_common::IsolationLevel::ReadCommitted
            && tcat_lsn > tx.read_ts && !has_staged
            && let Some(cts) = sc.get_latest_commit_ts(&key, self.engine.visible_lsn()).await?
            && cts > tx.read_ts
        {
            return Err(DbError::WriteConflict(format!("table '{table_name}' schema changed concurrently; retry transaction")));
        }
        if !has_staged {
            let (ep, _) = self.engine.tenant_catalog_meta(tid);
            let ckey = (tid, ldb, ltbl);
            if let Some((cep, arc)) = self.table_cache.get(&ckey) && cep == ep {
                return Ok(Some(arc));
            }
            let arc: Arc<TableSchema> = Arc::new(dec_json(&raw)?);
            let (ep2, cat_lsn2) = self.engine.tenant_catalog_meta(tid);
            if ep2 == ep && self.engine.visible_lsn() >= cat_lsn2 {
                self.table_cache.insert(ckey, (ep, arc.clone()));
            }
            return Ok(Some(arc));
        }
        Ok(Some(Arc::new(dec_json(&raw)?)))
    }

    pub async fn list_tables(&self, tid: TenantId, db_name: &str, tx: Option<&Transaction>) -> DbResult<Vec<TableSchema>> {
        self.list_tables_at(tid, db_name, tx, None).await
    }
    pub async fn list_tables_at(&self, tid: TenantId, db_name: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<TableSchema>> {
        let db = self.get_database_at(tid, db_name, tx, as_of).await?.ok_or_else(|| DbError::DatabaseNotFound(db_name.into()))?;
        self.list_json_sorted(tid, &encode_table_db_prefix(tid, db.db_id), tx, as_of, |t: &TableSchema| &t.name).await
    }

    pub async fn list_inbound_fks(&self, tid: TenantId, db_name: &str, parent_table: &str, tx: Option<&Transaction>) -> DbResult<InboundFkList> {
        let (ldb, lpar) = (db_name.to_ascii_lowercase(), parent_table.to_ascii_lowercase());
        self.cached_get(tid, &self.inbound_fk_cache, (tid, ldb.clone(), lpar.clone()), tx, None, || async {
            let mut out = Vec::new();
            for tbl in self.list_tables(tid, &ldb, tx).await? {
                let matching: Vec<_> = tbl.foreign_keys.iter().filter(|fk| fk.ref_table.eq_ignore_ascii_case(&lpar)).cloned().collect();
                if !matching.is_empty() {
                    let arc = Arc::new(tbl);
                    for fk in matching { out.push((arc.clone(), fk)); }
                }
            }
            Ok(Arc::new(out))
        }).await
    }

    pub async fn create_table(&self, tid: TenantId, db_name: &str, mut schema: TableSchema, if_not_exists: bool, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<TableSchema> {
        let db = self.lock_database_shared(tid, db_name, tx, lock_mgr).await?.ok_or_else(|| DbError::DatabaseNotFound(db_name.into()))?;
        schema.name = schema.name.to_ascii_lowercase();
        schema.db_id = db.db_id;
        let (sc, key) = (self.scoped(tid), encode_table_key(tid, db.db_id, &schema.name));
        if let Some(ex) = tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, key.clone(), LockMode::Exclusive).await? {
            return if if_not_exists { dec_json(&ex) } else { Err(DbError::TableExists(schema.name)) };
        }
        schema.table_id = self.alloc_object_id(tid, tx, lock_mgr).await?;
        tx.put(&self.engine, &sc, lock_mgr, key, enc_json(&schema)?).await?;
        self.bump_catalog_version(tid, tx, lock_mgr).await?;
        Ok(schema)
    }

    pub async fn save_table_schema(&self, tid: TenantId, schema: &TableSchema, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<()> {
        let (sc, key) = (self.scoped(tid), encode_table_key(tid, schema.db_id, &schema.name));
        tx.put(&self.engine, &sc, lock_mgr, key, enc_json(schema)?).await?;
        self.bump_catalog_version(tid, tx, lock_mgr).await?;
        Ok(())
    }

    pub async fn drop_table(&self, tid: TenantId, db_name: &str, table_name: &str, if_exists: bool, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<Option<TableSchema>> {
        let Some(db) = self.get_database(tid, db_name, Some(tx)).await? else {
            return if if_exists { Ok(None) } else { Err(DbError::DatabaseNotFound(db_name.into())) };
        };
        let (lower, sc) = (table_name.to_ascii_lowercase(), self.scoped(tid));
        let key = encode_table_key(tid, db.db_id, &lower);
        let Some(ex) = tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, key.clone(), LockMode::Exclusive).await? else {
            return if if_exists { Ok(None) } else { Err(DbError::TableNotFound(lower)) };
        };
        let schema: TableSchema = dec_json(&ex)?;
        tx.delete(&self.engine, &sc, lock_mgr, key).await?;
        let tpfx = encode_trigger_table_prefix(tid, db.db_id, &lower);
        for (gk, _) in tx.scan_at(&sc, &tpfx, &prefix_end(&tpfx).unwrap(), self.engine.visible_lsn()).await? {
            tx.delete(&self.engine, &sc, lock_mgr, gk).await?;
        }
        self.bump_catalog_version(tid, tx, lock_mgr).await?;
        Ok(Some(schema))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_view(&self, tid: TenantId, db_name: &str, mut view: ViewSchema, or_replace: bool, if_not_exists: bool, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<ViewSchema> {
        let db = self.lock_database_shared(tid, db_name, tx, lock_mgr).await?.ok_or_else(|| DbError::DatabaseNotFound(db_name.into()))?;
        view.db_id = db.db_id; view.name = view.name.to_ascii_lowercase();
        let (sc, key) = (self.scoped(tid), encode_view_key(tid, db.db_id, &view.name));
        if let Some(ex) = tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, key.clone(), LockMode::Exclusive).await? {
            if if_not_exists && !or_replace { return dec_json(&ex); }
            if !or_replace { return Err(DbError::TableExists(view.name)); }
        }
        tx.put(&self.engine, &sc, lock_mgr, key, enc_json(&view)?).await?;
        self.bump_catalog_version(tid, tx, lock_mgr).await?;
        Ok(view)
    }

    pub async fn get_view(&self, tid: TenantId, db_name: &str, view_name: &str, tx: Option<&Transaction>) -> DbResult<Option<ViewSchema>> {
        self.get_view_at(tid, db_name, view_name, tx, None).await
    }
    pub async fn get_view_at(&self, tid: TenantId, db_name: &str, view_name: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<ViewSchema>> {
        let (ldb, lview) = (db_name.to_ascii_lowercase(), view_name.to_ascii_lowercase());
        self.cached_get_opt(tid, &self.views_cache, (tid, ldb.clone(), lview.clone()), tx, as_of, || async {
            let Some(db) = self.get_database_at(tid, &ldb, tx, as_of).await? else { return Ok(None); };
            self.read_key(tid, &encode_view_key(tid, db.db_id, &lview), tx, as_of).await?.map(|b| dec_json(&b)).transpose()
        }).await
    }

    pub async fn list_views(&self, tid: TenantId, db_name: &str, tx: Option<&Transaction>) -> DbResult<Vec<ViewSchema>> {
        self.list_views_at(tid, db_name, tx, None).await
    }
    pub async fn list_views_at(&self, tid: TenantId, db_name: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<ViewSchema>> {
        let db = self.get_database_at(tid, db_name, tx, as_of).await?.ok_or_else(|| DbError::DatabaseNotFound(db_name.into()))?;
        self.list_json_sorted(tid, &encode_view_db_prefix(tid, db.db_id), tx, as_of, |v: &ViewSchema| &v.name).await
    }

    pub async fn drop_view(&self, tid: TenantId, db_name: &str, view_name: &str, if_exists: bool, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<bool> {
        let Some(db) = self.get_database(tid, db_name, Some(tx)).await? else {
            return if if_exists { Ok(false) } else { Err(DbError::DatabaseNotFound(db_name.into())) };
        };
        let (lower, sc) = (view_name.to_ascii_lowercase(), self.scoped(tid));
        let key = encode_view_key(tid, db.db_id, &lower);
        if tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, key.clone(), LockMode::Exclusive).await?.is_none() {
            return if if_exists { Ok(false) } else { Err(DbError::TableNotFound(lower)) };
        }
        tx.delete(&self.engine, &sc, lock_mgr, key).await?;
        self.bump_catalog_version(tid, tx, lock_mgr).await?;
        Ok(true)
    }

    pub async fn create_trigger(&self, tid: TenantId, db_name: &str, mut trig: TriggerSchema, or_replace: bool, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<TriggerSchema> {
        let db = self.lock_database_shared(tid, db_name, tx, lock_mgr).await?.ok_or_else(|| DbError::DatabaseNotFound(db_name.into()))?;
        trig.db_id = db.db_id; trig.name = trig.name.to_ascii_lowercase(); trig.table_name = trig.table_name.to_ascii_lowercase();
        let mut tbl = self.get_table_for_update(tid, db_name, &trig.table_name, tx, lock_mgr).await?.ok_or_else(|| DbError::TableNotFound(trig.table_name.clone()))?;
        let (sc, key) = (self.scoped(tid), encode_trigger_key(tid, db.db_id, &trig.table_name, &trig.name));
        if tx.lock_and_get_latest(&self.engine, &sc, lock_mgr, key.clone(), LockMode::Exclusive).await?.is_some() && !or_replace {
            return Err(DbError::SemanticError(format!("trigger '{}' already exists", trig.name)));
        }
        tx.put(&self.engine, &sc, lock_mgr, key, enc_json(&trig)?).await?;
        tbl.has_triggers = true;
        // Always rewrite table schema so its commit_ts bumps and concurrent RepeatableRead DML sees the trigger change.
        self.save_table_schema(tid, &tbl, tx, lock_mgr).await?;
        Ok(trig)
    }

    pub async fn list_triggers_at(&self, tid: TenantId, db_name: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Vec<TriggerSchema>> {
        let db = self.get_database_at(tid, db_name, tx, as_of).await?.ok_or_else(|| DbError::DatabaseNotFound(db_name.into()))?;
        self.list_json_sorted(tid, &encode_trigger_db_prefix(tid, db.db_id), tx, as_of, |t: &TriggerSchema| &t.name).await
    }

    pub async fn list_triggers_for_table(&self, tid: TenantId, db_name: &str, table_name: &str, tx: Option<&Transaction>) -> DbResult<Vec<TriggerSchema>> {
        Ok((*self.list_triggers_for_table_arc(tid, db_name, table_name, tx).await?).clone())
    }
    pub async fn list_triggers_for_table_arc(&self, tid: TenantId, db_name: &str, table_name: &str, tx: Option<&Transaction>) -> DbResult<Arc<Vec<TriggerSchema>>> {
        let (ldb, ltbl) = (db_name.to_ascii_lowercase(), table_name.to_ascii_lowercase());
        self.cached_get(tid, &self.triggers_cache, (tid, ldb.clone(), ltbl.clone()), tx, None, || async {
            let Some(db) = self.get_database(tid, &ldb, tx).await? else { return Ok(Arc::new(Vec::new())); };
            Ok(Arc::new(self.list_json_sorted(tid, &encode_trigger_table_prefix(tid, db.db_id, &ltbl), tx, None, |t: &TriggerSchema| &t.name).await?))
        }).await
    }

    pub async fn drop_trigger(&self, tid: TenantId, db_name: &str, trigger_name: &str, if_exists: bool, tx: &mut Transaction, lock_mgr: &LockManager) -> DbResult<bool> {
        let Some(db) = self.get_database(tid, db_name, Some(tx)).await? else {
            return if if_exists { Ok(false) } else { Err(DbError::DatabaseNotFound(db_name.into())) };
        };
        let (lower, sc) = (trigger_name.to_ascii_lowercase(), self.scoped(tid));
        let mut found = None;
        let dpfx = encode_trigger_db_prefix(tid, db.db_id);
        for (k, v) in tx.scan_at(&sc, &dpfx, &prefix_end(&dpfx).unwrap(), self.engine.visible_lsn()).await? {
            let t: TriggerSchema = dec_json(&v)?;
            if t.name.eq_ignore_ascii_case(&lower) { found = Some((k, t)); break; }
        }
        let Some((key, trig)) = found else {
            return if if_exists { Ok(false) } else { Err(DbError::SemanticError(format!("trigger '{lower}' does not exist"))) };
        };
        let mut tbl_opt = self.get_table_for_update(tid, db_name, &trig.table_name, tx, lock_mgr).await?;
        tx.delete(&self.engine, &sc, lock_mgr, key).await?;
        let tpfx = encode_trigger_table_prefix(tid, db.db_id, &trig.table_name);
        let remaining = tx.scan_at(&sc, &tpfx, &prefix_end(&tpfx).unwrap(), self.engine.visible_lsn()).await?;
        if let Some(ref mut tbl) = tbl_opt {
            tbl.has_triggers = !remaining.is_empty();
            // Always rewrite table schema so its commit_ts bumps and concurrent RepeatableRead DML never executes dropped trigger.
            self.save_table_schema(tid, tbl, tx, lock_mgr).await?;
        } else { self.bump_catalog_version(tid, tx, lock_mgr).await?; }
        Ok(true)
    }

    pub async fn next_auto_increment(&self, tid: TenantId, table_id: TableId, explicit_val: Option<u64>) -> DbResult<u64> {
        let cell = self.auto_inc.entry((tid, table_id)).or_insert_with(|| Arc::new(AsyncMutex::new(AutoIncState { next_val: 1, persisted_hi: 0, loaded: false }))).value().clone();
        let mut st = cell.lock().await;
        let (sc, seq_key) = (self.scoped(tid), encode_seq_key(tid, table_id));
        if !st.loaded {
            st.persisted_hi = match sc.get(&seq_key, self.engine.visible_lsn()).await? {
                Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()),
                _ => 0,
            };
            st.next_val = st.persisted_hi.saturating_add(1); st.loaded = true;
        }
        let (allocated, new_hi) = match explicit_val {
            Some(ev) => (ev, (ev > st.persisted_hi).then(|| ev.saturating_add(AUTO_INC_BLOCK_SIZE))),
            None => (st.next_val, (st.next_val > st.persisted_hi).then(|| st.next_val.saturating_add(AUTO_INC_BLOCK_SIZE - 1))),
        };
        if let Some(hi) = new_hi {
            sc.commit_ops(vec![WriteOp::Put { key: seq_key, value: Bytes::from(hi.to_le_bytes().to_vec()) }], Durability::Sync).await?;
            st.persisted_hi = hi;
        }
        st.next_val = explicit_val.map_or_else(|| allocated.saturating_add(1), |ev| st.next_val.max(ev.saturating_add(1)));
        Ok(allocated)
    }

    fn path_dict_cell(&self, tid: TenantId, table_id: TableId, idx_id: IndexId) -> Arc<PathDictEntry> {
        self.path_dicts.get(&(tid, table_id, idx_id)).map(|e| e.value().clone()).unwrap_or_else(|| {
            self.path_dicts.entry((tid, table_id, idx_id)).or_insert_with(|| Arc::new(PathDictEntry { fast_read: SyncRwLock::new(HashMap::new()), alloc_mu: AsyncMutex::new((1, false)) })).value().clone()
        })
    }

    pub async fn lookup_path_id(&self, tid: TenantId, table_id: TableId, idx_id: IndexId, norm_path: &str, tx: Option<&Transaction>) -> DbResult<Option<PathId>> {
        self.lookup_path_id_at(tid, table_id, idx_id, norm_path, tx, None).await
    }
    pub async fn lookup_path_id_at(&self, tid: TenantId, table_id: TableId, idx_id: IndexId, norm_path: &str, tx: Option<&Transaction>, as_of: Option<Lsn>) -> DbResult<Option<PathId>> {
        if as_of.is_none() && let Some(cell) = self.path_dicts.get(&(tid, table_id, idx_id)).map(|e| e.value().clone())
            && let Some(&pid) = cell.fast_read.read().get(norm_path)
        { return Ok(Some(pid)); }
        if let Some(raw) = self.read_key(tid, &encode_jpath_key(tid, table_id, idx_id, norm_path), tx, as_of).await? && raw.len() == 4 {
            let pid = u32::from_le_bytes(raw.as_ref().try_into().unwrap());
            if as_of.is_none() { self.path_dict_cell(tid, table_id, idx_id).fast_read.write().insert(norm_path.to_string(), pid); }
            return Ok(Some(pid));
        }
        Ok(None)
    }

    pub async fn get_or_alloc_path_id(&self, tid: TenantId, table_id: TableId, idx_id: IndexId, norm_path: &str, _tx: &mut Transaction, _lock_mgr: &LockManager) -> DbResult<PathId> {
        let cell = self.path_dict_cell(tid, table_id, idx_id);
        if let Some(&pid) = cell.fast_read.read().get(norm_path) { return Ok(pid); }
        Ok(self.get_or_alloc_path_ids_batch(tid, table_id, idx_id, &[norm_path]).await?[0])
    }

    pub async fn get_or_alloc_path_ids_batch(&self, tid: TenantId, table_id: TableId, idx_id: IndexId, paths: &[&str]) -> DbResult<Vec<PathId>> {
        let cell = self.path_dict_cell(tid, table_id, idx_id);
        {
            let r = cell.fast_read.read();
            let mut out = Vec::with_capacity(paths.len());
            if paths.iter().all(|p| if let Some(&id) = r.get(*p) { out.push(id); true } else { false }) { return Ok(out); }
        }
        let mut guard = cell.alloc_mu.lock().await;
        let sc = self.scoped(tid);
        if !guard.1 {
            let prefix = encode_jpath_prefix(tid, table_id, idx_id);
            let scanned = sc.scan(&prefix, &prefix_end(&prefix).unwrap(), self.engine.visible_lsn()).await?;
            let mut w = cell.fast_read.write();
            for (k, v) in scanned {
                if k.len() >= prefix.len() && v.len() == 4 {
                    let pid = u32::from_le_bytes(v.as_ref().try_into().unwrap());
                    w.insert(String::from_utf8_lossy(&k[prefix.len()..]).into_owned(), pid);
                    guard.0 = guard.0.max(pid + 1);
                }
            }
            guard.1 = true;
        }
        let (mut ops, mut pending, mut out) = (Vec::new(), Vec::new(), Vec::with_capacity(paths.len()));
        {
            let (r, mut local_new) = (cell.fast_read.read(), HashMap::<&str, PathId>::new());
            for &p in paths {
                if let Some(&id) = r.get(p).or_else(|| local_new.get(p)) { out.push(id); }
                else {
                    let id = guard.0.max(1); guard.0 = id + 1;
                    ops.push(WriteOp::Put { key: encode_jpath_key(tid, table_id, idx_id, p), value: Bytes::from(id.to_le_bytes().to_vec()) });
                    pending.push((p.to_string(), id)); local_new.insert(p, id); out.push(id);
                }
            }
        }
        if !ops.is_empty() {
            sc.commit_ops(ops, Durability::Sync).await?;
            let mut w = cell.fast_read.write();
            for (p, id) in pending { w.insert(p, id); }
        }
        Ok(out)
    }

    pub fn invalidate_table_caches(&self, tid: TenantId, table_id: TableId) {
        self.auto_inc.remove(&(tid, table_id));
        self.path_dicts.retain(|&(t, tbl, _), _| !(t == tid && tbl == table_id));
    }

    pub fn invalidate_tenant_caches(&self, tid: TenantId) {
        self.version_cache.invalidate(&tid);
        for (k, _) in &self.db_cache { if k.0 == tid { self.db_cache.invalidate(k.as_ref()); } }
        for (k, _) in &self.table_cache { if k.0 == tid { self.table_cache.invalidate(k.as_ref()); } }
        for (k, _) in &self.views_cache { if k.0 == tid { self.views_cache.invalidate(k.as_ref()); } }
        for (k, _) in &self.triggers_cache { if k.0 == tid { self.triggers_cache.invalidate(k.as_ref()); } }
        for (k, _) in &self.inbound_fk_cache { if k.0 == tid { self.inbound_fk_cache.invalidate(k.as_ref()); } }
        self.auto_inc.retain(|&(t, _), _| t != tid);
        self.path_dicts.retain(|&(t, _, _), _| t != tid);
    }
}
