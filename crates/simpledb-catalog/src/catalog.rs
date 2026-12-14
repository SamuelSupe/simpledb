use crate::schema::{
    DatabaseSchema, ForeignKeyDef, IndexKind, TableSchema, TableStats, TriggerSchema, ViewSchema,
};
use bytes::Bytes;
use dashmap::DashMap;
use moka::sync::Cache;
use parking_lot::RwLock as SyncRwLock;
use serde::Deserialize;
use simpledb_common::codec::{
    encode_catalog_version_key, encode_db_key, encode_db_prefix, encode_jpath_key,
    encode_jpath_prefix, encode_next_object_id_key, encode_seq_key, encode_table_db_prefix,
    encode_table_key, encode_table_stats_key, encode_trigger_db_prefix, encode_trigger_key,
    encode_trigger_table_prefix, encode_view_db_prefix, encode_view_key, prefix_end,
};
use simpledb_common::{
    DEFAULT_DATABASE, DatabaseId, DbError, DbResult, Durability, IndexId, IsolationLevel, Lsn,
    PathId, TableId, TenantId, dec_json, enc_json,
};
use simpledb_storage::{StorageEngine, TenantScopedStorage, WriteOp};
use simpledb_txn::{LockManager, LockMode, Transaction};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;

const AUTO_INC_BLOCK: u64 = 1000;

struct AutoIncState {
    next_val: Option<u64>,
    persisted_hi: u64,
    loaded: bool,
}
struct PathAllocState {
    next_id: PathId,
    loaded: bool,
    epoch: u64,
    map: HashMap<String, PathId>,
}
struct PathDictEntry {
    // PERF-2 (R2-04): in-place RwLock HashMap eliminates O(P^2) full-map cloning on every new path.
    fast_read: SyncRwLock<(u64, HashMap<String, PathId>)>,
    alloc_mu: AsyncMutex<PathAllocState>,
}

type InboundFkList = Arc<Vec<(Arc<TableSchema>, ForeignKeyDef)>>;

#[derive(Clone, PartialEq, Eq, Hash)]
enum CatKey {
    Ver(TenantId),
    Db(TenantId, String),
    Tbl(TenantId, String, String),
    View(TenantId, String, String),
    Trig(TenantId, String, String),
    InFk(TenantId, String, String),
    Stats(TenantId, DatabaseId, TableId),
}
impl CatKey {
    fn tid(&self) -> TenantId {
        match *self {
            Self::Ver(t)
            | Self::Db(t, _)
            | Self::Tbl(t, _, _)
            | Self::View(t, _, _)
            | Self::Trig(t, _, _)
            | Self::InFk(t, _, _)
            | Self::Stats(t, _, _) => t,
        }
    }
}

#[derive(Clone)]
enum CatVal {
    Ver(u64),
    Db(DatabaseSchema),
    Tbl(Arc<TableSchema>),
    View(ViewSchema),
    Trig(Arc<Vec<TriggerSchema>>),
    InFk(InboundFkList),
    Stats(Option<Arc<TableStats>>),
}

pub struct CatalogManager {
    pub table_locks: Arc<crate::table_locks::TableLocks>,
    engine: Arc<dyn StorageEngine>,
    auto_inc: DashMap<(TenantId, TableId), Arc<AsyncMutex<AutoIncState>>>,
    path_dicts: DashMap<(TenantId, TableId, IndexId), Arc<PathDictEntry>>,
    cache: Cache<CatKey, (u64, CatVal)>,
}

impl CatalogManager {
    pub fn new(engine: Arc<dyn StorageEngine>) -> Arc<Self> {
        Arc::new(Self {
            table_locks: Default::default(),
            engine,
            auto_inc: DashMap::new(),
            path_dicts: DashMap::new(),
            cache: Cache::builder().max_capacity(65_536).build(),
        })
    }
    #[inline]
    fn scoped(&self, tid: TenantId) -> TenantScopedStorage {
        TenantScopedStorage::new(self.engine.clone(), tid)
    }
    #[inline]
    fn cache_st(&self, tid: TenantId, tx: Option<&Transaction>, as_of: Option<Lsn>) -> (u64, bool) {
        let (ep, clsn) = self.engine.tenant_catalog_meta(tid);
        let ok = match (as_of, tx) {
            (Some(l), _) => l >= clsn,
            (None, Some(t)) => {
                t.write_buffer.catalog_write_count() == 0
                    && t.effective_read_ts(&self.engine) >= clsn
            }
            (None, None) => self.engine.visible_lsn() >= clsn,
        };
        (ep, ok)
    }
    #[allow(clippy::too_many_arguments)]
    async fn cached_opt<V, F, Fut>(
        &self,
        tid: TenantId,
        key: CatKey,
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
        extract: fn(CatVal) -> Option<V>,
        wrap: fn(V) -> CatVal,
        load: F,
    ) -> DbResult<Option<V>>
    where
        V: Clone,
        F: FnOnce() -> Fut,
        Fut: Future<Output = DbResult<Option<V>>>,
    {
        let (ep, ok) = self.cache_st(tid, tx, as_of);
        if ok
            && let Some((cep, val)) = self.cache.get(&key)
            && cep == ep
            && let Some(v) = extract(val)
        {
            return Ok(Some(v));
        }
        let val = load().await?;
        if let Some(ref f) = val {
            let (ep2, ok2) = self.cache_st(tid, tx, as_of);
            if ok && ok2 && ep2 == ep {
                self.cache.insert(key, (ep, wrap(f.clone())));
            }
        }
        Ok(val)
    }
    async fn read_key(
        &self,
        tid: TenantId,
        key: &[u8],
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
    ) -> DbResult<Option<Bytes>> {
        let sc = self.scoped(tid);
        if let Some(lsn) = as_of {
            return sc.get(key, lsn).await;
        }
        match tx {
            Some(t) => t.get_snapshot(&self.engine, &sc, key).await,
            None => sc.get(key, self.engine.visible_lsn()).await,
        }
    }
    async fn list_sorted<T: for<'de> Deserialize<'de>>(
        &self,
        tid: TenantId,
        pfx: &[u8],
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
        kf: impl Fn(&T) -> &str,
    ) -> DbResult<Vec<T>> {
        let (end, sc) = (prefix_end(pfx).unwrap(), self.scoped(tid));
        let raw = match (as_of, tx) {
            (Some(l), _) => sc.scan(pfx, &end, l).await?,
            (None, Some(t)) => t.scan_snapshot(&self.engine, &sc, pfx, &end).await?,
            (None, None) => sc.scan(pfx, &end, self.engine.visible_lsn()).await?,
        };
        let mut out: Vec<T> = raw
            .into_iter()
            .map(|(_, v)| dec_json(&v))
            .collect::<DbResult<_>>()?;
        out.sort_by(|a, b| kf(a).cmp(kf(b)));
        Ok(out)
    }
    async fn scan_pfx(
        &self,
        tid: TenantId,
        tx: &Transaction,
        pfx: &[u8],
        vis: Lsn,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        tx.scan_at(&self.scoped(tid), pfx, &prefix_end(pfx).unwrap(), vis)
            .await
    }
    async fn cleanup_table_meta(
        &self,
        tid: TenantId,
        db_id: DatabaseId,
        ts: &TableSchema,
        tx: &mut Transaction,
        lm: &LockManager,
        vis: Lsn,
    ) -> DbResult<()> {
        tx.delete_metadata_unchecked(lm, encode_table_stats_key(tid, db_id, ts.table_id))
            .await?;
        tx.delete_metadata_unchecked(lm, encode_seq_key(tid, ts.table_id))
            .await?;
        for idx in &ts.indexes {
            if matches!(idx.kind, IndexKind::Inverted(_)) {
                let jp = encode_jpath_prefix(tid, ts.table_id, idx.index_id);
                for (jk, _) in self.scan_pfx(tid, tx, &jp, vis).await? {
                    tx.delete_metadata_unchecked(lm, jk).await?;
                }
            }
        }
        Ok(())
    }
    pub async fn catalog_version(&self, tid: TenantId, tx: Option<&Transaction>) -> DbResult<u64> {
        Ok(self
            .cached_opt(
                tid,
                CatKey::Ver(tid),
                tx,
                None,
                |v| match v {
                    CatVal::Ver(x) => Some(x),
                    _ => None,
                },
                CatVal::Ver,
                || async {
                    Ok(Some(
                        match self
                            .read_key(tid, &encode_catalog_version_key(tid), tx, None)
                            .await?
                        {
                            Some(b) if b.len() == 8 => {
                                u64::from_le_bytes(b.as_ref().try_into().unwrap())
                            }
                            _ => 1,
                        },
                    ))
                },
            )
            .await?
            .unwrap())
    }
    async fn read_latest_in_tx(
        &self,
        tid: TenantId,
        k: &Bytes,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<Option<Bytes>> {
        tx.acquire_lock(lm, k.clone(), LockMode::Exclusive).await?;
        match tx.write_buffer.get(k)? {
            Some(v) => Ok(v),
            None => self.scoped(tid).get(k, self.engine.visible_lsn()).await,
        }
    }
    async fn alloc_object_id(
        &self,
        tid: TenantId,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<u32> {
        let k = encode_next_object_id_key(tid);
        let cur = match self.read_latest_in_tx(tid, &k, tx, lm).await? {
            Some(b) if b.len() == 4 => u32::from_le_bytes(b.as_ref().try_into().unwrap()),
            _ => 2,
        };
        let nxt = cur
            .checked_add(1)
            .ok_or_else(|| DbError::DataOutOfRange("catalog object_id overflow".into()))?;
        tx.put_metadata_unchecked(lm, k, Bytes::from(nxt.to_le_bytes().to_vec()))
            .await?;
        Ok(cur)
    }
    async fn bump_ver(
        &self,
        tid: TenantId,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<u64> {
        let k = encode_catalog_version_key(tid);
        let nxt = match self.read_latest_in_tx(tid, &k, tx, lm).await? {
            Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()),
            _ => 1,
        }
        .saturating_add(1);
        tx.put_metadata_unchecked(lm, k, Bytes::from(nxt.to_le_bytes().to_vec()))
            .await?;
        Ok(nxt)
    }
    pub async fn get_database(
        &self,
        tid: TenantId,
        db: &str,
        tx: Option<&Transaction>,
    ) -> DbResult<Option<DatabaseSchema>> {
        self.get_database_at(tid, db, tx, None).await
    }
    pub async fn get_database_at(
        &self,
        tid: TenantId,
        db: &str,
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
    ) -> DbResult<Option<DatabaseSchema>> {
        let l = db.to_ascii_lowercase();
        self.cached_opt(
            tid,
            CatKey::Db(tid, l.clone()),
            tx,
            as_of,
            |v| match v {
                CatVal::Db(d) => Some(d),
                _ => None,
            },
            CatVal::Db,
            || async {
                Ok(
                    match self
                        .read_key(tid, &encode_db_key(tid, &l), tx, as_of)
                        .await?
                    {
                        Some(b) => Some(dec_json(&b)?),
                        None if l == DEFAULT_DATABASE => Some(DatabaseSchema {
                            db_id: 1,
                            name: DEFAULT_DATABASE.into(),
                        }),
                        None => None,
                    },
                )
            },
        )
        .await
    }
    pub async fn list_databases(
        &self,
        tid: TenantId,
        tx: Option<&Transaction>,
    ) -> DbResult<Vec<DatabaseSchema>> {
        self.list_databases_at(tid, tx, None).await
    }
    pub async fn list_databases_at(
        &self,
        tid: TenantId,
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
    ) -> DbResult<Vec<DatabaseSchema>> {
        let mut dbs: Vec<DatabaseSchema> = self
            .list_sorted(
                tid,
                &encode_db_prefix(tid),
                tx,
                as_of,
                |d: &DatabaseSchema| &d.name,
            )
            .await?;
        if !dbs.iter().any(|d| d.name == DEFAULT_DATABASE) {
            dbs.push(DatabaseSchema {
                db_id: 1,
                name: DEFAULT_DATABASE.into(),
            });
            dbs.sort_by(|a, b| a.name.cmp(&b.name));
        }
        Ok(dbs)
    }
    async fn lock_db_shared(
        &self,
        tid: TenantId,
        db: &str,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<Option<DatabaseSchema>> {
        let l = db.to_ascii_lowercase();
        if l == DEFAULT_DATABASE {
            return Ok(Some(DatabaseSchema {
                db_id: 1,
                name: DEFAULT_DATABASE.into(),
            }));
        }
        tx.lock_and_get_latest(
            &self.engine,
            &self.scoped(tid),
            lm,
            encode_db_key(tid, &l),
            LockMode::Shared,
        )
        .await?
        .map(|b| dec_json(&b))
        .transpose()
    }
    pub async fn create_database(
        &self,
        tid: TenantId,
        db: &str,
        if_ne: bool,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<DatabaseSchema> {
        let (l, sc) = (db.to_ascii_lowercase(), self.scoped(tid));
        let k = encode_db_key(tid, &l);
        if let Some(ex) = tx
            .lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive)
            .await?
        {
            return if if_ne {
                dec_json(&ex)
            } else {
                Err(DbError::DatabaseExists(l))
            };
        }
        if l == DEFAULT_DATABASE && !if_ne {
            return Err(DbError::DatabaseExists(l));
        }
        let s = DatabaseSchema {
            db_id: if l == DEFAULT_DATABASE {
                1
            } else {
                self.alloc_object_id(tid, tx, lm).await?
            },
            name: l,
        };
        tx.put(&self.engine, &sc, lm, k, enc_json(&s)?).await?;
        self.bump_ver(tid, tx, lm).await?;
        Ok(s)
    }
    pub async fn drop_database(
        &self,
        tid: TenantId,
        db: &str,
        if_ex: bool,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<()> {
        self.drop_database_returning_table_ids(tid, db, if_ex, tx, lm)
            .await
            .map(|_| ())
    }
    pub async fn drop_database_returning_table_ids(
        &self,
        tid: TenantId,
        db: &str,
        if_ex: bool,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<Vec<TableId>> {
        let (l, sc) = (db.to_ascii_lowercase(), self.scoped(tid));
        if l == DEFAULT_DATABASE {
            return Err(DbError::Forbidden(
                "cannot drop built-in default database".into(),
            ));
        }
        let k = encode_db_key(tid, &l);
        let Some(ex) = tx
            .lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive)
            .await?
        else {
            return if if_ex {
                Ok(Vec::new())
            } else {
                Err(DbError::DatabaseNotFound(l))
            };
        };
        let (d, vis, mut dropped) = (
            dec_json::<DatabaseSchema>(&ex)?,
            self.engine.visible_lsn(),
            Vec::new(),
        );
        for (ck, cv) in self
            .scan_pfx(tid, tx, &encode_table_db_prefix(tid, d.db_id), vis)
            .await?
        {
            tx.delete_metadata_unchecked(lm, ck).await?;
            if let Ok(ts) = dec_json::<TableSchema>(&cv) {
                self.table_locks.check(tid, db, &ts.name, true)?;
                dropped.push(ts.table_id);
                self.cleanup_table_meta(tid, d.db_id, &ts, tx, lm, vis)
                    .await?;
            }
        }
        for p in [
            encode_view_db_prefix(tid, d.db_id),
            encode_trigger_db_prefix(tid, d.db_id),
        ] {
            for (ck, _) in self.scan_pfx(tid, tx, &p, vis).await? {
                tx.delete_metadata_unchecked(lm, ck).await?;
            }
        }
        tx.delete(&self.engine, &sc, lm, k).await?;
        self.bump_ver(tid, tx, lm).await?;
        Ok(dropped)
    }
    pub async fn get_table_arc(
        &self,
        tid: TenantId,
        db: &str,
        tbl: &str,
        tx: Option<&Transaction>,
    ) -> DbResult<Option<Arc<TableSchema>>> {
        self.get_table_arc_at(tid, db, tbl, tx, None).await
    }
    pub async fn get_table_arc_at(
        &self,
        tid: TenantId,
        db: &str,
        tbl: &str,
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
    ) -> DbResult<Option<Arc<TableSchema>>> {
        let (ldb, ltbl) = (db.to_ascii_lowercase(), tbl.to_ascii_lowercase());
        self.table_locks.check(tid, &ldb, &ltbl, false)?;
        self.cached_opt(
            tid,
            CatKey::Tbl(tid, ldb.clone(), ltbl.clone()),
            tx,
            as_of,
            |v| match v {
                CatVal::Tbl(a) => Some(a),
                _ => None,
            },
            CatVal::Tbl,
            || async {
                let Some(d) = self.get_database_at(tid, &ldb, tx, as_of).await? else {
                    return Ok(None);
                };
                self.read_key(tid, &encode_table_key(tid, d.db_id, &ltbl), tx, as_of)
                    .await?
                    .map(|b| dec_json(&b).map(Arc::new))
                    .transpose()
            },
        )
        .await
    }
    pub async fn get_table(
        &self,
        tid: TenantId,
        db: &str,
        tbl: &str,
        tx: Option<&Transaction>,
    ) -> DbResult<Option<TableSchema>> {
        self.get_table_at(tid, db, tbl, tx, None).await
    }
    pub async fn get_table_at(
        &self,
        tid: TenantId,
        db: &str,
        tbl: &str,
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
    ) -> DbResult<Option<TableSchema>> {
        Ok(self
            .get_table_arc_at(tid, db, tbl, tx, as_of)
            .await?
            .map(|a| (*a).clone()))
    }
    pub async fn get_table_for_update(
        &self,
        tid: TenantId,
        db: &str,
        tbl: &str,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<Option<TableSchema>> {
        self.lock_table_schema(tid, db, tbl, tx, lm, true).await
    }
    pub async fn lock_table_schema(
        &self,
        tid: TenantId,
        db: &str,
        tbl: &str,
        tx: &mut Transaction,
        lm: &LockManager,
        write: bool,
    ) -> DbResult<Option<TableSchema>> {
        let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else {
            return Ok(None);
        };
        let raw = tx
            .lock_and_get_latest(
                &self.engine,
                &self.scoped(tid),
                lm,
                encode_table_key(tid, d.db_id, &tbl.to_ascii_lowercase()),
                LockMode::Exclusive,
            )
            .await?;
        self.table_locks.check(tid, db, tbl, write)?;
        raw.map(|b| dec_json(&b)).transpose()
    }
    pub async fn get_table_for_dml(
        &self,
        tid: TenantId,
        db: &str,
        tbl: &str,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<Option<Arc<TableSchema>>> {
        let db_k = (!db.eq_ignore_ascii_case(DEFAULT_DATABASE))
            .then(|| encode_db_key(tid, &db.to_ascii_lowercase()));
        let had_db = db_k.as_ref().is_some_and(|k| tx.held_locks.contains_key(k));
        let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else {
            // BUG-62: release provisional Shared DB lock when database does not exist.
            if !had_db && let Some(ref dk) = db_k {
                tx.unlock_provisional(lm, dk);
            }
            return Ok(None);
        };
        let (ldb, ltbl, sc) = (d.name, tbl.to_ascii_lowercase(), self.scoped(tid));
        let k = encode_table_key(tid, d.db_id, &ltbl);
        let had_tbl = tx.held_locks.contains_key(&k);
        let release_prov = |tx: &mut Transaction| {
            if !had_tbl {
                tx.unlock_provisional(lm, &k);
            }
            if !had_db && let Some(ref dk) = db_k {
                tx.unlock_provisional(lm, dk);
            }
        };
        let Some(raw) = tx
            .lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Shared)
            .await?
        else {
            // BUG-62: release provisional Shared DB/table locks when table does not exist.
            release_prov(tx);
            return Ok(None);
        };
        self.table_locks.check(tid, db, tbl, true)?;
        let (ep, clsn) = self.engine.tenant_catalog_meta(tid);
        let staged = tx.write_buffer.get(&k)?.is_some();
        if tx.isolation != IsolationLevel::ReadCommitted
            && clsn > tx.read_ts
            && !staged
            && sc
                .get_latest_commit_ts(&k, self.engine.visible_lsn())
                .await?
                .is_some_and(|c| c > tx.read_ts)
        {
            release_prov(tx);
            return Err(DbError::WriteConflict(format!(
                "table '{tbl}' schema changed concurrently; retry transaction"
            )));
        }
        if !staged {
            let ck = CatKey::Tbl(tid, ldb, ltbl);
            if let Some((ce, CatVal::Tbl(arc))) = self.cache.get(&ck)
                && ce == ep
            {
                return Ok(Some(arc));
            }
            let arc: Arc<TableSchema> = Arc::new(dec_json(&raw)?);
            let (ep2, clsn2) = self.engine.tenant_catalog_meta(tid);
            if ep2 == ep && self.engine.visible_lsn() >= clsn2 {
                self.cache.insert(ck, (ep, CatVal::Tbl(arc.clone())));
            }
            return Ok(Some(arc));
        }
        Ok(Some(Arc::new(dec_json(&raw)?)))
    }
    pub async fn list_tables(
        &self,
        tid: TenantId,
        db: &str,
        tx: Option<&Transaction>,
    ) -> DbResult<Vec<TableSchema>> {
        self.list_tables_at(tid, db, tx, None).await
    }
    pub async fn list_tables_at(
        &self,
        tid: TenantId,
        db: &str,
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
    ) -> DbResult<Vec<TableSchema>> {
        let d = self
            .get_database_at(tid, db, tx, as_of)
            .await?
            .ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        self.list_sorted(
            tid,
            &encode_table_db_prefix(tid, d.db_id),
            tx,
            as_of,
            |t: &TableSchema| &t.name,
        )
        .await
    }
    pub async fn list_inbound_fks(
        &self,
        tid: TenantId,
        db: &str,
        parent: &str,
        tx: Option<&Transaction>,
    ) -> DbResult<InboundFkList> {
        let (ldb, lp) = (db.to_ascii_lowercase(), parent.to_ascii_lowercase());
        Ok(self
            .cached_opt(
                tid,
                CatKey::InFk(tid, ldb.clone(), lp.clone()),
                tx,
                None,
                |v| match v {
                    CatVal::InFk(x) => Some(x),
                    _ => None,
                },
                CatVal::InFk,
                || async {
                    let mut out = Vec::new();
                    for tbl in self.list_tables(tid, &ldb, tx).await? {
                        let ms: Vec<_> = tbl
                            .foreign_keys
                            .iter()
                            .filter(|f| f.ref_table.eq_ignore_ascii_case(&lp))
                            .cloned()
                            .collect();
                        if !ms.is_empty() {
                            let a = Arc::new(tbl);
                            for fk in ms {
                                out.push((a.clone(), fk));
                            }
                        }
                    }
                    Ok(Some(Arc::new(out)))
                },
            )
            .await?
            .unwrap())
    }
    pub async fn create_table(
        &self,
        tid: TenantId,
        db: &str,
        s: TableSchema,
        if_ne: bool,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<TableSchema> {
        self.create_table_with_auto_increment(tid, db, s, if_ne, None, tx, lm)
            .await
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn create_table_with_auto_increment(
        &self,
        tid: TenantId,
        db: &str,
        mut s: TableSchema,
        if_ne: bool,
        start: Option<u64>,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<TableSchema> {
        let d = self
            .lock_db_shared(tid, db, tx, lm)
            .await?
            .ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        s.name = s.name.to_ascii_lowercase();
        s.db_id = d.db_id;
        let (sc, k) = (self.scoped(tid), encode_table_key(tid, d.db_id, &s.name));
        if let Some(ex) = tx
            .lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive)
            .await?
        {
            return if if_ne {
                dec_json(&ex)
            } else {
                Err(DbError::TableExists(s.name))
            };
        }
        if s.table_id == 0 {
            s.table_id = self.alloc_object_id(tid, tx, lm).await?;
        }
        if let Some(start) = start
            && s.has_visible_auto_increment()
        {
            self.stage_sequence(tid, s.table_id, start, tx, lm).await?;
        }
        tx.put(&self.engine, &sc, lm, k, enc_json(&s)?).await?;
        self.bump_ver(tid, tx, lm).await?;
        Ok(s)
    }
    /// Upsert a distributed table schema onto a Cell using a router-assigned global `table_id`.
    pub async fn upsert_distributed_table_schema(
        &self,
        tid: TenantId,
        db: &str,
        mut s: TableSchema,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<TableSchema> {
        let d = self
            .lock_db_shared(tid, db, tx, lm)
            .await?
            .ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        s.db_id = d.db_id;
        s.name = s.name.to_ascii_lowercase();
        let sc = self.scoped(tid);
        let k = encode_table_key(tid, d.db_id, &s.name);
        tx.put(&self.engine, &sc, lm, k, enc_json(&s)?).await?;
        self.bump_ver(tid, tx, lm).await?;
        Ok(s)
    }
    pub async fn save_table_schema(
        &self,
        tid: TenantId,
        s: &TableSchema,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<()> {
        tx.put(
            &self.engine,
            &self.scoped(tid),
            lm,
            encode_table_key(tid, s.db_id, &s.name),
            enc_json(s)?,
        )
        .await?;
        self.bump_ver(tid, tx, lm).await?;
        Ok(())
    }
    pub async fn rename_table(
        &self,
        tid: TenantId,
        db: &str,
        old_tbl: &str,
        new_tbl: &str,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<TableSchema> {
        let d = self
            .lock_db_shared(tid, db, tx, lm)
            .await?
            .ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        let (lo, ln, sc) = (
            old_tbl.to_ascii_lowercase(),
            new_tbl.to_ascii_lowercase(),
            self.scoped(tid),
        );
        if lo == ln {
            return self
                .get_table_for_update(tid, db, old_tbl, tx, lm)
                .await?
                .ok_or(DbError::TableNotFound(lo));
        }
        let (ok, nk) = (
            encode_table_key(tid, d.db_id, &lo),
            encode_table_key(tid, d.db_id, &ln),
        );
        let (raw_old, raw_new) = if ok < nk {
            (
                tx.lock_and_get_latest(&self.engine, &sc, lm, ok.clone(), LockMode::Exclusive)
                    .await?,
                tx.lock_and_get_latest(&self.engine, &sc, lm, nk.clone(), LockMode::Exclusive)
                    .await?,
            )
        } else {
            let b = tx
                .lock_and_get_latest(&self.engine, &sc, lm, nk.clone(), LockMode::Exclusive)
                .await?;
            (
                tx.lock_and_get_latest(&self.engine, &sc, lm, ok.clone(), LockMode::Exclusive)
                    .await?,
                b,
            )
        };
        self.table_locks.check(tid, db, &lo, true)?;
        self.table_locks.check(tid, db, &ln, true)?;
        let Some(raw) = raw_old else {
            return Err(DbError::TableNotFound(lo));
        };
        if raw_new.is_some() {
            return Err(DbError::TableExists(ln));
        }
        let mut s: TableSchema = dec_json(&raw)?;
        let mut pks: Vec<Bytes> = s
            .foreign_keys
            .iter()
            .map(|fk| fk.ref_table.to_ascii_lowercase())
            .filter(|rt| rt != &lo && rt != &ln)
            .map(|rt| encode_table_key(tid, d.db_id, &rt))
            .collect();
        pks.sort();
        pks.dedup();
        for pk in pks {
            tx.acquire_lock(lm, pk, LockMode::Shared).await?;
        }
        s.name = ln.clone();
        for fk in &mut s.foreign_keys {
            if fk.ref_table.eq_ignore_ascii_case(&lo) {
                fk.ref_table = ln.clone();
            }
        }
        tx.delete(&self.engine, &sc, lm, ok).await?;
        tx.put(&self.engine, &sc, lm, nk.clone(), enc_json(&s)?)
            .await?;
        let (tbp, mut updated, mut has_in, mut pass) = (
            encode_table_db_prefix(tid, d.db_id),
            HashSet::new(),
            s.has_inbound_fks,
            0usize,
        );
        loop {
            let mut cks = Vec::new();
            for (ck, cv) in self
                .scan_pfx(tid, tx, &tbp, self.engine.visible_lsn())
                .await?
            {
                let Ok(cs) = dec_json::<TableSchema>(&cv) else {
                    continue;
                };
                if cs.table_id == s.table_id {
                    continue;
                }
                if cs
                    .foreign_keys
                    .iter()
                    .any(|fk| fk.ref_table.eq_ignore_ascii_case(&lo))
                    && !updated.contains(&ck)
                {
                    cks.push(ck);
                }
                if cs
                    .foreign_keys
                    .iter()
                    .any(|fk| fk.ref_table.eq_ignore_ascii_case(&ln))
                {
                    has_in = true;
                }
            }
            if cks.is_empty() {
                break;
            }
            if pass >= 3 {
                return Err(DbError::WriteConflict(
                    "concurrent schema change during RENAME TABLE".into(),
                ));
            }
            pass += 1;
            cks.sort();
            let mut rescan = false;
            for ck in cks {
                if let Some(cv) = tx
                    .lock_and_get_latest(&self.engine, &sc, lm, ck.clone(), LockMode::Exclusive)
                    .await?
                {
                    let mut cs: TableSchema = dec_json(&cv)?;
                    self.table_locks.check(tid, db, &cs.name, true)?;
                    let mut ch = false;
                    for fk in &mut cs.foreign_keys {
                        if fk.ref_table.eq_ignore_ascii_case(&lo) {
                            fk.ref_table = ln.clone();
                            ch = true;
                            has_in = true;
                        }
                    }
                    if ch {
                        tx.put(&self.engine, &sc, lm, ck.clone(), enc_json(&cs)?)
                            .await?;
                    }
                    updated.insert(ck);
                } else {
                    rescan = true;
                }
            }
            if !rescan {
                break;
            }
        }
        if has_in && !s.has_inbound_fks {
            s.has_inbound_fks = true;
            tx.put(&self.engine, &sc, lm, nk, enc_json(&s)?).await?;
        }
        let tp = encode_trigger_table_prefix(tid, d.db_id, &lo);
        for (gk, gv) in self
            .scan_pfx(tid, tx, &tp, self.engine.visible_lsn())
            .await?
        {
            let mut tr: TriggerSchema = dec_json(&gv)?;
            tr.table_name = ln.clone();
            tx.delete(&self.engine, &sc, lm, gk).await?;
            tx.put(
                &self.engine,
                &sc,
                lm,
                encode_trigger_key(tid, d.db_id, &ln, &tr.name),
                enc_json(&tr)?,
            )
            .await?;
        }
        self.bump_ver(tid, tx, lm).await?;
        Ok(s)
    }
    /// Replace only the storage identity under the caller's exclusive schema lock.
    /// New writes in the same batch must not reuse the old sequence or path dictionary.
    pub async fn reset_table_storage(
        &self,
        tid: TenantId,
        mut s: TableSchema,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<()> {
        self.cleanup_table_meta(tid, s.db_id, &s, tx, lm, self.engine.visible_lsn())
            .await?;
        self.invalidate_table_caches(tid, s.table_id);
        s.table_id = self.alloc_object_id(tid, tx, lm).await?;
        if s.columns.iter().any(|c| c.auto_increment) {
            self.stage_sequence(tid, s.table_id, 1, tx, lm).await?;
        }
        self.save_table_schema(tid, &s, tx, lm).await
    }
    pub async fn drop_table(
        &self,
        tid: TenantId,
        db: &str,
        tbl: &str,
        if_ex: bool,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<Option<TableSchema>> {
        let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else {
            return if if_ex {
                Ok(None)
            } else {
                Err(DbError::DatabaseNotFound(db.into()))
            };
        };
        let (l, sc) = (tbl.to_ascii_lowercase(), self.scoped(tid));
        let k = encode_table_key(tid, d.db_id, &l);
        let Some(ex) = tx
            .lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive)
            .await?
        else {
            return if if_ex {
                Ok(None)
            } else {
                Err(DbError::TableNotFound(l))
            };
        };
        let (s, vis) = (dec_json::<TableSchema>(&ex)?, self.engine.visible_lsn());
        self.table_locks.check(tid, db, &l, true)?;
        tx.delete(&self.engine, &sc, lm, k).await?;
        self.cleanup_table_meta(tid, d.db_id, &s, tx, lm, vis)
            .await?;
        for (gk, _) in self
            .scan_pfx(tid, tx, &encode_trigger_table_prefix(tid, d.db_id, &l), vis)
            .await?
        {
            tx.delete(&self.engine, &sc, lm, gk).await?;
        }
        self.bump_ver(tid, tx, lm).await?;
        Ok(Some(s))
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn create_view(
        &self,
        tid: TenantId,
        db: &str,
        mut v: ViewSchema,
        or_rep: bool,
        if_ne: bool,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<ViewSchema> {
        let d = self
            .lock_db_shared(tid, db, tx, lm)
            .await?
            .ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        v.db_id = d.db_id;
        v.name = v.name.to_ascii_lowercase();
        let (sc, k) = (self.scoped(tid), encode_view_key(tid, d.db_id, &v.name));
        if let Some(ex) = tx
            .lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive)
            .await?
        {
            if if_ne && !or_rep {
                return dec_json(&ex);
            }
            if !or_rep {
                return Err(DbError::TableExists(v.name));
            }
        }
        tx.put(&self.engine, &sc, lm, k, enc_json(&v)?).await?;
        self.bump_ver(tid, tx, lm).await?;
        Ok(v)
    }
    pub async fn get_view_at(
        &self,
        tid: TenantId,
        db: &str,
        v: &str,
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
    ) -> DbResult<Option<ViewSchema>> {
        let (ldb, lv) = (db.to_ascii_lowercase(), v.to_ascii_lowercase());
        self.cached_opt(
            tid,
            CatKey::View(tid, ldb.clone(), lv.clone()),
            tx,
            as_of,
            |v| match v {
                CatVal::View(x) => Some(x),
                _ => None,
            },
            CatVal::View,
            || async {
                let Some(d) = self.get_database_at(tid, &ldb, tx, as_of).await? else {
                    return Ok(None);
                };
                self.read_key(tid, &encode_view_key(tid, d.db_id, &lv), tx, as_of)
                    .await?
                    .map(|b| dec_json(&b))
                    .transpose()
            },
        )
        .await
    }
    pub async fn list_views_at(
        &self,
        tid: TenantId,
        db: &str,
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
    ) -> DbResult<Vec<ViewSchema>> {
        let d = self
            .get_database_at(tid, db, tx, as_of)
            .await?
            .ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        self.list_sorted(
            tid,
            &encode_view_db_prefix(tid, d.db_id),
            tx,
            as_of,
            |v: &ViewSchema| &v.name,
        )
        .await
    }
    pub async fn drop_view(
        &self,
        tid: TenantId,
        db: &str,
        v: &str,
        if_ex: bool,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<bool> {
        let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else {
            return if if_ex {
                Ok(false)
            } else {
                Err(DbError::DatabaseNotFound(db.into()))
            };
        };
        let (l, sc) = (v.to_ascii_lowercase(), self.scoped(tid));
        let k = encode_view_key(tid, d.db_id, &l);
        if tx
            .lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive)
            .await?
            .is_none()
        {
            return if if_ex {
                Ok(false)
            } else {
                Err(DbError::TableNotFound(l))
            };
        }
        tx.delete(&self.engine, &sc, lm, k).await?;
        self.bump_ver(tid, tx, lm).await?;
        Ok(true)
    }
    pub async fn create_trigger(
        &self,
        tid: TenantId,
        db: &str,
        mut tr: TriggerSchema,
        or_rep: bool,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<TriggerSchema> {
        let d = self
            .lock_db_shared(tid, db, tx, lm)
            .await?
            .ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        tr.db_id = d.db_id;
        tr.name = tr.name.to_ascii_lowercase();
        tr.table_name = tr.table_name.to_ascii_lowercase();
        // BUG-62: lock DB-scoped trigger name key before uniqueness scan so concurrent CREATE TRIGGER on different tables serialize.
        tx.acquire_lock(
            lm,
            encode_trigger_key(tid, d.db_id, "", &tr.name),
            LockMode::Exclusive,
        )
        .await?;
        let mut tbl = self
            .get_table_for_update(tid, db, &tr.table_name, tx, lm)
            .await?
            .ok_or_else(|| DbError::TableNotFound(tr.table_name.clone()))?;
        let (sc, k, dp) = (
            self.scoped(tid),
            encode_trigger_key(tid, d.db_id, &tr.table_name, &tr.name),
            encode_trigger_db_prefix(tid, d.db_id),
        );
        for (_, v) in self
            .scan_pfx(tid, tx, &dp, self.engine.visible_lsn())
            .await?
        {
            if let Ok(ex) = dec_json::<TriggerSchema>(&v)
                && ex.name.eq_ignore_ascii_case(&tr.name)
                && (!or_rep || !ex.table_name.eq_ignore_ascii_case(&tr.table_name))
            {
                return Err(DbError::SemanticError(format!(
                    "trigger '{}' already exists",
                    tr.name
                )));
            }
        }
        if tx
            .lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive)
            .await?
            .is_some()
            && !or_rep
        {
            return Err(DbError::SemanticError(format!(
                "trigger '{}' already exists",
                tr.name
            )));
        }
        tx.put(&self.engine, &sc, lm, k, enc_json(&tr)?).await?;
        tbl.has_triggers = true;
        self.save_table_schema(tid, &tbl, tx, lm).await?;
        Ok(tr)
    }
    pub async fn list_triggers_at(
        &self,
        tid: TenantId,
        db: &str,
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
    ) -> DbResult<Vec<TriggerSchema>> {
        let d = self
            .get_database_at(tid, db, tx, as_of)
            .await?
            .ok_or_else(|| DbError::DatabaseNotFound(db.into()))?;
        self.list_sorted(
            tid,
            &encode_trigger_db_prefix(tid, d.db_id),
            tx,
            as_of,
            |t: &TriggerSchema| &t.name,
        )
        .await
    }
    pub async fn list_triggers_for_dml(
        &self,
        tid: TenantId,
        db: &str,
        tbl: &str,
        tx: &Transaction,
    ) -> DbResult<Arc<Vec<TriggerSchema>>> {
        let (ldb, lt, (ep, clsn), vis) = (
            db.to_ascii_lowercase(),
            tbl.to_ascii_lowercase(),
            self.engine.tenant_catalog_meta(tid),
            self.engine.visible_lsn(),
        );
        let (cache_ok, ck) = (
            tx.write_buffer.catalog_write_count() == 0 && vis >= clsn,
            CatKey::Trig(tid, ldb.clone(), lt.clone()),
        );
        if cache_ok
            && let Some((cep, CatVal::Trig(val))) = self.cache.get(&ck)
            && cep == ep
        {
            tx.observe_read_ts(vis);
            return Ok(val);
        }
        let sc = self.scoped(tid);
        let db_opt = if ldb == DEFAULT_DATABASE {
            Some(DatabaseSchema {
                db_id: 1,
                name: DEFAULT_DATABASE.into(),
            })
        } else {
            tx.get_at(&sc, &encode_db_key(tid, &ldb), vis)
                .await?
                .map(|b| dec_json(&b))
                .transpose()?
        };
        let Some(d) = db_opt else {
            return Ok(Arc::new(Vec::new()));
        };
        let mut out: Vec<TriggerSchema> = self
            .scan_pfx(
                tid,
                tx,
                &encode_trigger_table_prefix(tid, d.db_id, &lt),
                vis,
            )
            .await?
            .into_iter()
            .map(|(_, v)| dec_json(&v))
            .collect::<DbResult<_>>()?;
        out.sort_by(|a, b| a.name.cmp(&b.name));
        let arc = Arc::new(out);
        let (ep2, clsn2) = self.engine.tenant_catalog_meta(tid);
        if cache_ok && ep2 == ep && self.engine.visible_lsn() >= clsn2 {
            self.cache.insert(ck, (ep, CatVal::Trig(arc.clone())));
        }
        Ok(arc)
    }
    pub async fn drop_trigger(
        &self,
        tid: TenantId,
        db: &str,
        trig: &str,
        if_ex: bool,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<bool> {
        let Some(d) = self.lock_db_shared(tid, db, tx, lm).await? else {
            return if if_ex {
                Ok(false)
            } else {
                Err(DbError::DatabaseNotFound(db.into()))
            };
        };
        let (l, sc, dp) = (
            trig.to_ascii_lowercase(),
            self.scoped(tid),
            encode_trigger_db_prefix(tid, d.db_id),
        );
        tx.acquire_lock(
            lm,
            encode_trigger_key(tid, d.db_id, "", &l),
            LockMode::Exclusive,
        )
        .await?;
        for _ in 0..3 {
            let mut found = None;
            for (k, v) in self
                .scan_pfx(tid, tx, &dp, self.engine.visible_lsn())
                .await?
            {
                let t: TriggerSchema = dec_json(&v)?;
                if t.name.eq_ignore_ascii_case(&l) {
                    found = Some((k, t));
                    break;
                }
            }
            let Some((k, t)) = found else {
                break;
            };
            let mut tbl_opt = self
                .get_table_for_update(tid, db, &t.table_name, tx, lm)
                .await?;
            if tx
                .lock_and_get_latest(&self.engine, &sc, lm, k.clone(), LockMode::Exclusive)
                .await?
                .is_none()
            {
                continue;
            }
            tx.delete(&self.engine, &sc, lm, k).await?;
            let rem = self
                .scan_pfx(
                    tid,
                    tx,
                    &encode_trigger_table_prefix(tid, d.db_id, &t.table_name),
                    self.engine.visible_lsn(),
                )
                .await?;
            if let Some(ref mut tbl) = tbl_opt {
                tbl.has_triggers = !rem.is_empty();
                self.save_table_schema(tid, tbl, tx, lm).await?;
            } else {
                self.bump_ver(tid, tx, lm).await?;
            }
            return Ok(true);
        }
        if if_ex {
            Ok(false)
        } else {
            Err(DbError::SemanticError(format!(
                "trigger '{l}' does not exist"
            )))
        }
    }
    async fn load_auto_inc(
        &self,
        st: &mut AutoIncState,
        sc: &TenantScopedStorage,
        sk: &Bytes,
    ) -> DbResult<()> {
        if !st.loaded {
            st.persisted_hi = match sc.get(sk, self.engine.visible_lsn()).await? {
                Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()),
                _ => 0,
            };
            st.next_val = st.persisted_hi.checked_add(1);
            st.loaded = true;
        }
        Ok(())
    }
    async fn persist_auto_inc_hi(
        st: &mut AutoIncState,
        sc: &TenantScopedStorage,
        sk: Bytes,
        hi: u64,
    ) -> DbResult<()> {
        st.loaded = false;
        sc.commit_ops(
            vec![WriteOp::Put {
                key: sk,
                value: Bytes::from(hi.to_le_bytes().to_vec()),
            }],
            Durability::Sync,
        )
        .await?;
        st.persisted_hi = hi;
        st.loaded = true;
        Ok(())
    }
    fn auto_inc_cell(&self, tid: TenantId, tbl_id: TableId) -> Arc<AsyncMutex<AutoIncState>> {
        self.auto_inc
            .entry((tid, tbl_id))
            .or_insert_with(|| {
                Arc::new(AsyncMutex::new(AutoIncState {
                    next_val: Some(1),
                    persisted_hi: 0,
                    loaded: false,
                }))
            })
            .value()
            .clone()
    }
    // New and truncated tables have no committed storage identity. Keep the initial
    // high watermark in the DDL transaction, including inserts in the same batch.
    async fn stage_sequence(
        &self,
        tid: TenantId,
        table: TableId,
        start: u64,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<()> {
        self.auto_inc.remove(&(tid, table));
        tx.put_metadata_unchecked(
            lm,
            encode_seq_key(tid, table),
            Bytes::copy_from_slice(&start.saturating_sub(1).to_le_bytes()),
        )
        .await
    }
    fn staged_sequence(tx: &Transaction, table: TableId) -> DbResult<Option<u64>> {
        if tx.write_buffer.catalog_write_count() == 0 {
            return Ok(None);
        }
        let Some(Some(raw)) = tx.write_buffer.get(&encode_seq_key(tx.tenant_id, table))? else {
            return Ok(None);
        };
        Ok(Some(u64::from_le_bytes(raw.as_ref().try_into().map_err(
            |_| DbError::Corruption("bad sequence".into()),
        )?)))
    }
    /// SHOW CREATE uses the next local ID. Historical reads and cold allocators
    /// can only report the first ID beyond the persisted reservation.
    pub async fn show_next_auto_increment(
        &self,
        tid: TenantId,
        table: TableId,
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
    ) -> DbResult<u64> {
        if let Some(tx) = tx
            && let Some(hi) = Self::staged_sequence(tx, table)?
        {
            return Ok(hi.saturating_add(1));
        }
        if as_of.is_none() {
            let cell = self.auto_inc.get(&(tid, table)).map(|e| e.value().clone());
            if let Some(cell) = cell {
                let state = cell.lock().await;
                if state.loaded {
                    return Ok(state.next_val.unwrap_or(u64::MAX));
                }
            }
        }
        let at = as_of.unwrap_or_else(|| self.engine.visible_lsn());
        Ok(self
            .get_auto_increment_persisted_hi_at(tid, table, at)
            .await?
            .saturating_add(1))
    }
    pub async fn advance_reset_sequence(
        &self,
        tx: &mut Transaction,
        lm: &LockManager,
        table: TableId,
        explicit: Option<u64>,
    ) -> DbResult<Option<u64>> {
        let Some(hi) = Self::staged_sequence(tx, table)? else {
            return Ok(None);
        };
        let key = encode_seq_key(tx.tenant_id, table);
        let value = match explicit {
            Some(n) => n,
            None => hi.checked_add(1).ok_or_else(|| {
                DbError::DataOutOfRange("AUTO_INCREMENT sequence exhausted".into())
            })?,
        };
        if value > hi {
            tx.put_metadata_unchecked(lm, key, Bytes::copy_from_slice(&value.to_le_bytes()))
                .await?;
        }
        Ok(Some(value))
    }
    pub async fn next_auto_increment(
        &self,
        tid: TenantId,
        tbl_id: TableId,
        explicit: Option<u64>,
    ) -> DbResult<u64> {
        let cell = self.auto_inc_cell(tid, tbl_id);
        let (mut st, sc, sk) = (
            cell.lock().await,
            self.scoped(tid),
            encode_seq_key(tid, tbl_id),
        );
        self.load_auto_inc(&mut st, &sc, &sk).await?;
        let (alloc, new_hi) = match explicit {
            Some(ev) => (
                ev,
                (ev > st.persisted_hi).then(|| ev.saturating_add(AUTO_INC_BLOCK)),
            ),
            None => {
                let next = st.next_val.ok_or_else(|| {
                    DbError::DataOutOfRange("AUTO_INCREMENT sequence exhausted".into())
                })?;
                (
                    next,
                    (next > st.persisted_hi).then(|| next.saturating_add(AUTO_INC_BLOCK - 1)),
                )
            }
        };
        if let Some(hi) = new_hi {
            Self::persist_auto_inc_hi(&mut st, &sc, sk, hi).await?;
        }
        st.next_val = match explicit {
            None => alloc.checked_add(1),
            Some(ev) => match (st.next_val, ev.checked_add(1)) {
                (Some(c), Some(n)) => Some(c.max(n)),
                _ => None,
            },
        };
        Ok(alloc)
    }
    pub async fn get_auto_increment_persisted_hi_at(
        &self,
        tid: TenantId,
        tbl_id: TableId,
        as_of: Lsn,
    ) -> DbResult<u64> {
        Ok(
            match self
                .scoped(tid)
                .get(&encode_seq_key(tid, tbl_id), as_of)
                .await?
            {
                Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()),
                _ => 0,
            },
        )
    }
    pub async fn raise_auto_increment(
        &self,
        tid: TenantId,
        tbl_id: TableId,
        min_next: u64,
    ) -> DbResult<u64> {
        let cell = self.auto_inc_cell(tid, tbl_id);
        let (mut st, sc, sk) = (
            cell.lock().await,
            self.scoped(tid),
            encode_seq_key(tid, tbl_id),
        );
        self.load_auto_inc(&mut st, &sc, &sk).await?;
        let eff_next = st.next_val.map(|cur| cur.max(min_next.max(1)));
        let needed_hi = eff_next.map_or(u64::MAX, |n| n.saturating_sub(1));
        if needed_hi > st.persisted_hi {
            Self::persist_auto_inc_hi(&mut st, &sc, sk, needed_hi).await?;
        }
        st.next_val = eff_next;
        Ok(eff_next.unwrap_or(u64::MAX))
    }
    fn path_cell(&self, tid: TenantId, tbl: TableId, idx: IndexId) -> Arc<PathDictEntry> {
        self.path_dicts
            .entry((tid, tbl, idx))
            .or_insert_with(|| {
                let ep = self.engine.tenant_catalog_meta(tid).0;
                Arc::new(PathDictEntry {
                    fast_read: SyncRwLock::new((ep, HashMap::new())),
                    alloc_mu: AsyncMutex::new(PathAllocState {
                        next_id: 1,
                        loaded: false,
                        epoch: ep,
                        map: HashMap::new(),
                    }),
                })
            })
            .value()
            .clone()
    }
    pub async fn lookup_path_id(
        &self,
        tid: TenantId,
        tbl: TableId,
        idx: IndexId,
        p: &str,
        tx: Option<&Transaction>,
    ) -> DbResult<Option<PathId>> {
        self.lookup_path_id_at(tid, tbl, idx, p, tx, None).await
    }
    pub async fn lookup_path_id_at(
        &self,
        tid: TenantId,
        tbl: TableId,
        idx: IndexId,
        p: &str,
        tx: Option<&Transaction>,
        as_of: Option<Lsn>,
    ) -> DbResult<Option<PathId>> {
        let (ep, clsn) = self.engine.tenant_catalog_meta(tid);
        if as_of.is_none()
            && self.engine.visible_lsn() >= clsn
            && let Some(c) = self
                .path_dicts
                .get(&(tid, tbl, idx))
                .map(|e| e.value().clone())
        {
            let r = c.fast_read.read();
            if r.0 == ep
                && let Some(&id) = r.1.get(p)
            {
                return Ok(Some(id));
            }
        }
        let (vis, raw) = match as_of {
            Some(lsn) => (
                lsn,
                self.scoped(tid)
                    .get(&encode_jpath_key(tid, tbl, idx, p), lsn)
                    .await?,
            ),
            None => {
                let vis = self.engine.visible_lsn();
                if let Some(t) = tx {
                    t.observe_read_ts(vis);
                }
                (
                    vis,
                    self.scoped(tid)
                        .get(&encode_jpath_key(tid, tbl, idx, p), vis)
                        .await?,
                )
            }
        };
        if let Some(raw) = raw
            && raw.len() == 4
        {
            let pid = u32::from_le_bytes(raw.as_ref().try_into().unwrap());
            // BUG-61 + PERF-2: require vis >= clsn, unchanging epoch, and mutate fast_read in-place without resurrecting evicted cells.
            let (ep2, clsn2) = self.engine.tenant_catalog_meta(tid);
            if as_of.is_none() && ep2 == ep && vis >= clsn2 {
                let cell = self.path_cell(tid, tbl, idx);
                let mut w = cell.fast_read.write();
                if w.0 != ep {
                    w.0 = ep;
                    w.1.clear();
                }
                w.1.entry(p.into()).or_insert(pid);
            }
            return Ok(Some(pid));
        }
        Ok(None)
    }
    pub async fn get_or_alloc_path_id(
        &self,
        tid: TenantId,
        tbl: TableId,
        idx: IndexId,
        p: &str,
        _tx: &mut Transaction,
        _lm: &LockManager,
    ) -> DbResult<PathId> {
        let ep = self.engine.tenant_catalog_meta(tid).0;
        {
            let cell = self.path_cell(tid, tbl, idx);
            let r = cell.fast_read.read();
            if r.0 == ep
                && let Some(&id) = r.1.get(p)
            {
                return Ok(id);
            }
        }
        Ok(self
            .get_or_alloc_path_ids_batch(tid, tbl, idx, &[p])
            .await?[0])
    }
    pub async fn get_or_alloc_path_ids_batch(
        &self,
        tid: TenantId,
        tbl: TableId,
        idx: IndexId,
        paths: &[&str],
    ) -> DbResult<Vec<PathId>> {
        let (cell, cur_ep) = (
            self.path_cell(tid, tbl, idx),
            self.engine.tenant_catalog_meta(tid).0,
        );
        {
            let (r, mut out) = (cell.fast_read.read(), Vec::with_capacity(paths.len()));
            if r.0 == cur_ep
                && paths.iter().all(|p| {
                    r.1.get(*p).is_some_and(|&id| {
                        out.push(id);
                        true
                    })
                })
            {
                return Ok(out);
            }
        }
        let (mut g, sc) = (cell.alloc_mu.lock().await, self.scoped(tid));
        for _ in 0..2 {
            let (ep_before, _) = self.engine.tenant_catalog_meta(tid);
            if g.loaded && g.epoch == ep_before {
                break;
            }
            let pfx = encode_jpath_prefix(tid, tbl, idx);
            let vis = self.engine.visible_lsn();
            let scanned = sc.scan(&pfx, &prefix_end(&pfx).unwrap(), vis).await?;
            let (ep_after, clsn_after) = self.engine.tenant_catalog_meta(tid);
            g.map.clear();
            g.next_id = 1;
            for (k, v) in scanned {
                if k.len() >= pfx.len() && v.len() == 4 {
                    let pid = u32::from_le_bytes(v.as_ref().try_into().unwrap());
                    g.map
                        .insert(String::from_utf8_lossy(&k[pfx.len()..]).into_owned(), pid);
                    g.next_id = g.next_id.max(pid.saturating_add(1));
                }
            }
            // BUG-61: never stamp stale scan into fast_read if catalog epoch advanced concurrently.
            if ep_after == ep_before && vis >= clsn_after {
                g.loaded = true;
                g.epoch = ep_after;
                let mut w = cell.fast_read.write();
                w.0 = ep_after;
                w.1.clone_from(&g.map);
                break;
            }
            g.loaded = false;
            g.epoch = 0;
            let mut w = cell.fast_read.write();
            w.0 = 0;
            w.1.clear();
        }
        let (mut ops, mut pend, mut out, mut loc) = (
            Vec::new(),
            Vec::new(),
            Vec::with_capacity(paths.len()),
            HashMap::<&str, PathId>::new(),
        );
        for &p in paths {
            if let Some(&id) = g.map.get(p).or_else(|| loc.get(p)) {
                out.push(id);
            } else {
                let id = g.next_id.max(1);
                g.next_id = id.checked_add(1).ok_or_else(|| {
                    DbError::DataOutOfRange("inverted index path_id overflow".into())
                })?;
                ops.push(WriteOp::Put {
                    key: encode_jpath_key(tid, tbl, idx, p),
                    value: Bytes::from(id.to_le_bytes().to_vec()),
                });
                pend.push((p.to_string(), id));
                loc.insert(p, id);
                out.push(id);
            }
        }
        if !ops.is_empty() {
            g.loaded = false;
            // PERF-2 (R2-04): WAL commits are strictly FIFO-ordered, so Async persists jpath/ prior to any
            // subsequent Sync data commit referencing these PathIds without blocking on per-path sync linger.
            sc.commit_ops(ops, Durability::Async).await?;
            let ep_now = self.engine.tenant_catalog_meta(tid).0;
            if ep_now == g.epoch && g.epoch != 0 {
                // PERF-2 + BUG-61: O(1) incremental update to fast_read only when epoch matches.
                let mut w = cell.fast_read.write();
                if w.0 != ep_now {
                    w.0 = ep_now;
                    w.1.clone_from(&g.map);
                }
                for (p, id) in pend {
                    w.1.insert(p.clone(), id);
                    g.map.insert(p, id);
                }
                g.loaded = true;
            } else {
                // BUG-61: epoch changed concurrently -> invalidate instead of publishing stale entries.
                let mut w = cell.fast_read.write();
                w.0 = 0;
                w.1.clear();
            }
        }
        Ok(out)
    }
    pub async fn get_table_stats(
        &self,
        tid: TenantId,
        db_id: DatabaseId,
        tbl_id: TableId,
    ) -> DbResult<Option<Arc<TableStats>>> {
        Ok(self
            .cached_opt(
                tid,
                CatKey::Stats(tid, db_id, tbl_id),
                None,
                None,
                |v| match v {
                    CatVal::Stats(s) => Some(s),
                    _ => None,
                },
                CatVal::Stats,
                || async {
                    Ok(Some(
                        self.scoped(tid)
                            .get(
                                &encode_table_stats_key(tid, db_id, tbl_id),
                                self.engine.visible_lsn(),
                            )
                            .await?
                            .map(|raw| dec_json::<TableStats>(&raw).map(Arc::new))
                            .transpose()?,
                    ))
                },
            )
            .await?
            .flatten())
    }
    pub async fn save_table_stats(
        &self,
        tid: TenantId,
        stats: TableStats,
    ) -> DbResult<Arc<TableStats>> {
        let key = CatKey::Stats(tid, stats.db_id, stats.table_id);
        self.scoped(tid)
            .commit_ops(
                vec![WriteOp::Put {
                    key: encode_table_stats_key(tid, stats.db_id, stats.table_id),
                    value: enc_json(&stats)?,
                }],
                Durability::Sync,
            )
            .await?;
        self.cache.invalidate(&key);
        Ok(Arc::new(stats))
    }
    pub async fn save_table_stats_in_tx(
        &self,
        tid: TenantId,
        stats: TableStats,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<Arc<TableStats>> {
        let key = CatKey::Stats(tid, stats.db_id, stats.table_id);
        tx.put_metadata_unchecked(
            lm,
            encode_table_stats_key(tid, stats.db_id, stats.table_id),
            enc_json(&stats)?,
        )
        .await?;
        self.cache.invalidate(&key);
        Ok(Arc::new(stats))
    }
    pub async fn save_table_stats_checked(
        &self,
        tid: TenantId,
        table_name: &str,
        expected_col_ids: &[u16],
        stats: TableStats,
        lm: &LockManager,
    ) -> DbResult<Option<Arc<TableStats>>> {
        struct Guard<'a> {
            lm: &'a LockManager,
            tx_id: simpledb_common::TxId,
            keys: Vec<Bytes>,
        }
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                if !self.keys.is_empty() {
                    self.lm.release_all(self.tx_id, &self.keys);
                }
            }
        }
        let (tx_id, to, tkey, skey) = (
            uuid::Uuid::new_v4(),
            std::time::Duration::from_secs(5),
            encode_table_key(tid, stats.db_id, &table_name.to_ascii_lowercase()),
            encode_table_stats_key(tid, stats.db_id, stats.table_id),
        );
        let mut g = Guard {
            lm,
            tx_id,
            keys: Vec::with_capacity(2),
        };
        lm.lock(tx_id, tkey.clone(), LockMode::Shared, to).await?;
        g.keys.push(tkey.clone());
        let sc = self.scoped(tid);
        let Some(raw_tbl) = sc.get(&tkey, self.engine.visible_lsn()).await? else {
            return Ok(None);
        };
        let cur: TableSchema = dec_json(&raw_tbl)?;
        if cur.table_id != stats.table_id
            || !cur
                .columns
                .iter()
                .map(|c| c.col_id)
                .eq(expected_col_ids.iter().copied())
        {
            return Ok(None);
        }
        lm.lock(tx_id, skey.clone(), LockMode::Exclusive, to)
            .await?;
        g.keys.push(skey.clone());
        sc.commit_ops(
            vec![WriteOp::Put {
                key: skey,
                value: enc_json(&stats)?,
            }],
            Durability::Sync,
        )
        .await?;
        self.cache
            .invalidate(&CatKey::Stats(tid, stats.db_id, stats.table_id));
        Ok(Some(Arc::new(stats)))
    }
    pub async fn delete_table_stats_in_tx(
        &self,
        tid: TenantId,
        db_id: DatabaseId,
        tbl_id: TableId,
        tx: &mut Transaction,
        lm: &LockManager,
    ) -> DbResult<()> {
        tx.delete_metadata_unchecked(lm, encode_table_stats_key(tid, db_id, tbl_id))
            .await?;
        self.cache.invalidate(&CatKey::Stats(tid, db_id, tbl_id));
        Ok(())
    }
    pub fn invalidate_index_path_dict(&self, tid: TenantId, tbl_id: TableId, idx_id: IndexId) {
        self.path_dicts.remove(&(tid, tbl_id, idx_id));
    }
    pub fn invalidate_table_caches(&self, tid: TenantId, tbl_id: TableId) {
        self.auto_inc.remove(&(tid, tbl_id));
        self.path_dicts
            .retain(|&(t, tb, _), _| !(t == tid && tb == tbl_id));
        for (k, _) in &self.cache {
            if matches!(*k, CatKey::Stats(t, _, tb) if t == tid && tb == tbl_id) {
                self.cache.invalidate(k.as_ref());
            }
        }
    }
    pub fn invalidate_tenant_caches(&self, tid: TenantId) {
        for (k, _) in &self.cache {
            if k.tid() == tid {
                self.cache.invalidate(k.as_ref());
            }
        }
        self.auto_inc.retain(|&(t, _), _| t != tid);
        self.path_dicts.retain(|&(t, _, _), _| t != tid);
    }
}
