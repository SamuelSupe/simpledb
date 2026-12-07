use std::sync::Arc;

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::RwLock;
use sha2::{Digest, Sha256};
use simpledb_common::codec::{
    encode_catalog_version_key, encode_db_key, encode_next_object_id_key, encode_tenant_next_id_key,
    encode_tenant_slug_key, encode_tenant_slug_prefix, prefix_end,
};
use simpledb_common::{
    ApiKeyRole, DEFAULT_DATABASE, DEFAULT_TENANT_ID, DEFAULT_TENANT_SLUG, DbError, DbResult,
    Durability, TenantContext, TenantId, TenantQuota, TenantStatus, const_time_eq, dec_json, enc_json, now_unix_secs, short_id,
};
use simpledb_storage::{StorageEngine, WriteOp};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::schema::{ApiKeyRecord, DatabaseSchema, TenantMeta};

pub fn hash_api_key(raw_key: &str) -> String { hex::encode(Sha256::digest(raw_key.as_bytes())) }

fn generate_api_key(role: ApiKeyRole) -> (String, ApiKeyRecord) {
    let raw = format!("{}{}", if role == ApiKeyRole::ReadWrite { "smdb_rw_" } else { "smdb_ro_" }, Uuid::new_v4().simple());
    (raw.clone(), ApiKeyRecord { key_id: short_id("key", 12), key_hash: hash_api_key(&raw), role, created_at_unix: now_unix_secs() })
}

const MAX_TENANT_CACHE_ENTRIES: usize = 16_384;

pub fn is_valid_tenant_slug(slug: &str) -> bool {
    !slug.is_empty() && slug.len() <= 64 && slug.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub struct TenantRegistry {
    engine: Arc<dyn StorageEngine>,
    cache_by_slug: DashMap<String, (u64, Arc<TenantMeta>)>,
    list_cache: RwLock<Option<(u64, Arc<Vec<TenantMeta>>)>>,
    write_mu: Mutex<()>,
}

impl TenantRegistry {
    pub fn new(engine: Arc<dyn StorageEngine>) -> Arc<Self> {
        Arc::new(Self { engine, cache_by_slug: DashMap::new(), list_cache: RwLock::new(None), write_mu: Mutex::new(()) })
    }

    pub async fn bootstrap(&self) -> DbResult<()> {
        if self.engine.is_read_only() { return Ok(()); }
        let _w = self.write_mu.lock().await;
        if self.load_fresh(DEFAULT_TENANT_SLUG).await?.is_some() { return Ok(()); }
        let meta = TenantMeta { tenant_id: DEFAULT_TENANT_ID, slug: DEFAULT_TENANT_SLUG.into(), status: TenantStatus::Active, quota: TenantQuota::default(), api_keys: Vec::new(), created_at_unix: now_unix_secs() };
        self.persist_new_tenant(&meta).await
    }

    async fn persist_new_tenant(&self, meta: &TenantMeta) -> DbResult<()> {
        let db = DatabaseSchema { db_id: 1, name: DEFAULT_DATABASE.into() };
        let ops = vec![
            WriteOp::Put { key: encode_tenant_slug_key(&meta.slug), value: enc_json(meta)? },
            WriteOp::Put { key: encode_tenant_next_id_key(), value: Bytes::from((meta.tenant_id + 1).to_le_bytes().to_vec()) },
            WriteOp::Put { key: encode_db_key(meta.tenant_id, DEFAULT_DATABASE), value: enc_json(&db)? },
            WriteOp::Put { key: encode_next_object_id_key(meta.tenant_id), value: Bytes::from(2u32.to_le_bytes().to_vec()) },
            WriteOp::Put { key: encode_catalog_version_key(meta.tenant_id), value: Bytes::from(1u64.to_le_bytes().to_vec()) },
        ];
        self.engine.commit_batch(0, ops, Durability::Sync).await?;
        self.cache_insert(meta.slug.clone(), self.engine.cluster_meta_epoch(), Arc::new(meta.clone()));
        *self.list_cache.write() = None;
        Ok(())
    }

    fn cache_insert(&self, slug: String, ep: u64, meta: Arc<TenantMeta>) {
        if self.cache_by_slug.len() >= MAX_TENANT_CACHE_ENTRIES {
            self.cache_by_slug.retain(|_, (cached_ep, _)| *cached_ep == ep);
            if self.cache_by_slug.len() >= MAX_TENANT_CACHE_ENTRIES { self.cache_by_slug.clear(); }
        }
        self.cache_by_slug.insert(slug, (ep, meta));
    }

    async fn load_fresh_at(&self, slug: &str, read_lsn: u64) -> DbResult<Option<TenantMeta>> {
        self.engine.get_raw(&encode_tenant_slug_key(slug), read_lsn).await?.map(|b| dec_json(&b)).transpose()
    }

    async fn load_fresh(&self, slug: &str) -> DbResult<Option<TenantMeta>> {
        self.load_fresh_at(slug, self.engine.visible_lsn()).await
    }

    async fn next_tenant_id(&self) -> DbResult<u64> {
        Ok(match self.engine.get_raw(&encode_tenant_next_id_key(), self.engine.visible_lsn()).await? {
            Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()),
            _ => DEFAULT_TENANT_ID + 1,
        })
    }

    pub fn record_storage_delta(&self, _tid: TenantId, _delta: i64) {}
    pub fn approx_storage_bytes(&self, tid: TenantId) -> u64 { self.engine.tenant_storage_bytes(tid) }

    pub async fn get_tenant_arc(&self, slug: &str) -> DbResult<Option<Arc<TenantMeta>>> {
        if !is_valid_tenant_slug(slug) { return Ok(None); }
        let ep = self.engine.cluster_meta_epoch();
        if let Some(h) = self.cache_by_slug.get(slug) && h.value().0 == ep { return Ok(Some(h.value().1.clone())); }
        let read_lsn = self.engine.visible_lsn();
        let meta_lsn = self.engine.cluster_meta_lsn();
        let meta = self.load_fresh_at(slug, read_lsn).await?.map(Arc::new);
        // Never cache negative lookups (prevents unauthenticated OOM DoS) and never cache stale pre-epoch snapshots.
        if let Some(ref m) = meta
            && read_lsn >= meta_lsn
            && self.engine.cluster_meta_epoch() == ep
            && read_lsn >= self.engine.cluster_meta_lsn()
        {
            self.cache_insert(slug.to_string(), ep, m.clone());
        }
        Ok(meta)
    }

    pub async fn get_tenant(&self, slug: &str) -> DbResult<Option<TenantMeta>> { Ok(self.get_tenant_arc(slug).await?.map(|a| (*a).clone())) }

    pub async fn list_tenants_arc(&self) -> DbResult<Arc<Vec<TenantMeta>>> {
        let ep = self.engine.cluster_meta_epoch();
        if let Some((cached_ep, ref list)) = *self.list_cache.read()
            && cached_ep == ep
        {
            return Ok(list.clone());
        }
        let read_lsn = self.engine.visible_lsn();
        let meta_lsn = self.engine.cluster_meta_lsn();
        let p = encode_tenant_slug_prefix();
        let mut out: Vec<TenantMeta> = self.engine.scan_raw(&p, &prefix_end(&p).unwrap(), read_lsn).await?.into_iter()
            .map(|(_, v)| dec_json(&v)).collect::<DbResult<_>>()?;
        out.sort_by_key(|t| t.tenant_id);
        let arc = Arc::new(out);
        if read_lsn >= meta_lsn
            && self.engine.cluster_meta_epoch() == ep
            && read_lsn >= self.engine.cluster_meta_lsn()
        {
            *self.list_cache.write() = Some((ep, arc.clone()));
        }
        Ok(arc)
    }

    pub async fn list_tenants(&self) -> DbResult<Vec<TenantMeta>> {
        Ok((*self.list_tenants_arc().await?).clone())
    }

    pub async fn authenticate(&self, slug: &str, raw_api_key: Option<&str>, auth_enabled: bool) -> DbResult<TenantContext> {
        let meta = match self.get_tenant_arc(slug).await? {
            Some(m) => m,
            None if !auth_enabled && slug == DEFAULT_TENANT_SLUG => return Ok(TenantContext::default_tenant()),
            None => return Err(DbError::TenantNotFound(slug.to_string())),
        };
        if !matches!(meta.status, TenantStatus::Active | TenantStatus::MigratingReadOnly) {
            return Err(DbError::TenantSuspended(slug.to_string()));
        }
        let role = match raw_api_key {
            Some(raw) => {
                let hashed = hash_api_key(raw);
                meta.api_keys.iter().find(|k| const_time_eq(k.key_hash.as_bytes(), hashed.as_bytes())).map(|k| k.role)
                    .ok_or_else(|| DbError::Unauthorized("invalid tenant API key".into()))?
            }
            None if auth_enabled => return Err(DbError::Unauthorized("missing Authorization Bearer API key".into())),
            None => ApiKeyRole::ReadWrite,
        };
        Ok(TenantContext { tenant_id: meta.tenant_id, tenant_slug: meta.slug.clone(), role, quota: meta.quota.clone(), migrating_read_only: meta.status == TenantStatus::MigratingReadOnly })
    }

    pub async fn create_tenant(&self, slug: String, quota: Option<TenantQuota>) -> DbResult<(TenantMeta, String)> {
        if self.engine.is_read_only() { return Err(DbError::ReadOnly); }
        if !is_valid_tenant_slug(&slug) {
            return Err(DbError::SemanticError(format!("invalid tenant slug '{slug}'")));
        }
        let _w = self.write_mu.lock().await;
        if let Some(ex) = self.load_fresh(&slug).await? && ex.status != TenantStatus::Deleting {
            return Err(DbError::TenantExists(slug));
        }
        let (raw_key, key_rec) = generate_api_key(ApiKeyRole::ReadWrite);
        let meta = TenantMeta { tenant_id: self.next_tenant_id().await?, slug, status: TenantStatus::Active, quota: quota.unwrap_or_default(), api_keys: vec![key_rec], created_at_unix: now_unix_secs() };
        self.persist_new_tenant(&meta).await?;
        Ok((meta, raw_key))
    }

    async fn mutate_tenant<R>(&self, slug: &str, f: impl FnOnce(&mut TenantMeta) -> DbResult<R>) -> DbResult<(TenantMeta, R)> {
        if self.engine.is_read_only() { return Err(DbError::ReadOnly); }
        let _w = self.write_mu.lock().await;
        let mut meta = self.load_fresh(slug).await?.ok_or_else(|| DbError::TenantNotFound(slug.to_string()))?;
        if meta.status == TenantStatus::Deleting {
            return Err(DbError::TenantSuspended(format!("tenant '{slug}' is being deleted")));
        }
        let ret = f(&mut meta)?;
        self.engine.commit_batch(0, vec![WriteOp::Put { key: encode_tenant_slug_key(slug), value: enc_json(&meta)? }], Durability::Sync).await?;
        self.cache_insert(slug.to_string(), self.engine.cluster_meta_epoch(), Arc::new(meta.clone()));
        *self.list_cache.write() = None;
        Ok((meta, ret))
    }

    pub async fn update_tenant(&self, slug: &str, status: Option<TenantStatus>, quota: Option<TenantQuota>) -> DbResult<TenantMeta> {
        Ok(self.mutate_tenant(slug, |m| {
            if let Some(s) = status { m.status = s; }
            if let Some(q) = quota { m.quota = q; }
            Ok(())
        }).await?.0)
    }

    pub async fn issue_api_key(&self, slug: &str, role: ApiKeyRole) -> DbResult<(ApiKeyRecord, String)> {
        Ok(self.mutate_tenant(slug, |m| { let (raw, rec) = generate_api_key(role); m.api_keys.push(rec.clone()); Ok((rec, raw)) }).await?.1)
    }

    pub async fn revoke_api_key(&self, slug: &str, key_id: &str) -> DbResult<()> {
        self.mutate_tenant(slug, |m| {
            let before = m.api_keys.len();
            m.api_keys.retain(|k| k.key_id != key_id);
            (m.api_keys.len() < before).then_some(()).ok_or_else(|| DbError::SemanticError(format!("api key '{key_id}' not found")))
        }).await.map(|_| ())
    }

    pub async fn ensure_imported_tenant(&self, mut meta: TenantMeta) -> DbResult<TenantMeta> {
        if self.engine.is_read_only() { return Err(DbError::ReadOnly); }
        if !is_valid_tenant_slug(&meta.slug) {
            return Err(DbError::SemanticError(format!("invalid tenant slug '{}'", meta.slug)));
        }
        let _w = self.write_mu.lock().await;
        if let Some(mut existing) = self.load_fresh(&meta.slug).await? {
            if matches!(existing.status, TenantStatus::Active | TenantStatus::MigratingReadOnly) {
                return Err(DbError::TenantExists(format!("target tenant '{}' is already active on destination cell", existing.slug)));
            }
            if existing.status == TenantStatus::Suspended {
                existing.api_keys = meta.api_keys; existing.quota = meta.quota;
                self.engine.commit_batch(0, vec![WriteOp::Put { key: encode_tenant_slug_key(&existing.slug), value: enc_json(&existing)? }], Durability::Sync).await?;
                self.cache_insert(existing.slug.clone(), self.engine.cluster_meta_epoch(), Arc::new(existing.clone()));
                *self.list_cache.write() = None;
                return Ok(existing);
            }
            // Existing record is `Deleting` (its tenant_id is permanently tombstoned in manifest.dropped_tenants):
            // fall through to allocate a brand-new tenant_id so imported data is never black-holed.
        }
        let next_id = self.next_tenant_id().await?;
        meta.tenant_id = next_id; meta.status = TenantStatus::Suspended;
        let ops = vec![
            WriteOp::Put { key: encode_tenant_slug_key(&meta.slug), value: enc_json(&meta)? },
            WriteOp::Put { key: encode_tenant_next_id_key(), value: Bytes::from((next_id + 1).to_le_bytes().to_vec()) },
        ];
        self.engine.commit_batch(0, ops, Durability::Sync).await?;
        self.cache_insert(meta.slug.clone(), self.engine.cluster_meta_epoch(), Arc::new(meta.clone()));
        *self.list_cache.write() = None;
        Ok(meta)
    }

    pub async fn sync_imported_tenant(&self, slug: &str, api_keys: Vec<ApiKeyRecord>, quota: TenantQuota, status: TenantStatus) -> DbResult<TenantMeta> {
        Ok(self.mutate_tenant(slug, |m| { m.api_keys = api_keys; m.quota = quota; m.status = status; Ok(()) }).await?.0)
    }

    pub async fn delete_tenant(&self, slug: &str) -> DbResult<TenantId> {
        if self.engine.is_read_only() { return Err(DbError::ReadOnly); }
        if slug == DEFAULT_TENANT_SLUG { return Err(DbError::Forbidden("cannot delete built-in default tenant".into())); }
        let _w = self.write_mu.lock().await;
        let mut meta = self.load_fresh(slug).await?.ok_or_else(|| DbError::TenantNotFound(slug.to_string()))?;
        meta.status = TenantStatus::Deleting;
        let slug_key = encode_tenant_slug_key(slug);
        self.engine.commit_batch(0, vec![WriteOp::Put { key: slug_key.clone(), value: enc_json(&meta)? }], Durability::Sync).await?;
        self.cache_by_slug.remove(slug);
        *self.list_cache.write() = None;
        self.engine.drop_tenant(meta.tenant_id).await?;
        let _ = self.engine.commit_batch(0, vec![WriteOp::Delete { key: slug_key }], Durability::Sync).await;
        self.cache_by_slug.remove(slug);
        *self.list_cache.write() = None;
        Ok(meta.tenant_id)
    }
}
