use std::sync::Arc; use bytes::Bytes; use dashmap::DashMap; use parking_lot::RwLock; use sha2::{Digest, Sha256};
use simpledb_common::codec::{encode_catalog_version_key, encode_db_key, encode_next_object_id_key, encode_tenant_next_id_key, encode_tenant_slug_key, encode_tenant_slug_prefix, prefix_end};
use simpledb_common::{ApiKeyRole, DEFAULT_DATABASE, DEFAULT_TENANT_ID, DEFAULT_TENANT_SLUG, DbError, DbResult, Durability, TenantContext, TenantId, TenantQuota, TenantStatus, const_time_eq, dec_json, enc_json, now_unix_secs, short_id};
use simpledb_storage::{StorageEngine, WriteOp}; use tokio::sync::Mutex; use uuid::Uuid;
use crate::schema::{ApiKeyRecord, DatabaseSchema, TenantMeta};
pub fn hash_api_key(raw: &str) -> String { hex::encode(Sha256::digest(raw.as_bytes())) }
fn gen_api_key(role: ApiKeyRole) -> (String, ApiKeyRecord) {
    let raw = format!("{}{}", if role == ApiKeyRole::ReadWrite { "smdb_rw_" } else { "smdb_ro_" }, Uuid::new_v4().simple());
    (raw.clone(), ApiKeyRecord { key_id: short_id("key", 12), key_hash: hash_api_key(&raw), role, created_at_unix: now_unix_secs() }) }
pub fn is_valid_tenant_slug(slug: &str) -> bool { !slug.is_empty() && slug.len() <= 64 && slug.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') }
pub struct TenantRegistry { engine: Arc<dyn StorageEngine>, cache_by_slug: DashMap<String, (u64, Arc<TenantMeta>)>,
    list_cache: RwLock<Option<(u64, Arc<Vec<TenantMeta>>)>>, write_mu: Mutex<()>, }
impl TenantRegistry {
    pub fn new(engine: Arc<dyn StorageEngine>) -> Arc<Self> { Arc::new(Self { engine, cache_by_slug: DashMap::new(), list_cache: RwLock::new(None), write_mu: Mutex::new(()) }) }
    fn cache_put(&self, meta: &TenantMeta) { let ep = self.engine.cluster_meta_epoch();
        if self.cache_by_slug.len() >= 16_384 { self.cache_by_slug.retain(|_, (ce, _)| *ce == ep); if self.cache_by_slug.len() >= 16_384 { self.cache_by_slug.clear(); } }
        self.cache_by_slug.insert(meta.slug.clone(), (ep, Arc::new(meta.clone()))); }
    async fn commit_meta(&self, ops: Vec<WriteOp>, meta: &TenantMeta) -> DbResult<()> {
        self.engine.commit_batch(0, ops, Durability::Sync).await?; self.cache_put(meta); *self.list_cache.write() = None; Ok(()) }
    async fn persist_new(&self, m: &TenantMeta) -> DbResult<()> { self.commit_meta(vec![
        WriteOp::Put { key: encode_tenant_slug_key(&m.slug), value: enc_json(m)? },
        WriteOp::Put { key: encode_tenant_next_id_key(), value: Bytes::from((m.tenant_id + 1).to_le_bytes().to_vec()) },
        WriteOp::Put { key: encode_db_key(m.tenant_id, DEFAULT_DATABASE), value: enc_json(&DatabaseSchema { db_id: 1, name: DEFAULT_DATABASE.into() })? },
        WriteOp::Put { key: encode_next_object_id_key(m.tenant_id), value: Bytes::from(2u32.to_le_bytes().to_vec()) },
        WriteOp::Put { key: encode_catalog_version_key(m.tenant_id), value: Bytes::from(1u64.to_le_bytes().to_vec()) }, ], m).await }
    async fn load_at(&self, slug: &str, lsn: u64) -> DbResult<Option<TenantMeta>> { self.engine.get_raw(&encode_tenant_slug_key(slug), lsn).await?.map(|b| dec_json(&b)).transpose() }
    async fn load_fresh(&self, slug: &str) -> DbResult<Option<TenantMeta>> { self.load_at(slug, self.engine.visible_lsn()).await }
    async fn next_tid(&self) -> DbResult<u64> {
        Ok(match self.engine.get_raw(&encode_tenant_next_id_key(), self.engine.visible_lsn()).await? { Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()), _ => DEFAULT_TENANT_ID + 1 })
        } pub async fn bootstrap(&self) -> DbResult<()> { if self.engine.is_read_only() { return Ok(()); }
        let _w = self.write_mu.lock().await; if self.load_fresh(DEFAULT_TENANT_SLUG).await?.is_some() { return Ok(()); }
        self.persist_new(&TenantMeta { tenant_id: DEFAULT_TENANT_ID, slug: DEFAULT_TENANT_SLUG.into(), status: TenantStatus::Active, quota: TenantQuota::default(), api_keys: Vec::new(), created_at_unix: now_unix_secs() }).await
        } pub fn record_storage_delta(&self, _tid: TenantId, _delta: i64) {}
    pub fn approx_storage_bytes(&self, tid: TenantId) -> u64 { self.engine.tenant_storage_bytes(tid) }
    pub async fn get_tenant_arc(&self, slug: &str) -> DbResult<Option<Arc<TenantMeta>>> {
        if !is_valid_tenant_slug(slug) { return Ok(None); } let ep = self.engine.cluster_meta_epoch();
        if let Some(h) = self.cache_by_slug.get(slug) && h.value().0 == ep { return Ok(Some(h.value().1.clone())); }
        let (rlsn, mlsn) = (self.engine.visible_lsn(), self.engine.cluster_meta_lsn());
        let meta = self.load_at(slug, rlsn).await?.map(Arc::new);
        if let Some(ref m) = meta && rlsn >= mlsn && self.engine.cluster_meta_epoch() == ep && rlsn >= self.engine.cluster_meta_lsn() {
            if self.cache_by_slug.len() >= 16_384 { self.cache_by_slug.clear(); } self.cache_by_slug.insert(slug.into(), (ep, m.clone())); }
        Ok(meta) }
    pub async fn get_tenant(&self, slug: &str) -> DbResult<Option<TenantMeta>> { Ok(self.get_tenant_arc(slug).await?.map(|a| (*a).clone())) }
    pub async fn list_tenants_arc(&self) -> DbResult<Arc<Vec<TenantMeta>>> { let ep = self.engine.cluster_meta_epoch();
        if let Some((ce, ref list)) = *self.list_cache.read() && ce == ep { return Ok(list.clone()); }
        let (rlsn, mlsn, p) = (self.engine.visible_lsn(), self.engine.cluster_meta_lsn(), encode_tenant_slug_prefix());
        let mut out: Vec<TenantMeta> = self.engine.scan_raw(&p, &prefix_end(&p).unwrap(), rlsn).await?.into_iter().map(|(_, v)| dec_json(&v)).collect::<DbResult<_>>()?;
        out.sort_by_key(|t| t.tenant_id); let arc = Arc::new(out);
        if rlsn >= mlsn && self.engine.cluster_meta_epoch() == ep && rlsn >= self.engine.cluster_meta_lsn() { *self.list_cache.write() = Some((ep, arc.clone())); }
        Ok(arc) } pub async fn list_tenants(&self) -> DbResult<Vec<TenantMeta>> { Ok((*self.list_tenants_arc().await?).clone()) }
    pub async fn authenticate(&self, slug: &str, raw_key: Option<&str>, auth_on: bool) -> DbResult<TenantContext> {
        let meta = match self.get_tenant_arc(slug).await? { Some(m) => m,
            None if !auth_on && slug == DEFAULT_TENANT_SLUG => return Ok(TenantContext::default_tenant()),
            None => return Err(DbError::TenantNotFound(slug.into())), };
        if !matches!(meta.status, TenantStatus::Active | TenantStatus::MigratingReadOnly) { return Err(DbError::TenantSuspended(slug.into())); }
        let role = match raw_key {
            Some(raw) => { let h = hash_api_key(raw); meta.api_keys.iter().find(|k| const_time_eq(k.key_hash.as_bytes(), h.as_bytes())).map(|k| k.role).ok_or_else(|| DbError::Unauthorized("invalid tenant API key".into()))? }
            None if auth_on => return Err(DbError::Unauthorized("missing Authorization Bearer API key".into())),
            None => ApiKeyRole::ReadWrite, };
        Ok(TenantContext { tenant_id: meta.tenant_id, tenant_slug: meta.slug.clone(), role, quota: meta.quota.clone(), migrating_read_only: meta.status == TenantStatus::MigratingReadOnly })
        } pub async fn create_tenant(&self, slug: String, quota: Option<TenantQuota>) -> DbResult<(TenantMeta, String)> {
        if self.engine.is_read_only() { return Err(DbError::ReadOnly); }
        if !is_valid_tenant_slug(&slug) { return Err(DbError::SemanticError(format!("invalid tenant slug '{slug}'"))); }
        let _w = self.write_mu.lock().await;
        if let Some(ex) = self.load_fresh(&slug).await? && ex.status != TenantStatus::Deleting { return Err(DbError::TenantExists(slug)); }
        let (raw, rec) = gen_api_key(ApiKeyRole::ReadWrite);
        let meta = TenantMeta { tenant_id: self.next_tid().await?, slug, status: TenantStatus::Active, quota: quota.unwrap_or_default(), api_keys: vec![rec], created_at_unix: now_unix_secs() };
        self.persist_new(&meta).await?; Ok((meta, raw)) }
    async fn mutate_tenant<R>(&self, slug: &str, f: impl FnOnce(&mut TenantMeta) -> DbResult<R>) -> DbResult<(TenantMeta, R)> {
        if self.engine.is_read_only() { return Err(DbError::ReadOnly); } let _w = self.write_mu.lock().await;
        let mut meta = self.load_fresh(slug).await?.ok_or_else(|| DbError::TenantNotFound(slug.into()))?;
        if meta.status == TenantStatus::Deleting { return Err(DbError::TenantSuspended(format!("tenant '{slug}' is being deleted"))); }
        let ret = f(&mut meta)?;
        self.commit_meta(vec![WriteOp::Put { key: encode_tenant_slug_key(slug), value: enc_json(&meta)? }], &meta).await?; Ok((meta, ret)) }
    pub async fn update_tenant(&self, slug: &str, status: Option<TenantStatus>, quota: Option<TenantQuota>) -> DbResult<TenantMeta> {
        Ok(self.mutate_tenant(slug, |m| { if let Some(s) = status { m.status = s; }
            if let Some(q) = quota { m.quota = q; } Ok(()) }).await?.0) }
    pub async fn issue_api_key(&self, slug: &str, role: ApiKeyRole) -> DbResult<(ApiKeyRecord, String)> {
        Ok(self.mutate_tenant(slug, |m| { let (raw, rec) = gen_api_key(role); m.api_keys.push(rec.clone()); Ok((rec, raw)) }).await?.1) }
    pub async fn revoke_api_key(&self, slug: &str, key_id: &str) -> DbResult<()> {
        self.mutate_tenant(slug, |m| { let n = m.api_keys.len(); m.api_keys.retain(|k| k.key_id != key_id); (m.api_keys.len() < n).then_some(()).ok_or_else(|| DbError::SemanticError(format!("api key '{key_id}' not found"))) }).await.map(|_| ())
        } pub async fn ensure_imported_tenant(&self, mut meta: TenantMeta) -> DbResult<TenantMeta> {
        if self.engine.is_read_only() { return Err(DbError::ReadOnly); }
        if !is_valid_tenant_slug(&meta.slug) { return Err(DbError::SemanticError(format!("invalid tenant slug '{}'", meta.slug))); }
        let _w = self.write_mu.lock().await; if let Some(mut ex) = self.load_fresh(&meta.slug).await? {
            if matches!(ex.status, TenantStatus::Active | TenantStatus::MigratingReadOnly) { return Err(DbError::TenantExists(format!("target tenant '{}' is already active on destination cell", ex.slug))); }
            if ex.status == TenantStatus::Suspended { ex.api_keys = meta.api_keys; ex.quota = meta.quota;
            self.commit_meta(vec![WriteOp::Put { key: encode_tenant_slug_key(&ex.slug), value: enc_json(&ex)? }], &ex).await?;
            return Ok(ex); } } let nid = self.next_tid().await?; meta.tenant_id = nid; meta.status = TenantStatus::Suspended;
        self.commit_meta(vec![ WriteOp::Put { key: encode_tenant_slug_key(&meta.slug), value: enc_json(&meta)? },
        WriteOp::Put { key: encode_tenant_next_id_key(), value: Bytes::from((nid + 1).to_le_bytes().to_vec()) }, ], &meta).await?; Ok(meta)
        }
    pub async fn sync_imported_tenant(&self, slug: &str, api_keys: Vec<ApiKeyRecord>, quota: TenantQuota, status: TenantStatus) -> DbResult<TenantMeta> {
        Ok(self.mutate_tenant(slug, |m| { m.api_keys = api_keys; m.quota = quota; m.status = status; Ok(()) }).await?.0) }
    pub async fn delete_tenant(&self, slug: &str) -> DbResult<TenantId> { if self.engine.is_read_only() { return Err(DbError::ReadOnly); }
        if slug == DEFAULT_TENANT_SLUG { return Err(DbError::Forbidden("cannot delete built-in default tenant".into())); }
        let _w = self.write_mu.lock().await;
        let mut meta = self.load_fresh(slug).await?.ok_or_else(|| DbError::TenantNotFound(slug.into()))?;
        meta.status = TenantStatus::Deleting; let sk = encode_tenant_slug_key(slug);
        self.engine.commit_batch(0, vec![WriteOp::Put { key: sk.clone(), value: enc_json(&meta)? }], Durability::Sync).await?;
        self.cache_by_slug.remove(slug); *self.list_cache.write() = None; self.engine.drop_tenant(meta.tenant_id).await?;
        let _ = self.engine.commit_batch(0, vec![WriteOp::Delete { key: sk }], Durability::Sync).await;
        self.cache_by_slug.remove(slug); *self.list_cache.write() = None; Ok(meta.tenant_id) } }
