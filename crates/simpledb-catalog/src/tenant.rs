use crate::schema::{ApiKeyRecord, DatabaseSchema, TenantMeta};
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::RwLock;
use sha2::{Digest, Sha256};
use simpledb_common::codec::{
    encode_catalog_version_key, encode_db_key, encode_next_object_id_key,
    encode_tenant_next_id_key, encode_tenant_slug_key, encode_tenant_slug_prefix, prefix_end,
};
use simpledb_common::{
    ApiKeyRole, DEFAULT_DATABASE, DEFAULT_TENANT_ID, DEFAULT_TENANT_SLUG, DbError, DbResult,
    Durability, Privilege, RbacGrant, RbacRole, TenantContext, TenantId, TenantQuota, TenantStatus,
    const_time_eq, dec_json, enc_json, expand_builtin_rbac_role, is_builtin_rbac_role,
    now_unix_secs, short_id,
};
use simpledb_storage::{StorageEngine, WriteOp};
use std::sync::Arc;
use tokio::sync::Mutex;
use uuid::Uuid;

pub const MAX_TENANT_QUERY_TIMEOUT_MS: u64 = 86_400_000;
fn sanitize_quota(mut q: TenantQuota) -> TenantQuota {
    q.max_query_timeout_ms = q.max_query_timeout_ms.min(MAX_TENANT_QUERY_TIMEOUT_MS);
    q
}
pub fn hash_api_key(raw: &str) -> String {
    hex::encode(Sha256::digest(raw.as_bytes()))
}
pub fn is_valid_tenant_slug(slug: &str) -> bool {
    !slug.is_empty()
        && slug.len() <= 64
        && slug
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
}
pub fn resolve_tenant_grants(
    meta: &TenantMeta,
    role_names: &[String],
    direct_grants: &[RbacGrant],
) -> Vec<RbacGrant> {
    let mut out = Vec::new();
    for rn in role_names
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        if let Some(c) = meta
            .rbac_roles
            .iter()
            .find(|r| r.name.eq_ignore_ascii_case(rn))
        {
            out.extend(c.grants.iter().cloned());
        } else if let Some(b) = expand_builtin_rbac_role(rn) {
            out.extend(b);
        }
    }
    out.extend(direct_grants.iter().cloned());
    out
}
fn gen_api_key(
    role: ApiKeyRole,
    rbac_roles: Vec<String>,
    grants: Vec<RbacGrant>,
) -> (String, ApiKeyRecord) {
    let pfx = if role == ApiKeyRole::ReadWrite {
        "smdb_rw_"
    } else {
        "smdb_ro_"
    };
    let raw = format!("{pfx}{}", Uuid::new_v4().simple());
    let rec = ApiKeyRecord {
        key_id: short_id("key", 12),
        key_hash: hash_api_key(&raw),
        role,
        created_at_unix: now_unix_secs(),
        rbac_roles,
        grants,
    };
    (raw, rec)
}
fn default_meta() -> TenantMeta {
    TenantMeta {
        tenant_id: DEFAULT_TENANT_ID,
        slug: DEFAULT_TENANT_SLUG.into(),
        status: TenantStatus::Active,
        quota: TenantQuota::default(),
        api_keys: Vec::new(),
        created_at_unix: now_unix_secs(),
        rbac_roles: Vec::new(),
    }
}
fn put_op(key: Bytes, value: Bytes) -> WriteOp {
    WriteOp::Put { key, value }
}
fn put_json<T: serde::Serialize>(key: Bytes, v: &T) -> DbResult<WriteOp> {
    Ok(put_op(key, enc_json(v)?))
}
fn build_ctx(
    m: &TenantMeta,
    role: ApiKeyRole,
    principal: String,
    rbac_roles: Vec<String>,
    grants: Vec<RbacGrant>,
    enforce_rbac: bool,
) -> TenantContext {
    TenantContext {
        tenant_id: m.tenant_id,
        tenant_slug: m.slug.clone(),
        role,
        quota: m.quota.clone(),
        migrating_read_only: m.status == TenantStatus::MigratingReadOnly,
        principal,
        rbac_roles,
        grants,
        enforce_rbac,
    }
}

macro_rules! tr_fns {
    ($s:ident;) => {};
    ($s:ident; $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        #[allow(clippy::possible_missing_else)] $v fn $n(&$s $(, $a: $t)*) $(-> $r)? { $b }
        tr_fns!($s; $($rest)*);
    };
    ($s:ident; $v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        #[allow(clippy::too_many_arguments, clippy::possible_missing_else)]
        $v async fn $n(&$s $(, $a: $t)*) -> $r { $b }
        tr_fns!($s; $($rest)*);
    };
}

pub struct TenantRegistry {
    engine: Arc<dyn StorageEngine>,
    cache_by_slug: DashMap<String, (u64, Arc<TenantMeta>)>,
    list_cache: RwLock<Option<(u64, Arc<Vec<TenantMeta>>)>>,
    write_mu: Mutex<()>,
}

impl TenantRegistry {
    pub fn new(engine: Arc<dyn StorageEngine>) -> Arc<Self> {
        Arc::new(Self {
            engine,
            cache_by_slug: DashMap::new(),
            list_cache: RwLock::new(None),
            write_mu: Mutex::new(()),
        })
    }
    async fn mutate_tenant<R>(
        &self,
        slug: &str,
        f: impl FnOnce(&mut TenantMeta) -> DbResult<R>,
    ) -> DbResult<(TenantMeta, R)> {
        self.check_writable()?;
        let _w = self.write_mu.lock().await;
        let mut meta = self
            .load_at(slug, self.engine.visible_lsn())
            .await?
            .ok_or_else(|| DbError::TenantNotFound(slug.into()))?;
        if meta.status == TenantStatus::Deleting {
            return Err(DbError::TenantSuspended(format!(
                "tenant '{slug}' is being deleted"
            )));
        }
        let ret = f(&mut meta)?;
        self.commit_meta(vec![put_json(encode_tenant_slug_key(slug), &meta)?], &meta)
            .await?;
        Ok((meta, ret))
    }
    tr_fns! { self;
        fn check_writable() -> DbResult<()> => if self.engine.is_read_only() { Err(DbError::ReadOnly) } else { Ok(()) };
        fn evict(slug: &str) => { self.cache_by_slug.remove(slug); *self.list_cache.write() = None; };
        fn cache_insert(slug: String, ep: u64, meta: Arc<TenantMeta>, retain_ep: bool) => { if self.cache_by_slug.len() >= 16_384 { if retain_ep { self.cache_by_slug.retain(|_, (ce, _)| *ce == ep); } if self.cache_by_slug.len() >= 16_384 { self.cache_by_slug.clear(); } } self.cache_by_slug.insert(slug, (ep, meta)); };
        fn meta_cacheable(ep: u64, rlsn: u64, mlsn: u64) -> bool => rlsn >= mlsn && self.engine.cluster_meta_epoch() == ep && rlsn >= self.engine.cluster_meta_lsn();
        async fn commit_meta(ops: Vec<WriteOp>, meta: &TenantMeta) -> DbResult<()> => { self.engine.commit_batch(0, ops, Durability::Sync).await?; self.cache_insert(meta.slug.clone(), self.engine.cluster_meta_epoch(), Arc::new(meta.clone()), true); *self.list_cache.write() = None; Ok(()) };
        async fn persist_new(m: &TenantMeta) -> DbResult<()> => { let nid = self.next_tid().await?.max(m.tenant_id + 1); let def_db = DatabaseSchema { db_id: 1, name: DEFAULT_DATABASE.into() }; let ops = vec![put_json(encode_tenant_slug_key(&m.slug), m)?, put_op(encode_tenant_next_id_key(), Bytes::copy_from_slice(&nid.to_le_bytes())), put_json(encode_db_key(m.tenant_id, DEFAULT_DATABASE), &def_db)?, put_op(encode_next_object_id_key(m.tenant_id), Bytes::copy_from_slice(&2u32.to_le_bytes())), put_op(encode_catalog_version_key(m.tenant_id), Bytes::copy_from_slice(&1u64.to_le_bytes()))]; self.commit_meta(ops, m).await };
        async fn load_at(slug: &str, lsn: u64) -> DbResult<Option<TenantMeta>> => self.engine.get_raw(&encode_tenant_slug_key(slug), lsn).await?.map(|b| dec_json(&b)).transpose();
        async fn next_tid() -> DbResult<u64> => Ok(match self.engine.get_raw(&encode_tenant_next_id_key(), self.engine.visible_lsn()).await? { Some(b) if b.len() == 8 => u64::from_le_bytes(b.as_ref().try_into().unwrap()), _ => DEFAULT_TENANT_ID + 1 });
        async fn resolve_active_meta(slug: &str, synth_def: bool) -> DbResult<Arc<TenantMeta>> => { let meta = match self.get_tenant_arc(slug).await? { Some(m) => m, None if synth_def && slug == DEFAULT_TENANT_SLUG => Arc::new(default_meta()), None => return Err(DbError::TenantNotFound(slug.into())) }; if !matches!(meta.status, TenantStatus::Active | TenantStatus::MigratingReadOnly) { return Err(DbError::TenantSuspended(slug.into())); } Ok(meta) };
        pub fn approx_storage_bytes(tid: TenantId) -> u64 => self.engine.tenant_storage_bytes(tid);
        pub async fn bootstrap() -> DbResult<()> => { if self.engine.is_read_only() { return Ok(()); } let _w = self.write_mu.lock().await; if self.load_at(DEFAULT_TENANT_SLUG, self.engine.visible_lsn()).await?.is_none() { self.persist_new(&default_meta()).await?; } Ok(()) };
        pub async fn get_tenant(slug: &str) -> DbResult<Option<TenantMeta>> => Ok(self.get_tenant_arc(slug).await?.map(|a| (*a).clone()));
        pub async fn get_tenant_arc(slug: &str) -> DbResult<Option<Arc<TenantMeta>>> => { if !is_valid_tenant_slug(slug) { return Ok(None); } let ep = self.engine.cluster_meta_epoch(); if let Some(h) = self.cache_by_slug.get(slug) && h.value().0 == ep { return Ok(Some(h.value().1.clone())); } let (rlsn, mlsn) = (self.engine.visible_lsn(), self.engine.cluster_meta_lsn()); let meta = self.load_at(slug, rlsn).await?.map(Arc::new); if let Some(ref m) = meta && self.meta_cacheable(ep, rlsn, mlsn) { self.cache_insert(slug.into(), ep, m.clone(), false); } Ok(meta) };
        pub async fn list_tenants() -> DbResult<Vec<TenantMeta>> => Ok((*self.list_tenants_arc().await?).clone());
        pub async fn list_tenants_arc() -> DbResult<Arc<Vec<TenantMeta>>> => { let ep = self.engine.cluster_meta_epoch(); if let Some((ce, ref list)) = *self.list_cache.read() && ce == ep { return Ok(list.clone()); } let (rlsn, mlsn, p) = (self.engine.visible_lsn(), self.engine.cluster_meta_lsn(), encode_tenant_slug_prefix()); let mut out: Vec<TenantMeta> = self.engine.scan_raw(&p, &prefix_end(&p).unwrap(), rlsn).await?.into_iter().map(|(_, v)| dec_json(&v)).collect::<DbResult<_>>()?; out.sort_by_key(|t| t.tenant_id); let arc = Arc::new(out); if self.meta_cacheable(ep, rlsn, mlsn) { *self.list_cache.write() = Some((ep, arc.clone())); } Ok(arc) };
        pub async fn authenticate_jwt_principal(slug: &str, subject: String, role_names: Vec<String>, direct_grants: Vec<RbacGrant>, default_role: &str, apply_default_role: bool) -> DbResult<TenantContext> => { let meta = self.resolve_active_meta(slug, true).await?; let eff_roles = if apply_default_role && role_names.is_empty() && direct_grants.is_empty() { vec![default_role.to_string()] } else { role_names }; let grants = resolve_tenant_grants(&meta, &eff_roles, &direct_grants); let rw = grants.iter().any(|g| g.privileges.iter().any(|p| *p != Privilege::Select)); let role = if rw { ApiKeyRole::ReadWrite } else { ApiKeyRole::ReadOnly }; Ok(build_ctx(&meta, role, format!("oidc:{subject}"), eff_roles, grants, true)) };
        pub async fn create_tenant(slug: String, quota: Option<TenantQuota>) -> DbResult<(TenantMeta, String)> => self.create_tenant_with_status(slug, quota, TenantStatus::Active).await;
        pub async fn update_tenant(slug: &str, status: Option<TenantStatus>, quota: Option<TenantQuota>) -> DbResult<TenantMeta> => { if status == Some(TenantStatus::Deleting) { return Err(DbError::SemanticError("cannot set tenant status to Deleting directly".into())); } let quota = quota.map(sanitize_quota); Ok(self.mutate_tenant(slug, |m| { if let Some(s) = status { m.status = s; } if let Some(q) = quota { m.quota = q; } Ok(()) }).await?.0) };
        pub async fn issue_api_key(slug: &str, role: ApiKeyRole) -> DbResult<(ApiKeyRecord, String)> => self.issue_api_key_scoped(slug, role, Vec::new(), Vec::new()).await;
        pub async fn issue_api_key_scoped(slug: &str, role: ApiKeyRole, rbac_roles: Vec<String>, grants: Vec<RbacGrant>) -> DbResult<(ApiKeyRecord, String)> => Ok(self.mutate_tenant(slug, |m| { let (raw, rec) = gen_api_key(role, rbac_roles, grants); m.api_keys.push(rec.clone()); Ok((rec, raw)) }).await?.1);
        pub async fn upsert_rbac_role(slug: &str, role: RbacRole) -> DbResult<TenantMeta> => { let mut role = role; let name = role.name.trim().to_string(); if name.is_empty() || name.len() > 64 { return Err(DbError::SemanticError("invalid RBAC role name".into())); } if is_builtin_rbac_role(&name) { return Err(DbError::SemanticError(format!("cannot redefine built-in RBAC role '{name}'"))); } role.name = name; Ok(self.mutate_tenant(slug, |m| { if let Some(ex) = m.rbac_roles.iter_mut().find(|x| x.name.eq_ignore_ascii_case(&role.name)) { *ex = role; } else { m.rbac_roles.push(role); } Ok(()) }).await?.0) };
        pub async fn delete_rbac_role(slug: &str, role_name: &str) -> DbResult<TenantMeta> => { let t = role_name.trim(); Ok(self.mutate_tenant(slug, |m| { let n = m.rbac_roles.len(); m.rbac_roles.retain(|r| !r.name.eq_ignore_ascii_case(t)); (m.rbac_roles.len() < n).then_some(()).ok_or_else(|| DbError::SemanticError(format!("RBAC role '{role_name}' not found"))) }).await?.0) };
        pub async fn revoke_api_key(slug: &str, key_id: &str) -> DbResult<()> => self.mutate_tenant(slug, |m| { let n = m.api_keys.len(); m.api_keys.retain(|k| k.key_id != key_id); (m.api_keys.len() < n).then_some(()).ok_or_else(|| DbError::SemanticError(format!("api key '{key_id}' not found"))) }).await.map(|_| ());
        pub async fn sync_imported_tenant(slug: &str, api_keys: Vec<ApiKeyRecord>, quota: TenantQuota, rbac_roles: Vec<RbacRole>, status: TenantStatus) -> DbResult<TenantMeta> => { if status == TenantStatus::Deleting { return Err(DbError::SemanticError("cannot set imported tenant status to Deleting".into())); } let quota = sanitize_quota(quota); Ok(self.mutate_tenant(slug, |m| { (m.api_keys, m.quota, m.rbac_roles, m.status) = (api_keys, quota, rbac_roles, status); Ok(()) }).await?.0) };
        pub async fn delete_tenant(slug: &str) -> DbResult<TenantId> => { self.check_writable()?; if slug == DEFAULT_TENANT_SLUG { return Err(DbError::Forbidden("cannot delete built-in default tenant".into())); } let _w = self.write_mu.lock().await; let mut meta = self.load_at(slug, self.engine.visible_lsn()).await?.ok_or_else(|| DbError::TenantNotFound(slug.into()))?; meta.status = TenantStatus::Deleting; let sk = encode_tenant_slug_key(slug); self.engine.commit_batch(0, vec![put_json(sk.clone(), &meta)?], Durability::Sync).await?; self.evict(slug); self.engine.drop_tenant(meta.tenant_id).await?; self.engine.commit_batch(0, vec![WriteOp::Delete { key: sk }], Durability::Sync).await?; self.evict(slug); Ok(meta.tenant_id) };
    }
    pub async fn authenticate(
        &self,
        slug: &str,
        raw_key: Option<&str>,
        auth_on: bool,
    ) -> DbResult<TenantContext> {
        let meta = match self.resolve_active_meta(slug, false).await {
            Ok(m) => m,
            Err(DbError::TenantNotFound(_)) if !auth_on && slug == DEFAULT_TENANT_SLUG => {
                return Ok(TenantContext::default_tenant());
            }
            Err(e) => return Err(e),
        };
        let (role, principal, rbac_roles, grants) = match raw_key {
            Some(raw) => {
                let h = hash_api_key(raw);
                let rec = meta
                    .api_keys
                    .iter()
                    .find(|k| const_time_eq(k.key_hash.as_bytes(), h.as_bytes()))
                    .ok_or_else(|| DbError::Unauthorized("invalid tenant API key".into()))?;
                let eff = if !rec.rbac_roles.is_empty() || !rec.grants.is_empty() {
                    resolve_tenant_grants(&meta, &rec.rbac_roles, &rec.grants)
                } else {
                    Vec::new()
                };
                (
                    rec.role,
                    format!("apikey:{}", rec.key_id),
                    rec.rbac_roles.clone(),
                    eff,
                )
            }
            None if auth_on => {
                return Err(DbError::Unauthorized(
                    "missing Authorization Bearer API key".into(),
                ));
            }
            None => (
                ApiKeyRole::ReadWrite,
                "anonymous".into(),
                Vec::new(),
                Vec::new(),
            ),
        };
        let enforce = !rbac_roles.is_empty() || !grants.is_empty();
        Ok(build_ctx(
            &meta, role, principal, rbac_roles, grants, enforce,
        ))
    }
    pub async fn create_tenant_with_status(
        &self,
        slug: String,
        quota: Option<TenantQuota>,
        status: TenantStatus,
    ) -> DbResult<(TenantMeta, String)> {
        self.check_writable()?;
        if !is_valid_tenant_slug(&slug) {
            return Err(DbError::SemanticError(format!(
                "invalid tenant slug '{slug}'"
            )));
        }
        if status == TenantStatus::Deleting {
            return Err(DbError::SemanticError(
                "cannot create tenant with Deleting status".into(),
            ));
        }
        let _w = self.write_mu.lock().await;
        if let Some(ex) = self.load_at(&slug, self.engine.visible_lsn()).await? {
            if ex.status != TenantStatus::Deleting || slug.eq_ignore_ascii_case(DEFAULT_TENANT_SLUG)
            {
                return Err(DbError::TenantExists(slug));
            }
            self.engine.drop_tenant(ex.tenant_id).await?;
        } else if slug.eq_ignore_ascii_case(DEFAULT_TENANT_SLUG) {
            return Err(DbError::Forbidden(
                "cannot create built-in default tenant via create_tenant".into(),
            ));
        }
        let (raw, rec) = gen_api_key(ApiKeyRole::ReadWrite, Vec::new(), Vec::new());
        let meta = TenantMeta {
            tenant_id: self.next_tid().await?,
            slug,
            status,
            quota: sanitize_quota(quota.unwrap_or_default()),
            api_keys: vec![rec],
            created_at_unix: now_unix_secs(),
            rbac_roles: Vec::new(),
        };
        self.persist_new(&meta).await?;
        Ok((meta, raw))
    }
    pub async fn ensure_imported_tenant(&self, mut meta: TenantMeta) -> DbResult<TenantMeta> {
        self.check_writable()?;
        if !is_valid_tenant_slug(&meta.slug) {
            return Err(DbError::SemanticError(format!(
                "invalid tenant slug '{}'",
                meta.slug
            )));
        }
        meta.quota = sanitize_quota(meta.quota);
        // BUG-63: protect built-in default tenant from being overwritten via migration import.
        if meta.slug.eq_ignore_ascii_case(DEFAULT_TENANT_SLUG) {
            return Err(DbError::Forbidden(
                "cannot import/overwrite built-in default tenant".into(),
            ));
        }
        let _w = self.write_mu.lock().await;
        if let Some(mut ex) = self.load_at(&meta.slug, self.engine.visible_lsn()).await? {
            if matches!(
                ex.status,
                TenantStatus::Active | TenantStatus::MigratingReadOnly
            ) {
                return Err(DbError::TenantExists(format!(
                    "target tenant '{}' is already active on destination cell",
                    ex.slug
                )));
            }
            if ex.status == TenantStatus::Deleting {
                self.engine.drop_tenant(ex.tenant_id).await?;
            }
            if ex.status == TenantStatus::Suspended {
                (ex.api_keys, ex.quota, ex.rbac_roles) =
                    (meta.api_keys, meta.quota, meta.rbac_roles);
                let op = put_json(encode_tenant_slug_key(&ex.slug), &ex)?;
                self.commit_meta(vec![op], &ex).await?;
                return Ok(ex);
            }
        }
        let nid = self.next_tid().await?;
        (meta.tenant_id, meta.status) = (nid, TenantStatus::Suspended);
        let ops = vec![
            put_json(encode_tenant_slug_key(&meta.slug), &meta)?,
            put_op(
                encode_tenant_next_id_key(),
                Bytes::copy_from_slice(&(nid + 1).to_le_bytes()),
            ),
        ];
        self.commit_meta(ops, &meta).await?;
        Ok(meta)
    }
}
