use std::io::Write; use std::path::{Component, Path, PathBuf}; use std::sync::Arc; use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use bytes::Bytes; use opendal::layers::RetryLayer; use opendal::services::{Azblob, Fs, Gcs, Memory, Oss, S3}; use opendal::{ErrorKind, Operator};
use simpledb_common::config::ObjectStoreConfig; use simpledb_common::{DbError, DbResult};
#[derive(Debug)] pub enum ConditionalPutError { AlreadyExists, Other(DbError) }
#[derive(Debug, Default)] pub struct ObjectStoreMetrics { pub gets: AtomicU64, pub range_gets: AtomicU64, pub puts: AtomicU64,
    pub conditional_puts: AtomicU64, pub deletes: AtomicU64, pub bytes_read: AtomicU64, pub bytes_written: AtomicU64, }
#[derive(Debug, Clone, Default)] pub struct ObjectStoreMetricsSnapshot { pub gets: u64, pub range_gets: u64, pub puts: u64,
    pub conditional_puts: u64, pub deletes: u64, pub bytes_read: u64, pub bytes_written: u64, }
impl ObjectStoreMetrics { pub fn snapshot(&self) -> ObjectStoreMetricsSnapshot { ObjectStoreMetricsSnapshot {
            gets: self.gets.load(Ordering::Relaxed), range_gets: self.range_gets.load(Ordering::Relaxed), puts: self.puts.load(Ordering::Relaxed),
            conditional_puts: self.conditional_puts.load(Ordering::Relaxed), deletes: self.deletes.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed), bytes_written: self.bytes_written.load(Ordering::Relaxed), } } }
#[derive(Clone)]
pub struct ObjectStoreClient { op: Operator, local_root: Option<Arc<PathBuf>>, metrics: Arc<ObjectStoreMetrics>, conditional_put_disabled: Arc<AtomicBool> }
fn resolve_local_path(root: &Path, rel: &str) -> DbResult<PathBuf> { let mut out = root.to_path_buf();
    for comp in Path::new(rel.trim_start_matches('/')).components() {
        match comp { Component::Normal(c) => out.push(c), Component::CurDir => {} _ => return Err(DbError::Storage(format!("invalid object path '{rel}'"))) }
        } Ok(out) }
fn sync_parent_dir(target: &Path) { if let Some(p) = target.parent() && let Ok(d) = std::fs::File::open(p) { let _ = d.sync_all(); } }
fn write_local_atomic(root: &Path, rel: &str, data: &[u8], if_not_exists: bool) -> Result<(), ConditionalPutError> {
    let target = resolve_local_path(root, rel).map_err(ConditionalPutError::Other)?;
    let parent = target.parent().ok_or_else(|| ConditionalPutError::Other(DbError::Storage(format!("invalid target path '{rel}'"))))?;
    std::fs::create_dir_all(parent).map_err(|e| ConditionalPutError::Other(DbError::Storage(format!("create dir for '{rel}': {e}"))))?;
    let tmp = parent.join(format!(".smdb_tmp_{}", ulid::Ulid::new()));
    if let Err(e) = (|| -> std::io::Result<()> { let mut f = std::fs::OpenOptions::new().create_new(true).write(true).open(&tmp)?; f.write_all(data)?; f.sync_all() })() {
        let _ = std::fs::remove_file(&tmp);
        return Err(ConditionalPutError::Other(DbError::Storage(format!("local atomic write '{rel}': {e}")))); }
    if if_not_exists { let link_res = std::fs::hard_link(&tmp, &target); let _ = std::fs::remove_file(&tmp); match link_res {
            Ok(()) => { sync_parent_dir(&target); Ok(()) }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Err(ConditionalPutError::AlreadyExists),
            Err(e) => Err(ConditionalPutError::Other(DbError::Storage(format!("local atomic link '{rel}': {e}")))), } } else {
        if let Err(e) = std::fs::rename(&tmp, &target) { let _ = std::fs::remove_file(&tmp);
            return Err(ConditionalPutError::Other(DbError::Storage(format!("local atomic rename '{rel}': {e}")))); }
        sync_parent_dir(&target); Ok(()) } }
impl ObjectStoreClient { pub fn new(config: &ObjectStoreConfig) -> DbResult<Self> { let mut local_root = None; let op = match config {
            ObjectStoreConfig::Memory => Operator::new(Memory::default()).map_err(|e| DbError::Storage(format!("opendal memory init: {e}")))?.layer(RetryLayer::new()),
            ObjectStoreConfig::LocalFs { root } => {
            std::fs::create_dir_all(root).map_err(|e| DbError::Storage(format!("create local fs storage dir '{root}': {e}")))?;
            local_root = Some(Arc::new(PathBuf::from(root)));
            Operator::new(Fs::default().root(root)).map_err(|e| DbError::Storage(format!("opendal fs init: {e}")))?.layer(RetryLayer::new())
            } ObjectStoreConfig::S3(s3) => { let mut b = S3::default().bucket(&s3.bucket).region(&s3.region);
            if !s3.prefix.is_empty() { b = b.root(&s3.prefix); }
            if let Some(ep) = &s3.endpoint && !ep.is_empty() { b = b.endpoint(ep); }
            if let Some(ak) = &s3.access_key_id && !ak.is_empty() { b = b.access_key_id(ak); }
            if let Some(sk) = &s3.secret_access_key && !sk.is_empty() { b = b.secret_access_key(sk); }
            if s3.enable_virtual_host_style { b = b.enable_virtual_host_style(); }
            Operator::new(b).map_err(|e| DbError::Storage(format!("opendal s3 init: {e}")))?.layer(RetryLayer::new()) }
            ObjectStoreConfig::Gcs(gcs) => { let mut b = Gcs::default().bucket(&gcs.bucket);
            if !gcs.prefix.is_empty() { b = b.root(&gcs.prefix); }
            if let Some(ep) = &gcs.endpoint && !ep.is_empty() { b = b.endpoint(ep); }
            if let Some(cred) = &gcs.credential && !cred.is_empty() { b = b.credential(cred); }
            if let Some(cp) = &gcs.credential_path && !cp.is_empty() { b = b.credential_path(cp); }
            if let Some(sa) = &gcs.service_account && !sa.is_empty() { b = b.service_account(sa); }
            if let Some(sc) = &gcs.scope && !sc.is_empty() { b = b.scope(sc); }
            Operator::new(b).map_err(|e| DbError::Storage(format!("opendal gcs init: {e}")))?.layer(RetryLayer::new()) }
            ObjectStoreConfig::Azblob(az) => { let mut b = Azblob::default().container(&az.container);
            if !az.prefix.is_empty() { b = b.root(&az.prefix); }
            if let Some(ep) = &az.endpoint && !ep.is_empty() { b = b.endpoint(ep); }
            if let Some(an) = &az.account_name && !an.is_empty() { b = b.account_name(an); }
            if let Some(ak) = &az.account_key && !ak.is_empty() { b = b.account_key(ak); }
            if let Some(sas) = &az.sas_token && !sas.is_empty() { b = b.sas_token(sas); }
            Operator::new(b).map_err(|e| DbError::Storage(format!("opendal azblob init: {e}")))?.layer(RetryLayer::new()) }
            ObjectStoreConfig::Oss(oss) => { let mut b = Oss::default().bucket(&oss.bucket);
            if !oss.prefix.is_empty() { b = b.root(&oss.prefix); }
            if let Some(ep) = &oss.endpoint && !ep.is_empty() { b = b.endpoint(ep); }
            if let Some(ak) = &oss.access_key_id && !ak.is_empty() { b = b.access_key_id(ak); }
            if let Some(sk) = &oss.access_key_secret && !sk.is_empty() { b = b.access_key_secret(sk); }
            if let Some(st) = &oss.security_token && !st.is_empty() { b = b.security_token(st); }
            Operator::new(b).map_err(|e| DbError::Storage(format!("opendal oss init: {e}")))?.layer(RetryLayer::new()) }
            ObjectStoreConfig::R2(r2) => {
            let ep = r2.endpoint.as_deref().filter(|s| !s.is_empty()).map(String::from)
                .or_else(|| r2.account_id.as_deref().filter(|s| !s.is_empty()).map(|aid| format!("https://{aid}.r2.cloudflarestorage.com")))
                .ok_or_else(|| DbError::Storage("opendal r2 init: endpoint or account_id is required".into()))?;
            let mut b = S3::default().bucket(&r2.bucket).region("auto").endpoint(&ep);
            if !r2.prefix.is_empty() { b = b.root(&r2.prefix); }
            if let Some(ak) = &r2.access_key_id && !ak.is_empty() { b = b.access_key_id(ak); }
            if let Some(sk) = &r2.secret_access_key && !sk.is_empty() { b = b.secret_access_key(sk); }
            Operator::new(b).map_err(|e| DbError::Storage(format!("opendal r2 init: {e}")))?.layer(RetryLayer::new()) } };
        Ok(Self { op, local_root, metrics: Arc::new(ObjectStoreMetrics::default()), conditional_put_disabled: Arc::new(AtomicBool::new(false)) })
        }
    pub fn with_conditional_put_disabled(&self) -> Self { Self { op: self.op.clone(), local_root: self.local_root.clone(), metrics: self.metrics.clone(), conditional_put_disabled: Arc::new(AtomicBool::new(true)) } }
    pub fn metrics(&self) -> ObjectStoreMetricsSnapshot { self.metrics.snapshot() }
    pub async fn put_if_not_exists(&self, path: &str, data: Bytes) -> Result<(), ConditionalPutError> {
        if self.conditional_put_disabled.load(Ordering::Acquire) { return Err(ConditionalPutError::Other(DbError::Storage(format!("conditional put (If-None-Match: *) disabled/unsupported on object store for '{path}'")))); }
        let len = data.len() as u64; self.metrics.conditional_puts.fetch_add(1, Ordering::Relaxed);
        if let Some(root) = self.local_root.clone() { let rel = path.to_string();
            let res = tokio::task::spawn_blocking(move || write_local_atomic(&root, &rel, &data, true)).await.map_err(|e| ConditionalPutError::Other(DbError::Internal(format!("local atomic task join: {e}"))))?;
            if res.is_ok() { self.metrics.bytes_written.fetch_add(len, Ordering::Relaxed); } return res; }
        match self.op.write_with(path, data).if_not_exists(true).await {
            Ok(_) => { self.metrics.bytes_written.fetch_add(len, Ordering::Relaxed); Ok(()) }
            Err(e) if matches!(e.kind(), ErrorKind::ConditionNotMatch | ErrorKind::AlreadyExists) => Err(ConditionalPutError::AlreadyExists),
            Err(e) => Err(ConditionalPutError::Other(DbError::Storage(format!("opendal conditional put '{path}': {e}")))), } }
    pub async fn put(&self, path: &str, data: Bytes) -> DbResult<()> { let len = data.len() as u64;
        self.metrics.puts.fetch_add(1, Ordering::Relaxed); if let Some(root) = self.local_root.clone() { let rel = path.to_string();
            tokio::task::spawn_blocking(move || write_local_atomic(&root, &rel, &data, false)).await.map_err(|e| DbError::Internal(format!("local atomic task join: {e}")))?.map_err(|e| match e { ConditionalPutError::Other(db) => db, ConditionalPutError::AlreadyExists => DbError::Storage("unexpected AlreadyExists on put".into()) })?;
            } else { self.op.write(path, data).await.map_err(|e| DbError::Storage(format!("opendal put '{path}': {e}")))?; }
        self.metrics.bytes_written.fetch_add(len, Ordering::Relaxed); Ok(()) }
    pub async fn get(&self, path: &str) -> DbResult<Option<Bytes>> { self.metrics.gets.fetch_add(1, Ordering::Relaxed);
        match self.op.read(path).await {
            Ok(buf) => { let bytes = buf.to_bytes(); self.metrics.bytes_read.fetch_add(bytes.len() as u64, Ordering::Relaxed); Ok(Some(bytes)) }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None), Err(e) => Err(DbError::Storage(format!("opendal get '{path}': {e}"))), }
        } pub async fn get_range(&self, path: &str, start: u64, end: u64) -> DbResult<Bytes> {
        self.metrics.range_gets.fetch_add(1, Ordering::Relaxed);
        let bytes = self.op.read_with(path).range(start..end).await.map_err(|e| DbError::Storage(format!("opendal range get '{path}' ({start}..{end}): {e}")))?.to_bytes();
        self.metrics.bytes_read.fetch_add(bytes.len() as u64, Ordering::Relaxed); Ok(bytes) }
    pub async fn list_prefix(&self, prefix: &str) -> DbResult<Vec<String>> { Ok(self.list_prefix_with_meta(prefix).await?.into_iter().map(|(p, _)| p).collect()) }
    pub async fn list_prefix_with_meta(&self, prefix: &str) -> DbResult<Vec<(String, Option<u64>)>> {
        let dir = if prefix.is_empty() || prefix.ends_with('/') { prefix.to_string() } else { format!("{prefix}/") };
        let entries = match self.op.list(&dir).await {
            Ok(l) => l, Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()), Err(e) => return Err(DbError::Storage(format!("opendal list '{dir}': {e}"))),
            };
        let mut out: Vec<(String, Option<u64>)> = entries.into_iter().filter(|e| e.metadata().is_file() && !e.name().starts_with(".smdb_tmp_")).map(|e| (e.path().to_string(), e.metadata().last_modified().map(|ts| ts.into_inner().as_second().max(0) as u64))).collect();
        out.sort_by(|a, b| a.0.cmp(&b.0)); Ok(out) } pub async fn delete(&self, path: &str) -> DbResult<()> {
        self.metrics.deletes.fetch_add(1, Ordering::Relaxed);
        match self.op.delete(path).await { Ok(_) => Ok(()), Err(e) if e.kind() == ErrorKind::NotFound => Ok(()), Err(e) => Err(DbError::Storage(format!("opendal delete '{path}': {e}"))) }
        } }
