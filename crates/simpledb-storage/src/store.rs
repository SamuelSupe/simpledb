use crate::local_wal::LocalWal;
use bytes::Bytes;
use opendal::layers::RetryLayer;
use opendal::services::{Azblob, Fs, Gcs, Memory, Oss, S3};
use opendal::{ErrorKind, Operator};
use parking_lot::Mutex;
use simpledb_common::config::ObjectStoreConfig;
use simpledb_common::{DbError, DbResult};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[derive(Debug)]
pub enum ConditionalPutError {
    AlreadyExists,
    Other(DbError),
}
#[derive(Debug, Default)]
pub struct ObjectStoreMetrics {
    pub gets: AtomicU64,
    pub range_gets: AtomicU64,
    pub puts: AtomicU64,
    pub conditional_puts: AtomicU64,
    pub deletes: AtomicU64,
    pub bytes_read: AtomicU64,
    pub bytes_written: AtomicU64,
}
#[derive(Debug, Clone, Default)]
pub struct ObjectStoreMetricsSnapshot {
    pub gets: u64,
    pub range_gets: u64,
    pub puts: u64,
    pub conditional_puts: u64,
    pub deletes: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
}
impl ObjectStoreMetrics {
    pub fn snapshot(&self) -> ObjectStoreMetricsSnapshot {
        ObjectStoreMetricsSnapshot {
            gets: self.gets.load(Ordering::Relaxed),
            range_gets: self.range_gets.load(Ordering::Relaxed),
            puts: self.puts.load(Ordering::Relaxed),
            conditional_puts: self.conditional_puts.load(Ordering::Relaxed),
            deletes: self.deletes.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
        }
    }
}
fn local_wal_seq(path: &str) -> Option<u64> {
    let n = path.strip_prefix("wal/")?.strip_suffix(".wal")?;
    (n.len() == 20 && n.bytes().all(|b| b.is_ascii_digit()))
        .then(|| n.parse().ok())
        .flatten()
}
fn wal_io(e: std::io::Error) -> DbError {
    DbError::Storage(format!("local append WAL: {e}"))
}
async fn wal_task<T: Send + 'static>(
    work: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> DbResult<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| DbError::Internal(format!("append WAL worker: {e}")))?
        .map_err(wal_io)
}
#[derive(Clone)]
pub struct ObjectStoreClient {
    op: Operator,
    append_wal: Option<Arc<Mutex<LocalWal>>>,
    local_root: Option<Arc<PathBuf>>,
    metrics: Arc<ObjectStoreMetrics>,
    conditional_put_disabled: Arc<AtomicBool>,
}
fn resolve_local_path(root: &Path, rel: &str) -> DbResult<PathBuf> {
    let mut out = root.to_path_buf();
    for c in Path::new(rel.trim_start_matches('/')).components() {
        match c {
            Component::Normal(x) => out.push(x),
            Component::CurDir => {}
            _ => return Err(DbError::Storage(format!("invalid object path '{rel}'"))),
        }
    }
    Ok(out)
}
fn sync_parent_dir(target: &Path) {
    if let Some(p) = target.parent()
        && let Ok(d) = std::fs::File::open(p)
    {
        let _ = d.sync_all();
    }
}
fn write_local_atomic(
    root: &Path,
    rel: &str,
    data: &[u8],
    if_not_exists: bool,
) -> Result<(), ConditionalPutError> {
    let target = resolve_local_path(root, rel).map_err(ConditionalPutError::Other)?;
    let parent = target.parent().ok_or_else(|| {
        ConditionalPutError::Other(DbError::Storage(format!("invalid target path '{rel}'")))
    })?;
    std::fs::create_dir_all(parent).map_err(|e| {
        ConditionalPutError::Other(DbError::Storage(format!("create dir for '{rel}': {e}")))
    })?;
    let tmp = parent.join(format!(".smdb_tmp_{}", ulid::Ulid::new()));
    if let Err(e) = (|| -> std::io::Result<()> {
        let mut f = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp)?;
        f.write_all(data)?;
        f.sync_all()
    })() {
        let _ = std::fs::remove_file(&tmp);
        return Err(ConditionalPutError::Other(DbError::Storage(format!(
            "local atomic write '{rel}': {e}"
        ))));
    }
    if if_not_exists {
        let res = std::fs::hard_link(&tmp, &target);
        let _ = std::fs::remove_file(&tmp);
        match res {
            Ok(()) => {
                sync_parent_dir(&target);
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                Err(ConditionalPutError::AlreadyExists)
            }
            Err(e) => Err(ConditionalPutError::Other(DbError::Storage(format!(
                "local atomic link '{rel}': {e}"
            )))),
        }
    } else {
        if let Err(e) = std::fs::rename(&tmp, &target) {
            let _ = std::fs::remove_file(&tmp);
            return Err(ConditionalPutError::Other(DbError::Storage(format!(
                "local atomic rename '{rel}': {e}"
            ))));
        }
        sync_parent_dir(&target);
        Ok(())
    }
}
impl ObjectStoreClient {
    pub fn new(config: &ObjectStoreConfig) -> DbResult<Self> {
        Self::open(config, false)
    }
    pub(crate) fn offline_source(config: &ObjectStoreConfig) -> DbResult<Self> {
        let append = matches!(config, ObjectStoreConfig::LocalFs { root } if LocalWal::marked(Path::new(root)).map_err(wal_io)?);
        Self::open(config, append)
    }
    pub(crate) fn uses_append_wal(&self) -> bool {
        self.append_wal.is_some()
    }
    pub(crate) fn open(config: &ObjectStoreConfig, append: bool) -> DbResult<Self> {
        let append_wal = match config {
            ObjectStoreConfig::LocalFs { root } if append => Some(Arc::new(Mutex::new(
                LocalWal::open(Path::new(root)).map_err(wal_io)?,
            ))),
            ObjectStoreConfig::LocalFs { root }
                if LocalWal::marked(Path::new(root)).map_err(wal_io)? =>
            {
                return Err(DbError::Storage(
                    "this volume requires local append WAL or offline wal-export".into(),
                ));
            }
            _ if append => {
                return Err(DbError::Storage(
                    "append WAL requires a private file:// volume".into(),
                ));
            }
            _ => None,
        };
        let wrap = |res: opendal::Result<Operator>, k: &str| -> DbResult<Operator> {
            Ok(res
                .map_err(|e| DbError::Storage(format!("opendal {k} init: {e}")))?
                .layer(RetryLayer::new()))
        };
        fn ne(o: &Option<String>) -> Option<&str> {
            o.as_deref().filter(|s| !s.is_empty())
        }
        macro_rules! set_opt {
            ($b:ident, $pfx:expr, $(($m:ident, $v:expr)),* $(,)?) => {{
                if !$pfx.is_empty() { $b = $b.root(&$pfx); }
                $(if let Some(v) = ne(&$v) { $b = $b.$m(v); })*
            }};
        }
        let mut local_root = None;
        let op = match config {
            ObjectStoreConfig::Memory => wrap(Operator::new(Memory::default()), "memory")?,
            ObjectStoreConfig::LocalFs { root } => {
                std::fs::create_dir_all(root).map_err(|e| {
                    DbError::Storage(format!("create local fs storage dir '{root}': {e}"))
                })?;
                local_root = Some(Arc::new(PathBuf::from(root)));
                wrap(Operator::new(Fs::default().root(root)), "fs")?
            }
            ObjectStoreConfig::S3(s) => {
                let mut b = S3::default().bucket(&s.bucket).region(&s.region);
                set_opt!(
                    b,
                    s.prefix,
                    (endpoint, s.endpoint),
                    (access_key_id, s.access_key_id),
                    (secret_access_key, s.secret_access_key)
                );
                if s.enable_virtual_host_style {
                    b = b.enable_virtual_host_style();
                }
                wrap(Operator::new(b), "s3")?
            }
            ObjectStoreConfig::Gcs(g) => {
                let mut b = Gcs::default().bucket(&g.bucket);
                set_opt!(
                    b,
                    g.prefix,
                    (endpoint, g.endpoint),
                    (credential, g.credential),
                    (credential_path, g.credential_path),
                    (service_account, g.service_account),
                    (scope, g.scope)
                );
                wrap(Operator::new(b), "gcs")?
            }
            ObjectStoreConfig::Azblob(a) => {
                let mut b = Azblob::default().container(&a.container);
                if let Some(ep) = ne(&a.endpoint).map(String::from).or_else(|| {
                    ne(&a.account_name).map(|n| format!("https://{n}.blob.core.windows.net"))
                }) {
                    b = b.endpoint(&ep);
                }
                set_opt!(
                    b,
                    a.prefix,
                    (account_name, a.account_name),
                    (account_key, a.account_key),
                    (sas_token, a.sas_token)
                );
                wrap(Operator::new(b), "azblob")?
            }
            ObjectStoreConfig::Oss(o) => {
                let mut b = Oss::default().bucket(&o.bucket);
                set_opt!(
                    b,
                    o.prefix,
                    (endpoint, o.endpoint),
                    (access_key_id, o.access_key_id),
                    (access_key_secret, o.access_key_secret),
                    (security_token, o.security_token)
                );
                wrap(Operator::new(b), "oss")?
            }
            ObjectStoreConfig::R2(r) => {
                let ep = ne(&r.endpoint)
                    .map(String::from)
                    .or_else(|| {
                        ne(&r.account_id)
                            .map(|aid| format!("https://{aid}.r2.cloudflarestorage.com"))
                    })
                    .ok_or_else(|| {
                        DbError::Storage(
                            "opendal r2 init: endpoint or account_id is required".into(),
                        )
                    })?;
                let mut b = S3::default().bucket(&r.bucket).region("auto").endpoint(&ep);
                set_opt!(
                    b,
                    r.prefix,
                    (access_key_id, r.access_key_id),
                    (secret_access_key, r.secret_access_key)
                );
                wrap(Operator::new(b), "r2")?
            }
        };
        Ok(Self {
            op,
            append_wal,
            local_root,
            metrics: Arc::new(ObjectStoreMetrics::default()),
            conditional_put_disabled: Arc::new(AtomicBool::new(false)),
        })
    }
    pub fn with_conditional_put_disabled(&self) -> Self {
        Self {
            conditional_put_disabled: Arc::new(AtomicBool::new(true)),
            ..self.clone()
        }
    }
    pub fn export_local_wal(root: &Path) -> DbResult<()> {
        LocalWal::finish(root).map_err(wal_io)
    }
    pub(crate) async fn prune_local_wal(&self, through: u64) -> DbResult<()> {
        if let Some(j) = self.append_wal.clone() {
            wal_task(move || j.lock().prune(through)).await?;
        }
        Ok(())
    }
    pub(crate) async fn put_wal(
        &self,
        wal: &crate::coord::WalEntryRef,
        data: Bytes,
    ) -> Result<(), ConditionalPutError> {
        let Some(j) = self.append_wal.clone() else {
            return self.put_if_not_exists(&wal.object_path, data).await;
        };
        if self.conditional_put_disabled.load(Ordering::Acquire) {
            return Err(ConditionalPutError::Other(DbError::Storage(
                "conditional WAL publication is disabled".into(),
            )));
        }
        let (seq, ep, len) = (wal.wal_seq, wal.writer_epoch, data.len());
        self.metrics
            .conditional_puts
            .fetch_add(1, Ordering::Relaxed);
        if !wal_task(move || j.lock().append(seq, ep, data))
            .await
            .map_err(ConditionalPutError::Other)?
        {
            return Err(ConditionalPutError::AlreadyExists);
        }
        self.metrics
            .bytes_written
            .fetch_add(len as u64, Ordering::Relaxed);
        Ok(())
    }
    pub fn local_root(&self) -> Option<&Path> {
        self.local_root.as_deref().map(PathBuf::as_path)
    }
    pub async fn exists(&self, path: &str) -> DbResult<bool> {
        if let Some(root) = self.local_root.clone() {
            let rel = path.to_string();
            return tokio::task::spawn_blocking(move || {
                resolve_local_path(&root, &rel).map(|p| p.exists())
            })
            .await
            .map_err(|e| DbError::Internal(format!("exists task: {e}")))?;
        }
        self.op
            .exists(path)
            .await
            .map_err(|e| DbError::Storage(format!("opendal exists '{path}': {e}")))
    }
    /// Ensure an immutable SST object at `path` is readable from this Cell's store during P3 Online Split.
    /// Returns `Ok(true)` when satisfied with zero data bytes copied (shared store or O(1) POSIX hardlink),
    /// or `Ok(false)` if remote cross-store copy was required.
    pub async fn ensure_sst_from_source(
        &self,
        path: &str,
        src_cfg: Option<&ObjectStoreConfig>,
    ) -> DbResult<bool> {
        if !crate::split::is_valid_sst_path(path) {
            return Err(DbError::Forbidden(format!(
                "invalid split SST path '{path}'"
            )));
        }
        if self.exists(path).await? {
            return Ok(true);
        }
        let Some(src_cfg) = src_cfg else {
            return Err(DbError::Storage(format!(
                "split SST '{path}' missing and no source store config provided"
            )));
        };
        // Fast path: POSIX O(1) hardlink between LocalFs roots on the same host (0 bytes copied!).
        if let (ObjectStoreConfig::LocalFs { root: src_root }, Some(dst_root)) =
            (src_cfg, self.local_root.clone())
        {
            let src_root = PathBuf::from(src_root);
            let rel = path.to_string();
            let linked = tokio::task::spawn_blocking(move || -> DbResult<bool> {
                let src_p = resolve_local_path(&src_root, &rel)?;
                let dst_p = resolve_local_path(&dst_root, &rel)?;
                if dst_p.exists() {
                    return Ok(true);
                }
                if let Some(parent) = dst_p.parent() {
                    std::fs::create_dir_all(parent)
                        .map_err(|e| DbError::Storage(format!("create split sst dir: {e}")))?;
                }
                match std::fs::hard_link(&src_p, &dst_p) {
                    Ok(()) => Ok(true),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(true),
                    Err(_) => Ok(false),
                }
            })
            .await
            .map_err(|e| DbError::Internal(format!("hardlink task: {e}")))??;
            if linked {
                return Ok(true);
            }
        }
        // Fallback: read from source object store and write into destination object store.
        let src_store = ObjectStoreClient::new(src_cfg)?;
        let data = src_store
            .get(path)
            .await?
            .ok_or_else(|| DbError::Storage(format!("source split SST '{path}' not found")))?;
        self.put(path, data).await?;
        Ok(false)
    }
    pub fn metrics(&self) -> ObjectStoreMetricsSnapshot {
        self.metrics.snapshot()
    }
    pub async fn put_if_not_exists(
        &self,
        path: &str,
        data: Bytes,
    ) -> Result<(), ConditionalPutError> {
        if self.conditional_put_disabled.load(Ordering::Acquire) {
            return Err(ConditionalPutError::Other(DbError::Storage(format!(
                "conditional put (If-None-Match: *) disabled/unsupported on object store for '{path}'"
            ))));
        }
        let len = data.len() as u64;
        self.metrics
            .conditional_puts
            .fetch_add(1, Ordering::Relaxed);
        if let Some(root) = self.local_root.clone() {
            let rel = path.to_string();
            let res =
                tokio::task::spawn_blocking(move || write_local_atomic(&root, &rel, &data, true))
                    .await
                    .map_err(|e| {
                        ConditionalPutError::Other(DbError::Internal(format!(
                            "local atomic task join: {e}"
                        )))
                    })?;
            if res.is_ok() {
                self.metrics.bytes_written.fetch_add(len, Ordering::Relaxed);
            }
            return res;
        }
        match self.op.write_with(path, data).if_not_exists(true).await {
            Ok(_) => {
                self.metrics.bytes_written.fetch_add(len, Ordering::Relaxed);
                Ok(())
            }
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::ConditionNotMatch | ErrorKind::AlreadyExists
                ) =>
            {
                Err(ConditionalPutError::AlreadyExists)
            }
            Err(e) => Err(ConditionalPutError::Other(DbError::Storage(format!(
                "opendal conditional put '{path}': {e}"
            )))),
        }
    }
    pub async fn put(&self, path: &str, data: Bytes) -> DbResult<()> {
        let len = data.len() as u64;
        self.metrics.puts.fetch_add(1, Ordering::Relaxed);
        if let Some(root) = self.local_root.clone() {
            let rel = path.to_string();
            tokio::task::spawn_blocking(move || write_local_atomic(&root, &rel, &data, false))
                .await
                .map_err(|e| DbError::Internal(format!("local atomic task join: {e}")))?
                .map_err(|e| match e {
                    ConditionalPutError::Other(db) => db,
                    ConditionalPutError::AlreadyExists => {
                        DbError::Storage("unexpected AlreadyExists on put".into())
                    }
                })?;
        } else {
            self.op
                .write(path, data)
                .await
                .map_err(|e| DbError::Storage(format!("opendal put '{path}': {e}")))?;
        }
        self.metrics.bytes_written.fetch_add(len, Ordering::Relaxed);
        Ok(())
    }
    pub async fn get(&self, path: &str) -> DbResult<Option<Bytes>> {
        self.metrics.gets.fetch_add(1, Ordering::Relaxed);
        if let Some(j) = self.append_wal.clone()
            && let Some(seq) = local_wal_seq(path)
        {
            let data = wal_task(move || j.lock().get(seq)).await?;
            if let Some(b) = &data {
                self.metrics
                    .bytes_read
                    .fetch_add(b.len() as u64, Ordering::Relaxed);
            }
            return Ok(data);
        }
        match self.op.read(path).await {
            Ok(buf) => {
                let b = buf.to_bytes();
                self.metrics
                    .bytes_read
                    .fetch_add(b.len() as u64, Ordering::Relaxed);
                Ok(Some(b))
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(DbError::Storage(format!("opendal get '{path}': {e}"))),
        }
    }
    pub async fn get_range(&self, path: &str, start: u64, end: u64) -> DbResult<Bytes> {
        self.metrics.range_gets.fetch_add(1, Ordering::Relaxed);
        if self.append_wal.is_some() && local_wal_seq(path).is_some() {
            let data = self
                .get(path)
                .await?
                .ok_or_else(|| DbError::Storage(format!("missing WAL object {path}")))?;
            if start > end || end > data.len() as u64 {
                return Err(DbError::Storage("invalid WAL byte range".into()));
            }
            return Ok(data.slice(start as usize..end as usize));
        }
        let b = self
            .op
            .read_with(path)
            .range(start..end)
            .await
            .map_err(|e| {
                DbError::Storage(format!("opendal range get '{path}' ({start}..{end}): {e}"))
            })?
            .to_bytes();
        self.metrics
            .bytes_read
            .fetch_add(b.len() as u64, Ordering::Relaxed);
        Ok(b)
    }
    pub(crate) async fn delete_pruned_wals(&self, paths: &[&str], paced: bool) -> usize {
        if let Some(j) = self.append_wal.clone() {
            let seqs: Vec<u64> = paths.iter().filter_map(|p| local_wal_seq(p)).collect();
            let deleted = wal_task(move || j.lock().delete_pruned(&seqs))
                .await
                .unwrap_or(0);
            self.metrics
                .deletes
                .fetch_add(deleted as u64, Ordering::Relaxed);
            return deleted;
        }
        let (can_batch, mut deleted, mut next) = (
            self.op
                .info()
                .capability()
                .delete_max_size
                .is_some_and(|n| n > 1),
            0,
            tokio::time::Instant::now(),
        );
        for chunk in paths.chunks(if paced { 8 } else { 64 }) {
            if paced && next > tokio::time::Instant::now() {
                tokio::time::sleep_until(next).await;
            }
            next = tokio::time::Instant::now() + std::time::Duration::from_millis(500);
            if can_batch
                && chunk.len() > 1
                && self
                    .op
                    .delete_iter(chunk.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>())
                    .await
                    .is_ok()
            {
                self.metrics
                    .deletes
                    .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                deleted += chunk.len();
            } else {
                for p in chunk {
                    if self.delete(p).await.is_ok() {
                        deleted += 1;
                    }
                }
            }
        }
        deleted
    }
    pub async fn list_prefix(&self, prefix: &str) -> DbResult<Vec<String>> {
        Ok(self
            .list_prefix_with_meta(prefix)
            .await?
            .into_iter()
            .map(|(p, _)| p)
            .collect())
    }
    pub async fn list_prefix_with_meta(
        &self,
        prefix: &str,
    ) -> DbResult<Vec<(String, Option<u64>)>> {
        let dir = if prefix.is_empty() || prefix.ends_with('/') {
            prefix.to_string()
        } else {
            format!("{prefix}/")
        };
        if dir == "wal/"
            && let Some(j) = self.append_wal.clone()
        {
            return wal_task(move || j.lock().list()).await;
        }
        let entries = match self.op.list(&dir).await {
            Ok(l) => l,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(DbError::Storage(format!("opendal list '{dir}': {e}"))),
        };
        let mut out: Vec<_> = entries
            .into_iter()
            .filter(|e| e.metadata().is_file() && !e.name().starts_with(".smdb_tmp_"))
            .map(|e| {
                (
                    e.path().to_string(),
                    e.metadata()
                        .last_modified()
                        .map(|ts| ts.into_inner().as_second().max(0) as u64),
                )
            })
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }
    pub async fn delete(&self, path: &str) -> DbResult<()> {
        self.metrics.deletes.fetch_add(1, Ordering::Relaxed);
        if let Some(j) = self.append_wal.clone()
            && let Some(seq) = local_wal_seq(path)
        {
            return wal_task(move || j.lock().delete(seq)).await;
        }
        match self.op.delete(path).await {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(DbError::Storage(format!("opendal delete '{path}': {e}"))),
        }
    }
}
