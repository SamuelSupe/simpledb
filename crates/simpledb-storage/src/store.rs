use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use bytes::Bytes;
use opendal::layers::RetryLayer;
use opendal::services::{Fs, Memory, S3};
use opendal::{ErrorKind, Operator};
use simpledb_common::config::ObjectStoreConfig;
use simpledb_common::{DbError, DbResult};

#[derive(Debug)]
pub enum ConditionalPutError { AlreadyExists, Other(DbError) }

#[derive(Debug, Default)]
pub struct ObjectStoreMetrics {
    pub gets: AtomicU64, pub range_gets: AtomicU64, pub puts: AtomicU64,
    pub conditional_puts: AtomicU64, pub deletes: AtomicU64, pub bytes_read: AtomicU64, pub bytes_written: AtomicU64,
}

#[derive(Debug, Clone, Default)]
pub struct ObjectStoreMetricsSnapshot {
    pub gets: u64, pub range_gets: u64, pub puts: u64,
    pub conditional_puts: u64, pub deletes: u64, pub bytes_read: u64, pub bytes_written: u64,
}

impl ObjectStoreMetrics {
    pub fn snapshot(&self) -> ObjectStoreMetricsSnapshot {
        ObjectStoreMetricsSnapshot {
            gets: self.gets.load(Ordering::Relaxed), range_gets: self.range_gets.load(Ordering::Relaxed),
            puts: self.puts.load(Ordering::Relaxed), conditional_puts: self.conditional_puts.load(Ordering::Relaxed),
            deletes: self.deletes.load(Ordering::Relaxed), bytes_read: self.bytes_read.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone)]
pub struct ObjectStoreClient { op: Operator, metrics: Arc<ObjectStoreMetrics>, conditional_put_disabled: Arc<AtomicBool> }

impl ObjectStoreClient {
    pub fn new(config: &ObjectStoreConfig) -> DbResult<Self> {
        let op = match config {
            ObjectStoreConfig::Memory => Operator::new(Memory::default()).map_err(|e| DbError::Storage(format!("opendal memory init: {e}")))?.layer(RetryLayer::new()),
            ObjectStoreConfig::LocalFs { root } => {
                std::fs::create_dir_all(root).map_err(|e| DbError::Storage(format!("create local fs storage dir '{root}': {e}")))?;
                Operator::new(Fs::default().root(root)).map_err(|e| DbError::Storage(format!("opendal fs init: {e}")))?.layer(RetryLayer::new())
            }
            ObjectStoreConfig::S3(s3) => {
                let mut b = S3::default().bucket(&s3.bucket).region(&s3.region);
                if !s3.prefix.is_empty() { b = b.root(&s3.prefix); }
                if let Some(ep) = &s3.endpoint { b = b.endpoint(ep); }
                if let Some(ak) = &s3.access_key_id { b = b.access_key_id(ak); }
                if let Some(sk) = &s3.secret_access_key { b = b.secret_access_key(sk); }
                if s3.enable_virtual_host_style { b = b.enable_virtual_host_style(); }
                Operator::new(b).map_err(|e| DbError::Storage(format!("opendal s3 init: {e}")))?.layer(RetryLayer::new())
            }
        };
        Ok(Self { op, metrics: Arc::new(ObjectStoreMetrics::default()), conditional_put_disabled: Arc::new(AtomicBool::new(false)) })
    }

    pub fn with_conditional_put_disabled(&self) -> Self {
        Self { op: self.op.clone(), metrics: self.metrics.clone(), conditional_put_disabled: Arc::new(AtomicBool::new(true)) }
    }
    pub fn metrics(&self) -> ObjectStoreMetricsSnapshot { self.metrics.snapshot() }

    pub async fn put_if_not_exists(&self, path: &str, data: Bytes) -> Result<(), ConditionalPutError> {
        if self.conditional_put_disabled.load(Ordering::Acquire) {
            return Err(ConditionalPutError::Other(DbError::Storage(format!("conditional put (If-None-Match: *) disabled/unsupported on object store for '{path}'"))));
        }
        let len = data.len() as u64;
        self.metrics.conditional_puts.fetch_add(1, Ordering::Relaxed);
        match self.op.write_with(path, data).if_not_exists(true).await {
            Ok(_) => { self.metrics.bytes_written.fetch_add(len, Ordering::Relaxed); Ok(()) }
            Err(e) if matches!(e.kind(), ErrorKind::ConditionNotMatch | ErrorKind::AlreadyExists) => Err(ConditionalPutError::AlreadyExists),
            Err(e) => Err(ConditionalPutError::Other(DbError::Storage(format!("opendal conditional put '{path}': {e}")))),
        }
    }

    pub async fn put(&self, path: &str, data: Bytes) -> DbResult<()> {
        let len = data.len() as u64;
        self.metrics.puts.fetch_add(1, Ordering::Relaxed);
        self.op.write(path, data).await.map_err(|e| DbError::Storage(format!("opendal put '{path}': {e}")))?;
        self.metrics.bytes_written.fetch_add(len, Ordering::Relaxed);
        Ok(())
    }

    pub async fn get(&self, path: &str) -> DbResult<Option<Bytes>> {
        self.metrics.gets.fetch_add(1, Ordering::Relaxed);
        match self.op.read(path).await {
            Ok(buf) => { let bytes = buf.to_bytes(); self.metrics.bytes_read.fetch_add(bytes.len() as u64, Ordering::Relaxed); Ok(Some(bytes)) }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(DbError::Storage(format!("opendal get '{path}': {e}"))),
        }
    }

    pub async fn get_range(&self, path: &str, start: u64, end: u64) -> DbResult<Bytes> {
        self.metrics.range_gets.fetch_add(1, Ordering::Relaxed);
        let bytes = self.op.read_with(path).range(start..end).await.map_err(|e| DbError::Storage(format!("opendal range get '{path}' ({start}..{end}): {e}")))?.to_bytes();
        self.metrics.bytes_read.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(bytes)
    }

    pub async fn list_prefix(&self, prefix: &str) -> DbResult<Vec<String>> {
        Ok(self.list_prefix_with_meta(prefix).await?.into_iter().map(|(p, _)| p).collect())
    }

    pub async fn list_prefix_with_meta(&self, prefix: &str) -> DbResult<Vec<(String, Option<u64>)>> {
        let dir = if prefix.is_empty() || prefix.ends_with('/') { prefix.to_string() } else { format!("{prefix}/") };
        let entries = match self.op.list(&dir).await {
            Ok(l) => l,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(DbError::Storage(format!("opendal list '{dir}': {e}"))),
        };
        let mut out: Vec<(String, Option<u64>)> = entries.into_iter().filter(|e| e.metadata().is_file())
            .map(|e| (e.path().to_string(), e.metadata().last_modified().map(|ts| ts.into_inner().as_second().max(0) as u64))).collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    pub async fn delete(&self, path: &str) -> DbResult<()> {
        self.metrics.deletes.fetch_add(1, Ordering::Relaxed);
        match self.op.delete(path).await {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(DbError::Storage(format!("opendal delete '{path}': {e}"))),
        }
    }
}
