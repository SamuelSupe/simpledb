use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use moka::sync::Cache;
use simpledb_common::fnv1a_64;
use ulid::Ulid;

use crate::sstable::{DecodedBlock, SstFooterMeta};

static L2_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

#[inline]
pub fn sst_id_key(id: &str) -> u128 {
    Ulid::from_string(id).map_or_else(|_| ((fnv1a_64(id.as_bytes()) as u128) << 64) | (id.len() as u128), |u| u.0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockCacheKey { pub sst_id: u128, pub offset: u64 }

#[derive(Debug, Clone, Default)]
pub struct CacheMetricsSnapshot {
    pub block_hits_l1: u64, pub block_hits_l2: u64, pub block_misses: u64, pub meta_hits: u64, pub meta_misses: u64,
}

/// Two-tier read cache: zero-alloc `(u128, u64)` L1 decoded TinyLFU cache + atomic-rename L2 local disk cache.
#[derive(Clone)]
pub struct TieredCache {
    l1_blocks: Cache<BlockCacheKey, Arc<DecodedBlock>>,
    l1_meta: Cache<u128, Arc<SstFooterMeta>>,
    l2_dir: Option<PathBuf>,
    counters: Arc<[AtomicU64; 5]>, // 0:l1 1:l2 2:miss 3:meta_hit 4:meta_miss
}

impl TieredCache {
    pub fn new(block_cache_bytes: u64, local_disk_cache_dir: Option<String>) -> Self {
        let l1_blocks = Cache::builder()
            .max_capacity(block_cache_bytes.max(1024 * 1024))
            .weigher(|_: &BlockCacheKey, v: &Arc<DecodedBlock>| v.approx_bytes.try_into().unwrap_or(u32::MAX))
            .build();
        let l2_dir = local_disk_cache_dir.map(PathBuf::from);
        if let Some(dir) = &l2_dir { let _ = std::fs::create_dir_all(dir); }
        Self { l1_blocks, l1_meta: Cache::builder().max_capacity(16_384).build(), l2_dir, counters: Arc::new(std::array::from_fn(|_| AtomicU64::new(0))) }
    }

    #[inline]
    pub fn get_meta(&self, sst_id_num: u128) -> Option<Arc<SstFooterMeta>> {
        if let Some(m) = self.l1_meta.get(&sst_id_num) { self.counters[3].fetch_add(1, Ordering::Relaxed); Some(m) }
        else { self.counters[4].fetch_add(1, Ordering::Relaxed); None }
    }
    pub fn put_meta(&self, sst_id_num: u128, meta: Arc<SstFooterMeta>) { self.l1_meta.insert(sst_id_num, meta); }

    #[inline]
    pub fn get_decoded_l1(&self, key: BlockCacheKey) -> Option<Arc<DecodedBlock>> {
        if let Some(v) = self.l1_blocks.get(&key) { self.counters[0].fetch_add(1, Ordering::Relaxed); Some(v) } else { None }
    }

    pub async fn get_raw_l2(&self, sst_id: &str, offset: u64) -> Option<Bytes> {
        if let Some(dir) = &self.l2_dir && let Ok(raw) = tokio::fs::read(dir.join(format!("{sst_id}_{offset}.blk"))).await {
            self.counters[1].fetch_add(1, Ordering::Relaxed);
            return Some(Bytes::from(raw));
        }
        self.counters[2].fetch_add(1, Ordering::Relaxed);
        None
    }

    pub async fn evict_l2(&self, sst_id: &str, offset: u64) {
        if let Some(dir) = &self.l2_dir { let _ = tokio::fs::remove_file(dir.join(format!("{sst_id}_{offset}.blk"))).await; }
    }

    pub fn put_decoded(&self, key: BlockCacheKey, sst_id: &str, decoded: Arc<DecodedBlock>, raw_for_l2: Option<Bytes>) {
        self.l1_blocks.insert(key, decoded);
        if let (Some(dir), Some(raw)) = (&self.l2_dir, raw_for_l2) {
            let final_path = dir.join(format!("{sst_id}_{}.blk", key.offset));
            let tmp_path = dir.join(format!(".{sst_id}_{}.{}.tmp", key.offset, L2_TMP_SEQ.fetch_add(1, Ordering::Relaxed)));
            tokio::spawn(async move {
                if tokio::fs::write(&tmp_path, raw.as_ref()).await.is_ok() {
                    if tokio::fs::rename(&tmp_path, &final_path).await.is_err() { let _ = tokio::fs::remove_file(&tmp_path).await; }
                } else { let _ = tokio::fs::remove_file(&tmp_path).await; }
            });
        }
    }

    pub fn metrics(&self) -> CacheMetricsSnapshot {
        let c = &self.counters;
        CacheMetricsSnapshot {
            block_hits_l1: c[0].load(Ordering::Relaxed), block_hits_l2: c[1].load(Ordering::Relaxed),
            block_misses: c[2].load(Ordering::Relaxed), meta_hits: c[3].load(Ordering::Relaxed), meta_misses: c[4].load(Ordering::Relaxed),
        }
    }
}
