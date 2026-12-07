use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use moka::sync::Cache;
use simpledb_common::fnv1a_64;
use tokio::sync::Semaphore;
use ulid::Ulid;

use crate::sstable::{DecodedBlock, SstFooterMeta};

static L2_TMP_SEQ: AtomicU64 = AtomicU64::new(1);
const L2_MAX_INFLIGHT_WRITES: usize = 64;

#[inline]
pub fn sst_id_key(id: &str) -> u128 {
    Ulid::from_string(id).map_or_else(|_| ((fnv1a_64(id.as_bytes()) as u128) << 64) | (id.len() as u128), |u| u.0)
}

#[inline]
fn l2_rel_path(sst_id: &str, offset: u64) -> String {
    let bucket = (fnv1a_64(sst_id.as_bytes()) & 0xFF) as u8;
    format!("{bucket:02x}/{sst_id}_{offset}.blk")
}

fn hydrate_l2_dir(root: &Path, idx: &Cache<String, u32>) {
    let Ok(entries) = std::fs::read_dir(root) else { return; };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else { continue; };
        if name.ends_with(".tmp") {
            let _ = std::fs::remove_file(&path);
        } else if path.is_dir() && name.len() == 2 && u8::from_str_radix(name, 16).is_ok() {
            let Ok(sub_entries) = std::fs::read_dir(&path) else { continue; };
            for sub in sub_entries.flatten() {
                let sp = sub.path();
                let Some(sname) = sp.file_name().and_then(|n| n.to_str()) else { continue; };
                if sname.ends_with(".tmp") {
                    let _ = std::fs::remove_file(&sp);
                } else if sname.ends_with(".blk") && let Ok(meta) = sub.metadata() {
                    idx.insert(format!("{name}/{sname}"), meta.len().try_into().unwrap_or(u32::MAX));
                }
            }
        } else if name.ends_with(".blk") && let Ok(meta) = entry.metadata() {
            idx.insert(name.to_string(), meta.len().try_into().unwrap_or(u32::MAX));
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockCacheKey { pub sst_id: u128, pub offset: u64 }

#[derive(Debug, Clone, Default)]
pub struct CacheMetricsSnapshot {
    pub block_hits_l1: u64, pub block_hits_l2: u64, pub block_misses: u64, pub meta_hits: u64, pub meta_misses: u64,
}

/// Two-tier read cache: zero-alloc `(u128, u64)` L1 decoded TinyLFU cache + sharded, bounded atomic-rename L2 local disk cache.
#[derive(Clone)]
pub struct TieredCache {
    l1_blocks: Cache<BlockCacheKey, Arc<DecodedBlock>>,
    l1_meta: Cache<u128, Arc<SstFooterMeta>>,
    l2_dir: Option<PathBuf>,
    l2_index: Option<Cache<String, u32>>,
    l2_write_sem: Arc<Semaphore>,
    counters: Arc<[AtomicU64; 5]>, // 0:l1 1:l2 2:miss 3:meta_hit 4:meta_miss
}

impl TieredCache {
    pub fn new(block_cache_bytes: u64, local_disk_cache_dir: Option<String>) -> Self {
        let l1_blocks = Cache::builder()
            .max_capacity(block_cache_bytes.max(1024 * 1024))
            .weigher(|_: &BlockCacheKey, v: &Arc<DecodedBlock>| v.approx_bytes.try_into().unwrap_or(u32::MAX))
            .build();
        let l2_dir = local_disk_cache_dir.map(PathBuf::from);
        let l2_index = l2_dir.as_ref().map(|dir| {
            let _ = std::fs::create_dir_all(dir);
            let evict_dir = dir.clone();
            let cap = block_cache_bytes.saturating_mul(4).clamp(64 * 1024 * 1024, 512 * 1024 * 1024);
            let cache = Cache::builder()
                .max_capacity(cap)
                .weigher(|_: &String, &sz: &u32| sz.max(1))
                .eviction_listener(move |rel: Arc<String>, _, _| {
                    let _ = std::fs::remove_file(evict_dir.join(rel.as_str()));
                })
                .build();
            hydrate_l2_dir(dir, &cache);
            cache
        });
        Self {
            l1_blocks,
            l1_meta: Cache::builder().max_capacity(16_384).build(),
            l2_dir,
            l2_index,
            l2_write_sem: Arc::new(Semaphore::new(L2_MAX_INFLIGHT_WRITES)),
            counters: Arc::new(std::array::from_fn(|_| AtomicU64::new(0))),
        }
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
        if let Some(dir) = &self.l2_dir {
            let rel = l2_rel_path(sst_id, offset);
            if let Ok(raw) = tokio::fs::read(dir.join(&rel)).await {
                if let Some(idx) = &self.l2_index && idx.get(&rel).is_none() {
                    idx.insert(rel, raw.len().try_into().unwrap_or(u32::MAX));
                }
                self.counters[1].fetch_add(1, Ordering::Relaxed);
                return Some(Bytes::from(raw));
            }
            let legacy = format!("{sst_id}_{offset}.blk");
            if let Ok(raw) = tokio::fs::read(dir.join(&legacy)).await {
                if let Some(idx) = &self.l2_index && idx.get(&legacy).is_none() {
                    idx.insert(legacy, raw.len().try_into().unwrap_or(u32::MAX));
                }
                self.counters[1].fetch_add(1, Ordering::Relaxed);
                return Some(Bytes::from(raw));
            }
        }
        self.counters[2].fetch_add(1, Ordering::Relaxed);
        None
    }

    pub async fn evict_l2(&self, sst_id: &str, offset: u64) {
        if let Some(dir) = &self.l2_dir {
            let rel = l2_rel_path(sst_id, offset);
            let legacy = format!("{sst_id}_{offset}.blk");
            if let Some(idx) = &self.l2_index {
                idx.invalidate(&rel);
                idx.invalidate(&legacy);
            }
            let _ = tokio::fs::remove_file(dir.join(&rel)).await;
            let _ = tokio::fs::remove_file(dir.join(&legacy)).await;
        }
    }

    pub fn put_decoded(&self, key: BlockCacheKey, sst_id: &str, decoded: Arc<DecodedBlock>, raw_for_l2: Option<Bytes>) {
        self.l1_blocks.insert(key, decoded);
        if let (Some(dir), Some(raw)) = (&self.l2_dir, raw_for_l2) {
            let rel = l2_rel_path(sst_id, key.offset);
            if self.l2_index.as_ref().is_some_and(|idx| idx.contains_key(&rel)) { return; }
            let Ok(permit) = self.l2_write_sem.clone().try_acquire_owned() else { return; };
            let final_path = dir.join(&rel);
            let bucket_dir = final_path.parent().map(Path::to_path_buf);
            let tmp_path = dir.join(format!(
                "{:02x}/.{sst_id}_{}.{}.tmp",
                (fnv1a_64(sst_id.as_bytes()) & 0xFF) as u8,
                key.offset,
                L2_TMP_SEQ.fetch_add(1, Ordering::Relaxed),
            ));
            let idx = self.l2_index.clone();
            let sz: u32 = raw.len().try_into().unwrap_or(u32::MAX);
            tokio::spawn(async move {
                let _permit = permit;
                if let Some(bdir) = bucket_dir { let _ = tokio::fs::create_dir_all(&bdir).await; }
                if tokio::fs::write(&tmp_path, raw.as_ref()).await.is_ok() {
                    if tokio::fs::rename(&tmp_path, &final_path).await.is_ok() {
                        if let Some(i) = idx { i.insert(rel, sz); }
                    } else { let _ = tokio::fs::remove_file(&tmp_path).await; }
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
