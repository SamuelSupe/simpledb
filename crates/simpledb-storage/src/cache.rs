use crate::sstable::{DecodedBlock, SstFooterMeta, decode_data_block};
use bytes::Bytes;
use moka::notification::RemovalCause;
use moka::sync::Cache;
use simpledb_common::fnv1a_64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use tokio::sync::Semaphore;
use ulid::Ulid;
static L2_TMP_SEQ: AtomicU64 = AtomicU64::new(1);
#[inline]
pub fn sst_id_key(id: &str) -> u128 {
    Ulid::from_string(id).map_or_else(
        |_| ((fnv1a_64(id.as_bytes()) as u128) << 64) | (id.len() as u128),
        |u| u.0,
    )
}
#[inline]
fn l2_rel_path(sst_id: &str, offset: u64) -> String {
    format!(
        "{:02x}/{sst_id}_{offset}.blk",
        (fnv1a_64(sst_id.as_bytes()) & 0xFF) as u8
    )
}
fn hydrate_l2_dir(root: &Path, idx: &Cache<String, u32>) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.ends_with(".tmp") {
            let _ = std::fs::remove_file(&path);
        } else if path.is_dir() && name.len() == 2 && u8::from_str_radix(name, 16).is_ok() {
            if let Ok(sub) = std::fs::read_dir(&path) {
                for s in sub.flatten() {
                    let sp = s.path();
                    if let Some(sn) = sp.file_name().and_then(|n| n.to_str()) {
                        if sn.ends_with(".tmp") {
                            let _ = std::fs::remove_file(&sp);
                        } else if sn.ends_with(".blk")
                            && let Ok(m) = s.metadata()
                        {
                            idx.insert(
                                format!("{name}/{sn}"),
                                m.len().try_into().unwrap_or(u32::MAX),
                            );
                        }
                    }
                }
            }
        } else if name.ends_with(".blk")
            && let Ok(m) = entry.metadata()
        {
            idx.insert(name.to_string(), m.len().try_into().unwrap_or(u32::MAX));
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockCacheKey {
    pub sst_id: u128,
    pub offset: u64,
}
#[derive(Debug, Clone, Default)]
pub struct CacheMetricsSnapshot {
    pub block_hits_l1: u64,
    pub block_hits_l2: u64,
    pub block_misses: u64,
    pub meta_hits: u64,
    pub meta_misses: u64,
}
#[derive(Clone)]
enum CachedBlock {
    Encoded(Bytes),
    Decoded(Arc<ResidentBlock>),
}
struct ResidentBlock {
    data: Arc<DecodedBlock>,
    first: OnceLock<Box<[u16]>>,
}
impl ResidentBlock {
    fn new(data: Arc<DecodedBlock>) -> Arc<Self> {
        Arc::new(Self {
            data,
            first: OnceLock::new(),
        })
    }
    fn slots(&self) -> usize {
        let n = self.data.entries.len();
        if (16..=4096).contains(&n) && self.data.approx_bytes <= 512 * 1024 {
            n.next_power_of_two()
        } else {
            0
        }
    }
    fn hint(&self, hash: u64) -> Option<usize> {
        let slots = self.slots();
        if slots == 0 {
            return None;
        }
        let mask = slots - 1;
        let first = self.first.get_or_init(|| {
            let mut f = vec![0u16; slots];
            for (pos, (raw, _)) in self.data.entries.iter().enumerate() {
                if let Ok((key, _)) = simpledb_common::codec::decode_mvcc_key(raw) {
                    let s = crate::bloom::double_hash(key).0 as usize & mask;
                    if f[s] == 0 {
                        f[s] = (pos + 1) as u16;
                    }
                }
            }
            f.into_boxed_slice()
        });
        (first[hash as usize & mask] as usize).checked_sub(1)
    }
}
#[derive(Clone)]
pub struct TieredCache {
    l1_blocks: Cache<BlockCacheKey, CachedBlock>,
    l1_meta: Cache<u128, Arc<SstFooterMeta>>,
    l2_dir: Option<PathBuf>,
    l2_index: Option<Arc<Cache<String, u32>>>,
    l2_write_sem: Arc<Semaphore>,
    counters: Arc<[AtomicU64; 5]>,
}
impl TieredCache {
    pub fn new(block_cache_bytes: u64, local_disk_cache_dir: Option<String>) -> Self {
        let l1_blocks = Cache::builder()
            .max_capacity(block_cache_bytes.max(1024 * 1024))
            .weigher(|_: &BlockCacheKey, v: &CachedBlock| {
                let w = match v {
                    CachedBlock::Encoded(d) => d.len(),
                    CachedBlock::Decoded(b) => b
                        .data
                        .approx_bytes
                        .saturating_add(std::mem::size_of::<ResidentBlock>() + 2 * b.slots()),
                };
                w.try_into().unwrap_or(u32::MAX)
            })
            .build();
        let l2_dir = local_disk_cache_dir.map(PathBuf::from);
        let l2_index = l2_dir.as_ref().map(|dir| {
            let _ = std::fs::create_dir_all(dir);
            let evict_dir = dir.clone();
            let cache_ref: Arc<OnceLock<Weak<Cache<String, u32>>>> = Arc::new(OnceLock::new());
            let (ev_tx, mut ev_rx) = tokio::sync::mpsc::channel::<(String, PathBuf)>(2048);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let r = cache_ref.clone();
                handle.spawn(async move {
                    while let Some((rel, p)) = ev_rx.recv().await {
                        if !r
                            .get()
                            .and_then(Weak::upgrade)
                            .is_some_and(|c| c.contains_key(&rel))
                        {
                            let _ = tokio::fs::remove_file(p).await;
                        }
                    }
                });
            }
            let lr = cache_ref.clone();
            let cache = Arc::new(
                Cache::builder()
                    .max_capacity(
                        block_cache_bytes
                            .saturating_mul(4)
                            .clamp(64 * 1024 * 1024, 512 * 1024 * 1024),
                    )
                    .weigher(|_: &String, &sz: &u32| sz.max(1))
                    .eviction_listener(move |rel: Arc<String>, _, cause| {
                        if matches!(cause, RemovalCause::Replaced) {
                            return;
                        }
                        let p = evict_dir.join(rel.as_str());
                        if ev_tx.try_send((rel.as_ref().clone(), p.clone())).is_err()
                            && !lr
                                .get()
                                .and_then(Weak::upgrade)
                                .is_some_and(|c| c.contains_key(rel.as_str()))
                        {
                            let _ = std::fs::remove_file(p);
                        }
                    })
                    .build(),
            );
            let _ = cache_ref.set(Arc::downgrade(&cache));
            hydrate_l2_dir(dir, &cache);
            cache
        });
        Self {
            l1_blocks,
            l1_meta: Cache::builder().max_capacity(16_384).build(),
            l2_dir,
            l2_index,
            l2_write_sem: Arc::new(Semaphore::new(64)),
            counters: Arc::new(std::array::from_fn(|_| AtomicU64::new(0))),
        }
    }
    #[inline]
    pub fn get_meta(&self, sst_id_num: u128) -> Option<Arc<SstFooterMeta>> {
        match self.l1_meta.get(&sst_id_num) {
            Some(m) => {
                self.counters[3].fetch_add(1, Ordering::Relaxed);
                Some(m)
            }
            None => {
                self.counters[4].fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }
    pub fn put_meta(&self, sst_id_num: u128, meta: Arc<SstFooterMeta>) {
        self.l1_meta.insert(sst_id_num, meta);
    }
    pub(crate) fn put_encoded(&self, key: BlockCacheKey, data: Bytes) {
        self.l1_blocks.insert(key, CachedBlock::Encoded(data));
    }
    pub(crate) async fn retire_sst(&self, id: &str) -> usize {
        let sst_id = sst_id_key(id);
        let Some(footer) = self.l1_meta.remove(&sst_id) else {
            return 0;
        };
        let mut removed = 0;
        for (i, b) in footer.index.iter().enumerate() {
            if i > 0 && i % 128 == 0 {
                tokio::task::yield_now().await;
            }
            removed += usize::from(
                self.l1_blocks
                    .remove(&BlockCacheKey {
                        sst_id,
                        offset: b.offset,
                    })
                    .is_some(),
            );
            // BUG-68: also evict retired SST blocks from L2 disk cache.
            self.evict_l2(id, b.offset).await;
        }
        removed
    }
    pub(crate) fn get_block(
        &self,
        key: BlockCacheKey,
        hash: Option<u64>,
    ) -> Option<(Arc<DecodedBlock>, Option<usize>)> {
        let block = match self.l1_blocks.get(&key)? {
            CachedBlock::Decoded(b) => b,
            CachedBlock::Encoded(data) => {
                let b = ResidentBlock::new(Arc::new(decode_data_block(&data).ok()?));
                self.l1_blocks.insert(key, CachedBlock::Decoded(b.clone()));
                b
            }
        };
        self.counters[0].fetch_add(1, Ordering::Relaxed);
        Some((block.data.clone(), hash.and_then(|h| block.hint(h))))
    }
    pub async fn get_raw_l2(&self, sst_id: &str, offset: u64) -> Option<Bytes> {
        if let Some(dir) = &self.l2_dir {
            for rel in [
                l2_rel_path(sst_id, offset),
                format!("{sst_id}_{offset}.blk"),
            ] {
                if let Some(idx) = &self.l2_index
                    && idx.get(&rel).is_none()
                {
                    continue;
                }
                if let Ok(raw) = tokio::fs::read(dir.join(&rel)).await {
                    self.counters[1].fetch_add(1, Ordering::Relaxed);
                    return Some(Bytes::from(raw));
                }
                if let Some(idx) = &self.l2_index {
                    idx.invalidate(&rel);
                }
            }
        }
        self.counters[2].fetch_add(1, Ordering::Relaxed);
        None
    }
    pub async fn evict_l2(&self, sst_id: &str, offset: u64) {
        if let Some(dir) = &self.l2_dir {
            for rel in [
                l2_rel_path(sst_id, offset),
                format!("{sst_id}_{offset}.blk"),
            ] {
                if let Some(idx) = &self.l2_index {
                    idx.invalidate(&rel);
                }
                let _ = tokio::fs::remove_file(dir.join(&rel)).await;
            }
        }
    }
    pub fn put_decoded(
        &self,
        key: BlockCacheKey,
        sst_id: &str,
        decoded: Arc<DecodedBlock>,
        raw_for_l2: Option<Bytes>,
    ) {
        self.l1_blocks
            .insert(key, CachedBlock::Decoded(ResidentBlock::new(decoded)));
        if let (Some(dir), Some(raw)) = (&self.l2_dir, raw_for_l2) {
            let rel = l2_rel_path(sst_id, key.offset);
            if self
                .l2_index
                .as_ref()
                .is_some_and(|idx| idx.contains_key(&rel))
            {
                return;
            }
            let Ok(permit) = self.l2_write_sem.clone().try_acquire_owned() else {
                return;
            };
            let final_path = dir.join(&rel);
            let (bdir, tmp, idx, sz) = (
                final_path.parent().map(Path::to_path_buf),
                dir.join(format!(
                    "{:02x}/.{sst_id}_{}.{}.tmp",
                    (fnv1a_64(sst_id.as_bytes()) & 0xFF) as u8,
                    key.offset,
                    L2_TMP_SEQ.fetch_add(1, Ordering::Relaxed)
                )),
                self.l2_index.clone(),
                raw.len().try_into().unwrap_or(u32::MAX),
            );
            tokio::spawn(async move {
                let _p = permit;
                if let Some(d) = bdir {
                    let _ = tokio::fs::create_dir_all(&d).await;
                }
                if tokio::fs::write(&tmp, raw.as_ref()).await.is_ok()
                    && tokio::fs::rename(&tmp, &final_path).await.is_ok()
                {
                    if let Some(i) = idx {
                        i.entry(rel).or_insert(sz);
                    }
                } else {
                    let _ = tokio::fs::remove_file(&tmp).await;
                }
            });
        }
    }
    pub fn metrics(&self) -> CacheMetricsSnapshot {
        let c = &self.counters;
        CacheMetricsSnapshot {
            block_hits_l1: c[0].load(Ordering::Relaxed),
            block_hits_l2: c[1].load(Ordering::Relaxed),
            block_misses: c[2].load(Ordering::Relaxed),
            meta_hits: c[3].load(Ordering::Relaxed),
            meta_misses: c[4].load(Ordering::Relaxed),
        }
    }
}
