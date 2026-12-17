use crate::prelude::*;
use crate::sstable::{DecodedBlock as Db, SstFooterMeta as Sfm, decode_data_block};
use dashmap::DashMap;
use moka::sync::Cache;
use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
use simpledb_common::fnv1a_64;
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::hash::Hash;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::{OnceLock, Weak, atomic::AtomicU64};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use ulid::Ulid;
const SLAB_MAGIC: &[u8; 4] = b"SLB1";
const SLAB_SEG_MAGIC: &[u8; 4] = b"SEG1";
const SLAB_SEG_HDR_LEN: u64 = 16;
const SLAB_REC_HDR_LEN: usize = 36;
const SLAB_DEFAULT_SEG_BYTES: u64 = 64 << 20;
const SLAB_MAX_TOTAL_BYTES: u64 = 512 << 30;
const SLAB_AUTO_MAX_BYTES: u64 = 16 << 30;
const SLAB_MIN_TOTAL_BYTES: u64 = 4 << 20;

struct Inflight<K: Eq + Hash + Clone>(DashMap<K, Weak<AsyncMutex<()>>>);
impl<K: Eq + Hash + Clone> Default for Inflight<K> { fn default() -> Self { Self(DashMap::new()) } }
struct InflightRetire<'a, K: Eq + Hash + Clone>(&'a Inflight<K>, K);
impl<K: Eq + Hash + Clone> Drop for InflightRetire<'_, K> { fn drop(&mut self) { self.0.0.remove_if(&self.1, |_, w| w.strong_count() == 0); } }
impl<K: Eq + Hash + Clone> Inflight<K> {
    async fn run<T, F: Future<Output = T>>(&self, key: K, fut: F) -> T {
        let _retire = InflightRetire(self, key.clone()); let gate = {
            let mut slot = self.0.entry(key).or_default();
            slot.upgrade().unwrap_or_else(|| { let g = Arc::new(AsyncMutex::new(())); *slot = Arc::downgrade(&g); g })
        }; let _guard = gate.lock().await; fut.await
    }
}
#[derive(Debug, Clone, Copy)]
struct SlabLoc { seg_idx: u32, seg_gen: u64, offset: u64, payload_len: u32 }
struct SlabSegment { file: Arc<File>, generation: AtomicU64, io_lock: SyncRwLock<()>, keys: SyncMutex<Vec<BlockCacheKey>> }
struct SlabWriterState { active_seg: usize, write_pos: u64, next_seq: u64 }
pub(crate) struct SlabL2Cache {
    seg_size: u64, segments: Vec<SlabSegment>,
    writer: SyncMutex<SlabWriterState>, index: DashMap<BlockCacheKey, SlabLoc>, resident_bytes: AtomicU64,
}

impl SlabL2Cache {
    fn open(dir: PathBuf, total_cap_bytes: u64) -> Option<Arc<Self>> {
        std::fs::create_dir_all(&dir).ok()?; if let Ok(rd) = std::fs::read_dir(&dir) {
            for e in rd.flatten() {
                let p = e.path(); if p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.ends_with(".tmp")) { let _ = std::fs::remove_file(p); }
            }
        }
        let cap = total_cap_bytes.clamp(SLAB_MIN_TOTAL_BYTES, SLAB_MAX_TOTAL_BYTES);
        let seg_size = (cap / 4).clamp(256 << 10, SLAB_DEFAULT_SEG_BYTES); let seg_count = (cap / seg_size).clamp(2, 8192) as usize;
        let mut segments = Vec::with_capacity(seg_count); for idx in 0..seg_count {
            let file = OpenOptions::new().create(true).read(true).write(true).truncate(false).open(dir.join(format!("seg_{idx:04}.cache"))).ok()?;
            segments.push(SlabSegment { file: Arc::new(file), generation: AtomicU64::new(1), io_lock: SyncRwLock::new(()), keys: SyncMutex::new(Vec::new()) });
        }
        let slab = Arc::new(Self {
            seg_size, segments, writer: SyncMutex::new(SlabWriterState { active_seg: 0, write_pos: 0, next_seq: 1 }),
            index: DashMap::new(), resident_bytes: AtomicU64::new(0),
        }); slab.hydrate_existing(); Some(slab)
    }
    fn write_seg_hdr(file: &File, seq: u64) -> bool {
        let mut h = [0u8; 16]; h[0..4].copy_from_slice(SLAB_SEG_MAGIC);
        h[4..12].copy_from_slice(&seq.to_le_bytes()); let crc = crc32fast::hash(&h[4..12]);
        h[12..16].copy_from_slice(&crc.to_le_bytes()); file.set_len(0).is_ok() && file.write_all_at(&h, 0).is_ok()
    }
    fn read_seg_hdr(file: &File) -> Option<u64> {
        let mut h = [0u8; 16]; file.read_exact_at(&mut h, 0).ok()?; if &h[0..4] != SLAB_SEG_MAGIC { return None; }
        let (seq, crc) = (u64::from_le_bytes(h[4..12].try_into().unwrap()), u32::from_le_bytes(h[12..16].try_into().unwrap()));
        (crc32fast::hash(&h[4..12]) == crc && seq > 0).then_some(seq)
    }
    fn hydrate_existing(&self) {
        let (mut hdr, mut best, mut ordered) = ([0u8; SLAB_REC_HDR_LEN], None::<(u64, usize, u64)>, Vec::new());
        for (idx, seg) in self.segments.iter().enumerate() {
            let file_len = seg.file.metadata().map(|m| m.len()).unwrap_or(0).min(self.seg_size);
            if file_len >= SLAB_SEG_HDR_LEN && let Some(seq) = Self::read_seg_hdr(&seg.file) { ordered.push((seq, idx)); }
            else { let _ = seg.file.set_len(0); }
        }
        ordered.sort_by_key(|&(seq, _)| seq); for (seq, idx) in ordered {
            let seg = &self.segments[idx]; let file_len = seg.file.metadata().map(|m| m.len()).unwrap_or(0).min(self.seg_size);
            let mut pos = SLAB_SEG_HDR_LEN; while pos + SLAB_REC_HDR_LEN as u64 <= file_len {
                if seg.file.read_exact_at(&mut hdr, pos).is_err() || &hdr[0..4] != SLAB_MAGIC { break; }
                let (expected_crc, sst_id, blk_off, payload_len) = (
                    u32::from_le_bytes(hdr[4..8].try_into().unwrap()), u128::from_le_bytes(hdr[8..24].try_into().unwrap()),
                    u64::from_le_bytes(hdr[24..32].try_into().unwrap()), u32::from_le_bytes(hdr[32..36].try_into().unwrap()),
                ); let rec_len = SLAB_REC_HDR_LEN as u64 + payload_len as u64;
                if payload_len == 0 || pos + rec_len > file_len || rec_len > self.seg_size { break; }
                let mut payload = vec![0u8; payload_len as usize];
                if seg.file.read_exact_at(&mut payload, pos + SLAB_REC_HDR_LEN as u64).is_err() { break; }
                let mut h = crc32fast::Hasher::new(); h.update(&hdr[8..36]); h.update(&payload); if h.finalize() != expected_crc { break; }
                let loc = SlabLoc { seg_idx: idx as u32, seg_gen: seg.generation.load(ACQ), offset: pos, payload_len };
                let bkey = BlockCacheKey { sst_id, offset: blk_off };
                if let Some(prev) = self.index.insert(bkey, loc) { self.resident_bytes.fetch_sub(prev.payload_len as u64, RLX); }
                seg.keys.lock().push(bkey);
                self.resident_bytes.fetch_add(payload_len as u64, RLX); pos += rec_len;
            }
            if pos < file_len { let _ = seg.file.set_len(pos); }
            best = Some((seq, idx, pos));
        }
        let mut w = self.writer.lock();
        (w.active_seg, w.write_pos, w.next_seq) = best.map_or((0, 0, 1), |(max_seq, seg, pos)| (seg, pos, max_seq.saturating_add(1)));
    }
    fn read_block(&self, key: BlockCacheKey) -> Option<B> {
        let loc = *self.index.get(&key)?; let seg = self.segments.get(loc.seg_idx as usize)?;
        let mut buf = vec![0u8; SLAB_REC_HDR_LEN + loc.payload_len as usize]; let ok = seg.generation.load(ACQ) == loc.seg_gen
            && seg.file.read_exact_at(&mut buf, loc.offset).is_ok() && seg.generation.load(ACQ) == loc.seg_gen
            && &buf[0..4] == SLAB_MAGIC && u128::from_le_bytes(buf[8..24].try_into().unwrap()) == key.sst_id
            && u64::from_le_bytes(buf[24..32].try_into().unwrap()) == key.offset
            && u32::from_le_bytes(buf[32..36].try_into().unwrap()) == loc.payload_len
            && crc32fast::hash(&buf[8..]) == u32::from_le_bytes(buf[4..8].try_into().unwrap());
        if !ok { self.remove_if_matching(key, loc); return None; }
        Some(B::from(buf).slice(SLAB_REC_HDR_LEN..))
    }
    fn append_block(&self, key: BlockCacheKey, payload: &[u8]) {
        if self.index.contains_key(&key) || payload.is_empty() { return; }
        let rec_len = SLAB_REC_HDR_LEN as u64 + payload.len() as u64;
        if SLAB_SEG_HDR_LEN + rec_len > self.seg_size || payload.len() > u32::MAX as usize { return; }
        let mut frame = Vec::with_capacity(rec_len as usize); frame.extend_from_slice(SLAB_MAGIC);
        frame.extend_from_slice(&[0u8; 4]); frame.extend_from_slice(&key.sst_id.to_le_bytes());
        frame.extend_from_slice(&key.offset.to_le_bytes()); frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(payload); let crc = crc32fast::hash(&frame[8..]); frame[4..8].copy_from_slice(&crc.to_le_bytes());
        let (seg_idx, seg_gen, offset, evicted_seg) = {
            let mut w = self.writer.lock(); let mut recycled = None; if w.write_pos == 0 {
                let seg = &self.segments[w.active_seg]; let _wg = seg.io_lock.write();
                let seq = w.next_seq; w.next_seq = w.next_seq.saturating_add(1); if !Self::write_seg_hdr(&seg.file, seq) { return; }
                w.write_pos = SLAB_SEG_HDR_LEN;
            }
            if w.write_pos + rec_len > self.seg_size {
                let next_seg = (w.active_seg + 1) % self.segments.len(); let seg = &self.segments[next_seg];
                let _wg = seg.io_lock.write(); let old_gen = seg.generation.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let old_keys = std::mem::take(&mut *seg.keys.lock());
                let seq = w.next_seq; w.next_seq = w.next_seq.saturating_add(1); if !Self::write_seg_hdr(&seg.file, seq) { return; }
                (w.active_seg, w.write_pos, recycled) = (next_seg, SLAB_SEG_HDR_LEN, Some((next_seg as u32, old_gen, old_keys)));
            }
            let (seg, off) = (&self.segments[w.active_seg], w.write_pos); w.write_pos += rec_len;
            (w.active_seg as u32, seg.generation.load(ACQ), off, recycled)
        }; if let Some((ev_seg, old_gen, old_keys)) = evicted_seg {
            // Phase E2: Evict ONLY the recycled segment's keys in O(segment_keys) instead of
            // global `DashMap::retain` STW across the entire 64 GiB L2 index.
            let mut freed = 0u64;
            for k in old_keys {
                if let Some((_, loc)) = self.index.remove_if(&k, |_, loc| loc.seg_idx == ev_seg && loc.seg_gen <= old_gen) {
                    freed += loc.payload_len as u64;
                }
            }
            if freed > 0 { self.resident_bytes.fetch_sub(freed, RLX); }
        }
        let seg = &self.segments[seg_idx as usize]; let _rg = seg.io_lock.read();
        if seg.generation.load(ACQ) == seg_gen && seg.file.write_all_at(&frame, offset).is_ok() {
            if let Some(prev) = self.index.insert(key, SlabLoc { seg_idx, seg_gen, offset, payload_len: payload.len() as u32 }) { self.resident_bytes.fetch_sub(prev.payload_len as u64, RLX); }
            seg.keys.lock().push(key);
            self.resident_bytes.fetch_add(payload.len() as u64, RLX);
        }
    }
    fn evict(&self, key: BlockCacheKey) { if let Some((_, p)) = self.index.remove(&key) { self.resident_bytes.fetch_sub(p.payload_len as u64, RLX); } }
    fn remove_if_matching(&self, key: BlockCacheKey, e: SlabLoc) {
        if let Some((_, p)) = self.index.remove_if(&key, |_, v| v.seg_idx == e.seg_idx && v.seg_gen == e.seg_gen && v.offset == e.offset) { self.resident_bytes.fetch_sub(p.payload_len as u64, RLX); }
    }
    fn resident_bytes(&self) -> u64 { self.resident_bytes.load(RLX) }
    fn segment_count(&self) -> usize { self.segments.len() }
}
def_fns! { pub fn sst_id_key(id: &str) -> u128 { Ulid::from_string(id).map_or_else(|_| ((fnv1a_64(id.as_bytes()) as u128) << 64) | id.len() as u128, |u| u.0) } }
def_struct! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)] pub struct BlockCacheKey { pub sst_id: u128, pub offset: u64 }
    #[derive(Debug, Clone, Default, serde::Serialize)] pub struct CacheMetricsSnapshot { pub block_hits_l1: u64, pub block_hits_l2: u64, pub block_misses: u64, pub meta_hits: u64, pub meta_misses: u64 }
}
def_enum! { #[derive(Clone)] enum CachedBlock { Encoded(B), Decoded(Arc<ResidentBlock>) } }
struct ResidentBlock(Arc<Db>, OnceLock<Box<[u16]>>);
impl ResidentBlock {
    fn slots(&self) -> usize { let n = self.0.entries.len(); pick!((16..=4096).contains(&n) && self.0.approx_bytes <= 512 << 10 => n.next_power_of_two() ; 0) }
    fn hint(&self, hash: u64) -> Option<usize> {
        let slots = self.slots(); ret_if!(slots == 0, None); let mask = slots - 1; let first = self.1.get_or_init(|| {
            let mut f = vec![0u16; slots]; for (pos, (raw, _)) in self.0.entries.iter().enumerate() {
                if let Ok((key, _)) = simpledb_common::codec::decode_mvcc_key(raw) {
                    let s = crate::bloom::double_hash(key).0 as usize & mask; when!(f[s] == 0 => f[s] = (pos + 1) as u16);
                }
            }
            f.into_boxed_slice()
        }); (first[hash as usize & mask] as usize).checked_sub(1)
    }
}
def_struct! {
    #[derive(Clone)]
    pub struct TieredCache(Cache<BlockCacheKey, CachedBlock>, Cache<u128, Arc<Sfm>>, Option<Arc<SlabL2Cache>>, Arc<Semaphore>, Arc<[AtomicU64; 5]>, Arc<Inflight<BlockCacheKey>>, Arc<Inflight<u128>>);
}
impl TieredCache {
    def_fns! {
        pub fn get_meta(&self, id: u128) -> Option<Arc<Sfm>> { let h = self.1.get(&id); self.4[pick!(h.is_some() => 3 ; 4)].fetch_add(1, RLX); h }
        pub(crate) fn peek_meta(&self, id: u128) -> Option<Arc<Sfm>> { self.1.get(&id) }
        pub fn put_meta(&self, id: u128, meta: Arc<Sfm>) { self.1.insert(id, meta); }
        pub(crate) fn put_encoded(&self, key: BlockCacheKey, data: B) { self.0.insert(key, CachedBlock::Encoded(data)); }
        #[inline] pub(crate) fn has_l1_block(&self, key: BlockCacheKey) -> bool { self.0.contains_key(&key) }
        pub fn l2_resident_bytes(&self) -> u64 { self.2.as_ref().map_or(0, |s| s.resident_bytes()) }
        pub fn l2_segment_count(&self) -> usize { self.2.as_ref().map_or(0, |s| s.segment_count()) }
        pub(crate) fn get_block(&self, k: BlockCacheKey, h: Option<u64>) -> Option<(Arc<Db>, Option<usize>)> {
            let blk = match self.0.get(&k)? {
                CachedBlock::Decoded(b) => b,
                CachedBlock::Encoded(d) => { let b = Arc::new(ResidentBlock(Arc::new(decode_data_block(&d).ok()?), OnceLock::new())); self.0.insert(k, CachedBlock::Decoded(b.clone())); b }
            }; self.4[0].fetch_add(1, RLX); Some((blk.0.clone(), h.and_then(|h| blk.hint(h))))
        }
        pub async fn evict_l2(&self, id: &str, off: u64) { if let Some(s) = &self.2 { s.evict(BlockCacheKey { sst_id: sst_id_key(id), offset: off }); } }
        pub fn metrics(&self) -> CacheMetricsSnapshot { let g = |i: usize| self.4[i].load(RLX); CacheMetricsSnapshot { block_hits_l1: g(0), block_hits_l2: g(1), block_misses: g(2), meta_hits: g(3), meta_misses: g(4) } }
        fn resolve_l2_cap(l1_cap: u64, explicit: u64) -> u64 { if explicit > 0 { explicit.clamp(SLAB_MIN_TOTAL_BYTES, SLAB_MAX_TOTAL_BYTES) } else { l1_cap.saturating_mul(4).clamp(64 << 20, SLAB_AUTO_MAX_BYTES) } }
        fn from_parts(cap_bytes: u64, slab: Option<Arc<SlabL2Cache>>) -> Self {
            let l1 = Cache::builder().max_capacity(cap_bytes.max(1 << 20)).weigher(|_: &BlockCacheKey, v: &CachedBlock| {
                let w = match v { CachedBlock::Encoded(d) => d.len(), CachedBlock::Decoded(b) => b.0.approx_bytes.saturating_add(size_of::<ResidentBlock>() + 2 * b.slots()) };
                w.try_into().unwrap_or(u32::MAX)
            }).build();
            Self(l1, Cache::builder().max_capacity(16_384).build(), slab, Arc::new(Semaphore::new(64)), Arc::new([0; 5].map(AtomicU64::new)), Arc::new(Inflight::default()), Arc::new(Inflight::default()))
        }
        pub fn with_l2_cap(cap_bytes: u64, l2_dir: Option<String>, l2_cap_bytes: u64) -> Self {
            let l2_cap = Self::resolve_l2_cap(cap_bytes, l2_cap_bytes);
            Self::from_parts(cap_bytes, l2_dir.and_then(|d| SlabL2Cache::open(PathBuf::from(d), l2_cap)))
        }
        pub fn new(cap_bytes: u64, l2_dir: Option<String>) -> Self { Self::with_l2_cap(cap_bytes, l2_dir, 0) }
        pub async fn open_async_with_l2_cap(cap_bytes: u64, l2_dir: Option<String>, l2_cap_bytes: u64) -> Self {
            let l2_cap = Self::resolve_l2_cap(cap_bytes, l2_cap_bytes);
            let slab = match l2_dir { Some(d) => tokio::task::spawn_blocking(move || SlabL2Cache::open(PathBuf::from(d), l2_cap)).await.ok().flatten(), None => None };
            Self::from_parts(cap_bytes, slab)
        }
        pub(crate) async fn retire_sst(&self, id: &str) -> usize {
            let sst_id = sst_id_key(id); let f = some_or!(self.1.remove(&sst_id) => return 0);
            let mut rm = 0; for (i, b) in f.index.iter().enumerate() {
                when!(i > 0 && i % 128 == 0 => tokio::task::yield_now().await);
                rm += usize::from(self.0.remove(&BlockCacheKey { sst_id, offset: b.offset }).is_some()); self.evict_l2(id, b.offset).await;
            }
            rm
        }
        pub async fn get_raw_l2(&self, id: &str, off: u64) -> Option<B> {
            if let Some(slab) = self.2.clone() {
                let key = BlockCacheKey { sst_id: sst_id_key(id), offset: off };
                if let Some(raw) = tokio::task::spawn_blocking(move || slab.read_block(key)).await.ok().flatten() { self.4[1].fetch_add(1, RLX); return Some(raw); }
            }
            self.4[2].fetch_add(1, RLX); None
        }
        pub fn put_decoded(&self, key: BlockCacheKey, id: &str, dec: Arc<Db>, raw_l2: Option<B>) {
            self.0.insert(key, CachedBlock::Decoded(Arc::new(ResidentBlock(dec, OnceLock::new())))); self.schedule_l2_write(key, id, raw_l2);
        }
        fn insert_decoded(&self, key: BlockCacheKey, d: Arc<Db>, h: Option<u64>) -> (Arc<Db>, Option<usize>) {
            let rb = Arc::new(ResidentBlock(d.clone(), OnceLock::new())); let hint = h.and_then(|hv| rb.hint(hv));
            self.0.insert(key, CachedBlock::Decoded(rb)); (d, hint)
        }
        fn schedule_l2_write(&self, key: BlockCacheKey, id: &str, raw_l2: Option<B>) {
            let (slab, raw) = some_or!(self.2.clone().zip(raw_l2) => return);
            let l2_key = BlockCacheKey { sst_id: sst_id_key(id), offset: key.offset }; ret_if!(slab.index.contains_key(&l2_key), ());
            let permit = ok_or!(self.3.clone().try_acquire_owned() => return);
            tokio::task::spawn_blocking(move || { let _p = permit; slab.append_block(l2_key, raw.as_ref()); });
        }
    }
    pub(crate) async fn get_or_load_meta<F: Future<Output = R<Arc<Sfm>>>>(&self, id: u128, load: impl FnOnce() -> F) -> R<Arc<Sfm>> {
        when!(let Some(f) = self.1.get(&id) => self.4[3].fetch_add(1, RLX); return Ok(f)); self.6.run(id, async {
            when!(let Some(f) = self.1.get(&id) => self.4[3].fetch_add(1, RLX); return Ok(f)); self.4[4].fetch_add(1, RLX);
            let f = load().await?; self.1.insert(id, f.clone()); Ok(f)
        }).await
    }
    pub(crate) async fn get_or_load_block<F: Future<Output = R<(Arc<Db>, Option<B>)>>>(&self, key: BlockCacheKey, id: &str, h: Option<u64>, load: impl FnOnce() -> F) -> R<(Arc<Db>, Option<usize>)> {
        when!(let Some(hit) = self.get_block(key, h) => return Ok(hit)); self.5.run(key, async {
            when!(let Some(hit) = self.get_block(key, h) => return Ok(hit)); if let Some(raw) = self.get_raw_l2(id, key.offset).await {
                if let Ok(dec) = decode_data_block(&raw) { return Ok(self.insert_decoded(key, Arc::new(dec), h)); }
                self.evict_l2(id, key.offset).await;
            }
            let (d, raw_l2) = load().await?; let out = self.insert_decoded(key, d, h); self.schedule_l2_write(key, id, raw_l2); Ok(out)
        }).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn phase2_slab_l2_cache_ring_eviction_and_restart_hydration() {
        let dir = tempfile::tempdir().unwrap(); let dir_s = dir.path().to_string_lossy().to_string();
        let cache = TieredCache::open_async_with_l2_cap(1 << 20, Some(dir_s.clone()), 4 << 20).await; assert_eq!(cache.l2_segment_count(), 4);
        let (sst, payload_a) = ("01J00000000000000000000001", B::from(vec![0xABu8; 64 << 10]));
        cache.2.as_ref().unwrap().append_block(BlockCacheKey { sst_id: sst_id_key(sst), offset: 0 }, &payload_a);
        assert_eq!(cache.get_raw_l2(sst, 0).await.unwrap(), payload_a); drop(cache);
        let reopened = TieredCache::open_async_with_l2_cap(1 << 20, Some(dir_s.clone()), 4 << 20).await;
        assert_eq!(reopened.get_raw_l2(sst, 0).await.unwrap(), payload_a); let (slab, big) = (reopened.2.as_ref().unwrap(), vec![0xCDu8; 256 << 10]);
        for i in 1..=20u64 { slab.append_block(BlockCacheKey { sst_id: sst_id_key(sst), offset: i * 1024 }, &big); }
        assert_eq!(reopened.get_raw_l2(sst, 20 * 1024).await.unwrap().len(), big.len());
        assert!(reopened.l2_resident_bytes() <= 4 << 20 && reopened.get_raw_l2(sst, 0).await.is_none()); drop(reopened);
        let reopened2 = TieredCache::open_async_with_l2_cap(1 << 20, Some(dir_s), 4 << 20).await;
        reopened2.2.as_ref().unwrap().append_block(BlockCacheKey { sst_id: sst_id_key(sst), offset: 21 * 1024 }, &big);
        assert!(reopened2.get_raw_l2(sst, 20 * 1024).await.is_some(), "newest block in wrapped segment was wiped after restart!");
        let entries: Vec<String> = std::fs::read_dir(dir.path()).unwrap().flatten().filter_map(|e| e.file_name().into_string().ok()).collect();
        assert!(entries.iter().all(|n| n.starts_with("seg_") && n.ends_with(".cache")));
    }
}
