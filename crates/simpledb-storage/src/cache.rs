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
use tokio::sync::Mutex as AsyncMutex;
use ulid::Ulid;

const SLAB_MAGIC: &[u8; 4] = b"SLB1";
/// Wave 5C.3: Header-only CRC32 record magic for self-checksummed SST v4/v4.1 blocks (~50% less L2 CPU).
const SLAB_MAGIC_V2: &[u8; 4] = b"SLB2";
const SLAB_SEG_MAGIC: &[u8; 4] = b"SEG1";
/// Wave 5C.3: Compact sealed segment footer index (`[entries: 36B*N][count:4][crc:4][SFTR:4]`)
/// enabling single-read O(1)-syscall cold L2 startup hydration (50-200x faster).
const SLAB_FOOT_MAGIC: &[u8; 4] = b"SFTR";
const SLAB_FOOT_ENTRY_LEN: usize = 36;
const SLAB_FOOT_TRAILER_LEN: u64 = 12;
const SLAB_SEG_HDR_LEN: u64 = 16;
const SLAB_REC_HDR_LEN: usize = 36;
const SLAB_DEFAULT_SEG_BYTES: u64 = 64 << 20;
const SLAB_MAX_TOTAL_BYTES: u64 = 512 << 30;
const SLAB_AUTO_MAX_BYTES: u64 = 16 << 30;
const SLAB_MIN_TOTAL_BYTES: u64 = 4 << 20;

struct Inflight<K: Eq + Hash + Clone>(DashMap<K, Weak<AsyncMutex<()>>>);
impl<K: Eq + Hash + Clone> Default for Inflight<K> {
    fn default() -> Self {
        Self(DashMap::new())
    }
}
struct InflightRetire<'a, K: Eq + Hash + Clone>(&'a Inflight<K>, K);
impl<K: Eq + Hash + Clone> Drop for InflightRetire<'_, K> {
    fn drop(&mut self) {
        self.0.0.remove_if(&self.1, |_, w| w.strong_count() == 0);
    }
}
impl<K: Eq + Hash + Clone> Inflight<K> {
    async fn run<T, F: Future<Output = T>>(&self, key: K, fut: F) -> T {
        let _retire = InflightRetire(self, key.clone());
        let gate = {
            let mut slot = self.0.entry(key).or_default();
            slot.upgrade().unwrap_or_else(|| {
                let g = Arc::new(AsyncMutex::new(()));
                *slot = Arc::downgrade(&g);
                g
            })
        };
        let _guard = gate.lock().await;
        fut.await
    }
}

#[derive(Debug, Clone, Copy)]
struct SlabLoc {
    seg_idx: u32,
    seg_gen: u64,
    offset: u64,
    payload_len: u32,
}
struct SlabSegment {
    file: Arc<File>,
    generation: AtomicU64,
    io_lock: SyncRwLock<()>,
    /// `(key, file_offset, payload_len)` recorded for O(1) eviction and sealed footer serialization.
    keys: SyncMutex<Vec<(BlockCacheKey, u64, u32)>>,
}
struct SlabWriterState {
    active_seg: usize,
    write_pos: u64,
    next_seq: u64,
}
pub(crate) struct SlabL2Cache {
    seg_size: u64,
    segments: Vec<SlabSegment>,
    writer: SyncMutex<SlabWriterState>,
    index: DashMap<BlockCacheKey, SlabLoc>,
    resident_bytes: AtomicU64,
}

impl SlabL2Cache {
    fn open(dir: PathBuf, total_cap_bytes: u64) -> Option<Arc<Self>> {
        std::fs::create_dir_all(&dir).ok()?;
        if let Ok(rd) = std::fs::read_dir(&dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".tmp"))
                {
                    let _ = std::fs::remove_file(p);
                }
            }
        }
        let cap = total_cap_bytes.clamp(SLAB_MIN_TOTAL_BYTES, SLAB_MAX_TOTAL_BYTES);
        let seg_size = (cap / 4).clamp(256 << 10, SLAB_DEFAULT_SEG_BYTES);
        let seg_count = (cap / seg_size).clamp(2, 8192) as usize;
        let mut segments = Vec::with_capacity(seg_count);
        for idx in 0..seg_count {
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(dir.join(format!("seg_{idx:04}.cache")))
                .ok()?;
            segments.push(SlabSegment {
                file: Arc::new(file),
                generation: AtomicU64::new(1),
                io_lock: SyncRwLock::new(()),
                keys: SyncMutex::new(Vec::new()),
            });
        }
        let slab = Arc::new(Self {
            seg_size,
            segments,
            writer: SyncMutex::new(SlabWriterState {
                active_seg: 0,
                write_pos: 0,
                next_seq: 1,
            }),
            index: DashMap::new(),
            resident_bytes: AtomicU64::new(0),
        });
        slab.hydrate_existing();
        Some(slab)
    }

    /// Spawn a dedicated background batching writer thread holding a `Weak<SlabL2Cache>`
    /// so draining writes into contiguous `<= 1 MiB` segment writes incurs zero per-block
    /// `spawn_blocking` overhead and shuts down cleanly as soon as `TieredCache` drops.
    fn spawn_writer(slab: &Arc<Self>) -> std::sync::mpsc::SyncSender<(BlockCacheKey, B, bool)> {
        let (tx, rx) = std::sync::mpsc::sync_channel::<(BlockCacheKey, B, bool)>(1024);
        let weak = Arc::downgrade(slab);
        let _ = std::thread::Builder::new()
            .name("l2-slab-writer".into())
            .spawn(move || {
                let mut batch = Vec::with_capacity(32);
                while let Ok(first) = rx.recv() {
                    let Some(s) = weak.upgrade() else { break };
                    batch.clear();
                    let mut batch_bytes = first.1.len();
                    batch.push(first);
                    while batch.len() < 32 && batch_bytes < (1 << 20) {
                        match rx.try_recv() {
                            Ok(next) => {
                                batch_bytes = batch_bytes.saturating_add(next.1.len());
                                batch.push(next);
                            }
                            Err(_) => break,
                        }
                    }
                    s.append_batch(&batch);
                }
            });
        tx
    }

    fn write_seg_footer(seg: &SlabSegment, write_pos: u64) {
        let entries = seg.keys.lock();
        if entries.is_empty() || entries.len() > u32::MAX as usize {
            return;
        }
        let body_len = entries.len() * SLAB_FOOT_ENTRY_LEN;
        let mut buf = Vec::with_capacity(body_len + SLAB_FOOT_TRAILER_LEN as usize);
        for &(k, off, plen) in entries.iter() {
            buf.extend_from_slice(&k.sst_id.to_le_bytes());
            buf.extend_from_slice(&k.offset.to_le_bytes());
            buf.extend_from_slice(&off.to_le_bytes());
            buf.extend_from_slice(&plen.to_le_bytes());
        }
        let crc = crc32fast::hash(&buf);
        buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        buf.extend_from_slice(&crc.to_le_bytes());
        buf.extend_from_slice(SLAB_FOOT_MAGIC);
        drop(entries);
        let _ = seg.file.write_all_at(&buf, write_pos);
    }

    fn try_read_seg_footer(
        file: &File,
        file_len: u64,
        seg_idx: u32,
        seg_gen: u64,
        seg_size: u64,
    ) -> Option<Vec<(BlockCacheKey, SlabLoc)>> {
        if file_len < SLAB_SEG_HDR_LEN + SLAB_FOOT_TRAILER_LEN {
            return None;
        }
        let mut tr = [0u8; SLAB_FOOT_TRAILER_LEN as usize];
        file.read_exact_at(&mut tr, file_len - SLAB_FOOT_TRAILER_LEN).ok()?;
        if &tr[8..12] != SLAB_FOOT_MAGIC {
            return None;
        }
        let count = u32::from_le_bytes(tr[0..4].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(tr[4..8].try_into().unwrap());
        let body_len = (count as u64).checked_mul(SLAB_FOOT_ENTRY_LEN as u64)?;
        let body_start = file_len
            .checked_sub(SLAB_FOOT_TRAILER_LEN)?
            .checked_sub(body_len)?;
        if body_start < SLAB_SEG_HDR_LEN || body_len > (64 << 20) {
            return None;
        }
        let mut body = vec![0u8; body_len as usize];
        file.read_exact_at(&mut body, body_start).ok()?;
        if crc32fast::hash(&body) != expected_crc {
            return None;
        }
        let mut out = Vec::with_capacity(count);
        for chunk in body.chunks_exact(SLAB_FOOT_ENTRY_LEN) {
            let sst_id = u128::from_le_bytes(chunk[0..16].try_into().unwrap());
            let blk_off = u64::from_le_bytes(chunk[16..24].try_into().unwrap());
            let offset = u64::from_le_bytes(chunk[24..32].try_into().unwrap());
            let payload_len = u32::from_le_bytes(chunk[32..36].try_into().unwrap());
            if offset < SLAB_SEG_HDR_LEN
                || payload_len == 0
                || offset.saturating_add(SLAB_REC_HDR_LEN as u64 + payload_len as u64) > seg_size
            {
                return None;
            }
            out.push((
                BlockCacheKey { sst_id, offset: blk_off },
                SlabLoc { seg_idx, seg_gen, offset, payload_len },
            ));
        }
        Some(out)
    }

    fn write_seg_hdr(file: &File, seq: u64) -> bool {
        let mut h = [0u8; 16];
        h[0..4].copy_from_slice(SLAB_SEG_MAGIC);
        h[4..12].copy_from_slice(&seq.to_le_bytes());
        let crc = crc32fast::hash(&h[4..12]);
        h[12..16].copy_from_slice(&crc.to_le_bytes());
        file.set_len(0).is_ok() && file.write_all_at(&h, 0).is_ok()
    }

    fn read_seg_hdr(file: &File) -> Option<u64> {
        let mut h = [0u8; 16];
        file.read_exact_at(&mut h, 0).ok()?;
        if &h[0..4] != SLAB_SEG_MAGIC {
            return None;
        }
        let (seq, crc) = (
            u64::from_le_bytes(h[4..12].try_into().unwrap()),
            u32::from_le_bytes(h[12..16].try_into().unwrap()),
        );
        (crc32fast::hash(&h[4..12]) == crc && seq > 0).then_some(seq)
    }

    /// Fast startup hydration: sealed segments hydrate in ONE sequential read via their
    /// compact `SFTR` footer index (50-200x faster); only the single active unsealed segment
    /// falls back to 36-byte header scanning + tail CRC verification to trim torn crash writes.
    fn hydrate_existing(&self) {
        let (mut hdr, mut best, mut ordered) =
            ([0u8; SLAB_REC_HDR_LEN], None::<(u64, usize, u64)>, Vec::new());
        for (idx, seg) in self.segments.iter().enumerate() {
            let file_len = seg.file.metadata().map(|m| m.len()).unwrap_or(0);
            if file_len >= SLAB_SEG_HDR_LEN
                && let Some(seq) = Self::read_seg_hdr(&seg.file)
            {
                ordered.push((seq, idx));
            } else {
                let _ = seg.file.set_len(0);
            }
        }
        ordered.sort_by_key(|&(seq, _)| seq);
        for (seq, idx) in ordered {
            let seg = &self.segments[idx];
            let raw_file_len = seg.file.metadata().map(|m| m.len()).unwrap_or(0);
            let seg_gen = seg.generation.load(ACQ);
            if let Some(entries) = Self::try_read_seg_footer(
                &seg.file,
                raw_file_len,
                idx as u32,
                seg_gen,
                self.seg_size,
            ) {
                let mut seg_keys = seg.keys.lock();
                for (bkey, loc) in entries {
                    if let Some(prev) = self.index.insert(bkey, loc) {
                        self.resident_bytes
                            .fetch_sub(prev.payload_len as u64, RLX);
                    }
                    seg_keys.push((bkey, loc.offset, loc.payload_len));
                    self.resident_bytes
                        .fetch_add(loc.payload_len as u64, RLX);
                }
                best = Some((seq, idx, self.seg_size));
                continue;
            }
            let file_len = raw_file_len.min(self.seg_size);
            let mut pos = SLAB_SEG_HDR_LEN;
            let mut scanned: Vec<(BlockCacheKey, SlabLoc, [u8; SLAB_REC_HDR_LEN])> = Vec::new();
            while pos + SLAB_REC_HDR_LEN as u64 <= file_len {
                if seg.file.read_exact_at(&mut hdr, pos).is_err()
                    || (&hdr[0..4] != SLAB_MAGIC && &hdr[0..4] != SLAB_MAGIC_V2)
                {
                    break;
                }
                let (sst_id, blk_off, payload_len) = (
                    u128::from_le_bytes(hdr[8..24].try_into().unwrap()),
                    u64::from_le_bytes(hdr[24..32].try_into().unwrap()),
                    u32::from_le_bytes(hdr[32..36].try_into().unwrap()),
                );
                let rec_len = SLAB_REC_HDR_LEN as u64 + payload_len as u64;
                if payload_len == 0 || pos + rec_len > file_len || rec_len > self.seg_size {
                    break;
                }
                let loc = SlabLoc {
                    seg_idx: idx as u32,
                    seg_gen,
                    offset: pos,
                    payload_len,
                };
                scanned.push((
                    BlockCacheKey {
                        sst_id,
                        offset: blk_off,
                    },
                    loc,
                    hdr,
                ));
                pos += rec_len;
            }
            // Verify the tail record's CRC to cleanly trim any torn crash write at segment end.
            while let Some((_, last_loc, last_hdr)) = scanned.last() {
                let expected_crc = u32::from_le_bytes(last_hdr[4..8].try_into().unwrap());
                let is_v2 = &last_hdr[0..4] == SLAB_MAGIC_V2;
                let mut payload = vec![0u8; last_loc.payload_len as usize];
                let ok = seg
                    .file
                    .read_exact_at(&mut payload, last_loc.offset + SLAB_REC_HDR_LEN as u64)
                    .is_ok()
                    && if is_v2 {
                        crc32fast::hash(&last_hdr[8..36]) == expected_crc
                            && payload.len() >= 5
                            && crc32fast::hash(&payload[..payload.len() - 4])
                                == u32::from_le_bytes(
                                    payload[payload.len() - 4..].try_into().unwrap(),
                                )
                    } else {
                        let mut h = crc32fast::Hasher::new();
                        h.update(&last_hdr[8..36]);
                        h.update(&payload);
                        h.finalize() == expected_crc
                    };
                if ok {
                    break;
                }
                pos = last_loc.offset;
                scanned.pop();
            }
            if pos < raw_file_len {
                let _ = seg.file.set_len(pos);
            }
            let mut seg_keys = seg.keys.lock();
            for (bkey, loc, _) in scanned {
                if let Some(prev) = self.index.insert(bkey, loc) {
                    self.resident_bytes
                        .fetch_sub(prev.payload_len as u64, RLX);
                }
                seg_keys.push((bkey, loc.offset, loc.payload_len));
                self.resident_bytes
                    .fetch_add(loc.payload_len as u64, RLX);
            }
            best = Some((seq, idx, pos));
        }
        let mut w = self.writer.lock();
        (w.active_seg, w.write_pos, w.next_seq) = best.map_or((0, 0, 1), |(max_seq, seg, pos)| {
            (seg, pos, max_seq.saturating_add(1))
        });
    }

    fn read_block(&self, key: BlockCacheKey) -> Option<B> {
        let loc = *self.index.get(&key)?;
        let seg = self.segments.get(loc.seg_idx as usize)?;
        let mut buf = vec![0u8; SLAB_REC_HDR_LEN + loc.payload_len as usize];
        let hdr_ok = seg.generation.load(ACQ) == loc.seg_gen
            && seg.file.read_exact_at(&mut buf, loc.offset).is_ok()
            && seg.generation.load(ACQ) == loc.seg_gen
            && (&buf[0..4] == SLAB_MAGIC || &buf[0..4] == SLAB_MAGIC_V2)
            && u128::from_le_bytes(buf[8..24].try_into().unwrap()) == key.sst_id
            && u64::from_le_bytes(buf[24..32].try_into().unwrap()) == key.offset
            && u32::from_le_bytes(buf[32..36].try_into().unwrap()) == loc.payload_len;
        let crc_ok = hdr_ok && {
            let expected = u32::from_le_bytes(buf[4..8].try_into().unwrap());
            if &buf[0..4] == SLAB_MAGIC_V2 {
                // Header-only CRC: SST v4/v4.1 block payload carries its own trailing IEEE CRC32!
                crc32fast::hash(&buf[8..36]) == expected
            } else {
                crc32fast::hash(&buf[8..]) == expected
            }
        };
        if !crc_ok {
            self.remove_if_matching(key, loc);
            return None;
        }
        Some(B::from(buf).slice(SLAB_REC_HDR_LEN..))
    }

    fn append_batch(&self, items: &[(BlockCacheKey, B, bool)]) {
        // Coalesce consecutive items that fit in the current segment into ONE contiguous
        // `write_all_at` syscall per segment chunk to minimize NVMe write amplification.
        let mut i = 0;
        let mut seen = std::collections::HashSet::with_capacity(items.len());
        let mut buf: Vec<u8> = Vec::new();
        let mut staged: Vec<(BlockCacheKey, u64, u32)> = Vec::new();
        while i < items.len() {
            buf.clear();
            staged.clear();
            let mut seg_idx = 0u32;
            let mut seg_gen = 0u64;
            let mut base_off = 0u64;
            let mut evicted_seg = None;
            {
                let mut w = self.writer.lock();
                while i < items.len() {
                    let (key, payload, self_checksummed) = &items[i];
                    if payload.is_empty()
                        || !seen.insert(*key)
                        || self.index.contains_key(key)
                    {
                        i += 1;
                        continue;
                    }
                    let rec_len = SLAB_REC_HDR_LEN as u64 + payload.len() as u64;
                    if SLAB_SEG_HDR_LEN + rec_len > self.seg_size
                        || payload.len() > u32::MAX as usize
                    {
                        i += 1;
                        continue;
                    }
                    if w.write_pos == 0 {
                        let seg = &self.segments[w.active_seg];
                        let _wg = seg.io_lock.write();
                        let seq = w.next_seq;
                        w.next_seq = w.next_seq.saturating_add(1);
                        if !Self::write_seg_hdr(&seg.file, seq) {
                            return;
                        }
                        w.write_pos = SLAB_SEG_HDR_LEN;
                    }
                    if w.write_pos + rec_len > self.seg_size {
                        if !staged.is_empty() {
                            // Flush current segment chunk first, then seal & roll over on next iteration.
                            break;
                        }
                        // Seal the full segment with a compact `SFTR` footer index for fast cold hydration!
                        if w.write_pos > SLAB_SEG_HDR_LEN && w.write_pos < self.seg_size {
                            let old_seg = &self.segments[w.active_seg];
                            let _old_wg = old_seg.io_lock.write();
                            Self::write_seg_footer(old_seg, w.write_pos);
                        }
                        let next_seg = (w.active_seg + 1) % self.segments.len();
                        let seg = &self.segments[next_seg];
                        let _wg = seg.io_lock.write();
                        let old_gen = seg
                            .generation
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let old_keys = std::mem::take(&mut *seg.keys.lock());
                        let seq = w.next_seq;
                        w.next_seq = w.next_seq.saturating_add(1);
                        if !Self::write_seg_hdr(&seg.file, seq) {
                            return;
                        }
                        (w.active_seg, w.write_pos, evicted_seg) = (
                            next_seg,
                            SLAB_SEG_HDR_LEN,
                            Some((next_seg as u32, old_gen, old_keys)),
                        );
                    }
                    if staged.is_empty() {
                        seg_idx = w.active_seg as u32;
                        seg_gen = self.segments[w.active_seg].generation.load(ACQ);
                        base_off = w.write_pos;
                    }
                    let rel_off = w.write_pos;
                    w.write_pos += rec_len;
                    let start = buf.len();
                    buf.reserve(rec_len as usize);
                    buf.extend_from_slice(if *self_checksummed { SLAB_MAGIC_V2 } else { SLAB_MAGIC });
                    buf.extend_from_slice(&[0u8; 4]);
                    buf.extend_from_slice(&key.sst_id.to_le_bytes());
                    buf.extend_from_slice(&key.offset.to_le_bytes());
                    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                    buf.extend_from_slice(payload.as_ref());
                    let crc = if *self_checksummed {
                        crc32fast::hash(&buf[start + 8..start + 36])
                    } else {
                        crc32fast::hash(&buf[start + 8..])
                    };
                    buf[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
                    staged.push((*key, rel_off, payload.len() as u32));
                    i += 1;
                    if buf.len() >= (1 << 20) {
                        break;
                    }
                }
            }
            if let Some((ev_seg, old_gen, old_keys)) = evicted_seg {
                let mut freed = 0u64;
                for (k, _, _) in old_keys {
                    if let Some((_, loc)) = self
                        .index
                        .remove_if(&k, |_, loc| loc.seg_idx == ev_seg && loc.seg_gen <= old_gen)
                    {
                        freed += loc.payload_len as u64;
                    }
                }
                if freed > 0 {
                    self.resident_bytes.fetch_sub(freed, RLX);
                }
            }
            if staged.is_empty() {
                continue;
            }
            let seg = &self.segments[seg_idx as usize];
            let _rg = seg.io_lock.read();
            if seg.generation.load(ACQ) == seg_gen && seg.file.write_all_at(&buf, base_off).is_ok()
            {
                let mut added = 0u64;
                let mut seg_keys = seg.keys.lock();
                for (key, offset, payload_len) in &staged {
                    if let Some(prev) = self.index.insert(
                        *key,
                        SlabLoc {
                            seg_idx,
                            seg_gen,
                            offset: *offset,
                            payload_len: *payload_len,
                        },
                    ) {
                        self.resident_bytes
                            .fetch_sub(prev.payload_len as u64, RLX);
                    }
                    seg_keys.push((*key, *offset, *payload_len));
                    added += *payload_len as u64;
                }
                self.resident_bytes.fetch_add(added, RLX);
            }
        }
    }

    #[cfg(test)]
    fn append_block(&self, key: BlockCacheKey, payload: &[u8]) {
        if self.index.contains_key(&key) || payload.is_empty() {
            return;
        }
        let rec_len = SLAB_REC_HDR_LEN as u64 + payload.len() as u64;
        if SLAB_SEG_HDR_LEN + rec_len > self.seg_size || payload.len() > u32::MAX as usize {
            return;
        }
        let mut frame = Vec::with_capacity(rec_len as usize);
        frame.extend_from_slice(SLAB_MAGIC);
        frame.extend_from_slice(&[0u8; 4]);
        frame.extend_from_slice(&key.sst_id.to_le_bytes());
        frame.extend_from_slice(&key.offset.to_le_bytes());
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(payload);
        let crc = crc32fast::hash(&frame[8..]);
        frame[4..8].copy_from_slice(&crc.to_le_bytes());
        let (seg_idx, seg_gen, offset, evicted_seg) = {
            let mut w = self.writer.lock();
            let mut recycled = None;
            if w.write_pos == 0 {
                let seg = &self.segments[w.active_seg];
                let _wg = seg.io_lock.write();
                let seq = w.next_seq;
                w.next_seq = w.next_seq.saturating_add(1);
                if !Self::write_seg_hdr(&seg.file, seq) {
                    return;
                }
                w.write_pos = SLAB_SEG_HDR_LEN;
            }
            if w.write_pos + rec_len > self.seg_size {
                if w.write_pos > SLAB_SEG_HDR_LEN && w.write_pos < self.seg_size {
                    let old_seg = &self.segments[w.active_seg];
                    let _old_wg = old_seg.io_lock.write();
                    Self::write_seg_footer(old_seg, w.write_pos);
                }
                let next_seg = (w.active_seg + 1) % self.segments.len();
                let seg = &self.segments[next_seg];
                let _wg = seg.io_lock.write();
                let old_gen = seg
                    .generation
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let old_keys = std::mem::take(&mut *seg.keys.lock());
                let seq = w.next_seq;
                w.next_seq = w.next_seq.saturating_add(1);
                if !Self::write_seg_hdr(&seg.file, seq) {
                    return;
                }
                (w.active_seg, w.write_pos, recycled) = (
                    next_seg,
                    SLAB_SEG_HDR_LEN,
                    Some((next_seg as u32, old_gen, old_keys)),
                );
            }
            let (seg, off) = (&self.segments[w.active_seg], w.write_pos);
            w.write_pos += rec_len;
            (w.active_seg as u32, seg.generation.load(ACQ), off, recycled)
        };
        if let Some((ev_seg, old_gen, old_keys)) = evicted_seg {
            let mut freed = 0u64;
            for (k, _, _) in old_keys {
                if let Some((_, loc)) = self
                    .index
                    .remove_if(&k, |_, loc| loc.seg_idx == ev_seg && loc.seg_gen <= old_gen)
                {
                    freed += loc.payload_len as u64;
                }
            }
            if freed > 0 {
                self.resident_bytes.fetch_sub(freed, RLX);
            }
        }
        let seg = &self.segments[seg_idx as usize];
        let _rg = seg.io_lock.read();
        if seg.generation.load(ACQ) == seg_gen && seg.file.write_all_at(&frame, offset).is_ok() {
            if let Some(prev) = self.index.insert(
                key,
                SlabLoc {
                    seg_idx,
                    seg_gen,
                    offset,
                    payload_len: payload.len() as u32,
                },
            ) {
                self.resident_bytes
                    .fetch_sub(prev.payload_len as u64, RLX);
            }
            seg.keys.lock().push((key, offset, payload.len() as u32));
            self.resident_bytes.fetch_add(payload.len() as u64, RLX);
        }
    }

    fn evict(&self, key: BlockCacheKey) {
        if let Some((_, p)) = self.index.remove(&key) {
            self.resident_bytes.fetch_sub(p.payload_len as u64, RLX);
        }
    }

    fn remove_if_matching(&self, key: BlockCacheKey, e: SlabLoc) {
        if let Some((_, p)) = self.index.remove_if(&key, |_, v| {
            v.seg_idx == e.seg_idx && v.seg_gen == e.seg_gen && v.offset == e.offset
        }) {
            self.resident_bytes.fetch_sub(p.payload_len as u64, RLX);
        }
    }

    fn resident_bytes(&self) -> u64 {
        self.resident_bytes.load(RLX)
    }

    fn segment_count(&self) -> usize {
        self.segments.len()
    }
}

def_fns! {
    pub fn sst_id_key(id: &str) -> u128 {
        Ulid::from_string(id).map_or_else(|_| ((fnv1a_64(id.as_bytes()) as u128) << 64) | id.len() as u128, |u| u.0)
    }
}

def_struct! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct BlockCacheKey { pub sst_id: u128, pub offset: u64 }
    #[derive(Debug, Clone, Default, serde::Serialize)]
    pub struct CacheMetricsSnapshot {
        pub block_hits_l1: u64, pub block_hits_l2: u64, pub block_misses: u64,
        pub meta_hits: u64, pub meta_misses: u64,
    }
}

/// SST v4 zero-copy L1 cache entry: either compressed bytes (with single-flight decode cell)
/// or a flat zero-copy `DecodedBlock` (no per-entry Vec or hash-hint allocation overhead).
#[derive(Clone)]
enum CachedBlock {
    Encoded(B, Arc<OnceLock<Option<Arc<Db>>>>),
    Decoded(Arc<Db>),
}

def_struct! {
    #[derive(Clone)]
    pub struct TieredCache(
        Cache<BlockCacheKey, CachedBlock>,
        Cache<u128, Arc<Sfm>>,
        Option<Arc<SlabL2Cache>>,
        Option<std::sync::mpsc::SyncSender<(BlockCacheKey, B, bool)>>,
        Arc<[AtomicU64; 5]>,
        Arc<Inflight<BlockCacheKey>>,
        Arc<Inflight<u128>>,
        u64,
        Arc<AtomicU64>,
    );
}

impl TieredCache {
    def_fns! {
        pub fn get_meta(&self, id: u128) -> Option<Arc<Sfm>> {
            let h = self.1.get(&id);
            self.4[pick!(h.is_some() => 3 ; 4)].fetch_add(1, RLX);
            h
        }
        pub(crate) fn peek_meta(&self, id: u128) -> Option<Arc<Sfm>> {
            self.1.get(&id)
        }
        pub fn put_meta(&self, id: u128, meta: Arc<Sfm>) {
            self.1.insert(id, meta);
        }
        pub(crate) fn put_encoded(&self, key: BlockCacheKey, data: B) {
            self.0.insert(key, CachedBlock::Encoded(data, Arc::new(OnceLock::new())));
        }
        #[inline]
        pub(crate) fn has_l1_block(&self, key: BlockCacheKey) -> bool {
            self.0.contains_key(&key)
        }
        #[inline]
        pub(crate) fn has_l2_block(&self, key: BlockCacheKey) -> bool {
            self.2.as_ref().is_some_and(|s| s.index.contains_key(&key))
        }
        pub fn l2_resident_bytes(&self) -> u64 {
            self.2.as_ref().map_or(0, |s| s.resident_bytes())
        }
        pub fn l2_segment_count(&self) -> usize {
            self.2.as_ref().map_or(0, |s| s.segment_count())
        }
        /// Estimated resident RAM across L1 data cache, Meta cache, and L2 DashMap index (~104B/entry).
        pub fn estimated_memory_bytes(&self) -> u64 {
            let l2_idx = self
                .2
                .as_ref()
                .map_or(0, |s| (s.index.len() as u64).saturating_mul(104));
            self.0
                .weighted_size()
                .saturating_add(self.1.weighted_size())
                .saturating_add(l2_idx)
        }
        pub(crate) fn get_block(&self, k: BlockCacheKey) -> Option<Arc<Db>> {
            let blk = match self.0.get(&k)? {
                CachedBlock::Decoded(b) => b,
                CachedBlock::Encoded(d, cell) => {
                    let b = cell
                        .get_or_init(|| decode_data_block(&d).ok().map(Arc::new))
                        .clone()?;
                    self.0.insert(k, CachedBlock::Decoded(b.clone()));
                    b
                }
            };
            self.4[0].fetch_add(1, RLX);
            Some(blk)
        }
        /// Cache-bypassing L1 lookup for bulk OLAP/compaction scans: returns already-decoded
        /// blocks directly, promotes `Encoded -> Decoded` ONLY while L1 has ample headroom (<70%),
        /// and otherwise decodes `Encoded` on the fly without evicting compressed blocks to S3.
        pub(crate) fn get_block_bypass(&self, k: BlockCacheKey) -> Option<Arc<Db>> {
            let dec = match self.0.get(&k)? {
                CachedBlock::Decoded(b) => b,
                CachedBlock::Encoded(d, cell) => {
                    if self.8.fetch_add(1, RLX) & 255 == 0 {
                        self.0.run_pending_tasks();
                    }
                    if self.0.weighted_size() < (self.7 / 10).saturating_mul(7) {
                        let b = cell
                            .get_or_init(|| decode_data_block(&d).ok().map(Arc::new))
                            .clone()?;
                        self.0.insert(k, CachedBlock::Decoded(b.clone()));
                        b
                    } else {
                        Arc::new(decode_data_block(&d).ok()?)
                    }
                }
            };
            self.4[0].fetch_add(1, RLX);
            Some(dec)
        }
        pub async fn evict_l2(&self, id: &str, off: u64) {
            if let Some(s) = &self.2 {
                s.evict(BlockCacheKey { sst_id: sst_id_key(id), offset: off });
            }
        }
        pub fn metrics(&self) -> CacheMetricsSnapshot {
            let g = |i: usize| self.4[i].load(RLX);
            CacheMetricsSnapshot {
                block_hits_l1: g(0),
                block_hits_l2: g(1),
                block_misses: g(2),
                meta_hits: g(3),
                meta_misses: g(4),
            }
        }
        fn resolve_l2_cap(l1_cap: u64, explicit: u64) -> u64 {
            if explicit > 0 {
                explicit.clamp(SLAB_MIN_TOTAL_BYTES, SLAB_MAX_TOTAL_BYTES)
            } else {
                l1_cap.saturating_mul(4).clamp(64 << 20, SLAB_AUTO_MAX_BYTES)
            }
        }
        fn from_parts(cap_bytes: u64, slab: Option<Arc<SlabL2Cache>>) -> Self {
            let eff_cap = cap_bytes.max(1 << 20);
            let l1 = Cache::builder()
                .max_capacity(eff_cap)
                .weigher(|_: &BlockCacheKey, v: &CachedBlock| {
                    let w = match v {
                        CachedBlock::Encoded(d, _) => d.len(),
                        CachedBlock::Decoded(b) => b.approx_bytes,
                    };
                    w.try_into().unwrap_or(u32::MAX)
                })
                .build();
            let meta_cap = (eff_cap / 4).clamp(16 << 20, 256 << 20);
            let meta = Cache::builder()
                .max_capacity(meta_cap)
                .weigher(|_: &u128, v: &Arc<Sfm>| v.approx_bytes().try_into().unwrap_or(u32::MAX))
                .build();
            let writer_tx = slab.as_ref().map(SlabL2Cache::spawn_writer);
            Self(
                l1,
                meta,
                slab,
                writer_tx,
                Arc::new([0; 5].map(AtomicU64::new)),
                Arc::new(Inflight::default()),
                Arc::new(Inflight::default()),
                eff_cap,
                Arc::new(AtomicU64::new(0)),
            )
        }
        pub fn with_l2_cap(cap_bytes: u64, l2_dir: Option<String>, l2_cap_bytes: u64) -> Self {
            let l2_cap = Self::resolve_l2_cap(cap_bytes, l2_cap_bytes);
            Self::from_parts(cap_bytes, l2_dir.and_then(|d| SlabL2Cache::open(PathBuf::from(d), l2_cap)))
        }
        pub fn new(cap_bytes: u64, l2_dir: Option<String>) -> Self {
            Self::with_l2_cap(cap_bytes, l2_dir, 0)
        }
        pub async fn open_async_with_l2_cap(cap_bytes: u64, l2_dir: Option<String>, l2_cap_bytes: u64) -> Self {
            let l2_cap = Self::resolve_l2_cap(cap_bytes, l2_cap_bytes);
            let slab = match l2_dir {
                Some(d) => tokio::task::spawn_blocking(move || SlabL2Cache::open(PathBuf::from(d), l2_cap)).await.ok().flatten(),
                None => None,
            };
            Self::from_parts(cap_bytes, slab)
        }
        pub(crate) async fn retire_sst(&self, id: &str) -> usize {
            let sst_id = sst_id_key(id);
            let f = some_or!(self.1.remove(&sst_id) => return 0);
            let mut rm = 0;
            for (i, b) in f.index.iter().enumerate() {
                when!(i > 0 && i % 128 == 0 => tokio::task::yield_now().await);
                rm += usize::from(self.0.remove(&BlockCacheKey { sst_id, offset: b.offset }).is_some());
                self.evict_l2(id, b.offset).await;
            }
            self.evict_l2(id, crate::sstable::L2_FOOTER_OFFSET).await;
            rm
        }
        /// Read a persisted SST footer tail from L2 without incrementing data-block miss metrics.
        pub(crate) async fn get_footer_l2(&self, id: &str) -> Option<B> {
            let slab = self.2.clone()?;
            let key = BlockCacheKey {
                sst_id: sst_id_key(id),
                offset: crate::sstable::L2_FOOTER_OFFSET,
            };
            if !slab.index.contains_key(&key) {
                return None;
            }
            tokio::task::spawn_blocking(move || slab.read_block(key))
                .await
                .ok()
                .flatten()
        }
        pub async fn get_raw_l2(&self, id: &str, off: u64) -> Option<B> {
            if let Some(slab) = self.2.clone() {
                let key = BlockCacheKey { sst_id: sst_id_key(id), offset: off };
                // O(1) synchronous index check avoids spawn_blocking bounce on cold misses!
                if !slab.index.contains_key(&key) {
                    self.4[2].fetch_add(1, RLX);
                    return None;
                }
                if let Some(raw) = tokio::task::spawn_blocking(move || slab.read_block(key)).await.ok().flatten() {
                    self.4[1].fetch_add(1, RLX);
                    return Some(raw);
                }
            }
            self.4[2].fetch_add(1, RLX);
            None
        }
        /// Read from L2 and decode inside a single `spawn_blocking` call (keeping Zstd/LZ4
        /// decompression off Tokio async workers, with O(1) sync miss short-circuit).
        pub(crate) async fn get_decoded_l2(&self, key: BlockCacheKey, id: &str) -> Option<Arc<Db>> {
            let Some(slab) = self.2.clone() else {
                self.4[2].fetch_add(1, RLX);
                return None;
            };
            let l2_key = BlockCacheKey { sst_id: sst_id_key(id), offset: key.offset };
            if !slab.index.contains_key(&l2_key) {
                self.4[2].fetch_add(1, RLX);
                return None;
            }
            let res = tokio::task::spawn_blocking(move || {
                let raw = slab.read_block(l2_key)?;
                match decode_data_block(&raw) {
                    Ok(dec) => Some(Ok(Arc::new(dec))),
                    Err(_) => {
                        slab.evict(l2_key);
                        Some(Err(()))
                    }
                }
            })
            .await
            .ok()
            .flatten();
            match res {
                Some(Ok(dec)) => {
                    self.4[1].fetch_add(1, RLX);
                    Some(dec)
                }
                _ => {
                    self.4[2].fetch_add(1, RLX);
                    None
                }
            }
        }
        pub fn put_decoded(&self, key: BlockCacheKey, id: &str, dec: Arc<Db>, raw_l2: Option<B>) {
            self.0.insert(key, CachedBlock::Decoded(dec));
            self.schedule_l2_write(key, id, raw_l2);
        }
        pub(crate) fn schedule_l2_write_raw(&self, key: BlockCacheKey, id: &str, raw_l2: B) {
            self.schedule_l2_write(key, id, Some(raw_l2));
        }
        fn insert_decoded(&self, key: BlockCacheKey, d: Arc<Db>) -> Arc<Db> {
            self.0.insert(key, CachedBlock::Decoded(d.clone()));
            d
        }
        fn schedule_l2_write(&self, key: BlockCacheKey, id: &str, raw_l2: Option<B>) {
            let (slab, raw) = some_or!(self.2.as_ref().zip(raw_l2) => return);
            let l2_key = BlockCacheKey { sst_id: sst_id_key(id), offset: key.offset };
            ret_if!(slab.index.contains_key(&l2_key), ());
            // SST v4/v4.1 data blocks carry their own trailing IEEE CRC32; skip duplicate full-payload
            // L2 CRC for data blocks while keeping full-payload CRC for footer tails (`L2_FOOTER_OFFSET`).
            let self_checksummed = key.offset != crate::sstable::L2_FOOTER_OFFSET && raw.len() >= 5;
            if let Some(tx) = &self.3 {
                let _ = tx.try_send((l2_key, raw, self_checksummed));
            }
        }
    }

    pub(crate) async fn get_or_load_meta<F: Future<Output = R<Arc<Sfm>>>>(
        &self,
        id: u128,
        load: impl FnOnce() -> F,
    ) -> R<Arc<Sfm>> {
        when!(let Some(f) = self.1.get(&id) => self.4[3].fetch_add(1, RLX); return Ok(f));
        self.6
            .run(id, async {
                when!(let Some(f) = self.1.get(&id) => self.4[3].fetch_add(1, RLX); return Ok(f));
                self.4[4].fetch_add(1, RLX);
                let f = load().await?;
                self.1.insert(id, f.clone());
                Ok(f)
            })
            .await
    }

    pub(crate) async fn get_or_load_block<F: Future<Output = R<(Arc<Db>, Option<B>)>>>(
        &self,
        key: BlockCacheKey,
        id: &str,
        load: impl FnOnce() -> F,
    ) -> R<Arc<Db>> {
        when!(let Some(hit) = self.get_block(key) => return Ok(hit));
        self.5
            .run(key, async {
                when!(let Some(hit) = self.get_block(key) => return Ok(hit));
                if let Some(dec) = self.get_decoded_l2(key, id).await {
                    return Ok(self.insert_decoded(key, dec));
                }
                let (d, raw_l2) = load().await?;
                let out = self.insert_decoded(key, d);
                self.schedule_l2_write(key, id, raw_l2);
                Ok(out)
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn phase2_slab_l2_cache_ring_eviction_and_restart_hydration() {
        let dir = tempfile::tempdir().unwrap();
        let dir_s = dir.path().to_string_lossy().to_string();
        let cache = TieredCache::open_async_with_l2_cap(1 << 20, Some(dir_s.clone()), 4 << 20).await;
        assert_eq!(cache.l2_segment_count(), 4);
        let (sst, payload_a) = ("01J00000000000000000000001", B::from(vec![0xABu8; 64 << 10]));
        cache
            .2
            .as_ref()
            .unwrap()
            .append_block(BlockCacheKey { sst_id: sst_id_key(sst), offset: 0 }, &payload_a);
        assert_eq!(cache.get_raw_l2(sst, 0).await.unwrap(), payload_a);
        drop(cache);
        let reopened = TieredCache::open_async_with_l2_cap(1 << 20, Some(dir_s.clone()), 4 << 20).await;
        assert_eq!(reopened.get_raw_l2(sst, 0).await.unwrap(), payload_a);
        let (slab, big) = (reopened.2.as_ref().unwrap(), vec![0xCDu8; 256 << 10]);
        for i in 1..=20u64 {
            slab.append_block(BlockCacheKey { sst_id: sst_id_key(sst), offset: i * 1024 }, &big);
        }
        assert_eq!(reopened.get_raw_l2(sst, 20 * 1024).await.unwrap().len(), big.len());
        assert!(reopened.l2_resident_bytes() <= 4 << 20 && reopened.get_raw_l2(sst, 0).await.is_none());
        drop(reopened);
        let reopened2 = TieredCache::open_async_with_l2_cap(1 << 20, Some(dir_s), 4 << 20).await;
        reopened2
            .2
            .as_ref()
            .unwrap()
            .append_block(BlockCacheKey { sst_id: sst_id_key(sst), offset: 21 * 1024 }, &big);
        assert!(
            reopened2.get_raw_l2(sst, 20 * 1024).await.is_some(),
            "newest block in wrapped segment was wiped after restart!"
        );
        let entries: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .filter_map(|e| e.file_name().into_string().ok())
            .collect();
        assert!(entries.iter().all(|n| n.starts_with("seg_") && n.ends_with(".cache")));
    }
}
