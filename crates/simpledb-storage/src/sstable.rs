use crate::bloom::BloomFilter;
use crate::cache::{BlockCacheKey, TieredCache, sst_id_key};
use crate::manifest::SstMeta;
use crate::memtable::{EntryValue, tenant_data_entry_bytes};
use crate::store::ObjectStoreClient;
use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{cmp_internal_key_parts, decode_mvcc_key, extract_tenant_id};
use simpledb_common::{DbError, DbResult, Lsn, TenantId};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;
const SST_MAGIC: &[u8; 8] = b"SMDBSST1";
const FOOTER_LEN: usize = 64;
#[derive(Debug, Clone)]
pub struct DecodedBlock {
    pub entries: Vec<(Bytes, EntryValue)>,
    pub approx_bytes: usize,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockIndexEntry {
    pub first_internal_key: Bytes,
    pub offset: u64,
    pub len: u32,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SstBounds {
    pub min_user_key: Bytes,
    pub max_user_key: Bytes,
    pub min_ts: Lsn,
    pub max_ts: Lsn,
    pub entry_count: u64,
}
#[derive(Debug, Clone)]
pub struct SstFooterMeta {
    pub sst_id_num: u128,
    pub sst_id: Arc<str>,
    pub sst_path: Arc<str>,
    pub bloom: BloomFilter,
    pub index: Vec<BlockIndexEntry>,
    pub bounds: SstBounds,
}
pub struct BuiltSst {
    pub bytes: Bytes,
    pub meta_tail_offset: u64,
    pub bounds: SstBounds,
    pub tenant_bytes: BTreeMap<TenantId, u64>,
}
pub struct SstBuilder {
    target_block_size: usize,
    bloom_bits_per_key: usize,
    out: BytesMut,
    cur_entries: Vec<(Bytes, EntryValue)>,
    cur_bytes: usize,
    index: Vec<BlockIndexEntry>,
    bloom_hashes: Vec<(u64, u64)>,
    min_uk: Option<Bytes>,
    max_uk: Vec<u8>,
    min_ts: Lsn,
    max_ts: Lsn,
    entry_count: u64,
    tenant_bytes: BTreeMap<TenantId, u64>,
}
impl SstBuilder {
    pub fn new(target_block_size: usize, bloom_bits_per_key: usize) -> Self {
        Self {
            target_block_size: target_block_size.max(4096),
            bloom_bits_per_key,
            out: BytesMut::with_capacity(64 * 1024),
            cur_entries: Vec::new(),
            cur_bytes: 0,
            index: Vec::new(),
            bloom_hashes: Vec::new(),
            min_uk: None,
            max_uk: Vec::new(),
            min_ts: u64::MAX,
            max_ts: 0,
            entry_count: 0,
            tenant_bytes: BTreeMap::new(),
        }
    }
    pub(crate) fn approx_bytes(&self) -> usize {
        self.out.len() + self.cur_bytes
    }
    pub fn add(&mut self, internal_key: Bytes, value: EntryValue) -> DbResult<()> {
        let (uk, ts) = decode_mvcc_key(&internal_key)?;
        if self.min_uk.is_none() {
            self.min_uk = Some(Bytes::copy_from_slice(uk));
        }
        if self.entry_count == 0 || self.max_uk != uk {
            self.bloom_hashes.push(crate::bloom::double_hash(uk));
            self.max_uk.clear();
            self.max_uk.extend_from_slice(uk);
        }
        self.min_ts = self.min_ts.min(ts);
        self.max_ts = self.max_ts.max(ts);
        self.entry_count += 1;
        if let Some((tid, tb)) = tenant_data_entry_bytes(uk, &value) {
            *self.tenant_bytes.entry(tid).or_insert(0) += tb;
        } else if let Some(tid) = extract_tenant_id(uk) {
            self.tenant_bytes.entry(tid).or_insert(0);
        }
        self.cur_bytes += 9 + internal_key.len() + value.approx_len();
        self.cur_entries.push((internal_key, value));
        if self.cur_bytes >= self.target_block_size {
            self.flush_block();
        }
        Ok(())
    }
    fn flush_block(&mut self) {
        if self.cur_entries.is_empty() {
            return;
        }
        let (first_key, mut raw) = (
            self.cur_entries[0].0.clone(),
            BytesMut::with_capacity(self.cur_bytes + 4),
        );
        raw.put_u32_le(self.cur_entries.len() as u32);
        for (k, v) in self.cur_entries.drain(..) {
            raw.put_u32_le(k.len() as u32);
            match v {
                EntryValue::Put(val) => {
                    raw.put_u8(1);
                    raw.put_u32_le(val.len() as u32);
                    raw.put_slice(&k);
                    raw.put_slice(&val);
                }
                EntryValue::Delete => {
                    raw.put_u8(0);
                    raw.put_u32_le(0);
                    raw.put_slice(&k);
                }
            }
        }
        self.cur_bytes = 0;
        let (comp, offset) = (lz4_flex::compress_prepend_size(&raw), self.out.len() as u64);
        self.out.put_slice(&comp);
        self.out.put_u32_le(crc32fast::hash(&comp));
        self.index.push(BlockIndexEntry {
            first_internal_key: first_key,
            offset,
            len: (self.out.len() as u64 - offset) as u32,
        });
    }
    pub fn is_empty(&self) -> bool {
        self.entry_count == 0
    }
    pub fn finish(mut self) -> DbResult<BuiltSst> {
        if self.entry_count == 0 {
            return Err(DbError::Internal("cannot finish empty SSTable".into()));
        }
        self.flush_block();
        let meta_tail_offset = self.out.len() as u64;
        let filter_bytes =
            BloomFilter::from_hashes(self.bloom_hashes.into_iter(), self.bloom_bits_per_key)
                .encode();
        let index_bytes = bincode::serialize(&self.index)
            .map_err(|e| DbError::Internal(format!("serialize sst index: {e}")))?;
        let bounds = SstBounds {
            min_user_key: self.min_uk.unwrap_or_default(),
            max_user_key: Bytes::from(self.max_uk),
            min_ts: self.min_ts,
            max_ts: self.max_ts,
            entry_count: self.entry_count,
        };
        let meta_bytes = bincode::serialize(&bounds)
            .map_err(|e| DbError::Internal(format!("serialize sst meta: {e}")))?;
        let mut footer = BytesMut::with_capacity(FOOTER_LEN);
        for slice in [
            filter_bytes.as_ref(),
            index_bytes.as_ref(),
            meta_bytes.as_ref(),
        ] {
            let off = self.out.len() as u64;
            self.out.put_slice(slice);
            footer.put_u64_le(off);
            footer.put_u64_le(slice.len() as u64);
        }
        let crc = crc32fast::hash(&footer);
        footer.put_u32_le(crc);
        footer.put_u32_le(0);
        footer.put_slice(SST_MAGIC);
        self.out.put_slice(&footer);
        Ok(BuiltSst {
            bytes: self.out.freeze(),
            meta_tail_offset,
            bounds,
            tenant_bytes: self.tenant_bytes,
        })
    }
}
pub fn decode_data_block(raw_block: &[u8]) -> DbResult<DecodedBlock> {
    if raw_block.len() < 4 {
        return Err(DbError::Corruption("sst block < 4 bytes".into()));
    }
    let plen = raw_block.len() - 4;
    if u32::from_le_bytes(raw_block[plen..].try_into().unwrap())
        != crc32fast::hash(&raw_block[..plen])
    {
        return Err(DbError::Corruption("sst block crc32 mismatch".into()));
    }
    let decomp = lz4_flex::decompress_size_prepended(&raw_block[..plen])
        .map_err(|e| DbError::Corruption(format!("sst block lz4 decompress: {e}")))?;
    if decomp.len() < 4 {
        return Err(DbError::Corruption(
            "decompressed sst block < 4 bytes".into(),
        ));
    }
    let buf = Bytes::from(decomp);
    let count = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    if count > (buf.len() - 4) / 9 {
        return Err(DbError::Corruption(
            "sst block entry count exceeds payload bounds".into(),
        ));
    }
    let (mut pos, mut entries) = (4usize, Vec::with_capacity(count));
    for _ in 0..count {
        if pos + 9 > buf.len() {
            return Err(DbError::Corruption(
                "truncated sst block entry header".into(),
            ));
        }
        let (klen, tag, vlen) = (
            u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize,
            buf[pos + 4],
            u32::from_le_bytes(buf[pos + 5..pos + 9].try_into().unwrap()) as usize,
        );
        pos += 9;
        let payload_end = pos
            .checked_add(klen)
            .and_then(|p| p.checked_add(vlen))
            .ok_or_else(|| DbError::Corruption("sst block entry length overflow".into()))?;
        if payload_end > buf.len() {
            return Err(DbError::Corruption(
                "truncated sst block entry payload".into(),
            ));
        }
        let key = buf.slice(pos..pos + klen);
        pos += klen;
        let val = match tag {
            1 => {
                let v = buf.slice(pos..pos + vlen);
                pos += vlen;
                EntryValue::Put(v)
            }
            0 if vlen == 0 => EntryValue::Delete,
            _ => {
                return Err(DbError::Corruption(format!(
                    "invalid sst entry tag {tag} (vlen={vlen})"
                )));
            }
        };
        entries.push((key, val));
    }
    if pos != buf.len() {
        return Err(DbError::Corruption(
            "trailing bytes in sst data block".into(),
        ));
    }
    Ok(DecodedBlock {
        approx_bytes: buf.len() + entries.len() * 48,
        entries,
    })
}
fn parse_tail(
    sst_meta: &SstMeta,
    sst_id_num: u128,
    tail: &Bytes,
    base: u64,
) -> DbResult<SstFooterMeta> {
    if tail.len() < FOOTER_LEN {
        return Err(DbError::Corruption("sst tail smaller than footer".into()));
    }
    let footer = &tail[tail.len() - FOOTER_LEN..];
    if &footer[56..64] != SST_MAGIC {
        return Err(DbError::Corruption("invalid sst magic".into()));
    }
    if u32::from_le_bytes(footer[48..52].try_into().unwrap()) != crc32fast::hash(&footer[0..48]) {
        return Err(DbError::Corruption("sst footer crc mismatch".into()));
    }
    let u64_at = |o: usize| u64::from_le_bytes(footer[o..o + 8].try_into().unwrap());
    let slice_rel = |off: u64, len: u64| -> DbResult<Bytes> {
        let s = off
            .checked_sub(base)
            .ok_or_else(|| DbError::Corruption("sst tail offset underflow".into()))?
            as usize;
        let e = s
            .checked_add(len as usize)
            .ok_or_else(|| DbError::Corruption("sst tail len overflow".into()))?;
        if e > tail.len() - FOOTER_LEN {
            return Err(DbError::Corruption("sst tail slice out of bounds".into()));
        }
        Ok(tail.slice(s..e))
    };
    Ok(SstFooterMeta {
        sst_id_num,
        sst_id: Arc::from(sst_meta.id.as_str()),
        sst_path: Arc::from(sst_meta.path.as_str()),
        bloom: BloomFilter::decode(slice_rel(u64_at(0), u64_at(8))?)?,
        index: bincode::deserialize(&slice_rel(u64_at(16), u64_at(24))?)
            .map_err(|e| DbError::Corruption(format!("decode sst index: {e}")))?,
        bounds: bincode::deserialize(&slice_rel(u64_at(32), u64_at(40))?)
            .map_err(|e| DbError::Corruption(format!("decode sst meta: {e}")))?,
    })
}
#[derive(Clone)]
pub struct SstReader {
    footer: Arc<SstFooterMeta>,
    store: ObjectStoreClient,
    cache: TieredCache,
}
pub struct SstCursor {
    reader: SstReader,
    next_blk: usize,
    start_uk: Option<Bytes>,
    end_uk: Option<Bytes>,
    cur_blk: Option<Arc<DecodedBlock>>,
    entry_idx: usize,
}
impl SstCursor {
    pub async fn next_internal(
        &mut self,
        skip_uk: Option<&[u8]>,
    ) -> DbResult<Option<(Bytes, EntryValue)>> {
        loop {
            if let Some(blk) = &self.cur_blk {
                if let Some(s) = skip_uk
                    && self.entry_idx < blk.entries.len()
                    && decode_mvcc_key(&blk.entries[self.entry_idx].0).is_ok_and(|(uk, _)| uk == s)
                {
                    self.entry_idx += blk.entries[self.entry_idx..].partition_point(|(k, _)| {
                        cmp_internal_key_parts(k, s, 0) != Ordering::Greater
                    });
                }
                while self.entry_idx < blk.entries.len() {
                    let (k, v) = &blk.entries[self.entry_idx];
                    self.entry_idx += 1;
                    let (uk, _) = decode_mvcc_key(k)?;
                    if let Some(end) = &self.end_uk
                        && uk >= end.as_ref()
                    {
                        self.cur_blk = None;
                        self.next_blk = self.reader.footer.index.len();
                        return Ok(None);
                    }
                    if !skip_uk.is_some_and(|s| uk == s) {
                        return Ok(Some((k.clone(), v.clone())));
                    }
                }
                self.cur_blk = None;
            }
            if self.next_blk >= self.reader.footer.index.len() {
                return Ok(None);
            }
            let bmeta = &self.reader.footer.index[self.next_blk];
            if let Some(end) = &self.end_uk
                && cmp_internal_key_parts(&bmeta.first_internal_key, end, u64::MAX)
                    != Ordering::Less
            {
                self.next_blk = self.reader.footer.index.len();
                return Ok(None);
            }
            self.next_blk += 1;
            let decoded = self.reader.read_block(bmeta).await?;
            self.entry_idx = match self.start_uk.take() {
                Some(s) => decoded.entries.partition_point(|(k, _)| {
                    cmp_internal_key_parts(k, &s, u64::MAX) == Ordering::Less
                }),
                None => 0,
            };
            self.cur_blk = Some(decoded);
        }
    }
    #[inline]
    pub fn peek(&self) -> Option<(&[u8], &EntryValue)> {
        let blk = self.cur_blk.as_ref()?;
        let (k, v) = blk.entries.get(self.entry_idx)?;
        Some((k.as_ref(), v))
    }
    /// Fast synchronous advance inside the currently resident `DecodedBlock` — zero `Bytes::clone()`
    /// and zero Future state-machine overhead. Returns `None` only at a block boundary.
    #[inline]
    pub fn try_advance_in_mem(
        &mut self,
        read_ts: Lsn,
        skip_uk: Option<&[u8]>,
        step_first: bool,
    ) -> Option<DbResult<bool>> {
        let blk = self.cur_blk.as_ref()?;
        if step_first {
            self.entry_idx += 1;
        }
        if let Some(s) = skip_uk
            && self.entry_idx < blk.entries.len()
            && decode_mvcc_key(&blk.entries[self.entry_idx].0).is_ok_and(|(uk, _)| uk == s)
        {
            self.entry_idx += blk.entries[self.entry_idx..]
                .partition_point(|(k, _)| cmp_internal_key_parts(k, s, 0) != Ordering::Greater);
        }
        while self.entry_idx < blk.entries.len() {
            let (k, _) = &blk.entries[self.entry_idx];
            let (uk, ts) = match decode_mvcc_key(k) {
                Ok(p) => p,
                Err(e) => return Some(Err(e)),
            };
            if let Some(end) = &self.end_uk
                && uk >= end.as_ref()
            {
                self.cur_blk = None;
                self.next_blk = self.reader.footer.index.len();
                return Some(Ok(false));
            }
            if ts <= read_ts && !skip_uk.is_some_and(|s| uk == s) {
                return Some(Ok(true));
            }
            self.entry_idx += 1;
        }
        self.cur_blk = None;
        None
    }
    pub async fn seek_next_visible(
        &mut self,
        read_ts: Lsn,
        skip_uk: Option<&[u8]>,
        mut step_first: bool,
    ) -> DbResult<bool> {
        loop {
            if let Some(res) = self.try_advance_in_mem(read_ts, skip_uk, step_first) {
                return res;
            }
            step_first = false;
            if self.next_blk >= self.reader.footer.index.len() {
                return Ok(false);
            }
            let bmeta = &self.reader.footer.index[self.next_blk];
            if let Some(end) = &self.end_uk
                && cmp_internal_key_parts(&bmeta.first_internal_key, end, u64::MAX)
                    != Ordering::Less
            {
                self.next_blk = self.reader.footer.index.len();
                return Ok(false);
            }
            self.next_blk += 1;
            let decoded = self.reader.read_block(bmeta).await?;
            self.entry_idx = match self.start_uk.take() {
                Some(s) => decoded.entries.partition_point(|(k, _)| {
                    cmp_internal_key_parts(k, &s, u64::MAX) == Ordering::Less
                }),
                None => 0,
            };
            self.cur_blk = Some(decoded);
        }
    }
}
pub struct SstRevCursor {
    reader: SstReader,
    start_uk: Bytes,
    hi_uk: Bytes,
    read_ts: Lsn,
    cur_blk_idx: Option<usize>,
    cur_blk: Option<Arc<DecodedBlock>>,
    end_pos: usize,
    exhausted: bool,
}
impl SstRevCursor {
    pub async fn prev_visible(
        &mut self,
        below_uk: Option<&[u8]>,
    ) -> DbResult<Option<(Bytes, Lsn, EntryValue)>> {
        if self.exhausted {
            return Ok(None);
        }
        let mut jumped = false;
        if let Some(b) = below_uk
            && b < self.hi_uk.as_ref()
        {
            self.hi_uk = Bytes::copy_from_slice(b);
            jumped = true;
        }
        loop {
            if self.hi_uk <= self.start_uk
                || self.hi_uk.as_ref() <= self.reader.footer.bounds.min_user_key.as_ref()
            {
                self.exhausted = true;
                return Ok(None);
            }
            let idx = &self.reader.footer.index;
            let (blk_idx, end_pos) = if !jumped
                && let (Some(bi), Some(_)) = (self.cur_blk_idx, &self.cur_blk)
                && self.end_pos > 0
            {
                (bi, self.end_pos)
            } else {
                jumped = false;
                let cand = idx.partition_point(|b| {
                    cmp_internal_key_parts(&b.first_internal_key, &self.hi_uk, u64::MAX)
                        == Ordering::Less
                });
                if cand == 0 {
                    self.exhausted = true;
                    return Ok(None);
                }
                let bi = cand - 1;
                if self.cur_blk_idx != Some(bi) {
                    self.cur_blk = Some(self.reader.read_block(&idx[bi]).await?);
                    self.cur_blk_idx = Some(bi);
                }
                let ep = self
                    .cur_blk
                    .as_ref()
                    .unwrap()
                    .entries
                    .partition_point(|(k, _)| {
                        cmp_internal_key_parts(k, &self.hi_uk, u64::MAX) == Ordering::Less
                    });
                if ep == 0 {
                    self.exhausted = true;
                    return Ok(None);
                }
                (bi, ep)
            };
            let blk = self.cur_blk.as_ref().unwrap();
            let (last_k, last_v) = &blk.entries[end_pos - 1];
            let (cand_uk, last_ts) = decode_mvcc_key(last_k)?;
            if cand_uk < self.start_uk.as_ref() {
                self.exhausted = true;
                return Ok(None);
            }
            let uk_bytes = last_k.slice(..cand_uk.len());
            self.hi_uk = uk_bytes.clone();
            // Single-version fast path: skip two binary searches when the immediate predecessor
            // has a distinct user key (99% of reverse-scan entries in compacted/L0 SST blocks).
            if end_pos >= 2
                && decode_mvcc_key(&blk.entries[end_pos - 2].0).is_ok_and(|(puk, _)| puk != cand_uk)
            {
                self.end_pos = end_pos - 1;
                if last_ts <= self.read_ts {
                    return Ok(Some((uk_bytes, last_ts, last_v.clone())));
                }
                continue;
            }
            let key_start = blk.entries[..end_pos].partition_point(|(k, _)| {
                cmp_internal_key_parts(k, &uk_bytes, u64::MAX) == Ordering::Less
            });
            self.end_pos = key_start;
            if blk_idx > 0 && key_start == 0 {
                if let Some((ts, val)) = self
                    .reader
                    .get_latest_visible(&uk_bytes, self.read_ts)
                    .await?
                {
                    return Ok(Some((uk_bytes, ts, val)));
                }
            } else {
                let slice = &blk.entries[key_start..end_pos];
                let rel = slice.partition_point(|(k, _)| {
                    cmp_internal_key_parts(k, &uk_bytes, self.read_ts) == Ordering::Less
                });
                if let Some((k, v)) = slice.get(rel) {
                    let (ek, ts) = decode_mvcc_key(k)?;
                    if ek == uk_bytes.as_ref() && ts <= self.read_ts {
                        return Ok(Some((uk_bytes, ts, v.clone())));
                    }
                }
            }
        }
    }
}
pub(crate) struct PointLookup<'a> {
    user_key: &'a [u8],
    read_ts: Lsn,
    hashes: (u64, u64),
}
impl<'a> PointLookup<'a> {
    pub(crate) fn new(user_key: &'a [u8], read_ts: Lsn) -> Self {
        Self {
            user_key,
            read_ts,
            hashes: crate::bloom::double_hash(user_key),
        }
    }
}
impl SstFooterMeta {
    async fn read_block(
        &self,
        store: &ObjectStoreClient,
        cache: &TieredCache,
        entry: &BlockIndexEntry,
        hash: Option<u64>,
    ) -> DbResult<(Arc<DecodedBlock>, Option<usize>)> {
        let key = BlockCacheKey {
            sst_id: self.sst_id_num,
            offset: entry.offset,
        };
        if let Some(hit) = cache.get_block(key, hash) {
            return Ok(hit);
        }
        if let Some(raw) = cache.get_raw_l2(&self.sst_id, entry.offset).await {
            if let Ok(dec) = decode_data_block(&raw) {
                let decoded = Arc::new(dec);
                cache.put_decoded(key, &self.sst_id, decoded.clone(), None);
                return Ok((decoded, None));
            }
            cache.evict_l2(&self.sst_id, entry.offset).await;
        }
        let range_end = entry
            .offset
            .checked_add(entry.len as u64)
            .ok_or_else(|| DbError::Corruption("sst block range overflow".into()))?;
        let raw = store
            .get_range(&self.sst_path, entry.offset, range_end)
            .await?;
        let decoded = Arc::new(decode_data_block(&raw)?);
        cache.put_decoded(key, &self.sst_id, decoded.clone(), Some(raw));
        Ok((decoded, None))
    }
    pub(crate) async fn lookup(
        &self,
        store: &ObjectStoreClient,
        cache: &TieredCache,
        point: &PointLookup<'_>,
    ) -> DbResult<Option<(Lsn, EntryValue)>> {
        let PointLookup {
            user_key,
            read_ts,
            hashes,
        } = *point;
        if user_key < self.bounds.min_user_key.as_ref()
            || user_key > self.bounds.max_user_key.as_ref()
            || !self.bloom.may_contain_hashes(hashes)
            || self.index.is_empty()
        {
            return Ok(None);
        }
        let start = self
            .index
            .partition_point(|b| {
                cmp_internal_key_parts(&b.first_internal_key, user_key, read_ts)
                    != Ordering::Greater
            })
            .saturating_sub(1);
        for blk in self.index[start..].iter().take(2) {
            let (decoded, hint) = self.read_block(store, cache, blk, Some(hashes.0)).await?;
            if let Some(pos) = hint {
                let (raw, value) = &decoded.entries[pos];
                let (key, ts) = decode_mvcc_key(raw)?;
                if key == user_key && ts <= read_ts {
                    return Ok(Some((ts, value.clone())));
                }
            }
            let pos = decoded.entries.partition_point(|(k, _)| {
                cmp_internal_key_parts(k, user_key, read_ts) == Ordering::Less
            });
            if let Some((k, v)) = decoded.entries.get(pos) {
                let (ek, ts) = decode_mvcc_key(k)?;
                if ek == user_key && ts <= read_ts {
                    return Ok(Some((ts, v.clone())));
                }
                if ek > user_key {
                    return Ok(None);
                }
            }
        }
        Ok(None)
    }
}
impl SstReader {
    pub(crate) async fn cache_uploaded(
        cache: &TieredCache,
        sst: &SstMeta,
        bytes: &Bytes,
    ) -> DbResult<()> {
        let id = sst_id_key(&sst.id);
        let tail = bytes
            .get(sst.meta_tail_offset as usize..)
            .ok_or_else(|| DbError::Corruption("missing SST tail".into()))?;
        let footer = parse_tail(sst, id, &Bytes::copy_from_slice(tail), sst.meta_tail_offset)?;
        for (i, entry) in footer.index.iter().enumerate() {
            if i > 0 && i % 64 == 0 {
                tokio::task::yield_now().await;
            }
            let block = bytes
                .get(entry.offset as usize..)
                .and_then(|s| s.get(..entry.len as usize))
                .ok_or_else(|| DbError::Corruption("invalid SST block range".into()))?;
            cache.put_encoded(
                BlockCacheKey {
                    sst_id: id,
                    offset: entry.offset,
                },
                Bytes::copy_from_slice(block),
            );
        }
        cache.put_meta(id, Arc::new(footer));
        Ok(())
    }
    pub async fn open(
        store: ObjectStoreClient,
        cache: TieredCache,
        sst_meta: &SstMeta,
        small_bytes: usize,
    ) -> DbResult<Self> {
        Ok(Self {
            footer: Self::load_footer(&store, &cache, sst_meta, small_bytes).await?,
            store,
            cache,
        })
    }
    pub(crate) async fn load_footer(
        store: &ObjectStoreClient,
        cache: &TieredCache,
        sst_meta: &SstMeta,
        small_bytes: usize,
    ) -> DbResult<Arc<SstFooterMeta>> {
        let id_num = sst_id_key(&sst_meta.id);
        if let Some(footer) = cache.get_meta(id_num) {
            return Ok(footer);
        }
        let footer = if sst_meta.file_size <= small_bytes as u64 {
            let full = store
                .get(&sst_meta.path)
                .await?
                .ok_or_else(|| DbError::Storage(format!("missing SST '{}'", sst_meta.path)))?;
            let tail_off = usize::try_from(sst_meta.meta_tail_offset)
                .map_err(|_| DbError::Corruption("sst meta_tail_offset overflow".into()))?;
            if tail_off > full.len() {
                return Err(DbError::Corruption(
                    "truncated SST file before meta tail".into(),
                ));
            }
            // Copy tail out of `full` so bloom/index cached in `l1_meta` do not pin the entire SST file buffer (BUG-27).
            let parsed = parse_tail(
                sst_meta,
                id_num,
                &Bytes::copy_from_slice(&full[tail_off..]),
                sst_meta.meta_tail_offset,
            )?;
            for (i, b) in parsed.index.iter().enumerate() {
                if i > 0 && i % 64 == 0 {
                    tokio::task::yield_now().await;
                }
                let start = usize::try_from(b.offset)
                    .map_err(|_| DbError::Corruption("sst block offset overflow".into()))?;
                let end = start
                    .checked_add(b.len as usize)
                    .ok_or_else(|| DbError::Corruption("sst block end overflow".into()))?;
                if end > full.len() {
                    return Err(DbError::Corruption(
                        "sst block index exceeds file length".into(),
                    ));
                }
                // Copy block out of `full` and defer LZ4 decode until actually accessed (matches cache_uploaded).
                cache.put_encoded(
                    BlockCacheKey {
                        sst_id: id_num,
                        offset: b.offset,
                    },
                    Bytes::copy_from_slice(&full[start..end]),
                );
            }
            Arc::new(parsed)
        } else {
            Arc::new(parse_tail(
                sst_meta,
                id_num,
                &store
                    .get_range(
                        &sst_meta.path,
                        sst_meta.meta_tail_offset,
                        sst_meta.file_size,
                    )
                    .await?,
                sst_meta.meta_tail_offset,
            )?)
        };
        cache.put_meta(id_num, footer.clone());
        Ok(footer)
    }
    async fn read_block(&self, entry: &BlockIndexEntry) -> DbResult<Arc<DecodedBlock>> {
        Ok(self
            .footer
            .read_block(&self.store, &self.cache, entry, None)
            .await?
            .0)
    }
    pub async fn get_latest_visible(
        &self,
        user_key: &[u8],
        read_ts: Lsn,
    ) -> DbResult<Option<(Lsn, EntryValue)>> {
        self.footer
            .lookup(
                &self.store,
                &self.cache,
                &PointLookup::new(user_key, read_ts),
            )
            .await
    }
    async fn visit_visible(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        mut skip: impl FnMut(&[u8], Lsn) -> bool,
        mut on_row: impl FnMut(Bytes, Lsn, &EntryValue) -> bool,
    ) -> DbResult<()> {
        if start >= end
            || end <= self.footer.bounds.min_user_key.as_ref()
            || start > self.footer.bounds.max_user_key.as_ref()
        {
            return Ok(());
        }
        let idx = &self.footer.index;
        let start_blk = idx
            .partition_point(|b| {
                cmp_internal_key_parts(&b.first_internal_key, start, u64::MAX) != Ordering::Greater
            })
            .saturating_sub(1);
        let mut last_uk = None::<Bytes>;
        for (bi, blk) in idx[start_blk..].iter().enumerate() {
            if cmp_internal_key_parts(&blk.first_internal_key, end, u64::MAX) != Ordering::Less {
                break;
            }
            let decoded = self.read_block(blk).await?;
            let entries = &decoded.entries;
            let mut pos = if bi == 0 {
                entries.partition_point(|(k, _)| {
                    cmp_internal_key_parts(k, start, u64::MAX) == Ordering::Less
                })
            } else {
                0
            };
            while pos < entries.len() {
                let (k, v) = &entries[pos];
                let (uk, ts) = decode_mvcc_key(k)?;
                if uk >= end {
                    return Ok(());
                }
                if last_uk.as_deref() == Some(uk) {
                    pos += entries[pos..].partition_point(|(ek, _)| {
                        cmp_internal_key_parts(ek, uk, 0) != Ordering::Greater
                    });
                    continue;
                }
                if ts > read_ts {
                    let step = entries[pos..].partition_point(|(ek, _)| {
                        cmp_internal_key_parts(ek, uk, read_ts) == Ordering::Less
                    });
                    pos += step.max(1);
                    continue;
                }
                let sliced = k.slice(..uk.len());
                last_uk = Some(sliced.clone());
                if !skip(uk, ts) && !on_row(sliced, ts, v) {
                    return Ok(());
                }
                pos += 1;
                if pos < entries.len()
                    && decode_mvcc_key(&entries[pos].0).is_ok_and(|(nu, _)| nu == uk)
                {
                    pos += entries[pos..].partition_point(|(ek, _)| {
                        cmp_internal_key_parts(ek, uk, 0) != Ordering::Greater
                    });
                }
            }
        }
        Ok(())
    }
    pub async fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
    ) -> DbResult<Vec<(Bytes, Lsn, EntryValue)>> {
        self.scan_range_limit(start, end, read_ts, None, false, |_, _| false)
            .await
    }
    pub async fn scan_range_limit(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        limit: Option<usize>,
        puts_only: bool,
        skip: impl FnMut(&[u8], Lsn) -> bool,
    ) -> DbResult<Vec<(Bytes, Lsn, EntryValue)>> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        self.visit_visible(start, end, read_ts, skip, |k, ts, v| {
            if !(puts_only && matches!(v, EntryValue::Delete)) {
                out.push((k, ts, v.clone()));
            }
            !limit.is_some_and(|l| out.len() >= l)
        })
        .await?;
        Ok(out)
    }
    pub async fn scan_puts_budgeted(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        max_rows: usize,
        max_bytes: usize,
        skip: impl FnMut(&[u8], Lsn) -> bool,
    ) -> DbResult<(Vec<(Bytes, Bytes)>, bool)> {
        if max_rows == 0 {
            return Ok((Vec::new(), false));
        }
        let (mut out, mut used_bytes, mut has_more) =
            (Vec::with_capacity(max_rows.min(1024)), 0usize, false);
        self.visit_visible(start, end, read_ts, skip, |k, _, v| {
            let EntryValue::Put(val) = v else {
                return true;
            };
            let eb = k.len().saturating_add(val.len()).saturating_add(64);
            if !out.is_empty()
                && (out.len() >= max_rows || used_bytes.saturating_add(eb) > max_bytes)
            {
                has_more = true;
                return false;
            }
            used_bytes = used_bytes.saturating_add(eb);
            out.push((k, val.clone()));
            true
        })
        .await?;
        Ok((out, has_more))
    }
    pub fn into_cursor_all(self) -> SstCursor {
        SstCursor {
            reader: self,
            next_blk: 0,
            start_uk: None,
            end_uk: None,
            cur_blk: None,
            entry_idx: 0,
        }
    }
    pub fn into_cursor_range(self, start: &[u8], end: &[u8]) -> SstCursor {
        let idx_len = self.footer.index.len();
        if start >= end
            || end <= self.footer.bounds.min_user_key.as_ref()
            || start > self.footer.bounds.max_user_key.as_ref()
        {
            return SstCursor {
                reader: self,
                next_blk: idx_len,
                start_uk: None,
                end_uk: None,
                cur_blk: None,
                entry_idx: 0,
            };
        }
        let start_blk = self
            .footer
            .index
            .partition_point(|b| {
                cmp_internal_key_parts(&b.first_internal_key, start, u64::MAX) != Ordering::Greater
            })
            .saturating_sub(1);
        SstCursor {
            reader: self,
            next_blk: start_blk,
            start_uk: Some(Bytes::copy_from_slice(start)),
            end_uk: Some(Bytes::copy_from_slice(end)),
            cur_blk: None,
            entry_idx: 0,
        }
    }
    pub fn into_cursor_range_rev(self, start: &[u8], end: &[u8], read_ts: Lsn) -> SstRevCursor {
        let exhausted = start >= end
            || self.footer.index.is_empty()
            || end <= self.footer.bounds.min_user_key.as_ref()
            || start > self.footer.bounds.max_user_key.as_ref();
        SstRevCursor {
            reader: self,
            start_uk: Bytes::copy_from_slice(start),
            hi_uk: Bytes::copy_from_slice(end),
            read_ts,
            cur_blk_idx: None,
            cur_blk: None,
            end_pos: 0,
            exhausted,
        }
    }
}
pub(crate) struct ConcatSstCursor {
    store: ObjectStoreClient,
    cache: TieredCache,
    small_bytes: usize,
    ssts_asc: Vec<SstMeta>,
    next_idx: usize,
    range: Option<(Bytes, Bytes)>,
    cur: Option<SstCursor>,
}
impl ConcatSstCursor {
    pub(crate) fn new_all(
        store: ObjectStoreClient,
        cache: TieredCache,
        small_bytes: usize,
        ssts_asc: Vec<SstMeta>,
    ) -> Self {
        Self {
            store,
            cache,
            small_bytes,
            ssts_asc,
            next_idx: 0,
            range: None,
            cur: None,
        }
    }
    pub(crate) fn new_range(
        store: ObjectStoreClient,
        cache: TieredCache,
        small_bytes: usize,
        ssts_asc: Vec<SstMeta>,
        start: &[u8],
        end: &[u8],
    ) -> Self {
        Self {
            store,
            cache,
            small_bytes,
            ssts_asc,
            next_idx: 0,
            range: Some((Bytes::copy_from_slice(start), Bytes::copy_from_slice(end))),
            cur: None,
        }
    }
    pub(crate) async fn next_internal(
        &mut self,
        skip_uk: Option<&[u8]>,
    ) -> DbResult<Option<(Bytes, EntryValue)>> {
        loop {
            if let Some(cur) = &mut self.cur {
                if let Some(item) = cur.next_internal(skip_uk).await? {
                    return Ok(Some(item));
                }
                self.cur = None;
            }
            while self.next_idx < self.ssts_asc.len()
                && skip_uk
                    .is_some_and(|sk| self.ssts_asc[self.next_idx].max_user_key.as_ref() <= sk)
            {
                self.next_idx += 1;
            }
            if self.next_idx >= self.ssts_asc.len() {
                return Ok(None);
            }
            let meta = &self.ssts_asc[self.next_idx];
            self.next_idx += 1;
            let reader = SstReader::open(
                self.store.clone(),
                self.cache.clone(),
                meta,
                self.small_bytes,
            )
            .await?;
            self.cur = Some(match &self.range {
                Some((s, e)) => {
                    let eff = skip_uk.filter(|sk| *sk > s.as_ref()).unwrap_or(s.as_ref());
                    reader.into_cursor_range(eff, e)
                }
                None => reader.into_cursor_all(),
            });
        }
    }
    #[inline]
    pub(crate) fn peek(&self) -> Option<(&[u8], &EntryValue)> {
        self.cur.as_ref()?.peek()
    }
    #[inline]
    pub(crate) fn try_advance_in_mem(
        &mut self,
        read_ts: Lsn,
        skip_uk: Option<&[u8]>,
        step_first: bool,
    ) -> Option<DbResult<bool>> {
        match self
            .cur
            .as_mut()?
            .try_advance_in_mem(read_ts, skip_uk, step_first)
        {
            Some(Ok(true)) => Some(Ok(true)),
            Some(Err(e)) => Some(Err(e)),
            _ => None,
        }
    }
    pub(crate) async fn seek_next_visible(
        &mut self,
        read_ts: Lsn,
        skip_uk: Option<&[u8]>,
        mut step_first: bool,
    ) -> DbResult<bool> {
        loop {
            if let Some(cur) = &mut self.cur {
                if cur.seek_next_visible(read_ts, skip_uk, step_first).await? {
                    return Ok(true);
                }
                self.cur = None;
            }
            step_first = false;
            while self.next_idx < self.ssts_asc.len()
                && skip_uk
                    .is_some_and(|sk| self.ssts_asc[self.next_idx].max_user_key.as_ref() <= sk)
            {
                self.next_idx += 1;
            }
            if self.next_idx >= self.ssts_asc.len() {
                return Ok(false);
            }
            let meta = &self.ssts_asc[self.next_idx];
            self.next_idx += 1;
            let reader = SstReader::open(
                self.store.clone(),
                self.cache.clone(),
                meta,
                self.small_bytes,
            )
            .await?;
            self.cur = Some(match &self.range {
                Some((s, e)) => {
                    let eff = skip_uk.filter(|sk| *sk > s.as_ref()).unwrap_or(s.as_ref());
                    reader.into_cursor_range(eff, e)
                }
                None => reader.into_cursor_all(),
            });
        }
    }
}
pub(crate) enum MergeSource {
    Mem(crate::memtable::MemCursor),
    Sst(Box<SstCursor>),
    Concat(Box<ConcatSstCursor>),
}
impl MergeSource {
    pub(crate) async fn next_internal(
        &mut self,
        skip: Option<&[u8]>,
    ) -> DbResult<Option<(Bytes, EntryValue)>> {
        match self {
            Self::Mem(m) => Ok(m.next_internal(skip)),
            Self::Sst(s) => s.next_internal(skip).await,
            Self::Concat(c) => c.next_internal(skip).await,
        }
    }
    #[inline]
    pub(crate) fn peek(&self) -> Option<(&[u8], &EntryValue)> {
        match self {
            Self::Mem(m) => m.peek(),
            Self::Sst(s) => s.peek(),
            Self::Concat(c) => c.peek(),
        }
    }
    #[inline]
    pub(crate) fn try_advance_in_mem(
        &mut self,
        read_ts: Lsn,
        skip_uk: Option<&[u8]>,
    ) -> Option<DbResult<bool>> {
        match self {
            Self::Mem(m) => Some(Ok(m.seek_next_visible(read_ts, skip_uk, true))),
            Self::Sst(s) => s.try_advance_in_mem(read_ts, skip_uk, true),
            Self::Concat(c) => c.try_advance_in_mem(read_ts, skip_uk, true),
        }
    }
    pub(crate) async fn seek_next_visible(
        &mut self,
        read_ts: Lsn,
        skip_uk: Option<&[u8]>,
        step_first: bool,
    ) -> DbResult<bool> {
        match self {
            Self::Mem(m) => Ok(m.seek_next_visible(read_ts, skip_uk, step_first)),
            Self::Sst(s) => s.seek_next_visible(read_ts, skip_uk, step_first).await,
            Self::Concat(c) => c.seek_next_visible(read_ts, skip_uk, step_first).await,
        }
    }
}
pub(crate) async fn open_sst_readers(
    store: &ObjectStoreClient,
    cache: &TieredCache,
    small: usize,
    ssts: impl IntoIterator<Item = SstMeta>,
) -> DbResult<Vec<SstReader>> {
    use futures::stream::{self, StreamExt};
    let mut cached = Vec::new();
    let mut missing = Vec::new();
    for (idx, sst) in ssts.into_iter().enumerate() {
        if let Some(footer) = cache.get_meta(sst_id_key(&sst.id)) {
            cached.push((
                idx,
                SstReader {
                    footer,
                    store: store.clone(),
                    cache: cache.clone(),
                },
            ));
        } else {
            missing.push((idx, sst));
        }
    }
    if missing.is_empty() {
        return Ok(cached.into_iter().map(|(_, r)| r).collect());
    }
    let loaded: Vec<DbResult<(usize, SstReader)>> = stream::iter(missing)
        .map(|(idx, sst)| {
            let (st, ca) = (store.clone(), cache.clone());
            async move { Ok((idx, SstReader::open(st, ca, &sst, small).await?)) }
        })
        .buffered(16)
        .collect()
        .await;
    let total = cached.len() + loaded.len();
    let mut slots: Vec<Option<SstReader>> = (0..total).map(|_| None).collect();
    for (i, r) in cached {
        slots[i] = Some(r);
    }
    for item in loaded {
        let (i, r) = item?;
        slots[i] = Some(r);
    }
    Ok(slots.into_iter().flatten().collect())
}
pub(crate) fn is_level_disjoint(ssts: &[SstMeta]) -> bool {
    ssts.windows(2)
        .all(|w| w[0].max_user_key < w[1].min_user_key)
}
