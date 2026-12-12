use std::cmp::Ordering; use std::collections::BTreeMap; use std::sync::Arc; use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize}; use simpledb_common::codec::{cmp_internal_key_parts, decode_mvcc_key, extract_tenant_id};
use simpledb_common::{DbError, DbResult, Lsn, TenantId}; use crate::bloom::BloomFilter;
use crate::cache::{BlockCacheKey, TieredCache, sst_id_key}; use crate::manifest::SstMeta;
use crate::memtable::{EntryValue, tenant_data_entry_bytes}; use crate::store::ObjectStoreClient; const SST_MAGIC: &[u8; 8] = b"SMDBSST1";
const FOOTER_LEN: usize = 64;
#[derive(Debug, Clone)] pub struct DecodedBlock { pub entries: Vec<(Bytes, EntryValue)>, pub approx_bytes: usize }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct BlockIndexEntry { pub first_internal_key: Bytes, pub offset: u64, pub len: u32 }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct SstBounds { pub min_user_key: Bytes, pub max_user_key: Bytes, pub min_ts: Lsn, pub max_ts: Lsn, pub entry_count: u64 }
#[derive(Debug, Clone)]
pub struct SstFooterMeta { pub sst_id_num: u128, pub sst_id: Arc<str>, pub sst_path: Arc<str>, pub bloom: BloomFilter, pub index: Vec<BlockIndexEntry>, pub bounds: SstBounds }
pub struct BuiltSst { pub bytes: Bytes, pub meta_tail_offset: u64, pub bounds: SstBounds, pub tenant_bytes: BTreeMap<TenantId, u64> }
pub struct SstBuilder { target_block_size: usize, bloom_bits_per_key: usize, out: BytesMut, cur_entries: Vec<(Bytes, EntryValue)>,
    cur_bytes: usize, index: Vec<BlockIndexEntry>, bloom_hashes: Vec<(u64, u64)>, min_uk: Option<Bytes>, max_uk: Vec<u8>,
    min_ts: Lsn, max_ts: Lsn, entry_count: u64, tenant_bytes: BTreeMap<TenantId, u64>, }
impl SstBuilder { pub fn new(target_block_size: usize, bloom_bits_per_key: usize) -> Self {
        Self { target_block_size: target_block_size.max(4096), bloom_bits_per_key, out: BytesMut::with_capacity(64 * 1024), cur_entries: Vec::new(), cur_bytes: 0, index: Vec::new(), bloom_hashes: Vec::new(), min_uk: None, max_uk: Vec::new(), min_ts: u64::MAX, max_ts: 0, entry_count: 0, tenant_bytes: BTreeMap::new() }
        } pub fn add(&mut self, internal_key: Bytes, value: EntryValue) -> DbResult<()> { let (uk, ts) = decode_mvcc_key(&internal_key)?;
        if self.min_uk.is_none() { self.min_uk = Some(Bytes::copy_from_slice(uk)); }
        // MVCC versions of a user key are adjacent. Keep its two Bloom hashes
        // instead of retaining a separate key allocation for every row.
        if self.entry_count == 0 || self.max_uk != uk {
            self.bloom_hashes.push(crate::bloom::double_hash(uk));
            self.max_uk.clear();
            self.max_uk.extend_from_slice(uk);
        }
        self.min_ts = self.min_ts.min(ts); self.max_ts = self.max_ts.max(ts); self.entry_count += 1;
        if let Some((tid, tb)) = tenant_data_entry_bytes(uk, &value) { *self.tenant_bytes.entry(tid).or_insert(0) += tb; }
        else if let Some(tid) = extract_tenant_id(uk) { self.tenant_bytes.entry(tid).or_insert(0); }
        self.cur_bytes += 9 + internal_key.len() + value.approx_len(); self.cur_entries.push((internal_key, value));
        if self.cur_bytes >= self.target_block_size { self.flush_block(); } Ok(()) } fn flush_block(&mut self) {
        if self.cur_entries.is_empty() { return; }
        let (first_key, mut raw) = (self.cur_entries[0].0.clone(), BytesMut::with_capacity(self.cur_bytes + 4));
        raw.put_u32_le(self.cur_entries.len() as u32); for (k, v) in self.cur_entries.drain(..) { raw.put_u32_le(k.len() as u32); match v {
            EntryValue::Put(val) => { raw.put_u8(1); raw.put_u32_le(val.len() as u32); raw.put_slice(&k); raw.put_slice(&val); }
            EntryValue::Delete => { raw.put_u8(0); raw.put_u32_le(0); raw.put_slice(&k); } } } self.cur_bytes = 0;
        let (comp, offset) = (lz4_flex::compress_prepend_size(&raw), self.out.len() as u64);
        self.out.put_slice(&comp); self.out.put_u32_le(crc32fast::hash(&comp));
        self.index.push(BlockIndexEntry { first_internal_key: first_key, offset, len: (self.out.len() as u64 - offset) as u32 }); }
    pub fn is_empty(&self) -> bool { self.entry_count == 0 } pub fn finish(mut self) -> DbResult<BuiltSst> {
        if self.entry_count == 0 { return Err(DbError::Internal("cannot finish empty SSTable".into())); } self.flush_block();
        let meta_tail_offset = self.out.len() as u64;
        let filter_bytes = BloomFilter::from_hashes(self.bloom_hashes.into_iter(), self.bloom_bits_per_key).encode();
        let index_bytes = bincode::serialize(&self.index).map_err(|e| DbError::Internal(format!("serialize sst index: {e}")))?;
        let bounds = SstBounds { min_user_key: self.min_uk.unwrap_or_default(), max_user_key: Bytes::from(self.max_uk), min_ts: self.min_ts, max_ts: self.max_ts, entry_count: self.entry_count };
        let meta_bytes = bincode::serialize(&bounds).map_err(|e| DbError::Internal(format!("serialize sst meta: {e}")))?;
        let mut footer = BytesMut::with_capacity(FOOTER_LEN);
        for slice in [filter_bytes.as_ref(), index_bytes.as_ref(), meta_bytes.as_ref()] { let off = self.out.len() as u64;
            self.out.put_slice(slice); footer.put_u64_le(off); footer.put_u64_le(slice.len() as u64); } let crc = crc32fast::hash(&footer);
        footer.put_u32_le(crc); footer.put_u32_le(0); footer.put_slice(SST_MAGIC); self.out.put_slice(&footer);
        Ok(BuiltSst { bytes: self.out.freeze(), meta_tail_offset, bounds, tenant_bytes: self.tenant_bytes }) } }
pub fn decode_data_block(raw_block: &[u8]) -> DbResult<DecodedBlock> {
    if raw_block.len() < 4 { return Err(DbError::Corruption("sst block < 4 bytes".into())); } let plen = raw_block.len() - 4;
    if u32::from_le_bytes(raw_block[plen..].try_into().unwrap()) != crc32fast::hash(&raw_block[..plen]) { return Err(DbError::Corruption("sst block crc32 mismatch".into())); }
    let decomp = lz4_flex::decompress_size_prepended(&raw_block[..plen]).map_err(|e| DbError::Corruption(format!("sst block lz4 decompress: {e}")))?;
    if decomp.len() < 4 { return Err(DbError::Corruption("decompressed sst block < 4 bytes".into())); } let buf = Bytes::from(decomp);
    let count = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    if count > (buf.len() - 4) / 9 { return Err(DbError::Corruption("sst block entry count exceeds payload bounds".into())); }
    let (mut pos, mut entries) = (4usize, Vec::with_capacity(count)); for _ in 0..count {
        if pos + 9 > buf.len() { return Err(DbError::Corruption("truncated sst block entry header".into())); }
        let (klen, tag, vlen) = (u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize, buf[pos + 4], u32::from_le_bytes(buf[pos + 5..pos + 9].try_into().unwrap()) as usize);
        pos += 9;
        let payload_end = pos.checked_add(klen).and_then(|p| p.checked_add(vlen)).ok_or_else(|| DbError::Corruption("sst block entry length overflow".into()))?;
        if payload_end > buf.len() { return Err(DbError::Corruption("truncated sst block entry payload".into())); }
        let key = buf.slice(pos..pos + klen); pos += klen; let val = match tag {
            1 => { let v = buf.slice(pos..pos + vlen); pos += vlen; EntryValue::Put(v) } 0 if vlen == 0 => EntryValue::Delete,
            _ => return Err(DbError::Corruption(format!("invalid sst entry tag {tag} (vlen={vlen})"))), }; entries.push((key, val)); }
    Ok(DecodedBlock { approx_bytes: buf.len() + entries.len() * 48, entries }) }
fn parse_tail(sst_meta: &SstMeta, sst_id_num: u128, tail: &Bytes, base: u64) -> DbResult<SstFooterMeta> {
    if tail.len() < FOOTER_LEN { return Err(DbError::Corruption("sst tail smaller than footer".into())); }
    let footer = &tail[tail.len() - FOOTER_LEN..];
    if &footer[56..64] != SST_MAGIC { return Err(DbError::Corruption("invalid sst magic".into())); }
    if u32::from_le_bytes(footer[48..52].try_into().unwrap()) != crc32fast::hash(&footer[0..48]) { return Err(DbError::Corruption("sst footer crc mismatch".into())); }
    let u64_at = |o: usize| u64::from_le_bytes(footer[o..o + 8].try_into().unwrap());
    let slice_rel = |off: u64, len: u64| -> DbResult<Bytes> {
        let s = off.checked_sub(base).ok_or_else(|| DbError::Corruption("sst tail offset underflow".into()))? as usize;
        let e = s.checked_add(len as usize).ok_or_else(|| DbError::Corruption("sst tail len overflow".into()))?;
        if e > tail.len() - FOOTER_LEN { return Err(DbError::Corruption("sst tail slice out of bounds".into())); } Ok(tail.slice(s..e)) };
    Ok(SstFooterMeta { sst_id_num, sst_id: Arc::from(sst_meta.id.as_str()), sst_path: Arc::from(sst_meta.path.as_str()),
        bloom: BloomFilter::decode(slice_rel(u64_at(0), u64_at(8))?)?,
        index: bincode::deserialize(&slice_rel(u64_at(16), u64_at(24))?).map_err(|e| DbError::Corruption(format!("decode sst index: {e}")))?,
        bounds: bincode::deserialize(&slice_rel(u64_at(32), u64_at(40))?).map_err(|e| DbError::Corruption(format!("decode sst meta: {e}")))?,
        }) }
#[derive(Clone)] pub struct SstReader { footer: Arc<SstFooterMeta>, store: ObjectStoreClient, cache: TieredCache }
pub struct SstCursor { reader: SstReader, next_blk: usize, start_uk: Option<Bytes>, end_uk: Option<Bytes>, cur_blk: Option<Arc<DecodedBlock>>, entry_idx: usize }
impl SstCursor { pub async fn next_internal(&mut self, skip_uk: Option<&[u8]>) -> DbResult<Option<(Bytes, EntryValue)>> { loop {
            if let Some(blk) = &self.cur_blk { while self.entry_idx < blk.entries.len() { let (k, v) = &blk.entries[self.entry_idx];
            self.entry_idx += 1; let (uk, _) = decode_mvcc_key(k)?;
            if let Some(end) = &self.end_uk && uk >= end.as_ref() { self.cur_blk = None; self.next_blk = self.reader.footer.index.len(); return Ok(None); }
            if !skip_uk.is_some_and(|s| uk == s) { return Ok(Some((k.clone(), v.clone()))); } } self.cur_blk = None; }
            if self.next_blk >= self.reader.footer.index.len() { return Ok(None); } let bmeta = &self.reader.footer.index[self.next_blk];
            if let Some(end) = &self.end_uk && cmp_internal_key_parts(&bmeta.first_internal_key, end, u64::MAX) != Ordering::Less {
            self.next_blk = self.reader.footer.index.len(); return Ok(None); } self.next_blk += 1;
            let decoded = self.reader.read_block(bmeta).await?;
            self.entry_idx = match self.start_uk.take() { Some(s) => decoded.entries.partition_point(|(k, _)| cmp_internal_key_parts(k, &s, u64::MAX) == Ordering::Less), None => 0 };
            self.cur_blk = Some(decoded); } } }
pub struct SstRevCursor { reader: SstReader, start_uk: Bytes, hi_uk: Bytes, read_ts: Lsn, cur_blk_idx: Option<usize>, cur_blk: Option<Arc<DecodedBlock>>, exhausted: bool }
impl SstRevCursor { pub async fn prev_visible(&mut self, below_uk: Option<&[u8]>) -> DbResult<Option<(Bytes, Lsn, EntryValue)>> {
        if self.exhausted { return Ok(None); }
        if let Some(b) = below_uk && b < self.hi_uk.as_ref() { self.hi_uk = Bytes::copy_from_slice(b); } loop {
            if self.hi_uk <= self.start_uk || self.hi_uk.as_ref() <= self.reader.footer.bounds.min_user_key.as_ref() { self.exhausted = true; return Ok(None); }
            let idx = &self.reader.footer.index;
            let cand_cnt = idx.partition_point(|b| cmp_internal_key_parts(&b.first_internal_key, &self.hi_uk, u64::MAX) == Ordering::Less);
            if cand_cnt == 0 { self.exhausted = true; return Ok(None); } let blk_idx = cand_cnt - 1;
            if self.cur_blk_idx != Some(blk_idx) { self.cur_blk = Some(self.reader.read_block(&idx[blk_idx]).await?); self.cur_blk_idx = Some(blk_idx); }
            let blk = self.cur_blk.as_ref().unwrap();
            let end_pos = blk.entries.partition_point(|(k, _)| cmp_internal_key_parts(k, &self.hi_uk, u64::MAX) == Ordering::Less);
            if end_pos == 0 { self.exhausted = true; return Ok(None); } let (last_k, _) = &blk.entries[end_pos - 1];
            let (cand_uk, _) = decode_mvcc_key(last_k)?; if cand_uk < self.start_uk.as_ref() { self.exhausted = true; return Ok(None); }
            let uk_bytes = last_k.slice(..cand_uk.len()); self.hi_uk = uk_bytes.clone();
            let (first_uk, _) = decode_mvcc_key(&blk.entries[0].0)?; if blk_idx > 0 && first_uk == uk_bytes.as_ref() {
            if let Some((ts, val)) = self.reader.get_latest_visible(&uk_bytes, self.read_ts).await? { return Ok(Some((uk_bytes, ts, val))); }
            } else {
            let pos = blk.entries[..end_pos].partition_point(|(k, _)| cmp_internal_key_parts(k, &uk_bytes, self.read_ts) == Ordering::Less);
            if let Some((k, v)) = blk.entries.get(pos).filter(|_| pos < end_pos) { let (ek, ts) = decode_mvcc_key(k)?;
            if ek == uk_bytes.as_ref() && ts <= self.read_ts { return Ok(Some((uk_bytes, ts, v.clone()))); } } } } } }
pub(crate) struct PointLookup<'a> {
    user_key: &'a [u8],
    read_ts: Lsn,
    hashes: (u64, u64),
}
impl<'a> PointLookup<'a> {
    pub(crate) fn new(user_key: &'a [u8], read_ts: Lsn) -> Self {
        Self { user_key, read_ts, hashes: crate::bloom::double_hash(user_key) }
    }
}
impl SstFooterMeta {
    async fn read_block(&self, store: &ObjectStoreClient, cache: &TieredCache, entry: &BlockIndexEntry,
        hash: Option<u64>,
    ) -> DbResult<(Arc<DecodedBlock>, Option<usize>)> {
        let key = BlockCacheKey { sst_id: self.sst_id_num, offset: entry.offset };
        if let Some(hit) = cache.get_block(key, hash) { return Ok(hit); }
        if let Some(raw) = cache.get_raw_l2(&self.sst_id, entry.offset).await { if let Ok(dec) = decode_data_block(&raw) {
            let decoded = Arc::new(dec); cache.put_decoded(key, &self.sst_id, decoded.clone(), None); return Ok((decoded, None)); }
            cache.evict_l2(&self.sst_id, entry.offset).await; }
        let raw = store.get_range(&self.sst_path, entry.offset, entry.offset + entry.len as u64).await?;
        let decoded = Arc::new(decode_data_block(&raw)?); cache.put_decoded(key, &self.sst_id, decoded.clone(), Some(raw));
        Ok((decoded, None)) }

    pub(crate) async fn lookup(
        &self, store: &ObjectStoreClient, cache: &TieredCache, point: &PointLookup<'_>,
    ) -> DbResult<Option<(Lsn, EntryValue)>> {
        let PointLookup { user_key, read_ts, hashes } = *point;
        if user_key < self.bounds.min_user_key.as_ref() || user_key > self.bounds.max_user_key.as_ref()
            || !self.bloom.may_contain_hashes(hashes) || self.index.is_empty()
        {
            return Ok(None);
        }
        let start = self.index.partition_point(|b| {
            cmp_internal_key_parts(&b.first_internal_key, user_key, read_ts) != Ordering::Greater
        }).saturating_sub(1);
        // Versions of one key can span blocks. The first candidate may
        // end with a newer version and the next start with a visible one.
        for blk in self.index[start..].iter().take(2) {
            let (decoded, hint) = self.read_block(store, cache, blk, Some(hashes.0)).await?;
            // The hint is for the first version in this block. Never use a
            // hash as proof of equality, or let a newer version hide history.
            if let Some(pos) = hint {
                let (raw, value) = &decoded.entries[pos];
                let (key, ts) = decode_mvcc_key(raw)?;
                if key == user_key && ts <= read_ts { return Ok(Some((ts, value.clone()))); }
            }
            let pos = decoded.entries.partition_point(|(k, _)| {
                cmp_internal_key_parts(k, user_key, read_ts) == Ordering::Less
            });
            if let Some((k, v)) = decoded.entries.get(pos) {
                let (ek, ts) = decode_mvcc_key(k)?;
                if ek == user_key && ts <= read_ts { return Ok(Some((ts, v.clone()))); }
                if ek > user_key { return Ok(None); }
            }
        }
        Ok(None)
    }
}
impl SstReader {
    pub(crate) async fn cache_uploaded(cache: &TieredCache, sst: &SstMeta, bytes: &Bytes) -> DbResult<()> {
        let id = sst_id_key(&sst.id);
        let tail = bytes.get(sst.meta_tail_offset as usize..)
            .ok_or_else(|| DbError::Corruption("missing SST tail".into()))?;
        // Both the Bloom filter and each block may outlive the rest of this
        // file. A slice here would pin an entire SST until its last eviction.
        let footer = parse_tail(sst, id, &Bytes::copy_from_slice(tail), sst.meta_tail_offset)?;
        for (index, entry) in footer.index.iter().enumerate() {
            if index > 0 && index % 64 == 0 { tokio::task::yield_now().await; }
            let block = bytes.get(entry.offset as usize..)
                .and_then(|s| s.get(..entry.len as usize))
                .ok_or_else(|| DbError::Corruption("invalid SST block range".into()))?;
            cache.put_encoded(BlockCacheKey { sst_id: id, offset: entry.offset }, Bytes::copy_from_slice(block));
        }
        cache.put_meta(id, Arc::new(footer));
        Ok(())
    }

    pub async fn open(store: ObjectStoreClient, cache: TieredCache, sst_meta: &SstMeta, small_bytes: usize) -> DbResult<Self> {
        let footer = Self::load_footer(&store, &cache, sst_meta, small_bytes).await?;
        Ok(Self { footer, store, cache })
    }
    pub(crate) async fn load_footer(
        store: &ObjectStoreClient, cache: &TieredCache, sst_meta: &SstMeta, small_bytes: usize,
    ) -> DbResult<Arc<SstFooterMeta>> {
        let id_num = sst_id_key(&sst_meta.id); if let Some(footer) = cache.get_meta(id_num) { return Ok(footer); }
        let footer = if sst_meta.file_size <= small_bytes as u64 {
            let full = store.get(&sst_meta.path).await?.ok_or_else(|| DbError::Storage(format!("missing SST '{}'", sst_meta.path)))?;
            let tail_off = usize::try_from(sst_meta.meta_tail_offset).map_err(|_| DbError::Corruption("sst meta_tail_offset overflow".into()))?;
            if tail_off > full.len() { return Err(DbError::Corruption("truncated SST file before meta tail".into())); }
            let parsed = parse_tail(sst_meta, id_num, &full.slice(tail_off..), sst_meta.meta_tail_offset)?; for b in &parsed.index {
            let start = usize::try_from(b.offset).map_err(|_| DbError::Corruption("sst block offset overflow".into()))?;
            let end = start.checked_add(b.len as usize).ok_or_else(|| DbError::Corruption("sst block end overflow".into()))?;
            if end > full.len() { return Err(DbError::Corruption("sst block index exceeds file length".into())); }
            let raw = full.slice(start..end);
            if let Ok(decoded) = decode_data_block(&raw) { cache.put_decoded(BlockCacheKey { sst_id: id_num, offset: b.offset }, &sst_meta.id, Arc::new(decoded), Some(raw)); }
            } Arc::new(parsed) } else {
            Arc::new(parse_tail(sst_meta, id_num, &store.get_range(&sst_meta.path, sst_meta.meta_tail_offset, sst_meta.file_size).await?, sst_meta.meta_tail_offset)?)
            }; cache.put_meta(id_num, footer.clone()); Ok(footer) }
    async fn read_block(&self, entry: &BlockIndexEntry) -> DbResult<Arc<DecodedBlock>> {
        Ok(self.footer.read_block(&self.store, &self.cache, entry, None).await?.0)
    }
    pub async fn get_latest_visible(&self, user_key: &[u8], read_ts: Lsn) -> DbResult<Option<(Lsn, EntryValue)>> {
        self.footer.lookup(&self.store, &self.cache, &PointLookup::new(user_key, read_ts)).await
    }
    pub async fn scan_range(&self, start: &[u8], end: &[u8], read_ts: Lsn) -> DbResult<Vec<(Bytes, Lsn, EntryValue)>> {
        self.scan_range_limit(start, end, read_ts, None, false, |_, _| false).await }
    pub async fn scan_range_limit(&self, start: &[u8], end: &[u8], read_ts: Lsn, limit: Option<usize>, puts_only: bool, mut skip: impl FnMut(&[u8], Lsn) -> bool) -> DbResult<Vec<(Bytes, Lsn, EntryValue)>> {
        if limit == Some(0) || end <= self.footer.bounds.min_user_key.as_ref() || start > self.footer.bounds.max_user_key.as_ref() { return Ok(Vec::new()); }
        let idx = &self.footer.index;
        let start_blk = idx.partition_point(|b| cmp_internal_key_parts(&b.first_internal_key, start, u64::MAX) != Ordering::Greater).saturating_sub(1);
        let (mut out, mut last_uk): (Vec<(Bytes, Lsn, EntryValue)>, Option<Bytes>) = (Vec::new(), None); for blk in &idx[start_blk..] {
            if cmp_internal_key_parts(&blk.first_internal_key, end, u64::MAX) != Ordering::Less { break; }
            for (k, v) in &self.read_block(blk).await?.entries { let (uk, ts) = decode_mvcc_key(k)?; if uk >= end { return Ok(out); }
            if uk >= start && ts <= read_ts && last_uk.as_deref() != Some(uk) { let sliced = k.slice(..uk.len());
            last_uk = Some(sliced.clone()); if !skip(uk, ts) && !(puts_only && matches!(v, EntryValue::Delete)) {
            out.push((sliced, ts, v.clone())); if limit.is_some_and(|l| out.len() >= l) { return Ok(out); } } } } } Ok(out) }
    pub async fn scan_puts_budgeted(&self, start: &[u8], end: &[u8], read_ts: Lsn, max_rows: usize, max_bytes: usize, mut skip: impl FnMut(&[u8], Lsn) -> bool) -> DbResult<(Vec<(Bytes, Bytes)>, bool)> {
        if max_rows == 0 || start >= end || end <= self.footer.bounds.min_user_key.as_ref() || start > self.footer.bounds.max_user_key.as_ref() { return Ok((Vec::new(), false)); }
        let idx = &self.footer.index;
        let start_blk = idx.partition_point(|b| cmp_internal_key_parts(&b.first_internal_key, start, u64::MAX) != Ordering::Greater).saturating_sub(1);
        let (mut out, mut last_uk, mut used_bytes): (Vec<(Bytes, Bytes)>, Option<Bytes>, usize) = (Vec::with_capacity(max_rows.min(1024)), None, 0);
        for blk in &idx[start_blk..] {
            if cmp_internal_key_parts(&blk.first_internal_key, end, u64::MAX) != Ordering::Less { break; }
            for (k, v) in &self.read_block(blk).await?.entries {
                let (uk, ts) = decode_mvcc_key(k)?;
                if uk >= end { return Ok((out, false)); }
                if uk >= start && ts <= read_ts && last_uk.as_deref() != Some(uk) {
                    let sliced = k.slice(..uk.len());
                    last_uk = Some(sliced.clone());
                    if !skip(uk, ts) && let EntryValue::Put(val) = v {
                        let entry_bytes = sliced.len().saturating_add(val.len()).saturating_add(64);
                        if !out.is_empty() && (out.len() >= max_rows || used_bytes.saturating_add(entry_bytes) > max_bytes) {
                            return Ok((out, true));
                        }
                        used_bytes = used_bytes.saturating_add(entry_bytes);
                        out.push((sliced, val.clone()));
                    }
                }
            }
        }
        Ok((out, false))
    }
    pub fn into_cursor_all(self) -> SstCursor { SstCursor { reader: self, next_blk: 0, start_uk: None, end_uk: None, cur_blk: None, entry_idx: 0 } }
    pub fn into_cursor_range(self, start: &[u8], end: &[u8]) -> SstCursor { let idx_len = self.footer.index.len();
        if start >= end || end <= self.footer.bounds.min_user_key.as_ref() || start > self.footer.bounds.max_user_key.as_ref() {
            return SstCursor { reader: self, next_blk: idx_len, start_uk: None, end_uk: None, cur_blk: None, entry_idx: 0 }; }
        let start_blk = self.footer.index.partition_point(|b| cmp_internal_key_parts(&b.first_internal_key, start, u64::MAX) != Ordering::Greater).saturating_sub(1);
        SstCursor { reader: self, next_blk: start_blk, start_uk: Some(Bytes::copy_from_slice(start)), end_uk: Some(Bytes::copy_from_slice(end)), cur_blk: None, entry_idx: 0 }
        } pub fn into_cursor_range_rev(self, start: &[u8], end: &[u8], read_ts: Lsn) -> SstRevCursor {
        let exhausted = start >= end || self.footer.index.is_empty() || end <= self.footer.bounds.min_user_key.as_ref() || start > self.footer.bounds.max_user_key.as_ref();
        SstRevCursor { reader: self, start_uk: Bytes::copy_from_slice(start), hi_uk: Bytes::copy_from_slice(end), read_ts, cur_blk_idx: None, cur_blk: None, exhausted }
        } }
