use crate::bloom::BloomFilter;
use crate::cache::{BlockCacheKey as Bck, TieredCache as Tc, sst_id_key};
use crate::manifest::{SstClipMeta as Scm, SstMeta as Sm};
use crate::memtable::{EntryValue as Ev, MemCursor, tenant_data_entry_bytes};
use crate::prelude::*;
use crate::store::ObjectStoreClient as Osc;
use crate::{de_exact, push_budget, u32_le, u64_le};
use bytes::{BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use simpledb_common::TenantId as Tid;
use simpledb_common::codec::{InternalKey, cmp_internal_key_parts as cmp_ik, decode_mvcc_key, extract_tenant_id};
use std::{borrow::Cow, cmp::Reverse, collections::{BTreeMap, BinaryHeap}};
const SST_MAGIC_V1: &[u8; 8] = b"SMDBSST1";
const SST_MAGIC_V2: &[u8; 8] = b"SMDBSST2";
const SST_MAGIC_V3: &[u8; 8] = b"SMDBSST3";
const ZM_TRAILER_MAGIC: &[u8; 4] = b"ZM01";
const FOOTER_LEN: usize = 64;
const MAX_ZONEMAP_COLS: usize = 16;

/// Stage 4: Block-level Min/Max envelope for numeric/date columns inside an SST v3 data block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ColMinMax {
    I64(i64, i64),
    Date(i32, i32),
    Timestamp(i64, i64),
    Dec { min: i128, max: i128, scale: u8 },
}

/// Stage 4: Per-block Zone Map persisted in SST v3 footer tail.
///
/// MVCC safety invariant: `has_non_pure_row == true` disables skipping for the block whenever ANY
/// entry is a storage tombstone, MVCC delete/rollback/lock/DataRef, or non-row key. Furthermore,
/// `SstCursor` ONLY applies Zone Maps on bottom-most non-overlapping SSTs so upper-level updates
/// can NEVER be skipped to unmask stale older versions in deeper levels.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BlockZoneMap {
    pub has_non_pure_row: bool,
    pub cols: Vec<(u16, ColMinMax)>,
}

/// Stage 4: Conjunctive range predicate tested against `BlockZoneMap` before reading/decompressing
/// an SST v3 data block.
#[derive(Debug, Clone)]
pub enum ZoneMapPred {
    I64Range { col_idx: u16, lo: Option<(i64, bool)>, hi: Option<(i64, bool)> },
    DateRange { col_idx: u16, lo: Option<(i32, bool)>, hi: Option<(i32, bool)> },
    TimestampRange { col_idx: u16, lo: Option<(i64, bool)>, hi: Option<(i64, bool)> },
    DecRange {
        col_idx: u16,
        /// `(mantissa, scale, inclusive)` for exact decimal bound comparison without `rust_decimal` dep.
        lo: Option<(i128, u8, bool)>,
        hi: Option<(i128, u8, bool)>,
    },
}

/// Stage 4: Optional scan configuration controlling block-cache pollution guard and ZoneMap skipping.
#[derive(Clone, Default)]
pub struct ScanOpts {
    /// Reuse L1 if hot, but bypass L1/L2 insertion on miss (prevents OLAP scans from evicting OLTP cache).
    pub bypass_cache: bool,
    /// Conjunctive block-level ZoneMap predicates for bottom-most disjoint SSTs.
    pub zone_preds: Option<Arc<[ZoneMapPred]>>,
    /// Optional counter incremented for every SST v3 data block skipped by ZoneMaps.
    pub zonemap_blocks_skipped: Option<Arc<std::sync::atomic::AtomicU64>>,
}

#[derive(Clone, Copy)]
enum ZoneColAcc {
    Empty,
    I64(i64, i64),
    Date(i32, i32),
    Timestamp(i64, i64),
    Dec { min: i128, max: i128, scale: u8 },
    Invalid,
}

const ZM_POW10: [i128; 19] = [
    1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000,
    10_000_000_000, 100_000_000_000, 1_000_000_000_000, 10_000_000_000_000, 100_000_000_000_000,
    1_000_000_000_000_000, 10_000_000_000_000_000, 100_000_000_000_000_000,
    1_000_000_000_000_000_000,
];

fn build_block_zonemap(entries: &[(B, Ev)]) -> BlockZoneMap {
    use simpledb_common::codec::{MVCC_SUBTAG_ROW, cell_tags, is_mvcc_write_key};
    let mut accs = [ZoneColAcc::Empty; MAX_ZONEMAP_COLS];
    let mut max_seen_col = 0usize;
    let mut has_non_pure_row = false;

    for (ik, ev) in entries {
        let Ok((uk, _)) = decode_mvcc_key(ik) else {
            has_non_pure_row = true;
            break;
        };
        let Ev::Put(val_bytes) = ev else {
            has_non_pure_row = true;
            break;
        };
        if !is_mvcc_write_key(uk) || uk.get(15) != Some(&MVCC_SUBTAG_ROW) {
            has_non_pure_row = true;
            break;
        }
        let raw_row = match crate::mvcc_lock::MvccWrite::decode_ref(val_bytes.as_ref()) {
            Ok(crate::mvcc_lock::MvccWriteRef::PutInline(r)) => r,
            _ => {
                has_non_pure_row = true;
                break;
            }
        };
        if raw_row.len() < 2 {
            has_non_pure_row = true;
            break;
        }
        let col_count = u16::from_le_bytes([raw_row[0], raw_row[1]]) as usize;
        let lim = col_count.min(MAX_ZONEMAP_COLS);
        max_seen_col = max_seen_col.max(lim);
        let mut pos = 2usize;
        for ci in 0..lim {
            let Some(&tag) = raw_row.get(pos) else {
                has_non_pure_row = true;
                break;
            };
            pos += 1;
            match tag {
                cell_tags::NULL => {}
                cell_tags::BOOL => pos += 1,
                cell_tags::DATE => {
                    let Some(sl) = raw_row.get(pos..pos + 4) else { has_non_pure_row = true; break; };
                    let v = i32::from_le_bytes(sl.try_into().unwrap());
                    pos += 4;
                    accs[ci] = match accs[ci] {
                        ZoneColAcc::Empty => ZoneColAcc::Date(v, v),
                        ZoneColAcc::Date(mn, mx) => ZoneColAcc::Date(mn.min(v), mx.max(v)),
                        _ => ZoneColAcc::Invalid,
                    };
                }
                cell_tags::INT64 => {
                    let Some(sl) = raw_row.get(pos..pos + 8) else { has_non_pure_row = true; break; };
                    let v = i64::from_le_bytes(sl.try_into().unwrap());
                    pos += 8;
                    accs[ci] = match accs[ci] {
                        ZoneColAcc::Empty => ZoneColAcc::I64(v, v),
                        ZoneColAcc::I64(mn, mx) => ZoneColAcc::I64(mn.min(v), mx.max(v)),
                        _ => ZoneColAcc::Invalid,
                    };
                }
                cell_tags::TIMESTAMP => {
                    let Some(sl) = raw_row.get(pos..pos + 8) else { has_non_pure_row = true; break; };
                    let v = i64::from_le_bytes(sl.try_into().unwrap());
                    pos += 8;
                    accs[ci] = match accs[ci] {
                        ZoneColAcc::Empty => ZoneColAcc::Timestamp(v, v),
                        ZoneColAcc::Timestamp(mn, mx) => ZoneColAcc::Timestamp(mn.min(v), mx.max(v)),
                        _ => ZoneColAcc::Invalid,
                    };
                }
                cell_tags::UINT64 | cell_tags::FLOAT64 => {
                    pos += 8;
                    accs[ci] = ZoneColAcc::Invalid;
                }
                10 /* CELL_JSONB_BLOB_REF */ => {
                    pos += 14;
                    accs[ci] = ZoneColAcc::Invalid;
                }
                cell_tags::DECIMAL => {
                    let Some(sl) = raw_row.get(pos..pos + 16) else { has_non_pure_row = true; break; };
                    pos += 16;
                    let b: [u8; 16] = sl.try_into().unwrap();
                    if let Some((m, s)) = simpledb_common::codec::decode_raw_decimal_parts(b)
                        && s <= 18
                    {
                        accs[ci] = match accs[ci] {
                            ZoneColAcc::Empty => ZoneColAcc::Dec { min: m, max: m, scale: s },
                            ZoneColAcc::Dec { min, max, scale } => {
                                if s == scale {
                                    ZoneColAcc::Dec { min: min.min(m), max: max.max(m), scale }
                                } else if s < scale {
                                    match m.checked_mul(ZM_POW10[(scale - s) as usize]) {
                                        Some(am) => ZoneColAcc::Dec { min: min.min(am), max: max.max(am), scale },
                                        None => ZoneColAcc::Invalid,
                                    }
                                } else {
                                    let f = ZM_POW10[(s - scale) as usize];
                                    match (min.checked_mul(f), max.checked_mul(f)) {
                                        (Some(amn), Some(amx)) => ZoneColAcc::Dec { min: amn.min(m), max: amx.max(m), scale: s },
                                        _ => ZoneColAcc::Invalid,
                                    }
                                }
                            }
                            _ => ZoneColAcc::Invalid,
                        };
                    } else {
                        accs[ci] = ZoneColAcc::Invalid;
                    }
                }
                cell_tags::STRING | cell_tags::BYTES | cell_tags::ENUM | 9 | 13 => {
                    let Some(ls) = raw_row.get(pos..pos + 4) else { has_non_pure_row = true; break; };
                    let len = u32::from_le_bytes(ls.try_into().unwrap()) as usize;
                    pos = pos.saturating_add(4).saturating_add(len);
                    accs[ci] = ZoneColAcc::Invalid;
                }
                _ => {
                    has_non_pure_row = true;
                    break;
                }
            }
        }
        if has_non_pure_row {
            break;
        }
    }

    if has_non_pure_row {
        return BlockZoneMap { has_non_pure_row: true, cols: Vec::new() };
    }
    let mut cols = Vec::new();
    for (ci, acc) in accs.iter().take(max_seen_col).enumerate() {
        match *acc {
            ZoneColAcc::I64(mn, mx) => cols.push((ci as u16, ColMinMax::I64(mn, mx))),
            ZoneColAcc::Date(mn, mx) => cols.push((ci as u16, ColMinMax::Date(mn, mx))),
            ZoneColAcc::Timestamp(mn, mx) => cols.push((ci as u16, ColMinMax::Timestamp(mn, mx))),
            ZoneColAcc::Dec { min, max, scale } => cols.push((ci as u16, ColMinMax::Dec { min, max, scale })),
            ZoneColAcc::Empty | ZoneColAcc::Invalid => {}
        }
    }
    BlockZoneMap { has_non_pure_row: false, cols }
}

impl BlockZoneMap {
    /// Returns `false` ONLY when it is mathematically impossible for ANY entry in this block
    /// to satisfy all conjunctive predicates in `preds`.
    #[inline]
    pub fn may_match(&self, preds: &[ZoneMapPred]) -> bool {
        if self.has_non_pure_row || preds.is_empty() {
            return true;
        }
        for pred in preds {
            match pred {
                ZoneMapPred::I64Range { col_idx, lo, hi } => {
                    let Some((_, ColMinMax::I64(mn, mx))) = self.cols.iter().find(|(c, _)| c == col_idx) else {
                        continue;
                    };
                    if let Some((l, inc)) = *lo
                        && (if inc { *mx < l } else { *mx <= l })
                    {
                        return false;
                    }
                    if let Some((h, inc)) = *hi
                        && (if inc { *mn > h } else { *mn >= h })
                    {
                        return false;
                    }
                }
                ZoneMapPred::DateRange { col_idx, lo, hi } => {
                    let Some((_, ColMinMax::Date(mn, mx))) = self.cols.iter().find(|(c, _)| c == col_idx) else {
                        continue;
                    };
                    if let Some((l, inc)) = *lo
                        && (if inc { *mx < l } else { *mx <= l })
                    {
                        return false;
                    }
                    if let Some((h, inc)) = *hi
                        && (if inc { *mn > h } else { *mn >= h })
                    {
                        return false;
                    }
                }
                ZoneMapPred::TimestampRange { col_idx, lo, hi } => {
                    let Some((_, ColMinMax::Timestamp(mn, mx))) = self.cols.iter().find(|(c, _)| c == col_idx) else {
                        continue;
                    };
                    if let Some((l, inc)) = *lo
                        && (if inc { *mx < l } else { *mx <= l })
                    {
                        return false;
                    }
                    if let Some((h, inc)) = *hi
                        && (if inc { *mn > h } else { *mn >= h })
                    {
                        return false;
                    }
                }
                ZoneMapPred::DecRange { col_idx, lo, hi } => {
                    let Some((_, ColMinMax::Dec { min, max, scale })) = self.cols.iter().find(|(c, _)| c == col_idx) else {
                        continue;
                    };
                    let cmp_dec = |am: i128, asc: u8, bm: i128, bsc: u8| -> Option<std::cmp::Ordering> {
                        if asc == bsc {
                            Some(am.cmp(&bm))
                        } else if asc < bsc {
                            let diff = (bsc - asc) as usize;
                            let f = *ZM_POW10.get(diff)?;
                            Some(am.checked_mul(f)?.cmp(&bm))
                        } else {
                            let diff = (asc - bsc) as usize;
                            let f = *ZM_POW10.get(diff)?;
                            Some(am.cmp(&bm.checked_mul(f)?))
                        }
                    };
                    if let Some((lm, ls, inc)) = *lo
                        && let Some(ord) = cmp_dec(*max, *scale, lm, ls)
                        && (if inc { ord.is_lt() } else { ord.is_le() })
                    {
                        return false;
                    }
                    if let Some((hm, hs, inc)) = *hi
                        && let Some(ord) = cmp_dec(*min, *scale, hm, hs)
                        && (if inc { ord.is_gt() } else { ord.is_ge() })
                    {
                        return false;
                    }
                }
            }
        }
        true
    }
}

def_struct! {
    #[derive(Debug, Clone)]
    pub struct DecodedBlock { pub entries: Vec<(B, Ev)>, pub approx_bytes: usize }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct BlockIndexEntry { pub first_internal_key: B, pub offset: u64, pub len: u32 }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct SstBounds { pub min_user_key: B, pub max_user_key: B, pub min_ts: Lsn, pub max_ts: Lsn, pub entry_count: u64 }
    #[derive(Debug, Clone)]
    pub struct SstFooterMeta {
        pub sst_id_num: u128, pub sst_id: Arc<str>, pub sst_path: Arc<str>,
        pub bloom: BloomFilter, pub index: Vec<BlockIndexEntry>, pub bounds: SstBounds,
        pub zonemaps: Vec<BlockZoneMap>,
    }
    pub struct BuiltSst { pub bytes: B, pub meta_tail_offset: u64, pub bounds: SstBounds, pub tenant_bytes: BTreeMap<Tid, u64> }
}
use {BlockIndexEntry as Bie, BuiltSst as Bs, DecodedBlock as Db, SstFooterMeta as Sfm};
def_struct! {
    #[derive(Default)]
    pub struct SstBuilder(usize, usize, BytesMut, Vec<(B, Ev)>, usize, Vec<Bie>, Vec<(u64, u64)>, Option<B>, Vec<u8>, Lsn, Lsn, u64, BTreeMap<Tid, u64>, bool, Vec<BlockZoneMap>);
}
impl SstBuilder {
    def_fns! {
        pub fn new(blk_sz: usize, bpk: usize) -> Self {
            let mut s = Self::default(); (s.0, s.1, s.2, s.9) = (blk_sz.max(4096), bpk, BytesMut::with_capacity(64 << 10), u64::MAX); s
        }
        pub(crate) fn approx_bytes(&self) -> usize { self.2.len() + self.4 }
        pub fn is_empty(&self) -> bool { self.11 == 0 }
        pub fn add(&mut self, ik: B, val: Ev) -> R<()> {
            let (uk, ts) = decode_mvcc_key(&ik)?; self.7.get_or_insert_with(|| B::copy_from_slice(uk));
            when!(self.11 == 0 || self.8 != uk => {
                self.6.push(crate::bloom::double_hash(uk));
                if simpledb_common::codec::is_mvcc_write_key(uk) {
                    let pfx = &uk[..uk.len() - 8];
                    let prev_same = simpledb_common::codec::is_mvcc_write_key(&self.8) && &self.8[..self.8.len() - 8] == pfx;
                    if !prev_same {
                        self.6.push(crate::bloom::double_hash(pfx));
                    }
                    self.13 = true;
                }
                self.8.clear(); self.8.extend_from_slice(uk);
            });
            (self.9, self.10, self.11) = (self.9.min(ts), self.10.max(ts), self.11 + 1);
            if let Some((tid, tb)) = tenant_data_entry_bytes(uk, &val) { *self.12.entry(tid).or_insert(0) += tb; }
            else if let Some(tid) = extract_tenant_id(uk) { self.12.entry(tid).or_insert(0); }
            let entry_sz = 9usize.saturating_add(ik.len()).saturating_add(val.approx_len()); bail_if!(
                4usize.saturating_add(entry_sz) > crate::wal::MAX_LZ4_DECOMPRESS_BYTES, E::QueryLimitExceeded(format!(
                    "sst entry uncompressed size {} exceeds block limit {}", 4usize.saturating_add(entry_sz), crate::wal::MAX_LZ4_DECOMPRESS_BYTES
                ))
            );
            when!(!self.3.is_empty() && 4usize.saturating_add(self.4).saturating_add(entry_sz) > crate::wal::MAX_LZ4_DECOMPRESS_BYTES => self.flush_block());
            self.4 += entry_sz; self.3.push((ik, val)); when!(self.4 >= self.0 => self.flush_block()); Ok(())
        }
        fn flush_block(&mut self) {
            ret_if!(self.3.is_empty(), ());
            let zm = build_block_zonemap(&self.3);
            let (first_internal_key, mut raw) = (self.3[0].0.clone(), BytesMut::with_capacity(self.4 + 4));
            raw.put_u32_le(self.3.len() as u32); for (k, v) in self.3.drain(..) {
                let (tag, vb) = pick!(let Ev::Put(b) = v => (1u8, b) ; (0, B::new()));
                raw.put_u32_le(k.len() as u32); raw.put_u8(tag); raw.put_u32_le(vb.len() as u32); raw.put_slice(&k); raw.put_slice(&vb);
            }
            self.4 = 0; let (comp, offset) = (lz4_flex::compress_prepend_size(&raw), self.2.len() as u64);
            self.2.put_slice(&comp); self.2.put_u32_le(crc32fast::hash(&comp));
            self.5.push(Bie { first_internal_key, offset, len: (self.2.len() as u64 - offset) as u32 });
            self.14.push(zm);
        }
        pub fn finish(mut self) -> R<Bs> {
            bail_if!(self.11 == 0, int_err("cannot finish empty SSTable")); self.flush_block();
            let meta_tail_offset = self.2.len() as u64; let flt = BloomFilter::from_hashes_with_prefix(self.6.into_iter(), self.1, self.13).encode();
            let idx = bincode::serialize(&self.5).map_err(|e| int_err(format!("sst index: {e}")))?;
            let bounds = SstBounds { min_user_key: self.7.unwrap_or_default(), max_user_key: B::from(self.8), min_ts: self.9, max_ts: self.10, entry_count: self.11 };
            let meta = bincode::serialize(&bounds).map_err(|e| int_err(format!("sst meta: {e}")))?;
            let has_zm = self.14.iter().any(|z| !z.has_non_pure_row && !z.cols.is_empty());
            let mut f = BytesMut::with_capacity(FOOTER_LEN);
            for s in [flt.as_ref(), idx.as_ref(), meta.as_ref()] { f.put_u64_le(self.2.len() as u64); self.2.put_slice(s); f.put_u64_le(s.len() as u64); }
            // Stage 4: Append optional `ZM01`-tagged block ZoneMaps right after `bounds` inside the
            // CRC-protected SMDBSST2 tail — 100% backward- AND forward-compatible with SMDBSST2 readers!
            if has_zm {
                let zms = bincode::serialize(&self.14).map_err(|e| int_err(format!("sst zonemaps: {e}")))?;
                self.2.put_slice(ZM_TRAILER_MAGIC);
                self.2.put_slice(&zms);
            }
            let tail_crc = crc32fast::hash(&self.2[meta_tail_offset as usize..]);
            f.put_u32_le(crc32fast::hash(&f)); f.put_u32_le(tail_crc); f.put_slice(SST_MAGIC_V2); self.2.put_slice(&f);
            Ok(Bs { bytes: self.2.freeze(), meta_tail_offset, bounds, tenant_bytes: self.12 })
        }
    }
}
def_fns! {
    pub fn decode_data_block(raw: &[u8]) -> R<Db> {
    bail_if!(raw.len() < 4, cor("sst block < 4 bytes")); let plen = raw.len() - 4;
    bail_if!(u32_le(raw, plen) != crc32fast::hash(&raw[..plen]), cor("sst block crc32 mismatch"));
    let dec = crate::wal::decompress_bounded(&raw[..plen], crate::wal::MAX_LZ4_DECOMPRESS_BYTES, "sst lz4")?;
    bail_if!(dec.len() < 4, cor("decompressed sst block < 4 bytes")); let (count, buf) = (u32_le(&dec, 0) as usize, B::from(dec));
    bail_if!(count > (buf.len() - 4) / 9, cor("sst block entry count overflow")); let (mut pos, mut entries) = (4usize, Vec::with_capacity(count));
    for _ in 0..count {
        bail_if!(pos + 9 > buf.len(), cor("truncated sst block entry header"));
        let (kl, tag, vl) = (u32_le(&buf, pos) as usize, buf[pos + 4], u32_le(&buf, pos + 5) as usize); pos += 9;
        let end = pos.checked_add(kl).and_then(|p| p.checked_add(vl)).ok_or_else(|| cor("sst overflow"))?;
        bail_if!(end > buf.len(), cor("truncated sst entry payload")); let key = buf.slice(pos..pos + kl); pos += kl; let val = match (tag, vl) {
            (1, _) => { pos += vl; Ev::Put(buf.slice(pos - vl..pos)) }
            (0, 0) => Ev::Delete, _ => return Err(cor(format!("invalid sst tag {tag} (vlen={vl})"))),
        }; entries.push((key, val));
    }
    bail_if!(pos != buf.len(), cor("trailing bytes in sst block")); Ok(Db { approx_bytes: buf.len() + entries.len() * 48, entries })
    }
    fn parse_tail(sst: &Sm, id: u128, tail: &B, base: u64) -> R<Sfm> {
        bail_if!(tail.len() < FOOTER_LEN, cor("sst tail too small")); let f = &tail[tail.len() - FOOTER_LEN..];
        let version: u8 = if &f[56..64] == SST_MAGIC_V3 { 3 } else if &f[56..64] == SST_MAGIC_V2 { 2 } else if &f[56..64] == SST_MAGIC_V1 { 1 } else { return Err(cor("invalid sst magic")); };
        bail_if!(u32_le(f, 48) != crc32fast::hash(&f[0..48]), cor("sst footer crc mismatch")); let body_end = tail.len() - FOOTER_LEN; if version >= 2 {
            let s = usize::try_from(u64_le(f, 0).checked_sub(base).ok_or_else(|| cor("sst tail underflow"))?).map_err(|_| cor("sst tail overflow"))?;
            bail_if!(s > body_end || u32_le(f, 52) != crc32fast::hash(&tail[s..body_end]), cor("sst tail crc mismatch"));
        }
        let part_range = |i: usize| -> R<(usize, usize)> {
            let s = usize::try_from(u64_le(f, i).checked_sub(base).ok_or_else(|| cor("sst tail underflow"))?).map_err(|_| cor("sst tail overflow"))?;
            let len = usize::try_from(u64_le(f, i + 8)).map_err(|_| cor("sst tail overflow"))?;
            let e = s.checked_add(len).ok_or_else(|| cor("sst tail overflow"))?; bail_if!(e > body_end, cor("sst tail out of bounds"));
            Ok((s, e))
        };
        let (fs, fe) = part_range(0)?;
        let (is, ie) = part_range(16)?;
        let (bs, be) = part_range(32)?;
        let index: Vec<Bie> = de_exact(&tail.slice(is..ie)).ok_or_else(|| cor("sst index: corrupt or trailing bytes"))?;
        let bounds: SstBounds = de_exact(&tail.slice(bs..be)).ok_or_else(|| cor("sst meta: corrupt or trailing bytes"))?;
        let zonemaps: Vec<BlockZoneMap> = if version >= 2 && be < body_end {
            let extra = &tail[be..body_end];
            let payload = if version >= 3 {
                extra
            } else if extra.len() >= 4 && &extra[..4] == ZM_TRAILER_MAGIC {
                &extra[4..]
            } else {
                &[][..]
            };
            if payload.is_empty() {
                Vec::new()
            } else {
                let zms: Vec<BlockZoneMap> = de_exact(payload).ok_or_else(|| cor("sst zonemaps: corrupt or trailing bytes"))?;
                bail_if!(zms.len() != index.len(), cor("sst zonemaps length mismatch"));
                zms
            }
        } else {
            Vec::new()
        };
        Ok(Sfm {
            sst_id_num: id, sst_id: Arc::from(sst.id.as_str()), sst_path: Arc::from(sst.path.as_str()),
            bloom: BloomFilter::decode(tail.slice(fs..fe))?, index, bounds, zonemaps,
        })
    }
}
#[derive(Clone)]
pub struct SstReader(Arc<Sfm>, Osc, Tc);
struct SstSeq(Osc, Tc, usize, Vec<Sm>, usize, Option<(B, B)>);
impl SstSeq {
    def_fns! {
        async fn next_open(&mut self, mut skip: impl FnMut(&Sm) -> bool) -> R<Option<SstReader>> {
            while self.4 < self.3.len() && skip(&self.3[self.4]) { self.4 += 1; }
            ret_if!(self.4 >= self.3.len(), Ok(None)); let meta = self.3[self.4].clone();
            self.4 += 1; Ok(Some(SstReader::open(self.0.clone(), self.1.clone(), &meta, self.2).await?))
        }
    }
}
const COMPACT_PREFETCH_BLOCKS: usize = 8;
struct CursorPrefetch {
    bypass_cache: bool,
    seq_blocks: u16,
    queue: std::collections::VecDeque<(usize, tokio::task::JoinHandle<R<Arc<Db>>>)>,
    zone_preds: Option<Arc<[ZoneMapPred]>>,
    zonemap_skipped: Option<Arc<std::sync::atomic::AtomicU64>>,
}
impl CursorPrefetch {
    fn normal() -> Self {
        Self { bypass_cache: false, seq_blocks: 0, queue: std::collections::VecDeque::new(), zone_preds: None, zonemap_skipped: None }
    }
    fn bypass() -> Self {
        Self { bypass_cache: true, seq_blocks: 0, queue: std::collections::VecDeque::new(), zone_preds: None, zonemap_skipped: None }
    }
    fn with_opts(bypass_cache: bool, zone_preds: Option<Arc<[ZoneMapPred]>>, zonemap_skipped: Option<Arc<std::sync::atomic::AtomicU64>>) -> Self {
        Self { bypass_cache, seq_blocks: 0, queue: std::collections::VecDeque::new(), zone_preds, zonemap_skipped }
    }
    fn clear(&mut self) {
        self.seq_blocks = 0;
        for (_, h) in self.queue.drain(..) { h.abort(); }
    }
}
impl Drop for CursorPrefetch {
    fn drop(&mut self) { self.clear(); }
}
def_struct! { pub struct SstCursor(Option<SstReader>, usize, Option<B>, Option<B>, Option<Arc<Db>>, usize, Option<Box<SstSeq>>, CursorPrefetch); }
impl SstCursor {
    def_fns! {
        #[allow(dead_code)]
        pub(crate) fn concat(st: Osc, ca: Tc, sm: usize, ssts: Vec<Sm>, r: Option<(&[u8], &[u8])>) -> Self {
            Self::concat_with_bypass(st, ca, sm, ssts, r, false)
        }
        pub(crate) fn concat_with_bypass(st: Osc, ca: Tc, sm: usize, ssts: Vec<Sm>, r: Option<(&[u8], &[u8])>, bypass: bool) -> Self {
            Self::concat_opts(st, ca, sm, ssts, r, bypass, None, None)
        }
        pub(crate) fn concat_opts(
            st: Osc, ca: Tc, sm: usize, ssts: Vec<Sm>, r: Option<(&[u8], &[u8])>,
            bypass: bool, zone_preds: Option<Arc<[ZoneMapPred]>>, zonemap_skipped: Option<Arc<std::sync::atomic::AtomicU64>>,
        ) -> Self {
            let rng = r.map(|(s, e)| (B::copy_from_slice(s), B::copy_from_slice(e)));
            Self(None, 0, None, None, None, 0, Some(Box::new(SstSeq(st, ca, sm, ssts, 0, rng))), CursorPrefetch::with_opts(bypass, zone_preds, zonemap_skipped))
        }
        pub fn peek(&self) -> Option<(&[u8], &Ev)> { self.4.as_ref()?.entries.get(self.5).map(|(k, v)| (k.as_ref(), v)) }
        pub async fn next_internal(&mut self, skip: Option<&[u8]>) -> R<Option<(B, Ev)>> {
            ret_if!(!self.seek_next_visible(u64::MAX, skip, false).await?, Ok(None)); let it = self.4.as_ref().unwrap().entries[self.5].clone();
            self.5 += 1; Ok(Some(it))
        }
        pub async fn seek_next_visible(&mut self, ts: Lsn, skip: Option<&[u8]>, mut st: bool) -> R<bool> {
            loop {
                when!(let Some(r) = self.try_advance_in_mem(ts, skip, st) => return r); st = false; ret_if!(!self.load_next(skip, None).await?, Ok(false));
            }
        }
        /// R1: Jump forward to the first visible entry with `user_key >= target`, using galloping
        /// search within the loaded block and index binary-search across SST blocks/files.
        pub async fn seek_ge(&mut self, target: &[u8], ts: Lsn) -> R<(bool, u64)> {
            let past_end = self.3.as_deref().is_some_and(|e| target >= e)
                || self.6.as_ref().and_then(|t| t.5.as_ref()).is_some_and(|(_, e)| target >= e.as_ref());
            if past_end {
                self.7.clear();
                (self.4, self.0, self.6) = (None, None, None);
                return Ok((false, 0));
            }
            let mut blocks_skipped = 0u64;
            if let Some(ref blk) = self.4 && self.5 < blk.entries.len() {
                if let Ok((uk, kts)) = decode_mvcc_key(&blk.entries[self.5].0) && uk >= target {
                    if self.3.as_deref().is_some_and(|e| uk >= e) {
                        self.7.clear();
                        (self.4, self.0, self.6) = (None, None, None);
                        return Ok((false, 0));
                    }
                    if kts <= ts {
                        return Ok((true, 0));
                    }
                }
                let in_cur_blk = blk.entries.last().is_some_and(|(lk, _)| !cmp_ik(lk, target, u64::MAX).is_lt());
                if in_cur_blk {
                    let len = blk.entries.len();
                    let mut lo = self.5;
                    let mut step = 1usize;
                    while lo + step < len && cmp_ik(&blk.entries[lo + step].0, target, u64::MAX).is_lt() {
                        lo += step;
                        step <<= 1;
                    }
                    let hi = (lo + step + 1).min(len);
                    self.5 = lo + blk.entries[lo..hi].partition_point(|(k, _)| cmp_ik(k, target, u64::MAX).is_lt());
                    if let Some(res) = self.try_advance_in_mem(ts, None, false) {
                        return Ok((res?, 0));
                    }
                } else {
                    self.4 = None;
                    self.5 = 0;
                }
            } else {
                self.4 = None;
            }
            if let Some(ref r) = self.0 {
                if target > r.0.bounds.max_user_key.as_ref() {
                    blocks_skipped += r.0.index.len().saturating_sub(self.1) as u64;
                    self.7.clear();
                    self.0 = None;
                } else {
                    let rel = r.0.index[self.1..].partition_point(|b| !cmp_ik(&b.first_internal_key, target, u64::MAX).is_gt());
                    let target_bi = if rel == 0 { self.1 } else { self.1 + rel - 1 };
                    if target_bi > self.1 {
                        blocks_skipped += (target_bi - self.1) as u64;
                        self.1 = target_bi;
                        self.7.clear();
                    }
                    self.2 = Some(B::copy_from_slice(target));
                }
            }
            loop {
                if let Some(r) = self.try_advance_in_mem(ts, None, false) { return Ok((r?, blocks_skipped)); }
                if !self.load_next(None, Some(target)).await? { return Ok((false, blocks_skipped)); }
            }
        }
        fn init_reader(&mut self, r: SstReader, range: Option<(&[u8], &[u8])>) {
            self.7.clear();
            if let Some((s, e)) = range {
                ret_if!(r.range_empty(s, e), ()); let bi = r.0.index.partition_point(|b| !cmp_ik(&b.first_internal_key, s, u64::MAX).is_gt());
                (self.1, self.2, self.3) = (bi.saturating_sub(1), Some(B::copy_from_slice(s)), Some(B::copy_from_slice(e)));
            } else { (self.1, self.2, self.3) = (0, None, None); }
            self.0 = Some(r);
        }
        fn schedule_prefetch(&mut self) {
            let max_depth = if self.7.bypass_cache || self.7.seq_blocks >= 4 {
                COMPACT_PREFETCH_BLOCKS
            } else if self.7.seq_blocks >= 2 {
                4
            } else {
                return;
            };
            let Some(ref r) = self.0 else { return; };
            let next_to_spawn = self.7.queue.back().map_or(self.1, |(idx, _)| idx + 1);
            let mut bi = next_to_spawn;
            while self.7.queue.len() < max_depth {
                let Some(bm) = r.0.index.get(bi).cloned() else { break; };
                if let Some(ref e) = self.3 && !cmp_ik(&bm.first_internal_key, e, u64::MAX).is_lt() { break; }
                // Stage 4: Never issue I/O or prefetch for blocks provably disjoint by SST v3 ZoneMap!
                if let Some(ref zp) = self.7.zone_preds
                    && let Some(zm) = r.0.zonemaps.get(bi)
                    && !zm.may_match(zp)
                {
                    bi += 1;
                    continue;
                }
                // For normal cache-backed scans, skip spawning a task if the block is already hot in L1.
                if !self.7.bypass_cache && r.2.has_l1_block(Bck { sst_id: r.0.sst_id_num, offset: bm.offset }) {
                    break;
                }
                let (sfm, st, ca, bypass) = (r.0.clone(), r.1.clone(), r.2.clone(), self.7.bypass_cache);
                let h = tokio::spawn(async move {
                    if bypass { sfm.read_block_bypass(&st, &ca, &bm).await }
                    else { sfm.read_block(&st, &ca, &bm, None).await.map(|(d, _)| d) }
                });
                self.7.queue.push_back((bi, h));
                bi += 1;
            }
        }
        async fn load_next(&mut self, skip: Option<&[u8]>, seek_ge: Option<&[u8]>) -> R<bool> {
            loop {
                if let Some(bm) = self.0.as_ref().and_then(|r| r.0.index.get(self.1).cloned()) {
                    when!(let Some(e) = &self.3, !cmp_ik(&bm.first_internal_key, e, u64::MAX).is_lt() => self.7.clear(); (self.0, self.6) = (None, None); return Ok(false));
                    let cur_bi = self.1;
                    self.1 += 1;
                    // Stage 4: Skip disjoint bottom-level SST v3 data blocks WITHOUT reading or decompressing!
                    if let Some(ref zp) = self.7.zone_preds
                        && let Some(zm) = self.0.as_ref().and_then(|r| r.0.zonemaps.get(cur_bi))
                        && !zm.may_match(zp)
                    {
                        if let Some(ref cnt) = self.7.zonemap_skipped {
                            cnt.fetch_add(1, RLX);
                        }
                        self.2 = None;
                        continue;
                    }
                    self.7.seq_blocks = self.7.seq_blocks.saturating_add(1);
                    let prefetched = if self.7.queue.front().is_some_and(|(idx, _)| *idx == cur_bi) {
                        self.7.queue.pop_front().map(|(_, h)| h)
                    } else {
                        if !self.7.queue.is_empty() {
                            for (_, h) in self.7.queue.drain(..) { h.abort(); }
                        }
                        None
                    };
                    self.schedule_prefetch();
                    let dec = match prefetched {
                        Some(h) => h.await.map_err(|e| int_err(format!("sst prefetch task: {e}")))??,
                        None => {
                            let r = self.0.as_ref().unwrap();
                            if self.7.bypass_cache { r.0.read_block_bypass(&r.1, &r.2, &bm).await? }
                            else { r.0.read_block(&r.1, &r.2, &bm, None).await?.0 }
                        }
                    };
                    self.5 = self.2.take().map_or(0, |s| dec.entries.partition_point(|(k, _)| cmp_ik(k, &s, u64::MAX).is_lt())); self.4 = Some(dec);
                    return Ok(true);
                }
                self.7.clear();
                self.0 = None; let t = some_or!(self.6.as_deref_mut() => return Ok(false));
                let rng = t.5.clone();
                let nxt = t.next_open(|m| {
                    skip.is_some_and(|sk| m.max_user_key.as_ref() <= sk)
                        || seek_ge.is_some_and(|tg| m.max_user_key.as_ref() < tg)
                }).await?;
                let r = some_or!(nxt => { self.6 = None; return Ok(false) });
                let eff_range = rng.as_ref().map(|(s, e)| {
                    let mut st: &[u8] = s.as_ref();
                    if let Some(sk) = skip && sk > st { st = sk; }
                    if let Some(tg) = seek_ge && tg > st { st = tg; }
                    (st, e.as_ref())
                });
                self.init_reader(r, eff_range);
                if eff_range.is_none()
                    && let Some(tg) = seek_ge
                    && let Some(ref rd) = self.0
                {
                    let bi = rd.0.index.partition_point(|b| !cmp_ik(&b.first_internal_key, tg, u64::MAX).is_gt());
                    self.1 = bi.saturating_sub(1);
                    self.2 = Some(B::copy_from_slice(tg));
                }
            }
        }
        pub fn try_advance_in_mem(&mut self, ts: Lsn, skip: Option<&[u8]>, step: bool) -> Option<R<bool>> {
            let blk = self.4.as_ref()?; self.5 += usize::from(step);
            if let Some(s) = skip && self.5 < blk.entries.len() && decode_mvcc_key(&blk.entries[self.5].0).is_ok_and(|(k, _)| k == s) {
                self.5 += blk.entries[self.5..].partition_point(|(k, _)| !cmp_ik(k, s, 0).is_gt());
            }
            while self.5 < blk.entries.len() {
                let (uk, kts) = ok_or!(decode_mvcc_key(&blk.entries[self.5].0) => |e| return Some(Err(e)));
                when!(self.3.as_deref().is_some_and(|e| uk >= e) => (self.4, self.0, self.6) = (None, None, None); return Some(Ok(false)));
                ret_if!(kts <= ts && skip != Some(uk), Some(Ok(true))); self.5 += 1;
            }
            self.4 = None; None
        }
    }
}
def_struct! { pub struct SstRevCursor(Option<SstReader>, B, B, Lsn, Option<usize>, Option<Arc<Db>>, usize, bool, Option<Box<SstSeq>>); }
impl SstRevCursor {
    def_fns! {
        pub(crate) fn concat(st: Osc, ca: Tc, sm: usize, ssts: Vec<Sm>, s: &[u8], e: &[u8], ts: Lsn) -> Self {
            let done = s >= e || ssts.is_empty();
            Self(None, B::copy_from_slice(s), B::copy_from_slice(e), ts, None, None, 0, done, Some(Box::new(SstSeq(st, ca, sm, ssts, 0, None))))
        }
        async fn next_sst(&mut self) -> R<bool> {
        (self.0, self.4, self.5, self.6) = (None, None, None, 0); let hi = self.2.clone();
        let t = some_or!(self.8.as_deref_mut() => { self.7 = true; return Ok(false) }); when!(self.2 <= self.1 => self.7 = true; return Ok(false));
        let next = t.next_open(|m| m.min_user_key.as_ref() >= hi.as_ref()).await?; let r = some_or!(next => { self.7 = true; return Ok(false) });
        when!(!r.0.index.is_empty() && !r.range_empty(&self.1, &self.2) => self.0 = Some(r)); Ok(true)
    }
    pub async fn prev_visible(&mut self, below: Option<&[u8]>) -> R<Option<(B, Lsn, Ev)>> {
        ret_if!(self.7, Ok(None)); let mut jumped = false;
        when!(let Some(b) = below, b < self.2.as_ref() => (self.2, jumped) = (B::copy_from_slice(b), true)); loop {
            when!(self.2 <= self.1 => self.7 = true; return Ok(None));
            if self.0.as_ref().is_none_or(|r| self.2.as_ref() <= r.0.bounds.min_user_key.as_ref()) {
                ret_if!(!self.next_sst().await?, Ok(None)); continue;
            }
            let (bi, ep) = if !jumped && let (Some(bi), Some(_)) = (self.4, &self.5) && self.6 > 0 { (bi, self.6) } else {
                jumped = false; let r = self.0.as_ref().unwrap();
                let c = r.0.index.partition_point(|b| cmp_ik(&b.first_internal_key, &self.2, u64::MAX).is_lt());
                let bi = some_or!(c.checked_sub(1) => { ret_if!(!self.next_sst().await?, Ok(None)); continue }); if self.4 != Some(bi) {
                    let bm = r.0.index[bi].clone(); (self.5, self.4) = (Some(r.0.read_block(&r.1, &r.2, &bm, None).await?.0), Some(bi));
                }
                let ep = self.5.as_ref().unwrap().entries.partition_point(|(k, _)| cmp_ik(k, &self.2, u64::MAX).is_lt());
                if ep == 0 { ret_if!(!self.next_sst().await?, Ok(None)); continue; }
                (bi, ep)
            }; let blk = self.5.as_ref().unwrap(); let (lk, lv) = &blk.entries[ep - 1]; let (uk, lts) = decode_mvcc_key(lk)?;
            when!(uk < self.1.as_ref() => self.7 = true; return Ok(None)); let ukb = lk.slice(..uk.len());
            self.2 = ukb.clone(); if ep >= 2 && decode_mvcc_key(&blk.entries[ep - 2].0).is_ok_and(|(p, _)| p != uk) {
                self.6 = ep - 1; ret_if!(lts <= self.3, Ok(Some((ukb, lts, lv.clone())))); continue;
            }
            let ks = blk.entries[..ep].partition_point(|(k, _)| cmp_ik(k, &ukb, u64::MAX).is_lt()); self.6 = ks; if bi > 0 && ks == 0 {
                let hit = self.0.as_ref().unwrap().get_latest_visible(&ukb, self.3).await?;
                when!(let Some((t, v)) = hit => return Ok(Some((ukb, t, v))));
            } else {
                let sl = &blk.entries[ks..ep]; let i = sl.partition_point(|(k, _)| cmp_ik(k, &ukb, self.3).is_lt()); if let Some((k, v)) = sl.get(i) {
                    let (ek, t) = decode_mvcc_key(k)?; ret_if!(ek == ukb.as_ref() && t <= self.3, Ok(Some((ukb, t, v.clone()))));
                }
            }
        }
    }
    }
}
pub(crate) struct PointLookup<'a>(&'a [u8], Lsn, (u64, u64));
impl<'a> PointLookup<'a> { def_fns! { pub(crate) fn new(uk: &'a [u8], ts: Lsn) -> Self { Self(uk, ts, crate::bloom::double_hash(uk)) } } }
impl Sfm {
    def_fns! {
        async fn read_block(&self, st: &Osc, ca: &Tc, e: &Bie, h: Option<u64>) -> R<(Arc<Db>, Option<usize>)> {
            let key = Bck { sst_id: self.sst_id_num, offset: e.offset }; ca.get_or_load_block(key, &self.sst_id, h, || async {
                let end = e.offset.checked_add(e.len as u64).ok_or_else(|| cor("sst range overflow"))?;
                let raw = st.get_range(&self.sst_path, e.offset, end).await?; let d = Arc::new(decode_data_block(&raw)?); Ok((d, Some(raw)))
            }).await
        }
        /// Cache-bypassing block read for Compaction / PITR bulk scans: reuses L1 if already
        /// resident, otherwise fetches from object storage WITHOUT polluting L1 or NVMe L2.
        async fn read_block_bypass(&self, st: &Osc, ca: &Tc, e: &Bie) -> R<Arc<Db>> {
            let key = Bck { sst_id: self.sst_id_num, offset: e.offset };
            if let Some((dec, _)) = ca.get_block(key, None) { return Ok(dec); }
            let end = e.offset.checked_add(e.len as u64).ok_or_else(|| cor("sst range overflow"))?;
            let raw = st.get_range(&self.sst_path, e.offset, end).await?;
            Ok(Arc::new(decode_data_block(&raw)?))
        }
        pub(crate) async fn lookup(&self, st: &Osc, ca: &Tc, &PointLookup(uk, ts, h): &PointLookup<'_>) -> R<Option<(Lsn, Ev)>> {
            ret_if!(uk < self.bounds.min_user_key.as_ref() || uk > self.bounds.max_user_key.as_ref() || !self.bloom.may_contain_hashes(h) || self.index.is_empty(), Ok(None));
            let idx = self.index.partition_point(|b| !cmp_ik(&b.first_internal_key, uk, ts).is_gt()).saturating_sub(1);
            for blk in self.index[idx..].iter().take(2) {
                let (dec, hint) = self.read_block(st, ca, blk, Some(h.0)).await?; if let Some(pos) = hint {
                    let (k, kts) = decode_mvcc_key(&dec.entries[pos].0)?; ret_if!(k == uk && kts <= ts, Ok(Some((kts, dec.entries[pos].1.clone()))));
                }
                let pos = dec.entries.partition_point(|(k, _)| cmp_ik(k, uk, ts).is_lt()); if let Some((k, v)) = dec.entries.get(pos) {
                    let (ek, kts) = decode_mvcc_key(k)?; ret_if!(ek == uk && kts <= ts, Ok(Some((kts, v.clone())))); ret_if!(ek > uk, Ok(None));
                }
            }
            Ok(None)
        }
    }
}
impl SstReader {
    def_fns! {
        fn range_empty(&self, s: &[u8], e: &[u8]) -> bool {
            s >= e || e <= self.0.bounds.min_user_key.as_ref() || s > self.0.bounds.max_user_key.as_ref()
        }
        pub(crate) async fn cache_uploaded(ca: &Tc, sst: &Sm, b: &B) -> R<()> {
            Self::cache_full_sst(ca, sst, sst_id_key(&sst.id), b).await.map(|_| ())
        }
        pub async fn open(st: Osc, ca: Tc, sst: &Sm, sm: usize) -> R<Self> { Ok(Self(Self::load_footer(&st, &ca, sst, sm).await?, st, ca)) }
        pub async fn get_latest_visible(&self, uk: &[u8], ts: Lsn) -> R<Option<(Lsn, Ev)>> {
            self.0.lookup(&self.1, &self.2, &PointLookup::new(uk, ts)).await
        }
        pub async fn scan_range(&self, s: &[u8], e: &[u8], ts: Lsn) -> R<Vec<(B, Lsn, Ev)>> {
            self.scan_range_limit(s, e, ts, None, false, |_, _| false).await
        }
        pub(crate) fn sst_id(&self) -> &str { self.0.sst_id.as_ref() }
        pub(crate) fn may_contain_write_prefix(&self, pfx_hash: (u64, u64)) -> bool {
            !self.0.bloom.has_write_prefix_bloom() || self.0.bloom.may_contain_hashes(pfx_hash)
        }
        pub fn into_cursor_all(self) -> SstCursor { SstCursor(Some(self), 0, None, None, None, 0, None, CursorPrefetch::normal()) }
        pub(crate) fn into_cursor_all_bypass(self) -> SstCursor { SstCursor(Some(self), 0, None, None, None, 0, None, CursorPrefetch::bypass()) }
        pub fn into_cursor_range(self, s: &[u8], e: &[u8]) -> SstCursor {
            self.into_cursor_range_opts(s, e, false, None, None)
        }
        pub(crate) fn into_cursor_range_opts(
            self, s: &[u8], e: &[u8], bypass: bool,
            zone_preds: Option<Arc<[ZoneMapPred]>>, zonemap_skipped: Option<Arc<std::sync::atomic::AtomicU64>>,
        ) -> SstCursor {
            let mut c = SstCursor(None, 0, None, None, None, 0, None, CursorPrefetch::with_opts(bypass, zone_preds, zonemap_skipped));
            c.init_reader(self, Some((s, e)));
            c
        }
        pub fn into_cursor_range_rev(self, s: &[u8], e: &[u8], ts: Lsn) -> SstRevCursor {
            let done = self.0.index.is_empty() || self.range_empty(s, e);
            SstRevCursor(Some(self), B::copy_from_slice(s), B::copy_from_slice(e), ts, None, None, 0, done, None)
        }
        // BUG-27: copy tail & blocks out of `full` (never zero-copy slice of `full`).
        async fn cache_full_sst(ca: &Tc, sst: &Sm, id: u128, full: &B) -> R<Arc<Sfm>> {
            let toff = usize::try_from(sst.meta_tail_offset).map_err(|_| cor("sst tail overflow"))?;
            let tail = full.get(toff..).ok_or_else(|| cor("truncated SST tail"))?;
            let f = Arc::new(parse_tail(sst, id, &B::copy_from_slice(tail), sst.meta_tail_offset)?); for (i, b) in f.index.iter().enumerate() {
                when!(i > 0 && i % 64 == 0 => tokio::task::yield_now().await);
                let s = usize::try_from(b.offset).map_err(|_| cor("sst block offset overflow"))?;
                let e = s.checked_add(b.len as usize).ok_or_else(|| cor("sst block end overflow"))?;
                let blk = full.get(s..e).ok_or_else(|| cor("sst block out of bounds"))?;
                ca.put_encoded(Bck { sst_id: id, offset: b.offset }, B::copy_from_slice(blk));
            }
            ca.put_meta(id, f.clone()); Ok(f)
        }
        pub(crate) async fn load_footer(st: &Osc, ca: &Tc, sst: &Sm, sm: usize) -> R<Arc<Sfm>> {
            let id = sst_id_key(&sst.id); ca.get_or_load_meta(id, || async {
                if sst.file_size <= sm as u64 {
                    let full = st.get(&sst.path).await?.ok_or_else(|| sto(format!("missing SST '{}'", sst.path)))?;
                    return Self::cache_full_sst(ca, sst, id, &full).await;
                }
                let tail = st.get_range(&sst.path, sst.meta_tail_offset, sst.file_size).await?;
                Ok(Arc::new(parse_tail(sst, id, &tail, sst.meta_tail_offset)?))
            }).await
        }
        async fn visit_visible(&self, s: &[u8], e: &[u8], ts: Lsn, mut skip: impl FnMut(&[u8], Lsn) -> bool, mut on_row: impl FnMut(B, Lsn, &Ev) -> bool) -> R<()> {
            let (mut cur, mut last, mut has) = (self.clone().into_cursor_range(s, e), Vec::new(), false);
            while cur.seek_next_visible(ts, has.then_some(last.as_slice()), has).await? {
                let (ik, v) = cur.peek().unwrap(); let (uk, kts) = decode_mvcc_key(ik)?; last.clear(); last.extend_from_slice(uk); has = true;
                brk_if!(!skip(&last, kts) && !on_row(B::copy_from_slice(&last), kts, v));
            }
            Ok(())
        }
        pub async fn scan_range_limit(&self, s: &[u8], e: &[u8], ts: Lsn, lim: Option<usize>, puts: bool, skip: impl FnMut(&[u8], Lsn) -> bool) -> R<Vec<(B, Lsn, Ev)>> {
            ret_if!(lim == Some(0), Ok(Vec::new())); let mut out = Vec::new();
            self.visit_visible(s, e, ts, skip, |k, t, v| { when!(!(puts && matches!(v, Ev::Delete)) => out.push((k, t, v.clone()))); !lim.is_some_and(|l| out.len() >= l) }).await?;
            Ok(out)
        }
        pub async fn scan_puts_budgeted(&self, s: &[u8], e: &[u8], ts: Lsn, mr: usize, mb: usize, skip: impl FnMut(&[u8], Lsn) -> bool) -> R<(Vec<(B, B)>, bool)> {
            ret_if!(mr == 0, Ok((Vec::new(), false))); let (mut out, mut used, mut more) = (Vec::with_capacity(mr.min(1024)), 0, false);
            self.visit_visible(s, e, ts, skip, |k, _, v| {
                let Ev::Put(val) = v else { return true }; let ok = push_budget(&mut out, &mut used, mr, mb, k, val.clone()); more |= !ok; ok
            }).await?; Ok((out, more))
        }
    }
}
def_enum! { pub(crate) enum MergeSource { Mem(MemCursor), Sst(Box<SstCursor>) } }
impl MergeSource {
    def_fns! {
        pub(crate) async fn next_internal(&mut self, sk: Option<&[u8]>) -> R<Option<(B, Ev)>> {
            match self { Self::Mem(m) => Ok(m.next_internal(sk)), Self::Sst(s) => s.next_internal(sk).await }
        }
        pub(crate) fn peek(&self) -> Option<(&[u8], &Ev)> { match self { Self::Mem(m) => m.peek(), Self::Sst(s) => s.peek() } }
        pub(crate) fn try_advance_in_mem(&mut self, ts: Lsn, sk: Option<&[u8]>) -> Option<R<bool>> {
            match self { Self::Mem(m) => Some(Ok(m.seek_next_visible(ts, sk, true))), Self::Sst(s) => s.try_advance_in_mem(ts, sk, true) }
        }
        pub(crate) async fn seek_next_visible(&mut self, ts: Lsn, sk: Option<&[u8]>, st: bool) -> R<bool> {
            match self { Self::Mem(m) => Ok(m.seek_next_visible(ts, sk, st)), Self::Sst(s) => s.seek_next_visible(ts, sk, st).await }
        }
        pub(crate) async fn seek_ge(&mut self, target: &[u8], ts: Lsn) -> R<(bool, u64)> {
            match self { Self::Mem(m) => Ok((m.seek_ge(target, ts), 0)), Self::Sst(s) => s.seek_ge(target, ts).await }
        }
    }
}
pub(crate) type ClippedSource = (MergeSource, Option<Scm>);
def_struct! { pub(crate) struct HeapMerger(Vec<ClippedSource>, BinaryHeap<Reverse<(InternalKey, usize)>>, Vec<Option<Ev>>, pub(crate) u64); }
impl HeapMerger {
    def_fns! {
        pub(crate) async fn new(sources: Vec<ClippedSource>) -> R<Self> {
            let n = sources.len(); let mut s = Self(sources, BinaryHeap::with_capacity(n), vec![None; n], 0);
            for i in 0..n { s.advance(i, None).await?; }
            Ok(s)
        }
        pub(crate) fn pop(&mut self) -> Option<(B, Ev, usize)> {
            let Reverse((InternalKey(ik), i)) = self.1.pop()?; Some((ik, self.2[i].take().expect("pending merge val"), i))
        }
        pub(crate) fn clip_allows(&self, i: usize, uk: &[u8]) -> bool { self.0[i].1.as_ref().is_none_or(|c| c.allows_key(uk)) }
        pub(crate) async fn advance(&mut self, i: usize, skip: Option<&[u8]>) -> R<()> {
            if let Some((nk, nv)) = self.0[i].0.next_internal(skip).await? {
                (self.3, self.2[i]) = (self.3 + (nk.len() + nv.approx_len()) as u64, Some(nv)); self.1.push(Reverse((InternalKey::from_raw(nk), i)));
            }
            Ok(())
        }
    }
}
def_fns! {
    pub(crate) async fn push_clipped_sst_sources(out: &mut Vec<ClippedSource>, st: &Osc, ca: &Tc, sm: usize, ssts: &[Sm], clips: &BTreeMap<String, Scm>, concat: bool) -> R<()> {
        ret_if!(ssts.is_empty(), Ok(())); let any_c = !clips.is_empty() && ssts.iter().any(|s| clips.contains_key(&s.id));
        if concat && !any_c && ssts.len() > 1 {
            out.push((MergeSource::Sst(Box::new(SstCursor::concat_with_bypass(st.clone(), ca.clone(), sm, ssts.to_vec(), None, true))), None));
        } else {
            let cm: Vec<_> = ssts.iter().map(|s| clips.get(&s.id).cloned()).collect();
            for (r, clip) in open_sst_readers(st, ca, sm, ssts.iter().cloned()).await?.into_iter().zip(cm) {
                out.push((MergeSource::Sst(Box::new(r.into_cursor_all_bypass())), clip));
            }
        }
        Ok(())
    }
    pub(crate) async fn open_sst_readers(st: &Osc, ca: &Tc, sm: usize, ssts: impl IntoIterator<Item = Sm>) -> R<Vec<SstReader>> {
        let (mut hit, mut miss) = (Vec::new(), Vec::new()); for (i, sst) in ssts.into_iter().enumerate() {
            match ca.peek_meta(sst_id_key(&sst.id)) { Some(f) => { let _ = ca.get_meta(sst_id_key(&sst.id)); hit.push((i, SstReader(f, st.clone(), ca.clone()))); } None => miss.push((i, sst)) }
        }
        ret_if!(miss.is_empty(), Ok(hit.into_iter().map(|(_, r)| r).collect()));
        let loaded = crate::load_parallel(miss, 16, |(i, sst)| { let (st, ca) = (st.clone(), ca.clone()); async move { Ok(Some((i, SstReader::open(st, ca, &sst, sm).await?))) } }).await?;
        let mut slots: Vec<Option<SstReader>> = (0..hit.len() + loaded.len()).map(|_| None).collect();
        hit.into_iter().chain(loaded).for_each(|(i, r)| slots[i] = Some(r)); Ok(slots.into_iter().flatten().collect())
    }
    // STOR-P0-4: Normalize MVCC_WRITE (0x06) bounds by stripping `!commit_ts`.
    pub(crate) fn mvcc_bound<'a>(uk: &'a [u8], fill: u8) -> Cow<'a, [u8]> {
        ret_if!(!simpledb_common::codec::is_mvcc_write_key(uk), Cow::Borrowed(uk)); let (mut v, n) = (uk.to_vec(), uk.len());
        v[n - 8..].fill(fill); Cow::Owned(v)
    }
    pub(crate) fn is_level_disjoint(ssts: &[Sm]) -> bool {
        ssts.windows(2).all(|w| mvcc_bound(&w[0].max_user_key, 0xFF).as_ref() < mvcc_bound(&w[1].min_user_key, 0).as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ObjectStoreClient, bloom::double_hash, cache::TieredCache};
    use simpledb_common::Datum;
    use simpledb_common::codec::{encode_mvcc_key, encode_mvcc_row_logical_key, encode_mvcc_write_key, encode_mvcc_write_key_prefix, encode_pk_suffix};

    #[tokio::test]
    async fn phase_e2_cf_write_prefix_bloom_preserves_smdbsst2_and_filters_misses() {
        let mut b = SstBuilder::new(4096, 10);
        let (tid, tbl) = (7u64, 42u32);
        let mut present = Vec::new();
        for id in 0i64..64 {
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)]));
            let wk = encode_mvcc_write_key(tid, tbl, &lk, 1000 + id as u64);
            let pfx = encode_mvcc_write_key_prefix(tid, tbl, &lk);
            present.push(pfx);
            b.add(encode_mvcc_key(&wk, 100), Ev::Put(B::from_static(b"v"))).unwrap();
        }
        let built = b.finish().unwrap();
        assert_eq!(&built.bytes[built.bytes.len() - 8..], b"SMDBSST2", "SST magic must remain SMDBSST2");
        let meta = Sm {
            id: "sst-pfx".into(),
            path: "sst/l0/write_test.sst".into(),
            level: 0,
            file_size: built.bytes.len() as u64,
            meta_tail_offset: built.meta_tail_offset,
            min_user_key: built.bounds.min_user_key,
            max_user_key: built.bounds.max_user_key,
            min_ts: built.bounds.min_ts,
            max_ts: built.bounds.max_ts,
            entry_count: built.bounds.entry_count,
            tenant_bytes: built.tenant_bytes,
        };
        let osc = ObjectStoreClient::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        osc.put(&meta.path, built.bytes.clone()).await.unwrap();
        let cache = TieredCache::new(1 << 20, None);
        let reader = SstReader::open(osc, cache, &meta, 0).await.unwrap();
        for pfx in &present {
            assert!(reader.may_contain_write_prefix(double_hash(pfx)), "present CF_WRITE prefix must never false-negative");
        }
        let mut rejected = 0usize;
        for id in 10_000i64..10_200 {
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)]));
            let pfx = encode_mvcc_write_key_prefix(tid, tbl, &lk);
            if !reader.may_contain_write_prefix(double_hash(&pfx)) {
                rejected += 1;
            }
        }
        assert!(rejected >= 180, "expected >=90% prefix Bloom rejection for absent keys, got {rejected}/200");
    }
}
