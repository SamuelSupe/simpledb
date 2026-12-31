pub mod block;
mod prefetch;

pub use block::{
    DecodedBlock, PAX_MODE_DIRECT_ROW, PAX_MODE_MVCC_INLINE_ROW, PaxBlock, PaxColKind, PaxColMeta,
    SstCompression, decode_data_block, encode_data_block,
};
use block::{
    AdvanceState, OwnedBlockCursor, OwnedBlockRevCursor, RevStep, compress_framed,
    decompress_framed, get_varu32, put_varu32,
};
use crate::bloom::BloomFilter;
use crate::cache::{BlockCacheKey as Bck, TieredCache as Tc, sst_id_key};
use crate::manifest::{SstClipMeta as Scm, SstMeta as Sm};
use crate::memtable::{EntryValue as Ev, MemCursor, tenant_data_entry_bytes};
use crate::prelude::*;
use crate::store::ObjectStoreClient as Osc;
use crate::{de_exact, u32_le, u64_le};
use bytes::{BufMut, BytesMut};
use prefetch::Pending;
use serde::{Deserialize, Serialize};
use simpledb_common::TenantId as Tid;
use simpledb_common::codec::{
    InternalKey, cmp_internal_key_parts as cmp_ik, decode_mvcc_key, extract_tenant_id,
};
use std::{
    borrow::Cow,
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
};

pub const SST_MAGIC_V4: &[u8; 8] = b"SMDBSST4";
const FOOTER_LEN: usize = 64;
const MAX_ZONEMAP_COLS: usize = 64;
const COMPACT_PREFETCH_BLOCKS: usize = 16;
pub(crate) const MIN_ENCODED_BLOCK_BYTES: usize = 5;
pub(crate) const MAX_ENCODED_BLOCK_BYTES: usize = crate::wal::MAX_LZ4_DECOMPRESS_BYTES + 64;

/// Block-level Min/Max envelope for numeric/date/string-prefix columns inside an SST v4/v4.1 data block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ColMinMax {
    I64(i64, i64),
    Date(i32, i32),
    Timestamp(i64, i64),
    Dec { min: i128, max: i128, scale: u8 },
    U64(u64, u64),
    /// Canonical `f64::to_bits()` min/max (only recorded when all non-null values in block are non-NaN).
    F64(u64, u64),
    /// Lexicographical UTF-8 binary prefix envelope (first <= 16 bytes; sound lower/upper bounds).
    StrPrefix16 {
        min: [u8; 16],
        min_len: u8,
        max: [u8; 16],
        max_len: u8,
        max_truncated: bool,
    },
}

/// Per-block Zone Map persisted in the SST v4/v4.1 compressed metadata tail.
///
/// MVCC safety invariant: `has_non_pure_row == true` disables skipping for the block whenever ANY
/// entry is a storage tombstone, MVCC delete/rollback/lock/DataRef, or non-row key. Furthermore,
/// `SstCursor` ONLY applies Zone Maps on bottom-most non-overlapping SSTs so upper-level updates
/// can NEVER be skipped to unmask stale older versions in deeper levels.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BlockZoneMap {
    pub has_non_pure_row: bool,
    pub cols: Vec<(u16, ColMinMax)>,
    #[serde(default)]
    pub row_count: u32,
    /// Per-column NULL counts for `IS NULL` / `IS NOT NULL` block skipping (columns `< min_col_count`).
    #[serde(default)]
    pub null_counts: Vec<(u16, u32)>,
}

/// Conjunctive range/null predicate tested against `BlockZoneMap` before reading/decompressing
/// an SST v4/v4.1 data block.
#[derive(Debug, Clone)]
pub enum ZoneMapPred {
    I64Range { col_idx: u16, lo: Option<(i64, bool)>, hi: Option<(i64, bool)> },
    U64Range { col_idx: u16, lo: Option<(u64, bool)>, hi: Option<(u64, bool)> },
    F64Range { col_idx: u16, lo: Option<(f64, bool)>, hi: Option<(f64, bool)> },
    DateRange { col_idx: u16, lo: Option<(i32, bool)>, hi: Option<(i32, bool)> },
    TimestampRange { col_idx: u16, lo: Option<(i64, bool)>, hi: Option<(i64, bool)> },
    DecRange {
        col_idx: u16,
        /// `(mantissa, scale, inclusive)` for exact decimal bound comparison without `rust_decimal` dep.
        lo: Option<(i128, u8, bool)>,
        hi: Option<(i128, u8, bool)>,
    },
    /// Binary-collation string range (`lo = Some((val, inclusive))`, `hi = Some((val, inclusive))`).
    StrBinRange {
        col_idx: u16,
        lo: Option<(Vec<u8>, bool)>,
        hi: Option<(Vec<u8>, bool)>,
    },
    IsNull { col_idx: u16 },
    IsNotNull { col_idx: u16 },
}

/// Optional scan configuration controlling block-cache pollution guard, ZoneMap skipping,
/// and HTAP Delta-Overlay PAX eligibility.
#[derive(Clone, Default)]
pub struct ScanOpts {
    /// Reuse L1 if hot, but bypass L1 insertion on miss (prevents OLAP scans from evicting OLTP cache).
    pub bypass_cache: bool,
    /// Conjunctive block-level ZoneMap predicates for bottom-most disjoint SSTs.
    pub zone_preds: Option<Arc<[ZoneMapPred]>>,
    /// Optional counter incremented for every SST v4 data block skipped by ZoneMaps.
    pub zonemap_blocks_skipped: Option<Arc<std::sync::atomic::AtomicU64>>,
    /// When `true`, rows may be yielded out of PK order, enabling HTAP Delta-Overlay PAX scans
    /// over compacted bottom-level SSTs even while MemTables / L0 hold active writes.
    pub unordered: bool,
    /// Optional per-column projection mask for SST v4.1 PAX blocks: columns set to `false`
    /// are replaced by 1-byte `NULL` placeholders without decoding or copying their column streams.
    pub col_mask: Option<Arc<[bool]>>,
}

/// Cross-block Percolator MVCC visibility cursor state shared across `PaxBlock` and `KvBlock`
/// boundaries during single-SST analytical scans.
#[derive(Default)]
pub struct MvccPaxState {
    pub last_lk: Vec<u8>,
    pub lk_done: bool,
    pub skipped: u64,
    pub max_future_cts: Option<u64>,
    pub htap_ready: bool,
    pub htap_shadow: Option<std::collections::HashMap<bytes::Bytes, (u64, bool)>>,
    pub htap_overlay: Vec<(bytes::Bytes, bytes::Bytes, bytes::Bytes)>,
}

/// Unified zero-copy item yielded by `try_visit_pax_or_kv_opts`.
pub enum PaxOrKv<'a> {
    Pax(&'a PaxBlock, &'a [u32]),
    Kv(&'a [u8], &'a [u8], Option<&'a mut MvccPaxState>),
}

/// Unified zero-copy item yielded by `PercolatorStorage::mvcc_visit_pax_or_raw_opts`.
pub enum PaxOrRaw<'a> {
    Pax(&'a PaxBlock, &'a [u32]),
    Raw(&'a [u8]),
}

#[derive(Clone, Copy)]
enum ZoneColAcc {
    Empty,
    I64(i64, i64),
    U64(u64, u64),
    F64(f64, f64),
    Date(i32, i32),
    Timestamp(i64, i64),
    Dec { min: i128, max: i128, scale: u8 },
    StrPrefix16 {
        min: [u8; 16],
        min_len: u8,
        max: [u8; 16],
        max_len: u8,
        max_truncated: bool,
    },
    Invalid,
}

const ZM_POW10: [i128; 19] = [
    1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000,
    10_000_000_000, 100_000_000_000, 1_000_000_000_000, 10_000_000_000_000, 100_000_000_000_000,
    1_000_000_000_000_000, 10_000_000_000_000_000, 100_000_000_000_000_000,
    1_000_000_000_000_000_000,
];

fn is_native_row_key(uk: &[u8]) -> bool {
    use simpledb_common::codec::{DATA_TAG_ROW, NS_TENANT, TENANT_NS_DATA};
    uk.len() > 15 && uk[0] == NS_TENANT && uk[9] == TENANT_NS_DATA && uk[14] == DATA_TAG_ROW
}

fn build_block_zonemap(entries: &[(B, Ev)]) -> BlockZoneMap {
    use simpledb_common::codec::{MVCC_SUBTAG_ROW, cell_tags, is_mvcc_write_key};
    if entries.is_empty() {
        return BlockZoneMap::default();
    }
    let mut accs: Vec<ZoneColAcc> = Vec::new();
    let mut nulls: Vec<u32> = Vec::new();
    let mut min_col_count = MAX_ZONEMAP_COLS;
    let mut block_tbl: Option<&[u8]> = None;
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
        let raw_row = if is_mvcc_write_key(uk) && uk.get(15) == Some(&MVCC_SUBTAG_ROW) {
            match crate::mvcc_lock::MvccWrite::decode_ref(val_bytes.as_ref()) {
                Ok(crate::mvcc_lock::MvccWriteRef::PutInline(r)) if r.len() >= 2 => r,
                _ => {
                    has_non_pure_row = true;
                    break;
                }
            }
        } else if is_native_row_key(uk) && val_bytes.len() >= 2 {
            val_bytes.as_ref()
        } else {
            has_non_pure_row = true;
            break;
        };
        // Bug B4 fix: Require every entry in a ZoneMap-enabled block to belong to the SAME
        // `(tenant_id, table_id, tag)` (bytes 0..15) so cross-table or mixed-mode boundary blocks stay conservative.
        let col_count = u16::from_le_bytes([raw_row[0], raw_row[1]]) as usize;
        let lim = if let Some(prev_tbl) = block_tbl {
            if prev_tbl != &uk[..15] {
                has_non_pure_row = true;
                break;
            }
            // Bug B4 fix: Track minimum column count across all rows in the block so any column
            // added via `ALTER TABLE ADD COLUMN ... DEFAULT` (`ci >= min_col_count`) is never emitted.
            min_col_count = min_col_count.min(col_count);
            min_col_count
        } else {
            block_tbl = Some(&uk[..15]);
            let first_lim = col_count.min(MAX_ZONEMAP_COLS);
            accs.resize(first_lim, ZoneColAcc::Empty);
            nulls.resize(first_lim, 0);
            min_col_count = first_lim;
            first_lim
        };
        let mut pos = 2usize;
        for ci in 0..lim {
            let Some(&tag) = raw_row.get(pos) else {
                has_non_pure_row = true;
                break;
            };
            pos += 1;
            macro_rules! zm_num {
                ($len:expr, $ty:ty, $var:ident) => {{
                    let Some(sl) = raw_row.get(pos..pos + $len) else { has_non_pure_row = true; break; };
                    let v = <$ty>::from_le_bytes(sl.try_into().unwrap());
                    pos += $len;
                    accs[ci] = match accs[ci] {
                        ZoneColAcc::Empty => ZoneColAcc::$var(v, v),
                        ZoneColAcc::$var(mn, mx) => ZoneColAcc::$var(mn.min(v), mx.max(v)),
                        _ => ZoneColAcc::Invalid,
                    };
                }};
            }
            match tag {
                cell_tags::NULL => nulls[ci] = nulls[ci].saturating_add(1),
                cell_tags::BOOL => pos += 1,
                cell_tags::DATE => zm_num!(4, i32, Date),
                cell_tags::INT64 => zm_num!(8, i64, I64),
                cell_tags::TIMESTAMP => zm_num!(8, i64, Timestamp),
                cell_tags::UINT64 => zm_num!(8, u64, U64),
                cell_tags::FLOAT64 => {
                    let Some(sl) = raw_row.get(pos..pos + 8) else { has_non_pure_row = true; break; };
                    let v = f64::from_le_bytes(sl.try_into().unwrap());
                    pos += 8;
                    accs[ci] = if v.is_nan() { ZoneColAcc::Invalid } else { match accs[ci] {
                        ZoneColAcc::Empty => ZoneColAcc::F64(v, v),
                        ZoneColAcc::F64(mn, mx) => ZoneColAcc::F64(mn.min(v), mx.max(v)),
                        _ => ZoneColAcc::Invalid,
                    }};
                }
                10 => {
                    pos += 14;
                    accs[ci] = ZoneColAcc::Invalid;
                }
                cell_tags::DECIMAL => {
                    let Some(sl) = raw_row.get(pos..pos + 16) else {
                        has_non_pure_row = true;
                        break;
                    };
                    pos += 16;
                    if let Some((m, s)) =
                        simpledb_common::codec::decode_raw_decimal_parts(sl.try_into().unwrap())
                        && s <= 18
                    {
                        accs[ci] = match accs[ci] {
                            ZoneColAcc::Empty => ZoneColAcc::Dec {
                                min: m,
                                max: m,
                                scale: s,
                            },
                            ZoneColAcc::Dec { min, max, scale } if scale == s => ZoneColAcc::Dec {
                                min: min.min(m),
                                max: max.max(m),
                                scale,
                            },
                            ZoneColAcc::Dec { min, max, scale } => {
                                let ns = scale.max(s);
                                let f1 = ZM_POW10[(ns - scale) as usize];
                                let f2 = ZM_POW10[(ns - s) as usize];
                                match (
                                    min.checked_mul(f1),
                                    max.checked_mul(f1),
                                    m.checked_mul(f2),
                                ) {
                                    (Some(a), Some(b), Some(c)) => ZoneColAcc::Dec {
                                        min: a.min(c),
                                        max: b.max(c),
                                        scale: ns,
                                    },
                                    _ => ZoneColAcc::Invalid,
                                }
                            }
                            _ => ZoneColAcc::Invalid,
                        };
                    } else {
                        accs[ci] = ZoneColAcc::Invalid;
                    }
                }
                cell_tags::STRING => {
                    let Some(lb) = raw_row.get(pos..pos + 4) else {
                        has_non_pure_row = true;
                        break;
                    };
                    let l = u32::from_le_bytes(lb.try_into().unwrap()) as usize;
                    let start = pos + 4;
                    let end = start.saturating_add(l);
                    let Some(sb) = raw_row.get(start..end) else {
                        has_non_pure_row = true;
                        break;
                    };
                    pos = end;
                    let plen = sb.len().min(16);
                    let mut pbuf = [0u8; 16];
                    pbuf[..plen].copy_from_slice(&sb[..plen]);
                    let trunc = sb.len() > 16;
                    accs[ci] = match accs[ci] {
                        ZoneColAcc::Empty => ZoneColAcc::StrPrefix16 {
                            min: pbuf,
                            min_len: plen as u8,
                            max: pbuf,
                            max_len: plen as u8,
                            max_truncated: trunc,
                        },
                        ZoneColAcc::StrPrefix16 {
                            mut min,
                            mut min_len,
                            mut max,
                            mut max_len,
                            mut max_truncated,
                        } => {
                            let cur = &pbuf[..plen];
                            if cur < &min[..min_len as usize] {
                                min = pbuf;
                                min_len = plen as u8;
                            }
                            match cur.cmp(&max[..max_len as usize]) {
                                std::cmp::Ordering::Greater => {
                                    max = pbuf;
                                    max_len = plen as u8;
                                    max_truncated = trunc;
                                }
                                std::cmp::Ordering::Equal => {
                                    max_truncated |= trunc;
                                }
                                std::cmp::Ordering::Less => {}
                            }
                            ZoneColAcc::StrPrefix16 {
                                min,
                                min_len,
                                max,
                                max_len,
                                max_truncated,
                            }
                        }
                        _ => ZoneColAcc::Invalid,
                    };
                }
                cell_tags::BYTES | 9 | cell_tags::ENUM | 13 => {
                    let Some(lb) = raw_row.get(pos..pos + 4) else {
                        has_non_pure_row = true;
                        break;
                    };
                    let l = u32::from_le_bytes(lb.try_into().unwrap()) as usize;
                    pos = pos.saturating_add(4).saturating_add(l);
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
        return BlockZoneMap {
            has_non_pure_row: true,
            cols: Vec::new(),
            row_count: 0,
            null_counts: Vec::new(),
        };
    }
    let mut cols = Vec::new();
    let mut null_counts = Vec::with_capacity(min_col_count);
    for (ci, acc) in accs.into_iter().enumerate().take(min_col_count) {
        null_counts.push((ci as u16, nulls[ci]));
        let cmm = match acc {
            ZoneColAcc::I64(mn, mx) => ColMinMax::I64(mn, mx),
            ZoneColAcc::U64(mn, mx) => ColMinMax::U64(mn, mx),
            ZoneColAcc::F64(mn, mx) => ColMinMax::F64(mn.to_bits(), mx.to_bits()),
            ZoneColAcc::Date(mn, mx) => ColMinMax::Date(mn, mx),
            ZoneColAcc::Timestamp(mn, mx) => ColMinMax::Timestamp(mn, mx),
            ZoneColAcc::Dec { min, max, scale } => ColMinMax::Dec { min, max, scale },
            ZoneColAcc::StrPrefix16 {
                min,
                min_len,
                max,
                max_len,
                max_truncated,
            } => ColMinMax::StrPrefix16 {
                min,
                min_len,
                max,
                max_len,
                max_truncated,
            },
            ZoneColAcc::Empty | ZoneColAcc::Invalid => continue,
        };
        cols.push((ci as u16, cmm));
    }
    BlockZoneMap {
        has_non_pure_row: false,
        cols,
        row_count: entries.len() as u32,
        null_counts,
    }
}

#[inline]
fn range_overlaps<T: PartialOrd>(mn: T, mx: T, lo: Option<(T, bool)>, hi: Option<(T, bool)>) -> bool {
    if let Some((l, inc)) = lo && (if inc { mx < l } else { mx <= l }) { return false; }
    if let Some((h, inc)) = hi && (if inc { mn > h } else { mn >= h }) { return false; }
    true
}

#[inline]
fn cmp_dec_scaled(m1: i128, s1: u8, m2: i128, s2: u8) -> Option<std::cmp::Ordering> {
    if s1 == s2 { return Some(m1.cmp(&m2)); }
    let f = *ZM_POW10.get(s1.abs_diff(s2) as usize)?;
    if s1 < s2 { m1.checked_mul(f).map(|a| a.cmp(&m2)) } else { m2.checked_mul(f).map(|b| m1.cmp(&b)) }
}

impl BlockZoneMap {
    /// Returns `false` ONLY when it is mathematically impossible for ANY row in this block
    /// to satisfy all conjunctive predicates in `preds`.
    #[inline]
    pub fn may_match(&self, preds: &[ZoneMapPred]) -> bool {
        if self.has_non_pure_row || preds.is_empty() { return true; }
        macro_rules! chk_ord {
            ($ci:expr, $var:ident, $lo:expr, $hi:expr) => {
                if let Some((_, ColMinMax::$var(mn, mx))) = self.cols.iter().find(|(c, _)| c == $ci)
                    && !range_overlaps(*mn, *mx, *$lo, *$hi)
                { return false; }
            };
        }
        for pred in preds {
            match pred {
                ZoneMapPred::I64Range { col_idx, lo, hi } => chk_ord!(col_idx, I64, lo, hi),
                ZoneMapPred::DateRange { col_idx, lo, hi } => chk_ord!(col_idx, Date, lo, hi),
                ZoneMapPred::TimestampRange { col_idx, lo, hi } => chk_ord!(col_idx, Timestamp, lo, hi),
                ZoneMapPred::U64Range { col_idx, lo, hi } => chk_ord!(col_idx, U64, lo, hi),
                ZoneMapPred::F64Range { col_idx, lo, hi } => {
                    if let Some((_, ColMinMax::F64(mn_b, mx_b))) = self.cols.iter().find(|(c, _)| c == col_idx)
                        && !range_overlaps(f64::from_bits(*mn_b), f64::from_bits(*mx_b), *lo, *hi)
                    { return false; }
                }
                ZoneMapPred::StrBinRange { col_idx, lo, hi } => {
                    if let Some((_, ColMinMax::StrPrefix16 { min, min_len, max, max_len, max_truncated })) =
                        self.cols.iter().find(|(c, _)| c == col_idx)
                    {
                        let (mn, mx) = (&min[..(*min_len as usize).min(16)], &max[..(*max_len as usize).min(16)]);
                        if let Some((l, inc)) = lo {
                            let rej = if *max_truncated { mx < &l[..l.len().min(16)] }
                                else if *inc { mx < l.as_slice() } else { mx <= l.as_slice() };
                            if rej { return false; }
                        }
                        if let Some((h, inc)) = hi && (if *inc { mn > h.as_slice() } else { mn >= h.as_slice() }) {
                            return false;
                        }
                    }
                }
                ZoneMapPred::IsNull { col_idx } | ZoneMapPred::IsNotNull { col_idx } => {
                    if self.row_count > 0 && let Some(&(_, nc)) = self.null_counts.iter().find(|(c, _)| c == col_idx) {
                        if matches!(pred, ZoneMapPred::IsNull { .. }) && nc == 0 { return false; }
                        if matches!(pred, ZoneMapPred::IsNotNull { .. }) && nc >= self.row_count { return false; }
                    }
                }
                ZoneMapPred::DecRange { col_idx, lo, hi } => {
                    if let Some((_, ColMinMax::Dec { min, max, scale })) = self.cols.iter().find(|(c, _)| c == col_idx) {
                        if let Some((lm, ls, inc)) = *lo && let Some(o) = cmp_dec_scaled(*max, *scale, lm, ls)
                            && (if inc { o.is_lt() } else { o.is_le() }) { return false; }
                        if let Some((hm, hs, inc)) = *hi && let Some(o) = cmp_dec_scaled(*min, *scale, hm, hs)
                            && (if inc { o.is_gt() } else { o.is_ge() }) { return false; }
                    }
                }
            }
        }
        true
    }
}

def_struct! {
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

pub(crate) const L2_FOOTER_OFFSET: u64 = u64::MAX;

impl SstFooterMeta {
    pub(crate) fn approx_bytes(&self) -> usize {
        let index_bytes: usize = self
            .index
            .iter()
            .map(|e| e.first_internal_key.len() + 32)
            .sum();
        let zm_bytes: usize = self
            .zonemaps
            .iter()
            .map(|z| z.cols.len() * 24 + z.null_counts.len() * 8 + 16)
            .sum();
        self.bloom
            .approx_bytes()
            .saturating_add(index_bytes)
            .saturating_add(zm_bytes)
            .saturating_add(self.bounds.min_user_key.len() + self.bounds.max_user_key.len() + 256)
    }
}

#[derive(Serialize, Deserialize)]
struct SstMetaV4 {
    bounds: SstBounds,
    zonemaps: Vec<BlockZoneMap>,
}

use {BlockIndexEntry as Bie, BuiltSst as Bs, DecodedBlock as Db, SstFooterMeta as Sfm};

#[inline]
fn row_version_prefix_of_ik(ik: &[u8]) -> Option<&[u8]> {
    let (uk, _) = decode_mvcc_key(ik).ok()?;
    if simpledb_common::codec::is_mvcc_write_key(uk) {
        Some(&uk[..uk.len() - 8])
    } else if is_native_row_key(uk) {
        Some(uk)
    } else {
        None
    }
}

#[inline]
fn table_tag_prefix_of_ik(ik: &[u8]) -> Option<&[u8]> {
    let (uk, _) = decode_mvcc_key(ik).ok()?;
    if uk.len() >= 15 && uk[0] == simpledb_common::codec::NS_TENANT {
        if uk[14] == simpledb_common::codec::DATA_TAG_MVCC_WRITE && uk.len() >= 16 {
            Some(&uk[..16])
        } else {
            Some(&uk[..15])
        }
    } else {
        None
    }
}

use self::block::shared_prefix_len;

#[inline]
fn put_varu64(out: &mut BytesMut, mut v: u64) {
    while v >= 0x80 {
        out.put_u8(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.put_u8(v as u8);
}

#[inline]
fn get_varu64(buf: &[u8], pos: &mut usize) -> R<u64> {
    let mut res = 0u64;
    let mut shift = 0u32;
    for _ in 0..10 {
        let b = *buf.get(*pos).ok_or_else(|| cor("truncated sst4 varu64"))?;
        *pos += 1;
        let low = (b & 0x7F) as u64;
        if shift == 63 && low > 1 {
            return Err(cor("sst4 varu64 overflow"));
        }
        res |= low << shift;
        if (b & 0x80) == 0 {
            return Ok(res);
        }
        shift += 7;
    }
    Err(cor("unterminated sst4 varu64"))
}

fn encode_index_v4(index: &[Bie], compression: SstCompression) -> Vec<u8> {
    let mut plain = BytesMut::with_capacity(4 + index.len() * 24);
    plain.put_u32_le(index.len() as u32);
    let mut prev_key: &[u8] = &[];
    let mut prev_off = 0u64;
    for e in index {
        let shared = shared_prefix_len(prev_key, &e.first_internal_key);
        let unshared = e.first_internal_key.len() - shared;
        let off_delta = e.offset.saturating_sub(prev_off);
        put_varu32(&mut plain, shared as u32);
        put_varu32(&mut plain, unshared as u32);
        put_varu64(&mut plain, off_delta);
        put_varu32(&mut plain, e.len);
        plain.put_slice(&e.first_internal_key[shared..]);
        prev_key = &e.first_internal_key;
        prev_off = e.offset;
    }
    compress_framed(&plain, compression)
}

fn decode_index_v4(raw: &[u8], data_end: u64) -> R<Vec<Bie>> {
    let plain = decompress_framed(raw, crate::wal::MAX_LZ4_DECOMPRESS_BYTES)?;
    bail_if!(plain.len() < 4, cor("sst4 index truncated"));
    let count = u32_le(&plain, 0) as usize;
    bail_if!(count > (plain.len() - 4) / 4, cor("sst4 index count overflow"));
    let mut pos = 4usize;
    let mut out = Vec::with_capacity(count.min(4096));
    let mut key_buf = Vec::with_capacity(64);
    let mut off = 0u64;
    for _ in 0..count {
        let shared = get_varu32(&plain, &mut pos)? as usize;
        let unshared = get_varu32(&plain, &mut pos)? as usize;
        let off_delta = get_varu64(&plain, &mut pos)?;
        let len = get_varu32(&plain, &mut pos)?;
        bail_if!(shared > key_buf.len(), cor("sst4 index shared > prev key"));
        let end = pos
            .checked_add(unshared)
            .ok_or_else(|| cor("sst4 index key overflow"))?;
        bail_if!(end > plain.len(), cor("sst4 index key truncated"));
        key_buf.truncate(shared);
        key_buf.extend_from_slice(&plain[pos..end]);
        pos = end;
        bail_if!(key_buf.len() < 8, cor("sst4 index key shorter than mvcc timestamp"));
        bail_if!(
            (len as usize) < MIN_ENCODED_BLOCK_BYTES || (len as usize) > MAX_ENCODED_BLOCK_BYTES,
            cor("sst4 index block len out of bounds")
        );
        off = off
            .checked_add(off_delta)
            .ok_or_else(|| cor("sst4 index offset overflow"))?;
        let blk_end = off
            .checked_add(len as u64)
            .ok_or_else(|| cor("sst4 index block end overflow"))?;
        bail_if!(blk_end > data_end, cor("sst4 index block exceeds data section"));
        out.push(Bie {
            first_internal_key: B::copy_from_slice(&key_buf),
            offset: off,
            len,
        });
    }
    bail_if!(pos != plain.len(), cor("sst4 index trailing bytes"));
    Ok(out)
}

pub struct SstBuilder {
    blk_sz: usize,
    bpk: usize,
    compression: SstCompression,
    pax_enabled: bool,
    buf: BytesMut,
    pending: Vec<(B, Ev)>,
    pending_bytes: usize,
    index: Vec<Bie>,
    hashes: Vec<(u64, u64)>,
    min_uk: Option<B>,
    last_uk: Vec<u8>,
    min_ts: Lsn,
    max_ts: Lsn,
    entry_count: u64,
    tenant_bytes: BTreeMap<Tid, u64>,
    has_write_prefix: bool,
    zonemaps: Vec<BlockZoneMap>,
    block_last_pfx: Vec<Option<B>>,
}

impl Default for SstBuilder {
    fn default() -> Self {
        Self::new(64 << 10, 10)
    }
}

impl SstBuilder {
    pub fn new(blk_sz: usize, bpk: usize) -> Self {
        Self::with_options(blk_sz, bpk, SstCompression::Lz4, false)
    }

    pub fn with_options(
        blk_sz: usize,
        bpk: usize,
        compression: SstCompression,
        pax_enabled: bool,
    ) -> Self {
        Self {
            blk_sz: blk_sz.max(4096),
            bpk,
            compression,
            pax_enabled,
            buf: BytesMut::with_capacity(64 << 10),
            pending: Vec::new(),
            pending_bytes: 0,
            index: Vec::new(),
            hashes: Vec::new(),
            min_uk: None,
            last_uk: Vec::new(),
            min_ts: u64::MAX,
            max_ts: 0,
            entry_count: 0,
            tenant_bytes: BTreeMap::new(),
            has_write_prefix: false,
            zonemaps: Vec::new(),
            block_last_pfx: Vec::new(),
        }
    }

    pub(crate) fn approx_bytes(&self) -> usize {
        self.buf.len() + self.pending_bytes
    }

    pub fn is_empty(&self) -> bool {
        self.entry_count == 0
    }

    pub fn add(&mut self, ik: B, val: Ev) -> R<()> {
        if let Some(job) = self.add_deferred(ik, val)? {
            let enc = job.encode();
            self.push_encoded_block(enc);
        }
        Ok(())
    }

    fn flush_block(&mut self) {
        let Some(job) = self.take_pending_block() else {
            return;
        };
        let enc = job.encode();
        self.push_encoded_block(enc);
    }

    fn take_pending_block(&mut self) -> Option<PendingBlock> {
        if self.pending.is_empty() {
            return None;
        }
        let entries = std::mem::take(&mut self.pending);
        let approx_bytes = std::mem::take(&mut self.pending_bytes);
        Some(PendingBlock {
            entries,
            approx_bytes,
            compression: self.compression,
            pax_enabled: self.pax_enabled,
        })
    }

    fn push_encoded_block(&mut self, enc: EncodedBlock) {
        let offset = self.buf.len() as u64;
        self.buf.put_slice(&enc.encoded);
        self.index.push(Bie {
            first_internal_key: enc.first_internal_key,
            offset,
            len: enc.encoded.len() as u32,
        });
        self.zonemaps.push(enc.zonemap);
        self.block_last_pfx.push(enc.last_pfx);
    }

    /// Add an entry without compressing inline; returns a `PendingBlock` ready for background
    /// parallel encoding whenever a block boundary is crossed.
    pub(crate) fn add_deferred(&mut self, ik: B, val: Ev) -> R<Option<PendingBlock>> {
        let (uk, ts) = decode_mvcc_key(&ik)?;
        self.min_uk.get_or_insert_with(|| B::copy_from_slice(uk));
        if self.entry_count == 0 || self.last_uk != uk {
            self.hashes.push(crate::bloom::double_hash(uk));
            if simpledb_common::codec::is_mvcc_write_key(uk) {
                let pfx = &uk[..uk.len() - 8];
                let prev_same = simpledb_common::codec::is_mvcc_write_key(&self.last_uk)
                    && &self.last_uk[..self.last_uk.len() - 8] == pfx;
                if !prev_same {
                    self.hashes.push(crate::bloom::double_hash(pfx));
                }
                self.has_write_prefix = true;
            }
            self.last_uk.clear();
            self.last_uk.extend_from_slice(uk);
        }
        self.min_ts = self.min_ts.min(ts);
        self.max_ts = self.max_ts.max(ts);
        self.entry_count += 1;
        if let Some((tid, tb)) = tenant_data_entry_bytes(uk, &val) {
            *self.tenant_bytes.entry(tid).or_insert(0) += tb;
        } else if let Some(tid) = extract_tenant_id(uk) {
            self.tenant_bytes.entry(tid).or_insert(0);
        }
        let entry_sz = 16usize
            .saturating_add(ik.len())
            .saturating_add(val.approx_len());
        bail_if!(
            64usize.saturating_add(entry_sz) > crate::wal::MAX_LZ4_DECOMPRESS_BYTES,
            E::QueryLimitExceeded(format!(
                "sst entry uncompressed size {} exceeds block limit {}",
                64usize.saturating_add(entry_sz),
                crate::wal::MAX_LZ4_DECOMPRESS_BYTES
            ))
        );
        let diff_tbl = self.pending.last().is_some_and(|(prev_ik, _)| {
            match (table_tag_prefix_of_ik(prev_ik), table_tag_prefix_of_ik(&ik)) {
                (Some(a), Some(b)) => a != b,
                _ => false,
            }
        });
        let diff_pfx = self.pending.last().is_some_and(|(prev_ik, _)| {
            match (row_version_prefix_of_ik(prev_ik), row_version_prefix_of_ik(&ik)) {
                (Some(a), Some(b)) => a != b,
                _ => true,
            }
        });
        let cap_4x = self.blk_sz.saturating_mul(4);
        let ready = if !self.pending.is_empty()
            && (diff_tbl
                || (self.pending_bytes >= self.blk_sz && diff_pfx)
                || self.pending_bytes >= cap_4x
                || 64usize
                    .saturating_add(self.pending_bytes)
                    .saturating_add(entry_sz)
                    > crate::wal::MAX_LZ4_DECOMPRESS_BYTES)
        {
            self.take_pending_block()
        } else {
            None
        };
        self.pending_bytes += entry_sz;
        self.pending.push((ik, val));
        Ok(ready)
    }

    pub fn finish(mut self) -> R<Bs> {
        bail_if!(self.entry_count == 0, int_err("cannot finish empty SSTable"));
        self.flush_block();
        // Bug B5 belt-and-suspenders: if any hard block split placed MVCC versions of the same
        // logical key across blocks `bi - 1` and `bi`, disable ZoneMap skipping on `bi - 1`.
        for bi in 1..self.zonemaps.len() {
            if let (Some(prev_last), Some(next_first)) = (
                self.block_last_pfx[bi - 1].as_deref(),
                row_version_prefix_of_ik(&self.index[bi].first_internal_key),
            ) && prev_last == next_first
            {
                self.zonemaps[bi - 1].has_non_pure_row = true;
                self.zonemaps[bi - 1].cols.clear();
            }
        }
        let meta_tail_offset = self.buf.len() as u64;
        let flt = BloomFilter::from_hashes_with_prefix(
            self.hashes.into_iter(),
            self.bpk,
            self.has_write_prefix,
        )
        .encode();
        let idx = encode_index_v4(&self.index, self.compression);
        let bounds = SstBounds {
            min_user_key: self.min_uk.unwrap_or_default(),
            max_user_key: B::from(self.last_uk),
            min_ts: self.min_ts,
            max_ts: self.max_ts,
            entry_count: self.entry_count,
        };
        let has_zm = self
            .zonemaps
            .iter()
            .any(|z| !z.has_non_pure_row && !z.cols.is_empty());
        let meta_v4 = SstMetaV4 {
            bounds: bounds.clone(),
            zonemaps: if has_zm { self.zonemaps } else { Vec::new() },
        };
        let meta_plain =
            bincode::serialize(&meta_v4).map_err(|e| int_err(format!("sst4 meta: {e}")))?;
        let meta = compress_framed(&meta_plain, self.compression);

        let mut f = BytesMut::with_capacity(FOOTER_LEN);
        for s in [flt.as_ref(), idx.as_ref(), meta.as_ref()] {
            f.put_u64_le(self.buf.len() as u64);
            self.buf.put_slice(s);
            f.put_u64_le(s.len() as u64);
        }
        let tail_crc = crc32fast::hash(&self.buf[meta_tail_offset as usize..]);
        f.put_u32_le(crc32fast::hash(&f));
        f.put_u32_le(tail_crc);
        f.put_slice(SST_MAGIC_V4);
        self.buf.put_slice(&f);
        Ok(Bs {
            bytes: self.buf.freeze(),
            meta_tail_offset,
            bounds,
            tenant_bytes: self.tenant_bytes,
        })
    }
}

pub(crate) struct PendingBlock {
    entries: Vec<(B, Ev)>,
    approx_bytes: usize,
    compression: SstCompression,
    pax_enabled: bool,
}

pub(crate) struct EncodedBlock {
    first_internal_key: B,
    last_pfx: Option<B>,
    zonemap: BlockZoneMap,
    encoded: Vec<u8>,
    raw_approx_bytes: usize,
}

impl PendingBlock {
    pub(crate) fn encode(self) -> EncodedBlock {
        let zonemap = build_block_zonemap(&self.entries);
        let last_pfx = self
            .entries
            .last()
            .and_then(|(k, _)| row_version_prefix_of_ik(k).map(B::copy_from_slice));
        let first_internal_key = self.entries[0].0.clone();
        let raw_approx_bytes = self.approx_bytes;
        let encoded = encode_data_block(
            &self.entries,
            self.approx_bytes,
            self.compression,
            self.pax_enabled,
        );
        EncodedBlock {
            first_internal_key,
            last_pfx,
            zonemap,
            encoded,
            raw_approx_bytes,
        }
    }
}

/// Asynchronous SST v4 builder that offloads block ZoneMap + PAX transposition + Zstd/LZ4
/// compression to bounded parallel `spawn_blocking` tasks (up to 4 in-flight blocks),
/// keeping Tokio async workers completely free during compaction.
pub(crate) struct ParallelSstBuilder {
    inner: Option<SstBuilder>,
    in_flight: std::collections::VecDeque<tokio::task::JoinHandle<EncodedBlock>>,
    max_in_flight: usize,
    in_flight_raw_bytes: usize,
    completed_raw_bytes: u64,
    completed_encoded_bytes: u64,
}

impl ParallelSstBuilder {
    pub(crate) fn with_options(
        blk_sz: usize,
        bpk: usize,
        compression: SstCompression,
        pax_enabled: bool,
    ) -> Self {
        Self {
            inner: Some(SstBuilder::with_options(blk_sz, bpk, compression, pax_enabled)),
            in_flight: std::collections::VecDeque::with_capacity(4),
            max_in_flight: 4,
            in_flight_raw_bytes: 0,
            completed_raw_bytes: 0,
            completed_encoded_bytes: 0,
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.inner.as_ref().is_none_or(SstBuilder::is_empty)
    }

    /// Estimated on-disk compressed SST size (written encoded bytes + ratio-scaled pending/in-flight
    /// bytes), used to cut SST files near their true compressed target size rather than uncompressed bytes.
    #[inline]
    pub(crate) fn estimated_compressed_bytes(&self) -> usize {
        let Some(inner) = self.inner.as_ref() else {
            return 0;
        };
        let written = inner.buf.len();
        let unencoded = inner.pending_bytes.saturating_add(self.in_flight_raw_bytes);
        let scaled = if self.completed_raw_bytes > 0 {
            let num = (unencoded as u128).saturating_mul(self.completed_encoded_bytes as u128);
            let est = (num / (self.completed_raw_bytes as u128)) as usize;
            est.clamp(unencoded / 10, unencoded)
        } else {
            unencoded
        };
        written.saturating_add(scaled)
    }

    pub(crate) async fn add(&mut self, ik: B, val: Ev) -> R<()> {
        if let Some(job) = self.inner.as_mut().unwrap().add_deferred(ik, val)? {
            let job_bytes = job.approx_bytes;
            let h = tokio::task::spawn_blocking(move || job.encode());
            self.in_flight.push_back(h);
            self.in_flight_raw_bytes = self.in_flight_raw_bytes.saturating_add(job_bytes);
            if self.in_flight.len() >= self.max_in_flight {
                self.drain_one().await?;
            }
        }
        Ok(())
    }

    async fn drain_one(&mut self) -> R<()> {
        if let Some(h) = self.in_flight.pop_front() {
            let enc = h
                .await
                .map_err(|e| int_err(format!("parallel sst block encode panicked: {e}")))?;
            self.in_flight_raw_bytes = self
                .in_flight_raw_bytes
                .saturating_sub(enc.raw_approx_bytes);
            self.completed_raw_bytes = self
                .completed_raw_bytes
                .saturating_add(enc.raw_approx_bytes as u64);
            self.completed_encoded_bytes = self
                .completed_encoded_bytes
                .saturating_add(enc.encoded.len() as u64);
            self.inner.as_mut().unwrap().push_encoded_block(enc);
        }
        Ok(())
    }

    pub(crate) async fn finish(mut self) -> R<Bs> {
        while !self.in_flight.is_empty() {
            self.drain_one().await?;
        }
        self.in_flight_raw_bytes = 0;
        let inner = self.inner.take().unwrap();
        if inner.approx_bytes() >= 256 << 10 {
            blocking("SST finish", move || inner.finish()).await?
        } else {
            inner.finish()
        }
    }

    pub(crate) async fn finish_with_sha256(mut self) -> R<(Bs, [u8; 32])> {
        while !self.in_flight.is_empty() {
            self.drain_one().await?;
        }
        self.in_flight_raw_bytes = 0;
        let inner = self.inner.take().unwrap();
        blocking("SST finish+sha256", move || {
            use sha2::{Digest, Sha256};
            let built = inner.finish()?;
            let digest: [u8; 32] = Sha256::digest(&built.bytes).into();
            Ok((built, digest))
        })
        .await?
    }
}

impl Drop for ParallelSstBuilder {
    fn drop(&mut self) {
        for h in self.in_flight.drain(..) {
            h.abort();
        }
    }
}

fn parse_tail(sst: &Sm, id: u128, tail: &B, base: u64) -> R<Sfm> {
    bail_if!(tail.len() < FOOTER_LEN, cor("sst4 tail too small"));
    let f = &tail[tail.len() - FOOTER_LEN..];
    bail_if!(&f[56..64] != SST_MAGIC_V4, cor("invalid sst4 magic"));
    bail_if!(
        u32_le(f, 48) != crc32fast::hash(&f[0..48]),
        cor("sst4 footer crc mismatch")
    );
    let body_end = tail.len() - FOOTER_LEN;
    let tail_start = usize::try_from(
        u64_le(f, 0)
            .checked_sub(base)
            .ok_or_else(|| cor("sst4 tail underflow"))?,
    )
    .map_err(|_| cor("sst4 tail overflow"))?;
    bail_if!(
        tail_start > body_end || u32_le(f, 52) != crc32fast::hash(&tail[tail_start..body_end]),
        cor("sst4 tail crc mismatch")
    );
    let part_range = |i: usize| -> R<(usize, usize)> {
        let s = usize::try_from(
            u64_le(f, i)
                .checked_sub(base)
                .ok_or_else(|| cor("sst4 tail underflow"))?,
        )
        .map_err(|_| cor("sst4 tail overflow"))?;
        let len = usize::try_from(u64_le(f, i + 8)).map_err(|_| cor("sst4 tail overflow"))?;
        let e = s
            .checked_add(len)
            .ok_or_else(|| cor("sst4 tail overflow"))?;
        bail_if!(e > body_end, cor("sst4 tail out of bounds"));
        Ok((s, e))
    };
    let data_end = u64_le(f, 0);
    let (fs, fe) = part_range(0)?;
    let (is, ie) = part_range(16)?;
    let (ms, me) = part_range(32)?;
    let bloom = BloomFilter::decode(tail.slice(fs..fe))?;
    let index = decode_index_v4(&tail[is..ie], data_end)?;
    let meta_plain = decompress_framed(&tail[ms..me], crate::wal::MAX_LZ4_DECOMPRESS_BYTES)?;
    let meta_v4: SstMetaV4 =
        de_exact(&meta_plain).ok_or_else(|| cor("sst4 meta: corrupt or trailing bytes"))?;
    if !meta_v4.zonemaps.is_empty() {
        bail_if!(
            meta_v4.zonemaps.len() != index.len(),
            cor("sst4 zonemaps length mismatch")
        );
        for zm in &meta_v4.zonemaps {
            for (_, mm) in &zm.cols {
                if let ColMinMax::StrPrefix16 { min_len, max_len, .. } = mm {
                    bail_if!(
                        *min_len > 16 || *max_len > 16,
                        cor("sst4 zonemap StrPrefix16 length out of bounds")
                    );
                }
            }
        }
    }
    Ok(Sfm {
        sst_id_num: id,
        sst_id: Arc::from(sst.id.as_str()),
        sst_path: Arc::from(sst.path.as_str()),
        bloom,
        index,
        bounds: meta_v4.bounds,
        zonemaps: meta_v4.zonemaps,
    })
}

#[derive(Clone)]
pub struct SstReader(Arc<Sfm>, Osc, Tc);

struct SstSeq(Osc, Tc, usize, Vec<Sm>, usize, Option<(B, B)>);
impl SstSeq {
    async fn next_open(&mut self, mut skip: impl FnMut(&Sm) -> bool) -> R<Option<SstReader>> {
        while self.4 < self.3.len() && skip(&self.3[self.4]) {
            self.4 += 1;
        }
        ret_if!(self.4 >= self.3.len(), Ok(None));
        let meta = self.3[self.4].clone();
        self.4 += 1;
        Ok(Some(
            SstReader::open(self.0.clone(), self.1.clone(), &meta, self.2).await?,
        ))
    }
}

struct CursorPrefetch {
    bypass_cache: bool,
    use_l2: bool,
    seq_blocks: u16,
    checked_up_to: usize,
    queue: std::collections::VecDeque<(usize, Pending)>,
    zone_preds: Option<Arc<[ZoneMapPred]>>,
    zonemap_skipped: Option<Arc<std::sync::atomic::AtomicU64>>,
    col_mask: Option<Arc<[bool]>>,
}
impl CursorPrefetch {
    fn bypass() -> Self { Self::with_opts(true, None, None) }
    fn with_opts(
        bypass_cache: bool,
        zone_preds: Option<Arc<[ZoneMapPred]>>,
        zonemap_skipped: Option<Arc<std::sync::atomic::AtomicU64>>,
    ) -> Self {
        Self {
            bypass_cache,
            use_l2: !bypass_cache,
            seq_blocks: 0,
            checked_up_to: 0,
            queue: std::collections::VecDeque::new(),
            zone_preds,
            zonemap_skipped,
            col_mask: None,
        }
    }
    fn clear(&mut self) {
        self.seq_blocks = 0;
        self.checked_up_to = 0;
        self.queue.clear();
    }
}
impl Drop for CursorPrefetch {
    fn drop(&mut self) {
        self.clear();
    }
}

/// Zero-copy SST v4 forward cursor backed by `OwnedBlockCursor` (no per-entry Vec allocation).
pub struct SstCursor {
    reader: Option<SstReader>,
    next_blk: usize,
    seek_target: Option<B>,
    end_bound: Option<B>,
    blk_cur: Option<OwnedBlockCursor>,
    seq: Option<Box<SstSeq>>,
    prefetch: CursorPrefetch,
}

impl SstCursor {
    pub(crate) fn concat_with_bypass(
        st: Osc,
        ca: Tc,
        sm: usize,
        ssts: Vec<Sm>,
        r: Option<(&[u8], &[u8])>,
        bypass: bool,
    ) -> Self {
        Self::concat_opts(st, ca, sm, ssts, r, bypass, None, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn concat_opts(
        st: Osc,
        ca: Tc,
        sm: usize,
        ssts: Vec<Sm>,
        r: Option<(&[u8], &[u8])>,
        bypass: bool,
        zone_preds: Option<Arc<[ZoneMapPred]>>,
        zonemap_skipped: Option<Arc<std::sync::atomic::AtomicU64>>,
    ) -> Self {
        let rng = r.map(|(s, e)| (B::copy_from_slice(s), B::copy_from_slice(e)));
        Self {
            reader: None,
            next_blk: 0,
            seek_target: None,
            end_bound: None,
            blk_cur: None,
            seq: Some(Box::new(SstSeq(st, ca, sm, ssts, 0, rng))),
            prefetch: CursorPrefetch::with_opts(bypass, zone_preds, zonemap_skipped),
        }
    }

    pub(crate) fn with_col_mask(mut self, col_mask: Option<Arc<[bool]>>) -> Self {
        self.prefetch.col_mask = col_mask;
        self
    }

    pub fn peek(&self) -> Option<(&[u8], &Ev)> {
        self.blk_cur.as_ref()?.peek()
    }

    /// Fast single-SST block-slice visitor avoiding per-row virtual dispatch & Vec allocation.
    pub(crate) async fn visit_single_visible_seek(
        &mut self,
        ts: Lsn,
        end_bound: &[u8],
        mut on: impl FnMut(&[u8], &Ev, Lsn, &mut Vec<u8>) -> R<crate::VisitAction>,
    ) -> R<(u64, u64, u64)> {
        let (mut last, mut has, mut seek_buf) =
            (Vec::with_capacity(64), false, Vec::with_capacity(64));
        let (mut vis_keys, mut seek_jumps, mut blocks_skipped) = (0u64, 0u64, 0u64);
        loop {
            if let Some(mut cur) = self.blk_cur.take() {
                let mut did_seek = false;
                let mut first_in_cur = true;
                loop {
                    let step = !first_in_cur;
                    first_in_cur = false;
                    let eff_end = match self.end_bound.as_deref() {
                        Some(e) if e < end_bound => e,
                        _ => end_bound,
                    };
                    match cur.advance_visible_in_mem(
                        ts,
                        has.then_some(last.as_slice()),
                        Some(eff_end),
                        step,
                    )? {
                        AdvanceState::Ready => {
                            let (ik, val) = cur.peek().unwrap();
                            let (uk, kts) = decode_mvcc_key(ik)?;
                            vis_keys += 1;
                            last.clear();
                            last.extend_from_slice(uk);
                            has = true;
                            match on(&last, val, kts, &mut seek_buf)? {
                                crate::VisitAction::Continue => {}
                                crate::VisitAction::Stop => {
                                    self.blk_cur = Some(cur);
                                    return Ok((vis_keys, seek_jumps, blocks_skipped));
                                }
                                crate::VisitAction::SeekTo => {
                                    if !seek_buf.is_empty() && seek_buf.as_slice() > last.as_slice()
                                    {
                                        seek_jumps += 1;
                                        if seek_buf.as_slice() >= end_bound {
                                            return Ok((vis_keys, seek_jumps, blocks_skipped));
                                        }
                                        self.blk_cur = Some(cur);
                                        let (alive, bskip) = self.seek_ge(&seek_buf, ts).await?;
                                        blocks_skipped += bskip;
                                        if !alive {
                                            return Ok((vis_keys, seek_jumps, blocks_skipped));
                                        }
                                        did_seek = true;
                                        break;
                                    }
                                }
                            }
                        }
                        AdvanceState::PastEnd => {
                            self.prefetch.clear();
                            self.reader = None;
                            self.seq = None;
                            return Ok((vis_keys, seek_jumps, blocks_skipped));
                        }
                        AdvanceState::Exhausted => break,
                    }
                }
                if did_seek {
                    continue;
                }
            }
            if !self.load_next(has.then_some(last.as_slice()), None).await? {
                return Ok((vis_keys, seek_jumps, blocks_skipped));
            }
        }
    }

    /// Direct PAX-aware block visitor for vectorized OLAP scans over a single bottom-level SST.
    /// Supports both direct native rows (`mvcc_read_ts = None`, `PAX_MODE_DIRECT_ROW`) and
    /// Percolator MVCC inline rows (`mvcc_read_ts = Some((read_ts, state))`, `PAX_MODE_MVCC_INLINE_ROW`).
    /// Yields `PaxOrKv::Pax(pax_block, visible_row_indices)` for eligible `BLOCK_KIND_PAX` blocks
    /// and `PaxOrKv::Kv(uk, val_bytes, mvcc_state)` for `BLOCK_KIND_KV` Put entries.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn visit_single_pax_or_kv(
        &mut self,
        ts: Lsn,
        start_bound: &[u8],
        end_bound: &[u8],
        mut mvcc_read_ts: Option<(u64, &mut MvccPaxState)>,
        mut shadowed: Option<&mut std::collections::HashMap<B, (u64, bool)>>,
        mut on_item: impl FnMut(PaxOrKv<'_>) -> R<bool>,
    ) -> R<u64> {
        let mut last = Vec::with_capacity(64);
        let mut has = false;
        let mut vis_keys = 0u64;
        let mut vis_rows = Vec::with_capacity(512);
        let target_mode = if mvcc_read_ts.is_some() {
            PAX_MODE_MVCC_INLINE_ROW
        } else {
            PAX_MODE_DIRECT_ROW
        };
        loop {
            if let Some(mut cur) = self.blk_cur.take() {
                let eff_end = match self.end_bound.as_deref() {
                    Some(e) if e < end_bound => e,
                    _ => end_bound,
                };
                if let Some(pax) = cur.blk.as_pax().filter(|p| p.row_mode() == target_mode) {
                    let hit_end = if let Some((read_ts, ref mut st)) = mvcc_read_ts {
                        let (hit, skipped) = pax.collect_mvcc_visible_rows(
                            (!has).then_some(start_bound),
                            eff_end,
                            ts,
                            read_ts,
                            &mut last,
                            &mut has,
                            &mut st.last_lk,
                            &mut st.lk_done,
                            shadowed.as_deref_mut(),
                            &mut vis_rows,
                            &mut st.max_future_cts,
                        )?;
                        st.skipped += skipped;
                        hit
                    } else {
                        pax.collect_visible_rows(
                            (!has).then_some(start_bound),
                            eff_end,
                            ts,
                            &mut last,
                            &mut has,
                            shadowed.as_deref_mut(),
                            &mut vis_rows,
                        )?
                    };
                    if !vis_rows.is_empty() {
                        vis_keys += vis_rows.len() as u64;
                        if !on_item(PaxOrKv::Pax(pax, &vis_rows))? {
                            return Ok(vis_keys);
                        }
                    }
                    if hit_end {
                        self.prefetch.clear();
                        self.reader = None;
                        self.seq = None;
                        return Ok(vis_keys);
                    }
                } else {
                    let mut first_in_cur = true;
                    loop {
                        let step = !first_in_cur;
                        first_in_cur = false;
                        match cur.advance_visible_in_mem(
                            ts,
                            has.then_some(last.as_slice()),
                            Some(eff_end),
                            step,
                        )? {
                            AdvanceState::Ready => {
                                let (ik, val) = cur.peek().unwrap();
                                let (uk, kts) = decode_mvcc_key(ik)?;
                                vis_keys += 1;
                                last.clear();
                                last.extend_from_slice(uk);
                                has = true;
                                if let Some(sh) = shadowed.as_deref_mut() {
                                    if let Some((read_ts, _)) = &mvcc_read_ts {
                                        if let Some((lk_pfx, cts)) =
                                            simpledb_common::codec::mvcc_write_key_prefix_and_ts(&last)
                                            && let Some((upper_cts, bottom_won)) = sh.get_mut(lk_pfx)
                                        {
                                            if cts <= *upper_cts {
                                                continue;
                                            }
                                            if cts <= *read_ts
                                                && let Ev::Put(vb) = val
                                                && !matches!(
                                                    crate::mvcc_lock::MvccWrite::decode_ref(vb.as_ref())?,
                                                    crate::mvcc_lock::MvccWriteRef::Rollback
                                                        | crate::mvcc_lock::MvccWriteRef::Lock
                                                )
                                            {
                                                *bottom_won = true;
                                            }
                                        }
                                    } else if let Some((upper_kts, bottom_won)) = sh.get_mut(last.as_slice()) {
                                        if kts <= *upper_kts {
                                            continue;
                                        }
                                        *bottom_won = true;
                                    }
                                }
                                if let Ev::Put(vb) = val {
                                    let mvcc_opt = mvcc_read_ts.as_mut().map(|(_, s)| &mut **s);
                                    if !on_item(PaxOrKv::Kv(&last, vb.as_ref(), mvcc_opt))? {
                                        return Ok(vis_keys);
                                    }
                                }
                            }
                            AdvanceState::PastEnd => {
                                self.prefetch.clear();
                                self.reader = None;
                                self.seq = None;
                                return Ok(vis_keys);
                            }
                            AdvanceState::Exhausted => break,
                        }
                    }
                }
            }
            if !self.load_next(has.then_some(last.as_slice()), None).await? {
                return Ok(vis_keys);
            }
        }
    }

    pub async fn next_internal(&mut self, skip: Option<&[u8]>) -> R<Option<(B, Ev)>> {
        ret_if!(!self.seek_next_visible(u64::MAX, skip, false).await?, Ok(None));
        let cur = self.blk_cur.as_mut().unwrap();
        let it = cur.current_owned();
        if !cur.advance()? {
            self.blk_cur = None;
        }
        Ok(Some(it))
    }

    pub async fn seek_next_visible(
        &mut self,
        ts: Lsn,
        skip: Option<&[u8]>,
        mut st: bool,
    ) -> R<bool> {
        loop {
            when!(let Some(r) = self.try_advance_in_mem(ts, skip, st) => return r);
            st = false;
            ret_if!(!self.load_next(skip, None).await?, Ok(false));
        }
    }

    /// Jump forward to the first visible entry with `user_key >= target`, using restart-point
    /// binary search inside the loaded block and index binary-search across SST blocks/files.
    pub async fn seek_ge(&mut self, target: &[u8], ts: Lsn) -> R<(bool, u64)> {
        let past_end = self.end_bound.as_deref().is_some_and(|e| target >= e)
            || self
                .seq
                .as_ref()
                .and_then(|t| t.5.as_ref())
                .is_some_and(|(_, e)| target >= e.as_ref());
        if past_end {
            self.prefetch.clear();
            self.blk_cur = None;
            self.reader = None;
            self.seq = None;
            return Ok((false, 0));
        }
        let mut blocks_skipped = 0u64;
        if let Some(ref mut cur) = self.blk_cur
            && cur.is_valid()
        {
            if let Ok((uk, kts)) = decode_mvcc_key(&cur.key_buf)
                && uk >= target
            {
                if self.end_bound.as_deref().is_some_and(|e| uk >= e) {
                    self.prefetch.clear();
                    self.blk_cur = None;
                    self.reader = None;
                    self.seq = None;
                    return Ok((false, 0));
                }
                if kts <= ts {
                    cur.ensure_materialized()?;
                    return Ok((true, 0));
                }
            }
            if cur.last_key_ge(target)? {
                if cur.seek_ge(target, u64::MAX)?
                    && let Some(res) = self.try_advance_in_mem(ts, None, false)
                {
                    return Ok((res?, 0));
                }
            } else {
                self.blk_cur = None;
            }
        } else {
            self.blk_cur = None;
        }
        if let Some(ref r) = self.reader {
            if target > r.0.bounds.max_user_key.as_ref() {
                blocks_skipped += r.0.index.len().saturating_sub(self.next_blk) as u64;
                self.prefetch.clear();
                self.reader = None;
            } else {
                let rel = r.0.index[self.next_blk..]
                    .partition_point(|b| !cmp_ik(&b.first_internal_key, target, u64::MAX).is_gt());
                let target_bi = if rel == 0 {
                    self.next_blk
                } else {
                    self.next_blk + rel - 1
                };
                if target_bi > self.next_blk {
                    blocks_skipped += (target_bi - self.next_blk) as u64;
                    self.next_blk = target_bi;
                    self.prefetch.clear();
                }
                self.seek_target = Some(B::copy_from_slice(target));
            }
        }
        loop {
            if let Some(r) = self.try_advance_in_mem(ts, None, false) {
                return Ok((r?, blocks_skipped));
            }
            if !self.load_next(None, Some(target)).await? {
                return Ok((false, blocks_skipped));
            }
        }
    }

    fn init_reader(&mut self, r: SstReader, range: Option<(&[u8], &[u8])>) {
        self.prefetch.clear();
        self.blk_cur = None;
        if let Some((s, e)) = range {
            ret_if!(r.range_empty(s, e), ());
            let bi = r
                .0
                .index
                .partition_point(|b| !cmp_ik(&b.first_internal_key, s, u64::MAX).is_gt());
            self.next_blk = bi.saturating_sub(1);
            self.seek_target = Some(B::copy_from_slice(s));
            self.end_bound = Some(B::copy_from_slice(e));
        } else {
            self.next_blk = 0;
            self.seek_target = None;
            self.end_bound = None;
        }
        self.reader = Some(r);
    }

    async fn load_next(&mut self, skip: Option<&[u8]>, seek_ge: Option<&[u8]>) -> R<bool> {
        loop {
            if let Some(bm) = self
                .reader
                .as_ref()
                .and_then(|r| r.0.index.get(self.next_blk).cloned())
            {
                if let Some(e) = &self.end_bound
                    && !cmp_ik(&bm.first_internal_key, e, u64::MAX).is_lt()
                {
                    self.prefetch.clear();
                    self.reader = None;
                    self.seq = None;
                    return Ok(false);
                }
                let cur_bi = self.next_blk;
                self.next_blk += 1;
                if let Some(ref zp) = self.prefetch.zone_preds
                    && let Some(zm) = self.reader.as_ref().and_then(|r| r.0.zonemaps.get(cur_bi))
                    && !zm.may_match(zp)
                {
                    if let Some(ref cnt) = self.prefetch.zonemap_skipped {
                        cnt.fetch_add(1, RLX);
                    }
                    self.seek_target = None;
                    continue;
                }
                let r = self.reader.as_ref().unwrap();
                let prefetched = self.prefetch.take(cur_bi, r).await?;
                if self.seek_target.is_none() && (self.prefetch.bypass_cache || self.prefetch.seq_blocks >= 1) {
                    self.prefetch
                        .schedule(r, self.next_blk, self.end_bound.as_deref());
                }
                let dec = match prefetched {
                    Some(d) => d,
                    None if self.prefetch.bypass_cache => {
                        r.0.read_block_bypass(&r.1, &r.2, &bm, self.prefetch.use_l2).await?
                    }
                    None => r.0.read_block(&r.1, &r.2, &bm).await?,
                };
                let mut cur = OwnedBlockCursor::with_col_mask(dec, self.prefetch.col_mask.clone());
                let positioned = if let Some(s) = self.seek_target.take() {
                    cur.seek_ge(&s, u64::MAX)?
                } else {
                    cur.advance()?
                };
                if positioned {
                    self.prefetch.seq_blocks = self.prefetch.seq_blocks.saturating_add(1);
                    self.blk_cur = Some(cur);
                    return Ok(true);
                }
                continue;
            }
            self.prefetch.clear();
            self.reader = None;
            let t = some_or!(self.seq.as_deref_mut() => return Ok(false));
            let rng = t.5.clone();
            let nxt = t
                .next_open(|m| {
                    skip.is_some_and(|sk| m.max_user_key.as_ref() <= sk)
                        || seek_ge.is_some_and(|tg| m.max_user_key.as_ref() < tg)
                })
                .await?;
            let r = some_or!(nxt => { self.seq = None; return Ok(false); });
            let eff_range = rng.as_ref().map(|(s, e)| {
                let mut st: &[u8] = s.as_ref();
                if let Some(sk) = skip
                    && sk > st
                {
                    st = sk;
                }
                if let Some(tg) = seek_ge
                    && tg > st
                {
                    st = tg;
                }
                (st, e.as_ref())
            });
            self.init_reader(r, eff_range);
            if eff_range.is_none()
                && let Some(tg) = seek_ge
                && let Some(ref rd) = self.reader
            {
                let bi = rd
                    .0
                    .index
                    .partition_point(|b| !cmp_ik(&b.first_internal_key, tg, u64::MAX).is_gt());
                self.next_blk = bi.saturating_sub(1);
                self.seek_target = Some(B::copy_from_slice(tg));
            }
        }
    }

    pub fn try_advance_in_mem(
        &mut self,
        ts: Lsn,
        skip: Option<&[u8]>,
        step: bool,
    ) -> Option<R<bool>> {
        let cur = self.blk_cur.as_mut()?;
        match cur.advance_visible_in_mem(ts, skip, self.end_bound.as_deref(), step) {
            Ok(AdvanceState::Ready) => Some(Ok(true)),
            Ok(AdvanceState::PastEnd) => {
                self.blk_cur = None;
                self.reader = None;
                self.seq = None;
                Some(Ok(false))
            }
            Ok(AdvanceState::Exhausted) => {
                self.blk_cur = None;
                None
            }
            Err(e) => Some(Err(e)),
        }
    }
}

/// Reverse cursor over SST v4/v4.1 files (`ORDER BY pk DESC`) using lazy `OwnedBlockRevCursor`
/// (decodes at most one 16-entry restart group at a time instead of `decode_all_entries()`).
pub struct SstRevCursor(
    Option<SstReader>,
    B,
    B,
    Lsn,
    Option<usize>,
    Option<OwnedBlockRevCursor>,
    bool,
    Option<Box<SstSeq>>,
    Option<Arc<[bool]>>,
);

impl SstRevCursor {
    pub(crate) fn concat(
        st: Osc,
        ca: Tc,
        sm: usize,
        ssts: Vec<Sm>,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
    ) -> Self {
        let done = s >= e || ssts.is_empty();
        Self(
            None,
            B::copy_from_slice(s),
            B::copy_from_slice(e),
            ts,
            None,
            None,
            done,
            Some(Box::new(SstSeq(st, ca, sm, ssts, 0, None))),
            None,
        )
    }

    pub(crate) fn with_col_mask(mut self, col_mask: Option<Arc<[bool]>>) -> Self {
        self.8 = col_mask;
        self
    }

    async fn next_sst(&mut self) -> R<bool> {
        (self.0, self.4, self.5) = (None, None, None);
        let hi = self.2.clone();
        let t = some_or!(self.7.as_deref_mut() => { self.6 = true; return Ok(false) });
        when!(self.2 <= self.1 => self.6 = true; return Ok(false));
        let next = t
            .next_open(|m| m.min_user_key.as_ref() >= hi.as_ref())
            .await?;
        let r = some_or!(next => { self.6 = true; return Ok(false) });
        when!(!r.0.index.is_empty() && !r.range_empty(&self.1, &self.2) => self.0 = Some(r));
        Ok(true)
    }

    pub async fn prev_visible(&mut self, below: Option<&[u8]>) -> R<Option<(B, Lsn, Ev)>> {
        ret_if!(self.6, Ok(None));
        let mut jumped = false;
        when!(let Some(b) = below, b < self.2.as_ref() => (self.2, jumped) = (B::copy_from_slice(b), true));
        loop {
            when!(self.2 <= self.1 => self.6 = true; return Ok(None));
            if self
                .0
                .as_ref()
                .is_none_or(|r| self.2.as_ref() <= r.0.bounds.min_user_key.as_ref())
            {
                ret_if!(!self.next_sst().await?, Ok(None));
                continue;
            }
            let bi = if !jumped
                && let (Some(bi), Some(cur)) = (self.4, self.5.as_ref())
                && cur.has_prev()
            {
                bi
            } else {
                jumped = false;
                let r = self.0.as_ref().unwrap();
                let c = r
                    .0
                    .index
                    .partition_point(|b| cmp_ik(&b.first_internal_key, &self.2, u64::MAX).is_lt());
                let bi = some_or!(c.checked_sub(1) => { ret_if!(!self.next_sst().await?, Ok(None)); continue });
                if self.4 != Some(bi) {
                    let bm = r.0.index[bi].clone();
                    let dec = r.0.read_block(&r.1, &r.2, &bm).await?;
                    (self.5, self.4) = (
                        Some(OwnedBlockRevCursor::with_col_mask(dec, self.8.clone())),
                        Some(bi),
                    );
                    if bi > 0 {
                        let prev_bm = r.0.index[bi - 1].clone();
                        let prev_key = Bck {
                            sst_id: r.0.sst_id_num,
                            offset: prev_bm.offset,
                        };
                        if !r.2.has_l1_block(prev_key) {
                            let (meta, st, ca) = (r.0.clone(), r.1.clone(), r.2.clone());
                            tokio::spawn(async move {
                                let _ = meta.read_block(&st, &ca, &prev_bm).await;
                            });
                        }
                    }
                }
                if !self.5.as_mut().unwrap().seek_lt(&self.2)? {
                    ret_if!(!self.next_sst().await?, Ok(None));
                    continue;
                }
                bi
            };
            match self
                .5
                .as_mut()
                .unwrap()
                .next_prev_visible(&self.1, self.3, bi > 0)?
            {
                RevStep::Hit(ukb, ts, ev) => {
                    self.2 = ukb.clone();
                    return Ok(Some((ukb, ts, ev)));
                }
                RevStep::NeedsCrossBlockLookup(ukb) => {
                    self.2 = ukb.clone();
                    let hit = self
                        .0
                        .as_ref()
                        .unwrap()
                        .get_latest_visible_projected(&ukb, self.3, self.8.as_deref())
                        .await?;
                    when!(let Some((t, v)) = hit => return Ok(Some((ukb, t, v))));
                }
                RevStep::BelowMin => {
                    self.6 = true;
                    return Ok(None);
                }
                RevStep::Exhausted => {
                    if bi == 0 {
                        ret_if!(!self.next_sst().await?, Ok(None));
                    } else {
                        jumped = true;
                    }
                }
            }
        }
    }
}

pub(crate) struct PointLookup<'a>(&'a [u8], Lsn, (u64, u64));
impl<'a> PointLookup<'a> {
    pub(crate) fn new(uk: &'a [u8], ts: Lsn) -> Self {
        Self(uk, ts, crate::bloom::double_hash(uk))
    }
}

impl Sfm {
    async fn fetch_and_decode_block(&self, st: &Osc, e: &Bie) -> R<(Arc<Db>, B)> {
        bail_if!(
            (e.len as usize) < MIN_ENCODED_BLOCK_BYTES || (e.len as usize) > MAX_ENCODED_BLOCK_BYTES,
            cor("sst block len out of bounds")
        );
        let end = e.offset.checked_add(e.len as u64).ok_or_else(|| cor("sst range overflow"))?;
        let raw = st.get_range(&self.sst_path, e.offset, end).await?;
        let dec = if raw.len() >= 8192 {
            let raw_c = raw.clone();
            Arc::new(blocking("decode SST block", move || decode_data_block(&raw_c)).await??)
        } else {
            Arc::new(decode_data_block(&raw)?)
        };
        Ok((dec, raw))
    }

    async fn read_block(&self, st: &Osc, ca: &Tc, e: &Bie) -> R<Arc<Db>> {
        let key = Bck { sst_id: self.sst_id_num, offset: e.offset };
        ca.get_or_load_block(key, &self.sst_id, || async {
            let (d, raw) = self.fetch_and_decode_block(st, e).await?;
            Ok((d, Some(raw)))
        })
        .await
    }

    /// L1-bypassing block read for OLAP (`use_l2 = true`) and Compaction (`use_l2 = false`):
    /// reuses L1 if already resident; when `use_l2` is enabled, hits & populates local NVMe L2
    /// without polluting OLTP L1 RAM; compaction sets `use_l2 = false` to bypass both tiers.
    async fn read_block_bypass(&self, st: &Osc, ca: &Tc, e: &Bie, use_l2: bool) -> R<Arc<Db>> {
        let key = Bck { sst_id: self.sst_id_num, offset: e.offset };
        if let Some(dec) = ca.get_block_bypass(key).await { return Ok(dec); }
        if use_l2 && let Some(dec) = ca.get_decoded_l2(key, &self.sst_id).await { return Ok(dec); }
        let (dec, raw) = self.fetch_and_decode_block(st, e).await?;
        if use_l2 { ca.schedule_l2_write_raw(key, &self.sst_id, raw); }
        Ok(dec)
    }

    pub(crate) async fn lookup(
        &self,
        st: &Osc,
        ca: &Tc,
        pl: &PointLookup<'_>,
    ) -> R<Option<(Lsn, Ev)>> {
        self.lookup_projected(st, ca, pl, None).await
    }

    pub(crate) async fn lookup_projected(
        &self,
        st: &Osc,
        ca: &Tc,
        &PointLookup(uk, ts, h): &PointLookup<'_>,
        col_mask: Option<&[bool]>,
    ) -> R<Option<(Lsn, Ev)>> {
        ret_if!(
            uk < self.bounds.min_user_key.as_ref()
                || uk > self.bounds.max_user_key.as_ref()
                || !self.bloom.may_contain_hashes(h)
                || self.index.is_empty(),
            Ok(None)
        );
        let idx = self
            .index
            .partition_point(|b| !cmp_ik(&b.first_internal_key, uk, ts).is_gt())
            .saturating_sub(1);
        for blk in self.index[idx..].iter().take(2) {
            let dec = self.read_block(st, ca, blk).await?;
            if let Some(hit) = dec.lookup_latest_projected(uk, ts, col_mask)? {
                return Ok(Some(hit));
            }
            if dec.last_key_gt(uk, ts)? {
                break;
            }
        }
        Ok(None)
    }
}

impl SstReader {
    fn range_empty(&self, s: &[u8], e: &[u8]) -> bool {
        s >= e
            || e <= self.0.bounds.min_user_key.as_ref()
            || s > self.0.bounds.max_user_key.as_ref()
    }

    pub(crate) async fn cache_uploaded(ca: &Tc, sst: &Sm, b: &B) -> R<()> {
        Self::cache_full_sst(ca, sst, sst_id_key(&sst.id), b)
            .await
            .map(|_| ())
    }

    pub async fn open(st: Osc, ca: Tc, sst: &Sm, sm: usize) -> R<Self> {
        Ok(Self(Self::load_footer(&st, &ca, sst, sm).await?, st, ca))
    }

    pub async fn get_latest_visible(&self, uk: &[u8], ts: Lsn) -> R<Option<(Lsn, Ev)>> {
        self.0.lookup(&self.1, &self.2, &PointLookup::new(uk, ts)).await
    }

    pub(crate) async fn get_latest_visible_projected(
        &self,
        uk: &[u8],
        ts: Lsn,
        col_mask: Option<&[bool]>,
    ) -> R<Option<(Lsn, Ev)>> {
        self.0
            .lookup_projected(&self.1, &self.2, &PointLookup::new(uk, ts), col_mask)
            .await
    }

    pub async fn scan_range(&self, s: &[u8], e: &[u8], ts: Lsn) -> R<Vec<(B, Lsn, Ev)>> {
        self.scan_range_limit(s, e, ts, None, false, |_, _| false)
            .await
    }

    pub(crate) fn sst_id(&self) -> &str {
        self.0.sst_id.as_ref()
    }

    pub(crate) fn may_contain_write_prefix(&self, pfx_hash: (u64, u64)) -> bool {
        !self.0.bloom.has_write_prefix_bloom() || self.0.bloom.may_contain_hashes(pfx_hash)
    }

    pub(crate) fn into_cursor_all_bypass(self) -> SstCursor {
        SstCursor {
            reader: Some(self),
            next_blk: 0,
            seek_target: None,
            end_bound: None,
            blk_cur: None,
            seq: None,
            prefetch: CursorPrefetch::bypass(),
        }
    }

    pub fn into_cursor_range(self, s: &[u8], e: &[u8]) -> SstCursor {
        self.into_cursor_range_opts(s, e, false, None, None)
    }

    pub(crate) fn into_cursor_range_opts(
        self,
        s: &[u8],
        e: &[u8],
        bypass: bool,
        zone_preds: Option<Arc<[ZoneMapPred]>>,
        zonemap_skipped: Option<Arc<std::sync::atomic::AtomicU64>>,
    ) -> SstCursor {
        let mut c = SstCursor {
            reader: None,
            next_blk: 0,
            seek_target: None,
            end_bound: None,
            blk_cur: None,
            seq: None,
            prefetch: CursorPrefetch::with_opts(bypass, zone_preds, zonemap_skipped),
        };
        c.init_reader(self, Some((s, e)));
        c
    }

    pub fn into_cursor_range_rev(self, s: &[u8], e: &[u8], ts: Lsn) -> SstRevCursor {
        let done = self.0.index.is_empty() || self.range_empty(s, e);
        SstRevCursor(
            Some(self),
            B::copy_from_slice(s),
            B::copy_from_slice(e),
            ts,
            None,
            None,
            done,
            None,
            None,
        )
    }

    async fn parse_tail_offload(sst: &Sm, id: u128, tail: &B, off: u64) -> R<Arc<Sfm>> {
        if tail.len() >= 16_384 {
            let (sst_c, tail_c) = (sst.clone(), tail.clone());
            blocking("sst parse tail", move || parse_tail(&sst_c, id, &tail_c, off).map(Arc::new))
                .await?
        } else {
            parse_tail(sst, id, tail, off).map(Arc::new)
        }
    }

    // BUG-27: copy tail & blocks out of `full` (never zero-copy slice of `full`).
    async fn cache_full_sst(ca: &Tc, sst: &Sm, id: u128, full: &B) -> R<Arc<Sfm>> {
        let toff =
            usize::try_from(sst.meta_tail_offset).map_err(|_| cor("sst tail overflow"))?;
        let tail = full.get(toff..).ok_or_else(|| cor("truncated SST tail"))?;
        let tail_bytes = B::copy_from_slice(tail);
        let f = Self::parse_tail_offload(sst, id, &tail_bytes, sst.meta_tail_offset).await?;
        ca.schedule_l2_write_raw(
            Bck {
                sst_id: id,
                offset: L2_FOOTER_OFFSET,
            },
            &sst.id,
            tail_bytes,
        );
        for (i, b) in f.index.iter().enumerate() {
            when!(i > 0 && i % 64 == 0 => tokio::task::yield_now().await);
            let s = usize::try_from(b.offset).map_err(|_| cor("sst block offset overflow"))?;
            let e = s
                .checked_add(b.len as usize)
                .ok_or_else(|| cor("sst block end overflow"))?;
            let blk = full
                .get(s..e)
                .ok_or_else(|| cor("sst block out of bounds"))?;
            ca.put_encoded(
                Bck {
                    sst_id: id,
                    offset: b.offset,
                },
                B::copy_from_slice(blk),
            );
        }
        ca.put_meta(id, f.clone());
        Ok(f)
    }

    pub(crate) async fn load_footer(st: &Osc, ca: &Tc, sst: &Sm, sm: usize) -> R<Arc<Sfm>> {
        let id = sst_id_key(&sst.id);
        ca.get_or_load_meta(id, || async {
            if let Some(tail) = ca.get_footer_l2(&sst.id).await
                && let Ok(parsed) =
                    Self::parse_tail_offload(sst, id, &tail, sst.meta_tail_offset).await
            {
                return Ok(parsed);
            }
            if sst.file_size <= sm as u64 {
                let full = st
                    .get(&sst.path)
                    .await?
                    .ok_or_else(|| sto(format!("missing SST '{}'", sst.path)))?;
                return Self::cache_full_sst(ca, sst, id, &full).await;
            }
            let tail = st
                .get_range(&sst.path, sst.meta_tail_offset, sst.file_size)
                .await?;
            let parsed = Self::parse_tail_offload(sst, id, &tail, sst.meta_tail_offset).await?;
            ca.schedule_l2_write_raw(
                Bck {
                    sst_id: id,
                    offset: L2_FOOTER_OFFSET,
                },
                &sst.id,
                tail,
            );
            Ok(parsed)
        })
        .await
    }

    async fn visit_visible(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        mut skip: impl FnMut(&[u8], Lsn) -> bool,
        mut on_row: impl FnMut(B, Lsn, &Ev) -> bool,
    ) -> R<()> {
        let (mut cur, mut last, mut has) = (self.clone().into_cursor_range(s, e), Vec::new(), false);
        while cur
            .seek_next_visible(ts, has.then_some(last.as_slice()), has)
            .await?
        {
            let (ik, v) = cur.peek().unwrap();
            let (uk, kts) = decode_mvcc_key(ik)?;
            last.clear();
            last.extend_from_slice(uk);
            has = true;
            brk_if!(!skip(&last, kts) && !on_row(B::copy_from_slice(&last), kts, v));
        }
        Ok(())
    }

    pub async fn scan_range_limit(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        lim: Option<usize>,
        puts: bool,
        skip: impl FnMut(&[u8], Lsn) -> bool,
    ) -> R<Vec<(B, Lsn, Ev)>> {
        ret_if!(lim == Some(0), Ok(Vec::new()));
        let mut out = Vec::new();
        self.visit_visible(s, e, ts, skip, |k, t, v| {
            when!(!(puts && matches!(v, Ev::Delete)) => out.push((k, t, v.clone())));
            !lim.is_some_and(|l| out.len() >= l)
        })
        .await?;
        Ok(out)
    }
}

pub(crate) enum MergeSource {
    Mem(MemCursor),
    Sst(Box<SstCursor>),
}
impl MergeSource {
    pub(crate) async fn next_internal(&mut self, sk: Option<&[u8]>) -> R<Option<(B, Ev)>> {
        match self {
            Self::Mem(m) => Ok(m.next_internal(sk)),
            Self::Sst(s) => s.next_internal(sk).await,
        }
    }
    pub(crate) fn peek(&self) -> Option<(&[u8], &Ev)> {
        match self {
            Self::Mem(m) => m.peek(),
            Self::Sst(s) => s.peek(),
        }
    }
    pub(crate) fn try_advance_in_mem(&mut self, ts: Lsn, sk: Option<&[u8]>) -> Option<R<bool>> {
        match self {
            Self::Mem(m) => Some(Ok(m.seek_next_visible(ts, sk, true))),
            Self::Sst(s) => s.try_advance_in_mem(ts, sk, true),
        }
    }
    pub(crate) async fn seek_next_visible(&mut self, ts: Lsn, sk: Option<&[u8]>, st: bool) -> R<bool> {
        match self {
            Self::Mem(m) => Ok(m.seek_next_visible(ts, sk, st)),
            Self::Sst(s) => s.seek_next_visible(ts, sk, st).await,
        }
    }
    pub(crate) async fn seek_ge(&mut self, target: &[u8], ts: Lsn) -> R<(bool, u64)> {
        match self {
            Self::Mem(m) => Ok((m.seek_ge(target, ts), 0)),
            Self::Sst(s) => s.seek_ge(target, ts).await,
        }
    }
}

pub(crate) type ClippedSource = (MergeSource, Option<Scm>);
pub(crate) struct HeapMerger(
    Vec<ClippedSource>,
    BinaryHeap<Reverse<(InternalKey, usize)>>,
    Vec<Option<Ev>>,
    pub(crate) u64,
);
impl HeapMerger {
    pub(crate) async fn new(sources: Vec<ClippedSource>) -> R<Self> {
        let n = sources.len();
        let mut s = Self(sources, BinaryHeap::with_capacity(n), vec![None; n], 0);
        for i in 0..n {
            s.advance(i, None).await?;
        }
        Ok(s)
    }
    pub(crate) fn pop(&mut self) -> Option<(B, Ev, usize)> {
        let Reverse((InternalKey(ik), i)) = self.1.pop()?;
        Some((ik, self.2[i].take().expect("pending merge val"), i))
    }
    pub(crate) fn clip_allows(&self, i: usize, uk: &[u8]) -> bool {
        self.0[i].1.as_ref().is_none_or(|c| c.allows_key(uk))
    }
    pub(crate) async fn advance(&mut self, i: usize, skip: Option<&[u8]>) -> R<()> {
        if let Some((nk, nv)) = self.0[i].0.next_internal(skip).await? {
            (self.3, self.2[i]) = (self.3 + (nk.len() + nv.approx_len()) as u64, Some(nv));
            self.1.push(Reverse((InternalKey::from_raw(nk), i)));
        }
        Ok(())
    }
}

pub(crate) async fn push_clipped_sst_sources(
    out: &mut Vec<ClippedSource>,
    st: &Osc,
    ca: &Tc,
    sm: usize,
    ssts: &[Sm],
    clips: &BTreeMap<String, Scm>,
    concat: bool,
) -> R<()> {
    ret_if!(ssts.is_empty(), Ok(()));
    let any_c = !clips.is_empty() && ssts.iter().any(|s| clips.contains_key(&s.id));
    if concat && !any_c && ssts.len() > 1 {
        out.push((
            MergeSource::Sst(Box::new(SstCursor::concat_with_bypass(
                st.clone(),
                ca.clone(),
                sm,
                ssts.to_vec(),
                None,
                true,
            ))),
            None,
        ));
    } else {
        let cm: Vec<_> = ssts.iter().map(|s| clips.get(&s.id).cloned()).collect();
        for (r, clip) in open_sst_readers(st, ca, sm, ssts.iter().cloned())
            .await?
            .into_iter()
            .zip(cm)
        {
            out.push((MergeSource::Sst(Box::new(r.into_cursor_all_bypass())), clip));
        }
    }
    Ok(())
}

pub(crate) async fn open_sst_readers(
    st: &Osc,
    ca: &Tc,
    sm: usize,
    ssts: impl IntoIterator<Item = Sm>,
) -> R<Vec<SstReader>> {
    let (mut hit, mut miss) = (Vec::new(), Vec::new());
    for (i, sst) in ssts.into_iter().enumerate() {
        match ca.peek_meta(sst_id_key(&sst.id)) {
            Some(f) => {
                let _ = ca.get_meta(sst_id_key(&sst.id));
                hit.push((i, SstReader(f, st.clone(), ca.clone())));
            }
            None => miss.push((i, sst)),
        }
    }
    ret_if!(
        miss.is_empty(),
        Ok(hit.into_iter().map(|(_, r)| r).collect())
    );
    let loaded = crate::load_parallel(miss, 16, |(i, sst)| {
        let (st, ca) = (st.clone(), ca.clone());
        async move { Ok(Some((i, SstReader::open(st, ca, &sst, sm).await?))) }
    })
    .await?;
    let mut slots: Vec<Option<SstReader>> = (0..hit.len() + loaded.len()).map(|_| None).collect();
    hit.into_iter()
        .chain(loaded)
        .for_each(|(i, r)| slots[i] = Some(r));
    Ok(slots.into_iter().flatten().collect())
}

// STOR-P0-4: Normalize MVCC_WRITE (0x06) bounds by stripping `!commit_ts`.
pub(crate) fn mvcc_bound<'a>(uk: &'a [u8], fill: u8) -> Cow<'a, [u8]> {
    ret_if!(
        !simpledb_common::codec::is_mvcc_write_key(uk),
        Cow::Borrowed(uk)
    );
    let (mut v, n) = (uk.to_vec(), uk.len());
    v[n - 8..].fill(fill);
    Cow::Owned(v)
}

pub(crate) fn is_level_disjoint(ssts: &[Sm]) -> bool {
    ssts.windows(2)
        .all(|w| mvcc_bound(&w[0].max_user_key, 0xFF).as_ref() < mvcc_bound(&w[1].min_user_key, 0).as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ObjectStoreClient, bloom::double_hash, cache::TieredCache};
    use crate::mvcc_lock::{MvccWrite, MvccWriteKind};
    use proptest::prelude::*;
    use simpledb_common::Datum;
    use simpledb_common::codec::{
        encode_mvcc_key, encode_mvcc_row_logical_key, encode_mvcc_write_key,
        encode_mvcc_write_key_prefix, encode_pk_suffix, encode_row_inline_datums,
    };

    #[tokio::test]
    async fn phase_e2_cf_write_prefix_bloom_writes_smdbsst4_and_filters_misses() {
        let mut b = SstBuilder::new(4096, 10);
        let (tid, tbl) = (7u64, 42u32);
        let mut present = Vec::new();
        for id in 0i64..64 {
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)]));
            let wk = encode_mvcc_write_key(tid, tbl, &lk, 1000 + id as u64);
            let pfx = encode_mvcc_write_key_prefix(tid, tbl, &lk);
            present.push(pfx);
            b.add(encode_mvcc_key(&wk, 100), Ev::Put(B::from_static(b"v")))
                .unwrap();
        }
        let built = b.finish().unwrap();
        assert_eq!(
            &built.bytes[built.bytes.len() - 8..],
            SST_MAGIC_V4,
            "SST magic must be SMDBSST4"
        );
        let meta = mk_meta("sst-pfx", "sst/l0/write_test.sst", &built);
        let osc =
            ObjectStoreClient::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        osc.put(&meta.path, built.bytes.clone()).await.unwrap();
        let cache = TieredCache::new(1 << 20, None);
        let reader = SstReader::open(osc, cache, &meta, 0).await.unwrap();
        for pfx in &present {
            assert!(
                reader.may_contain_write_prefix(double_hash(pfx)),
                "present CF_WRITE prefix must never false-negative"
            );
        }
        let mut rejected = 0usize;
        for id in 10_000i64..10_200 {
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)]));
            let pfx = encode_mvcc_write_key_prefix(tid, tbl, &lk);
            if !reader.may_contain_write_prefix(double_hash(&pfx)) {
                rejected += 1;
            }
        }
        assert!(
            rejected >= 180,
            "expected >=90% prefix Bloom rejection for absent keys, got {rejected}/200"
        );
    }

    fn mk_meta(id: &str, path: &str, built: &BuiltSst) -> Sm {
        Sm {
            id: id.into(),
            path: path.into(),
            level: 1,
            file_size: built.bytes.len() as u64,
            meta_tail_offset: built.meta_tail_offset,
            min_user_key: built.bounds.min_user_key.clone(),
            max_user_key: built.bounds.max_user_key.clone(),
            min_ts: built.bounds.min_ts,
            max_ts: built.bounds.max_ts,
            entry_count: built.bounds.entry_count,
            tenant_bytes: built.tenant_bytes.clone(),
        }
    }

    #[tokio::test]
    async fn sst_v4_pax_roundtrip_columnar_access_and_zstd_ratio() {
        let mut b_kv_lz4 = SstBuilder::with_options(16 << 10, 10, SstCompression::Lz4, false);
        let mut b_pax_zstd = SstBuilder::with_options(16 << 10, 10, SstCompression::Zstd(1), true);
        let (tid, tbl) = (1u64, 55u32);
        let mut expected_rows = Vec::new();
        for pk in 0i64..600 {
            let rk = simpledb_common::codec::encode_row_key(tid, tbl, &[Datum::Int64(pk)]);
            let ik = encode_mvcc_key(&rk, 100);
            let row = encode_row_inline_datums(&[
                Datum::Int64(pk),
                Datum::Date(10_000 + (pk % 30) as i32),
                if pk % 7 == 0 {
                    Datum::Null
                } else {
                    Datum::Decimal(simpledb_common::Decimal::new(1000 + pk, 2))
                },
                Datum::Bool(pk % 2 == 0),
                Datum::String(if pk % 3 == 0 { "MAIL" } else { "SHIP" }.into()),
                Datum::String(format!("verbose comment text padding for row {}", pk % 11)),
            ]);
            expected_rows.push((rk, row.clone()));
            b_kv_lz4.add(ik.clone(), Ev::Put(row.clone())).unwrap();
            b_pax_zstd.add(ik, Ev::Put(row)).unwrap();
        }
        let built_lz4 = b_kv_lz4.finish().unwrap();
        let built_pax = b_pax_zstd.finish().unwrap();
        assert_eq!(&built_pax.bytes[built_pax.bytes.len() - 8..], SST_MAGIC_V4);
        assert!(
            built_pax.bytes.len() < built_lz4.bytes.len(),
            "PAX+Zstd ({}) should be smaller than KV+LZ4 ({})",
            built_pax.bytes.len(),
            built_lz4.bytes.len()
        );

        let meta = mk_meta("sst-pax", "sst/l2/pax.sst", &built_pax);
        let osc =
            ObjectStoreClient::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        osc.put(&meta.path, built_pax.bytes.clone()).await.unwrap();
        let cache = TieredCache::new(4 << 20, None);
        let reader = SstReader::open(osc, cache, &meta, 0).await.unwrap();

        // Point lookups must return bit-for-bit identical row bytes.
        for (rk, orig) in expected_rows.iter().step_by(17) {
            let hit = reader.get_latest_visible(rk, 200).await.unwrap().unwrap();
            assert_eq!(hit.0, 100);
            assert_eq!(hit.1, Ev::Put(orig.clone()));
        }

        // Direct PAX columnar visitor must see PAX blocks and exact typed column values.
        let start = simpledb_common::codec::encode_table_row_prefix(tid, tbl);
        let end = simpledb_common::codec::prefix_end(&start).unwrap();
        let mut cur = reader.clone().into_cursor_range(&start, &end);
        let mut pax_blocks = 0usize;
        let mut sum_pk = 0i64;
        let mut non_null_dec = 0usize;
        let mut mail_cnt = 0usize;
        cur.visit_single_pax_or_kv(
            200,
            &start,
            &end,
            None,
            None,
            |item| match item {
                PaxOrKv::Pax(pax, rows) => {
                    pax_blocks += 1;
                    let (k0, bm0, data0) = pax.fixed_col_raw(0).unwrap();
                    assert_eq!(k0, PaxColKind::I64);
                    assert!(bm0.is_none());
                    let (k2, bm2, _data2) = pax.fixed_col_raw(2).unwrap();
                    assert_eq!(k2, PaxColKind::Decimal16);
                    let bm2 = bm2.unwrap();
                    for &ri in rows {
                        let ri = ri as usize;
                        let pk = i64::from_le_bytes(data0[ri * 8..ri * 8 + 8].try_into().unwrap());
                        sum_pk += pk;
                        if (bm2[ri >> 3] & (1u8 << (ri & 7))) != 0 {
                            non_null_dec += 1;
                        }
                        if pax.var_cell_at(4, ri) == Some(b"MAIL") {
                            mail_cnt += 1;
                        }
                    }
                    Ok(true)
                }
                PaxOrKv::Kv(_, _, _) => panic!("expected pure PAX blocks, got KV fallback"),
            },
        )
        .await
        .unwrap();
        assert!(pax_blocks >= 2);
        assert_eq!(sum_pk, (0i64..600).sum::<i64>());
        assert_eq!(non_null_dec, (0..600).filter(|i| i % 7 != 0).count());
        assert_eq!(mail_cnt, 200);

        // Reverse scan must also reconstruct exact bit-identical rows in descending order.
        let mut rev = reader.into_cursor_range_rev(&start, &end, 200);
        let mut got_rev = Vec::new();
        while let Some((uk, _, Ev::Put(val))) = rev.prev_visible(None).await.unwrap() {
            got_rev.push((uk, val));
        }
        got_rev.reverse();
        assert_eq!(got_rev, expected_rows);
    }

    #[tokio::test]
    async fn sst_v4_mvcc_pax_roundtrip_and_visibility() {
        use crate::mvcc_lock::{MvccWrite, MvccWriteKind};
        use simpledb_common::codec::{
            MVCC_SUBTAG_ROW, encode_mvcc_write_key, encode_mvcc_write_subtag_prefix,
            encode_row_inline_datums,
        };
        use simpledb_common::types::Datum;

        let (tid, tbl) = (3u64, 19u32);
        let mut builder = SstBuilder::with_options(4096, 10, SstCompression::Zstd(1), true);
        let mut expected_v1 = 0i64;
        let mut expected_v2 = 0i64;
        let mut samples = Vec::new();
        for pk in 0i64..400 {
            let mut lk = vec![MVCC_SUBTAG_ROW];
            lk.extend_from_slice(&pk.to_be_bytes());
            // Newer version at commit_ts = 200 (only for even pks!)
            if pk % 2 == 0 {
                let wk2 = encode_mvcc_write_key(tid, tbl, &lk, 200);
                let row2 = encode_row_inline_datums(&[
                    Datum::Int64(pk * 10),
                    Datum::Date(12_000 + (pk % 20) as i32),
                    Datum::String("V2".into()),
                ]);
                let mw2 = MvccWrite {
                    start_ts: 190,
                    kind: MvccWriteKind::PutInline(row2),
                    has_overlapped_rollback: pk % 4 == 0,
                }
                .encode()
                .unwrap();
                samples.push((wk2.clone(), mw2.clone()));
                builder.add(encode_mvcc_key(&wk2, 201), Ev::Put(mw2)).unwrap();
                expected_v2 += pk * 10;
            } else {
                expected_v2 += pk;
            }
            // Base version at commit_ts = 100 (for every pk)
            let wk1 = encode_mvcc_write_key(tid, tbl, &lk, 100);
            let row1 = encode_row_inline_datums(&[
                Datum::Int64(pk),
                Datum::Date(10_000 + (pk % 20) as i32),
                Datum::String("V1".into()),
            ]);
            let mw1 = MvccWrite {
                start_ts: 90,
                kind: MvccWriteKind::PutInline(row1),
                has_overlapped_rollback: false,
            }
            .encode()
            .unwrap();
            samples.push((wk1.clone(), mw1.clone()));
            builder.add(encode_mvcc_key(&wk1, 101), Ev::Put(mw1)).unwrap();
            expected_v1 += pk;
        }
        let built = builder.finish().unwrap();
        let meta = mk_meta("sst-mvcc-pax", "sst/l1/mvcc_pax.sst", &built);
        let osc =
            ObjectStoreClient::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        osc.put(&meta.path, built.bytes.clone()).await.unwrap();
        let cache = TieredCache::new(4 << 20, None);
        let reader = SstReader::open(osc, cache, &meta, 0).await.unwrap();

        // Point lookups reconstruct bit-identical MvccWrite::PutInline (including overlapped_rollback bit).
        for (wk, orig) in samples.iter().step_by(23) {
            let hit = reader.get_latest_visible(wk, 500).await.unwrap().unwrap();
            assert_eq!(hit.1, Ev::Put(orig.clone()));
        }

        let start = encode_mvcc_write_subtag_prefix(tid, tbl, MVCC_SUBTAG_ROW);
        let end = simpledb_common::codec::prefix_end(&start).unwrap();

        // Snapshot at read_ts = 150 must see ONLY v1 (skipping future commit_ts = 200).
        let mut st150 = MvccPaxState::default();
        let mut sum150 = 0i64;
        let mut pax_blks = 0usize;
        let mut cur150 = reader.clone().into_cursor_range(&start, &end);
        cur150
            .visit_single_pax_or_kv(500, &start, &end, Some((150, &mut st150)), None, |item| {
                match item {
                    PaxOrKv::Pax(pax, rows) => {
                        assert_eq!(pax.row_mode(), PAX_MODE_MVCC_INLINE_ROW);
                        pax_blks += 1;
                        let (_, _, data0) = pax.fixed_col_raw(0).unwrap();
                        for &ri in rows {
                            let ri = ri as usize;
                            sum150 += i64::from_le_bytes(data0[ri * 8..ri * 8 + 8].try_into().unwrap());
                        }
                        Ok(true)
                    }
                    PaxOrKv::Kv(_, _, _) => panic!("expected PAX_MODE_MVCC_INLINE_ROW blocks"),
                }
            })
            .await
            .unwrap();
        assert!(pax_blks >= 2);
        assert_eq!(sum150, expected_v1);
        assert_eq!(st150.max_future_cts, Some(200));

        // Snapshot at read_ts = 250 must see v2 for even pks and v1 for odd pks (deduping older v1 on evens!).
        let mut st250 = MvccPaxState::default();
        let mut sum250 = 0i64;
        let mut cur250 = reader.into_cursor_range(&start, &end);
        cur250
            .visit_single_pax_or_kv(500, &start, &end, Some((250, &mut st250)), None, |item| {
                match item {
                    PaxOrKv::Pax(pax, rows) => {
                        let (_, _, data0) = pax.fixed_col_raw(0).unwrap();
                        for &ri in rows {
                            let ri = ri as usize;
                            sum250 += i64::from_le_bytes(data0[ri * 8..ri * 8 + 8].try_into().unwrap());
                        }
                        Ok(true)
                    }
                    PaxOrKv::Kv(_, _, _) => panic!("expected PAX_MODE_MVCC_INLINE_ROW blocks"),
                }
            })
            .await
            .unwrap();
        assert_eq!(sum250, expected_v2);
        assert_eq!(st250.skipped, 200);
    }

    #[tokio::test]
    #[ignore = "manual release benchmark for SST v4 compression, bloom, lookup, and PAX scan"]
    async fn bench_sst_v4_formats_compression_lookup_and_pax_scan() {
        use simpledb_common::codec::{
            encode_row_inline_datums, encode_row_key, encode_table_row_prefix, prefix_end,
            RawCmpOp, RawColPred, RawPredCond,
        };
        use simpledb_common::types::Datum;
        use std::time::Instant;

        let (tid, tbl) = (1u64, 100u32);
        let n_rows = 50_000i64;
        let comments = [
            "furiously regular packages cajole slyly final deposits",
            "ironic dependencies boost carefully along the ironic foxes",
            "blithely pending instructions sleep slyly about the express accounts",
            "carefully unusual packages wake quickly across the regular dolphins",
            "slyly final asymptotes haggle furiously against the bold platelets",
        ];
        let shipmodes = ["MAIL", "SHIP", "AIR", "RAIL", "TRUCK", "FOB", "REG AIR"];
        let instructs = [
            "DELIVER IN PERSON",
            "COLLECT COD",
            "NONE",
            "TAKE BACK RETURN",
        ];

        // Build 50k TPC-H lineitem-like 16-column rows.
        let mut rows: Vec<(B, B)> = Vec::with_capacity(n_rows as usize);
        let mut raw_payload_bytes = 0usize;
        for i in 0..n_rows {
            let rk = encode_row_key(tid, tbl, &[Datum::Int64(i / 4), Datum::Int64((i % 4) + 1)]);
            let qty = (i % 50) + 1;
            let price = qty * (90_000 + (i % 10_000));
            let disc = i % 11;
            let tax = i % 9;
            let shipdate = 8_500 + (i % 2_500) as i32;
            let row = encode_row_inline_datums(&[
                Datum::Int64(i / 4),
                Datum::Int64((i * 7) % 200_000),
                Datum::Int64((i * 13) % 10_000),
                Datum::Int64((i % 4) + 1),
                Datum::Decimal(simpledb_common::Decimal::new(qty * 100, 2)),
                Datum::Decimal(simpledb_common::Decimal::new(price, 2)),
                Datum::Decimal(simpledb_common::Decimal::new(disc, 2)),
                Datum::Decimal(simpledb_common::Decimal::new(tax, 2)),
                Datum::String(if shipdate < 9_800 { "A" } else { "N" }.into()),
                Datum::String(if shipdate < 9_800 { "F" } else { "O" }.into()),
                Datum::Date(shipdate),
                Datum::Date(shipdate + 30),
                Datum::Date(shipdate + 45),
                Datum::String(instructs[(i as usize) % instructs.len()].into()),
                Datum::String(shipmodes[(i as usize) % shipmodes.len()].into()),
                Datum::String(comments[(i as usize) % comments.len()].into()),
            ]);
            raw_payload_bytes += rk.len() + row.len();
            rows.push((rk, row));
        }

        let build_sst = |comp: SstCompression, pax: bool| {
            let t0 = Instant::now();
            let mut b = SstBuilder::with_options(32 << 10, 10, comp, pax);
            for (rk, row) in &rows {
                b.add(encode_mvcc_key(rk, 100), Ev::Put(row.clone())).unwrap();
            }
            let built = b.finish().unwrap();
            (built, t0.elapsed())
        };

        let (kv_lz4, t_kv_lz4) = build_sst(SstCompression::Lz4, false);
        let (pax_lz4, t_pax_lz4) = build_sst(SstCompression::Lz4, true);
        let (pax_zstd, t_pax_zstd) = build_sst(SstCompression::Zstd(1), true);

        println!("\n=== SST v4 Storage Footprint (50,000 x 16-col TPC-H lineitem rows, raw={:.2} MiB) ===", raw_payload_bytes as f64 / (1024.0 * 1024.0));
        println!("  KV  + LZ4     : {:>7.2} MiB ({:.2}x ratio), build={:.1} ms, meta_tail={} KiB",
            kv_lz4.bytes.len() as f64 / (1024.0 * 1024.0),
            raw_payload_bytes as f64 / kv_lz4.bytes.len() as f64,
            t_kv_lz4.as_secs_f64() * 1000.0,
            (kv_lz4.bytes.len() as u64 - kv_lz4.meta_tail_offset) / 1024);
        println!("  PAX + LZ4     : {:>7.2} MiB ({:.2}x ratio), build={:.1} ms, meta_tail={} KiB",
            pax_lz4.bytes.len() as f64 / (1024.0 * 1024.0),
            raw_payload_bytes as f64 / pax_lz4.bytes.len() as f64,
            t_pax_lz4.as_secs_f64() * 1000.0,
            (pax_lz4.bytes.len() as u64 - pax_lz4.meta_tail_offset) / 1024);
        println!("  PAX + Zstd(1) : {:>7.2} MiB ({:.2}x ratio), build={:.1} ms, meta_tail={} KiB",
            pax_zstd.bytes.len() as f64 / (1024.0 * 1024.0),
            raw_payload_bytes as f64 / pax_zstd.bytes.len() as f64,
            t_pax_zstd.as_secs_f64() * 1000.0,
            (pax_zstd.bytes.len() as u64 - pax_zstd.meta_tail_offset) / 1024);

        let open_reader = |id: &str, built: &BuiltSst| {
            let meta = mk_meta(id, &format!("sst/{id}.sst"), built);
            let bytes = built.bytes.clone();
            async move {
                let osc = ObjectStoreClient::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
                osc.put(&meta.path, bytes).await.unwrap();
                let cache = TieredCache::new(64 << 20, None);
                SstReader::open(osc, cache, &meta, 0).await.unwrap()
            }
        };

        let r_kv = open_reader("kv-lz4", &kv_lz4).await;
        let r_pax = open_reader("pax-zstd", &pax_zstd).await;

        // Warm L1 cache for both readers and benchmark point lookups & Bloom miss rejection.
        for (rk, _) in rows.iter().step_by(50) {
            assert!(r_kv.get_latest_visible(rk, 200).await.unwrap().is_some());
            assert!(r_pax.get_latest_visible(rk, 200).await.unwrap().is_some());
        }

        // Bloom negative probe benchmark (100k misses).
        let miss_keys: Vec<B> = (0..10_000i64)
            .map(|k| encode_row_key(tid, tbl, &[Datum::Int64(9_000_000 + k), Datum::Int64(1)]))
            .collect();
        let t_bloom = Instant::now();
        let mut fp = 0usize;
        for _ in 0..10 {
            for mk in &miss_keys {
                if r_pax.0.bloom.may_contain_hashes(crate::bloom::double_hash(mk)) {
                    fp += 1;
                }
            }
        }
        let bloom_ns = t_bloom.elapsed().as_nanos() as f64 / 100_000.0;
        println!("  Blocked Bloom : {:.1} ns/probe, FPR={:.3}%", bloom_ns, (fp as f64 / 100_000.0) * 100.0);

        // Warm L1 point lookup benchmark (5,000 random hits).
        let t_pt_kv = Instant::now();
        for (rk, _) in rows.iter().step_by(10) {
            assert!(r_kv.get_latest_visible(rk, 200).await.unwrap().is_some());
        }
        let kv_pt_us = t_pt_kv.elapsed().as_secs_f64() * 1e6 / 5_000.0;

        let t_pt_pax = Instant::now();
        for (rk, _) in rows.iter().step_by(10) {
            assert!(r_pax.get_latest_visible(rk, 200).await.unwrap().is_some());
        }
        let pax_pt_us = t_pt_pax.elapsed().as_secs_f64() * 1e6 / 5_000.0;
        println!("  Warm Point Get: KV={:.2} us/op, PAX={:.2} us/op", kv_pt_us, pax_pt_us);

        // Analytical scan benchmark (TPC-H Q6 style: WHERE l_shipdate BETWEEN 9000 AND 9365 -> SUM(l_extendedprice * l_discount)).
        let start = encode_table_row_prefix(tid, tbl);
        let end = prefix_end(&start).unwrap();
        let ship_pred = [RawColPred {
            col_idx: 10,
            cond: RawPredCond::DateBetween(9_000, 9_365),
        }];
        let need_cols = [false, false, false, false, false, true, true, false, false, false, true, false, false, false, false, false];

        // Warm all blocks in both caches first for CPU-bound OLAP scan comparison.
        let mut sum_kv = 0i128;
        let mut cnt_kv = 0u64;
        let t_kv_scan = Instant::now();
        for _ in 0..5 {
            sum_kv = 0;
            cnt_kv = 0;
            let mut cur = r_kv.clone().into_cursor_range(&start, &end);
            cur.visit_single_pax_or_kv(200, &start, &end, None, None, |item| {
                if let PaxOrKv::Kv(_, vb, _) = item {
                    let (mut ep, mut disc) = (0i128, 0i128);
                    let m = simpledb_common::codec::filter_and_visit_raw_row(vb, &ship_pred, &need_cols, 10, |ci, _tag, cb| {
                        if ci == 5 { ep = simpledb_common::codec::decode_raw_decimal_parts(cb.try_into().unwrap()).unwrap().0; }
                        else if ci == 6 { disc = simpledb_common::codec::decode_raw_decimal_parts(cb.try_into().unwrap()).unwrap().0; }
                        Ok(true)
                    })?;
                    if m == simpledb_common::codec::RawMatch::ExactMatch {
                        sum_kv += ep * disc;
                        cnt_kv += 1;
                    }
                }
                Ok(true)
            }).await.unwrap();
        }
        let kv_scan_ms = t_kv_scan.elapsed().as_secs_f64() * 1000.0 / 5.0;

        let mut sum_pax = 0i128;
        let mut cnt_pax = 0u64;
        let t_pax_scan = Instant::now();
        for _ in 0..5 {
            sum_pax = 0;
            cnt_pax = 0;
            let mut cur = r_pax.clone().into_cursor_range(&start, &end);
            cur.visit_single_pax_or_kv(200, &start, &end, None, None, |item| {
                if let PaxOrKv::Pax(pax, vis) = item {
                    let (_, _, d_ship) = pax.fixed_col_raw(10).unwrap();
                    let (_, _, d_ep) = pax.fixed_col_raw(5).unwrap();
                    let (_, _, d_disc) = pax.fixed_col_raw(6).unwrap();
                    for &r in vis {
                        let ri = r as usize;
                        let sd = i32::from_le_bytes(d_ship[ri * 4..ri * 4 + 4].try_into().unwrap());
                        if (9_000..=9_365).contains(&sd) {
                            let ep = simpledb_common::codec::decode_raw_decimal_parts(d_ep[ri * 16..ri * 16 + 16].try_into().unwrap()).unwrap().0;
                            let disc = simpledb_common::codec::decode_raw_decimal_parts(d_disc[ri * 16..ri * 16 + 16].try_into().unwrap()).unwrap().0;
                            sum_pax += ep * disc;
                            cnt_pax += 1;
                        }
                    }
                }
                Ok(true)
            }).await.unwrap();
        }
        let pax_scan_ms = t_pax_scan.elapsed().as_secs_f64() * 1000.0 / 5.0;
        let _ = RawCmpOp::Eq;
        assert_eq!(cnt_kv, cnt_pax);
        assert_eq!(sum_kv, sum_pax);
        println!("  Warm OLAP Q6  : KV row-scan={:.2} ms ({:.1}M rows/s), PAX columnar={:.2} ms ({:.1}M rows/s) => {:.2}x faster! (matched={} rows)",
            kv_scan_ms,
            (n_rows as f64 / 1e6) / (kv_scan_ms / 1000.0),
            pax_scan_ms,
            (n_rows as f64 / 1e6) / (pax_scan_ms / 1000.0),
            kv_scan_ms / pax_scan_ms,
            cnt_pax);

        // Cold (uncached decompression + scan) comparison: bypass cache!
        let t_cold_kv = Instant::now();
        {
            let mut cur = r_kv.clone().into_cursor_range_opts(&start, &end, true, None, None);
            let mut c = 0u64;
            cur.visit_single_pax_or_kv(200, &start, &end, None, None, |item| {
                if let PaxOrKv::Kv(_, vb, _) = item {
                    let m = simpledb_common::codec::filter_and_visit_raw_row(vb, &ship_pred, &need_cols, 10, |_, _, _| Ok(true))?;
                    if m == simpledb_common::codec::RawMatch::ExactMatch { c += 1; }
                }
                Ok(true)
            }).await.unwrap();
            assert_eq!(c, cnt_pax);
        }
        let cold_kv_ms = t_cold_kv.elapsed().as_secs_f64() * 1000.0;

        let t_cold_pax = Instant::now();
        {
            let mut cur = r_pax.clone().into_cursor_range_opts(&start, &end, true, None, None);
            let mut c = 0u64;
            cur.visit_single_pax_or_kv(200, &start, &end, None, None, |item| {
                if let PaxOrKv::Pax(pax, vis) = item {
                    let (_, _, d_ship) = pax.fixed_col_raw(10).unwrap();
                    for &r in vis {
                        let ri = r as usize;
                        let sd = i32::from_le_bytes(d_ship[ri * 4..ri * 4 + 4].try_into().unwrap());
                        if (9_000..=9_365).contains(&sd) { c += 1; }
                    }
                }
                Ok(true)
            }).await.unwrap();
            assert_eq!(c, cnt_pax);
        }
        let cold_pax_ms = t_cold_pax.elapsed().as_secs_f64() * 1000.0;
        println!("  Cold Bypass   : KV+LZ4={:.2} ms, PAX+Zstd(1)={:.2} ms ({:.2}x)",
            cold_kv_ms, cold_pax_ms, cold_kv_ms / cold_pax_ms);
    }

    #[tokio::test]
    async fn sequential_ranges_coalesce_without_crossing_end_cache_or_corruption() {
        let mut builder = SstBuilder::new(4096, 10);
        let key = |i: u64| encode_mvcc_key(&i.to_be_bytes(), 1);
        for i in 0..256 {
            builder
                .add(key(i), Ev::Put(B::from(vec![i as u8; 1024])))
                .unwrap();
        }
        let built = builder.finish().unwrap();
        let meta = mk_meta("sequential", "sst/sequential", &built);
        let store =
            ObjectStoreClient::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        store.put(&meta.path, built.bytes.clone()).await.unwrap();
        let reader = SstReader::open(store.clone(), TieredCache::new(1 << 20, None), &meta, 0)
            .await
            .unwrap();
        let blocks = &reader.0.index;
        assert!(blocks.len() >= 16);
        let start = store.metrics().range_gets;
        let mut cursor = reader.clone().into_cursor_all_bypass();
        for i in 0..256 {
            let (k, Ev::Put(v)) = cursor.next_internal(None).await.unwrap().unwrap() else {
                panic!("missing value")
            };
            assert_eq!(k, key(i));
            assert_eq!(v.as_ref(), &[i as u8; 1024]);
        }
        assert!(cursor.next_internal(None).await.unwrap().is_none());
        let requests = store.metrics().range_gets - start;
        assert!(
            requests * 2 < blocks.len() as u64,
            "{requests} requests for {} blocks",
            blocks.len()
        );

        reader
            .0
            .read_block(&store, &reader.2, &blocks[3])
            .await
            .unwrap();
        let end = decode_mvcc_key(&blocks[10].first_internal_key).unwrap().0;
        let before = store.metrics().bytes_read;
        let mut bounded =
            reader
                .clone()
                .into_cursor_range_opts(&0u64.to_be_bytes(), end, true, None, None);
        while let Some((k, _)) = bounded.next_internal(None).await.unwrap() {
            assert!(decode_mvcc_key(&k).unwrap().0 < end);
        }
        assert_eq!(
            store.metrics().bytes_read - before,
            blocks[10].offset - blocks[0].offset - blocks[3].len as u64
        );

        let mut damaged = built.bytes.to_vec();
        damaged[blocks[6].offset as usize] ^= 1;
        store.put(&meta.path, damaged.into()).await.unwrap();
        let mut cursor = reader.clone().into_cursor_all_bypass();
        let mut last = None;
        loop {
            match cursor.next_internal(None).await {
                Ok(Some((k, _))) => last = Some(k),
                Ok(None) => panic!("corrupt data block was not checked"),
                Err(_) => break,
            }
        }
        let last = last.unwrap();
        assert!(last >= blocks[5].first_internal_key && last < blocks[6].first_internal_key);
    }

    fn enc_mvcc_inline_row(tid: u64, tbl: u32, pk: i64, commit_ts: u64, row: &[Datum]) -> (B, Ev) {
        let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(pk)]));
        let wk = encode_mvcc_write_key(tid, tbl, &lk, commit_ts);
        let ik = encode_mvcc_key(&wk, commit_ts);
        let w = MvccWrite {
            start_ts: commit_ts.saturating_sub(1),
            kind: MvccWriteKind::PutInline(encode_row_inline_datums(row)),
            has_overlapped_rollback: false,
        };
        (ik, Ev::Put(w.encode().unwrap()))
    }

    async fn scan_mvcc_latest_col1(
        reader: &SstReader,
        start: &[u8],
        end: &[u8],
        read_ts: u64,
        zps: Option<Arc<[ZoneMapPred]>>,
        pred: impl Fn(Option<i64>) -> bool,
    ) -> Vec<(i64, Option<i64>)> {
        let mut cur = reader
            .clone()
            .into_cursor_range_opts(start, end, false, zps, None);
        let mut last_lk: Vec<u8> = Vec::new();
        let mut out = Vec::new();
        cur.visit_single_visible_seek(u64::MAX, end, |uk, val, _kts, _seek| {
            let Some((pfx, commit_ts)) =
                simpledb_common::codec::mvcc_write_key_prefix_and_ts(uk)
            else {
                return Ok(crate::VisitAction::Continue);
            };
            if commit_ts > read_ts || pfx == last_lk.as_slice() {
                return Ok(crate::VisitAction::Continue);
            }
            last_lk.clear();
            last_lk.extend_from_slice(pfx);
            if let Ev::Put(vb) = val
                && let Ok(mw) = MvccWrite::decode(vb)
                && let MvccWriteKind::PutInline(raw_row) = mw.kind
            {
                let cells = simpledb_common::codec::decode_row_cells(&raw_row).unwrap();
                let pk = match cells.first() {
                    Some(simpledb_common::codec::StoredCell::Inline(Datum::Int64(v))) => *v,
                    _ => return Ok(crate::VisitAction::Continue),
                };
                let c1 = match cells.get(1) {
                    Some(simpledb_common::codec::StoredCell::Inline(Datum::Int64(v))) => Some(*v),
                    _ => None,
                };
                if pred(c1) {
                    out.push((pk, c1));
                }
            }
            Ok(crate::VisitAction::Continue)
        })
        .await
        .unwrap();
        out
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]

        #[test]
        fn prop_b4_sst_zonemap_short_legacy_rows_and_multitable_boundary(
            rows in prop::collection::vec((any::<bool>(), -500i64..500, -500i64..500), 4..40),
            split_idx in 1usize..39,
            lo in -600i64..600,
            hi in -600i64..600,
        ) {
            let (lo, hi) = if lo <= hi { (lo, hi) } else { (hi, lo) };
            let mut entries = Vec::with_capacity(rows.len());
            let mut has_short = false;
            let mut tables = std::collections::HashSet::new();
            for (i, &(is_short, c1, c2)) in rows.iter().enumerate() {
                let tbl = if i < split_idx.min(rows.len()) { 10u32 } else { 11u32 };
                tables.insert(tbl);
                let row = if is_short {
                    has_short = true;
                    vec![Datum::Int64(i as i64), Datum::Int64(c1)]
                } else {
                    vec![Datum::Int64(i as i64), Datum::Int64(c1), Datum::Int64(c2)]
                };
                entries.push(enc_mvcc_inline_row(1, tbl, i as i64, 100, &row));
            }
            let zm = build_block_zonemap(&entries);
            if tables.len() > 1 {
                prop_assert!(zm.has_non_pure_row, "multi-table SST block must disable ZoneMap");
            }
            if has_short {
                prop_assert!(zm.cols.iter().all(|(ci, _)| *ci < 2), "short legacy block emitted ZoneMap for col >= min_col_count: {:?}", zm.cols);
            }
            let any_match = rows.iter().any(|&(_, c1, _)| c1 >= lo && c1 <= hi);
            if any_match {
                let zp = [ZoneMapPred::I64Range { col_idx: 1, lo: Some((lo, true)), hi: Some((hi, true)) }];
                prop_assert!(zm.may_match(&zp), "ZoneMap falsely skipped matching block! zm={:?}, lo={lo}, hi={hi}", zm);
            }
        }

        #[test]
        fn prop_b5_sst_zonemap_mvcc_cross_block_version_chain_no_resurrection(
            key_versions in prop::collection::vec(
                prop::collection::vec((1u64..10, 0i64..1000), 1..=4),
                12..32
            ),
            read_ts in 1u64..60,
            lo in 0i64..1000,
            hi in 0i64..1000,
        ) {
            let (lo, hi) = if lo <= hi { (lo, hi) } else { (hi, lo) };
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let (with_zm, oracle) = rt.block_on(async move {
                let mut builder = SstBuilder::new(4096, 10);
                let (tid, tbl) = (1u64, 77u32);
                let pad = Datum::String("p".repeat(220));
                for (k_idx, vers) in key_versions.iter().enumerate() {
                    let mut ts_list = Vec::with_capacity(vers.len());
                    let mut cur_ts = 2u64;
                    for &(step, val) in vers {
                        cur_ts += step;
                        ts_list.push((cur_ts, val));
                    }
                    for &(cts, val) in ts_list.iter().rev() {
                        let (ik, ev) = enc_mvcc_inline_row(tid, tbl, k_idx as i64, cts, &[Datum::Int64(k_idx as i64), Datum::Int64(val), pad.clone()]);
                        builder.add(ik, ev).unwrap();
                    }
                }
                let built = builder.finish().unwrap();
                let meta = mk_meta("sst-b5", "sst/l1/b5.sst", &built);
                let osc = ObjectStoreClient::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
                osc.put(&meta.path, built.bytes.clone()).await.unwrap();
                let cache = TieredCache::new(1 << 20, None);
                let reader = SstReader::open(osc, cache, &meta, 0).await.unwrap();
                let start = simpledb_common::codec::encode_mvcc_write_subtag_prefix(tid, tbl, simpledb_common::codec::MVCC_SUBTAG_ROW);
                let end = simpledb_common::codec::prefix_end(&start).unwrap();
                let zps: Arc<[ZoneMapPred]> = Arc::from([ZoneMapPred::I64Range { col_idx: 1, lo: Some((lo, true)), hi: Some((hi, true)) }]);
                let pred = |c1: Option<i64>| c1.is_some_and(|v| v >= lo && v <= hi);
                let with_zm = scan_mvcc_latest_col1(&reader, &start, &end, read_ts, Some(zps), pred).await;
                let oracle = scan_mvcc_latest_col1(&reader, &start, &end, read_ts, None, pred).await;
                (with_zm, oracle)
            });
            prop_assert_eq!(with_zm, oracle, "Bug B5 violation!");
        }
    }

    #[tokio::test]
    async fn test_b5_hard_block_split_version_chain_disables_prev_block_zonemap() {
        let mut builder = SstBuilder::new(4096, 10);
        let (tid, tbl) = (1u64, 88u32);
        let big = Datum::String("Z".repeat(20_000));
        let (ik_new, ev_new) =
            enc_mvcc_inline_row(tid, tbl, 1, 20, &[Datum::Int64(1), Datum::Int64(999), big.clone()]);
        let (ik_old, ev_old) =
            enc_mvcc_inline_row(tid, tbl, 1, 10, &[Datum::Int64(1), Datum::Int64(5), big]);
        builder.add(ik_new, ev_new).unwrap();
        builder.add(ik_old, ev_old).unwrap();
        let built = builder.finish().unwrap();
        let meta = mk_meta("sst-b5-hard", "sst/l1/b5_hard.sst", &built);
        let osc =
            ObjectStoreClient::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        osc.put(&meta.path, built.bytes.clone()).await.unwrap();
        let cache = TieredCache::new(4 << 20, None);
        let reader = SstReader::open(osc, cache, &meta, 0).await.unwrap();
        assert!(reader.0.index.len() >= 2, "expected forced multi-block hard split");
        assert!(reader.0.zonemaps.is_empty() || reader.0.zonemaps[0].has_non_pure_row);
        let start = simpledb_common::codec::encode_mvcc_write_subtag_prefix(
            tid,
            tbl,
            simpledb_common::codec::MVCC_SUBTAG_ROW,
        );
        let end = simpledb_common::codec::prefix_end(&start).unwrap();
        let zps: Arc<[ZoneMapPred]> = Arc::from([ZoneMapPred::I64Range {
            col_idx: 1,
            lo: None,
            hi: Some((10, true)),
        }]);
        let got = scan_mvcc_latest_col1(&reader, &start, &end, 25, Some(zps), |c1| {
            c1.is_some_and(|v| v <= 10)
        })
        .await;
        assert!(got.is_empty(), "Bug B5: overwritten old version resurrected: {got:?}");
    }

    #[tokio::test]
    async fn native_row_sst_zonemap_skips_blocks_and_guards_cross_block_versions() {
        let mut builder = SstBuilder::with_options(4096, 10, SstCompression::Zstd(1), true);
        let (tid, tbl) = (1u64, 77u32);
        for pk in 0i64..300 {
            let rk = simpledb_common::codec::encode_row_key(tid, tbl, &[Datum::Int64(pk)]);
            let ik = encode_mvcc_key(&rk, 50);
            let row = encode_row_inline_datums(&[
                Datum::Int64(pk),
                Datum::Int64(1000 + pk),
                Datum::String(format!("payload-{pk:04}-{}", "x".repeat(64))),
            ]);
            builder.add(ik, Ev::Put(row)).unwrap();
        }
        let big = Datum::String("Z".repeat(20_000));
        let split_rk = simpledb_common::codec::encode_row_key(tid, tbl, &[Datum::Int64(999)]);
        builder
            .add(
                encode_mvcc_key(&split_rk, 60),
                Ev::Put(encode_row_inline_datums(&[
                    Datum::Int64(999),
                    Datum::Int64(9999),
                    big.clone(),
                ])),
            )
            .unwrap();
        builder
            .add(
                encode_mvcc_key(&split_rk, 40),
                Ev::Put(encode_row_inline_datums(&[
                    Datum::Int64(999),
                    Datum::Int64(1005),
                    big,
                ])),
            )
            .unwrap();
        let built = builder.finish().unwrap();
        let meta = mk_meta("sst-native-zm", "sst/l1/native_zm.sst", &built);
        let osc =
            ObjectStoreClient::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        osc.put(&meta.path, built.bytes.clone()).await.unwrap();
        let cache = TieredCache::new(4 << 20, None);
        let reader = SstReader::open(osc, cache, &meta, 0).await.unwrap();
        assert!(reader.0.index.len() >= 4, "expected multiple blocks");
        assert!(
            reader
                .0
                .zonemaps
                .iter()
                .any(|z| !z.has_non_pure_row && !z.cols.is_empty())
        );
        let start = simpledb_common::codec::encode_table_row_prefix(tid, tbl);
        let end = simpledb_common::codec::prefix_end(&start).unwrap();
        let skipped = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let zps: Arc<[ZoneMapPred]> = Arc::from([ZoneMapPred::I64Range {
            col_idx: 1,
            lo: Some((1000, true)),
            hi: Some((1010, true)),
        }]);
        let mut cur = reader
            .clone()
            .into_cursor_range_opts(&start, &end, false, Some(zps), Some(skipped.clone()));
        let mut seen = Vec::new();
        cur.visit_single_visible_seek(100, &end, |_uk, val, _kts, _sb| {
            if let Ev::Put(vb) = val {
                let cells = simpledb_common::codec::decode_row_cells(vb).unwrap();
                if let (
                    Some(simpledb_common::codec::StoredCell::Inline(Datum::Int64(pk))),
                    Some(simpledb_common::codec::StoredCell::Inline(Datum::Int64(c1))),
                ) = (cells.first(), cells.get(1))
                    && (1000..=1010).contains(c1)
                {
                    seen.push((*pk, *c1));
                }
            }
            Ok(crate::VisitAction::Continue)
        })
        .await
        .unwrap();
        assert!(
            skipped.load(std::sync::atomic::Ordering::Relaxed) >= 2,
            "expected native ZoneMap to skip non-matching blocks"
        );
        let expected: Vec<(i64, i64)> = (0..=10).map(|i| (i, 1000 + i)).collect();
        assert_eq!(seen, expected);
    }

    #[tokio::test]
    async fn htap_pax_overlay_newer_bottom_beats_older_upper_shadow() {
        let tid = 1u64;
        let tbl = 55u32;
        let mut builder = SstBuilder::with_options(4096, 10, SstCompression::Lz4, true);
        let row_new = simpledb_common::codec::encode_row_inline_datums(&[
            Datum::Int64(1),
            Datum::Int64(999),
        ]);
        let row_other = simpledb_common::codec::encode_row_inline_datums(&[
            Datum::Int64(2),
            Datum::Int64(222),
        ]);
        let rk1 = simpledb_common::codec::encode_row_key(tid, tbl, &[Datum::Int64(1)]);
        let rk2 = simpledb_common::codec::encode_row_key(tid, tbl, &[Datum::Int64(2)]);
        // Bottom PAX SST has newer version of rk1 at ts=300 and rk2 at ts=100.
        builder.add(encode_mvcc_key(&rk1, 300), Ev::Put(row_new)).unwrap();
        builder.add(encode_mvcc_key(&rk2, 100), Ev::Put(row_other)).unwrap();
        let built = builder.finish().unwrap();
        let meta = mk_meta("sst-htap-ov", "sst/l1/htap_ov.sst", &built);
        let osc =
            ObjectStoreClient::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        osc.put(&meta.path, built.bytes.clone()).await.unwrap();
        let cache = TieredCache::new(4 << 20, None);
        let reader = SstReader::open(osc, cache, &meta, 0).await.unwrap();

        let start = simpledb_common::codec::encode_table_row_prefix(tid, tbl);
        let end = simpledb_common::codec::prefix_end(&start).unwrap();
        // Upper delta contains an OLDER entry for rk1 (ts=150) and a NEWER entry for rk2 (ts=200).
        let mut shadowed: std::collections::HashMap<B, (u64, bool)> = std::collections::HashMap::new();
        shadowed.insert(rk1.clone(), (150, false));
        shadowed.insert(rk2.clone(), (200, false));

        let mut cur = reader.into_cursor_range(&start, &end);
        let mut seen_pks = Vec::new();
        cur.visit_single_pax_or_kv(500, &start, &end, None, Some(&mut shadowed), |item| {
            match item {
                PaxOrKv::Pax(pax, rows) => {
                    for &ri in rows {
                        let mut scratch = Vec::new();
                        pax.reconstruct_raw_row_into(ri as usize, &mut scratch)?;
                        let cells = simpledb_common::codec::decode_row_cells(&scratch)?;
                        if let Some(simpledb_common::codec::StoredCell::Inline(Datum::Int64(pk))) =
                            cells.first()
                        {
                            seen_pks.push(*pk);
                        }
                    }
                }
                PaxOrKv::Kv(_uk, vb, _) => {
                    let cells = simpledb_common::codec::decode_row_cells(vb)?;
                    if let Some(simpledb_common::codec::StoredCell::Inline(Datum::Int64(pk))) =
                        cells.first()
                    {
                        seen_pks.push(*pk);
                    }
                }
            }
            Ok(true)
        })
        .await
        .unwrap();
        // rk1 (bottom ts=300 > upper ts=150) MUST survive and mark bottom_won=true;
        // rk2 (bottom ts=100 <= upper ts=200) MUST be suppressed by upper shadow.
        assert_eq!(seen_pks, vec![1]);
        assert!(shadowed.get(&rk1).unwrap().1, "rk1 bottom_won must be set");
        assert!(!shadowed.get(&rk2).unwrap().1, "rk2 upper shadow must win");
    }

    #[test]
    fn pax_v2_corrupt_lz4_header_fails_closed_without_oom() {
        let tid = 1u64;
        let tbl = 56u32;
        let mut builder = SstBuilder::with_options(4096, 10, SstCompression::Lz4, true);
        for pk in 0..32i64 {
            let rk = simpledb_common::codec::encode_row_key(tid, tbl, &[Datum::Int64(pk)]);
            let row = simpledb_common::codec::encode_row_inline_datums(&[
                Datum::Int64(pk),
                Datum::String(format!("compressible-row-payload-{pk:04}-{}", "A".repeat(48))),
            ]);
            builder.add(encode_mvcc_key(&rk, 100), Ev::Put(row)).unwrap();
        }
        let built = builder.finish().unwrap();
        // Build a synthetic PAX v2 block with a forged 2 GiB LZ4 uncompressed-length header.
        let mut bad = vec![0u8; 48];
        bad[0] = block::BLOCK_KIND_PAX_V2;
        bad[1] = 0; // raw row mode
        bad[2..6].copy_from_slice(&1u32.to_le_bytes()); // count = 1
        bad[6..8].copy_from_slice(&1u16.to_le_bytes()); // col_count = 1
        bad[8] = 1; // key_codec = CODEC_LZ4
        bad[9..13].copy_from_slice(&8u32.to_le_bytes()); // key_stored_len = 8
        bad[13..17].copy_from_slice(&16u32.to_le_bytes()); // key_plain_len = 16
        bad[17] = 0;
        bad[18..22].copy_from_slice(&0u32.to_le_bytes());
        // col dir (14 bytes at 22..36) -> key section starts at 36..44
        bad[36..40].copy_from_slice(&(2u32 << 30).to_le_bytes()); // forged 2 GiB declared LZ4 length
        let mut framed = Vec::with_capacity(bad.len() + 5);
        framed.push(0); // SstCompression::None
        framed.extend_from_slice(&bad);
        framed.extend_from_slice(&crc32fast::hash(&bad).to_le_bytes());
        let err = block::decode_data_block(&framed);
        assert!(err.is_err(), "corrupted LZ4 declared length must fail closed without OOM");
        assert!(!built.bytes.is_empty());
    }

    #[test]
    fn sec_sst4_index_oom_and_strprefix16_bounds_safe() {
        // Forged huge entry count in SST v4 index must fail without gigabyte pre-allocation.
        let mut raw_idx = Vec::new();
        raw_idx.extend_from_slice(&50_000_000u32.to_le_bytes());
        raw_idx.extend_from_slice(&[0u8; 16]);
        let framed = compress_framed(&raw_idx, SstCompression::None);
        assert!(matches!(decode_index_v4(&framed, u64::MAX), Err(DbError::Corruption(_))));
        // Corrupt StrPrefix16 with out-of-range length > 16 must never panic in may_match.
        let zm = BlockZoneMap {
            cols: vec![(
                0,
                ColMinMax::StrPrefix16 {
                    min: [b'a'; 16],
                    min_len: 200,
                    max: [b'z'; 16],
                    max_len: 255,
                    max_truncated: false,
                },
            )],
            null_counts: vec![],
            row_count: 1,
            has_non_pure_row: false,
        };
        assert!(zm.may_match(&[ZoneMapPred::StrBinRange {
            col_idx: 0,
            lo: Some((b"b".to_vec(), true)),
            hi: Some((b"y".to_vec(), true)),
        }]));
    }

    #[tokio::test]
    async fn pax_v2_projected_ordered_scan_skips_unmasked_cols_asc_and_desc() {
        let tid = 1u64;
        let tbl = 77u32;
        let mut builder = SstBuilder::with_options(4096, 10, SstCompression::Lz4, true);
        for pk in 0..64i64 {
            let rk = simpledb_common::codec::encode_row_key(tid, tbl, &[Datum::Int64(pk)]);
            let cnt = if pk % 5 == 0 { Datum::Null } else { Datum::Int64(pk * 10) };
            let row = simpledb_common::codec::encode_row_inline_datums(&[
                Datum::Int64(pk),
                Datum::Int64(pk % 7),
                Datum::String(format!("wide-payload-{pk:04}-{}", "W".repeat(256))),
                cnt,
            ]);
            builder.add(encode_mvcc_key(&rk, 100), Ev::Put(row)).unwrap();
        }
        let built = builder.finish().unwrap();
        let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        let path = "sst/pax_proj_test.sst";
        store.put(path, built.bytes.clone()).await.unwrap();
        let meta = mk_meta("pax_proj_test", path, &built);
        let cache = Tc::new(4 << 20, None);
        let reader = SstReader::open(store.clone(), cache.clone(), &meta, 1024).await.unwrap();
        // Verify direct PAX block projection never decodes unmasked column 2.
        let blk = reader.0.read_block(&reader.1, &reader.2, &reader.0.index[0]).await.unwrap();
        let pax = blk.as_pax().expect("expected PAX v2 block");
        let mask: Arc<[bool]> = Arc::from([true, true, false, true]);
        let proj_bytes = pax.reconstruct_row_projected(0, Some(&mask)).unwrap();
        assert!(!pax.is_col_decoded(2), "unprojected wide column 2 must not be decoded");
        let full_bytes = pax.reconstruct_row(0).unwrap();
        assert!(proj_bytes.len() + 200 < full_bytes.len());
        let (proj_row, _) = simpledb_common::codec::decode_row_datums(&proj_bytes, 4, Some(&mask)).unwrap();
        assert_eq!(proj_row, vec![Datum::Int64(0), Datum::Int64(0), Datum::Null, Datum::Null]);

        // Verify ASC forward projected cursor matches full scan on all projected columns.
        let pfx = simpledb_common::codec::encode_table_row_prefix(tid, tbl);
        let end = simpledb_common::codec::prefix_end(&pfx).unwrap();
        let r_asc = SstReader::open(store.clone(), cache.clone(), &meta, 1024).await.unwrap();
        let mut cur = r_asc.into_cursor_range_opts(&pfx, &end, false, None, None).with_col_mask(Some(mask.clone()));
        let mut asc_rows = Vec::new();
        cur.visit_single_visible_seek(200, &end, |_uk, ev, _ts, _| {
            if let Ev::Put(b) = ev {
                assert!(b.len() < 80, "projected row must exclude 256B col 2");
                let (r, _) = simpledb_common::codec::decode_row_datums(b, 4, Some(&mask)).unwrap();
                asc_rows.push(r);
            }
            Ok(crate::VisitAction::Continue)
        }).await.unwrap();
        assert_eq!(asc_rows.len(), 64);
        for (i, r) in asc_rows.iter().enumerate() {
            let pk = i as i64;
            let exp_cnt = if pk % 5 == 0 { Datum::Null } else { Datum::Int64(pk * 10) };
            assert_eq!(r, &vec![Datum::Int64(pk), Datum::Int64(pk % 7), Datum::Null, exp_cnt]);
        }

        // Verify DESC reverse projected cursor matches reversed ASC rows identically.
        let r_desc = SstReader::open(store.clone(), cache.clone(), &meta, 1024).await.unwrap();
        let mut rcur = r_desc.into_cursor_range_rev(&pfx, &end, 200).with_col_mask(Some(mask.clone()));
        let mut desc_rows = Vec::new();
        while let Some((_uk, _ts, ev)) = rcur.prev_visible(None).await.unwrap() {
            if let Ev::Put(b) = ev {
                assert!(b.len() < 80, "reverse projected row must exclude 256B col 2");
                let (r, _) = simpledb_common::codec::decode_row_datums(&b, 4, Some(&mask)).unwrap();
                desc_rows.push(r);
            }
        }
        asc_rows.reverse();
        assert_eq!(desc_rows, asc_rows);
    }

    #[tokio::test]
    async fn sec_cd19_sst4_index_rejects_huge_len_oob_offset_and_short_key() {
        let valid_ik = encode_mvcc_key(b"k1", 10);
        // 1. Crafted BlockIndexEntry with huge len (1 GiB / u32::MAX) -> rejected before any Range-GET!
        for bad_len in [0u32, 4, (MAX_ENCODED_BLOCK_BYTES as u32) + 1, 1 << 30, u32::MAX] {
            let idx = encode_index_v4(
                &[Bie {
                    first_internal_key: valid_ik.clone(),
                    offset: 0,
                    len: bad_len,
                }],
                SstCompression::None,
            );
            assert!(
                matches!(decode_index_v4(&idx, u64::MAX), Err(DbError::Corruption(_))),
                "expected Corruption for bad BlockIndexEntry.len={bad_len}"
            );
        }
        // 2. Entry whose offset + len exceeds data_end -> rejected!
        let oob_idx = encode_index_v4(
            &[Bie {
                first_internal_key: valid_ik.clone(),
                offset: 64,
                len: 64,
            }],
            SstCompression::None,
        );
        assert!(matches!(decode_index_v4(&oob_idx, 100), Err(DbError::Corruption(_))));
        assert!(decode_index_v4(&oob_idx, 128).is_ok());

        // 3. Entry with first_internal_key.len() < 8 -> rejected!
        let short_key_idx = encode_index_v4(
            &[Bie {
                first_internal_key: B::from_static(b"short"),
                offset: 0,
                len: 16,
            }],
            SstCompression::None,
        );
        assert!(matches!(decode_index_v4(&short_key_idx, 128), Err(DbError::Corruption(_))));

        // 4. End-to-end crafted SST v4 file with valid footer/tail CRCs and huge block len=1GiB
        //    must be rejected in SstReader::open / parse_tail without OOM.
        let mut b = SstBuilder::with_options(4096, 10, SstCompression::None, false);
        b.add(valid_ik.clone(), Ev::Put(B::from_static(b"val"))).unwrap();
        let built = b.finish().unwrap();
        let data_end = built.meta_tail_offset;
        let data_part = &built.bytes[..data_end as usize];
        let flt = BloomFilter::from_hashes_with_prefix(std::iter::once(crate::bloom::double_hash(b"k1")), 10, false).encode();
        let evil_idx = encode_index_v4(
            &[Bie { first_internal_key: valid_ik, offset: 0, len: 1 << 30 }],
            SstCompression::None,
        );
        let meta_plain = bincode::serialize(&SstMetaV4 { bounds: built.bounds.clone(), zonemaps: vec![] }).unwrap();
        let meta_enc = compress_framed(&meta_plain, SstCompression::None);
        let mut crafted = BytesMut::new();
        crafted.put_slice(data_part);
        let mut f = BytesMut::with_capacity(FOOTER_LEN);
        for s in [flt.as_ref(), evil_idx.as_ref(), meta_enc.as_ref()] {
            f.put_u64_le(crafted.len() as u64);
            crafted.put_slice(s);
            f.put_u64_le(s.len() as u64);
        }
        let tail_crc = crc32fast::hash(&crafted[data_end as usize..]);
        f.put_u32_le(crc32fast::hash(&f));
        f.put_u32_le(tail_crc);
        f.put_slice(SST_MAGIC_V4);
        crafted.put_slice(&f);
        let crafted_bytes = crafted.freeze();

        let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        let path = "sst/crafted_huge_len.sst";
        store.put(path, crafted_bytes.clone()).await.unwrap();
        let sm = Sm {
            id: "crafted".into(),
            path: path.into(),
            level: 0,
            file_size: crafted_bytes.len() as u64,
            meta_tail_offset: data_end,
            min_user_key: built.bounds.min_user_key,
            max_user_key: built.bounds.max_user_key,
            min_ts: built.bounds.min_ts,
            max_ts: built.bounds.max_ts,
            entry_count: built.bounds.entry_count,
            tenant_bytes: BTreeMap::new(),
        };
        let cache = Tc::new(4 << 20, None);
        let opened = SstReader::open(store, cache, &sm, 1024).await;
        assert!(matches!(opened, Err(DbError::Corruption(_))), "expected Corruption on crafted huge BlockIndexEntry.len");
    }

    #[tokio::test]
    async fn sec_cd27_sst_cursor_seek_ge_fast_path_materializes_value() {
        let mut b = SstBuilder::with_options(4096, 10, SstCompression::None, false);
        b.add(encode_mvcc_key(b"k1", 10), Ev::Put(B::from_static(b"v1"))).unwrap();
        b.add(encode_mvcc_key(b"k2", 10), Ev::Put(B::from_static(b"v2"))).unwrap();
        b.add(encode_mvcc_key(b"k3", 10), Ev::Put(B::from_static(b"v3"))).unwrap();
        let built = b.finish().unwrap();
        let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        let path = "sst/cd27_seek_ge.sst";
        store.put(path, built.bytes.clone()).await.unwrap();
        let meta = mk_meta("cd27", path, &built);
        let cache = Tc::new(4 << 20, None);
        let reader = SstReader::open(store, cache, &meta, 1024).await.unwrap();
        let mut cur = reader.into_cursor_range(b"k0", b"k9");

        // `next_internal` returns k1/v1 and advances `blk_cur` lazily onto k2 (val_materialized == false).
        let first = cur.next_internal(None).await.unwrap().expect("first entry");
        assert_eq!(decode_mvcc_key(&first.0).unwrap().0, b"k1");
        assert_eq!(first.1, Ev::Put(B::from_static(b"v1")));

        // `seek_ge(b"k2", 100)` takes the fast path (current key is already k2 >= k2 && kts <= 100)
        // and MUST materialize k2's value before returning Ok((true, 0))!
        let (found, _) = cur.seek_ge(b"k2", 100).await.unwrap();
        assert!(found);
        let (peek_ik, peek_ev) = cur.peek().expect("cursor positioned at k2");
        assert_eq!(decode_mvcc_key(peek_ik).unwrap().0, b"k2");
        assert_eq!(peek_ev, &Ev::Put(B::from_static(b"v2")));
        let owned = cur.blk_cur.as_ref().unwrap().current_owned();
        assert_eq!(owned.1, Ev::Put(B::from_static(b"v2")));
    }

    #[tokio::test]
    async fn phase4_wide_table_100_and_200_cols_pax_v2_projection_zonemap_and_compat() {
        use simpledb_common::Decimal;
        use simpledb_common::codec::{decode_row_datums, encode_row_inline_datums, encode_row_key};

        let make_wide_row = |pk: i64, ncols: usize| -> Vec<Datum> {
            let mut row = Vec::with_capacity(ncols);
            for ci in 0..ncols {
                let d = if ci == 0 {
                    Datum::Int64(pk)
                } else if ci == 50 {
                    // Strictly monotonic across rows so ZoneMap at col 50 cleanly separates blocks.
                    Datum::Int64(10_000 + pk * 10)
                } else if ci == 51 {
                    Datum::Float64(100.0 + pk as f64 * 0.5)
                } else if ci == 63 {
                    Datum::Int64(pk * 100 + 63)
                } else if ci == 100 {
                    Datum::String(format!("c100-{pk:04}"))
                } else if ci == ncols - 1 {
                    Datum::Decimal(Decimal::new(pk * 100 + ci as i64, 2))
                } else if ci % 11 == 0 {
                    Datum::Null
                } else {
                    match ci % 6 {
                        0 => Datum::Int64(pk * 3 + ci as i64),
                        1 => Datum::Float64(pk as f64 + ci as f64 * 0.25),
                        2 => Datum::Date(19_000 + (pk as i32) + (ci as i32)),
                        3 => Datum::Bool((pk + ci as i64) % 2 == 0),
                        4 => Datum::String(format!("s{ci:03}_{pk:04}_pad_abcdefgh")),
                        _ => Datum::UInt64((pk as u64) * 10 + ci as u64),
                    }
                };
                row.push(d);
            }
            row
        };

        // 1. 100-column wide table (direct native rows): PAX v2 round-trip, selective projection,
        //    and ZoneMap pruning at col 50 & col 51 (beyond old MAX_ZONEMAP_COLS=16 ceiling).
        {
            let (tid, tbl, ncols, nrows) = (1u64, 100u32, 100usize, 120i64);
            let mut builder = SstBuilder::with_options(16 << 10, 10, SstCompression::Lz4, true);
            for pk in 0..nrows {
                let rk = encode_row_key(tid, tbl, &[Datum::Int64(pk)]);
                let raw = encode_row_inline_datums(&make_wide_row(pk, ncols));
                builder.add(encode_mvcc_key(&rk, 100), Ev::Put(raw)).unwrap();
            }
            let built = builder.finish().unwrap();
            let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
            let path = "sst/wide100.sst";
            store.put(path, built.bytes.clone()).await.unwrap();
            let meta = mk_meta("wide100", path, &built);
            let cache = Tc::new(8 << 20, None);
            let reader = SstReader::open(store.clone(), cache.clone(), &meta, 1024).await.unwrap();

            assert!(reader.0.index.len() >= 4, "expected >= 4 blocks for 100-col table, got {}", reader.0.index.len());
            // Every block has ZoneMap up to col 63 (and never >= 64).
            for zm in &reader.0.zonemaps {
                assert!(!zm.has_non_pure_row);
                assert_eq!(zm.null_counts.len(), 64);
                assert!(zm.cols.iter().any(|(ci, _)| *ci == 50), "ZoneMap must include col 50");
                assert!(zm.cols.iter().any(|(ci, _)| *ci == 51), "ZoneMap must include col 51");
                assert!(zm.cols.iter().any(|(ci, _)| *ci == 63), "ZoneMap must include col 63");
                assert!(zm.cols.iter().all(|(ci, _)| *ci < 64), "ZoneMap must cap at MAX_ZONEMAP_COLS=64");
            }

            // Inspect block 0 directly: verify PAX v2 with 100 cols + lazy column decode on projection.
            let blk0 = reader.0.read_block(&reader.1, &reader.2, &reader.0.index[0]).await.unwrap();
            let pax0 = blk0.as_pax().expect("100-col block must encode as PAX v2");
            assert_eq!(pax0.col_count(), 100);
            let mut mask = vec![false; ncols];
            for &ci in &[0usize, 30, 63, 99] {
                mask[ci] = true;
            }
            let mask_arc: Arc<[bool]> = Arc::from(mask.clone());
            let proj = pax0.reconstruct_row_projected(0, Some(&mask_arc)).unwrap();
            assert!(pax0.is_col_decoded(0) && pax0.is_col_decoded(30) && pax0.is_col_decoded(63) && pax0.is_col_decoded(99));
            assert!(!pax0.is_col_decoded(1) && !pax0.is_col_decoded(50) && !pax0.is_col_decoded(80), "unprojected cols must stay compressed");
            let (dec_proj, _) = decode_row_datums(&proj, ncols, Some(&mask_arc)).unwrap();
            let exp0 = make_wide_row(0, ncols);
            for &ci in &[0usize, 30, 63, 99] {
                assert_eq!(dec_proj[ci], exp0[ci], "mismatch at col {ci}");
            }
            let full0 = pax0.reconstruct_row(0).unwrap();
            let (dec_full0, _) = decode_row_datums(&full0, ncols, None).unwrap();
            assert_eq!(dec_full0, exp0);

            // ZoneMap pruning at col 50 (`10_000 + pk*10` in [10_000, 10_050] => pk 0..=5).
            let pfx = simpledb_common::codec::encode_table_row_prefix(tid, tbl);
            let end = simpledb_common::codec::prefix_end(&pfx).unwrap();
            let skipped = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let zps: Arc<[ZoneMapPred]> = Arc::from([
                ZoneMapPred::I64Range { col_idx: 50, lo: Some((10_000, true)), hi: Some((10_050, true)) },
                ZoneMapPred::F64Range { col_idx: 51, lo: Some((100.0, true)), hi: Some((102.5, true)) },
            ]);
            let mut cur = reader.clone().into_cursor_range_opts(&pfx, &end, false, Some(zps), Some(skipped.clone()));
            let mut matched_pks = Vec::new();
            cur.visit_single_visible_seek(200, &end, |_uk, ev, _ts, _| {
                if let Ev::Put(vb) = ev {
                    let (r, _) = decode_row_datums(vb, ncols, None).unwrap();
                    if let (Datum::Int64(pk), Datum::Int64(c50)) = (&r[0], &r[50])
                        && (10_000..=10_050).contains(c50)
                    {
                        matched_pks.push(*pk);
                    }
                }
                Ok(crate::VisitAction::Continue)
            }).await.unwrap();
            assert_eq!(matched_pks, vec![0, 1, 2, 3, 4, 5]);
            assert!(
                skipped.load(std::sync::atomic::Ordering::Relaxed) >= 2,
                "ZoneMap at col 50/51 must skip non-matching blocks"
            );
        }

        // 2. 200-column wide table (Zstd + PAX v2 + MVCC inline rows): verify col 0, 30, 63, 100, 199,
        //    ASC & DESC projected cursors, and ZoneMap pruning at col 50.
        {
            let (tid, tbl, ncols, nrows) = (1u64, 200u32, 200usize, 80i64);
            let mut builder = SstBuilder::with_options(32 << 10, 10, SstCompression::Zstd(1), true);
            for pk in 0..nrows {
                let (ik, ev) = enc_mvcc_inline_row(tid, tbl, pk, 100, &make_wide_row(pk, ncols));
                builder.add(ik, ev).unwrap();
            }
            let built = builder.finish().unwrap();
            let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
            let path = "sst/wide200.sst";
            store.put(path, built.bytes.clone()).await.unwrap();
            let meta = mk_meta("wide200", path, &built);
            let cache = Tc::new(16 << 20, None);
            let reader = SstReader::open(store.clone(), cache.clone(), &meta, 1024).await.unwrap();

            assert!(reader.0.index.len() >= 3, "expected >= 3 blocks for 200-col table, got {}", reader.0.index.len());
            let blk0 = reader.0.read_block(&reader.1, &reader.2, &reader.0.index[0]).await.unwrap();
            let pax0 = blk0.as_pax().expect("200-col MVCC block must encode as PAX v2");
            assert_eq!(pax0.col_count(), 200);

            let check_cols = [0usize, 30, 63, 100, 199];
            let mut mask = vec![false; ncols];
            for &ci in &check_cols {
                mask[ci] = true;
            }
            let mask_arc: Arc<[bool]> = Arc::from(mask);
            let proj_mvcc = pax0.reconstruct_row_projected(3, Some(&mask_arc)).unwrap();
            assert!(!pax0.is_col_decoded(10) && !pax0.is_col_decoded(64) && !pax0.is_col_decoded(150));
            let mw = MvccWrite::decode(&proj_mvcc).unwrap();
            let MvccWriteKind::PutInline(raw_proj) = mw.kind else { panic!("expected PutInline"); };
            let (dec3, _) = decode_row_datums(&raw_proj, ncols, Some(&mask_arc)).unwrap();
            let exp3 = make_wide_row(3, ncols);
            for &ci in &check_cols {
                assert_eq!(dec3[ci], exp3[ci], "200-col mismatch at col {ci}");
            }

            // Full ASC vs DESC projected scan parity on 200-col SST.
            let pfx = simpledb_common::codec::encode_mvcc_write_subtag_prefix(tid, tbl, simpledb_common::codec::MVCC_SUBTAG_ROW);
            let end = simpledb_common::codec::prefix_end(&pfx).unwrap();
            let r_asc = SstReader::open(store.clone(), cache.clone(), &meta, 1024).await.unwrap();
            let mut cur = r_asc.into_cursor_range_opts(&pfx, &end, false, None, None).with_col_mask(Some(mask_arc.clone()));
            let mut asc_rows = Vec::new();
            cur.visit_single_visible_seek(200, &end, |_uk, ev, _ts, _| {
                if let Ev::Put(vb) = ev
                    && let MvccWriteKind::PutInline(rr) = MvccWrite::decode(vb)?.kind
                {
                    let (r, _) = decode_row_datums(&rr, ncols, Some(&mask_arc)).unwrap();
                    asc_rows.push(check_cols.iter().map(|&c| r[c].clone()).collect::<Vec<_>>());
                }
                Ok(crate::VisitAction::Continue)
            }).await.unwrap();
            assert_eq!(asc_rows.len(), nrows as usize);
            for pk in 0..nrows {
                let exp = make_wide_row(pk, ncols);
                let exp_sel: Vec<Datum> = check_cols.iter().map(|&c| exp[c].clone()).collect();
                assert_eq!(asc_rows[pk as usize], exp_sel);
            }

            let r_desc = SstReader::open(store.clone(), cache.clone(), &meta, 1024).await.unwrap();
            let mut rcur = r_desc.into_cursor_range_rev(&pfx, &end, 200).with_col_mask(Some(mask_arc.clone()));
            let mut desc_rows = Vec::new();
            while let Some((_uk, _ts, ev)) = rcur.prev_visible(None).await.unwrap() {
                if let Ev::Put(vb) = ev
                    && let MvccWriteKind::PutInline(rr) = MvccWrite::decode(&vb).unwrap().kind
                {
                    let (r, _) = decode_row_datums(&rr, ncols, Some(&mask_arc)).unwrap();
                    desc_rows.push(check_cols.iter().map(|&c| r[c].clone()).collect::<Vec<_>>());
                }
            }
            asc_rows.reverse();
            assert_eq!(desc_rows, asc_rows);

            // ZoneMap pruning at col 50 on 200-col SST skips non-matching blocks.
            let skipped = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let zps: Arc<[ZoneMapPred]> = Arc::from([ZoneMapPred::I64Range {
                col_idx: 50,
                lo: Some((10_750, true)),
                hi: Some((10_790, true)),
            }]);
            let r_zm = SstReader::open(store.clone(), cache.clone(), &meta, 1024).await.unwrap();
            let mut zcur = r_zm.into_cursor_range_opts(&pfx, &end, false, Some(zps), Some(skipped.clone()));
            let mut tail_pks = Vec::new();
            zcur.visit_single_visible_seek(200, &end, |_uk, ev, _ts, _| {
                if let Ev::Put(vb) = ev
                    && let MvccWriteKind::PutInline(rr) = MvccWrite::decode(vb)?.kind
                {
                    let (r, _) = decode_row_datums(&rr, ncols, None).unwrap();
                    if let (Datum::Int64(pk), Datum::Int64(c50)) = (&r[0], &r[50])
                        && (10_750..=10_790).contains(c50)
                    {
                        tail_pks.push(*pk);
                    }
                }
                Ok(crate::VisitAction::Continue)
            }).await.unwrap();
            assert_eq!(tail_pks, vec![75, 76, 77, 78, 79]);
            assert!(skipped.load(std::sync::atomic::Ordering::Relaxed) >= 2);
        }

        // 3. Backward compatibility with <= 16 and <= 64 column SSTs (including legacy 16-col ZoneMaps).
        for ncols in [12usize, 64] {
            let (tid, tbl) = (1u64, ncols as u32);
            let mut builder = SstBuilder::with_options(4096, 10, SstCompression::Lz4, true);
            for pk in 0..32i64 {
                let rk = encode_row_key(tid, tbl, &[Datum::Int64(pk)]);
                let raw = encode_row_inline_datums(&make_wide_row(pk, ncols));
                builder.add(encode_mvcc_key(&rk, 100), Ev::Put(raw)).unwrap();
            }
            let built = builder.finish().unwrap();
            let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
            let path = format!("sst/compat_{ncols}.sst");
            store.put(&path, built.bytes.clone()).await.unwrap();
            let meta = mk_meta(&format!("compat_{ncols}"), &path, &built);
            let cache = Tc::new(4 << 20, None);
            let reader = SstReader::open(store, cache, &meta, 1024).await.unwrap();
            let blk0 = reader.0.read_block(&reader.1, &reader.2, &reader.0.index[0]).await.unwrap();
            let pax0 = blk0.as_pax().expect("compat block must decode as PAX v2");
            assert_eq!(pax0.col_count(), ncols);
            let full = pax0.reconstruct_row(0).unwrap();
            let (dec, _) = decode_row_datums(&full, ncols, None).unwrap();
            assert_eq!(dec, make_wide_row(0, ncols));
        }
    }
}
