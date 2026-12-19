//! SST v4 (`SMDBSST4`) Data Block encoder & zero-copy decoder.
//!
//! Supports:
//! - Per-block tiered compression: `Raw` (0), `LZ4` (1, L0 hot flush), `Zstd` (2, L1+ cold tiers),
//!   protected by a trailing IEEE CRC32 over `[codec | compressed_payload]`.
//! - `BLOCK_KIND_KV (0x01)`: Prefix-compressed restart-point KV block with O(log R) zero-copy
//!   binary search directly on the flat decompressed `Bytes` buffer (no per-entry `Vec<(Bytes, Ev)>`).
//! - `BLOCK_KIND_PAX (0x02)`: Mini-columnar PAX block for pure single-table native rows, storing
//!   prefix-compressed restart-point keys alongside contiguous typed column streams for both
//!   bit-exact single-row reconstruction and direct zero-copy columnar OLAP scans.

use crate::memtable::EntryValue as Ev;
use crate::prelude::*;
use crate::u32_le;
use bytes::{BufMut, BytesMut};
use simpledb_common::codec::{
    DATA_TAG_MVCC_WRITE, DATA_TAG_ROW, MVCC_SUBTAG_ROW, NS_TENANT, TENANT_NS_DATA, cell_tags,
    cmp_internal_key_parts as cmp_ik, decode_mvcc_key, mvcc_write_key_prefix_and_ts as wk_parts,
};

pub const CODEC_RAW: u8 = 0;
pub const CODEC_LZ4: u8 = 1;
pub const CODEC_ZSTD: u8 = 2;

pub const BLOCK_KIND_KV: u8 = 0x01;
pub const BLOCK_KIND_PAX: u8 = 0x02;
/// SST v4.1 PAX_V2: per-column independently compressed & lightweight-encoded streams
/// (`BoolBits`, `RLE`, `Delta`, `Dict`) with lazy per-column decompression in L1 cache.
pub const BLOCK_KIND_PAX_V2: u8 = 0x03;

const COL_ENC_PLAIN: u8 = 0;
const COL_ENC_BOOL_BITS: u8 = 1;
const COL_ENC_RLE: u8 = 2;
const COL_ENC_DELTA: u8 = 3;
const COL_ENC_DICT: u8 = 4;

/// PAX block row payload mode:
/// - `PAX_MODE_DIRECT_ROW (0)`: native direct `DATA_TAG_ROW` value (`[col_count | cells...]`).
/// - `PAX_MODE_MVCC_INLINE_ROW (1)`: Percolator `DATA_TAG_MVCC_WRITE + MVCC_SUBTAG_ROW` value
///   wrapping `MvccWrite::PutInline([col_count | cells...])`.
pub const PAX_MODE_DIRECT_ROW: u8 = 0;
pub const PAX_MODE_MVCC_INLINE_ROW: u8 = 1;

pub const DEFAULT_RESTART_INTERVAL: u16 = 16;
const MAX_PAX_COLS: usize = 64;
const MIN_PAX_ROWS: usize = 4;

/// Compression policy for SST v4 data blocks and metadata sections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SstCompression {
    None,
    #[default]
    Lz4,
    Zstd(i32),
}

/// Column storage encoding inside a `BLOCK_KIND_PAX` data block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PaxColKind {
    Generic = 0,
    I64 = 1,
    Date = 2,
    Timestamp = 3,
    Decimal16 = 4,
    Bool = 5,
    Str = 6,
    Bytes = 7,
    AllNull = 8,
    F64 = 9,
    U64 = 10,
}

impl PaxColKind {
    #[inline]
    fn from_u8(v: u8) -> Option<Self> {
        Some(match v {
            0 => Self::Generic,
            1 => Self::I64,
            2 => Self::Date,
            3 => Self::Timestamp,
            4 => Self::Decimal16,
            5 => Self::Bool,
            6 => Self::Str,
            7 => Self::Bytes,
            8 => Self::AllNull,
            9 => Self::F64,
            10 => Self::U64,
            _ => return None,
        })
    }
    #[inline]
    pub const fn fixed_width(self) -> Option<usize> {
        match self {
            Self::I64 | Self::Timestamp | Self::F64 | Self::U64 => Some(8),
            Self::Date => Some(4),
            Self::Decimal16 => Some(16),
            Self::Bool => Some(1),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct PaxColMeta {
    pub kind: PaxColKind,
    pub has_nulls: bool,
    pub offset: usize,
    pub len: usize,
    /// SST v4.1 PAX_V2 per-column encoding (`COL_ENC_*`) & codec (`CODEC_*`) & decoded stream length.
    pub enc: u8,
    pub codec: u8,
    pub plain_len: usize,
}

#[inline]
pub fn put_varu32(out: &mut BytesMut, mut v: u32) {
    while v >= 0x80 {
        out.put_u8(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.put_u8(v as u8);
}

#[inline]
pub fn get_varu32(buf: &[u8], pos: &mut usize) -> R<u32> {
    let mut result = 0u32;
    let mut shift = 0u32;
    for _ in 0..5 {
        let b = *buf.get(*pos).ok_or_else(|| cor("truncated sst4 varint"))?;
        *pos += 1;
        let low = (b & 0x7F) as u32;
        if shift == 28 && low > 0x0F {
            return Err(cor("sst4 varint overflow"));
        }
        result |= low << shift;
        if (b & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
    Err(cor("unterminated sst4 varint"))
}

#[inline]
fn shared_prefix_len(a: &[u8], b: &[u8]) -> usize {
    let n = a.len().min(b.len());
    let mut i = 0;
    while i + 8 <= n && a[i..i + 8] == b[i..i + 8] {
        i += 8;
    }
    while i < n && a[i] == b[i] {
        i += 1;
    }
    i
}

#[inline]
fn is_native_row_key(uk: &[u8]) -> bool {
    uk.len() > 15 && uk[0] == NS_TENANT && uk[9] == TENANT_NS_DATA && uk[14] == DATA_TAG_ROW
}

/// Lightweight LZ4 wire envelope for internal bulk RPC payloads (`>= 4 KiB`):
/// `[0u8 | raw]` when uncompressed, or `[1u8 | lz4_prepend_size]` when compressed.
pub fn compress_rpc_lz4(plain: &[u8]) -> Vec<u8> {
    if plain.len() >= 4096 {
        let comp = lz4_flex::compress_prepend_size(plain);
        if comp.len() + 1 < plain.len() {
            let mut out = Vec::with_capacity(1 + comp.len());
            out.push(1u8);
            out.extend_from_slice(&comp);
            return out;
        }
    }
    let mut out = Vec::with_capacity(1 + plain.len());
    out.push(0u8);
    out.extend_from_slice(plain);
    out
}

/// Bounded decode for `compress_rpc_lz4` wire payloads.
pub fn decompress_rpc_lz4(wire: &[u8], max_bytes: usize) -> R<std::borrow::Cow<'_, [u8]>> {
    let (&tag, rest) = wire.split_first().ok_or_else(|| cor("empty rpc lz4 frame"))?;
    match tag {
        0 => {
            bail_if!(rest.len() > max_bytes, cor("rpc raw frame exceeds limit"));
            Ok(std::borrow::Cow::Borrowed(rest))
        }
        1 => {
            bail_if!(rest.len() < 4, cor("truncated rpc lz4 frame"));
            let orig = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
            bail_if!(orig > max_bytes, cor("rpc lz4 uncompressed size exceeds limit"));
            let out = lz4_flex::decompress_size_prepended(rest)
                .map_err(|e| cor(format!("rpc lz4 decompress: {e}")))?;
            Ok(std::borrow::Cow::Owned(out))
        }
        t => Err(cor(format!("unknown rpc lz4 frame tag {t}"))),
    }
}

/// Compress a raw payload into `[codec: u8 | payload | crc32: u32]`.
pub fn compress_framed(plain: &[u8], mode: SstCompression) -> Vec<u8> {
    let mut out = Vec::new();
    let use_raw = plain.len() < 64 || matches!(mode, SstCompression::None);
    if !use_raw {
        match mode {
            SstCompression::None => {}
            SstCompression::Lz4 => {
                let comp = lz4_flex::compress_prepend_size(plain);
                if comp.len() < plain.len() {
                    out.reserve(1 + comp.len() + 4);
                    out.push(CODEC_LZ4);
                    out.extend_from_slice(&comp);
                }
            }
            SstCompression::Zstd(level) => {
                if let Ok(comp) = zstd::bulk::compress(plain, level)
                    && 4 + comp.len() < plain.len()
                {
                    out.reserve(1 + 4 + comp.len() + 4);
                    out.push(CODEC_ZSTD);
                    out.extend_from_slice(&(plain.len() as u32).to_le_bytes());
                    out.extend_from_slice(&comp);
                }
            }
        }
    }
    if out.is_empty() {
        out.reserve(1 + plain.len() + 4);
        out.push(CODEC_RAW);
        out.extend_from_slice(plain);
    }
    let crc = crc32fast::hash(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

/// Verify CRC32 and bounded-decompress `[codec: u8 | payload | crc32: u32]`.
pub fn decompress_framed(raw: &[u8], max_bytes: usize) -> R<B> {
    bail_if!(raw.len() < 5, cor("sst4 block < 5 bytes"));
    let plen = raw.len() - 4;
    bail_if!(
        u32_le(raw, plen) != crc32fast::hash(&raw[..plen]),
        cor("sst4 block crc32 mismatch")
    );
    let codec = raw[0];
    let body = &raw[1..plen];
    match codec {
        CODEC_RAW => {
            bail_if!(
                body.len() > max_bytes,
                cor("sst4 raw block exceeds max size")
            );
            Ok(B::copy_from_slice(body))
        }
        CODEC_LZ4 => {
            let dec = crate::wal::decompress_bounded(body, max_bytes, "sst4 lz4")?;
            Ok(B::from(dec))
        }
        CODEC_ZSTD => {
            bail_if!(body.len() < 4, cor("sst4 zstd header truncated"));
            let expected = u32_le(body, 0) as usize;
            bail_if!(
                expected > max_bytes,
                cor(format!("sst4 zstd length {expected} exceeds max {max_bytes}"))
            );
            let dec = zstd::bulk::decompress(&body[4..], expected)
                .map_err(|e| cor(format!("sst4 zstd decompress: {e}")))?;
            bail_if!(
                dec.len() != expected,
                cor("sst4 zstd decompressed length mismatch")
            );
            Ok(B::from(dec))
        }
        other => Err(cor(format!("invalid sst4 compression codec {other}"))),
    }
}

/// Encode a prefix-compressed restart-point key/value block (`BLOCK_KIND_KV`).
fn encode_kv_plain(entries: &[(B, Ev)], approx_bytes: usize) -> BytesMut {
    let count = entries.len();
    let interval = DEFAULT_RESTART_INTERVAL as usize;
    let restart_count = count.div_ceil(interval);
    let mut raw = BytesMut::with_capacity(approx_bytes + 16 + restart_count * 4);
    raw.put_u8(BLOCK_KIND_KV);
    raw.put_u32_le(count as u32);
    raw.put_u16_le(DEFAULT_RESTART_INTERVAL);
    raw.put_u32_le(restart_count as u32);

    let mut restarts = Vec::with_capacity(restart_count);
    let mut prev_key: &[u8] = &[];
    for (i, (k, v)) in entries.iter().enumerate() {
        let shared = if i % interval == 0 {
            restarts.push(raw.len() as u32);
            0
        } else {
            shared_prefix_len(prev_key, k)
        };
        let unshared = k.len() - shared;
        put_varu32(&mut raw, shared as u32);
        put_varu32(&mut raw, unshared as u32);
        match v {
            Ev::Put(vb) => {
                let packed = ((vb.len() as u64) << 1) | 1;
                debug_assert!(packed <= u32::MAX as u64);
                put_varu32(&mut raw, packed as u32);
                raw.put_slice(&k[shared..]);
                raw.put_slice(vb);
            }
            Ev::Delete => {
                put_varu32(&mut raw, 0);
                raw.put_slice(&k[shared..]);
            }
        }
        prev_key = k;
    }
    let restarts_offset = raw.len() as u32;
    for r in restarts {
        raw.put_u32_le(r);
    }
    raw.put_u32_le(restarts_offset);
    raw
}

/// Parse cell byte ranges `(start_including_tag, end)` for a single encoded row.
/// Returns `None` if malformed or column count mismatches `expected_cols`.
#[inline]
fn scan_row_cell_spans(raw_row: &[u8], expected_cols: usize, out: &mut [(usize, usize)]) -> bool {
    if raw_row.len() < 2 {
        return false;
    }
    let cc = u16::from_le_bytes([raw_row[0], raw_row[1]]) as usize;
    if cc != expected_cols {
        return false;
    }
    let mut pos = 2usize;
    for slot in out.iter_mut().take(cc) {
        let start = pos;
        let Some(&tag) = raw_row.get(pos) else {
            return false;
        };
        pos += 1;
        let add = match tag {
            cell_tags::NULL => 0,
            cell_tags::BOOL => 1,
            cell_tags::DATE => 4,
            cell_tags::INT64
            | cell_tags::FLOAT64
            | cell_tags::TIMESTAMP
            | cell_tags::UINT64 => 8,
            10 => 14, // CELL_JSONB_BLOB_REF
            cell_tags::DECIMAL => 16,
            cell_tags::STRING | cell_tags::BYTES | 9 | cell_tags::ENUM | 13 => {
                let Some(lb) = raw_row.get(pos..pos + 4) else {
                    return false;
                };
                pos += 4;
                u32::from_le_bytes(lb.try_into().unwrap()) as usize
            }
            _ => return false,
        };
        let Some(end) = pos.checked_add(add) else {
            return false;
        };
        if end > raw_row.len() {
            return false;
        }
        pos = end;
        *slot = (start, end);
    }
    pos == raw_row.len()
}

#[inline]
fn is_mvcc_inline_row_key(uk: &[u8]) -> bool {
    uk.len() >= 24
        && uk[0] == NS_TENANT
        && uk[9] == TENANT_NS_DATA
        && uk[14] == DATA_TAG_MVCC_WRITE
        && uk[15] == MVCC_SUBTAG_ROW
}

#[inline]
fn extract_pax_row<'a>(vb: &'a [u8], mode: u8) -> Option<(&'a [u8], u64, bool)> {
    if mode == PAX_MODE_DIRECT_ROW {
        Some((vb, 0, false))
    } else {
        if vb.len() < 23 {
            return None;
        }
        let tag = u32::from_le_bytes(vb[8..12].try_into().unwrap());
        if tag != 0 {
            return None;
        }
        let rlen = u64::from_le_bytes(vb[12..20].try_into().unwrap()) as usize;
        let end = 20usize.checked_add(rlen)?;
        if end.checked_add(1) != Some(vb.len()) {
            return None;
        }
        let rb = vb[end];
        if rb > 1 {
            return None;
        }
        let start_ts = u64::from_le_bytes(vb[0..8].try_into().unwrap());
        Some((&vb[20..end], start_ts, rb != 0))
    }
}

/// Attempt to encode pure single-table native rows (or Percolator `MvccWrite::PutInline` rows)
/// into a mini-columnar PAX block (`BLOCK_KIND_PAX`).
/// Returns `None` if entries are not uniform pure rows (caller falls back to `BLOCK_KIND_KV`).
fn try_encode_pax_plain(entries: &[(B, Ev)], _approx_bytes: usize, compression: SstCompression) -> Option<BytesMut> {
    let n = entries.len();
    if n < MIN_PAX_ROWS {
        return None;
    }
    let (first_uk, _) = decode_mvcc_key(&entries[0].0).ok()?;
    let (row_mode, pfx_len) = if is_native_row_key(first_uk) {
        (PAX_MODE_DIRECT_ROW, 15usize)
    } else if is_mvcc_inline_row_key(first_uk) {
        (PAX_MODE_MVCC_INLINE_ROW, 16usize)
    } else {
        return None;
    };
    let tbl_pfx = &first_uk[..pfx_len];
    let Ev::Put(first_val) = &entries[0].1 else {
        return None;
    };
    let (first_row, _, _) = extract_pax_row(first_val, row_mode)?;
    if first_row.len() < 2 {
        return None;
    }
    let col_count = u16::from_le_bytes([first_row[0], first_row[1]]) as usize;
    if col_count == 0 || col_count > MAX_PAX_COLS {
        return None;
    }

    // Pass 1: validate every row and infer per-column kind + nullability.
    #[derive(Clone, Copy)]
    enum Inferred {
        Empty,
        Kind(PaxColKind),
        Generic,
    }
    let mut inferred = [Inferred::Empty; MAX_PAX_COLS];
    let mut has_null = [false; MAX_PAX_COLS];
    let mut all_spans: Vec<(usize, usize)> = vec![(0, 0); n * col_count];
    let mut mvcc_start_ts = if row_mode == PAX_MODE_MVCC_INLINE_ROW {
        Vec::with_capacity(n)
    } else {
        Vec::new()
    };
    let mut mvcc_rb_bitmap = if row_mode == PAX_MODE_MVCC_INLINE_ROW {
        vec![0u8; n.div_ceil(8)]
    } else {
        Vec::new()
    };
    let row_base = if row_mode == PAX_MODE_MVCC_INLINE_ROW { 20usize } else { 0usize };
    for (ri, (ik, ev)) in entries.iter().enumerate() {
        let (uk, _) = decode_mvcc_key(ik).ok()?;
        let ok_key = if row_mode == PAX_MODE_DIRECT_ROW {
            is_native_row_key(uk) && &uk[..15] == tbl_pfx
        } else {
            is_mvcc_inline_row_key(uk) && &uk[..16] == tbl_pfx
        };
        if !ok_key {
            return None;
        }
        let Ev::Put(vb) = ev else {
            return None;
        };
        let (row_bytes, start_ts, rb) = extract_pax_row(vb, row_mode)?;
        if row_mode == PAX_MODE_MVCC_INLINE_ROW {
            mvcc_start_ts.push(start_ts);
            if rb {
                mvcc_rb_bitmap[ri >> 3] |= 1u8 << (ri & 7);
            }
        }
        let row_spans = &mut all_spans[ri * col_count..(ri + 1) * col_count];
        if !scan_row_cell_spans(row_bytes, col_count, row_spans) {
            return None;
        }
        for ci in 0..col_count {
            row_spans[ci].0 += row_base;
            row_spans[ci].1 += row_base;
            let tag = vb[row_spans[ci].0];
            if tag == cell_tags::NULL {
                has_null[ci] = true;
                continue;
            }
            let k = match tag {
                cell_tags::INT64 => PaxColKind::I64,
                cell_tags::DATE => PaxColKind::Date,
                cell_tags::TIMESTAMP => PaxColKind::Timestamp,
                cell_tags::DECIMAL => PaxColKind::Decimal16,
                cell_tags::BOOL => PaxColKind::Bool,
                cell_tags::STRING => PaxColKind::Str,
                cell_tags::BYTES => PaxColKind::Bytes,
                cell_tags::FLOAT64 => PaxColKind::F64,
                cell_tags::UINT64 => PaxColKind::U64,
                _ => PaxColKind::Generic,
            };
            inferred[ci] = match (inferred[ci], k) {
                (_, PaxColKind::Generic) => Inferred::Generic,
                (Inferred::Empty, k) => Inferred::Kind(k),
                (Inferred::Kind(prev), k) if prev == k => Inferred::Kind(prev),
                _ => Inferred::Generic,
            };
        }
    }

    let mut col_kinds = [PaxColKind::AllNull; MAX_PAX_COLS];
    for ci in 0..col_count {
        col_kinds[ci] = match inferred[ci] {
            Inferred::Empty => PaxColKind::AllNull,
            Inferred::Kind(k) => k,
            Inferred::Generic => PaxColKind::Generic,
        };
    }

    // Build Section 1: prefix-compressed restart-point internal keys.
    let interval = DEFAULT_RESTART_INTERVAL as usize;
    let restart_count = n.div_ceil(interval);
    let mut key_sec = BytesMut::with_capacity(n * 16 + restart_count * 4 + 12);
    key_sec.put_u16_le(DEFAULT_RESTART_INTERVAL);
    key_sec.put_u32_le(restart_count as u32);
    let mut restarts = Vec::with_capacity(restart_count);
    let mut prev_key: &[u8] = &[];
    for (i, (k, _)) in entries.iter().enumerate() {
        let shared = if i % interval == 0 {
            restarts.push(key_sec.len() as u32);
            0
        } else {
            shared_prefix_len(prev_key, k)
        };
        let unshared = k.len() - shared;
        put_varu32(&mut key_sec, shared as u32);
        put_varu32(&mut key_sec, unshared as u32);
        key_sec.put_slice(&k[shared..]);
        prev_key = k;
    }
    let key_restarts_off = key_sec.len() as u32;
    for r in restarts {
        key_sec.put_u32_le(r);
    }
    key_sec.put_u32_le(key_restarts_off);

    // Build Section 3: contiguous typed column streams.
    let bitmap_bytes = n.div_ceil(8);
    let mut col_streams: Vec<(PaxColKind, bool, BytesMut)> = Vec::with_capacity(col_count);
    for ci in 0..col_count {
        let kind = col_kinds[ci];
        let nullable = match kind {
            PaxColKind::AllNull | PaxColKind::Generic => false,
            _ => has_null[ci],
        };
        let mut s = BytesMut::new();
        match kind {
            PaxColKind::AllNull => {}
            PaxColKind::I64
            | PaxColKind::Date
            | PaxColKind::Timestamp
            | PaxColKind::Decimal16
            | PaxColKind::Bool
            | PaxColKind::F64
            | PaxColKind::U64 => {
                let w = kind.fixed_width().unwrap();
                let bm_len = if nullable { bitmap_bytes } else { 0 };
                s.resize(bm_len + n * w, 0);
                for ri in 0..n {
                    let Ev::Put(vb) = &entries[ri].1 else {
                        unreachable!()
                    };
                    let (st, en) = all_spans[ri * col_count + ci];
                    if vb[st] != cell_tags::NULL {
                        if nullable {
                            s[ri >> 3] |= 1u8 << (ri & 7);
                        }
                        debug_assert_eq!(en - (st + 1), w);
                        let dst = bm_len + ri * w;
                        s[dst..dst + w].copy_from_slice(&vb[st + 1..en]);
                    }
                }
            }
            PaxColKind::Str | PaxColKind::Bytes => {
                let mut total_payload = 0usize;
                for ri in 0..n {
                    let Ev::Put(vb) = &entries[ri].1 else {
                        unreachable!()
                    };
                    let (st, en) = all_spans[ri * col_count + ci];
                    if vb[st] != cell_tags::NULL {
                        total_payload += en - (st + 5);
                    }
                }
                let bm_len = if nullable { bitmap_bytes } else { 0 };
                s.reserve(bm_len + (n + 1) * 4 + total_payload);
                if nullable {
                    s.resize(bm_len, 0);
                }
                let mut cur_off = 0u32;
                let off_start = s.len();
                s.resize(off_start + (n + 1) * 4, 0);
                for ri in 0..n {
                    let Ev::Put(vb) = &entries[ri].1 else {
                        unreachable!()
                    };
                    let (st, en) = all_spans[ri * col_count + ci];
                    s[off_start + ri * 4..off_start + (ri + 1) * 4]
                        .copy_from_slice(&cur_off.to_le_bytes());
                    if vb[st] != cell_tags::NULL {
                        if nullable {
                            s[ri >> 3] |= 1u8 << (ri & 7);
                        }
                        let payload = &vb[st + 5..en];
                        s.put_slice(payload);
                        cur_off = cur_off.checked_add(payload.len() as u32)?;
                    }
                }
                s[off_start + n * 4..off_start + (n + 1) * 4]
                    .copy_from_slice(&cur_off.to_le_bytes());
            }
            PaxColKind::Generic => {
                let mut total_payload = 0usize;
                for ri in 0..n {
                    let (st, en) = all_spans[ri * col_count + ci];
                    total_payload += en - st;
                }
                s.reserve((n + 1) * 4 + total_payload);
                let mut cur_off = 0u32;
                s.resize((n + 1) * 4, 0);
                for ri in 0..n {
                    let Ev::Put(vb) = &entries[ri].1 else {
                        unreachable!()
                    };
                    let (st, en) = all_spans[ri * col_count + ci];
                    s[ri * 4..(ri + 1) * 4].copy_from_slice(&cur_off.to_le_bytes());
                    let cell = &vb[st..en];
                    s.put_slice(cell);
                    cur_off = cur_off.checked_add(cell.len() as u32)?;
                }
                s[n * 4..(n + 1) * 4].copy_from_slice(&cur_off.to_le_bytes());
            }
        }
        col_streams.push((kind, nullable, s));
    }

    // SST v4.1 PAX_V2: apply lightweight per-column encodings (`BoolBits`/`RLE`/`Delta`/`Dict`)
    // and compress each column stream independently so narrow-projection OLAP only decompresses
    // referenced columns while keeping unreferenced wide columns compressed in L1 RAM!
    let (key_codec, key_stored) = compress_col_stream(&key_sec, compression);
    let (mvcc_codec, mvcc_stored) = if row_mode == PAX_MODE_MVCC_INLINE_ROW {
        let mut mvcc_plain = BytesMut::with_capacity(n * 8 + bitmap_bytes);
        for ts in mvcc_start_ts {
            mvcc_plain.put_u64_le(ts);
        }
        mvcc_plain.put_slice(&mvcc_rb_bitmap);
        compress_col_stream(&mvcc_plain, compression)
    } else {
        (CODEC_RAW, Vec::new())
    };
    let mut encoded_cols: Vec<(PaxColKind, bool, u8, u8, usize, Vec<u8>)> =
        Vec::with_capacity(col_count);
    for (kind, nullable, raw_stream) in col_streams {
        let (enc, light) = lightweight_encode_col(kind, nullable, n, &raw_stream);
        let plain_len = light.len();
        let (codec, stored) = compress_col_stream(&light, compression);
        encoded_cols.push((kind, nullable, enc, codec, plain_len, stored));
    }

    // PAX_V2 layout:
    // [kind: u8=0x03][row_mode: u8][count: u32][col_count: u16]
    // [key_codec: u8][key_stored_len: u32][key_plain_len: u32]
    // [mvcc_codec: u8][mvcc_stored_len: u32]
    // [dir: 14B * col_count][key_stored][mvcc_stored][col_0_stored...]
    let header_len = 1 + 1 + 4 + 2 + 1 + 4 + 4 + 1 + 4;
    let dir_len = col_count * 14;
    let cols_total: usize = encoded_cols.iter().map(|c| c.5.len()).sum();
    let total_len = header_len + dir_len + key_stored.len() + mvcc_stored.len() + cols_total;
    if total_len > crate::wal::MAX_LZ4_DECOMPRESS_BYTES {
        return None;
    }
    let mut out = BytesMut::with_capacity(total_len);
    out.put_u8(BLOCK_KIND_PAX_V2);
    out.put_u8(row_mode);
    out.put_u32_le(n as u32);
    out.put_u16_le(col_count as u16);
    out.put_u8(key_codec);
    out.put_u32_le(key_stored.len() as u32);
    out.put_u32_le(key_sec.len() as u32);
    out.put_u8(mvcc_codec);
    out.put_u32_le(mvcc_stored.len() as u32);
    let mut col_off = (header_len + dir_len + key_stored.len() + mvcc_stored.len()) as u32;
    for (kind, nullable, enc, codec, plain_len, stored) in &encoded_cols {
        let flags = u8::from(*nullable) | ((*enc & 0x07) << 1) | ((*codec & 0x03) << 4);
        out.put_u8(*kind as u8);
        out.put_u8(flags);
        out.put_u32_le(col_off);
        out.put_u32_le(stored.len() as u32);
        out.put_u32_le(*plain_len as u32);
        col_off = col_off.checked_add(stored.len() as u32)?;
    }
    out.put_slice(&key_stored);
    out.put_slice(&mvcc_stored);
    for (_, _, _, _, _, stored) in encoded_cols {
        out.put_slice(&stored);
    }
    Some(out)
}

#[inline]
fn put_varu64(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn get_varu64(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut res = 0u64;
    let mut shift = 0u32;
    for _ in 0..10 {
        let b = *buf.get(*pos)?;
        *pos += 1;
        res |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            return Some(res);
        }
        shift += 7;
    }
    None
}

#[inline]
fn zigzag_enc(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
fn zigzag_dec(z: u64) -> i64 {
    ((z >> 1) as i64) ^ (-((z & 1) as i64))
}

fn compress_col_stream(plain: &[u8], mode: SstCompression) -> (u8, Vec<u8>) {
    if plain.len() < 48 || matches!(mode, SstCompression::None) {
        return (CODEC_RAW, plain.to_vec());
    }
    match mode {
        SstCompression::None => (CODEC_RAW, plain.to_vec()),
        SstCompression::Lz4 => {
            let c = lz4_flex::compress_prepend_size(plain);
            if c.len() + 8 < plain.len() {
                (CODEC_LZ4, c)
            } else {
                (CODEC_RAW, plain.to_vec())
            }
        }
        SstCompression::Zstd(lvl) => {
            if let Ok(c) = zstd::bulk::compress(plain, lvl)
                && c.len() + 8 < plain.len()
            {
                (CODEC_ZSTD, c)
            } else {
                (CODEC_RAW, plain.to_vec())
            }
        }
    }
}

fn decompress_col_stream(codec: u8, raw: &[u8], plain_len: usize) -> Option<Vec<u8>> {
    if plain_len > crate::wal::MAX_LZ4_DECOMPRESS_BYTES {
        return None;
    }
    match codec {
        CODEC_RAW => (raw.len() == plain_len).then(|| raw.to_vec()),
        CODEC_LZ4 => lz4_flex::decompress_size_prepended(raw)
            .ok()
            .filter(|v| v.len() == plain_len),
        CODEC_ZSTD => zstd::bulk::decompress(raw, plain_len)
            .ok()
            .filter(|v| v.len() == plain_len),
        _ => None,
    }
}

fn lightweight_encode_col(
    kind: PaxColKind,
    nullable: bool,
    n: usize,
    raw: &[u8],
) -> (u8, Vec<u8>) {
    let bm_len = if nullable { n.div_ceil(8) } else { 0 };
    if n < 8 || raw.len() <= bm_len {
        return (COL_ENC_PLAIN, raw.to_vec());
    }
    let bm = &raw[..bm_len];
    let body = &raw[bm_len..];
    match kind {
        PaxColKind::Bool => {
            let packed_len = n.div_ceil(8);
            if packed_len + 4 < body.len() {
                let mut out = vec![0u8; bm_len + packed_len];
                out[..bm_len].copy_from_slice(bm);
                for (i, &b) in body.iter().enumerate() {
                    if b != 0 {
                        out[bm_len + (i >> 3)] |= 1u8 << (i & 7);
                    }
                }
                return (COL_ENC_BOOL_BITS, out);
            }
        }
        PaxColKind::I64 | PaxColKind::Date | PaxColKind::Timestamp | PaxColKind::U64 | PaxColKind::F64 | PaxColKind::Decimal16 => {
            let w = kind.fixed_width().unwrap();
            let mut best: Option<(u8, Vec<u8>)> = None;
            // Try RLE for low-switch fixed columns.
            {
                let mut rle = Vec::with_capacity(bm_len + body.len() / 2);
                rle.extend_from_slice(bm);
                let cnt_pos = rle.len();
                rle.extend_from_slice(&0u32.to_le_bytes());
                let mut runs = 0u32;
                let mut i = 0usize;
                while i < n {
                    let cur = &body[i * w..(i + 1) * w];
                    let mut j = i + 1;
                    while j < n && &body[j * w..(j + 1) * w] == cur {
                        j += 1;
                    }
                    let mut run_len = (j - i) as u32;
                    while run_len >= 0x80 {
                        rle.push(((run_len as u8) & 0x7F) | 0x80);
                        run_len >>= 7;
                    }
                    rle.push(run_len as u8);
                    rle.extend_from_slice(cur);
                    runs += 1;
                    i = j;
                    if rle.len() * 4 >= raw.len() * 3 {
                        break;
                    }
                }
                if i == n && rle.len() * 4 < raw.len() * 3 {
                    rle[cnt_pos..cnt_pos + 4].copy_from_slice(&runs.to_le_bytes());
                    best = Some((COL_ENC_RLE, rle));
                }
            }
            // Try zigzag Delta encoding for I64 / Date / Timestamp / U64.
            if matches!(kind, PaxColKind::I64 | PaxColKind::Date | PaxColKind::Timestamp | PaxColKind::U64) {
                let mut del = Vec::with_capacity(bm_len + body.len() / 2);
                del.extend_from_slice(bm);
                if w == 4 {
                    let mut prev = i32::from_le_bytes(body[0..4].try_into().unwrap()) as i64;
                    del.extend_from_slice(&body[0..4]);
                    for i in 1..n {
                        let cur = i32::from_le_bytes(body[i * 4..(i + 1) * 4].try_into().unwrap()) as i64;
                        put_varu64(&mut del, zigzag_enc(cur.wrapping_sub(prev)));
                        prev = cur;
                    }
                } else {
                    let mut prev = i64::from_le_bytes(body[0..8].try_into().unwrap());
                    del.extend_from_slice(&body[0..8]);
                    for i in 1..n {
                        let cur = i64::from_le_bytes(body[i * 8..(i + 1) * 8].try_into().unwrap());
                        put_varu64(&mut del, zigzag_enc(cur.wrapping_sub(prev)));
                        prev = cur;
                    }
                }
                let better = best
                    .as_ref()
                    .map_or(del.len() * 5 < raw.len() * 4, |(_, prev_best)| del.len() < prev_best.len());
                if better {
                    best = Some((COL_ENC_DELTA, del));
                }
            }
            if let Some(b) = best {
                return b;
            }
        }
        PaxColKind::Str => {
            let off_bytes = (n + 1) * 4;
            let offs = &body[..off_bytes];
            let payload = &body[off_bytes..];
            let mut dict_map: std::collections::HashMap<&[u8], u8> =
                std::collections::HashMap::with_capacity(64);
            let mut dict_vals: Vec<&[u8]> = Vec::with_capacity(64);
            let mut codes: Vec<u8> = Vec::with_capacity(n);
            let mut ok = true;
            for i in 0..n {
                let s = u32_le(offs, i * 4) as usize;
                let e = u32_le(offs, (i + 1) * 4) as usize;
                let sl = &payload[s..e];
                if let Some(&code) = dict_map.get(sl) {
                    codes.push(code);
                } else if dict_vals.len() < 256 {
                    let code = dict_vals.len() as u8;
                    dict_map.insert(sl, code);
                    dict_vals.push(sl);
                    codes.push(code);
                } else {
                    ok = false;
                    break;
                }
            }
            if ok && !dict_vals.is_empty() && dict_vals.len() * 4 <= n {
                let dict_payload_len: usize = dict_vals.iter().map(|s| s.len()).sum();
                let est = bm_len + 2 + (dict_vals.len() + 1) * 4 + dict_payload_len + n;
                if est * 5 < raw.len() * 4 {
                    let mut out = Vec::with_capacity(est);
                    out.extend_from_slice(bm);
                    out.extend_from_slice(&(dict_vals.len() as u16).to_le_bytes());
                    let mut cur = 0u32;
                    out.extend_from_slice(&cur.to_le_bytes());
                    for s in &dict_vals {
                        cur += s.len() as u32;
                        out.extend_from_slice(&cur.to_le_bytes());
                    }
                    for s in &dict_vals {
                        out.extend_from_slice(s);
                    }
                    out.extend_from_slice(&codes);
                    return (COL_ENC_DICT, out);
                }
            }
        }
        _ => {}
    }
    (COL_ENC_PLAIN, raw.to_vec())
}

fn decode_pax_v2_col(buf: &[u8], m: &PaxColMeta, n: usize) -> Option<B> {
    if m.kind == PaxColKind::AllNull {
        return Some(B::new());
    }
    let stored = buf.get(m.offset..m.offset + m.len)?;
    let light = decompress_col_stream(m.codec, stored, m.plain_len)?;
    let bm_len = if m.has_nulls { n.div_ceil(8) } else { 0 };
    if light.len() < bm_len {
        return None;
    }
    let bm = &light[..bm_len];
    let body = &light[bm_len..];
    match m.enc {
        COL_ENC_PLAIN => {
            // Validate bounds of plain column stream before caching.
            if let Some(w) = m.kind.fixed_width() {
                if body.len() != n.checked_mul(w)? {
                    return None;
                }
            } else if matches!(m.kind, PaxColKind::Str | PaxColKind::Bytes | PaxColKind::Generic) {
                let off_bytes = (n + 1).checked_mul(4)?;
                if body.len() < off_bytes {
                    return None;
                }
                let payload_len = body.len() - off_bytes;
                let mut prev = 0u32;
                for ri in 0..=n {
                    let cur = u32_le(body, ri * 4);
                    if cur < prev || cur as usize > payload_len {
                        return None;
                    }
                    prev = cur;
                }
                if prev as usize != payload_len {
                    return None;
                }
            }
            Some(B::from(light))
        }
        COL_ENC_BOOL_BITS => {
            let need_bits = n.div_ceil(8);
            if m.kind != PaxColKind::Bool || body.len() != need_bits {
                return None;
            }
            let mut out = Vec::with_capacity(bm_len + n);
            out.extend_from_slice(bm);
            for i in 0..n {
                out.push(u8::from((body[i >> 3] & (1u8 << (i & 7))) != 0));
            }
            Some(B::from(out))
        }
        COL_ENC_RLE => {
            let w = m.kind.fixed_width()?;
            if body.len() < 4 {
                return None;
            }
            let runs = u32_le(body, 0) as usize;
            let mut pos = 4usize;
            let mut out = Vec::with_capacity(bm_len + n * w);
            out.extend_from_slice(bm);
            let mut filled = 0usize;
            for _ in 0..runs {
                let rlen = get_varu32(body, &mut pos).ok()? as usize;
                let val = body.get(pos..pos + w)?;
                pos += w;
                if filled.checked_add(rlen)? > n {
                    return None;
                }
                for _ in 0..rlen {
                    out.extend_from_slice(val);
                }
                filled += rlen;
            }
            if filled != n || pos != body.len() {
                return None;
            }
            Some(B::from(out))
        }
        COL_ENC_DELTA => {
            let w = m.kind.fixed_width()?;
            if w != 4 && w != 8 || body.len() < w {
                return None;
            }
            let mut out = Vec::with_capacity(bm_len + n * w);
            out.extend_from_slice(bm);
            let mut pos = w;
            if w == 4 {
                let mut cur = i32::from_le_bytes(body[0..4].try_into().unwrap()) as i64;
                out.extend_from_slice(&body[0..4]);
                for _ in 1..n {
                    let d = zigzag_dec(get_varu64(body, &mut pos)?);
                    cur = cur.wrapping_add(d);
                    out.extend_from_slice(&(cur as i32).to_le_bytes());
                }
            } else {
                let mut cur = i64::from_le_bytes(body[0..8].try_into().unwrap());
                out.extend_from_slice(&body[0..8]);
                for _ in 1..n {
                    let d = zigzag_dec(get_varu64(body, &mut pos)?);
                    cur = cur.wrapping_add(d);
                    out.extend_from_slice(&cur.to_le_bytes());
                }
            }
            if pos != body.len() {
                return None;
            }
            Some(B::from(out))
        }
        COL_ENC_DICT => {
            if m.kind != PaxColKind::Str || body.len() < 2 {
                return None;
            }
            let dict_len = u16::from_le_bytes([body[0], body[1]]) as usize;
            let dict_offs_end = 2usize.checked_add((dict_len + 1).checked_mul(4)?)?;
            if body.len() < dict_offs_end + n {
                return None;
            }
            let codes_start = body.len() - n;
            let dict_offs = &body[2..dict_offs_end];
            let dict_payload = &body[dict_offs_end..codes_start];
            let codes = &body[codes_start..];
            let mut prev = 0u32;
            for i in 0..=dict_len {
                let cur = u32_le(dict_offs, i * 4);
                if cur < prev || cur as usize > dict_payload.len() {
                    return None;
                }
                prev = cur;
            }
            if prev as usize != dict_payload.len() {
                return None;
            }
            let mut total_payload = 0usize;
            for &c in codes {
                let ci = c as usize;
                if ci >= dict_len {
                    return None;
                }
                let s = u32_le(dict_offs, ci * 4) as usize;
                let e = u32_le(dict_offs, (ci + 1) * 4) as usize;
                total_payload += e - s;
            }
            let mut out = Vec::with_capacity(bm_len + (n + 1) * 4 + total_payload);
            out.extend_from_slice(bm);
            let off_start = out.len();
            out.resize(off_start + (n + 1) * 4, 0);
            let mut cur_off = 0u32;
            for (i, &c) in codes.iter().enumerate() {
                let ci = c as usize;
                let s = u32_le(dict_offs, ci * 4) as usize;
                let e = u32_le(dict_offs, (ci + 1) * 4) as usize;
                out[off_start + i * 4..off_start + (i + 1) * 4].copy_from_slice(&cur_off.to_le_bytes());
                out.extend_from_slice(&dict_payload[s..e]);
                cur_off = cur_off.checked_add((e - s) as u32)?;
            }
            out[off_start + n * 4..off_start + (n + 1) * 4].copy_from_slice(&cur_off.to_le_bytes());
            Some(B::from(out))
        }
        _ => None,
    }
}

/// Encode entries into a complete framed SST v4/v4.1 data block (`[codec | compressed | crc32]`).
pub fn encode_data_block(
    entries: &[(B, Ev)],
    approx_bytes: usize,
    compression: SstCompression,
    pax_enabled: bool,
) -> Vec<u8> {
    if pax_enabled
        && let Some(pax_v2) = try_encode_pax_plain(entries, approx_bytes, compression)
    {
        // PAX_V2 compresses keys & each column independently; wrap in CODEC_RAW + IEEE CRC32
        // so L1 holds compressed column streams and only decompresses projected columns on demand!
        return compress_framed(&pax_v2, SstCompression::None);
    }
    let plain = encode_kv_plain(entries, approx_bytes);
    compress_framed(&plain, compression)
}

// ---------------------------------------------------------------------------
// Zero-Copy DecodedBlock + KvBlock + PaxBlock
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct KvBlock {
    buf: B,
    count: usize,
    restart_interval: usize,
    restart_count: usize,
    restarts_offset: usize,
}

#[derive(Debug, Clone)]
pub struct PaxBlock {
    buf: B,
    /// Uncompressed key section + optional MVCC metadata (for PAX v1 this shares `buf`;
    /// for PAX v2 this holds the independently decompressed key/MVCC buffer while untouched
    /// column streams stay compressed in `buf`).
    key_buf: B,
    row_mode: u8,
    count: usize,
    col_count: usize,
    key_sec_start: usize,
    key_restart_interval: usize,
    key_restart_count: usize,
    key_restarts_offset: usize,
    mvcc_meta_start: usize,
    cols: Box<[PaxColMeta]>,
    col_cache: Option<Arc<[std::sync::OnceLock<Option<B>>]>>,
}

#[derive(Debug, Clone)]
enum DecodedBlockKind {
    Empty,
    Kv(KvBlock),
    Pax(PaxBlock),
}

/// Zero-copy decoded SST v4 data block residing in L1 cache.
/// Holds a single flat `Bytes` buffer with zero per-entry heap allocations.
#[derive(Debug, Clone)]
pub struct DecodedBlock {
    inner: DecodedBlockKind,
    pub approx_bytes: usize,
}

impl DecodedBlock {
    pub fn empty(approx_bytes: usize) -> Self {
        Self {
            inner: DecodedBlockKind::Empty,
            approx_bytes,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match &self.inner {
            DecodedBlockKind::Empty => 0,
            DecodedBlockKind::Kv(kv) => kv.count,
            DecodedBlockKind::Pax(pax) => pax.count,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn is_pax(&self) -> bool {
        matches!(self.inner, DecodedBlockKind::Pax(_))
    }

    #[inline]
    pub fn as_pax(&self) -> Option<&PaxBlock> {
        match &self.inner {
            DecodedBlockKind::Pax(p) => Some(p),
            _ => None,
        }
    }

    /// O(log R) zero-copy point lookup for the newest version of `uk` with `ts <= read_ts`.
    pub fn lookup_latest(&self, uk: &[u8], read_ts: Lsn) -> R<Option<(Lsn, Ev)>> {
        match &self.inner {
            DecodedBlockKind::Empty => Ok(None),
            DecodedBlockKind::Kv(kv) => kv.lookup_latest(uk, read_ts),
            DecodedBlockKind::Pax(pax) => pax.lookup_latest(uk, read_ts),
        }
    }

    /// Materialize all entries as `(internal_key, Ev)` (used by reverse scan & tests).
    pub fn decode_all_entries(&self) -> R<Vec<(B, Ev)>> {
        let n = self.len();
        let mut out = Vec::with_capacity(n);
        let mut cur = BlockCursor::new_raw(self);
        while cur.advance()? {
            out.push((B::copy_from_slice(cur.key()), cur.value_ev()));
        }
        Ok(out)
    }

    /// Return the last internal key in this block (for fast range/seek bounds checks).
    pub fn last_key(&self) -> R<Option<Vec<u8>>> {
        match &self.inner {
            DecodedBlockKind::Empty => Ok(None),
            DecodedBlockKind::Kv(kv) => kv.last_key(),
            DecodedBlockKind::Pax(pax) => pax.last_key(),
        }
    }
}

impl KvBlock {
    #[inline]
    fn restart_offset(&self, r: usize) -> usize {
        u32_le(&self.buf, self.restarts_offset + r * 4) as usize
    }

    /// Read the full (unshared) key at restart index `r` with zero allocation.
    #[inline]
    fn restart_key(&self, r: usize) -> R<&[u8]> {
        let mut pos = self.restart_offset(r);
        let shared = get_varu32(&self.buf, &mut pos)? as usize;
        debug_assert_eq!(shared, 0);
        let unshared = get_varu32(&self.buf, &mut pos)? as usize;
        let _val_packed = get_varu32(&self.buf, &mut pos)?;
        Ok(&self.buf[pos..pos + unshared])
    }

    /// Binary search restart points for the last restart group whose first key is `< (uk, ts)`.
    fn find_restart_group(&self, uk: &[u8], ts: Lsn) -> R<usize> {
        let mut lo = 0usize;
        let mut hi = self.restart_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let k = self.restart_key(mid)?;
            if cmp_ik(k, uk, ts).is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo.saturating_sub(1))
    }

    fn lookup_latest(&self, uk: &[u8], read_ts: Lsn) -> R<Option<(Lsn, Ev)>> {
        if self.count == 0 {
            return Ok(None);
        }
        let start_r = self.find_restart_group(uk, read_ts)?;
        let mut pos = self.restart_offset(start_r);
        let mut idx = start_r * self.restart_interval;
        let mut key_buf = Vec::with_capacity(64);
        while idx < self.count && pos < self.restarts_offset {
            let shared = get_varu32(&self.buf, &mut pos)? as usize;
            let unshared = get_varu32(&self.buf, &mut pos)? as usize;
            let val_packed = get_varu32(&self.buf, &mut pos)? as usize;
            let is_put = (val_packed & 1) != 0;
            let vlen = val_packed >> 1;
            key_buf.truncate(shared);
            key_buf.extend_from_slice(&self.buf[pos..pos + unshared]);
            pos += unshared;
            let vstart = pos;
            pos += vlen;
            idx += 1;

            let ord = cmp_ik(&key_buf, uk, read_ts);
            if ord.is_lt() {
                continue;
            }
            let (ek, kts) = decode_mvcc_key(&key_buf)?;
            if ek == uk && kts <= read_ts {
                let ev = if is_put {
                    Ev::Put(self.buf.slice(vstart..vstart + vlen))
                } else {
                    Ev::Delete
                };
                return Ok(Some((kts, ev)));
            }
            return Ok(None);
        }
        Ok(None)
    }

    fn last_key(&self) -> R<Option<Vec<u8>>> {
        if self.count == 0 {
            return Ok(None);
        }
        let last_r = self.restart_count - 1;
        let mut pos = self.restart_offset(last_r);
        let mut key_buf = Vec::with_capacity(64);
        let mut idx = last_r * self.restart_interval;
        while idx < self.count && pos < self.restarts_offset {
            let shared = get_varu32(&self.buf, &mut pos)? as usize;
            let unshared = get_varu32(&self.buf, &mut pos)? as usize;
            let val_packed = get_varu32(&self.buf, &mut pos)? as usize;
            let vlen = val_packed >> 1;
            key_buf.truncate(shared);
            key_buf.extend_from_slice(&self.buf[pos..pos + unshared]);
            pos += unshared + vlen;
            idx += 1;
        }
        Ok(Some(key_buf))
    }
}

impl PaxBlock {
    #[inline]
    pub fn row_mode(&self) -> u8 {
        self.row_mode
    }

    #[inline]
    pub fn row_count(&self) -> usize {
        self.count
    }

    #[inline]
    pub fn col_count(&self) -> usize {
        self.col_count
    }

    #[inline]
    pub fn col_meta(&self, ci: usize) -> Option<&PaxColMeta> {
        self.cols.get(ci)
    }

    #[inline]
    pub fn col_bytes(&self, ci: usize) -> Option<&[u8]> {
        let m = self.cols.get(ci)?;
        if let Some(cache) = &self.col_cache {
            let decoded = cache[ci].get_or_init(|| decode_pax_v2_col(&self.buf, m, self.count));
            return decoded.as_deref();
        }
        Some(&self.buf[m.offset..m.offset + m.len])
    }

    /// Check whether row `ri` is non-null in column `ci`.
    #[inline]
    pub fn is_valid(&self, ci: usize, ri: usize) -> bool {
        let m = &self.cols[ci];
        if m.kind == PaxColKind::AllNull {
            return false;
        }
        if !m.has_nulls {
            return true;
        }
        let Some(data) = self.col_bytes(ci) else {
            return false;
        };
        let bm = &data[..self.count.div_ceil(8)];
        (bm[ri >> 3] & (1u8 << (ri & 7))) != 0
    }

    /// Direct typed fixed-width column slice `(optional_null_bitmap, contiguous_values_bytes)`.
    #[inline]
    pub fn fixed_col_raw(&self, ci: usize) -> Option<(PaxColKind, Option<&[u8]>, &[u8])> {
        let m = self.cols.get(ci)?;
        let _w = m.kind.fixed_width()?;
        let data = self.col_bytes(ci)?;
        if m.has_nulls {
            let bm_len = self.count.div_ceil(8);
            Some((m.kind, Some(&data[..bm_len]), &data[bm_len..]))
        } else {
            Some((m.kind, None, data))
        }
    }

    /// Direct variable-length string/bytes column slice `(kind, optional_null_bitmap, offsets_u32_le, payload)`.
    #[inline]
    pub fn var_col_raw(&self, ci: usize) -> Option<(PaxColKind, Option<&[u8]>, &[u8], &[u8])> {
        let m = self.cols.get(ci)?;
        if !matches!(m.kind, PaxColKind::Str | PaxColKind::Bytes) {
            return None;
        }
        let data = self.col_bytes(ci)?;
        let bm_len = if m.has_nulls { self.count.div_ceil(8) } else { 0 };
        let off_bytes = (self.count + 1) * 4;
        let bm = if m.has_nulls {
            Some(&data[..bm_len])
        } else {
            None
        };
        Some((
            m.kind,
            bm,
            &data[bm_len..bm_len + off_bytes],
            &data[bm_len + off_bytes..],
        ))
    }

    /// Read a variable-length string/bytes cell at row `ri` with zero copy.
    #[inline]
    pub fn var_cell_at(&self, ci: usize, ri: usize) -> Option<&[u8]> {
        let (_, bm, offs, payload) = self.var_col_raw(ci)?;
        if let Some(bm) = bm
            && (bm[ri >> 3] & (1u8 << (ri & 7))) == 0
        {
            return None;
        }
        let s = u32_le(offs, ri * 4) as usize;
        let e = u32_le(offs, (ri + 1) * 4) as usize;
        Some(&payload[s..e])
    }

    /// Read a generic cell's raw tagged bytes at row `ri` with zero copy.
    #[inline]
    pub fn generic_cell_at(&self, ci: usize, ri: usize) -> Option<&[u8]> {
        let m = self.cols.get(ci)?;
        if m.kind != PaxColKind::Generic {
            return None;
        }
        let stream = self.col_bytes(ci)?;
        let off_bytes = (self.count + 1) * 4;
        let offs = &stream[..off_bytes];
        let payload = &stream[off_bytes..];
        let s = u32_le(offs, ri * 4) as usize;
        let e = u32_le(offs, (ri + 1) * 4) as usize;
        Some(&payload[s..e])
    }

    /// Append ONLY the raw SQL row bytes (`[col_count | cells...]`) for row index `ri` into `out`.
    pub fn append_raw_row_into(&self, ri: usize, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.col_count as u16).to_le_bytes());
        let bm_len = self.count.div_ceil(8);
        let off_bytes = (self.count + 1) * 4;
        for (ci, m) in self.cols.iter().enumerate() {
            if m.kind == PaxColKind::AllNull {
                out.push(cell_tags::NULL);
                continue;
            }
            let Some(stream) = self.col_bytes(ci) else {
                out.push(cell_tags::NULL);
                continue;
            };
            if m.has_nulls && (stream[ri >> 3] & (1u8 << (ri & 7))) == 0 {
                out.push(cell_tags::NULL);
                continue;
            }
            let base = if m.has_nulls { bm_len } else { 0 };
            match m.kind {
                PaxColKind::AllNull => unreachable!(),
                PaxColKind::I64 => {
                    out.push(cell_tags::INT64);
                    let p = base + ri * 8;
                    out.extend_from_slice(&stream[p..p + 8]);
                }
                PaxColKind::Date => {
                    out.push(cell_tags::DATE);
                    let p = base + ri * 4;
                    out.extend_from_slice(&stream[p..p + 4]);
                }
                PaxColKind::Timestamp => {
                    out.push(cell_tags::TIMESTAMP);
                    let p = base + ri * 8;
                    out.extend_from_slice(&stream[p..p + 8]);
                }
                PaxColKind::Decimal16 => {
                    out.push(cell_tags::DECIMAL);
                    let p = base + ri * 16;
                    out.extend_from_slice(&stream[p..p + 16]);
                }
                PaxColKind::Bool => {
                    out.push(cell_tags::BOOL);
                    out.push(stream[base + ri]);
                }
                PaxColKind::F64 => {
                    out.push(cell_tags::FLOAT64);
                    let p = base + ri * 8;
                    out.extend_from_slice(&stream[p..p + 8]);
                }
                PaxColKind::U64 => {
                    out.push(cell_tags::UINT64);
                    let p = base + ri * 8;
                    out.extend_from_slice(&stream[p..p + 8]);
                }
                PaxColKind::Str => {
                    let offs = &stream[base..base + off_bytes];
                    let payload = &stream[base + off_bytes..];
                    let s = u32_le(offs, ri * 4) as usize;
                    let e = u32_le(offs, (ri + 1) * 4) as usize;
                    out.push(cell_tags::STRING);
                    out.extend_from_slice(&((e - s) as u32).to_le_bytes());
                    out.extend_from_slice(&payload[s..e]);
                }
                PaxColKind::Bytes => {
                    let offs = &stream[base..base + off_bytes];
                    let payload = &stream[base + off_bytes..];
                    let s = u32_le(offs, ri * 4) as usize;
                    let e = u32_le(offs, (ri + 1) * 4) as usize;
                    out.push(cell_tags::BYTES);
                    out.extend_from_slice(&((e - s) as u32).to_le_bytes());
                    out.extend_from_slice(&payload[s..e]);
                }
                PaxColKind::Generic => {
                    let offs = &stream[..off_bytes];
                    let payload = &stream[off_bytes..];
                    let s = u32_le(offs, ri * 4) as usize;
                    let e = u32_le(offs, (ri + 1) * 4) as usize;
                    out.extend_from_slice(&payload[s..e]);
                }
            }
        }
    }

    /// Reconstruct ONLY the SQL row bytes (`[col_count | cells...]`) into `out`.
    pub fn reconstruct_raw_row_into(&self, ri: usize, out: &mut Vec<u8>) {
        out.clear();
        self.append_raw_row_into(ri, out);
    }

    /// Reconstruct the exact bit-identical SST value bytes for row index `ri`
    /// (raw SQL row for `PAX_MODE_DIRECT_ROW`, or full `MvccWrite::PutInline` wrapper
    /// for `PAX_MODE_MVCC_INLINE_ROW`).
    pub fn reconstruct_row_into(&self, ri: usize, out: &mut Vec<u8>) {
        out.clear();
        if self.row_mode == PAX_MODE_MVCC_INLINE_ROW {
            let sts_off = self.mvcc_meta_start + ri * 8;
            out.extend_from_slice(&self.key_buf[sts_off..sts_off + 8]);
            out.extend_from_slice(&0u32.to_le_bytes());
            let rlen_pos = out.len();
            out.extend_from_slice(&0u64.to_le_bytes());
            let row_start = out.len();
            self.append_raw_row_into(ri, out);
            let rlen = (out.len() - row_start) as u64;
            out[rlen_pos..rlen_pos + 8].copy_from_slice(&rlen.to_le_bytes());
            let rb_base = self.mvcc_meta_start + self.count * 8;
            let rb = u8::from((self.key_buf[rb_base + (ri >> 3)] & (1u8 << (ri & 7))) != 0);
            out.push(rb);
        } else {
            self.append_raw_row_into(ri, out);
        }
    }

    pub fn reconstruct_row(&self, ri: usize) -> B {
        let mut out = Vec::with_capacity(self.col_count * 12 + 2);
        self.reconstruct_row_into(ri, &mut out);
        B::from(out)
    }

    #[inline]
    fn key_restart_offset(&self, r: usize) -> usize {
        self.key_sec_start + u32_le(&self.key_buf, self.key_restarts_offset + r * 4) as usize
    }

    #[inline]
    fn key_restart_slice(&self, r: usize) -> R<&[u8]> {
        let mut pos = self.key_restart_offset(r);
        let shared = get_varu32(&self.key_buf, &mut pos)? as usize;
        debug_assert_eq!(shared, 0);
        let unshared = get_varu32(&self.key_buf, &mut pos)? as usize;
        Ok(&self.key_buf[pos..pos + unshared])
    }

    fn find_key_restart_group(&self, uk: &[u8], ts: Lsn) -> R<usize> {
        let mut lo = 0usize;
        let mut hi = self.key_restart_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let k = self.key_restart_slice(mid)?;
            if cmp_ik(k, uk, ts).is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo.saturating_sub(1))
    }

    fn lookup_latest(&self, uk: &[u8], read_ts: Lsn) -> R<Option<(Lsn, Ev)>> {
        if self.count == 0 {
            return Ok(None);
        }
        let start_r = self.find_key_restart_group(uk, read_ts)?;
        let mut pos = self.key_restart_offset(start_r);
        let mut idx = start_r * self.key_restart_interval;
        let mut key_buf = Vec::with_capacity(64);
        while idx < self.count && pos < self.key_restarts_offset {
            let shared = get_varu32(&self.key_buf, &mut pos)? as usize;
            let unshared = get_varu32(&self.key_buf, &mut pos)? as usize;
            key_buf.truncate(shared);
            key_buf.extend_from_slice(&self.key_buf[pos..pos + unshared]);
            pos += unshared;
            let ri = idx;
            idx += 1;

            let ord = cmp_ik(&key_buf, uk, read_ts);
            if ord.is_lt() {
                continue;
            }
            let (ek, kts) = decode_mvcc_key(&key_buf)?;
            if ek == uk && kts <= read_ts {
                return Ok(Some((kts, Ev::Put(self.reconstruct_row(ri)))));
            }
            return Ok(None);
        }
        Ok(None)
    }

    fn last_key(&self) -> R<Option<Vec<u8>>> {
        if self.count == 0 {
            return Ok(None);
        }
        let last_r = self.key_restart_count - 1;
        let mut pos = self.key_restart_offset(last_r);
        let mut key_buf = Vec::with_capacity(64);
        let mut idx = last_r * self.key_restart_interval;
        while idx < self.count && pos < self.key_restarts_offset {
            let shared = get_varu32(&self.key_buf, &mut pos)? as usize;
            let unshared = get_varu32(&self.key_buf, &mut pos)? as usize;
            key_buf.truncate(shared);
            key_buf.extend_from_slice(&self.key_buf[pos..pos + unshared]);
            pos += unshared;
            idx += 1;
        }
        Ok(Some(key_buf))
    }

    /// Decode the physical user key (without the 8-byte MVCC timestamp suffix) for row `target_ri`
    /// using Section 1's prefix-compressed restart points (`O(restart_interval)` <= 16 steps).
    pub fn user_key_at(&self, target_ri: usize) -> R<Vec<u8>> {
        if target_ri >= self.count {
            return Err(cor("pax row index out of range"));
        }
        let r = target_ri / self.key_restart_interval;
        let mut pos = self.key_restart_offset(r);
        let mut idx = r * self.key_restart_interval;
        let mut key_buf = Vec::with_capacity(64);
        while idx <= target_ri && pos < self.key_restarts_offset {
            let shared = get_varu32(&self.key_buf, &mut pos)? as usize;
            let unshared = get_varu32(&self.key_buf, &mut pos)? as usize;
            key_buf.truncate(shared);
            key_buf.extend_from_slice(&self.key_buf[pos..pos + unshared]);
            pos += unshared;
            idx += 1;
        }
        let (ek, _) = decode_mvcc_key(&key_buf)?;
        Ok(ek.to_vec())
    }

    /// Walk Section 1's prefix-compressed keys to collect visible row indices in `[start_uk, end_uk)`
    /// with `kts <= ts`, deduplicating multiple MVCC versions of the same user key and skipping
    /// any keys shadowed by an upper HTAP delta overlay.
    /// Returns `true` if `end_uk` was reached (caller should stop scanning further blocks).
    #[allow(clippy::too_many_arguments)]
    pub fn collect_visible_rows(
        &self,
        start_uk: Option<&[u8]>,
        end_uk: &[u8],
        ts: Lsn,
        last_uk: &mut Vec<u8>,
        has_last: &mut bool,
        shadowed: Option<&std::collections::HashSet<B>>,
        out_rows: &mut Vec<u32>,
    ) -> R<bool> {
        out_rows.clear();
        if self.count == 0 {
            return Ok(false);
        }
        let start_r = match start_uk {
            Some(s) => self.find_key_restart_group(s, u64::MAX)?,
            None => 0,
        };
        let mut pos = self.key_restart_offset(start_r);
        let mut idx = start_r * self.key_restart_interval;
        let mut key_buf = Vec::with_capacity(64);
        while idx < self.count && pos < self.key_restarts_offset {
            let shared = get_varu32(&self.key_buf, &mut pos)? as usize;
            let unshared = get_varu32(&self.key_buf, &mut pos)? as usize;
            key_buf.truncate(shared);
            key_buf.extend_from_slice(&self.key_buf[pos..pos + unshared]);
            pos += unshared;
            let ri = idx as u32;
            idx += 1;

            let (uk, kts) = decode_mvcc_key(&key_buf)?;
            if let Some(s) = start_uk
                && uk < s
            {
                continue;
            }
            if uk >= end_uk {
                return Ok(true);
            }
            if kts > ts || (*has_last && uk == last_uk.as_slice()) {
                continue;
            }
            last_uk.clear();
            last_uk.extend_from_slice(uk);
            *has_last = true;
            if shadowed.is_some_and(|sh| sh.contains(uk)) {
                continue;
            }
            out_rows.push(ri);
        }
        Ok(false)
    }

    /// Walk Section 1's prefix-compressed keys on a `PAX_MODE_MVCC_INLINE_ROW` block to collect
    /// Percolator-visible row indices at `(snap_ts, read_ts)` with cross-block deduplication
    /// and optional HTAP delta-overlay shadowing.
    /// Returns `(hit_end, skipped_count)`.
    #[allow(clippy::too_many_arguments)]
    pub fn collect_mvcc_visible_rows(
        &self,
        start_uk: Option<&[u8]>,
        end_uk: &[u8],
        snap_ts: Lsn,
        read_ts: u64,
        last_uk: &mut Vec<u8>,
        has_last_uk: &mut bool,
        last_lk: &mut Vec<u8>,
        lk_done: &mut bool,
        shadowed: Option<&std::collections::HashSet<B>>,
        out_rows: &mut Vec<u32>,
        max_future_cts: &mut Option<u64>,
    ) -> R<(bool, u64)> {
        out_rows.clear();
        if self.count == 0 {
            return Ok((false, 0));
        }
        let start_r = match start_uk {
            Some(s) => self.find_key_restart_group(s, u64::MAX)?,
            None => 0,
        };
        let mut pos = self.key_restart_offset(start_r);
        let mut idx = start_r * self.key_restart_interval;
        let mut key_buf = Vec::with_capacity(64);
        let mut skipped = 0u64;
        while idx < self.count && pos < self.key_restarts_offset {
            let shared = get_varu32(&self.key_buf, &mut pos)? as usize;
            let unshared = get_varu32(&self.key_buf, &mut pos)? as usize;
            key_buf.truncate(shared);
            key_buf.extend_from_slice(&self.key_buf[pos..pos + unshared]);
            pos += unshared;
            let ri = idx as u32;
            idx += 1;

            let (uk, kts) = decode_mvcc_key(&key_buf)?;
            if let Some(s) = start_uk
                && uk < s
            {
                continue;
            }
            if uk >= end_uk {
                return Ok((true, skipped));
            }
            if kts > snap_ts || (*has_last_uk && uk == last_uk.as_slice()) {
                continue;
            }
            last_uk.clear();
            last_uk.extend_from_slice(uk);
            *has_last_uk = true;

            let (lk_pfx, cts) = wk_parts(uk).ok_or_else(|| cor("sst4 pax invalid mvcc write key"))?;
            if last_lk.as_slice() != lk_pfx {
                last_lk.clear();
                last_lk.extend_from_slice(lk_pfx);
                *lk_done = false;
            }
            if *lk_done {
                skipped += 1;
                continue;
            }
            if cts > read_ts {
                *max_future_cts = Some(max_future_cts.map_or(cts, |p| p.max(cts)));
                skipped += 1;
                continue;
            }
            *lk_done = true;
            if shadowed.is_some_and(|sh| sh.contains(lk_pfx)) {
                skipped += 1;
                continue;
            }
            out_rows.push(ri);
        }
        Ok((false, skipped))
    }
}

// ---------------------------------------------------------------------------
// Zero-Copy Sequential Block Cursor
// ---------------------------------------------------------------------------

/// Stateful forward cursor over a `DecodedBlock` reusing a single `key_buf` across all entries.
pub struct BlockCursor<'a> {
    blk: &'a DecodedBlock,
    pos: usize,
    next_idx: usize,
    cur_idx: usize,
    valid: bool,
    key_buf: Vec<u8>,
    val_is_put: bool,
    val_range: (usize, usize),
    cached_ev: Option<Ev>,
}

impl<'a> BlockCursor<'a> {
    pub fn new_raw(blk: &'a DecodedBlock) -> Self {
        let start_pos = match &blk.inner {
            DecodedBlockKind::Empty => 0,
            DecodedBlockKind::Kv(_) => 11,
            DecodedBlockKind::Pax(p) => p.key_sec_start + 6,
        };
        Self {
            blk,
            pos: start_pos,
            next_idx: 0,
            cur_idx: 0,
            valid: false,
            key_buf: Vec::with_capacity(64),
            val_is_put: false,
            val_range: (0, 0),
            cached_ev: None,
        }
    }

    #[inline]
    pub fn is_valid(&self) -> bool {
        self.valid
    }

    #[inline]
    pub fn key(&self) -> &[u8] {
        &self.key_buf
    }

    #[inline]
    pub fn row_idx(&self) -> usize {
        self.cur_idx
    }

    #[inline]
    pub fn value_ev(&self) -> Ev {
        match &self.blk.inner {
            DecodedBlockKind::Empty => Ev::Delete,
            DecodedBlockKind::Kv(kv) => {
                if self.val_is_put {
                    Ev::Put(kv.buf.slice(self.val_range.0..self.val_range.1))
                } else {
                    Ev::Delete
                }
            }
            DecodedBlockKind::Pax(pax) => Ev::Put(pax.reconstruct_row(self.cur_idx)),
        }
    }

    /// Borrow the current value as `&Ev` (caches reconstructed row only for PAX when accessed via peek).
    #[inline]
    pub fn ensure_cached_ev(&mut self) -> &Ev {
        if self.cached_ev.is_none() {
            self.cached_ev = Some(self.value_ev());
        }
        self.cached_ev.as_ref().unwrap()
    }

    #[inline]
    pub fn peek_cached(&self) -> Option<(&[u8], &Ev)> {
        if !self.valid {
            return None;
        }
        Some((self.key_buf.as_slice(), self.cached_ev.as_ref()?))
    }

    /// Seek to the first entry with internal key `>= (target_uk, target_ts)`.
    pub fn seek_ge(&mut self, target_uk: &[u8], target_ts: Lsn) -> R<bool> {
        self.cached_ev = None;
        match &self.blk.inner {
            DecodedBlockKind::Empty => {
                self.valid = false;
                Ok(false)
            }
            DecodedBlockKind::Kv(kv) => {
                if kv.count == 0 {
                    self.valid = false;
                    return Ok(false);
                }
                let r = kv.find_restart_group(target_uk, target_ts)?;
                self.pos = kv.restart_offset(r);
                self.next_idx = r * kv.restart_interval;
                self.key_buf.clear();
                while self.advance()? {
                    if !cmp_ik(&self.key_buf, target_uk, target_ts).is_lt() {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            DecodedBlockKind::Pax(pax) => {
                if pax.count == 0 {
                    self.valid = false;
                    return Ok(false);
                }
                let r = pax.find_key_restart_group(target_uk, target_ts)?;
                self.pos = pax.key_restart_offset(r);
                self.next_idx = r * pax.key_restart_interval;
                self.key_buf.clear();
                while self.advance()? {
                    if !cmp_ik(&self.key_buf, target_uk, target_ts).is_lt() {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        }
    }

    /// Advance to the next entry in the block.
    #[inline]
    pub fn advance(&mut self) -> R<bool> {
        self.cached_ev = None;
        match &self.blk.inner {
            DecodedBlockKind::Empty => {
                self.valid = false;
                Ok(false)
            }
            DecodedBlockKind::Kv(kv) => {
                if self.next_idx >= kv.count || self.pos >= kv.restarts_offset {
                    self.valid = false;
                    return Ok(false);
                }
                let shared = get_varu32(&kv.buf, &mut self.pos)? as usize;
                let unshared = get_varu32(&kv.buf, &mut self.pos)? as usize;
                let val_packed = get_varu32(&kv.buf, &mut self.pos)? as usize;
                let is_put = (val_packed & 1) != 0;
                let vlen = val_packed >> 1;
                self.key_buf.truncate(shared);
                self.key_buf
                    .extend_from_slice(&kv.buf[self.pos..self.pos + unshared]);
                self.pos += unshared;
                self.val_is_put = is_put;
                self.val_range = (self.pos, self.pos + vlen);
                self.pos += vlen;
                self.cur_idx = self.next_idx;
                self.next_idx += 1;
                self.valid = true;
                Ok(true)
            }
            DecodedBlockKind::Pax(pax) => {
                if self.next_idx >= pax.count || self.pos >= pax.key_restarts_offset {
                    self.valid = false;
                    return Ok(false);
                }
                let shared = get_varu32(&pax.key_buf, &mut self.pos)? as usize;
                let unshared = get_varu32(&pax.key_buf, &mut self.pos)? as usize;
                self.key_buf.truncate(shared);
                self.key_buf
                    .extend_from_slice(&pax.key_buf[self.pos..self.pos + unshared]);
                self.pos += unshared;
                self.val_is_put = true;
                self.cur_idx = self.next_idx;
                self.next_idx += 1;
                self.valid = true;
                Ok(true)
            }
        }
    }
}

/// Owned cursor state stored inside `SstCursor` without self-referential lifetimes.
/// Uses strictly lazy value materialization (`val_materialized`) so `seek_ge`, `load_next`,
/// and skipped MVCC versions NEVER reconstruct PAX rows unnecessarily.
pub(crate) struct OwnedBlockCursor {
    pub(crate) blk: Arc<DecodedBlock>,
    pos: usize,
    next_idx: usize,
    cur_idx: usize,
    valid: bool,
    val_materialized: bool,
    pub(crate) key_buf: Vec<u8>,
    val_is_put: bool,
    val_range: (usize, usize),
    cur_ev: Ev,
}

impl OwnedBlockCursor {
    pub(crate) fn new(blk: Arc<DecodedBlock>) -> Self {
        let start_pos = match &blk.inner {
            DecodedBlockKind::Empty => 0,
            DecodedBlockKind::Kv(_) => 11,
            DecodedBlockKind::Pax(p) => p.key_sec_start + 6,
        };
        Self {
            blk,
            pos: start_pos,
            next_idx: 0,
            cur_idx: 0,
            valid: false,
            val_materialized: false,
            key_buf: Vec::with_capacity(64),
            val_is_put: false,
            val_range: (0, 0),
            cur_ev: Ev::Delete,
        }
    }

    #[inline]
    pub(crate) fn is_valid(&self) -> bool {
        self.valid
    }

    #[inline]
    pub(crate) fn peek(&self) -> Option<(&[u8], &Ev)> {
        debug_assert!(!self.valid || self.val_materialized);
        self.valid.then_some((self.key_buf.as_slice(), &self.cur_ev))
    }

    #[inline]
    pub(crate) fn current_owned(&self) -> (B, Ev) {
        debug_assert!(self.val_materialized);
        (B::copy_from_slice(&self.key_buf), self.cur_ev.clone())
    }

    pub(crate) fn seek_ge(&mut self, target_uk: &[u8], target_ts: Lsn) -> R<bool> {
        self.val_materialized = false;
        match &self.blk.inner {
            DecodedBlockKind::Empty => {
                self.valid = false;
                Ok(false)
            }
            DecodedBlockKind::Kv(kv) => {
                if kv.count == 0 {
                    self.valid = false;
                    return Ok(false);
                }
                let r = kv.find_restart_group(target_uk, target_ts)?;
                self.pos = kv.restart_offset(r);
                self.next_idx = r * kv.restart_interval;
                self.key_buf.clear();
                while self.advance_key_only()? {
                    if !cmp_ik(&self.key_buf, target_uk, target_ts).is_lt() {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            DecodedBlockKind::Pax(pax) => {
                if pax.count == 0 {
                    self.valid = false;
                    return Ok(false);
                }
                let r = pax.find_key_restart_group(target_uk, target_ts)?;
                self.pos = pax.key_restart_offset(r);
                self.next_idx = r * pax.key_restart_interval;
                self.key_buf.clear();
                while self.advance_key_only()? {
                    if !cmp_ik(&self.key_buf, target_uk, target_ts).is_lt() {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        }
    }

    /// Advance to the next entry lazily (key-only; value is materialized once on demand).
    #[inline]
    pub(crate) fn advance(&mut self) -> R<bool> {
        self.advance_key_only()
    }

    /// Advance key-only without materializing value bytes (fast skip over invisible MVCC versions).
    #[inline]
    pub(crate) fn advance_visible_in_mem(
        &mut self,
        ts: Lsn,
        skip: Option<&[u8]>,
        end_bound: Option<&[u8]>,
        step: bool,
    ) -> R<AdvanceState> {
        if step {
            if !self.advance_key_only()? {
                return Ok(AdvanceState::Exhausted);
            }
        } else if !self.valid {
            return Ok(AdvanceState::Exhausted);
        }
        loop {
            let (uk, kts) = decode_mvcc_key(&self.key_buf)?;
            if end_bound.is_some_and(|e| uk >= e) {
                self.valid = false;
                return Ok(AdvanceState::PastEnd);
            }
            if kts <= ts && skip != Some(uk) {
                self.materialize_current_val();
                return Ok(AdvanceState::Ready);
            }
            if !self.advance_key_only()? {
                return Ok(AdvanceState::Exhausted);
            }
        }
    }

    #[inline]
    fn advance_key_only(&mut self) -> R<bool> {
        self.val_materialized = false;
        match &self.blk.inner {
            DecodedBlockKind::Empty => {
                self.valid = false;
                Ok(false)
            }
            DecodedBlockKind::Kv(kv) => {
                if self.next_idx >= kv.count || self.pos >= kv.restarts_offset {
                    self.valid = false;
                    return Ok(false);
                }
                let shared = get_varu32(&kv.buf, &mut self.pos)? as usize;
                let unshared = get_varu32(&kv.buf, &mut self.pos)? as usize;
                let val_packed = get_varu32(&kv.buf, &mut self.pos)? as usize;
                let is_put = (val_packed & 1) != 0;
                let vlen = val_packed >> 1;
                self.key_buf.truncate(shared);
                self.key_buf
                    .extend_from_slice(&kv.buf[self.pos..self.pos + unshared]);
                self.pos += unshared;
                self.val_is_put = is_put;
                self.val_range = (self.pos, self.pos + vlen);
                self.pos += vlen;
                self.cur_idx = self.next_idx;
                self.next_idx += 1;
                self.valid = true;
                Ok(true)
            }
            DecodedBlockKind::Pax(pax) => {
                if self.next_idx >= pax.count || self.pos >= pax.key_restarts_offset {
                    self.valid = false;
                    return Ok(false);
                }
                let shared = get_varu32(&pax.key_buf, &mut self.pos)? as usize;
                let unshared = get_varu32(&pax.key_buf, &mut self.pos)? as usize;
                self.key_buf.truncate(shared);
                self.key_buf
                    .extend_from_slice(&pax.key_buf[self.pos..self.pos + unshared]);
                self.pos += unshared;
                self.val_is_put = true;
                self.cur_idx = self.next_idx;
                self.next_idx += 1;
                self.valid = true;
                Ok(true)
            }
        }
    }

    #[inline]
    fn materialize_current_val(&mut self) {
        if self.val_materialized {
            return;
        }
        self.cur_ev = match &self.blk.inner {
            DecodedBlockKind::Empty => Ev::Delete,
            DecodedBlockKind::Kv(kv) => {
                if self.val_is_put {
                    Ev::Put(kv.buf.slice(self.val_range.0..self.val_range.1))
                } else {
                    Ev::Delete
                }
            }
            DecodedBlockKind::Pax(pax) => Ev::Put(pax.reconstruct_row(self.cur_idx)),
        };
        self.val_materialized = true;
    }

    /// Check if `target` could lie within the remaining entries of this block.
    pub(crate) fn last_key_ge(&self, target: &[u8]) -> R<bool> {
        Ok(self
            .blk
            .last_key()?
            .is_some_and(|lk| !cmp_ik(&lk, target, u64::MAX).is_lt()))
    }
}

pub(crate) enum AdvanceState {
    Ready,
    Exhausted,
    PastEnd,
}

#[derive(Clone, Copy)]
enum RevValRef {
    Kv { is_put: bool, start: usize, end: usize },
    Pax { ri: usize },
}

/// Wave 5C.4: Lazy reverse block cursor decoding at most ONE restart group (`<= 16` entries)
/// at a time and reconstructing PAX row bytes ONLY for the exact visible row emitted!
pub(crate) struct OwnedBlockRevCursor {
    blk: Arc<DecodedBlock>,
    cur_group: isize,
    group_keys: Vec<(Vec<u8>, RevValRef)>,
    pos: usize,
}

impl OwnedBlockRevCursor {
    pub(crate) fn new(blk: Arc<DecodedBlock>) -> Self {
        Self {
            blk,
            cur_group: -1,
            group_keys: Vec::with_capacity(DEFAULT_RESTART_INTERVAL as usize),
            pos: 0,
        }
    }

    fn restart_count(&self) -> usize {
        match &self.blk.inner {
            DecodedBlockKind::Empty => 0,
            DecodedBlockKind::Kv(kv) => kv.restart_count,
            DecodedBlockKind::Pax(pax) => pax.key_restart_count,
        }
    }

    fn load_group(&mut self, r: usize) -> R<()> {
        self.group_keys.clear();
        self.cur_group = r as isize;
        match &self.blk.inner {
            DecodedBlockKind::Empty => {}
            DecodedBlockKind::Kv(kv) => {
                let mut pos = kv.restart_offset(r);
                let end_pos = if r + 1 < kv.restart_count {
                    kv.restart_offset(r + 1)
                } else {
                    kv.restarts_offset
                };
                let mut idx = r * kv.restart_interval;
                let end_idx = ((r + 1) * kv.restart_interval).min(kv.count);
                let mut kb = Vec::with_capacity(64);
                while idx < end_idx && pos < end_pos {
                    let shared = get_varu32(&kv.buf, &mut pos)? as usize;
                    let unshared = get_varu32(&kv.buf, &mut pos)? as usize;
                    let val_packed = get_varu32(&kv.buf, &mut pos)? as usize;
                    let is_put = (val_packed & 1) != 0;
                    let vlen = val_packed >> 1;
                    kb.truncate(shared);
                    kb.extend_from_slice(&kv.buf[pos..pos + unshared]);
                    pos += unshared;
                    let vstart = pos;
                    pos += vlen;
                    self.group_keys.push((
                        kb.clone(),
                        RevValRef::Kv {
                            is_put,
                            start: vstart,
                            end: pos,
                        },
                    ));
                    idx += 1;
                }
            }
            DecodedBlockKind::Pax(pax) => {
                let mut pos = pax.key_restart_offset(r);
                let end_pos = if r + 1 < pax.key_restart_count {
                    pax.key_restart_offset(r + 1)
                } else {
                    pax.key_restarts_offset
                };
                let mut idx = r * pax.key_restart_interval;
                let end_idx = ((r + 1) * pax.key_restart_interval).min(pax.count);
                let mut kb = Vec::with_capacity(64);
                while idx < end_idx && pos < end_pos {
                    let shared = get_varu32(&pax.key_buf, &mut pos)? as usize;
                    let unshared = get_varu32(&pax.key_buf, &mut pos)? as usize;
                    kb.truncate(shared);
                    kb.extend_from_slice(&pax.key_buf[pos..pos + unshared]);
                    pos += unshared;
                    self.group_keys.push((kb.clone(), RevValRef::Pax { ri: idx }));
                    idx += 1;
                }
            }
        }
        self.pos = self.group_keys.len();
        Ok(())
    }

    fn materialize(&self, vref: RevValRef) -> Ev {
        match (&self.blk.inner, vref) {
            (DecodedBlockKind::Kv(kv), RevValRef::Kv { is_put, start, end }) => {
                if is_put {
                    Ev::Put(kv.buf.slice(start..end))
                } else {
                    Ev::Delete
                }
            }
            (DecodedBlockKind::Pax(pax), RevValRef::Pax { ri }) => Ev::Put(pax.reconstruct_row(ri)),
            _ => Ev::Delete,
        }
    }

    pub(crate) fn seek_lt(&mut self, upper_uk: &[u8]) -> R<bool> {
        let rc = self.restart_count();
        if rc == 0 {
            self.cur_group = -1;
            self.pos = 0;
            return Ok(false);
        }
        let r = match &self.blk.inner {
            DecodedBlockKind::Empty => return Ok(false),
            DecodedBlockKind::Kv(kv) => kv.find_restart_group(upper_uk, u64::MAX)?,
            DecodedBlockKind::Pax(pax) => pax.find_key_restart_group(upper_uk, u64::MAX)?,
        };
        self.load_group(r)?;
        self.pos = self
            .group_keys
            .partition_point(|(k, _)| cmp_ik(k, upper_uk, u64::MAX).is_lt());
        if self.pos == 0 {
            if r == 0 {
                self.cur_group = -1;
                return Ok(false);
            }
            self.load_group(r - 1)?;
        }
        Ok(self.pos > 0)
    }

    #[inline]
    pub(crate) fn has_prev(&self) -> bool {
        self.pos > 0 || self.cur_group > 0
    }

    fn prev_entry(&mut self) -> R<Option<(Vec<u8>, RevValRef)>> {
        if self.pos == 0 {
            if self.cur_group <= 0 {
                return Ok(None);
            }
            self.load_group((self.cur_group - 1) as usize)?;
            if self.pos == 0 {
                return Ok(None);
            }
        }
        self.pos -= 1;
        let (k, v) = &self.group_keys[self.pos];
        Ok(Some((k.clone(), *v)))
    }

    pub(crate) fn next_prev_visible(
        &mut self,
        min_uk: &[u8],
        read_ts: Lsn,
        has_prev_block: bool,
    ) -> R<RevStep> {
        loop {
            let Some((lk, lv)) = self.prev_entry()? else {
                return Ok(RevStep::Exhausted);
            };
            let (uk, lts) = decode_mvcc_key(&lk)?;
            if uk < min_uk {
                return Ok(RevStep::BelowMin);
            }
            let ukb = B::copy_from_slice(uk);
            let mut best: Option<(Lsn, RevValRef)> = if lts <= read_ts { Some((lts, lv)) } else { None };
            let mut hit_block_start = false;
            loop {
                if self.pos == 0 {
                    if self.cur_group <= 0 {
                        hit_block_start = true;
                        break;
                    }
                    self.load_group((self.cur_group - 1) as usize)?;
                    if self.pos == 0 {
                        hit_block_start = true;
                        break;
                    }
                }
                let (pk, pv) = &self.group_keys[self.pos - 1];
                let (puk, pts) = decode_mvcc_key(pk)?;
                if puk != ukb.as_ref() {
                    break;
                }
                self.pos -= 1;
                if pts <= read_ts && best.is_none_or(|(bt, _)| pts > bt) {
                    best = Some((pts, *pv));
                }
            }
            if hit_block_start && has_prev_block {
                return Ok(RevStep::NeedsCrossBlockLookup(ukb));
            }
            if let Some((ts, vref)) = best {
                return Ok(RevStep::Hit(ukb, ts, self.materialize(vref)));
            }
        }
    }
}

pub(crate) enum RevStep {
    Hit(B, Lsn, Ev),
    NeedsCrossBlockLookup(B),
    BelowMin,
    Exhausted,
}

// ---------------------------------------------------------------------------
// Strict Block Validation & Decoding
// ---------------------------------------------------------------------------

/// Decode and fully validate a framed SST v4 data block (`[codec | payload | crc32]`).
/// Zero per-entry heap allocations: validates all offsets and boundaries in-place over `&[u8]`.
pub fn decode_data_block(raw: &[u8]) -> R<DecodedBlock> {
    let buf = decompress_framed(raw, crate::wal::MAX_LZ4_DECOMPRESS_BYTES)?;
    bail_if!(buf.is_empty(), cor("empty sst4 data block"));
    match buf[0] {
        BLOCK_KIND_KV => validate_kv_block(buf),
        BLOCK_KIND_PAX => validate_pax_block(buf),
        BLOCK_KIND_PAX_V2 => validate_pax_v2_block(buf),
        other => Err(cor(format!("invalid sst4 block kind {other}"))),
    }
}

fn validate_kv_block(buf: B) -> R<DecodedBlock> {
    // Min size: 1 (kind) + 4 (count) + 2 (interval) + 4 (restart_count) + 4 (restarts_offset) = 15
    bail_if!(buf.len() < 15, cor("sst4 kv block header truncated"));
    let count = u32_le(&buf, 1) as usize;
    let restart_interval = u16::from_le_bytes([buf[5], buf[6]]) as usize;
    let restart_count = u32_le(&buf, 7) as usize;
    let restarts_offset = u32_le(&buf, buf.len() - 4) as usize;

    bail_if!(restart_interval == 0, cor("sst4 kv restart_interval == 0"));
    let expected_restarts = count.div_ceil(restart_interval);
    bail_if!(
        restart_count != expected_restarts,
        cor("sst4 kv restart count mismatch")
    );
    let restarts_bytes = restart_count
        .checked_mul(4)
        .ok_or_else(|| cor("sst4 kv restart overflow"))?;
    bail_if!(
        restarts_offset < 11
            || restarts_offset
                .checked_add(restarts_bytes)
                .and_then(|e| e.checked_add(4))
                != Some(buf.len()),
        cor("sst4 kv restarts_offset out of bounds")
    );
    // Validate entry framing and restart point offsets with zero heap allocations.
    let mut pos = 11usize;
    let mut prev_key_len = 0usize;
    for i in 0..count {
        if i % restart_interval == 0 {
            let r_idx = i / restart_interval;
            let expected_pos = u32_le(&buf, restarts_offset + r_idx * 4) as usize;
            bail_if!(expected_pos != pos, cor("sst4 kv restart offset mismatch"));
        }
        let shared = get_varu32(&buf, &mut pos)? as usize;
        let unshared = get_varu32(&buf, &mut pos)? as usize;
        let val_packed = get_varu32(&buf, &mut pos)? as usize;
        let is_put = (val_packed & 1) != 0;
        let vlen = val_packed >> 1;
        if i % restart_interval == 0 {
            bail_if!(shared != 0, cor("sst4 kv restart entry has shared > 0"));
        } else {
            bail_if!(shared > prev_key_len, cor("sst4 kv shared > prev_key_len"));
        }
        if !is_put {
            bail_if!(vlen != 0, cor("sst4 kv delete entry with non-zero vlen"));
        }
        let klen = shared
            .checked_add(unshared)
            .ok_or_else(|| cor("sst4 kv key len overflow"))?;
        let next_pos = pos
            .checked_add(unshared)
            .and_then(|p| p.checked_add(vlen))
            .ok_or_else(|| cor("sst4 kv payload overflow"))?;
        bail_if!(next_pos > restarts_offset, cor("sst4 kv entry truncated"));
        pos = next_pos;
        prev_key_len = klen;
    }
    bail_if!(pos != restarts_offset, cor("sst4 kv trailing entry bytes"));
    let approx_bytes = buf.len() + size_of::<DecodedBlock>();
    Ok(DecodedBlock {
        inner: DecodedBlockKind::Kv(KvBlock {
            buf,
            count,
            restart_interval,
            restart_count,
            restarts_offset,
        }),
        approx_bytes,
    })
}

fn validate_pax_block(buf: B) -> R<DecodedBlock> {
    bail_if!(buf.len() < 12, cor("sst4 pax block header truncated"));
    let row_mode = buf[1];
    bail_if!(
        row_mode != PAX_MODE_DIRECT_ROW && row_mode != PAX_MODE_MVCC_INLINE_ROW,
        cor("sst4 pax unknown row_mode")
    );
    let count = u32_le(&buf, 2) as usize;
    let col_count = u16::from_le_bytes([buf[6], buf[7]]) as usize;
    let key_sec_len = u32_le(&buf, 8) as usize;
    bail_if!(
        count == 0 || col_count == 0 || col_count > MAX_PAX_COLS,
        cor("sst4 pax invalid count or col_count")
    );
    let key_sec_start = 12usize;
    let key_sec_end = key_sec_start
        .checked_add(key_sec_len)
        .ok_or_else(|| cor("sst4 pax key section overflow"))?;
    let bm_len = count.div_ceil(8);
    let mvcc_meta_start = key_sec_end;
    let mvcc_meta_len = if row_mode == PAX_MODE_MVCC_INLINE_ROW {
        count
            .checked_mul(8)
            .and_then(|s| s.checked_add(bm_len))
            .ok_or_else(|| cor("sst4 pax mvcc meta overflow"))?
    } else {
        0
    };
    let dir_start = mvcc_meta_start
        .checked_add(mvcc_meta_len)
        .ok_or_else(|| cor("sst4 pax dir start overflow"))?;
    let dir_len = col_count * 10;
    let dir_end = dir_start
        .checked_add(dir_len)
        .ok_or_else(|| cor("sst4 pax dir overflow"))?;
    bail_if!(
        key_sec_len < 10 || dir_end > buf.len(),
        cor("sst4 pax header/dir out of bounds")
    );

    // Validate Section 1: prefix-compressed keys.
    let key_restart_interval = u16::from_le_bytes([buf[key_sec_start], buf[key_sec_start + 1]]) as usize;
    let key_restart_count = u32_le(&buf, key_sec_start + 2) as usize;
    bail_if!(
        key_restart_interval == 0 || key_restart_count != count.div_ceil(key_restart_interval),
        cor("sst4 pax invalid key restart header")
    );
    let key_restarts_rel = u32_le(&buf, key_sec_end - 4) as usize;
    let key_restarts_bytes = key_restart_count
        .checked_mul(4)
        .ok_or_else(|| cor("sst4 pax key restart overflow"))?;
    bail_if!(
        key_restarts_rel < 6
            || key_restarts_rel
                .checked_add(key_restarts_bytes)
                .and_then(|e| e.checked_add(4))
                != Some(key_sec_len),
        cor("sst4 pax key restarts offset out of bounds")
    );
    let key_restarts_offset = key_sec_start + key_restarts_rel;
    let mut pos = key_sec_start + 6;
    let mut prev_klen = 0usize;
    for i in 0..count {
        if i % key_restart_interval == 0 {
            let r_idx = i / key_restart_interval;
            let expected_pos = key_sec_start + u32_le(&buf, key_restarts_offset + r_idx * 4) as usize;
            bail_if!(expected_pos != pos, cor("sst4 pax key restart mismatch"));
        }
        let shared = get_varu32(&buf, &mut pos)? as usize;
        let unshared = get_varu32(&buf, &mut pos)? as usize;
        if i % key_restart_interval == 0 {
            bail_if!(shared != 0, cor("sst4 pax key restart has shared > 0"));
        } else {
            bail_if!(shared > prev_klen, cor("sst4 pax key shared > prev_klen"));
        }
        let klen = shared
            .checked_add(unshared)
            .ok_or_else(|| cor("sst4 pax key len overflow"))?;
        let next_pos = pos
            .checked_add(unshared)
            .ok_or_else(|| cor("sst4 pax key payload overflow"))?;
        bail_if!(
            next_pos > key_restarts_offset,
            cor("sst4 pax key truncated")
        );
        pos = next_pos;
        prev_klen = klen;
    }
    bail_if!(pos != key_restarts_offset, cor("sst4 pax trailing key bytes"));

    // Validate Section 2 & 3: column directory & column stream bounds.
    let off_bytes = (count + 1)
        .checked_mul(4)
        .ok_or_else(|| cor("sst4 pax offsets overflow"))?;
    let mut cols = Vec::with_capacity(col_count);
    for ci in 0..col_count {
        let dpos = dir_start + ci * 10;
        let kind = PaxColKind::from_u8(buf[dpos])
            .ok_or_else(|| cor("sst4 pax unknown column kind"))?;
        let has_nulls = match buf[dpos + 1] {
            0 => false,
            1 => true,
            _ => return Err(cor("sst4 pax invalid null flag")),
        };
        let offset = u32_le(&buf, dpos + 2) as usize;
        let len = u32_le(&buf, dpos + 6) as usize;
        let end = offset
            .checked_add(len)
            .ok_or_else(|| cor("sst4 pax col offset overflow"))?;
        bail_if!(offset < dir_end || end > buf.len(), cor("sst4 pax col out of bounds"));

        let stream = &buf[offset..end];
        match kind {
            PaxColKind::AllNull => {
                bail_if!(has_nulls || len != 0, cor("sst4 pax invalid AllNull stream"));
            }
            PaxColKind::I64
            | PaxColKind::Date
            | PaxColKind::Timestamp
            | PaxColKind::Decimal16
            | PaxColKind::Bool
            | PaxColKind::F64
            | PaxColKind::U64 => {
                let w = kind.fixed_width().unwrap();
                let need = (if has_nulls { bm_len } else { 0 })
                    .checked_add(
                        count
                            .checked_mul(w)
                            .ok_or_else(|| cor("sst4 pax fixed len overflow"))?,
                    )
                    .ok_or_else(|| cor("sst4 pax fixed len overflow"))?;
                bail_if!(len != need, cor("sst4 pax fixed column length mismatch"));
            }
            PaxColKind::Str | PaxColKind::Bytes | PaxColKind::Generic => {
                if kind == PaxColKind::Generic {
                    bail_if!(has_nulls, cor("sst4 pax Generic col cannot set has_nulls"));
                }
                let base = if has_nulls { bm_len } else { 0 };
                let payload_start = base
                    .checked_add(off_bytes)
                    .ok_or_else(|| cor("sst4 pax var offsets overflow"))?;
                bail_if!(len < payload_start, cor("sst4 pax var column truncated"));
                let payload_len = len - payload_start;
                let offs = &stream[base..payload_start];
                let mut prev = 0u32;
                for ri in 0..=count {
                    let cur = u32_le(offs, ri * 4);
                    bail_if!(
                        cur < prev || cur as usize > payload_len,
                        cor("sst4 pax var offset non-monotonic or out of bounds")
                    );
                    prev = cur;
                }
                bail_if!(
                    prev as usize != payload_len,
                    cor("sst4 pax var payload trailing bytes")
                );
            }
        }
        cols.push(PaxColMeta {
            kind,
            has_nulls,
            offset,
            len,
            enc: COL_ENC_PLAIN,
            codec: CODEC_RAW,
            plain_len: len,
        });
    }

    let approx_bytes = buf.len() + col_count * size_of::<PaxColMeta>() + size_of::<DecodedBlock>();
    let key_buf = buf.clone();
    Ok(DecodedBlock {
        inner: DecodedBlockKind::Pax(PaxBlock {
            buf,
            key_buf,
            row_mode,
            count,
            col_count,
            key_sec_start,
            key_restart_interval,
            key_restart_count,
            key_restarts_offset,
            mvcc_meta_start,
            cols: cols.into_boxed_slice(),
            col_cache: None,
        }),
        approx_bytes,
    })
}

fn validate_pax_v2_block(buf: B) -> R<DecodedBlock> {
    bail_if!(buf.len() < 22, cor("sst4.1 pax_v2 header truncated"));
    let row_mode = buf[1];
    bail_if!(
        row_mode != PAX_MODE_DIRECT_ROW && row_mode != PAX_MODE_MVCC_INLINE_ROW,
        cor("sst4.1 pax_v2 unknown row_mode")
    );
    let count = u32_le(&buf, 2) as usize;
    let col_count = u16::from_le_bytes([buf[6], buf[7]]) as usize;
    let key_codec = buf[8];
    let key_stored_len = u32_le(&buf, 9) as usize;
    let key_plain_len = u32_le(&buf, 13) as usize;
    let mvcc_codec = buf[17];
    let mvcc_stored_len = u32_le(&buf, 18) as usize;
    bail_if!(
        count == 0 || col_count == 0 || col_count > MAX_PAX_COLS,
        cor("sst4.1 pax_v2 invalid count or col_count")
    );
    let dir_start = 22usize;
    let dir_len = col_count * 14;
    let dir_end = dir_start
        .checked_add(dir_len)
        .ok_or_else(|| cor("sst4.1 pax_v2 dir overflow"))?;
    let key_end = dir_end
        .checked_add(key_stored_len)
        .ok_or_else(|| cor("sst4.1 pax_v2 key overflow"))?;
    let mvcc_end = key_end
        .checked_add(mvcc_stored_len)
        .ok_or_else(|| cor("sst4.1 pax_v2 mvcc overflow"))?;
    bail_if!(mvcc_end > buf.len(), cor("sst4.1 pax_v2 section out of bounds"));

    let key_sec = decompress_col_stream(key_codec, &buf[dir_end..key_end], key_plain_len)
        .ok_or_else(|| cor("sst4.1 pax_v2 key section decompress failed"))?;
    bail_if!(key_sec.len() < 10, cor("sst4.1 pax_v2 key section too short"));
    let key_restart_interval = u16::from_le_bytes([key_sec[0], key_sec[1]]) as usize;
    let key_restart_count = u32_le(&key_sec, 2) as usize;
    bail_if!(
        key_restart_interval == 0 || key_restart_count != count.div_ceil(key_restart_interval),
        cor("sst4.1 pax_v2 invalid key restart header")
    );
    let key_restarts_offset = u32_le(&key_sec, key_sec.len() - 4) as usize;
    let key_restarts_bytes = key_restart_count
        .checked_mul(4)
        .ok_or_else(|| cor("sst4.1 pax_v2 key restart overflow"))?;
    bail_if!(
        key_restarts_offset < 6
            || key_restarts_offset
                .checked_add(key_restarts_bytes)
                .and_then(|e| e.checked_add(4))
                != Some(key_sec.len()),
        cor("sst4.1 pax_v2 key restarts offset out of bounds")
    );
    let mut pos = 6usize;
    let mut prev_klen = 0usize;
    for i in 0..count {
        if i % key_restart_interval == 0 {
            let r_idx = i / key_restart_interval;
            let expected_pos = u32_le(&key_sec, key_restarts_offset + r_idx * 4) as usize;
            bail_if!(expected_pos != pos, cor("sst4.1 pax_v2 key restart mismatch"));
        }
        let shared = get_varu32(&key_sec, &mut pos)? as usize;
        let unshared = get_varu32(&key_sec, &mut pos)? as usize;
        if i % key_restart_interval == 0 {
            bail_if!(shared != 0, cor("sst4.1 pax_v2 key restart has shared > 0"));
        } else {
            bail_if!(shared > prev_klen, cor("sst4.1 pax_v2 key shared > prev_klen"));
        }
        let klen = shared
            .checked_add(unshared)
            .ok_or_else(|| cor("sst4.1 pax_v2 key len overflow"))?;
        let next_pos = pos
            .checked_add(unshared)
            .ok_or_else(|| cor("sst4.1 pax_v2 key payload overflow"))?;
        bail_if!(next_pos > key_restarts_offset, cor("sst4.1 pax_v2 key truncated"));
        pos = next_pos;
        prev_klen = klen;
    }
    bail_if!(pos != key_restarts_offset, cor("sst4.1 pax_v2 trailing key bytes"));

    let bm_len = count.div_ceil(8);
    let mvcc_meta_start = key_sec.len();
    let key_buf = if row_mode == PAX_MODE_MVCC_INLINE_ROW {
        let mvcc_plain_len = count
            .checked_mul(8)
            .and_then(|s| s.checked_add(bm_len))
            .ok_or_else(|| cor("sst4.1 pax_v2 mvcc meta overflow"))?;
        let mvcc_plain = decompress_col_stream(mvcc_codec, &buf[key_end..mvcc_end], mvcc_plain_len)
            .ok_or_else(|| cor("sst4.1 pax_v2 mvcc meta decompress failed"))?;
        let mut combined = Vec::with_capacity(key_sec.len() + mvcc_plain.len());
        combined.extend_from_slice(&key_sec);
        combined.extend_from_slice(&mvcc_plain);
        B::from(combined)
    } else {
        bail_if!(mvcc_stored_len != 0, cor("sst4.1 pax_v2 unexpected mvcc meta"));
        B::from(key_sec)
    };

    let mut cols = Vec::with_capacity(col_count);
    for ci in 0..col_count {
        let dpos = dir_start + ci * 14;
        let kind = PaxColKind::from_u8(buf[dpos])
            .ok_or_else(|| cor("sst4.1 pax_v2 unknown column kind"))?;
        let flags = buf[dpos + 1];
        let has_nulls = (flags & 1) != 0;
        let enc = (flags >> 1) & 0x07;
        let codec = (flags >> 4) & 0x03;
        let offset = u32_le(&buf, dpos + 2) as usize;
        let len = u32_le(&buf, dpos + 6) as usize;
        let plain_len = u32_le(&buf, dpos + 10) as usize;
        let end = offset
            .checked_add(len)
            .ok_or_else(|| cor("sst4.1 pax_v2 col offset overflow"))?;
        bail_if!(
            offset < mvcc_end || end > buf.len() || plain_len > crate::wal::MAX_LZ4_DECOMPRESS_BYTES,
            cor("sst4.1 pax_v2 col out of bounds")
        );
        cols.push(PaxColMeta {
            kind,
            has_nulls,
            offset,
            len,
            enc,
            codec,
            plain_len,
        });
    }
    let col_cache: Arc<[std::sync::OnceLock<Option<B>>]> =
        Arc::from((0..col_count).map(|_| std::sync::OnceLock::new()).collect::<Vec<_>>());
    let approx_bytes = buf.len()
        + key_buf.len()
        + col_count * size_of::<PaxColMeta>()
        + size_of::<DecodedBlock>();
    Ok(DecodedBlock {
        inner: DecodedBlockKind::Pax(PaxBlock {
            buf,
            key_buf,
            row_mode,
            count,
            col_count,
            key_sec_start: 0,
            key_restart_interval,
            key_restart_count,
            key_restarts_offset,
            mvcc_meta_start,
            cols: cols.into_boxed_slice(),
            col_cache: Some(col_cache),
        }),
        approx_bytes,
    })
}
