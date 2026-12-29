use crate::types::{Collation, Datum};
use icu_normalizer::DecomposingNormalizerBorrowed;
use std::cmp::Ordering;

// Official CLDR 30.0.3 / MySQL 8.0/8.4 UCA 9.0.0 collation element table (`allkeys_CLDR.txt`).
const UCA_DATA: &[u8] = include_bytes!("collations/uca_0900_cldr30.bin");
const GENERAL_DATA: &[u8] = include_bytes!("collations/general_ci.bin");
const GBK_DATA: &[u8] = include_bytes!("collations/gbk_chinese_ci.bin");

// Official MySQL 8.4 `latin1_swedish_ci` (`sort_order_latin1`, ID 8) 256-byte weight table.
const LATIN1_SWEDISH_CI: [u8; 256] = [
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F,
    0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F,
    0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F,
    0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3A, 0x3B, 0x3C, 0x3D, 0x3E, 0x3F,
    0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4A, 0x4B, 0x4C, 0x4D, 0x4E, 0x4F,
    0x50, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5A, 0x5B, 0x5C, 0x5D, 0x5E, 0x5F,
    0x60, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4A, 0x4B, 0x4C, 0x4D, 0x4E, 0x4F,
    0x50, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5A, 0x7B, 0x7C, 0x7D, 0x7E, 0x7F,
    0x80, 0x81, 0x82, 0x83, 0x84, 0x85, 0x86, 0x87, 0x88, 0x89, 0x8A, 0x8B, 0x8C, 0x8D, 0x8E, 0x8F,
    0x90, 0x91, 0x92, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9A, 0x9B, 0x9C, 0x9D, 0x9E, 0x9F,
    0xA0, 0xA1, 0xA2, 0xA3, 0xA4, 0xA5, 0xA6, 0xA7, 0xA8, 0xA9, 0xAA, 0xAB, 0xAC, 0xAD, 0xAE, 0xAF,
    0xB0, 0xB1, 0xB2, 0xB3, 0xB4, 0xB5, 0xB6, 0xB7, 0xB8, 0xB9, 0xBA, 0xBB, 0xBC, 0xBD, 0xBE, 0xBF,
    0x41, 0x41, 0x41, 0x41, 0x5C, 0x5B, 0x5C, 0x43, 0x45, 0x45, 0x45, 0x45, 0x49, 0x49, 0x49, 0x49,
    0x44, 0x4E, 0x4F, 0x4F, 0x4F, 0x4F, 0x5D, 0xD7, 0xD8, 0x55, 0x55, 0x55, 0x59, 0x59, 0xDE, 0xDF,
    0x41, 0x41, 0x41, 0x41, 0x5C, 0x5B, 0x5C, 0x43, 0x45, 0x45, 0x45, 0x45, 0x49, 0x49, 0x49, 0x49,
    0x44, 0x4E, 0x4F, 0x4F, 0x4F, 0x4F, 0x5D, 0xF7, 0xD8, 0x55, 0x55, 0x55, 0x59, 0x59, 0xDE, 0xFF,
];

// Official MySQL 8.4 `latin1_general_ci` (ID 48) 256-byte weight table (`latin1.xml`).
const LATIN1_GENERAL_CI: [u8; 256] = [
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F,
    0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F,
    0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F,
    0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3A, 0x3B, 0x3C, 0x3D, 0x3E, 0x3F,
    0x40, 0x41, 0x51, 0x53, 0x57, 0x5B, 0x65, 0x67, 0x69, 0x6B, 0x75, 0x77, 0x79, 0x7B, 0x7D, 0x81,
    0x8F, 0x91, 0x93, 0x95, 0x98, 0x9A, 0xA4, 0xA6, 0xA8, 0xAA, 0xAF, 0xB3, 0xB4, 0xB5, 0xB6, 0xB7,
    0xB8, 0x41, 0x51, 0x53, 0x57, 0x5B, 0x65, 0x67, 0x69, 0x6B, 0x75, 0x77, 0x79, 0x7B, 0x7D, 0x81,
    0x8F, 0x91, 0x93, 0x95, 0x98, 0x9A, 0xA4, 0xA6, 0xA8, 0xAA, 0xAF, 0xB9, 0xBA, 0xBB, 0xBC, 0xBF,
    0xC0, 0xC1, 0xC2, 0xC3, 0xC4, 0xC5, 0xC6, 0xC7, 0xC8, 0xC9, 0xCA, 0xCB, 0xCC, 0xCD, 0xCE, 0xCF,
    0xD0, 0xD1, 0xD2, 0xD3, 0xD4, 0xD5, 0xD6, 0xD7, 0xD8, 0xD9, 0xDA, 0xDB, 0xDC, 0xDD, 0xDE, 0xDF,
    0xE0, 0xE1, 0xE2, 0xE3, 0xE4, 0xE5, 0xE6, 0xE7, 0xE8, 0xE9, 0xEA, 0xEB, 0xEC, 0xED, 0xEE, 0xEF,
    0xF0, 0xF1, 0xF2, 0xF3, 0xF4, 0xF5, 0xF6, 0xF7, 0xF8, 0xF9, 0xFA, 0xFB, 0xFC, 0xFD, 0xFE, 0xFF,
    0x43, 0x45, 0x47, 0x49, 0x4B, 0x4D, 0x4F, 0x55, 0x5D, 0x5F, 0x61, 0x63, 0x6D, 0x6F, 0x71, 0x73,
    0x59, 0x7F, 0x83, 0x85, 0x87, 0x89, 0x8B, 0xBD, 0x8D, 0x9C, 0x9E, 0xA0, 0xA2, 0xAC, 0xB1, 0x97,
    0x43, 0x45, 0x47, 0x49, 0x4B, 0x4D, 0x4F, 0x55, 0x5D, 0x5F, 0x61, 0x63, 0x6D, 0x6F, 0x71, 0x73,
    0x59, 0x7F, 0x83, 0x85, 0x87, 0x89, 0x8B, 0xBE, 0x8D, 0x9C, 0x9E, 0xA0, 0xA2, 0xAC, 0xB1, 0xAE,
];

// Official MySQL 8.4 `latin1_general_cs` (ID 49) 256-byte weight table (`latin1.xml`).
const LATIN1_GENERAL_CS: [u8; 256] = [
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F,
    0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F,
    0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F,
    0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3A, 0x3B, 0x3C, 0x3D, 0x3E, 0x3F,
    0x40, 0x41, 0x51, 0x53, 0x57, 0x5B, 0x65, 0x67, 0x69, 0x6B, 0x75, 0x77, 0x79, 0x7B, 0x7D, 0x81,
    0x8F, 0x91, 0x93, 0x95, 0x98, 0x9A, 0xA4, 0xA6, 0xA8, 0xAA, 0xAF, 0xB3, 0xB4, 0xB5, 0xB6, 0xB7,
    0xB8, 0x42, 0x52, 0x54, 0x58, 0x5C, 0x66, 0x68, 0x6A, 0x6C, 0x76, 0x78, 0x7A, 0x7C, 0x7E, 0x82,
    0x90, 0x92, 0x94, 0x96, 0x99, 0x9B, 0xA5, 0xA7, 0xA9, 0xAB, 0xB0, 0xB9, 0xBA, 0xBB, 0xBC, 0xBF,
    0xC0, 0xC1, 0xC2, 0xC3, 0xC4, 0xC5, 0xC6, 0xC7, 0xC8, 0xC9, 0xCA, 0xCB, 0xCC, 0xCD, 0xCE, 0xCF,
    0xD0, 0xD1, 0xD2, 0xD3, 0xD4, 0xD5, 0xD6, 0xD7, 0xD8, 0xD9, 0xDA, 0xDB, 0xDC, 0xDD, 0xDE, 0xDF,
    0xE0, 0xE1, 0xE2, 0xE3, 0xE4, 0xE5, 0xE6, 0xE7, 0xE8, 0xE9, 0xEA, 0xEB, 0xEC, 0xED, 0xEE, 0xEF,
    0xF0, 0xF1, 0xF2, 0xF3, 0xF4, 0xF5, 0xF6, 0xF7, 0xF8, 0xF9, 0xFA, 0xFB, 0xFC, 0xFD, 0xFE, 0xFF,
    0x43, 0x45, 0x47, 0x49, 0x4B, 0x4D, 0x4F, 0x55, 0x5D, 0x5F, 0x61, 0x63, 0x6D, 0x6F, 0x71, 0x73,
    0x59, 0x7F, 0x83, 0x85, 0x87, 0x89, 0x8B, 0xBD, 0x8D, 0x9C, 0x9E, 0xA0, 0xA2, 0xAC, 0xB1, 0x97,
    0x44, 0x46, 0x48, 0x4A, 0x4C, 0x4E, 0x50, 0x56, 0x5E, 0x60, 0x62, 0x64, 0x6E, 0x70, 0x72, 0x74,
    0x5A, 0x80, 0x84, 0x86, 0x88, 0x8A, 0x8C, 0xBE, 0x8E, 0x9D, 0x9F, 0xA1, 0xA3, 0xAD, 0xB2, 0xAE,
];

/// Map a Unicode scalar to MySQL `latin1` (CP1252) byte, falling back to `b'?'` for unmappable chars.
#[inline]
pub fn char_to_cp1252(c: char) -> u8 {
    let cp = c as u32;
    if cp <= 0x7F || (0xA0..=0xFF).contains(&cp) {
        return cp as u8;
    }
    match cp {
        0x20AC => 0x80,
        0x0081 => 0x81,
        0x201A => 0x82,
        0x0192 => 0x83,
        0x201E => 0x84,
        0x2026 => 0x85,
        0x2020 => 0x86,
        0x2021 => 0x87,
        0x02C6 => 0x88,
        0x2030 => 0x89,
        0x0160 => 0x8A,
        0x2039 => 0x8B,
        0x0152 => 0x8C,
        0x008D => 0x8D,
        0x017D => 0x8E,
        0x008F => 0x8F,
        0x0090 => 0x90,
        0x2018 => 0x91,
        0x2019 => 0x92,
        0x201C => 0x93,
        0x201D => 0x94,
        0x2022 => 0x95,
        0x2013 => 0x96,
        0x2014 => 0x97,
        0x02DC => 0x98,
        0x2122 => 0x99,
        0x0161 => 0x9A,
        0x203A => 0x9B,
        0x0153 => 0x9C,
        0x009D => 0x9D,
        0x017E => 0x9E,
        0x0178 => 0x9F,
        _ => b'?',
    }
}

#[inline]
fn latin1_key(s: &str, table: &[u8; 256]) -> Vec<u8> {
    let src = s.trim_end_matches(' ');
    let mut out = Vec::with_capacity(src.len());
    for c in src.chars() {
        out.push(table[char_to_cp1252(c) as usize]);
    }
    out
}

#[inline]
fn cmp_latin1(a: &str, b: &str, table: &[u8; 256]) -> Ordering {
    let sa = a.trim_end_matches(' ');
    let sb = b.trim_end_matches(' ');
    sa.chars()
        .map(|c| table[char_to_cp1252(c) as usize])
        .cmp(sb.chars().map(|c| table[char_to_cp1252(c) as usize]))
}

#[inline]
pub fn latin1_swedish_key(s: &str) -> Vec<u8> {
    latin1_key(s, &LATIN1_SWEDISH_CI)
}

#[inline]
pub fn latin1_general_ci_key(s: &str) -> Vec<u8> {
    latin1_key(s, &LATIN1_GENERAL_CI)
}

#[inline]
pub fn latin1_general_cs_key(s: &str) -> Vec<u8> {
    latin1_key(s, &LATIN1_GENERAL_CS)
}

// ---------------------------------------------------------------------------
// MySQL `utf8mb4_general_ci` / `utf8mb3_general_ci` & `gbk_chinese_ci`
// ---------------------------------------------------------------------------

/// Single-character weight for `utf8mb4_general_ci` / `utf8mb3_general_ci` (MySQL `general_ci.bin`).
#[inline]
pub fn general_weight(c: char) -> char {
    let (r, be) = (GENERAL_DATA.as_chunks::<4>().0, u16::from_be_bytes);
    match u16::try_from(c as u32) {
        _ if c.is_ascii() => c.to_ascii_uppercase(),
        Ok(k) => match r.binary_search_by_key(&k, |x| be([x[0], x[1]])) {
            Ok(i) => char::from_u32(u32::from(be([r[i][2], r[i][3]]))).unwrap_or('\u{fffd}'),
            Err(_) => c,
        },
        Err(_) => '\u{fffd}',
    }
}

#[inline]
fn gbk_weight(c: char) -> Option<&'static [u8]> {
    let mut buf = [0; 4];
    let (b, _, r) = encoding_rs::GBK.encode(c.encode_utf8(&mut buf));
    let [l, t]: [u8; 2] = (!r).then_some(&*b)?.try_into().ok()?;
    let (lo, to) = (l.checked_sub(0x81)?, t.checked_sub(0x40)?);
    let i = (lo as usize * 190 + to as usize - usize::from(t > 0x7f)) * 2;
    (l <= 0xfe && t <= 0xfe && t != 0x7f).then(|| &GBK_DATA[i..i + 2])
}

/// Convert `text` to GBK-representable text (replacing non-GBK codepoints with `'?'`).
pub fn gbk_text(text: &str) -> String {
    let ok = |c: char| c.is_ascii() || gbk_weight(c).is_some();
    text.chars().map(|c| if ok(c) { c } else { '?' }).collect()
}

/// Compute MySQL `gbk_chinese_ci` sort key bytes (PAD SPACE + GBK pinyin weights).
pub fn gbk_key(text: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len());
    for c in text.trim_end_matches(' ').chars() {
        let b = [c.to_ascii_uppercase() as u8];
        let w = c.is_ascii().then_some(&b[..]).or_else(|| gbk_weight(c));
        out.extend_from_slice(w.unwrap_or(b"?".as_slice()));
    }
    out
}

// ---------------------------------------------------------------------------
// Authentic CLDR 30.0.3 / MySQL 8.4 UCA 9.0.0 Engine
// ---------------------------------------------------------------------------
// Binary layout of `uca_0900_cldr30.bin`:
//   [0..4]   magic "UCA9"
//   [4..8]   single_count (u32 LE)
//   [8..12]  multi_count  (u32 LE)
//   [12..16] multi_ce_len (u32 LE)
//   [16..20] contr_count  (u32 LE)
//   [20..24] contr_ce_len (u32 LE)
//   [24..536] ascii_ce[128] (u32 LE each)
//   singles:    single_count * 7B (cp: u24 LE, ce: u32 LE)
//   multi_idx:  multi_count  * 6B (cp: u24 LE, pool_off: u16 LE, ce_len: u8)
//   multi_pool: multi_ce_len * 4B (u32 LE)
//   contr_idx:  contr_count  * 12B (cp0: u24 LE, cp1: u24 LE, cp2: u24 LE, pool_off: u16 LE, ce_len: u8)
//   contr_pool: contr_ce_len * 4B (u32 LE)
//
// Packed CE (u32): primary = ce >> 16, secondary = (ce >> 6) & 0x3FF, tertiary = ce & 0x3F.

const UCA_HDR_LEN: usize = 24;
const UCA_ASCII_OFF: usize = UCA_HDR_LEN;
const UCA_ASCII_LEN: usize = 128 * 4;

struct UcaTables {
    singles: &'static [u8],
    single_count: usize,
    multi_idx: &'static [u8],
    multi_count: usize,
    multi_pool: &'static [u8],
    contr_idx: &'static [u8],
    contr_count: usize,
    contr_pool: &'static [u8],
}

#[inline]
fn rd_u32_le(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

#[inline]
fn rd_u24_le(b: &[u8], off: usize) -> u32 {
    u32::from(b[off]) | (u32::from(b[off + 1]) << 8) | (u32::from(b[off + 2]) << 16)
}

#[inline]
fn rd_u16_le(b: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([b[off], b[off + 1]])
}

#[inline]
fn uca_tables() -> UcaTables {
    let single_count = rd_u32_le(UCA_DATA, 4) as usize;
    let multi_count = rd_u32_le(UCA_DATA, 8) as usize;
    let multi_ce_len = rd_u32_le(UCA_DATA, 12) as usize;
    let contr_count = rd_u32_le(UCA_DATA, 16) as usize;
    let contr_ce_len = rd_u32_le(UCA_DATA, 20) as usize;

    let singles_off = UCA_ASCII_OFF + UCA_ASCII_LEN;
    let multi_idx_off = singles_off + single_count * 7;
    let multi_pool_off = multi_idx_off + multi_count * 6;
    let contr_idx_off = multi_pool_off + multi_ce_len * 4;
    let contr_pool_off = contr_idx_off + contr_count * 12;

    UcaTables {
        singles: &UCA_DATA[singles_off..multi_idx_off],
        single_count,
        multi_idx: &UCA_DATA[multi_idx_off..multi_pool_off],
        multi_count,
        multi_pool: &UCA_DATA[multi_pool_off..contr_idx_off],
        contr_idx: &UCA_DATA[contr_idx_off..contr_pool_off],
        contr_count,
        contr_pool: &UCA_DATA[contr_pool_off..contr_pool_off + contr_ce_len * 4],
    }
}

#[inline]
fn ascii_ce(b: u8) -> u32 {
    rd_u32_le(UCA_DATA, UCA_ASCII_OFF + (b as usize) * 4)
}

#[inline]
fn ce_primary(ce: u32) -> u16 {
    (ce >> 16) as u16
}

#[inline]
fn ce_secondary(ce: u32) -> u16 {
    ((ce >> 6) & 0x3FF) as u16
}

#[inline]
fn ce_tertiary(ce: u32) -> u8 {
    (ce & 0x3F) as u8
}

#[inline]
const fn pack_ce(p: u16, s: u16, t: u8) -> u32 {
    ((p as u32) << 16) | (((s as u32) & 0x3FF) << 6) | ((t as u32) & 0x3F)
}

/// UTS #10 §10.1 / MySQL UCA 9.0.0 implicit weights for codepoints not explicitly in DUCET
/// (CJK Unified Ideographs, CJK Extensions A-E, Tangut, unassigned codepoints).
#[inline]
fn uca_implicit_ces(cp: u32) -> [u32; 2] {
    if (0x17000..=0x18AFF).contains(&cp) {
        // @implicitweights 17000..18AFF; FB00 (Tangut)
        let aaaa = 0xFB00u16;
        let bbbb = ((cp - 0x17000) as u16) | 0x8000;
        return [pack_ce(aaaa, 0x0020, 0x0002), pack_ce(bbbb, 0, 0)];
    }
    let is_core_han = (0x4E00..=0x9FD5).contains(&cp)
        || matches!(
            cp,
            0xFA0E | 0xFA0F | 0xFA11 | 0xFA13 | 0xFA14 | 0xFA1F | 0xFA21 | 0xFA23 | 0xFA24
                | 0xFA27..=0xFA29
        );
    let is_ext_han = (0x3400..=0x4DB5).contains(&cp)
        || (0x20000..=0x2A6D6).contains(&cp)
        || (0x2A700..=0x2B734).contains(&cp)
        || (0x2B740..=0x2B81D).contains(&cp)
        || (0x2B820..=0x2CEA1).contains(&cp);
    let base: u16 = if is_core_han {
        0xFB40
    } else if is_ext_han {
        0xFB80
    } else {
        0xFBC0
    };
    let aaaa = base.wrapping_add((cp >> 15) as u16);
    let bbbb = ((cp & 0x7FFF) as u16) | 0x8000;
    [pack_ce(aaaa, 0x0020, 0x0002), pack_ce(bbbb, 0, 0)]
}

#[inline]
fn lookup_contraction(t: &UcaTables, c0: u32, c1: u32, c2: u32) -> Option<(usize, usize)> {
    let key = (c0, c1, c2);
    let (mut lo, mut hi) = (0usize, t.contr_count);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let off = mid * 12;
        let k = (
            rd_u24_le(t.contr_idx, off),
            rd_u24_le(t.contr_idx, off + 3),
            rd_u24_le(t.contr_idx, off + 6),
        );
        match k.cmp(&key) {
            Ordering::Equal => {
                let pool_off = rd_u16_le(t.contr_idx, off + 9) as usize;
                let ce_len = t.contr_idx[off + 11] as usize;
                return Some((pool_off, ce_len));
            }
            Ordering::Less => lo = mid + 1,
            Ordering::Greater => hi = mid,
        }
    }
    None
}

#[inline]
fn lookup_single_cp(t: &UcaTables, cp: u32, out: &mut Vec<u32>) {
    if cp < 128 {
        out.push(ascii_ce(cp as u8));
        return;
    }
    // Check 1-CE singles table first (~87% of all explicit non-ASCII codepoints).
    let (mut lo, mut hi) = (0usize, t.single_count);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let off = mid * 7;
        let k = rd_u24_le(t.singles, off);
        match k.cmp(&cp) {
            Ordering::Equal => {
                out.push(rd_u32_le(t.singles, off + 3));
                return;
            }
            Ordering::Less => lo = mid + 1,
            Ordering::Greater => hi = mid,
        }
    }
    // Check multi-CE table.
    let (mut lo, mut hi) = (0usize, t.multi_count);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let off = mid * 6;
        let k = rd_u24_le(t.multi_idx, off);
        match k.cmp(&cp) {
            Ordering::Equal => {
                let pool_off = rd_u16_le(t.multi_idx, off + 3) as usize;
                let ce_len = t.multi_idx[off + 5] as usize;
                for j in 0..ce_len {
                    out.push(rd_u32_le(t.multi_pool, (pool_off + j) * 4));
                }
                return;
            }
            Ordering::Less => lo = mid + 1,
            Ordering::Greater => hi = mid,
        }
    }
    // Implicit weights (CJK / Tangut / unassigned).
    let imp = uca_implicit_ces(cp);
    out.push(imp[0]);
    out.push(imp[1]);
}

/// Collect the UCA 9.0.0 collation elements for `s` (after NFD canonical decomposition).
/// When `uca4_bmp_only` is true (`utf8mb4_unicode_ci` / `utf8mb3_unicode_ci`), non-BMP
/// characters (`> U+FFFF`) fold to `U+FFFD` (`[0xFFFD.0020.0002]`) per MySQL UCA 4.0.0.
fn collect_uca_ces(s: &str, pad_space: bool, uca4_bmp_only: bool, out: &mut Vec<u32>) {
    let src = if pad_space { s.trim_end_matches(' ') } else { s };
    if src.is_ascii() {
        out.reserve(src.len());
        for &b in src.as_bytes() {
            out.push(ascii_ce(b));
        }
        return;
    }
    let nfd = DecomposingNormalizerBorrowed::new_nfd();
    let mut cps: Vec<u32> = Vec::with_capacity(src.len());
    if uca4_bmp_only {
        for c in src.chars() {
            if c as u32 > 0xFFFF {
                cps.push(0xFFFD);
            } else {
                let mut buf = [0u8; 4];
                for nc in nfd.normalize_iter(c.encode_utf8(&mut buf).chars()) {
                    cps.push(nc as u32);
                }
            }
        }
    } else {
        for nc in nfd.normalize_iter(src.chars()) {
            cps.push(nc as u32);
        }
    }
    let t = uca_tables();
    out.reserve(cps.len());
    let mut i = 0usize;
    let n = cps.len();
    while i < n {
        // Greedy longest-match contraction lookup (len 3, then len 2).
        if i + 2 < n
            && let Some((po, cl)) = lookup_contraction(&t, cps[i], cps[i + 1], cps[i + 2])
        {
            for j in 0..cl {
                out.push(rd_u32_le(t.contr_pool, (po + j) * 4));
            }
            i += 3;
            continue;
        }
        if i + 1 < n
            && let Some((po, cl)) = lookup_contraction(&t, cps[i], cps[i + 1], 0)
        {
            for j in 0..cl {
                out.push(rd_u32_le(t.contr_pool, (po + j) * 4));
            }
            i += 2;
            continue;
        }
        let cp = cps[i];
        if uca4_bmp_only && cp == 0xFFFD {
            out.push(pack_ce(0xFFFD, 0x0020, 0x0002));
        } else {
            lookup_single_cp(&t, cp, out);
        }
        i += 1;
    }
}

/// Build an order-preserving multi-level UCA binary sort key (`levels`: 1 = `ai_ci`, 2 = `as_ci`, 3 = `as_cs`).
/// Byte-lexicographic comparison of two keys from the same settings is strictly identical to
/// UCA collation comparison across all Unicode strings.
pub fn uca_sort_key(s: &str, levels: u8, pad_space: bool, uca4_bmp_only: bool) -> Vec<u8> {
    let mut ces = Vec::new();
    collect_uca_ces(s, pad_space, uca4_bmp_only, &mut ces);
    let cap = match levels {
        1 => ces.len() * 2,
        2 => ces.len() * 4 + 2,
        _ => ces.len() * 5 + 4,
    };
    let mut out = Vec::with_capacity(cap);
    for &ce in &ces {
        let p = ce_primary(ce);
        if p != 0 {
            out.extend_from_slice(&p.to_be_bytes());
        }
    }
    if levels >= 2 {
        out.extend_from_slice(&[0x00, 0x00]);
        for &ce in &ces {
            let sec = ce_secondary(ce);
            if sec != 0 {
                out.extend_from_slice(&sec.to_be_bytes());
            }
        }
    }
    if levels >= 3 {
        out.extend_from_slice(&[0x00, 0x00]);
        for &ce in &ces {
            let ter = ce_tertiary(ce);
            if ter != 0 {
                out.push(ter);
            }
        }
    }
    out
}

/// Zero-allocation fast path for pure-ASCII UCA comparison (exact match with full NFD+DUCET).
#[inline]
fn cmp_ascii_uca(a: &[u8], b: &[u8], levels: u8) -> Ordering {
    let l1 = a
        .iter()
        .map(|&x| ce_primary(ascii_ce(x)))
        .filter(|&p| p != 0)
        .cmp(b.iter().map(|&x| ce_primary(ascii_ce(x))).filter(|&p| p != 0));
    if l1 != Ordering::Equal || levels == 1 {
        return l1;
    }
    let l2 = a
        .iter()
        .map(|&x| ce_secondary(ascii_ce(x)))
        .filter(|&s| s != 0)
        .cmp(b.iter().map(|&x| ce_secondary(ascii_ce(x))).filter(|&s| s != 0));
    if l2 != Ordering::Equal || levels == 2 {
        return l2;
    }
    a.iter()
        .map(|&x| ce_tertiary(ascii_ce(x)))
        .filter(|&t| t != 0)
        .cmp(b.iter().map(|&x| ce_tertiary(ascii_ce(x))).filter(|&t| t != 0))
}

/// Compare two strings using authentic UCA 9.0.0 multi-level weights (`levels`: 1, 2, or 3).
#[inline]
pub fn cmp_str_uca(a: &str, b: &str, levels: u8, pad_space: bool, uca4_bmp_only: bool) -> Ordering {
    let (sa, sb) = if pad_space {
        (a.trim_end_matches(' '), b.trim_end_matches(' '))
    } else {
        (a, b)
    };
    if sa.is_ascii() && sb.is_ascii() {
        return cmp_ascii_uca(sa.as_bytes(), sb.as_bytes(), levels);
    }
    let (mut ca, mut cb) = (Vec::new(), Vec::new());
    collect_uca_ces(sa, false, uca4_bmp_only, &mut ca);
    collect_uca_ces(sb, false, uca4_bmp_only, &mut cb);
    let l1 = ca
        .iter()
        .map(|&c| ce_primary(c))
        .filter(|&p| p != 0)
        .cmp(cb.iter().map(|&c| ce_primary(c)).filter(|&p| p != 0));
    if l1 != Ordering::Equal || levels == 1 {
        return l1;
    }
    let l2 = ca
        .iter()
        .map(|&c| ce_secondary(c))
        .filter(|&s| s != 0)
        .cmp(cb.iter().map(|&c| ce_secondary(c)).filter(|&s| s != 0));
    if l2 != Ordering::Equal || levels == 2 {
        return l2;
    }
    ca.iter()
        .map(|&c| ce_tertiary(c))
        .filter(|&t| t != 0)
        .cmp(cb.iter().map(|&c| ce_tertiary(c)).filter(|&t| t != 0))
}

/// Compare two strings under UCA primary weights (`utf8mb4_0900_ai_ci` / `utf8mb4_unicode_520_ci`).
#[inline]
pub fn cmp_str_uca_primary(a: &str, b: &str, pad_space: bool) -> Ordering {
    cmp_str_uca(a, b, 1, pad_space, false)
}

/// Compare two strings under `utf8mb4_0900_as_ci` (accent-sensitive, case-insensitive, NO PAD).
#[inline]
pub fn cmp_str_uca_as_ci(a: &str, b: &str) -> Ordering {
    cmp_str_uca(a, b, 2, false, false)
}

/// Compare two strings under `utf8mb4_0900_as_cs` (accent-sensitive, case-sensitive, NO PAD).
#[inline]
pub fn cmp_str_uca_as_cs(a: &str, b: &str) -> Ordering {
    cmp_str_uca(a, b, 3, false, false)
}

// ---------------------------------------------------------------------------
// Single Source of Truth: Collation Sort Keys & String Comparisons
// ---------------------------------------------------------------------------

/// Compute the canonical order-preserving `Datum` key for B-Tree indexes and hash grouping under `col`.
/// Ordering of `normalize_str_datum(a, col)` vs `normalize_str_datum(b, col)` is strictly identical
/// to `cmp_str_common(a, b, col)` for EVERY collation.
pub fn normalize_str_datum(s: &str, col: Collation) -> Datum {
    match col {
        Collation::Utf8mb4Bin | Collation::Binary => Datum::String(s.to_owned()),
        Collation::MysqlBin
        | Collation::Utf8mb3Bin
        | Collation::Latin1Bin
        | Collation::AsciiBin
        | Collation::GbkBin => Datum::String(s.trim_end_matches(' ').to_owned()),
        Collation::MysqlGeneralCi | Collation::Utf8mb3GeneralCi => {
            Datum::String(s.trim_end_matches(' ').chars().map(general_weight).collect())
        }
        Collation::GbkChineseCi => Datum::Bytes(gbk_key(s).into()),
        Collation::Latin1SwedishCi => Datum::Bytes(latin1_swedish_key(s).into()),
        Collation::Latin1GeneralCi => Datum::Bytes(latin1_general_ci_key(s).into()),
        Collation::Latin1GeneralCs => Datum::Bytes(latin1_general_cs_key(s).into()),
        Collation::AsciiGeneralCi => Datum::String(s.trim_end_matches(' ').to_ascii_lowercase()),
        Collation::Utf8mb4GeneralCi => Datum::Bytes(uca_sort_key(s, 1, false, false).into()),
        Collation::Utf8mb40900AsCi => Datum::Bytes(uca_sort_key(s, 2, false, false).into()),
        Collation::Utf8mb40900AsCs => Datum::Bytes(uca_sort_key(s, 3, false, false).into()),
        Collation::Utf8mb4UnicodeCi | Collation::Utf8mb3UnicodeCi => {
            Datum::Bytes(uca_sort_key(s, 1, true, true).into())
        }
        Collation::Utf8mb4Unicode520Ci | Collation::Utf8mb3Unicode520Ci => {
            Datum::Bytes(uca_sort_key(s, 1, true, false).into())
        }
    }
}

/// Compute the canonical order-preserving byte sort key for `s` under `col`.
pub fn normalize_str_bytes(s: &str, col: Collation) -> Vec<u8> {
    match normalize_str_datum(s, col) {
        Datum::String(st) => st.into_bytes(),
        Datum::Bytes(b) => b.to_vec(),
        _ => Vec::new(),
    }
}

/// Compare two strings under `col` using exact MySQL 8.0/8.4 UCA 9.0.0 / UCA 4.0.0 /
/// `general_ci` / `gbk_chinese_ci` / `latin1_*` / `ascii_*` / binary semantics.
#[inline]
pub fn cmp_str_common(a: &str, b: &str, col: Collation) -> Ordering {
    match col {
        Collation::Utf8mb4Bin | Collation::Binary => a.cmp(b),
        Collation::MysqlBin
        | Collation::Utf8mb3Bin
        | Collation::Latin1Bin
        | Collation::AsciiBin
        | Collation::GbkBin => a.trim_end_matches(' ').cmp(b.trim_end_matches(' ')),
        Collation::MysqlGeneralCi | Collation::Utf8mb3GeneralCi => a
            .trim_end_matches(' ')
            .chars()
            .map(general_weight)
            .cmp(b.trim_end_matches(' ').chars().map(general_weight)),
        Collation::GbkChineseCi => gbk_key(a).cmp(&gbk_key(b)),
        Collation::Latin1SwedishCi => cmp_latin1(a, b, &LATIN1_SWEDISH_CI),
        Collation::Latin1GeneralCi => cmp_latin1(a, b, &LATIN1_GENERAL_CI),
        Collation::Latin1GeneralCs => cmp_latin1(a, b, &LATIN1_GENERAL_CS),
        Collation::AsciiGeneralCi => a
            .trim_end_matches(' ')
            .bytes()
            .map(|x| x.to_ascii_lowercase())
            .cmp(b.trim_end_matches(' ').bytes().map(|x| x.to_ascii_lowercase())),
        Collation::Utf8mb4GeneralCi => cmp_str_uca(a, b, 1, false, false),
        Collation::Utf8mb40900AsCi => cmp_str_uca(a, b, 2, false, false),
        Collation::Utf8mb40900AsCs => cmp_str_uca(a, b, 3, false, false),
        Collation::Utf8mb4UnicodeCi | Collation::Utf8mb3UnicodeCi => {
            cmp_str_uca(a, b, 1, true, true)
        }
        Collation::Utf8mb4Unicode520Ci | Collation::Utf8mb3Unicode520Ci => {
            cmp_str_uca(a, b, 1, true, false)
        }
    }
}
