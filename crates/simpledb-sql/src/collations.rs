use simpledb_common::collation::{
    cmp_str_uca_as_ci, cmp_str_uca_as_cs, cmp_str_uca_primary, uca_as_ci_key, uca_as_cs_key,
    uca_primary_fold,
};
use simpledb_common::{Collation, Datum};
use std::cmp::Ordering;

const GENERAL: &[u8] = include_bytes!("collations/general_ci.bin");
const GBK: &[u8] = include_bytes!("collations/gbk_chinese_ci.bin");

fn gbk_weight(c: char) -> Option<&'static [u8]> {
    let mut buf = [0; 4];
    let (b, _, r) = encoding_rs::GBK.encode(c.encode_utf8(&mut buf));
    let [l, t]: [u8; 2] = (!r).then_some(&*b)?.try_into().ok()?;
    let (lo, to) = (l.checked_sub(0x81)?, t.checked_sub(0x40)?);
    let i = (lo as usize * 190 + to as usize - usize::from(t > 0x7f)) * 2;
    (l <= 0xfe && t <= 0xfe && t != 0x7f).then(|| &GBK[i..i + 2])
}

pub(crate) fn general_weight(c: char) -> char {
    let (r, be) = (GENERAL.as_chunks::<4>().0, u16::from_be_bytes);
    match u16::try_from(c as u32) {
        _ if c.is_ascii() => c.to_ascii_uppercase(),
        Ok(k) => match r.binary_search_by_key(&k, |x| be([x[0], x[1]])) {
            Ok(i) => char::from_u32(u32::from(be([r[i][2], r[i][3]]))).unwrap_or('\u{fffd}'),
            Err(_) => c,
        },
        Err(_) => '\u{fffd}',
    }
}

pub(crate) fn gbk_text(text: &str) -> String {
    let ok = |c: char| c.is_ascii() || gbk_weight(c).is_some();
    text.chars().map(|c| if ok(c) { c } else { '?' }).collect()
}

pub(crate) fn gbk_key(text: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len());
    for c in text.trim_end_matches(' ').chars() {
        let b = [c.to_ascii_uppercase() as u8];
        let w = c.is_ascii().then_some(&b[..]).or_else(|| gbk_weight(c));
        out.extend_from_slice(w.unwrap_or(b"?".as_slice()));
    }
    out
}

/// Normalize a string datum for B-Tree index key storage / equality hashing under `col`.
#[inline]
pub(crate) fn normalize_str_for_collation(s: &str, col: Collation) -> Datum {
    match col {
        Collation::Utf8mb4Bin | Collation::Binary => Datum::String(s.to_owned()),
        Collation::MysqlBin | Collation::Latin1Bin | Collation::AsciiBin | Collation::GbkBin => {
            Datum::String(s.trim_end_matches(' ').to_owned())
        }
        Collation::MysqlGeneralCi => Datum::String(s.trim_end_matches(' ').chars().map(general_weight).collect()),
        Collation::GbkChineseCi => Datum::Bytes(gbk_key(s).into()),
        Collation::Utf8mb4GeneralCi => Datum::String(uca_primary_fold(s, false)),
        Collation::Utf8mb4UnicodeCi
        | Collation::Utf8mb4Unicode520Ci
        | Collation::Latin1SwedishCi
        | Collation::Latin1GeneralCi => Datum::String(uca_primary_fold(s, true)),
        Collation::AsciiGeneralCi => Datum::String(s.trim_end_matches(' ').to_ascii_lowercase()),
        Collation::Utf8mb40900AsCi => Datum::String(uca_as_ci_key(s)),
        Collation::Utf8mb40900AsCs => Datum::String(uca_as_cs_key(s)),
    }
}

/// Compare two strings under `col` using full MySQL 8.0/8.4 UCA / general_ci / gbk / binary rules.
#[inline]
pub(crate) fn cmp_str_for_collation(a: &str, b: &str, col: Collation) -> Ordering {
    match col {
        Collation::Utf8mb4Bin | Collation::Binary => a.cmp(b),
        Collation::MysqlBin | Collation::Latin1Bin | Collation::AsciiBin | Collation::GbkBin => {
            a.trim_end_matches(' ').cmp(b.trim_end_matches(' '))
        }
        Collation::MysqlGeneralCi => a
            .trim_end_matches(' ')
            .chars()
            .map(general_weight)
            .cmp(b.trim_end_matches(' ').chars().map(general_weight)),
        Collation::GbkChineseCi => gbk_key(a).cmp(&gbk_key(b)),
        Collation::Utf8mb4GeneralCi => cmp_str_uca_primary(a, b, false),
        Collation::Utf8mb4UnicodeCi
        | Collation::Utf8mb4Unicode520Ci
        | Collation::Latin1SwedishCi
        | Collation::Latin1GeneralCi => cmp_str_uca_primary(a, b, true),
        Collation::AsciiGeneralCi => a
            .trim_end_matches(' ')
            .bytes()
            .map(|x| x.to_ascii_lowercase())
            .cmp(b.trim_end_matches(' ').bytes().map(|x| x.to_ascii_lowercase())),
        Collation::Utf8mb40900AsCi => cmp_str_uca_as_ci(a, b),
        Collation::Utf8mb40900AsCs => cmp_str_uca_as_cs(a, b),
    }
}
