use crate::types::Collation;
use std::cmp::Ordering;

const UCA_TABLE: &[u8] = include_bytes!("collations/uca_0900_ai_ci.bin");

#[inline]
fn uca_entry_count() -> usize {
    u32::from_be_bytes([UCA_TABLE[0], UCA_TABLE[1], UCA_TABLE[2], UCA_TABLE[3]]) as usize
}

/// Look up the UCA 9.0.0 primary accent+case fold string for a non-ASCII BMP character.
/// Returns `Some("")` for primary-ignorable combining diacritical marks (`Mn`),
/// `Some(folded)` for accented/uppercase/expansion characters (e.g. `'é' -> "e"`, `'ß' -> "ss"`),
/// or `None` if the character is already in canonical primary form.
#[inline]
pub fn uca_primary_fold_char(c: char) -> Option<&'static str> {
    let cp = u16::try_from(c as u32).ok()?;
    let n = uca_entry_count();
    let idx_bytes = &UCA_TABLE[4..4 + n * 5];
    let pool = &UCA_TABLE[4 + n * 5..];
    let (mut lo, mut hi) = (0usize, n);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let off = mid * 5;
        let k = u16::from_be_bytes([idx_bytes[off], idx_bytes[off + 1]]);
        match k.cmp(&cp) {
            Ordering::Equal => {
                let p_off = u16::from_be_bytes([idx_bytes[off + 2], idx_bytes[off + 3]]) as usize;
                let p_len = idx_bytes[off + 4] as usize;
                return std::str::from_utf8(&pool[p_off..p_off + p_len]).ok();
            }
            Ordering::Less => lo = mid + 1,
            Ordering::Greater => hi = mid,
        }
    }
    None
}

/// Fold `s` to its UCA 9.0.0 primary-weight accent- and case-folded form.
/// When `pad_space` is `true` (e.g. `utf8mb4_unicode_ci`, `latin1_swedish_ci`),
/// trailing ASCII spaces are stripped before folding.
pub fn uca_primary_fold(s: &str, pad_space: bool) -> String {
    let src = if pad_space { s.trim_end_matches(' ') } else { s };
    if src.is_ascii() {
        return src.to_ascii_lowercase();
    }
    let mut out = String::with_capacity(src.len());
    for c in src.chars() {
        if c.is_ascii() {
            out.push(c.to_ascii_lowercase());
        } else if let Some(mapped) = uca_primary_fold_char(c) {
            out.push_str(mapped);
        } else {
            for lc in c.to_lowercase() {
                out.push(lc);
            }
        }
    }
    out
}

/// Escape `\x00` and `\x01` bytes so multi-level UCA sort keys separated by `\x00`
/// remain strictly order-preserving even when input strings contain embedded NUL bytes.
fn push_escaped_level(src: &str, out: &mut String) {
    for b in src.chars() {
        match b {
            '\x00' => out.push_str("\x01\x01"),
            '\x01' => out.push_str("\x01\x02"),
            other => out.push(other),
        }
    }
}

/// Build an order-preserving multi-level UCA sort key for `utf8mb4_0900_as_ci`
/// (accent-sensitive, case-insensitive, NO PAD):
/// Level 1 (primary accent+case folded) + `\0` + Level 2 (case-folded accent-preserving).
pub fn uca_as_ci_key(s: &str) -> String {
    let primary = uca_primary_fold(s, false);
    let mut out = String::with_capacity(primary.len() + s.len() + 2);
    push_escaped_level(&primary, &mut out);
    out.push('\0');
    let secondary: String = if s.is_ascii() {
        s.to_ascii_lowercase()
    } else {
        s.chars().flat_map(char::to_lowercase).collect()
    };
    push_escaped_level(&secondary, &mut out);
    out
}

/// Build an order-preserving multi-level UCA sort key for `utf8mb4_0900_as_cs`
/// (accent-sensitive, case-sensitive, NO PAD):
/// Level 1 (primary) + `\0` + Level 2 (case-folded accent-preserving) + `\0` + Level 3 (lowercase < uppercase).
pub fn uca_as_cs_key(s: &str) -> String {
    let mut out = uca_as_ci_key(s);
    out.push('\0');
    for c in s.chars() {
        if c.is_uppercase() {
            out.push('1');
        } else {
            out.push('0');
        }
    }
    out
}

/// Compare two strings using UCA primary accent+case folding (with optional `PAD SPACE`).
#[inline]
pub fn cmp_str_uca_primary(a: &str, b: &str, pad_space: bool) -> Ordering {
    let (sa, sb) = if pad_space {
        (a.trim_end_matches(' '), b.trim_end_matches(' '))
    } else {
        (a, b)
    };
    if sa.is_ascii() && sb.is_ascii() {
        return sa
            .bytes()
            .map(|x| x.to_ascii_lowercase())
            .cmp(sb.bytes().map(|x| x.to_ascii_lowercase()));
    }
    uca_primary_fold(sa, false).cmp(&uca_primary_fold(sb, false))
}

/// Compare two strings under `utf8mb4_0900_as_ci` (accent-sensitive, case-insensitive, NO PAD).
#[inline]
pub fn cmp_str_uca_as_ci(a: &str, b: &str) -> Ordering {
    if a.is_ascii() && b.is_ascii() {
        return a
            .bytes()
            .map(|x| x.to_ascii_lowercase())
            .cmp(b.bytes().map(|x| x.to_ascii_lowercase()));
    }
    uca_as_ci_key(a).cmp(&uca_as_ci_key(b))
}

/// Compare two strings under `utf8mb4_0900_as_cs` (accent-sensitive, case-sensitive, NO PAD).
#[inline]
pub fn cmp_str_uca_as_cs(a: &str, b: &str) -> Ordering {
    if a.is_ascii() && b.is_ascii() {
        let l1 = a
            .bytes()
            .map(|x| x.to_ascii_lowercase())
            .cmp(b.bytes().map(|x| x.to_ascii_lowercase()));
        if l1 != Ordering::Equal {
            return l1;
        }
        return a
            .bytes()
            .map(|x| u8::from(x.is_ascii_uppercase()))
            .cmp(b.bytes().map(|x| u8::from(x.is_ascii_uppercase())));
    }
    uca_as_cs_key(a).cmp(&uca_as_cs_key(b))
}

/// Normalize a string to its collation sort key for all collations handled in `simpledb-common`.
/// (`MysqlGeneralCi` and `GbkChineseCi` use dedicated MySQL tables in `simpledb-sql::collations`;
/// calling this on them falls back to UCA primary fold with `PAD SPACE`.)
pub fn normalize_str_common(s: &str, col: Collation) -> String {
    match col {
        Collation::Utf8mb4Bin | Collation::Binary => s.to_owned(),
        Collation::MysqlBin | Collation::Latin1Bin | Collation::AsciiBin | Collation::GbkBin => {
            s.trim_end_matches(' ').to_owned()
        }
        Collation::Utf8mb4GeneralCi => uca_primary_fold(s, false),
        Collation::Utf8mb4UnicodeCi
        | Collation::Utf8mb4Unicode520Ci
        | Collation::Latin1SwedishCi
        | Collation::Latin1GeneralCi
        | Collation::MysqlGeneralCi
        | Collation::GbkChineseCi => uca_primary_fold(s, true),
        Collation::AsciiGeneralCi => s.trim_end_matches(' ').to_ascii_lowercase(),
        Collation::Utf8mb40900AsCi => uca_as_ci_key(s),
        Collation::Utf8mb40900AsCs => uca_as_cs_key(s),
    }
}

/// Compare two strings under `col` using `simpledb-common`'s UCA/binary/ASCII implementations.
#[inline]
pub fn cmp_str_common(a: &str, b: &str, col: Collation) -> Ordering {
    match col {
        Collation::Utf8mb4Bin | Collation::Binary => a.cmp(b),
        Collation::MysqlBin | Collation::Latin1Bin | Collation::AsciiBin | Collation::GbkBin => {
            a.trim_end_matches(' ').cmp(b.trim_end_matches(' '))
        }
        Collation::Utf8mb4GeneralCi => cmp_str_uca_primary(a, b, false),
        Collation::Utf8mb4UnicodeCi
        | Collation::Utf8mb4Unicode520Ci
        | Collation::Latin1SwedishCi
        | Collation::Latin1GeneralCi
        | Collation::MysqlGeneralCi
        | Collation::GbkChineseCi => cmp_str_uca_primary(a, b, true),
        Collation::AsciiGeneralCi => a
            .trim_end_matches(' ')
            .bytes()
            .map(|x| x.to_ascii_lowercase())
            .cmp(b.trim_end_matches(' ').bytes().map(|x| x.to_ascii_lowercase())),
        Collation::Utf8mb40900AsCi => cmp_str_uca_as_ci(a, b),
        Collation::Utf8mb40900AsCs => cmp_str_uca_as_cs(a, b),
    }
}
