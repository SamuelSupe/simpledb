use simpledb_common::{Collation, Datum};
use std::cmp::Ordering;

pub(crate) use simpledb_common::collation::{gbk_key, gbk_text, general_weight};

/// Normalize a string datum for B-Tree index key storage / equality hashing under `col`.
#[inline]
pub(crate) fn normalize_str_for_collation(s: &str, col: Collation) -> Datum {
    simpledb_common::collation::normalize_str_datum(s, col)
}

/// Compare two strings under `col` using `simpledb-common`'s unified MySQL 8.0/8.4 collation engine.
#[inline]
pub(crate) fn cmp_str_for_collation(a: &str, b: &str, col: Collation) -> Ordering {
    simpledb_common::collation::cmp_str_common(a, b, col)
}
