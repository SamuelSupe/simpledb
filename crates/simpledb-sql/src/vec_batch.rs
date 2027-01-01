//! Stage 2: Raw-bytes predicate extraction + high-speed `ColumnBatch` vectorized partial
//! aggregation with fused single-pass raw filter+decode, CSE DAG, branchless non-null SIMD
//! loops, stack-inlined `InlineStr16` keys, and tiny-cardinality linear/FNV group table.

use crate::collated_ops::EvalStep;
use crate::dist_cell::{CellBudget, MAX_DIST_CELL_ROWS};
use crate::expr::{self as ex, CompiledPred, RowScope};
use crate::partial_agg::{
    AccState, GroupTable, NumSum, PartialAggBatch, PartialAggOp, PartialAggPlan, PartialAggState,
};
use crate::qos::approx_row_bytes;
use crate::row_io::{parse_single_expr, table_scope};
use bigdecimal::{BigDecimal, num_bigint::BigInt};
use rust_decimal::Decimal;
use simpledb_catalog::TableSchema;
use simpledb_common::codec::{
    RawCmpOp, RawColPred, RawMatch, RawPredCond, cell_tags, eval_raw_row_preds_exact,
    filter_and_visit_raw_row,
};
use simpledb_common::{Collation, DataType, Datum, DbError, DbResult, SqlWarning};
use sqlparser::ast::{BinaryOperator as BO, Expr, InTarget, UnaryOperator as UO};
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;
use std::sync::atomic::Ordering;

pub const VEC_BATCH_CAP: usize = 1024;
const LINEAR_GROUP_MAX: usize = 8;
const MAX_VEC_GROUP_COLS: usize = 64;
const MAX_DIV0_WARN_FLUSH: u64 = 1024;

const POW10: [i128; 29] = [
    1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000,
    10_000_000_000, 100_000_000_000, 1_000_000_000_000, 10_000_000_000_000, 100_000_000_000_000,
    1_000_000_000_000_000, 10_000_000_000_000_000, 100_000_000_000_000_000,
    1_000_000_000_000_000_000, 10_000_000_000_000_000_000, 100_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000, 10_000_000_000_000_000_000_000, 100_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000, 10_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000, 1_000_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000_000,
];

/// Fast per-process randomly-seeded FNV-1a hasher for internal short group keys
/// (5x faster than SipHash while defending against offline hash-flooding DoS).
#[inline]
fn fnv_process_seed() -> u64 {
    static SEED: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *SEED.get_or_init(|| rand::random::<u64>() ^ 0xcbf29ce484222325)
}
#[derive(Default)]
pub struct FnvHasher(u64);
impl Hasher for FnvHasher {
    #[inline]
    fn finish(&self) -> u64 { self.0 }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = if self.0 == 0 { fnv_process_seed() } else { self.0 };
        for &b in bytes {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        self.0 = h;
    }
}
pub(crate) type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<FnvHasher>>;

// ---------------------------------------------------------------------------
// 1. Safe raw-bytes predicate extraction & ZoneMap translation
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ExtractedRawPreds {
    pub preds: Vec<RawColPred>,
    pub max_col: usize,
    pub fully_covered: bool,
}
impl ExtractedRawPreds {
    pub fn empty() -> Self { Self { preds: Vec::new(), max_col: 0, fully_covered: false } }
    #[inline] pub fn is_empty(&self) -> bool { self.preds.is_empty() }
}

fn is_safe_const_expr(e: &Expr) -> bool {
    match e {
        Expr::Value(_) | Expr::TypedString(_) | Expr::Interval(_) => true,
        Expr::Nested(i) | Expr::Cast { expr: i, .. } => is_safe_const_expr(i),
        Expr::UnaryOp { op: UO::Plus | UO::Minus, expr } => is_safe_const_expr(expr),
        Expr::BinaryOp { op: BO::Plus | BO::Minus | BO::Multiply | BO::Divide, left, right } => {
            is_safe_const_expr(left) && is_safe_const_expr(right)
        }
        _ => false,
    }
}
fn eval_const(e: &Expr) -> Option<Datum> {
    is_safe_const_expr(e).then(|| ex::eval_expr(e, &[], &RowScope::default()).ok()).flatten()
}
fn binop_to_raw(op: &BO) -> Option<RawCmpOp> {
    Some(match op {
        BO::Eq => RawCmpOp::Eq, BO::NotEq => RawCmpOp::NotEq, BO::Lt => RawCmpOp::Lt,
        BO::LtEq => RawCmpOp::LtEq, BO::Gt => RawCmpOp::Gt, BO::GtEq => RawCmpOp::GtEq,
        _ => return None,
    })
}
fn coerce_i64(d: &Datum) -> Option<i64> {
    match d { Datum::Int64(v) => Some(*v), Datum::UInt64(u) => i64::try_from(*u).ok(), _ => None }
}
fn coerce_dec(d: &Datum) -> Option<Decimal> {
    match d { Datum::Decimal(v) => Some(*v), Datum::Int64(v) => Some(Decimal::from(*v)), Datum::UInt64(u) => Some(Decimal::from(*u)), _ => None }
}
fn coerce_date(d: &Datum) -> Option<i32> {
    match d {
        Datum::Date(v) => Some(*v),
        Datum::String(_) => d.cast_to(&DataType::Date).ok().and_then(|x| if let Datum::Date(v) = x { Some(v) } else { None }),
        _ => None,
    }
}

fn build_cmp_pred(col_idx: usize, schema: &TableSchema, op: RawCmpOp, lit: &Datum) -> Option<(RawColPred, bool)> {
    let col = schema.columns.get(col_idx)?;
    if col.generated.as_ref().is_some_and(|g| !g.stored) || lit.is_null() { return None; }
    let mk = |cond, exact| Some((RawColPred { col_idx, cond }, exact));
    match &col.data_type {
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
            if let Some(v) = coerce_i64(lit) { return mk(RawPredCond::I64Cmp(op, v), true); }
            coerce_dec(lit).and_then(|d| mk(RawPredCond::DecCmp(op, d), true))
        }
        DataType::Decimal { .. } => coerce_dec(lit).and_then(|d| mk(RawPredCond::DecCmp(op, d), true)),
        DataType::Date => coerce_date(lit).and_then(|d| mk(RawPredCond::DateCmp(op, d), true)),
        DataType::Timestamp | DataType::DateTime | DataType::TimestampFsp(_) | DataType::DateTimeFsp(_) => {
            if let Datum::Timestamp(ts) = lit { mk(RawPredCond::TimestampCmp(op, *ts), true) } else { None }
        }
        DataType::Boolean if op == RawCmpOp::Eq => {
            if let Datum::Bool(b) = lit { mk(RawPredCond::BoolEq(*b), true) } else { None }
        }
        DataType::Varchar(_) | DataType::Text => {
            if col.collation == Collation::GbkChineseCi { return None; }
            let Datum::String(s) = lit else { return None; };
            let ascii_ci = col.collation.is_case_insensitive();
            let pad_space = col.collation.pad_space();
            if ascii_ci && !s.is_ascii() { return None; }
            // Safe to mark exact=true: `eval_raw_cell` returns `RawMatch::NeedsFallback`
            // on any non-ASCII row byte, which routes that row to the full collation evaluator.
            mk(RawPredCond::StrCmp { op, val: s.clone(), ascii_ci, pad_space }, true)
        }
        _ => None,
    }
}

fn try_extract_atom(expr: &Expr, schema: &TableSchema, scope: &RowScope, out: &mut Vec<RawColPred>) -> bool {
    let stored_col = |e: &Expr| -> Option<(usize, &simpledb_catalog::ColumnDef)> {
        let ci = ex::try_resolve_col(e, scope)?;
        let c = schema.columns.get(ci)?;
        c.generated.as_ref().is_none_or(|g| g.stored).then_some((ci, c))
    };
    match expr {
        Expr::Nested(inner) => try_extract_conjuncts(inner, schema, scope, out),
        Expr::IsNull(inner) => stored_col(inner).is_some_and(|(ci, _)| { out.push(RawColPred { col_idx: ci, cond: RawPredCond::IsNull }); true }),
        Expr::IsNotNull(inner) => stored_col(inner).is_some_and(|(ci, _)| { out.push(RawColPred { col_idx: ci, cond: RawPredCond::IsNotNull }); true }),
        Expr::BinaryOp { left, op, right } => {
            let Some(rop) = binop_to_raw(op) else { return false; };
            if let Some(ci) = ex::try_resolve_col(left, scope)
                && let Some(lit) = eval_const(right)
                && let Some((pred, exact)) = build_cmp_pred(ci, schema, rop, &lit)
            { out.push(pred); return exact; }
            if let Some(ci) = ex::try_resolve_col(right, scope)
                && let Some(lit) = eval_const(left)
                && let Some((pred, exact)) = build_cmp_pred(ci, schema, rop.flip(), &lit)
            { out.push(pred); return exact; }
            false
        }
        Expr::Between { expr: target, negated: false, low, high } => {
            let (Some((ci, col)), Some(lo), Some(hi)) = (stored_col(target), eval_const(low), eval_const(high)) else { return false; };
            let cond = match &col.data_type {
                DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
                    if let (Some(a), Some(b)) = (coerce_i64(&lo), coerce_i64(&hi)) { RawPredCond::I64Between(a, b) }
                    else if let (Some(a), Some(b)) = (coerce_dec(&lo), coerce_dec(&hi)) { RawPredCond::DecBetween(a, b) }
                    else { return false; }
                }
                DataType::Decimal { .. } => {
                    let (Some(a), Some(b)) = (coerce_dec(&lo), coerce_dec(&hi)) else { return false; };
                    RawPredCond::DecBetween(a, b)
                }
                DataType::Date => {
                    let (Some(a), Some(b)) = (coerce_date(&lo), coerce_date(&hi)) else { return false; };
                    RawPredCond::DateBetween(a, b)
                }
                _ => return false,
            };
            out.push(RawColPred { col_idx: ci, cond });
            true
        }
        Expr::In { expr: target, negated: false, target: InTarget::List(list), .. } if !list.is_empty() && list.len() <= 256 => {
            let Some((ci, col)) = stored_col(target) else { return false; };
            let mut vals = Vec::with_capacity(list.len());
            for item in list {
                let Some(d) = eval_const(item).filter(|d| !d.is_null()) else { return false; };
                vals.push(d);
            }
            match &col.data_type {
                DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
                    let Some(mut ints) = vals.iter().map(coerce_i64).collect::<Option<Vec<_>>>() else { return false; };
                    ints.sort_unstable();
                    ints.dedup();
                    out.push(RawColPred { col_idx: ci, cond: RawPredCond::I64In(ints) });
                    true
                }
                DataType::Varchar(_) | DataType::Text => {
                    if col.collation == Collation::GbkChineseCi { return false; }
                    let ascii_ci = col.collation.is_case_insensitive();
                    let pad_space = col.collation.pad_space();
                    let mut strs = Vec::with_capacity(vals.len());
                    for v in vals {
                        let Datum::String(s) = v else { return false; };
                        if ascii_ci && !s.is_ascii() { return false; }
                        let trimmed = if pad_space { s.trim_end_matches(' ') } else { s.as_str() };
                        let norm = if ascii_ci { trimmed.to_ascii_uppercase() } else { trimmed.to_owned() };
                        strs.push(norm);
                    }
                    strs.sort_unstable();
                    strs.dedup();
                    out.push(RawColPred { col_idx: ci, cond: RawPredCond::StrIn { vals: strs, ascii_ci, pad_space } });
                    true
                }
                _ => false,
            }
        }
        Expr::Like { negated: false, expr: target, pattern, escape_char: None, .. }
        | Expr::ILike { negated: false, expr: target, pattern, escape_char: None, .. } => {
            let Some((ci, col)) = stored_col(target) else { return false; };
            if !matches!(col.data_type, DataType::Varchar(_) | DataType::Text) || col.collation == Collation::GbkChineseCi { return false; }
            let Some(Datum::String(pat)) = eval_const(pattern) else { return false; };
            if pat.contains(['_', '\\']) { return false; }
            let ascii_ci = matches!(expr, Expr::ILike { .. }) || col.collation.is_case_insensitive();
            if ascii_ci && !pat.is_ascii() { return false; }
            let cond = match pat.bytes().filter(|&b| b == b'%').count() {
                0 => RawPredCond::StrCmp { op: RawCmpOp::Eq, val: pat, ascii_ci, pad_space: false },
                1 if pat.ends_with('%') => RawPredCond::StrStartsWith { prefix: pat[..pat.len() - 1].into(), ascii_ci },
                1 if pat.starts_with('%') => RawPredCond::StrEndsWith { suffix: pat[1..].into(), ascii_ci },
                2 if pat.starts_with('%') && pat.ends_with('%') => RawPredCond::StrContains { needle: pat[1..pat.len() - 1].into(), ascii_ci },
                _ => return false,
            };
            out.push(RawColPred { col_idx: ci, cond });
            true
        }
        _ => false,
    }
}

fn try_extract_conjuncts(expr: &Expr, schema: &TableSchema, scope: &RowScope, out: &mut Vec<RawColPred>) -> bool {
    match expr {
        Expr::Nested(inner) => try_extract_conjuncts(inner, schema, scope, out),
        Expr::BinaryOp { left, op: BO::And, right } => {
            let l = try_extract_conjuncts(left, schema, scope, out);
            let r = try_extract_conjuncts(right, schema, scope, out);
            l && r
        }
        other => try_extract_atom(other, schema, scope, out),
    }
}

pub fn extract_raw_preds(expr: &Expr, schema: &TableSchema, scope: &RowScope) -> ExtractedRawPreds {
    let mut preds = Vec::new();
    let fully_covered = try_extract_conjuncts(expr, schema, scope, &mut preds);
    if preds.is_empty() { return ExtractedRawPreds::empty(); }
    preds.sort_by_key(|p| p.col_idx);
    let max_col = preds.last().map_or(0, |p| p.col_idx);
    ExtractedRawPreds { preds, max_col, fully_covered }
}

pub fn extract_raw_preds_many(exprs: &[Arc<Expr>], schema: &TableSchema, scope: &RowScope) -> ExtractedRawPreds {
    let mut preds = Vec::new();
    let mut all_covered = !exprs.is_empty();
    for e in exprs { all_covered &= try_extract_conjuncts(e, schema, scope, &mut preds); }
    if preds.is_empty() { return ExtractedRawPreds::empty(); }
    preds.sort_by_key(|p| p.col_idx);
    let max_col = preds.last().map_or(0, |p| p.col_idx);
    ExtractedRawPreds { preds, max_col, fully_covered: all_covered }
}

#[inline]
#[allow(clippy::type_complexity)]
fn cmp_bounds<T: Copy>(op: RawCmpOp, v: T) -> Option<(Option<(T, bool)>, Option<(T, bool)>)> {
    Some(match op {
        RawCmpOp::Eq => (Some((v, true)), Some((v, true))),
        RawCmpOp::Lt => (None, Some((v, false))),
        RawCmpOp::LtEq => (None, Some((v, true))),
        RawCmpOp::Gt => (Some((v, false)), None),
        RawCmpOp::GtEq => (Some((v, true)), None),
        RawCmpOp::NotEq => return None,
    })
}

pub fn raw_preds_to_zone_preds(preds: &[RawColPred]) -> Vec<simpledb_storage::ZoneMapPred> {
    use simpledb_storage::ZoneMapPred;
    let mut out = Vec::new();
    for p in preds {
        let Ok(col_idx) = u16::try_from(p.col_idx) else { continue; };
        match &p.cond {
            RawPredCond::I64Cmp(op, v) => if let Some((lo, hi)) = cmp_bounds(*op, *v) { out.push(ZoneMapPred::I64Range { col_idx, lo, hi }); }
            RawPredCond::I64Between(a, b) => out.push(ZoneMapPred::I64Range { col_idx, lo: Some((*a, true)), hi: Some((*b, true)) }),
            RawPredCond::I64In(s) if !s.is_empty() => out.push(ZoneMapPred::I64Range { col_idx, lo: Some((s[0], true)), hi: Some((*s.last().unwrap(), true)) }),
            RawPredCond::DateCmp(op, v) => if let Some((lo, hi)) = cmp_bounds(*op, *v) { out.push(ZoneMapPred::DateRange { col_idx, lo, hi }); }
            RawPredCond::DateBetween(a, b) => out.push(ZoneMapPred::DateRange { col_idx, lo: Some((*a, true)), hi: Some((*b, true)) }),
            RawPredCond::TimestampCmp(op, v) => if let Some((lo, hi)) = cmp_bounds(*op, *v) { out.push(ZoneMapPred::TimestampRange { col_idx, lo, hi }); }
            RawPredCond::DecCmp(op, v) if v.scale() <= 18 => {
                if let Some((lo, hi)) = cmp_bounds(*op, (v.mantissa(), v.scale() as u8)) {
                    out.push(ZoneMapPred::DecRange {
                        col_idx,
                        lo: lo.map(|((m, s), inc)| (m, s, inc)),
                        hi: hi.map(|((m, s), inc)| (m, s, inc)),
                    });
                }
            }
            RawPredCond::DecBetween(a, b) if a.scale() <= 18 && b.scale() <= 18 => out.push(ZoneMapPred::DecRange {
                col_idx,
                lo: Some((a.mantissa(), a.scale() as u8, true)),
                hi: Some((b.mantissa(), b.scale() as u8, true)),
            }),
            RawPredCond::IsNull => out.push(ZoneMapPred::IsNull { col_idx }),
            RawPredCond::IsNotNull => out.push(ZoneMapPred::IsNotNull { col_idx }),
            RawPredCond::StrCmp { op, val, ascii_ci: false, pad_space: false } => {
                if let Some((lo, hi)) = cmp_bounds(*op, val.as_bytes()) {
                    out.push(ZoneMapPred::StrBinRange {
                        col_idx,
                        lo: lo.map(|(v, inc)| (v.to_vec(), inc)),
                        hi: hi.map(|(v, inc)| (v.to_vec(), inc)),
                    });
                }
            }
            RawPredCond::StrIn { vals, ascii_ci: false, pad_space: false } if !vals.is_empty() => {
                let mn = vals.iter().map(String::as_bytes).min().unwrap().to_vec();
                let mx = vals.iter().map(String::as_bytes).max().unwrap().to_vec();
                out.push(ZoneMapPred::StrBinRange {
                    col_idx,
                    lo: Some((mn, true)),
                    hi: Some((mx, true)),
                });
            }
            RawPredCond::StrStartsWith { prefix, ascii_ci: false } if !prefix.is_empty() => {
                let mut hi = prefix.as_bytes().to_vec();
                // Compute smallest strictly greater byte prefix by incrementing trailing non-0xFF byte.
                let hi_bound = loop {
                    if let Some(last) = hi.last_mut() {
                        if *last < 0xFF {
                            *last += 1;
                            break Some((hi, false));
                        } else {
                            hi.pop();
                        }
                    } else {
                        break None;
                    }
                };
                out.push(ZoneMapPred::StrBinRange {
                    col_idx,
                    lo: Some((prefix.as_bytes().to_vec(), true)),
                    hi: hi_bound,
                });
            }
            _ => {}
        }
    }
    out
}

// ---------------------------------------------------------------------------
// 2. Stack-inlined short strings & compact group keys
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InlineStr16 {
    len: u8,
    buf: [u8; 16],
}
impl InlineStr16 {
    #[inline]
    pub fn from_slice(s: &[u8]) -> Option<Self> {
        if s.len() > 16 { return None; }
        let mut buf = [0u8; 16];
        buf[..s.len()].copy_from_slice(s);
        Some(Self { len: s.len() as u8, buf })
    }
    #[inline] pub fn as_bytes(&self) -> &[u8] { &self.buf[..self.len as usize] }
    #[inline]
    pub fn normalized(&self, ascii_ci: bool, pad_space: bool) -> Option<Self> {
        let mut sl = self.as_bytes();
        if pad_space { while sl.last() == Some(&b' ') { sl = &sl[..sl.len() - 1]; } }
        if ascii_ci && !sl.is_ascii() { return None; }
        let mut buf = [0u8; 16];
        if ascii_ci { for (d, &b) in buf.iter_mut().zip(sl) { *d = b.to_ascii_lowercase(); } }
        else { buf[..sl.len()].copy_from_slice(sl); }
        Some(Self { len: sl.len() as u8, buf })
    }
}

#[inline]
fn canonical_f64_bits(v: f64) -> u64 {
    if v == 0.0 {
        0.0f64.to_bits()
    } else if v.is_nan() {
        f64::NAN.to_bits()
    } else {
        v.to_bits()
    }
}

#[inline]
fn cmp_f64_sql(a: f64, b: f64) -> std::cmp::Ordering {
    if !a.is_nan() && !b.is_nan() {
        if a == 0.0 && b == 0.0 {
            std::cmp::Ordering::Equal
        } else {
            a.partial_cmp(&b).unwrap()
        }
    } else {
        Datum::Float64(a).cmp_total(&Datum::Float64(b))
    }
}

/// Bit-exact mirror of `Datum::Decimal(d).as_f64()` / `Datum::WideDecimal(w).as_f64()`.
#[inline]
fn dec128_to_f64_exact(m: i128, scale: u8) -> DbResult<f64> {
    if m == 0 {
        return Ok(0.0);
    }
    if scale == 0 {
        if m.unsigned_abs() <= (1u128 << 53) {
            return Ok(m as f64);
        }
        if let Ok(d) = Decimal::try_from_i128_with_scale(m, 0) {
            return rust_decimal::prelude::ToPrimitive::to_f64(&d)
                .ok_or_else(|| DbError::DataOutOfRange("dec to f64 overflow".into()));
        }
        return bigdecimal::ToPrimitive::to_f64(&BigDecimal::from(m))
            .ok_or_else(|| DbError::DataOutOfRange("wide dec to f64 overflow".into()));
    }
    if scale <= 22 && m.unsigned_abs() <= (1u128 << 53) {
        return Ok(m as f64 / POW10[scale as usize] as f64);
    }
    if let Ok(d) = Decimal::try_from_i128_with_scale(m, scale as u32) {
        return d
            .to_string()
            .parse::<f64>()
            .map_err(|_| DbError::DataOutOfRange("dec str to f64 overflow".into()));
    }
    bigdecimal::ToPrimitive::to_f64(&BigDecimal::new(BigInt::from(m), scale as i64))
        .ok_or_else(|| DbError::DataOutOfRange("wide dec to f64 overflow".into()))
}

/// Exact decimal division `(x * 10^k) / y` rounded half-away-from-zero (`MidpointAwayFromZero`),
/// matching `expr::eval_arithmetic` bit-for-bit. Returns `Err(DataOutOfRange)` on `u128`/`i128`
/// overflow so the caller cleanly falls back to arbitrary-precision scalar evaluation.
#[inline]
fn div_dec128_exact(x: i128, y: i128, k: u32) -> DbResult<i128> {
    if x == 0 {
        return Ok(0);
    }
    let mul = 10u128
        .checked_pow(k)
        .ok_or_else(|| DbError::DataOutOfRange("div scale pow10 overflow".into()))?;
    let ax = x.unsigned_abs();
    let ay = y.unsigned_abs();
    let num = ax
        .checked_mul(mul)
        .ok_or_else(|| DbError::DataOutOfRange("div numerator overflow".into()))?;
    let q = num / ay;
    let rem = num % ay;
    let q_round = if rem >= ay - rem {
        q.checked_add(1)
            .ok_or_else(|| DbError::DataOutOfRange("div quotient overflow".into()))?
    } else {
        q
    };
    let neg = (x < 0) ^ (y < 0);
    if neg {
        if q_round == (i128::MAX as u128) + 1 {
            Ok(i128::MIN)
        } else if q_round <= i128::MAX as u128 {
            Ok(-(q_round as i128))
        } else {
            Err(DbError::DataOutOfRange("div signed overflow".into()))
        }
    } else if q_round <= i128::MAX as u128 {
        Ok(q_round as i128)
    } else {
        Err(DbError::DataOutOfRange("div signed overflow".into()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum KeyAtom {
    Null,
    I64(i64),
    U64(u64),
    F64(u64),
    Date(i32),
    Timestamp(i64),
    Bool(bool),
    Dec128(i128, u8),
    Str16(InlineStr16),
    StrLong(Box<[u8]>),
}

#[inline]
fn str_bytes_to_key_atom(raw: &[u8], ascii_ci: bool, pad_space: bool) -> Option<KeyAtom> {
    let mut sl = raw;
    if pad_space {
        while sl.last() == Some(&b' ') {
            sl = &sl[..sl.len() - 1];
        }
    }
    if ascii_ci && !sl.is_ascii() {
        return None;
    }
    if sl.len() <= 16 {
        let mut buf = [0u8; 16];
        if ascii_ci {
            for (d, &b) in buf.iter_mut().zip(sl) {
                *d = b.to_ascii_lowercase();
            }
        } else {
            buf[..sl.len()].copy_from_slice(sl);
        }
        Some(KeyAtom::Str16(InlineStr16 {
            len: sl.len() as u8,
            buf,
        }))
    } else if ascii_ci {
        let mut v = Vec::with_capacity(sl.len());
        for &b in sl {
            v.push(b.to_ascii_lowercase());
        }
        Some(KeyAtom::StrLong(v.into_boxed_slice()))
    } else {
        Some(KeyAtom::StrLong(sl.to_vec().into_boxed_slice()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SmallGroupKey {
    len: u8,
    atoms: [KeyAtom; 4],
}

enum GroupKeyIndex {
    /// Zero-allocation stack-inlined fast path for `1..=4` `GROUP BY` columns.
    Small {
        small_keys: Vec<SmallGroupKey>,
        map: FastMap<SmallGroupKey, usize>,
    },
    /// Heap-boxed multi-column key path for `5..=64` `GROUP BY` columns with reusable lookup scratch.
    Multi {
        scratch: Vec<KeyAtom>,
        small_keys: Vec<Box<[KeyAtom]>>,
        map: FastMap<Box<[KeyAtom]>, usize>,
    },
}

#[inline]
fn key_atoms_extra_bytes(atoms: &[KeyAtom]) -> u64 {
    let mut bytes = 0u64;
    for a in atoms {
        if let KeyAtom::StrLong(b) = a {
            bytes = bytes.saturating_add(b.len() as u64 + 16);
        }
    }
    bytes
}

// ---------------------------------------------------------------------------
// 3. ColumnBatch + CSE expression DAG + vectorized 3VL predicates
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColKind {
    Int64,
    UInt64,
    Float64,
    Date,
    Timestamp,
    Bool,
    Dec128 { scale: u8 },
    Str { ascii_ci: bool, pad_space: bool },
}

enum ColVec {
    Int64 { vals: Vec<i64>, valid: Vec<bool>, has_nulls: bool },
    UInt64 { vals: Vec<u64>, valid: Vec<bool>, has_nulls: bool },
    Float64 { vals: Vec<f64>, valid: Vec<bool>, has_nulls: bool },
    Date { vals: Vec<i32>, valid: Vec<bool>, has_nulls: bool },
    Timestamp { vals: Vec<i64>, valid: Vec<bool>, has_nulls: bool },
    Bool { vals: Vec<bool>, valid: Vec<bool>, has_nulls: bool },
    Dec128 { vals: Vec<i128>, valid: Vec<bool>, scale: u8, exact_scale: bool, has_nulls: bool },
    Str {
        arena: Vec<u8>,
        spans: Vec<(u32, u32)>,
        valid: Vec<bool>,
        ascii_ci: bool,
        pad_space: bool,
        has_nulls: bool,
    },
}
impl ColVec {
    fn new(kind: ColKind, exact_scale: bool) -> Self {
        match kind {
            ColKind::Int64 => Self::Int64 { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::UInt64 => Self::UInt64 { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::Float64 => Self::Float64 { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::Date => Self::Date { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::Timestamp => Self::Timestamp { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::Bool => Self::Bool { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::Dec128 { scale } => Self::Dec128 { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), scale, exact_scale, has_nulls: false },
            ColKind::Str { ascii_ci, pad_space } => Self::Str {
                arena: Vec::with_capacity(VEC_BATCH_CAP * 16),
                spans: Vec::with_capacity(VEC_BATCH_CAP),
                valid: Vec::with_capacity(VEC_BATCH_CAP),
                ascii_ci,
                pad_space,
                has_nulls: false,
            },
        }
    }
    fn clear(&mut self) {
        match self {
            Self::Int64 { vals, valid, has_nulls } | Self::Timestamp { vals, valid, has_nulls } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::UInt64 { vals, valid, has_nulls } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Float64 { vals, valid, has_nulls } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Date { vals, valid, has_nulls } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Bool { vals, valid, has_nulls } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Dec128 { vals, valid, has_nulls, .. } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Str { arena, spans, valid, has_nulls, .. } => { arena.clear(); spans.clear(); valid.clear(); *has_nulls = false; }
        }
    }
    fn truncate(&mut self, n: usize) {
        match self {
            Self::Int64 { vals, valid, .. } | Self::Timestamp { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::UInt64 { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Float64 { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Date { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Bool { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Dec128 { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Str { arena, spans, valid, .. } => {
                if n < spans.len() {
                    let end = if n == 0 { 0 } else { let (s, l) = spans[n - 1]; (s + l) as usize };
                    arena.truncate(end); spans.truncate(n); valid.truncate(n);
                }
            }
        }
    }
    #[inline]
    fn arena_cap_bytes(&self) -> u64 {
        match self {
            Self::Str { arena, .. } => arena.capacity() as u64,
            _ => 0,
        }
    }
    fn fill_nulls(&mut self, new_len: usize) {
        match self {
            Self::Int64 { vals, valid, has_nulls } | Self::Timestamp { vals, valid, has_nulls } => { vals.resize(new_len, 0); valid.resize(new_len, false); *has_nulls = true; }
            Self::UInt64 { vals, valid, has_nulls } => { vals.resize(new_len, 0); valid.resize(new_len, false); *has_nulls = true; }
            Self::Float64 { vals, valid, has_nulls } => { vals.resize(new_len, 0.0); valid.resize(new_len, false); *has_nulls = true; }
            Self::Date { vals, valid, has_nulls } => { vals.resize(new_len, 0); valid.resize(new_len, false); *has_nulls = true; }
            Self::Dec128 { vals, valid, has_nulls, .. } => { vals.resize(new_len, 0); valid.resize(new_len, false); *has_nulls = true; }
            Self::Bool { vals, valid, has_nulls } => { vals.resize(new_len, false); valid.resize(new_len, false); *has_nulls = true; }
            Self::Str { arena, spans, valid, has_nulls, .. } => {
                let off = arena.len() as u32;
                spans.resize(new_len, (off, 0)); valid.resize(new_len, false); *has_nulls = true;
            }
        }
    }
}

#[derive(Debug, Clone)]
enum VecPred {
    ColConst { slot: usize, cond: RawPredCond },
    F64Const { slot: usize, op: RawCmpOp, rhs: Datum },
    ColCol { left_slot: usize, op: RawCmpOp, right_slot: usize },
    And(Box<VecPred>, Box<VecPred>),
    Or(Box<VecPred>, Box<VecPred>),
    Not(Box<VecPred>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum VecValType {
    Int64,
    Dec128 { scale: u8 },
    Float64,
}
impl VecValType {
    #[inline]
    fn is_float(self) -> bool {
        matches!(self, Self::Float64)
    }
    #[inline]
    fn is_dec(self) -> bool {
        matches!(self, Self::Dec128 { .. })
    }
    #[inline]
    fn scale(self) -> u8 {
        match self {
            Self::Dec128 { scale } => scale,
            Self::Int64 | Self::Float64 => 0,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum MaskOp {
    Root,
    WhenTrue { parent: usize, pred_idx: usize },
    WhenNotTrue { parent: usize, pred_idx: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum VecExprOp {
    Col(usize),
    ConstI64(i64),
    ConstDec(i128, u8),
    ConstF64(u64),
    Add(usize, usize),
    Sub(usize, usize),
    Mul(usize, usize),
    Div(usize, usize),
    Neg(usize),
    CaseWhen { pred_idx: usize, then_id: usize, else_id: Option<usize> },
}
#[derive(Debug, Clone, Copy)]
struct VecExprNode {
    op: VecExprOp,
    val_ty: VecValType,
    mask_id: usize,
    uniform_scale: bool,
    /// True iff this `CASE WHEN` mixes a `Float64` branch with an exact `Int64`/`Dec128` branch.
    /// Such nodes are only valid as the direct root of `COUNT(expr)` (where only NULL-ness matters);
    /// value-producing aggregates (`SUM`/`AVG`/`MIN`/`MAX`) and arithmetic reject them to preserve
    /// per-row branch exactness in scalar SQL.
    mixed_float_case: bool,
}
#[derive(Debug, Clone, Copy)]
enum VecAggKind { CountStar, CountExpr(usize), Sum(usize), Avg(usize), Min(usize), Max(usize) }

#[derive(Clone)]
pub struct VecAggProgram {
    pub raw_preds: ExtractedRawPreds,
    extra_zone_preds: Vec<simpledb_storage::ZoneMapPred>,
    need_mask: Vec<bool>,
    max_scan_col: usize,
    col_to_slot: Vec<usize>,
    active_cols: Vec<(usize, usize)>,
    slot_kinds: Vec<ColKind>,
    slot_exact_scale: Vec<bool>,
    group_slots: Vec<usize>,
    preds: Vec<VecPred>,
    masks: Vec<MaskOp>,
    row_pred: Option<usize>,
    nodes: Vec<VecExprNode>,
    agg_kinds: Vec<VecAggKind>,
    div_inc: u8,
    err_div_by_zero: bool,
}

impl VecAggProgram {
    /// Combined conjunctive ZoneMap predicates from both raw-byte predicates and Float64 predicates.
    pub fn zone_preds(&self) -> Vec<simpledb_storage::ZoneMapPred> {
        let mut out = raw_preds_to_zone_preds(&self.raw_preds.preds);
        out.extend(self.extra_zone_preds.iter().cloned());
        out
    }
}

fn col_kind_for(schema: &TableSchema, col_idx: usize) -> Option<ColKind> {
    let col = schema.columns.get(col_idx)?;
    if col.generated.as_ref().is_some_and(|g| !g.stored) { return None; }
    match &col.data_type {
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => Some(ColKind::Int64),
        DataType::UnsignedBigInt => Some(ColKind::UInt64),
        DataType::Float | DataType::Double => Some(ColKind::Float64),
        DataType::Date => Some(ColKind::Date),
        DataType::Timestamp | DataType::DateTime | DataType::TimestampFsp(_) | DataType::DateTimeFsp(_) => Some(ColKind::Timestamp),
        DataType::Boolean => Some(ColKind::Bool),
        DataType::Decimal { scale, .. } if *scale <= 18 => Some(ColKind::Dec128 { scale: *scale }),
        DataType::Varchar(_) | DataType::Text if col.collation != Collation::GbkChineseCi => Some(ColKind::Str {
            ascii_ci: col.collation.is_case_insensitive(),
            pad_space: col.collation.pad_space(),
        }),
        _ => None,
    }
}

fn f64_const_zone_pred(col_idx: u16, op: RawCmpOp, rhs: &Datum) -> Option<simpledb_storage::ZoneMapPred> {
    use simpledb_storage::ZoneMapPred;
    match rhs {
        Datum::Float64(f) if !f.is_nan() => {
            let (lo, hi) = cmp_bounds(op, *f)?;
            Some(ZoneMapPred::F64Range { col_idx, lo, hi })
        }
        Datum::Int64(i) if i.unsigned_abs() <= (1u64 << 53) => {
            let (lo, hi) = cmp_bounds(op, *i as f64)?;
            Some(ZoneMapPred::F64Range { col_idx, lo, hi })
        }
        Datum::Decimal(d) => {
            let f = Datum::Decimal(*d).as_f64().filter(|x| x.is_finite())?;
            match Datum::Float64(f).cmp_total(rhs) {
                std::cmp::Ordering::Equal => {
                    let (lo, hi) = cmp_bounds(op, f)?;
                    Some(ZoneMapPred::F64Range { col_idx, lo, hi })
                }
                std::cmp::Ordering::Greater => match op {
                    RawCmpOp::Gt | RawCmpOp::GtEq => Some(ZoneMapPred::F64Range { col_idx, lo: Some((f, true)), hi: None }),
                    RawCmpOp::Lt | RawCmpOp::LtEq => Some(ZoneMapPred::F64Range { col_idx, lo: None, hi: Some((f, false)) }),
                    RawCmpOp::Eq | RawCmpOp::NotEq => None,
                },
                std::cmp::Ordering::Less => match op {
                    RawCmpOp::Gt | RawCmpOp::GtEq => Some(ZoneMapPred::F64Range { col_idx, lo: Some((f, false)), hi: None }),
                    RawCmpOp::Lt | RawCmpOp::LtEq => Some(ZoneMapPred::F64Range { col_idx, lo: None, hi: Some((f, true)) }),
                    RawCmpOp::Eq | RawCmpOp::NotEq => None,
                },
            }
        }
        _ => None,
    }
}

fn collect_f64_zone_preds(pred: &VecPred, slot_to_col: &[usize], out: &mut Vec<simpledb_storage::ZoneMapPred>) {
    match pred {
        VecPred::And(a, b) => {
            collect_f64_zone_preds(a, slot_to_col, out);
            collect_f64_zone_preds(b, slot_to_col, out);
        }
        VecPred::F64Const { slot, op, rhs } => {
            if let Some(&ci) = slot_to_col.get(*slot)
                && let Ok(col_idx) = u16::try_from(ci)
                && let Some(zp) = f64_const_zone_pred(col_idx, *op, rhs)
            {
                out.push(zp);
            }
        }
        _ => {}
    }
}

struct DagBuilder<'a> {
    schema: &'a TableSchema,
    scope: &'a RowScope,
    col_to_slot: Vec<usize>,
    slot_to_col: Vec<usize>,
    slot_kinds: Vec<ColKind>,
    slot_exact_scale: Vec<bool>,
    preds: Vec<VecPred>,
    masks: Vec<MaskOp>,
    nodes: Vec<VecExprNode>,
    cse: HashMap<(VecExprOp, usize), usize>,
    div_inc: u8,
}
impl<'a> DagBuilder<'a> {
    fn new(schema: &'a TableSchema, scope: &'a RowScope, div_inc: u8) -> Self {
        Self {
            schema,
            scope,
            col_to_slot: vec![usize::MAX; schema.columns.len()],
            slot_to_col: Vec::new(),
            slot_kinds: Vec::new(),
            slot_exact_scale: Vec::new(),
            preds: Vec::new(),
            masks: vec![MaskOp::Root],
            nodes: Vec::new(),
            cse: HashMap::new(),
            div_inc,
        }
    }
    fn ensure_col_slot(&mut self, ci: usize) -> Option<usize> {
        let ex = self.col_to_slot.get(ci).copied()?;
        if ex != usize::MAX { return Some(ex); }
        let slot = self.slot_kinds.len();
        self.slot_kinds.push(col_kind_for(self.schema, ci)?);
        self.slot_to_col.push(ci);
        self.slot_exact_scale.push(false);
        self.col_to_slot[ci] = slot;
        Some(slot)
    }
    fn intern(
        &mut self,
        op: VecExprOp,
        val_ty: VecValType,
        mask_id: usize,
        uniform_scale: bool,
        mixed_float_case: bool,
    ) -> usize {
        if let Some(&id) = self.cse.get(&(op, mask_id)) { return id; }
        let id = self.nodes.len();
        self.nodes.push(VecExprNode { op, val_ty, mask_id, uniform_scale, mixed_float_case });
        self.cse.insert((op, mask_id), id);
        id
    }
    fn mark_exact_scale_sources(&mut self, nid: usize) {
        let op = self.nodes[nid].op;
        match op {
            VecExprOp::Col(slot) => {
                if matches!(self.slot_kinds[slot], ColKind::Dec128 { .. }) {
                    self.slot_exact_scale[slot] = true;
                }
            }
            VecExprOp::Neg(c) => self.mark_exact_scale_sources(c),
            VecExprOp::Add(a, b) | VecExprOp::Sub(a, b) | VecExprOp::Mul(a, b) => {
                self.mark_exact_scale_sources(a);
                self.mark_exact_scale_sources(b);
            }
            VecExprOp::CaseWhen { then_id, else_id, .. } => {
                self.mark_exact_scale_sources(then_id);
                if let Some(eid) = else_id {
                    self.mark_exact_scale_sources(eid);
                }
            }
            VecExprOp::ConstI64(_) | VecExprOp::ConstDec(_, _) | VecExprOp::ConstF64(_) | VecExprOp::Div(_, _) => {}
        }
    }
    fn try_f64_const_pred(&mut self, ci: usize, op: RawCmpOp, lit: Datum) -> Option<VecPred> {
        if lit.is_null() || !matches!(lit, Datum::Float64(_) | Datum::Int64(_) | Datum::Decimal(_)) {
            return None;
        }
        let col = self.schema.columns.get(ci)?;
        if !matches!(col.data_type, DataType::Float | DataType::Double)
            || col.generated.as_ref().is_some_and(|g| !g.stored)
        {
            return None;
        }
        let slot = self.ensure_col_slot(ci)?;
        Some(VecPred::F64Const { slot, op, rhs: lit })
    }
    fn compile_pred(&mut self, e: &Expr) -> Option<VecPred> {
        match e {
            Expr::Nested(inner) => self.compile_pred(inner),
            Expr::UnaryOp { op: UO::Not, expr } => {
                Some(VecPred::Not(Box::new(self.compile_pred(expr)?)))
            }
            Expr::BinaryOp { left, op: BO::And, right } => {
                let l = self.compile_pred(left)?;
                let r = self.compile_pred(right)?;
                Some(VecPred::And(Box::new(l), Box::new(r)))
            }
            Expr::BinaryOp { left, op: BO::Or, right } => {
                let l = self.compile_pred(left)?;
                let r = self.compile_pred(right)?;
                Some(VecPred::Or(Box::new(l), Box::new(r)))
            }
            Expr::BinaryOp { left, op, right } => {
                if let (Some(rop), Some(lci), Some(rci)) = (
                    binop_to_raw(op),
                    ex::try_resolve_col(left, self.scope),
                    ex::try_resolve_col(right, self.scope),
                ) {
                    let ls = self.ensure_col_slot(lci)?;
                    let rs = self.ensure_col_slot(rci)?;
                    let compat = matches!(
                        (self.slot_kinds[ls], self.slot_kinds[rs]),
                        (ColKind::Int64, ColKind::Int64)
                            | (ColKind::UInt64, ColKind::UInt64)
                            | (ColKind::Float64, ColKind::Float64)
                            | (ColKind::Date, ColKind::Date)
                            | (ColKind::Timestamp, ColKind::Timestamp)
                            | (ColKind::Bool, ColKind::Bool)
                            | (ColKind::Dec128 { .. }, ColKind::Dec128 { .. })
                    );
                    if compat {
                        return Some(VecPred::ColCol { left_slot: ls, op: rop, right_slot: rs });
                    }
                }
                let mut raw = Vec::new();
                if try_extract_atom(e, self.schema, self.scope, &mut raw) && raw.len() == 1 {
                    let p = raw.pop().unwrap();
                    let slot = self.ensure_col_slot(p.col_idx)?;
                    return Some(VecPred::ColConst { slot, cond: p.cond });
                }
                if let Some(rop) = binop_to_raw(op) {
                    if let Some(ci) = ex::try_resolve_col(left, self.scope)
                        && let Some(lit) = eval_const(right)
                        && let Some(fp) = self.try_f64_const_pred(ci, rop, lit)
                    {
                        return Some(fp);
                    }
                    if let Some(ci) = ex::try_resolve_col(right, self.scope)
                        && let Some(lit) = eval_const(left)
                        && let Some(fp) = self.try_f64_const_pred(ci, rop.flip(), lit)
                    {
                        return Some(fp);
                    }
                }
                None
            }
            Expr::Between { expr: target, negated: false, low, high } => {
                let mut raw = Vec::new();
                if try_extract_atom(e, self.schema, self.scope, &mut raw) && raw.len() == 1 {
                    let p = raw.pop().unwrap();
                    let slot = self.ensure_col_slot(p.col_idx)?;
                    return Some(VecPred::ColConst { slot, cond: p.cond });
                }
                let (Some(ci), Some(lo), Some(hi)) = (
                    ex::try_resolve_col(target, self.scope),
                    eval_const(low),
                    eval_const(high),
                ) else {
                    return None;
                };
                let p_lo = self.try_f64_const_pred(ci, RawCmpOp::GtEq, lo)?;
                let p_hi = self.try_f64_const_pred(ci, RawCmpOp::LtEq, hi)?;
                Some(VecPred::And(Box::new(p_lo), Box::new(p_hi)))
            }
            other => {
                let mut raw = Vec::new();
                if try_extract_atom(other, self.schema, self.scope, &mut raw) && raw.len() == 1 {
                    let p = raw.pop().unwrap();
                    let slot = self.ensure_col_slot(p.col_idx)?;
                    return Some(VecPred::ColConst { slot, cond: p.cond });
                }
                None
            }
        }
    }
    fn compile_expr(&mut self, e: &Expr) -> Option<usize> {
        self.compile_expr_masked(e, 0)
    }
    fn compile_expr_masked(&mut self, e: &Expr, mask_id: usize) -> Option<usize> {
        match e {
            Expr::Nested(i) | Expr::UnaryOp { op: UO::Plus, expr: i } => self.compile_expr_masked(i, mask_id),
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                let slot = self.ensure_col_slot(ex::try_resolve_col(e, self.scope)?)?;
                match self.slot_kinds[slot] {
                    ColKind::Int64 => Some(self.intern(VecExprOp::Col(slot), VecValType::Int64, mask_id, true, false)),
                    ColKind::Dec128 { scale } => Some(self.intern(VecExprOp::Col(slot), VecValType::Dec128 { scale }, mask_id, true, false)),
                    ColKind::Float64 => Some(self.intern(VecExprOp::Col(slot), VecValType::Float64, mask_id, true, false)),
                    _ => None,
                }
            }
            Expr::Value(_) => match eval_const(e)? {
                Datum::Int64(v) => Some(self.intern(VecExprOp::ConstI64(v), VecValType::Int64, mask_id, true, false)),
                Datum::Decimal(d) if d.scale() <= 18 => Some(self.intern(
                    VecExprOp::ConstDec(d.mantissa(), d.scale() as u8),
                    VecValType::Dec128 { scale: d.scale() as u8 },
                    mask_id,
                    true,
                    false,
                )),
                Datum::Float64(f) => Some(self.intern(VecExprOp::ConstF64(f.to_bits()), VecValType::Float64, mask_id, true, false)),
                _ => None,
            },
            Expr::UnaryOp { op: UO::Minus, expr } => {
                let c = self.compile_expr_masked(expr, mask_id)?;
                let cn = self.nodes[c];
                if cn.mixed_float_case {
                    return None;
                }
                Some(self.intern(VecExprOp::Neg(c), cn.val_ty, mask_id, cn.uniform_scale, false))
            }
            Expr::BinaryOp { left, op, right } => {
                let (l, r) = (
                    self.compile_expr_masked(left, mask_id)?,
                    self.compile_expr_masked(right, mask_id)?,
                );
                let (ln, rn) = (self.nodes[l], self.nodes[r]);
                if ln.mixed_float_case || rn.mixed_float_case {
                    return None;
                }
                let any_float = ln.val_ty.is_float() || rn.val_ty.is_float();
                let any_dec = ln.val_ty.is_dec() || rn.val_ty.is_dec();
                let uniform = ln.uniform_scale && rn.uniform_scale;
                match op {
                    BO::Plus => {
                        let (a, b) = if l <= r { (l, r) } else { (r, l) };
                        let val_ty = if any_float {
                            VecValType::Float64
                        } else if any_dec {
                            let scale = ln.val_ty.scale().max(rn.val_ty.scale());
                            if scale > 28 { return None; }
                            VecValType::Dec128 { scale }
                        } else {
                            VecValType::Int64
                        };
                        Some(self.intern(VecExprOp::Add(a, b), val_ty, mask_id, any_float || uniform, false))
                    }
                    BO::Minus => {
                        let val_ty = if any_float {
                            VecValType::Float64
                        } else if any_dec {
                            let scale = ln.val_ty.scale().max(rn.val_ty.scale());
                            if scale > 28 { return None; }
                            VecValType::Dec128 { scale }
                        } else {
                            VecValType::Int64
                        };
                        Some(self.intern(VecExprOp::Sub(l, r), val_ty, mask_id, any_float || uniform, false))
                    }
                    BO::Multiply => {
                        let (a, b) = if l <= r { (l, r) } else { (r, l) };
                        let val_ty = if any_float {
                            VecValType::Float64
                        } else if any_dec {
                            let scale = ln.val_ty.scale().checked_add(rn.val_ty.scale())?;
                            if scale > 28 { return None; }
                            VecValType::Dec128 { scale }
                        } else {
                            VecValType::Int64
                        };
                        Some(self.intern(VecExprOp::Mul(a, b), val_ty, mask_id, any_float || uniform, false))
                    }
                    BO::Divide => {
                        if any_float {
                            Some(self.intern(VecExprOp::Div(l, r), VecValType::Float64, mask_id, true, false))
                        } else {
                            if !ln.uniform_scale {
                                return None;
                            }
                            let res_scale = u32::from(ln.val_ty.scale())
                                .saturating_add(u32::from(self.div_inc))
                                .min(30);
                            if res_scale > 28 {
                                return None;
                            }
                            self.mark_exact_scale_sources(l);
                            Some(self.intern(
                                VecExprOp::Div(l, r),
                                VecValType::Dec128 { scale: res_scale as u8 },
                                mask_id,
                                true,
                                false,
                            ))
                        }
                    }
                    _ => None,
                }
            }
            Expr::Case { operand, conditions, else_result, .. } if !conditions.is_empty() => {
                let mut rem_mask = mask_id;
                let mut branches = Vec::with_capacity(conditions.len());
                for cw in conditions {
                    let pred = match operand {
                        None => self.compile_pred(&cw.condition)?,
                        Some(op_e) => {
                            let eq_e = Expr::BinaryOp {
                                left: op_e.clone(),
                                op: BO::Eq,
                                right: Box::new(cw.condition.clone()),
                            };
                            self.compile_pred(&eq_e)?
                        }
                    };
                    let pred_idx = self.preds.len();
                    self.preds.push(pred);
                    let then_mask = self.masks.len();
                    self.masks.push(MaskOp::WhenTrue { parent: rem_mask, pred_idx });
                    let then_id = self.compile_expr_masked(&cw.result, then_mask)?;
                    branches.push((pred_idx, then_id, rem_mask));
                    let next_rem = self.masks.len();
                    self.masks.push(MaskOp::WhenNotTrue { parent: rem_mask, pred_idx });
                    rem_mask = next_rem;
                }
                let mut cur_else = match else_result {
                    None => None,
                    Some(ee) => {
                        if matches!(eval_const(ee), Some(Datum::Null)) {
                            None
                        } else {
                            Some(self.compile_expr_masked(ee, rem_mask)?)
                        }
                    }
                };
                for (pred_idx, then_id, branch_mask) in branches.into_iter().rev() {
                    let tn = self.nodes[then_id];
                    let (val_ty, uniform_scale, mixed_float_case) = match cur_else {
                        Some(eid) => {
                            let en = self.nodes[eid];
                            let mixed = tn.mixed_float_case
                                || en.mixed_float_case
                                || (tn.val_ty.is_float() != en.val_ty.is_float());
                            if tn.val_ty.is_float() || en.val_ty.is_float() {
                                (VecValType::Float64, !mixed, mixed)
                            } else if tn.val_ty.is_dec() || en.val_ty.is_dec() {
                                let scale = tn.val_ty.scale().max(en.val_ty.scale());
                                if scale > 28 { return None; }
                                (
                                    VecValType::Dec128 { scale },
                                    tn.uniform_scale && en.uniform_scale && tn.val_ty == en.val_ty,
                                    false,
                                )
                            } else {
                                (VecValType::Int64, tn.uniform_scale && en.uniform_scale, false)
                            }
                        }
                        None => (tn.val_ty, tn.uniform_scale, tn.mixed_float_case),
                    };
                    let cid = self.intern(
                        VecExprOp::CaseWhen { pred_idx, then_id, else_id: cur_else },
                        val_ty,
                        branch_mask,
                        uniform_scale,
                        mixed_float_case,
                    );
                    cur_else = Some(cid);
                }
                cur_else
            }
            _ => None,
        }
    }
}

fn split_and_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Nested(inner) => split_and_conjuncts(inner, out),
        Expr::BinaryOp { left, op: BO::And, right } => {
            split_and_conjuncts(left, out);
            split_and_conjuncts(right, out);
        }
        other => out.push(other),
    }
}

pub fn try_compile_vec_agg(schema: &TableSchema, plan: &PartialAggPlan) -> Option<VecAggProgram> {
    if schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored))
        || plan.group_by_sql.len() > MAX_VEC_GROUP_COLS
    {
        return None;
    }
    let scope = table_scope(schema, plan.table_alias.as_deref());
    let div_inc = crate::session::div_precision_increment().min(30);
    let err_div_by_zero = crate::session::error_for_division_by_zero_active();
    let mut b = DagBuilder::new(schema, &scope, div_inc);

    let mut raw_preds_vec = Vec::new();
    let mut row_pred_tree: Option<VecPred> = None;
    if let Some(ref wsql) = plan.where_sql {
        let we = parse_single_expr(wsql).ok()?;
        let mut terms = Vec::new();
        split_and_conjuncts(we.as_ref(), &mut terms);
        for term in terms {
            let before = raw_preds_vec.len();
            if try_extract_conjuncts(term, schema, &scope, &mut raw_preds_vec) {
                continue;
            }
            raw_preds_vec.truncate(before);
            let vp = b.compile_pred(term)?;
            row_pred_tree = Some(match row_pred_tree {
                None => vp,
                Some(prev) => VecPred::And(Box::new(prev), Box::new(vp)),
            });
        }
    }
    raw_preds_vec.sort_by_key(|p| p.col_idx);
    let max_raw_col = raw_preds_vec.last().map_or(0, |p| p.col_idx);
    let raw_preds = ExtractedRawPreds {
        fully_covered: row_pred_tree.is_none(),
        max_col: max_raw_col,
        preds: raw_preds_vec,
    };
    let mut extra_zone_preds = Vec::new();
    if let Some(ref rp) = row_pred_tree {
        collect_f64_zone_preds(rp, &b.slot_to_col, &mut extra_zone_preds);
    }
    let row_pred = row_pred_tree.map(|p| {
        let idx = b.preds.len();
        b.preds.push(p);
        idx
    });

    let mut group_slots = Vec::with_capacity(plan.group_by_sql.len());
    for gsql in &plan.group_by_sql {
        let ge = parse_single_expr(gsql).ok()?;
        let slot = b.ensure_col_slot(ex::try_resolve_col(ge.as_ref(), &scope)?)?;
        group_slots.push(slot);
    }

    let mut agg_kinds = Vec::with_capacity(plan.agg_items.len());
    for item in &plan.agg_items {
        let compile_val_agg = |b: &mut DagBuilder<'_>, expr_sql: &str| -> Option<usize> {
            let nid = b.compile_expr(parse_single_expr(expr_sql).ok()?.as_ref())?;
            (!b.nodes[nid].mixed_float_case).then_some(nid)
        };
        let k = match &item.op {
            PartialAggOp::CountStar => VecAggKind::CountStar,
            PartialAggOp::CountExpr { expr_sql, distinct: false } => VecAggKind::CountExpr(b.compile_expr(parse_single_expr(expr_sql).ok()?.as_ref())?),
            PartialAggOp::Sum { expr_sql, distinct: false } => VecAggKind::Sum(compile_val_agg(&mut b, expr_sql)?),
            PartialAggOp::Avg { expr_sql, distinct: false } => VecAggKind::Avg(compile_val_agg(&mut b, expr_sql)?),
            PartialAggOp::Min { expr_sql } => VecAggKind::Min(compile_val_agg(&mut b, expr_sql)?),
            PartialAggOp::Max { expr_sql } => VecAggKind::Max(compile_val_agg(&mut b, expr_sql)?),
            _ => return None,
        };
        agg_kinds.push(k);
    }

    // Constant-argument aggregates (`SUM(1)`, `AVG(5)`, `MIN(10)`) have zero referenced columns
    // (`slot_kinds.is_empty()`), which would skip `flush_batch` and return NULL; fall back to
    // the exact scalar path unless every aggregate is `COUNT(*)`.
    if b.slot_kinds.is_empty() && !agg_kinds.iter().all(|k| matches!(k, VecAggKind::CountStar)) {
        return None;
    }

    let mut need_mask = vec![false; schema.columns.len()];
    let mut active_cols = Vec::with_capacity(b.slot_kinds.len());
    let mut max_needed_col = 0usize;
    for (ci, &slot) in b.col_to_slot.iter().enumerate() {
        if slot != usize::MAX {
            need_mask[ci] = true;
            active_cols.push((ci, slot));
            max_needed_col = max_needed_col.max(ci);
        }
    }
    let max_scan_col = if raw_preds.is_empty() { max_needed_col } else { max_needed_col.max(raw_preds.max_col) };
    Some(VecAggProgram {
        raw_preds,
        extra_zone_preds,
        need_mask,
        max_scan_col,
        col_to_slot: b.col_to_slot,
        active_cols,
        slot_kinds: b.slot_kinds,
        slot_exact_scale: b.slot_exact_scale,
        group_slots,
        preds: b.preds,
        masks: b.masks,
        row_pred,
        nodes: b.nodes,
        agg_kinds,
        div_inc,
        err_div_by_zero,
    })
}

// ---------------------------------------------------------------------------
// 4. Vectorized batch accumulator & fused single-pass execution loop
// ---------------------------------------------------------------------------

enum NodeValBuf {
    Fixed { vals: Vec<i128>, valid: Vec<bool>, has_nulls: bool },
    Float { vals: Vec<f64>, valid: Vec<bool>, has_nulls: bool },
}
enum FloatSrc<'a> {
    F64(&'a [f64]),
    I64(&'a [i128]),
    Dec(&'a [i128], u8),
}
impl FloatSrc<'_> {
    #[inline]
    fn get(&self, i: usize) -> DbResult<f64> {
        match *self {
            Self::F64(v) => Ok(v[i]),
            Self::I64(v) => Ok(v[i] as f64),
            Self::Dec(v, scale) => dec128_to_f64_exact(v[i], scale),
        }
    }
}
impl NodeValBuf {
    fn new(val_ty: VecValType) -> Self {
        match val_ty {
            VecValType::Float64 => Self::Float {
                vals: Vec::with_capacity(VEC_BATCH_CAP),
                valid: Vec::with_capacity(VEC_BATCH_CAP),
                has_nulls: false,
            },
            VecValType::Int64 | VecValType::Dec128 { .. } => Self::Fixed {
                vals: Vec::with_capacity(VEC_BATCH_CAP),
                valid: Vec::with_capacity(VEC_BATCH_CAP),
                has_nulls: false,
            },
        }
    }
    #[inline]
    fn validity(&self) -> (&[bool], bool) {
        match self {
            Self::Fixed { valid, has_nulls, .. } | Self::Float { valid, has_nulls, .. } => (valid, *has_nulls),
        }
    }
    #[inline]
    fn as_fixed(&self) -> (&[i128], &[bool], bool) {
        match self {
            Self::Fixed { vals, valid, has_nulls } => (vals, valid, *has_nulls),
            Self::Float { .. } => unreachable!("expected fixed node value buffer"),
        }
    }
    #[inline]
    fn as_fixed_mut(&mut self) -> (&mut Vec<i128>, &mut Vec<bool>, &mut bool) {
        match self {
            Self::Fixed { vals, valid, has_nulls } => (vals, valid, has_nulls),
            Self::Float { .. } => unreachable!("expected fixed node value buffer"),
        }
    }
    #[inline]
    fn as_float_mut(&mut self) -> (&mut Vec<f64>, &mut Vec<bool>, &mut bool) {
        match self {
            Self::Float { vals, valid, has_nulls } => (vals, valid, has_nulls),
            Self::Fixed { .. } => unreachable!("expected float node value buffer"),
        }
    }
    #[inline]
    fn as_float_src(&self, val_ty: VecValType) -> (FloatSrc<'_>, &[bool], bool) {
        match (self, val_ty) {
            (Self::Float { vals, valid, has_nulls }, VecValType::Float64) => (FloatSrc::F64(vals), valid, *has_nulls),
            (Self::Fixed { vals, valid, has_nulls }, VecValType::Int64) => (FloatSrc::I64(vals), valid, *has_nulls),
            (Self::Fixed { vals, valid, has_nulls }, VecValType::Dec128 { scale }) => (FloatSrc::Dec(vals, scale), valid, *has_nulls),
            _ => unreachable!("node buffer kind mismatch"),
        }
    }
}

#[derive(Clone)]
enum VecAcc {
    Count(u64),
    SumI128 { sum: i128, overflow: Option<NumSum>, count: u64 },
    SumDec128 { sum: i128, overflow: Option<NumSum>, count: u64, scale: u8 },
    SumF64 { sum: f64, count: u64 },
    ExtI64 { val: Option<i64>, is_max: bool },
    ExtDec { val: Option<i128>, scale: u8, is_max: bool },
    ExtF64 { val: Option<f64>, is_max: bool },
}
impl VecAcc {
    fn new(kind: VecAggKind, nodes: &[VecExprNode]) -> Self {
        match kind {
            VecAggKind::CountStar | VecAggKind::CountExpr(_) => Self::Count(0),
            VecAggKind::Sum(nid) | VecAggKind::Avg(nid) => match nodes[nid].val_ty {
                VecValType::Int64 => Self::SumI128 { sum: 0, overflow: None, count: 0 },
                VecValType::Dec128 { scale } => Self::SumDec128 { sum: 0, overflow: None, count: 0, scale },
                VecValType::Float64 => Self::SumF64 { sum: 0.0, count: 0 },
            },
            VecAggKind::Min(nid) | VecAggKind::Max(nid) => {
                let is_max = matches!(kind, VecAggKind::Max(_));
                match nodes[nid].val_ty {
                    VecValType::Int64 => Self::ExtI64 { val: None, is_max },
                    VecValType::Dec128 { scale } => Self::ExtDec { val: None, scale, is_max },
                    VecValType::Float64 => Self::ExtF64 { val: None, is_max },
                }
            }
        }
    }
    #[inline]
    fn add_val(&mut self, v: i128) -> DbResult<()> {
        match self {
            Self::Count(c) => *c += 1,
            Self::SumI128 { sum, overflow, count } => {
                *count += 1;
                if let Some(s) = sum.checked_add(v) { *sum = s; } else {
                    let next = NumSum::Wide((BigDecimal::from(*sum) + BigDecimal::from(v)).to_plain_string());
                    *overflow = Some(match overflow.take() { Some(p) => merge_num_sum(p, next), None => next });
                    *sum = 0;
                }
            }
            Self::SumDec128 { sum, overflow, count, scale } => {
                *count += 1;
                if let Some(s) = sum.checked_add(v) { *sum = s; } else {
                    let next = NumSum::Wide(BigDecimal::new(BigInt::from(*sum) + BigInt::from(v), *scale as i64).to_plain_string());
                    *overflow = Some(match overflow.take() { Some(p) => merge_num_sum(p, next), None => next });
                    *sum = 0;
                }
            }
            // Bug B1 fix: NEVER silently truncate `i128 as i64`! Overflow falls back cleanly to exact Datum.
            Self::ExtI64 { val, is_max } => {
                let v64 = i64::try_from(v).map_err(|_| DbError::DataOutOfRange("i64 extrema overflow in vectorized agg".into()))?;
                *val = Some(match *val { None => v64, Some(cur) => if *is_max { cur.max(v64) } else { cur.min(v64) } });
            }
            Self::ExtDec { val, is_max, .. } => {
                *val = Some(match *val { None => v, Some(cur) => if *is_max { cur.max(v) } else { cur.min(v) } });
            }
            Self::SumF64 { .. } | Self::ExtF64 { .. } => unreachable!("fixed value fed to float accumulator"),
        }
        Ok(())
    }
    #[inline]
    fn add_f64(&mut self, v: f64) {
        match self {
            Self::Count(c) => *c += 1,
            Self::SumF64 { sum, count } => {
                if *count == 0 {
                    *sum = v;
                } else {
                    *sum += v;
                }
                *count += 1;
            }
            Self::ExtF64 { val, is_max } => {
                let want = if *is_max { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less };
                if val.is_none_or(|cur| cmp_f64_sql(v, cur) == want) {
                    *val = Some(v);
                }
            }
            _ => unreachable!("float value fed to fixed accumulator"),
        }
    }
    /// Vectorized slice reduction hoisting enum dispatch outside the `1024`-element loop!
    #[inline]
    fn add_slice(&mut self, vals: &[i128]) -> DbResult<()> {
        match self {
            Self::Count(c) => *c += vals.len() as u64,
            Self::SumI128 { sum, count, .. } | Self::SumDec128 { sum, count, .. } => {
                // Fast tight i128 sum; on rare overflow fall back to per-element checked path.
                let mut acc = *sum;
                let mut ok = true;
                for &v in vals {
                    if let Some(s) = acc.checked_add(v) { acc = s; } else { ok = false; break; }
                }
                if ok { *sum = acc; *count += vals.len() as u64; } else {
                    for &v in vals { self.add_val(v)?; }
                }
            }
            Self::ExtI64 { val, is_max } => {
                if let Some((&first, rest)) = vals.split_first() {
                    let (mut lo, mut hi) = (first, first);
                    for &v in rest {
                        if v < lo { lo = v; }
                        if v > hi { hi = v; }
                    }
                    // Verify ALL elements fit i64 (Bug B1 invariant) before committing!
                    let (lo64, hi64) = (
                        i64::try_from(lo).map_err(|_| DbError::DataOutOfRange("i64 extrema overflow in vectorized agg".into()))?,
                        i64::try_from(hi).map_err(|_| DbError::DataOutOfRange("i64 extrema overflow in vectorized agg".into()))?,
                    );
                    let cand = if *is_max { hi64 } else { lo64 };
                    *val = Some(match *val { None => cand, Some(cur) => if *is_max { cur.max(cand) } else { cur.min(cand) } });
                }
            }
            Self::ExtDec { val, is_max, .. } => {
                if let Some((&first, rest)) = vals.split_first() {
                    let mut cur = match *val {
                        None => first,
                        Some(prev) => if *is_max { prev.max(first) } else { prev.min(first) },
                    };
                    if *is_max { for &v in rest { if v > cur { cur = v; } } }
                    else { for &v in rest { if v < cur { cur = v; } } }
                    *val = Some(cur);
                }
            }
            Self::SumF64 { .. } | Self::ExtF64 { .. } => unreachable!("fixed slice fed to float accumulator"),
        }
        Ok(())
    }
    #[inline]
    fn add_f64_slice(&mut self, vals: &[f64]) {
        match self {
            Self::Count(c) => *c += vals.len() as u64,
            Self::SumF64 { sum, count } => {
                if let Some((&first, rest)) = vals.split_first() {
                    let mut acc = if *count == 0 { first } else { *sum + first };
                    for &v in rest {
                        acc += v;
                    }
                    *sum = acc;
                    *count += vals.len() as u64;
                }
            }
            Self::ExtF64 { val, is_max } => {
                if let Some((&first, rest)) = vals.split_first() {
                    let want = if *is_max { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less };
                    let mut cur = match *val {
                        None => first,
                        Some(prev) => if cmp_f64_sql(first, prev) == want { first } else { prev },
                    };
                    for &v in rest {
                        if cmp_f64_sql(v, cur) == want {
                            cur = v;
                        }
                    }
                    *val = Some(cur);
                }
            }
            _ => unreachable!("float slice fed to fixed accumulator"),
        }
    }
    fn into_wire(self) -> PartialAggState {
        match self {
            Self::Count(c) => PartialAggState::Count(c),
            Self::SumI128 { sum, overflow, count } => {
                if count == 0 { return PartialAggState::SumAvg { sum: None, count: 0 }; }
                let ns = match overflow { None => NumSum::Int(sum), Some(ov) => merge_num_sum(ov, NumSum::Int(sum)) };
                PartialAggState::SumAvg { sum: Some(ns), count }
            }
            Self::SumDec128 { sum, overflow, count, scale } => {
                if count == 0 { return PartialAggState::SumAvg { sum: None, count: 0 }; }
                let base = match Decimal::try_from_i128_with_scale(sum, scale as u32) {
                    Ok(d) => NumSum::Dec(d),
                    Err(_) => NumSum::Wide(BigDecimal::new(BigInt::from(sum), scale as i64).to_plain_string()),
                };
                let ns = match overflow { None => base, Some(ov) => merge_num_sum(ov, base) };
                PartialAggState::SumAvg { sum: Some(ns), count }
            }
            Self::SumF64 { sum, count } => {
                if count == 0 { return PartialAggState::SumAvg { sum: None, count: 0 }; }
                PartialAggState::SumAvg { sum: Some(NumSum::F64(sum)), count }
            }
            Self::ExtI64 { val, is_max } => PartialAggState::Ext { val: val.map(Datum::Int64), is_max },
            Self::ExtDec { val, scale, is_max } => PartialAggState::Ext {
                val: val.map(|m| match Decimal::try_from_i128_with_scale(m, scale as u32) {
                    Ok(d) => Datum::Decimal(d),
                    Err(_) => Datum::exact_decimal(BigDecimal::new(BigInt::from(m), scale as i64)),
                }),
                is_max,
            },
            Self::ExtF64 { val, is_max } => PartialAggState::Ext { val: val.map(Datum::Float64), is_max },
        }
    }
}

fn merge_num_sum(a: NumSum, b: NumSum) -> NumSum {
    let mut sa = PartialAggState::SumAvg { sum: Some(a), count: 1 };
    sa.merge_from(PartialAggState::SumAvg { sum: Some(b), count: 1 });
    match sa { PartialAggState::SumAvg { sum: Some(s), .. } => s, _ => NumSum::Int(0) }
}

struct FallbackAggExec {
    scope: RowScope,
    we: Option<Arc<Expr>>,
    cw: Option<CompiledPred>,
    gb_c: Vec<Collation>,
    gb_steps: Vec<EvalStep>,
    agg_c: Vec<Collation>,
    agg_steps: Vec<Option<EvalStep>>,
    has_virt: bool,
    gtab: GroupTable,
    row_buf: Vec<Datum>,
    blob_buf: Vec<(usize, simpledb_common::codec::BlobRef)>,
    gv_buf: Vec<Datum>,
    gk_buf: Vec<crate::expr::EqKey>,
}

impl FallbackAggExec {
    fn compile(schema: &TableSchema, plan: &PartialAggPlan) -> DbResult<Self> {
        let scope = table_scope(schema, plan.table_alias.as_deref());
        let we = plan.where_sql.as_deref().map(parse_single_expr).transpose()?;
        let cw = we.as_ref().and_then(|e| CompiledPred::try_compile(e, &scope));
        let gb_es: Vec<_> = plan.group_by_sql.iter().map(|s| parse_single_expr(s)).collect::<DbResult<_>>()?;
        let gb_c: Vec<_> = gb_es.iter().map(|e| ex::expr_collation(e, &scope)).collect();
        let gb_steps: Vec<_> = gb_es.iter().map(|e| EvalStep::compile(e, &scope)).collect();
        let agg_es: Vec<_> = plan
            .agg_items
            .iter()
            .map(|i| i.op.parts().map(|(_, e, _)| parse_single_expr(e)).transpose())
            .collect::<DbResult<_>>()?;
        let agg_c: Vec<_> = agg_es
            .iter()
            .map(|e| e.as_ref().map_or(Collation::Utf8mb4Bin, |x| ex::expr_collation(x, &scope)))
            .collect();
        let agg_steps: Vec<_> = agg_es.iter().map(|oe| oe.as_ref().map(|e| EvalStep::compile(e, &scope))).collect();
        let has_virt = schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored));
        Ok(Self {
            scope,
            we,
            cw,
            gb_c,
            gb_steps,
            agg_c,
            agg_steps,
            has_virt,
            gtab: GroupTable::new(),
            row_buf: Vec::with_capacity(schema.columns.len()),
            blob_buf: Vec::new(),
            gv_buf: Vec::with_capacity(plan.group_by_sql.len()),
            gk_buf: Vec::with_capacity(plan.group_by_sql.len()),
        })
    }
}

pub struct VecAggWorker<'a> {
    prog: &'a VecAggProgram,
    schema: &'a TableSchema,
    plan: &'a PartialAggPlan,
    cols: Vec<ColVec>,
    batch_len: usize,
    arena_charged_bytes: u64,
    /// Typed value buffers per CSE node (`Fixed` for Int64/Dec128, `Float` for Float64).
    node_vals: Vec<NodeValBuf>,
    /// Reusable 3-valued predicate buffers (`0=False, 1=True, 2=Null`) per `prog.preds` entry.
    pred_bufs: Vec<Vec<u8>>,
    /// Reusable short-circuit active-row masks per `prog.masks` entry (used when `CASE WHEN` is present).
    mask_bufs: Vec<Vec<u8>>,
    global_accs: Vec<VecAcc>,
    global_seen: bool,
    /// Group key lookup index (`Small` stack-inlined for `<= 4` cols; `Multi` boxed slice for `5..=64` cols).
    group_index: GroupKeyIndex,
    groups: Vec<(Vec<Datum>, Vec<VecAcc>)>,
    row_gids: Vec<usize>,
    fallback_rows: Vec<Vec<u8>>,
    fallback_bytes: u64,
    fallback: Option<FallbackAggExec>,
    pax_sel: Vec<u32>,
    pax_fb: Vec<u32>,
    pax_scratch: Vec<u8>,
    div_by_zero_warnings: u64,
    fallback_warnings: Vec<SqlWarning>,
    pub rows_scanned: u64,
    pub rows_prefiltered: u64,
    pub rows_decoded: u64,
}

#[inline]
fn extract_key_atom(col: &ColVec, row_i: usize) -> DbResult<KeyAtom> {
    Ok(match col {
        ColVec::Int64 { vals, valid, has_nulls } => {
            if !*has_nulls || valid[row_i] { KeyAtom::I64(vals[row_i]) } else { KeyAtom::Null }
        }
        ColVec::UInt64 { vals, valid, has_nulls } => {
            if !*has_nulls || valid[row_i] { KeyAtom::U64(vals[row_i]) } else { KeyAtom::Null }
        }
        ColVec::Float64 { vals, valid, has_nulls } => {
            if !*has_nulls || valid[row_i] { KeyAtom::F64(canonical_f64_bits(vals[row_i])) } else { KeyAtom::Null }
        }
        ColVec::Date { vals, valid, has_nulls } => {
            if !*has_nulls || valid[row_i] { KeyAtom::Date(vals[row_i]) } else { KeyAtom::Null }
        }
        ColVec::Timestamp { vals, valid, has_nulls } => {
            if !*has_nulls || valid[row_i] { KeyAtom::Timestamp(vals[row_i]) } else { KeyAtom::Null }
        }
        ColVec::Bool { vals, valid, has_nulls } => {
            if !*has_nulls || valid[row_i] { KeyAtom::Bool(vals[row_i]) } else { KeyAtom::Null }
        }
        ColVec::Dec128 { vals, valid, scale, has_nulls, .. } => {
            if !*has_nulls || valid[row_i] { KeyAtom::Dec128(vals[row_i], *scale) } else { KeyAtom::Null }
        }
        ColVec::Str { arena, spans, valid, ascii_ci, pad_space, has_nulls } => {
            if !*has_nulls || valid[row_i] {
                let (s, l) = spans[row_i];
                let sl = &arena[s as usize..(s + l) as usize];
                str_bytes_to_key_atom(sl, *ascii_ci, *pad_space)
                    .ok_or_else(|| DbError::DataOutOfRange("non-ASCII in vec Str".into()))?
            } else {
                KeyAtom::Null
            }
        }
    })
}

fn materialize_group_row(cols: &[ColVec], group_slots: &[usize], row_i: usize) -> DbResult<Vec<Datum>> {
    let mut orig_gv = Vec::with_capacity(group_slots.len());
    for &slot in group_slots {
        let d = match &cols[slot] {
            ColVec::Int64 { vals, valid, has_nulls } => {
                if !*has_nulls || valid[row_i] { Datum::Int64(vals[row_i]) } else { Datum::Null }
            }
            ColVec::UInt64 { vals, valid, has_nulls } => {
                if !*has_nulls || valid[row_i] { Datum::UInt64(vals[row_i]) } else { Datum::Null }
            }
            ColVec::Float64 { vals, valid, has_nulls } => {
                if !*has_nulls || valid[row_i] { Datum::Float64(vals[row_i]) } else { Datum::Null }
            }
            ColVec::Date { vals, valid, has_nulls } => {
                if !*has_nulls || valid[row_i] { Datum::Date(vals[row_i]) } else { Datum::Null }
            }
            ColVec::Timestamp { vals, valid, has_nulls } => {
                if !*has_nulls || valid[row_i] { Datum::Timestamp(vals[row_i]) } else { Datum::Null }
            }
            ColVec::Bool { vals, valid, has_nulls } => {
                if !*has_nulls || valid[row_i] { Datum::Bool(vals[row_i]) } else { Datum::Null }
            }
            ColVec::Dec128 { vals, valid, scale, has_nulls, .. } => {
                if !*has_nulls || valid[row_i] {
                    match Decimal::try_from_i128_with_scale(vals[row_i], *scale as u32) {
                        Ok(dec) => Datum::Decimal(dec),
                        Err(_) => Datum::exact_decimal(BigDecimal::new(BigInt::from(vals[row_i]), *scale as i64)),
                    }
                } else {
                    Datum::Null
                }
            }
            ColVec::Str { arena, spans, valid, has_nulls, .. } => {
                if !*has_nulls || valid[row_i] {
                    let (s, l) = spans[row_i];
                    let sl = &arena[s as usize..(s + l) as usize];
                    Datum::String(std::str::from_utf8(sl).map_err(|_| DbError::Corruption("invalid utf8 in row".into()))?.to_owned())
                } else {
                    Datum::Null
                }
            }
        };
        orig_gv.push(d);
    }
    Ok(orig_gv)
}

impl<'a> VecAggWorker<'a> {
    pub fn new(prog: &'a VecAggProgram, schema: &'a TableSchema, plan: &'a PartialAggPlan) -> Self {
        let group_index = if prog.group_slots.len() <= 4 {
            GroupKeyIndex::Small {
                small_keys: Vec::with_capacity(LINEAR_GROUP_MAX),
                map: FastMap::default(),
            }
        } else {
            GroupKeyIndex::Multi {
                scratch: Vec::with_capacity(prog.group_slots.len()),
                small_keys: Vec::with_capacity(LINEAR_GROUP_MAX),
                map: FastMap::default(),
            }
        };
        let mask_bufs = if prog.masks.len() > 1 {
            prog.masks.iter().map(|_| Vec::with_capacity(VEC_BATCH_CAP)).collect()
        } else {
            Vec::new()
        };
        Self {
            prog,
            schema,
            plan,
            cols: prog
                .slot_kinds
                .iter()
                .copied()
                .zip(prog.slot_exact_scale.iter().copied())
                .map(|(k, ex)| ColVec::new(k, ex))
                .collect(),
            batch_len: 0,
            arena_charged_bytes: 0,
            node_vals: prog.nodes.iter().map(|n| NodeValBuf::new(n.val_ty)).collect(),
            pred_bufs: prog.preds.iter().map(|_| Vec::with_capacity(VEC_BATCH_CAP)).collect(),
            mask_bufs,
            global_accs: prog.agg_kinds.iter().map(|&k| VecAcc::new(k, &prog.nodes)).collect(),
            global_seen: false,
            group_index,
            groups: Vec::new(),
            row_gids: Vec::with_capacity(VEC_BATCH_CAP),
            fallback_rows: Vec::new(),
            fallback_bytes: 0,
            fallback: None,
            pax_sel: Vec::with_capacity(512),
            pax_fb: Vec::new(),
            pax_scratch: Vec::with_capacity(256),
            div_by_zero_warnings: 0,
            fallback_warnings: Vec::new(),
            rows_scanned: 0,
            rows_prefiltered: 0,
            rows_decoded: 0,
        }
    }

    #[inline]
    fn max_arena_bytes(budget: &CellBudget) -> usize {
        (budget.remaining_bytes() as usize / 8).clamp(256 << 10, 4 << 20)
    }

    #[inline]
    fn sync_arena_charge(&mut self, budget: &mut CellBudget) -> DbResult<()> {
        let cur: u64 = self.cols.iter().map(ColVec::arena_cap_bytes).sum();
        if cur > self.arena_charged_bytes {
            let delta = cur - self.arena_charged_bytes;
            budget.charge_mem(delta)?;
            self.arena_charged_bytes = cur;
        }
        Ok(())
    }

    fn push_fallback(&mut self, raw: &[u8], budget: &mut CellBudget) -> DbResult<()> {
        const MAX_FALLBACK_BUF_BYTES: u64 = 2 << 20;
        let bytes = raw.len() as u64 + 32;
        budget.charge_mem(bytes)?;
        self.fallback_bytes += bytes;
        self.fallback_rows.push(raw.to_vec());
        if self.fallback_rows.len() >= VEC_BATCH_CAP || self.fallback_bytes >= MAX_FALLBACK_BUF_BYTES {
            self.flush_fallback(budget)?;
        }
        Ok(())
    }

    fn flush_fallback(&mut self, budget: &mut CellBudget) -> DbResult<()> {
        if self.fallback_rows.is_empty() {
            return Ok(());
        }
        if self.fallback.is_none() {
            self.fallback = Some(FallbackAggExec::compile(self.schema, self.plan)?);
        }
        let fb = self.fallback.as_mut().unwrap();
        let schema = self.schema;
        let plan = self.plan;
        // BUG-C6: Decode only referenced (group/agg/where) columns in fallback so unreferenced
        // out-of-line JSONB blobs never trigger spurious `Unsupported` errors.
        let fb_needed = (!fb.has_virt).then(|| {
            let mut m = self.prog.need_mask.clone();
            for p in &self.prog.raw_preds.preds {
                if p.col_idx < m.len() { m[p.col_idx] = true; }
            }
            m
        });
        let res = crate::session::with_captured_warnings(&mut self.fallback_warnings, || -> DbResult<()> {
            for (idx, raw) in self.fallback_rows.drain(..).enumerate() {
                budget.tick(idx)?;
                simpledb_common::codec::decode_row_into_slice(
                    &raw,
                    schema.columns.len(),
                    fb_needed.as_deref(),
                    &mut fb.row_buf,
                    &mut fb.blob_buf,
                )?;
                if !fb.blob_buf.is_empty() {
                    return Err(DbError::Unsupported("out-of-line JSONB blob requires async blob resolution".into()));
                }
                fb.row_buf.truncate(schema.columns.len());
                if fb.has_virt {
                    crate::row_io::populate_generated_columns(schema, &mut fb.row_buf)?;
                }
                let ok = fb.cw.as_ref().map_or_else(
                    || fb.we.as_deref().map_or(Ok(true), |w| ex::eval_predicate(w, &fb.row_buf, &fb.scope)),
                    |cp| cp.eval(&fb.row_buf),
                )?;
                if !ok {
                    continue;
                }
                fb.gv_buf.clear();
                for gs in &fb.gb_steps {
                    fb.gv_buf.push(gs.eval(&fb.row_buf, &fb.scope)?);
                }
                let sts = fb.gtab.get_or_insert_items(&fb.gv_buf, &mut fb.gk_buf, &fb.gb_c, &plan.agg_items, budget)?;
                for (st, (ae, &c)) in sts.iter_mut().zip(fb.agg_steps.iter().zip(&fb.agg_c)) {
                    match (ae, st) {
                        (Some(ae), st) => st.feed(&ae.eval(&fb.row_buf, &fb.scope)?, c, budget)?,
                        (None, AccState::Wire(PartialAggState::Count(n))) => *n += 1,
                        _ => {}
                    }
                }
            }
            Ok(())
        });
        self.fallback_rows.clear();
        budget.release_mem(std::mem::take(&mut self.fallback_bytes));
        res
    }

    /// SST v4 PAX zero-copy columnar feed: evaluates predicates directly on contiguous typed
    /// column arrays and gathers ONLY projected columns into `ColVec` (never touching unreferenced
    /// columns or reconstructing full rows on the fast path).
    pub fn feed_pax_block(
        &mut self,
        pax: &simpledb_storage::PaxBlock,
        rows: &[u32],
        budget: &mut CellBudget,
    ) -> DbResult<()> {
        use simpledb_storage::PaxColKind;
        if rows.is_empty() {
            return Ok(());
        }
        self.rows_scanned += rows.len() as u64;
        budget.tick(self.rows_scanned as usize)?;

        // Legacy short-row block: fall back cleanly per row so Bug B2 semantics are exact.
        if self.prog.raw_preds.preds.iter().any(|p| p.col_idx >= pax.col_count()) {
            let mut scratch = std::mem::take(&mut self.pax_scratch);
            for &ri in rows {
                pax.reconstruct_raw_row_into(ri as usize, &mut scratch)?;
                self.feed_raw_inner(&scratch, budget)?;
            }
            self.pax_scratch = scratch;
            return Ok(());
        }

        // Step 1: Columnar predicate pushdown directly on PAX streams (touching ONLY filter cols).
        let mut sel = std::mem::take(&mut self.pax_sel);
        let mut fb = std::mem::take(&mut self.pax_fb);
        sel.clear();
        fb.clear();
        sel.extend_from_slice(rows);

        let rejected = crate::cell_task::CompiledCellScan::filter_pax_preds(
            pax,
            &self.prog.raw_preds.preds,
            &mut sel,
            &mut fb,
        )?;
        self.rows_prefiltered += rejected as u64;

        // Step 2: Ungrouped COUNT(*) — O(1) without touching ANY value columns!
        if self.prog.slot_kinds.is_empty() && self.prog.agg_kinds.iter().all(|k| matches!(k, VecAggKind::CountStar)) {
            if !sel.is_empty() {
                self.rows_decoded += sel.len() as u64;
                self.global_seen = true;
                for acc in &mut self.global_accs {
                    if let VecAcc::Count(c) = acc {
                        *c += sel.len() as u64;
                    }
                }
            }
        } else if !sel.is_empty() {
            // Step 3: Projected-column-only vectorized gather into `self.cols`.
            let corrupt = |ci: usize| DbError::Corruption(format!("PAX column {ci} metadata/payload mismatch"));
            let direct_eligible = self.prog.active_cols.iter().all(|&(ci, slot)| {
                let Some(m) = pax.col_meta(ci) else { return false; };
                matches!(
                    (&self.cols[slot], m.kind),
                    (ColVec::Int64 { .. }, PaxColKind::I64 | PaxColKind::AllNull)
                        | (ColVec::UInt64 { .. }, PaxColKind::U64 | PaxColKind::AllNull)
                        | (ColVec::Float64 { .. }, PaxColKind::F64 | PaxColKind::AllNull)
                        | (ColVec::Date { .. }, PaxColKind::Date | PaxColKind::AllNull)
                        | (ColVec::Timestamp { .. }, PaxColKind::Timestamp | PaxColKind::AllNull)
                        | (ColVec::Bool { .. }, PaxColKind::Bool | PaxColKind::AllNull)
                        | (ColVec::Dec128 { exact_scale: false, .. }, PaxColKind::Decimal16 | PaxColKind::I64 | PaxColKind::AllNull)
                        | (ColVec::Dec128 { exact_scale: true, .. }, PaxColKind::Decimal16 | PaxColKind::AllNull)
                        | (ColVec::Str { .. }, PaxColKind::Str | PaxColKind::AllNull)
                )
            });
            if !direct_eligible {
                fb.extend_from_slice(&sel);
            } else {
                let mut idx = 0usize;
                while idx < sel.len() {
                    let room = VEC_BATCH_CAP.saturating_sub(self.batch_len).max(1);
                    let end = (idx + room).min(sel.len());
                    let chunk = &sel[idx..end];
                    idx = end;

                    let prev_len = self.batch_len;
                    let new_len = prev_len + chunk.len();
                    let mut chunk_ok = true;
                    macro_rules! gather_fixed {
                        ($ci:expr, $vals:expr, $valid:expr, $hn:expr, $zero:expr, $w:expr, $dec:expr) => {{
                            let (_, bm, data) = pax.fixed_col_raw($ci).ok_or_else(|| corrupt($ci))?;
                            if let Some(bm) = bm {
                                for &r in chunk {
                                    let ri = r as usize;
                                    if (bm[ri >> 3] & (1u8 << (ri & 7))) == 0 {
                                        $vals.push($zero); $valid.push(false); *$hn = true;
                                    } else {
                                        $vals.push($dec(&data[ri * $w..(ri + 1) * $w])); $valid.push(true);
                                    }
                                }
                            } else {
                                for &r in chunk { let ri = r as usize; $vals.push($dec(&data[ri * $w..(ri + 1) * $w])); }
                                $valid.resize(new_len, true);
                            }
                        }};
                    }
                    for &(ci, slot) in &self.prog.active_cols {
                        let kind = pax.col_meta(ci).ok_or_else(|| corrupt(ci))?.kind;
                        if kind == PaxColKind::AllNull {
                            self.cols[slot].fill_nulls(new_len);
                            continue;
                        }
                        match (&mut self.cols[slot], kind) {
                            (ColVec::Int64 { vals, valid, has_nulls }, PaxColKind::I64)
                            | (ColVec::Timestamp { vals, valid, has_nulls }, PaxColKind::Timestamp) =>
                                gather_fixed!(ci, vals, valid, has_nulls, 0i64, 8, |s: &[u8]| i64::from_le_bytes(s.try_into().unwrap())),
                            (ColVec::UInt64 { vals, valid, has_nulls }, PaxColKind::U64) =>
                                gather_fixed!(ci, vals, valid, has_nulls, 0u64, 8, |s: &[u8]| u64::from_le_bytes(s.try_into().unwrap())),
                            (ColVec::Float64 { vals, valid, has_nulls }, PaxColKind::F64) =>
                                gather_fixed!(ci, vals, valid, has_nulls, 0.0f64, 8, |s: &[u8]| f64::from_le_bytes(s.try_into().unwrap())),
                            (ColVec::Date { vals, valid, has_nulls }, PaxColKind::Date) =>
                                gather_fixed!(ci, vals, valid, has_nulls, 0i32, 4, |s: &[u8]| i32::from_le_bytes(s.try_into().unwrap())),
                            (ColVec::Bool { vals, valid, has_nulls }, PaxColKind::Bool) =>
                                gather_fixed!(ci, vals, valid, has_nulls, false, 1, |s: &[u8]| s[0] != 0),
                            (ColVec::Dec128 { vals, valid, scale, exact_scale, has_nulls }, PaxColKind::Decimal16) => {
                                let (_, bm, data) = pax.fixed_col_raw(ci).ok_or_else(|| corrupt(ci))?;
                                let sc = *scale;
                                let need_exact = *exact_scale;
                                for &r in chunk {
                                    let ri = r as usize;
                                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                                        vals.push(0); valid.push(false); *has_nulls = true;
                                    } else {
                                        let Some((m, ds)) = simpledb_common::codec::decode_raw_decimal_parts(data[ri * 16..ri * 16 + 16].try_into().unwrap()) else { chunk_ok = false; break; };
                                        let res = if ds == sc { Some(m) } else if !need_exact && ds < sc { m.checked_mul(POW10[(sc - ds) as usize]) } else { None };
                                        if let Some(am) = res { vals.push(am); valid.push(true); } else { chunk_ok = false; break; }
                                    }
                                }
                            }
                            (ColVec::Dec128 { vals, valid, scale, exact_scale: false, has_nulls }, PaxColKind::I64) => {
                                let (_, bm, data) = pax.fixed_col_raw(ci).ok_or_else(|| corrupt(ci))?;
                                let mult = POW10[*scale as usize];
                                for &r in chunk {
                                    let ri = r as usize;
                                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                                        vals.push(0); valid.push(false); *has_nulls = true;
                                    } else if let Some(am) = (i64::from_le_bytes(data[ri * 8..ri * 8 + 8].try_into().unwrap()) as i128).checked_mul(mult) {
                                        vals.push(am); valid.push(true);
                                    } else { chunk_ok = false; break; }
                                }
                            }
                            (ColVec::Str { arena, spans, valid, ascii_ci, has_nulls, .. }, PaxColKind::Str) => {
                                let (_, bm, offs, payload) = pax.var_col_raw(ci).ok_or_else(|| corrupt(ci))?;
                                let ci_flag = *ascii_ci;
                                let max_arena = Self::max_arena_bytes(budget);
                                for &r in chunk {
                                    let ri = r as usize;
                                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                                        spans.push((arena.len() as u32, 0)); valid.push(false); *has_nulls = true;
                                    } else {
                                        let s = u32::from_le_bytes(offs[ri * 4..ri * 4 + 4].try_into().unwrap()) as usize;
                                        let e = u32::from_le_bytes(offs[(ri + 1) * 4..(ri + 2) * 4].try_into().unwrap()) as usize;
                                        let sl = &payload[s..e];
                                        if (ci_flag && !sl.is_ascii()) || arena.len().saturating_add(sl.len()) > max_arena {
                                            chunk_ok = false; break;
                                        }
                                        let start = arena.len() as u32;
                                        arena.extend_from_slice(sl); spans.push((start, sl.len() as u32)); valid.push(true);
                                    }
                                }
                            }
                            _ => { chunk_ok = false; }
                        }
                        if !chunk_ok { break; }
                    }

                    if chunk_ok {
                        self.sync_arena_charge(budget)?;
                        self.rows_decoded += chunk.len() as u64;
                        self.batch_len = prev_len + chunk.len();
                        if self.batch_len >= VEC_BATCH_CAP {
                            self.flush_batch(budget)?;
                        }
                    } else {
                        for c in &mut self.cols {
                            c.truncate(prev_len);
                        }
                        fb.extend_from_slice(chunk);
                    }
                }
            }
        }

        // Route any NeedsFallback rows through exact raw evaluation.
        if !fb.is_empty() {
            let mut scratch = std::mem::take(&mut self.pax_scratch);
            for &ri in &fb {
                pax.reconstruct_raw_row_into(ri as usize, &mut scratch)?;
                self.feed_raw_inner(&scratch, budget)?;
            }
            self.pax_scratch = scratch;
        }
        self.pax_sel = sel;
        self.pax_fb = fb;
        Ok(())
    }

    #[inline]
    pub fn feed_raw(&mut self, raw: &[u8], budget: &mut CellBudget) -> DbResult<()> {
        self.rows_scanned += 1;
        budget.tick(self.rows_scanned as usize)?;
        self.feed_raw_inner(raw, budget)
    }

    #[inline]
    fn feed_raw_inner(&mut self, raw: &[u8], budget: &mut CellBudget) -> DbResult<()> {

        // Fast path for ungrouped `COUNT(*)` with zero column slots:
        // Bug B2 fix: use exact 3-state `eval_raw_row_preds_exact` so legacy short rows / wide decimals
        // route to `fallback_rows` instead of falsely incrementing COUNT(*)!
        if self.prog.slot_kinds.is_empty() && self.prog.agg_kinds.iter().all(|k| matches!(k, VecAggKind::CountStar)) {
            match eval_raw_row_preds_exact(raw, &self.prog.raw_preds.preds, self.prog.raw_preds.max_col)? {
                RawMatch::Reject => { self.rows_prefiltered += 1; return Ok(()); }
                RawMatch::NeedsFallback => {
                    self.push_fallback(raw, budget)?;
                    return Ok(());
                }
                RawMatch::ExactMatch => {
                    self.rows_decoded += 1;
                    self.global_seen = true;
                    for acc in &mut self.global_accs {
                        if let VecAcc::Count(c) = acc { *c += 1; }
                    }
                    return Ok(());
                }
            }
        }

        // Fused single-pass raw prefilter + columnar decode (walks raw row bytes ONCE!).
        let prev_len = self.batch_len;
        let max_arena = Self::max_arena_bytes(budget);
        let col_to_slot = &self.prog.col_to_slot;
        let cols = &mut self.cols;
        let outcome = filter_and_visit_raw_row(
            raw,
            &self.prog.raw_preds.preds,
            &self.prog.need_mask,
            self.prog.max_scan_col,
            |ci, tag, cb| {
                let slot = col_to_slot[ci];
                if slot == usize::MAX { return Ok(true); }
                match &mut cols[slot] {
                    ColVec::Int64 { vals, valid, has_nulls } => match tag {
                        cell_tags::NULL => { vals.push(0); valid.push(false); *has_nulls = true; Ok(true) }
                        cell_tags::INT64 => { vals.push(i64::from_le_bytes(cb.try_into().unwrap())); valid.push(true); Ok(true) }
                        _ => Ok(false),
                    },
                    ColVec::UInt64 { vals, valid, has_nulls } => match tag {
                        cell_tags::NULL => { vals.push(0); valid.push(false); *has_nulls = true; Ok(true) }
                        cell_tags::UINT64 => { vals.push(u64::from_le_bytes(cb.try_into().unwrap())); valid.push(true); Ok(true) }
                        _ => Ok(false),
                    },
                    ColVec::Float64 { vals, valid, has_nulls } => match tag {
                        cell_tags::NULL => { vals.push(0.0); valid.push(false); *has_nulls = true; Ok(true) }
                        cell_tags::FLOAT64 => { vals.push(f64::from_le_bytes(cb.try_into().unwrap())); valid.push(true); Ok(true) }
                        _ => Ok(false),
                    },
                    ColVec::Date { vals, valid, has_nulls } => match tag {
                        cell_tags::NULL => { vals.push(0); valid.push(false); *has_nulls = true; Ok(true) }
                        cell_tags::DATE => { vals.push(i32::from_le_bytes(cb.try_into().unwrap())); valid.push(true); Ok(true) }
                        _ => Ok(false),
                    },
                    ColVec::Dec128 { vals, valid, scale, exact_scale, has_nulls } => match tag {
                        cell_tags::NULL => { vals.push(0); valid.push(false); *has_nulls = true; Ok(true) }
                        cell_tags::DECIMAL => {
                            let Some((m, ds)) = simpledb_common::codec::decode_raw_decimal_parts(cb.try_into().unwrap()) else { return Ok(false); };
                            if ds == *scale { vals.push(m); valid.push(true); Ok(true) }
                            else if !*exact_scale && ds < *scale {
                                match m.checked_mul(POW10[(*scale - ds) as usize]) {
                                    Some(am) => { vals.push(am); valid.push(true); Ok(true) }
                                    None => Ok(false),
                                }
                            } else { Ok(false) }
                        }
                        cell_tags::INT64 if !*exact_scale => {
                            let v = i64::from_le_bytes(cb.try_into().unwrap()) as i128;
                            match v.checked_mul(POW10[*scale as usize]) {
                                Some(am) => { vals.push(am); valid.push(true); Ok(true) }
                                None => Ok(false),
                            }
                        }
                        _ => Ok(false),
                    },
                    ColVec::Timestamp { vals, valid, has_nulls } => match tag {
                        cell_tags::NULL => { vals.push(0); valid.push(false); *has_nulls = true; Ok(true) }
                        cell_tags::TIMESTAMP => { vals.push(i64::from_le_bytes(cb.try_into().unwrap())); valid.push(true); Ok(true) }
                        _ => Ok(false),
                    },
                    ColVec::Bool { vals, valid, has_nulls } => match tag {
                        cell_tags::NULL => { vals.push(false); valid.push(false); *has_nulls = true; Ok(true) }
                        cell_tags::BOOL => { vals.push(cb[0] != 0); valid.push(true); Ok(true) }
                        _ => Ok(false),
                    },
                    ColVec::Str { arena, spans, valid, ascii_ci, has_nulls, .. } => match tag {
                        cell_tags::NULL => {
                            spans.push((arena.len() as u32, 0));
                            valid.push(false);
                            *has_nulls = true;
                            Ok(true)
                        }
                        cell_tags::STRING => {
                            if (*ascii_ci && !cb.is_ascii()) || arena.len().saturating_add(cb.len()) > max_arena {
                                return Ok(false);
                            }
                            let start = arena.len() as u32;
                            arena.extend_from_slice(cb);
                            spans.push((start, cb.len() as u32));
                            valid.push(true);
                            Ok(true)
                        }
                        _ => Ok(false),
                    },
                }
            },
        )?;

        match outcome {
            RawMatch::Reject => {
                for c in &mut self.cols { c.truncate(prev_len); }
                self.rows_prefiltered += 1;
                Ok(())
            }
            RawMatch::NeedsFallback => {
                for c in &mut self.cols { c.truncate(prev_len); }
                self.rows_decoded += 1;
                self.push_fallback(raw, budget)?;
                Ok(())
            }
            RawMatch::ExactMatch => {
                self.sync_arena_charge(budget)?;
                self.rows_decoded += 1;
                self.batch_len = prev_len + 1;
                if self.batch_len >= VEC_BATCH_CAP { self.flush_batch(budget)?; }
                Ok(())
            }
        }
    }

    pub fn flush_batch(&mut self, budget: &mut CellBudget) -> DbResult<()> {
        let n = self.batch_len;
        if n == 0 { return Ok(()); }
        budget.check_deadline()?;

        // Step 0: Evaluate any compiled vectorized 3VL predicates (used by residual WHERE & CASE WHEN).
        for (pi, pred) in self.prog.preds.iter().enumerate() {
            let buf = &mut self.pred_bufs[pi];
            buf.clear();
            eval_vec_pred(pred, &self.cols, n, buf)?;
        }

        // Compute short-circuit active-row masks for CASE WHEN branches (zero cost when no CASE WHEN).
        if !self.mask_bufs.is_empty() {
            let root_mask = self.prog.row_pred.map(|pi| &self.pred_bufs[pi][..n]);
            for (mi, &mop) in self.prog.masks.iter().enumerate() {
                match mop {
                    MaskOp::Root => {
                        let dst = &mut self.mask_bufs[mi];
                        dst.clear();
                        match root_mask {
                            Some(rm) => dst.extend(rm.iter().map(|&v| u8::from(v == 1))),
                            None => dst.resize(n, 1),
                        }
                    }
                    MaskOp::WhenTrue { parent, pred_idx } => {
                        let (src, rest) = self.mask_bufs.split_at_mut(mi);
                        let pm = &src[parent];
                        let pb = &self.pred_bufs[pred_idx];
                        let dst = &mut rest[0];
                        dst.clear();
                        for i in 0..n {
                            dst.push(u8::from(pm[i] == 1 && pb[i] == 1));
                        }
                    }
                    MaskOp::WhenNotTrue { parent, pred_idx } => {
                        let (src, rest) = self.mask_bufs.split_at_mut(mi);
                        let pm = &src[parent];
                        let pb = &self.pred_bufs[pred_idx];
                        let dst = &mut rest[0];
                        dst.clear();
                        for i in 0..n {
                            dst.push(u8::from(pm[i] == 1 && pb[i] != 1));
                        }
                    }
                }
            }
        }

        let row_mask = self.prog.row_pred.map(|pi| &self.pred_bufs[pi][..n]);

        // Step A: Evaluate CSE DAG with branchless non-null fast paths, strict checked overflow
        // (Bug B1 fix), Float64 promotion, exact decimal `/` division, and CASE WHEN short-circuit!
        macro_rules! eval_bin_fixed {
            ($nid:expr, $a:expr, $b:expr, $mask:expr, $step:expr) => {{
                let (src, dst) = self.node_vals.split_at_mut($nid);
                let ((av, aok, anull), (bv, bok, bnull)) = (src[$a].as_fixed(), src[$b].as_fixed());
                let (dv, dok, dnull) = dst[0].as_fixed_mut();
                dv.clear(); dok.clear(); *dnull = anull || bnull;
                let step = $step;
                match ($mask, *dnull) {
                    (None, false) => {
                        for i in 0..n { dv.push(step(av[i], bv[i])?); }
                    }
                    (None, true) => {
                        for i in 0..n {
                            if (!anull || aok[i]) && (!bnull || bok[i]) { dv.push(step(av[i], bv[i])?); dok.push(true); }
                            else { dv.push(0); dok.push(false); }
                        }
                    }
                    (Some(mask), false) => {
                        for i in 0..n {
                            if mask[i] == 1 { dv.push(step(av[i], bv[i])?); } else { dv.push(0); }
                        }
                    }
                    (Some(mask), true) => {
                        for i in 0..n {
                            if mask[i] == 1 && (!anull || aok[i]) && (!bnull || bok[i]) {
                                dv.push(step(av[i], bv[i])?); dok.push(true);
                            } else { dv.push(0); dok.push(false); }
                        }
                    }
                }
            }};
        }
        macro_rules! eval_bin_float {
            ($nid:expr, $a:expr, $b:expr, $mask:expr, $step:expr) => {{
                let (aty, bty) = (self.prog.nodes[$a].val_ty, self.prog.nodes[$b].val_ty);
                let (src, dst) = self.node_vals.split_at_mut($nid);
                let ((asrc, aok, anull), (bsrc, bok, bnull)) = (src[$a].as_float_src(aty), src[$b].as_float_src(bty));
                let (dv, dok, dnull) = dst[0].as_float_mut();
                dv.clear(); dok.clear(); *dnull = anull || bnull;
                let step = $step;
                match ($mask, *dnull) {
                    (None, false) => {
                        for i in 0..n { dv.push(step(asrc.get(i)?, bsrc.get(i)?)); }
                    }
                    (None, true) => {
                        for i in 0..n {
                            if (!anull || aok[i]) && (!bnull || bok[i]) {
                                dv.push(step(asrc.get(i)?, bsrc.get(i)?)); dok.push(true);
                            } else { dv.push(0.0); dok.push(false); }
                        }
                    }
                    (Some(mask), false) => {
                        for i in 0..n {
                            if mask[i] == 1 { dv.push(step(asrc.get(i)?, bsrc.get(i)?)); } else { dv.push(0.0); }
                        }
                    }
                    (Some(mask), true) => {
                        for i in 0..n {
                            if mask[i] == 1 && (!anull || aok[i]) && (!bnull || bok[i]) {
                                dv.push(step(asrc.get(i)?, bsrc.get(i)?)); dok.push(true);
                            } else { dv.push(0.0); dok.push(false); }
                        }
                    }
                }
            }};
        }
        let check_i64 = |is_dec: bool, v: i128| -> DbResult<i128> {
            if !is_dec && i64::try_from(v).is_err() { Err(DbError::DataOutOfRange("i64 arith overflow".into())) } else { Ok(v) }
        };
        let err_div0 = self.prog.err_div_by_zero;
        let div_inc = self.prog.div_inc;
        for (nid, node) in self.prog.nodes.iter().enumerate() {
            let node_mask: Option<&[u8]> = if node.mask_id == 0 {
                row_mask
            } else {
                Some(&self.mask_bufs[node.mask_id][..n])
            };
            match node.op {
                VecExprOp::Col(slot) => match (&self.cols[slot], &mut self.node_vals[nid]) {
                    (ColVec::Int64 { vals, valid, has_nulls }, NodeValBuf::Fixed { vals: dv, valid: dok, has_nulls: dnull }) => {
                        dv.clear(); dok.clear();
                        dv.extend(vals.iter().map(|&v| v as i128)); *dnull = *has_nulls;
                        if *has_nulls { dok.extend_from_slice(valid); }
                    }
                    (ColVec::Dec128 { vals, valid, has_nulls, .. }, NodeValBuf::Fixed { vals: dv, valid: dok, has_nulls: dnull }) => {
                        dv.clear(); dok.clear();
                        dv.extend_from_slice(vals); *dnull = *has_nulls;
                        if *has_nulls { dok.extend_from_slice(valid); }
                    }
                    (ColVec::Float64 { vals, valid, has_nulls }, NodeValBuf::Float { vals: dv, valid: dok, has_nulls: dnull }) => {
                        dv.clear(); dok.clear();
                        dv.extend_from_slice(vals); *dnull = *has_nulls;
                        if *has_nulls { dok.extend_from_slice(valid); }
                    }
                    _ => return Err(DbError::Internal("invalid vec col kind in expr".into())),
                },
                VecExprOp::ConstI64(c) => {
                    let (dv, dok, dnull) = self.node_vals[nid].as_fixed_mut();
                    dv.clear(); dok.clear(); dv.resize(n, c as i128); *dnull = false;
                }
                VecExprOp::ConstDec(m, _) => {
                    let (dv, dok, dnull) = self.node_vals[nid].as_fixed_mut();
                    dv.clear(); dok.clear(); dv.resize(n, m); *dnull = false;
                }
                VecExprOp::ConstF64(bits) => {
                    let (dv, dok, dnull) = self.node_vals[nid].as_float_mut();
                    dv.clear(); dok.clear(); dv.resize(n, f64::from_bits(bits)); *dnull = false;
                }
                VecExprOp::Neg(cid) => {
                    let (src, dst) = self.node_vals.split_at_mut(nid);
                    if node.val_ty.is_float() {
                        let (sv, sok, snull) = match &src[cid] {
                            NodeValBuf::Float { vals, valid, has_nulls } => (vals.as_slice(), valid.as_slice(), *has_nulls),
                            _ => unreachable!(),
                        };
                        let (dv, dok, dnull) = dst[0].as_float_mut();
                        dv.clear(); dok.clear(); *dnull = snull;
                        match (node_mask, snull) {
                            (None, false) => { for &x in &sv[..n] { dv.push(-x); } }
                            (None, true) => {
                                for i in 0..n { if sok[i] { dv.push(-sv[i]); dok.push(true); } else { dv.push(0.0); dok.push(false); } }
                            }
                            (Some(mask), false) => {
                                for i in 0..n { if mask[i] == 1 { dv.push(-sv[i]); } else { dv.push(0.0); } }
                            }
                            (Some(mask), true) => {
                                for i in 0..n { if mask[i] == 1 && sok[i] { dv.push(-sv[i]); dok.push(true); } else { dv.push(0.0); dok.push(false); } }
                            }
                        }
                    } else {
                        let (sv, sok, snull) = src[cid].as_fixed();
                        let (dv, dok, dnull) = dst[0].as_fixed_mut();
                        dv.clear(); dok.clear(); *dnull = snull;
                        let is_dec = node.val_ty.is_dec();
                        let step = |x: i128| check_i64(is_dec, x.checked_neg().ok_or_else(|| DbError::DataOutOfRange("neg overflow".into()))?);
                        match (node_mask, snull) {
                            (None, false) => { for &x in &sv[..n] { dv.push(step(x)?); } }
                            (None, true) => {
                                for i in 0..n { if sok[i] { dv.push(step(sv[i])?); dok.push(true); } else { dv.push(0); dok.push(false); } }
                            }
                            (Some(mask), false) => {
                                for i in 0..n { if mask[i] == 1 { dv.push(step(sv[i])?); } else { dv.push(0); } }
                            }
                            (Some(mask), true) => {
                                for i in 0..n { if mask[i] == 1 && sok[i] { dv.push(step(sv[i])?); dok.push(true); } else { dv.push(0); dok.push(false); } }
                            }
                        }
                    }
                }
                VecExprOp::Add(a, b) | VecExprOp::Sub(a, b) => {
                    let is_sub = matches!(node.op, VecExprOp::Sub(_, _));
                    if node.val_ty.is_float() {
                        if is_sub {
                            eval_bin_float!(nid, a, b, node_mask, |x: f64, y: f64| x - y);
                        } else {
                            eval_bin_float!(nid, a, b, node_mask, |x: f64, y: f64| x + y);
                        }
                    } else {
                        let is_dec = node.val_ty.is_dec();
                        let sc = node.val_ty.scale();
                        let (mul_a, mul_b) = (
                            POW10[(sc - self.prog.nodes[a].val_ty.scale()) as usize],
                            POW10[(sc - self.prog.nodes[b].val_ty.scale()) as usize],
                        );
                        eval_bin_fixed!(nid, a, b, node_mask, |x: i128, y: i128| -> DbResult<i128> {
                            let la = if mul_a == 1 { x } else { x.checked_mul(mul_a).ok_or_else(|| DbError::DataOutOfRange("scale mul overflow".into()))? };
                            let rb = if mul_b == 1 { y } else { y.checked_mul(mul_b).ok_or_else(|| DbError::DataOutOfRange("scale mul overflow".into()))? };
                            let v = (if is_sub { la.checked_sub(rb) } else { la.checked_add(rb) }).ok_or_else(|| DbError::DataOutOfRange("add/sub overflow".into()))?;
                            check_i64(is_dec, v)
                        });
                    }
                }
                VecExprOp::Mul(a, b) => {
                    if node.val_ty.is_float() {
                        eval_bin_float!(nid, a, b, node_mask, |x: f64, y: f64| x * y);
                    } else {
                        let is_dec = node.val_ty.is_dec();
                        eval_bin_fixed!(nid, a, b, node_mask, |x: i128, y: i128| -> DbResult<i128> {
                            check_i64(is_dec, x.checked_mul(y).ok_or_else(|| DbError::DataOutOfRange("mul overflow".into()))?)
                        });
                    }
                }
                VecExprOp::Div(a, b) => {
                    if node.val_ty.is_float() {
                        let (aty, bty) = (self.prog.nodes[a].val_ty, self.prog.nodes[b].val_ty);
                        let (src, dst) = self.node_vals.split_at_mut(nid);
                        let ((asrc, aok, anull), (bsrc, bok, bnull)) =
                            (src[a].as_float_src(aty), src[b].as_float_src(bty));
                        let (dv, dok, dnull) = dst[0].as_float_mut();
                        dv.clear();
                        dok.clear();
                        *dnull = anull || bnull;
                        for i in 0..n {
                            if node_mask.is_some_and(|m| m[i] != 1) {
                                dv.push(0.0);
                                if *dnull { dok.push(false); }
                                continue;
                            }
                            if (anull && !aok[i]) || (bnull && !bok[i]) {
                                dv.push(0.0);
                                dok.push(false);
                                continue;
                            }
                            let x = asrc.get(i)?;
                            let y = bsrc.get(i)?;
                            if y == 0.0 {
                                if err_div0 {
                                    return Err(DbError::DivisionByZero);
                                }
                                self.div_by_zero_warnings = self.div_by_zero_warnings.saturating_add(1);
                                if !*dnull {
                                    *dnull = true;
                                    match node_mask {
                                        Some(m) => dok.extend(m[..i].iter().map(|&v| v == 1)),
                                        None => dok.resize(i, true),
                                    }
                                }
                                dv.push(0.0);
                                dok.push(false);
                            } else {
                                dv.push(x / y);
                                if *dnull { dok.push(true); }
                            }
                        }
                    } else {
                        let k = u32::from(div_inc) + u32::from(self.prog.nodes[b].val_ty.scale());
                        let (src, dst) = self.node_vals.split_at_mut(nid);
                        let ((av, aok, anull), (bv, bok, bnull)) = (src[a].as_fixed(), src[b].as_fixed());
                        let (dv, dok, dnull) = dst[0].as_fixed_mut();
                        dv.clear();
                        dok.clear();
                        *dnull = anull || bnull;
                        for i in 0..n {
                            if node_mask.is_some_and(|m| m[i] != 1) {
                                dv.push(0);
                                if *dnull { dok.push(false); }
                                continue;
                            }
                            if (anull && !aok[i]) || (bnull && !bok[i]) {
                                dv.push(0);
                                dok.push(false);
                                continue;
                            }
                            let y = bv[i];
                            if y == 0 {
                                if err_div0 {
                                    return Err(DbError::DivisionByZero);
                                }
                                self.div_by_zero_warnings = self.div_by_zero_warnings.saturating_add(1);
                                if !*dnull {
                                    *dnull = true;
                                    match node_mask {
                                        Some(m) => dok.extend(m[..i].iter().map(|&v| v == 1)),
                                        None => dok.resize(i, true),
                                    }
                                }
                                dv.push(0);
                                dok.push(false);
                            } else {
                                dv.push(div_dec128_exact(av[i], y, k)?);
                                if *dnull { dok.push(true); }
                            }
                        }
                    }
                }
                VecExprOp::CaseWhen { pred_idx, then_id, else_id } => {
                    let cond = &self.pred_bufs[pred_idx];
                    if node.val_ty.is_float() {
                        let tty = self.prog.nodes[then_id].val_ty;
                        let ety = else_id.map(|eid| self.prog.nodes[eid].val_ty);
                        let (src, dst) = self.node_vals.split_at_mut(nid);
                        let (tsrc, tok, tnull) = src[then_id].as_float_src(tty);
                        let (dv, dok, dnull) = dst[0].as_float_mut();
                        dv.clear(); dok.clear();
                        let mixed_count_only = node.mixed_float_case;
                        match (else_id, ety) {
                            (Some(eid), Some(ety)) => {
                                let (esrc, eok, enull) = src[eid].as_float_src(ety);
                                *dnull = tnull || enull;
                                if !*dnull {
                                    if mixed_count_only {
                                        dv.resize(n, 0.0);
                                    } else {
                                        for i in 0..n {
                                            if node_mask.is_some_and(|m| m[i] != 1) { dv.push(0.0); continue; }
                                            dv.push(if cond[i] == 1 { tsrc.get(i)? } else { esrc.get(i)? });
                                        }
                                    }
                                } else if mixed_count_only {
                                    for i in 0..n {
                                        if node_mask.is_some_and(|m| m[i] != 1) { dv.push(0.0); dok.push(false); continue; }
                                        let valid_i = if cond[i] == 1 { !tnull || tok[i] } else { !enull || eok[i] };
                                        dv.push(0.0); dok.push(valid_i);
                                    }
                                } else {
                                    for i in 0..n {
                                        if node_mask.is_some_and(|m| m[i] != 1) { dv.push(0.0); dok.push(false); continue; }
                                        let opt = if cond[i] == 1 {
                                            (!tnull || tok[i]).then(|| tsrc.get(i)).transpose()?
                                        } else {
                                            (!enull || eok[i]).then(|| esrc.get(i)).transpose()?
                                        };
                                        if let Some(v) = opt { dv.push(v); dok.push(true); } else { dv.push(0.0); dok.push(false); }
                                    }
                                }
                            }
                            _ => {
                                *dnull = true;
                                for i in 0..n {
                                    if node_mask.is_some_and(|m| m[i] != 1) { dv.push(0.0); dok.push(false); continue; }
                                    if cond[i] == 1 && (!tnull || tok[i]) {
                                        dv.push(if mixed_count_only { 0.0 } else { tsrc.get(i)? }); dok.push(true);
                                    } else { dv.push(0.0); dok.push(false); }
                                }
                            }
                        }
                    } else {
                        let sc = node.val_ty.scale();
                        let mul_t = POW10[(sc - self.prog.nodes[then_id].val_ty.scale()) as usize];
                        let mul_e = else_id.map_or(1, |eid| POW10[(sc - self.prog.nodes[eid].val_ty.scale()) as usize]);
                        let scale_v = |v: i128, m: i128| if m == 1 { Ok(v) } else { v.checked_mul(m).ok_or_else(|| DbError::DataOutOfRange("case scale overflow".into())) };
                        let (src, dst) = self.node_vals.split_at_mut(nid);
                        let (tv, tok, tnull) = src[then_id].as_fixed();
                        let (dv, dok, dnull) = dst[0].as_fixed_mut();
                        dv.clear(); dok.clear();
                        match else_id {
                            Some(eid) => {
                                let (ev, eok, enull) = src[eid].as_fixed();
                                *dnull = tnull || enull;
                                if !*dnull {
                                    for i in 0..n {
                                        if node_mask.is_some_and(|m| m[i] != 1) { dv.push(0); continue; }
                                        dv.push(if cond[i] == 1 { scale_v(tv[i], mul_t)? } else { scale_v(ev[i], mul_e)? });
                                    }
                                } else {
                                    for i in 0..n {
                                        if node_mask.is_some_and(|m| m[i] != 1) { dv.push(0); dok.push(false); continue; }
                                        let opt = if cond[i] == 1 { (!tnull || tok[i]).then(|| scale_v(tv[i], mul_t)).transpose()? }
                                            else { (!enull || eok[i]).then(|| scale_v(ev[i], mul_e)).transpose()? };
                                        if let Some(v) = opt { dv.push(v); dok.push(true); } else { dv.push(0); dok.push(false); }
                                    }
                                }
                            }
                            None => {
                                *dnull = true;
                                for i in 0..n {
                                    if node_mask.is_some_and(|m| m[i] != 1) { dv.push(0); dok.push(false); continue; }
                                    if cond[i] == 1 && (!tnull || tok[i]) { dv.push(scale_v(tv[i], mul_t)?); dok.push(true); }
                                    else { dv.push(0); dok.push(false); }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Step B: Fold vectors into global or grouped accumulators (column-major hoisting)!
        if self.prog.group_slots.is_empty() {
            if let Some(mask) = row_mask {
                let mut kept = 0u64;
                for &m in mask {
                    if m == 1 { kept += 1; }
                }
                if kept > 0 {
                    self.global_seen = true;
                    for (ai, &kind) in self.prog.agg_kinds.iter().enumerate() {
                        let acc = &mut self.global_accs[ai];
                        match kind {
                            VecAggKind::CountStar => if let VecAcc::Count(c) = acc { *c += kept; },
                            VecAggKind::CountExpr(nid) => {
                                let (ok, hnull) = self.node_vals[nid].validity();
                                if let VecAcc::Count(c) = acc {
                                    if !hnull {
                                        *c += kept;
                                    } else {
                                        for i in 0..n { if mask[i] == 1 && ok[i] { *c += 1; } }
                                    }
                                }
                            }
                            VecAggKind::Sum(nid) | VecAggKind::Avg(nid) | VecAggKind::Min(nid) | VecAggKind::Max(nid) => {
                                match &self.node_vals[nid] {
                                    NodeValBuf::Fixed { vals, valid, has_nulls } => {
                                        if !*has_nulls {
                                            for i in 0..n { if mask[i] == 1 { acc.add_val(vals[i])?; } }
                                        } else {
                                            for i in 0..n { if mask[i] == 1 && valid[i] { acc.add_val(vals[i])?; } }
                                        }
                                    }
                                    NodeValBuf::Float { vals, valid, has_nulls } => {
                                        if !*has_nulls {
                                            for i in 0..n { if mask[i] == 1 { acc.add_f64(vals[i]); } }
                                        } else {
                                            for i in 0..n { if mask[i] == 1 && valid[i] { acc.add_f64(vals[i]); } }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } else {
                self.global_seen = true;
                for (ai, &kind) in self.prog.agg_kinds.iter().enumerate() {
                    let acc = &mut self.global_accs[ai];
                    match kind {
                        VecAggKind::CountStar => if let VecAcc::Count(c) = acc { *c += n as u64; },
                        VecAggKind::CountExpr(nid) => {
                            let (ok, hnull) = self.node_vals[nid].validity();
                            if let VecAcc::Count(c) = acc {
                                *c += if !hnull { n as u64 } else { ok.iter().filter(|&&b| b).count() as u64 };
                            }
                        }
                        VecAggKind::Sum(nid) | VecAggKind::Avg(nid) | VecAggKind::Min(nid) | VecAggKind::Max(nid) => {
                            match &self.node_vals[nid] {
                                NodeValBuf::Fixed { vals, valid, has_nulls } => {
                                    if !*has_nulls {
                                        acc.add_slice(&vals[..n])?;
                                    } else {
                                        for i in 0..n { if valid[i] { acc.add_val(vals[i])?; } }
                                    }
                                }
                                NodeValBuf::Float { vals, valid, has_nulls } => {
                                    if !*has_nulls {
                                        acc.add_f64_slice(&vals[..n]);
                                    } else {
                                        for i in 0..n { if valid[i] { acc.add_f64(vals[i]); } }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        } else {
            let g_len = self.prog.group_slots.len();
            self.row_gids.clear();
            let row_mask_owned = self.prog.row_pred;
            match &mut self.group_index {
                GroupKeyIndex::Small { small_keys, map } => {
                    for row_i in 0..n {
                        if let Some(pi) = row_mask_owned
                            && self.pred_bufs[pi][row_i] != 1
                        {
                            self.row_gids.push(usize::MAX);
                            continue;
                        }
                        let mut key = SmallGroupKey {
                            len: g_len as u8,
                            atoms: [KeyAtom::Null, KeyAtom::Null, KeyAtom::Null, KeyAtom::Null],
                        };
                        for (gi, &slot) in self.prog.group_slots.iter().enumerate() {
                            key.atoms[gi] = extract_key_atom(&self.cols[slot], row_i)?;
                        }
                        let hit = if map.is_empty() {
                            small_keys.iter().position(|k| *k == key)
                        } else {
                            map.get(&key).copied()
                        };
                        let gidx = match hit {
                            Some(pos) => pos,
                            None => {
                                if self.groups.len() >= MAX_DIST_CELL_ROWS {
                                    return Err(DbError::QueryLimitExceeded(format!(
                                        "distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})"
                                    )));
                                }
                                let orig_gv = materialize_group_row(&self.cols, &self.prog.group_slots, row_i)?;
                                let extra_key = key_atoms_extra_bytes(&key.atoms[..g_len]);
                                budget.charge_mem(
                                    approx_row_bytes(&orig_gv)
                                        + extra_key
                                        + 96
                                        + (self.prog.agg_kinds.len() as u64) * 48,
                                )?;
                                let idx = self.groups.len();
                                self.groups.push((
                                    orig_gv,
                                    self.prog.agg_kinds.iter().map(|&k| VecAcc::new(k, &self.prog.nodes)).collect(),
                                ));
                                if map.is_empty() && small_keys.len() < LINEAR_GROUP_MAX {
                                    small_keys.push(key);
                                } else {
                                    if map.is_empty() {
                                        for (i, k) in small_keys.drain(..).enumerate() {
                                            map.insert(k, i);
                                        }
                                    }
                                    map.insert(key, idx);
                                }
                                idx
                            }
                        };
                        self.row_gids.push(gidx);
                    }
                }
                GroupKeyIndex::Multi { scratch, small_keys, map } => {
                    for row_i in 0..n {
                        if let Some(pi) = row_mask_owned
                            && self.pred_bufs[pi][row_i] != 1
                        {
                            self.row_gids.push(usize::MAX);
                            continue;
                        }
                        scratch.clear();
                        for &slot in &self.prog.group_slots {
                            scratch.push(extract_key_atom(&self.cols[slot], row_i)?);
                        }
                        let hit = if map.is_empty() {
                            small_keys.iter().position(|k| k.as_ref() == scratch.as_slice())
                        } else {
                            map.get(scratch.as_slice()).copied()
                        };
                        let gidx = match hit {
                            Some(pos) => pos,
                            None => {
                                if self.groups.len() >= MAX_DIST_CELL_ROWS {
                                    return Err(DbError::QueryLimitExceeded(format!(
                                        "distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})"
                                    )));
                                }
                                let orig_gv = materialize_group_row(&self.cols, &self.prog.group_slots, row_i)?;
                                let key_box: Box<[KeyAtom]> = scratch.clone().into_boxed_slice();
                                let key_bytes = (key_box.len() as u64)
                                    .saturating_mul(std::mem::size_of::<KeyAtom>() as u64)
                                    .saturating_add(key_atoms_extra_bytes(&key_box));
                                budget.charge_mem(
                                    approx_row_bytes(&orig_gv)
                                        + key_bytes
                                        + 96
                                        + (self.prog.agg_kinds.len() as u64) * 48,
                                )?;
                                let idx = self.groups.len();
                                self.groups.push((
                                    orig_gv,
                                    self.prog.agg_kinds.iter().map(|&k| VecAcc::new(k, &self.prog.nodes)).collect(),
                                ));
                                if map.is_empty() && small_keys.len() < LINEAR_GROUP_MAX {
                                    small_keys.push(key_box);
                                } else {
                                    if map.is_empty() {
                                        for (i, k) in small_keys.drain(..).enumerate() {
                                            map.insert(k, i);
                                        }
                                    }
                                    map.insert(key_box, idx);
                                }
                                idx
                            }
                        };
                        self.row_gids.push(gidx);
                    }
                }
            }
            // Columnar scatter-update: keeps each node's value array hot in L1 cache!
            let gids = &self.row_gids[..n];
            let has_filter = row_mask_owned.is_some();
            for (ai, &kind) in self.prog.agg_kinds.iter().enumerate() {
                match kind {
                    VecAggKind::CountStar => {
                        if !has_filter {
                            for &g in gids { if let VecAcc::Count(c) = &mut self.groups[g].1[ai] { *c += 1; } }
                        } else {
                            for &g in gids { if g != usize::MAX && let VecAcc::Count(c) = &mut self.groups[g].1[ai] { *c += 1; } }
                        }
                    }
                    VecAggKind::CountExpr(nid) => {
                        let (ok, hnull) = self.node_vals[nid].validity();
                        if !hnull && !has_filter {
                            for &g in gids { if let VecAcc::Count(c) = &mut self.groups[g].1[ai] { *c += 1; } }
                        } else {
                            for (i, &g) in gids.iter().enumerate() {
                                if g != usize::MAX && (!hnull || ok[i]) && let VecAcc::Count(c) = &mut self.groups[g].1[ai] { *c += 1; }
                            }
                        }
                    }
                    VecAggKind::Sum(nid) | VecAggKind::Avg(nid) | VecAggKind::Min(nid) | VecAggKind::Max(nid) => {
                        match &self.node_vals[nid] {
                            NodeValBuf::Fixed { vals, valid, has_nulls } => {
                                if !*has_nulls && !has_filter {
                                    for (&g, &v) in gids.iter().zip(&vals[..n]) { self.groups[g].1[ai].add_val(v)?; }
                                } else {
                                    for (i, &g) in gids.iter().enumerate() {
                                        if g != usize::MAX && (!*has_nulls || valid[i]) { self.groups[g].1[ai].add_val(vals[i])?; }
                                    }
                                }
                            }
                            NodeValBuf::Float { vals, valid, has_nulls } => {
                                if !*has_nulls && !has_filter {
                                    for (&g, &v) in gids.iter().zip(&vals[..n]) { self.groups[g].1[ai].add_f64(v); }
                                } else {
                                    for (i, &g) in gids.iter().enumerate() {
                                        if g != usize::MAX && (!*has_nulls || valid[i]) { self.groups[g].1[ai].add_f64(vals[i]); }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        for c in &mut self.cols { c.clear(); }
        self.batch_len = 0;
        Ok(())
    }

    pub fn finish(mut self, budget: &mut CellBudget) -> DbResult<PartialAggBatch> {
        self.flush_batch(budget)?;
        self.flush_fallback(budget)?;
        for _ in 0..self.div_by_zero_warnings.min(MAX_DIV0_WARN_FLUSH) {
            crate::session::push_warning(SqlWarning::warning(1365, "Division by 0"));
        }
        for w in self.fallback_warnings.drain(..) {
            crate::session::push_warning(w);
        }
        if self.arena_charged_bytes > 0 {
            budget.release_mem(self.arena_charged_bytes);
            self.arena_charged_bytes = 0;
        }
        if let Some(prof) = budget.profile() {
            prof.scan_visible_rows.fetch_add(self.rows_scanned, Ordering::Relaxed);
            prof.scan_prefilter_rejected.fetch_add(self.rows_prefiltered, Ordering::Relaxed);
            prof.scan_decoded_rows.fetch_add(self.rows_decoded, Ordering::Relaxed);
        }
        let main_batch = if self.prog.group_slots.is_empty() {
            PartialAggBatch {
                groups: if self.global_seen { vec![(Vec::new(), self.global_accs.into_iter().map(VecAcc::into_wire).collect())] } else { Vec::new() },
                rows_scanned: self.rows_scanned,
            }
        } else {
            PartialAggBatch {
                groups: self.groups.into_iter().map(|(gv, a)| (gv, a.into_iter().map(VecAcc::into_wire).collect())).collect(),
                rows_scanned: self.rows_scanned,
            }
        };
        let Some(fb) = self.fallback else { return Ok(main_batch); };
        let fb_batch = fb.gtab.into_batch(0);
        merge_worker_batches(self.schema, self.plan, vec![main_batch, fb_batch], budget)
    }
}

/// Evaluate a 3-valued SQL vectorized predicate into `out[0..n]` (`0=False, 1=True, 2=Null`).
fn eval_vec_pred(pred: &VecPred, cols: &[ColVec], n: usize, out: &mut Vec<u8>) -> DbResult<()> {
    out.clear();
    out.reserve(n);
    match pred {
        VecPred::Not(inner) => {
            eval_vec_pred(inner, cols, n, out)?;
            for b in out.iter_mut() {
                *b = match *b { 0 => 1, 1 => 0, _ => 2 };
            }
        }
        VecPred::And(a, b) | VecPred::Or(a, b) => {
            let is_and = matches!(pred, VecPred::And(..));
            eval_vec_pred(a, cols, n, out)?;
            let mut rhs = Vec::with_capacity(n);
            eval_vec_pred(b, cols, n, &mut rhs)?;
            for (x, y) in out.iter_mut().zip(rhs) {
                *x = if is_and {
                    if *x == 0 || y == 0 { 0 } else if *x == 1 && y == 1 { 1 } else { 2 }
                } else if *x == 1 || y == 1 { 1 } else if *x == 0 && y == 0 { 0 } else { 2 };
            }
        }
        VecPred::ColCol { left_slot, op, right_slot } => {
            macro_rules! cmp_cc {
                ($lv:expr, $lok:expr, $ln:expr, $rv:expr, $rok:expr, $rn:expr) => {
                    if !*$ln && !*$rn {
                        for i in 0..n { out.push(u8::from(op.matches_ord($lv[i].cmp(&$rv[i])))); }
                    } else {
                        for i in 0..n {
                            out.push(if (*$ln && !$lok[i]) || (*$rn && !$rok[i]) { 2 } else { u8::from(op.matches_ord($lv[i].cmp(&$rv[i]))) });
                        }
                    }
                };
            }
            match (&cols[*left_slot], &cols[*right_slot]) {
                (ColVec::Int64 { vals: lv, valid: lok, has_nulls: ln }, ColVec::Int64 { vals: rv, valid: rok, has_nulls: rn })
                | (ColVec::Timestamp { vals: lv, valid: lok, has_nulls: ln }, ColVec::Timestamp { vals: rv, valid: rok, has_nulls: rn }) => cmp_cc!(lv, lok, ln, rv, rok, rn),
                (ColVec::UInt64 { vals: lv, valid: lok, has_nulls: ln }, ColVec::UInt64 { vals: rv, valid: rok, has_nulls: rn }) => cmp_cc!(lv, lok, ln, rv, rok, rn),
                (ColVec::Float64 { vals: lv, valid: lok, has_nulls: ln }, ColVec::Float64 { vals: rv, valid: rok, has_nulls: rn }) => {
                    if !*ln && !*rn {
                        for i in 0..n { out.push(u8::from(op.matches_ord(cmp_f64_sql(lv[i], rv[i])))); }
                    } else {
                        for i in 0..n {
                            out.push(if (*ln && !lok[i]) || (*rn && !rok[i]) { 2 } else { u8::from(op.matches_ord(cmp_f64_sql(lv[i], rv[i]))) });
                        }
                    }
                }
                (ColVec::Date { vals: lv, valid: lok, has_nulls: ln }, ColVec::Date { vals: rv, valid: rok, has_nulls: rn }) => cmp_cc!(lv, lok, ln, rv, rok, rn),
                (ColVec::Bool { vals: lv, valid: lok, has_nulls: ln }, ColVec::Bool { vals: rv, valid: rok, has_nulls: rn }) => cmp_cc!(lv, lok, ln, rv, rok, rn),
                (ColVec::Dec128 { vals: lv, valid: lok, scale: ls, has_nulls: ln, .. }, ColVec::Dec128 { vals: rv, valid: rok, scale: rs, has_nulls: rn, .. }) => {
                    if ls == rs { cmp_cc!(lv, lok, ln, rv, rok, rn); } else {
                        for i in 0..n {
                            if (*ln && !lok[i]) || (*rn && !rok[i]) { out.push(2); } else {
                                let dl = Decimal::try_from_i128_with_scale(lv[i], *ls as u32).map_err(|_| DbError::DataOutOfRange("dec cmp fallback".into()))?;
                                let dr = Decimal::try_from_i128_with_scale(rv[i], *rs as u32).map_err(|_| DbError::DataOutOfRange("dec cmp fallback".into()))?;
                                out.push(u8::from(op.matches_ord(dl.cmp(&dr))));
                            }
                        }
                    }
                }
                _ => return Err(DbError::DataOutOfRange("unsupported col-col pred".into())),
            }
        }
        VecPred::F64Const { slot, op, rhs } => {
            let ColVec::Float64 { vals, valid, has_nulls } = &cols[*slot] else {
                return Err(DbError::DataOutOfRange("unsupported f64 const pred".into()));
            };
            let fast_rhs = match rhs {
                Datum::Float64(f) => Some(*f),
                Datum::Int64(iv) if iv.unsigned_abs() <= (1u64 << 53) => Some(*iv as f64),
                _ => None,
            };
            match (fast_rhs, *has_nulls) {
                (Some(r), false) => {
                    for &v in &vals[..n] { out.push(u8::from(op.matches_ord(cmp_f64_sql(v, r)))); }
                }
                (Some(r), true) => {
                    for i in 0..n {
                        out.push(if !valid[i] { 2 } else { u8::from(op.matches_ord(cmp_f64_sql(vals[i], r))) });
                    }
                }
                (None, false) => {
                    for &v in &vals[..n] { out.push(u8::from(op.matches_ord(Datum::Float64(v).cmp_total(rhs)))); }
                }
                (None, true) => {
                    for i in 0..n {
                        out.push(if !valid[i] { 2 } else { u8::from(op.matches_ord(Datum::Float64(vals[i]).cmp_total(rhs))) });
                    }
                }
            }
        }
        VecPred::ColConst { slot, cond } => {
            let (is_null_chk, is_not_null_chk) = (matches!(cond, RawPredCond::IsNull), matches!(cond, RawPredCond::IsNotNull));
            let eval_cell = |tag: u8, bytes: &[u8]| -> DbResult<u8> {
                match simpledb_common::codec::eval_raw_cell(tag, bytes, cond) {
                    RawMatch::ExactMatch => Ok(1),
                    RawMatch::Reject => Ok(0),
                    RawMatch::NeedsFallback => Err(DbError::DataOutOfRange("vec pred fallback".into())),
                }
            };
            macro_rules! eval_const {
                ($valid:expr, $hn:expr, $eval_i:expr) => {
                    for i in 0..n {
                        let null = *$hn && !$valid[i];
                        if is_null_chk { out.push(u8::from(null)); }
                        else if is_not_null_chk { out.push(u8::from(!null)); }
                        else if null { out.push(2); }
                        else { out.push(($eval_i)(i)?); }
                    }
                };
            }
            match &cols[*slot] {
                ColVec::Int64 { vals, valid, has_nulls } => eval_const!(valid, has_nulls, |i: usize| eval_cell(cell_tags::INT64, &vals[i].to_le_bytes())),
                ColVec::UInt64 { vals, valid, has_nulls } => eval_const!(valid, has_nulls, |i: usize| eval_cell(cell_tags::UINT64, &vals[i].to_le_bytes())),
                ColVec::Float64 { vals, valid, has_nulls } => eval_const!(valid, has_nulls, |i: usize| eval_cell(cell_tags::FLOAT64, &vals[i].to_le_bytes())),
                ColVec::Date { vals, valid, has_nulls } => eval_const!(valid, has_nulls, |i: usize| eval_cell(cell_tags::DATE, &vals[i].to_le_bytes())),
                ColVec::Timestamp { vals, valid, has_nulls } => eval_const!(valid, has_nulls, |i: usize| eval_cell(cell_tags::TIMESTAMP, &vals[i].to_le_bytes())),
                ColVec::Bool { vals, valid, has_nulls } => eval_const!(valid, has_nulls, |i: usize| eval_cell(cell_tags::BOOL, &[u8::from(vals[i])])),
                ColVec::Dec128 { vals, valid, scale, has_nulls, .. } => eval_const!(valid, has_nulls, |i: usize| {
                    let d = Decimal::try_from_i128_with_scale(vals[i], *scale as u32).map_err(|_| DbError::DataOutOfRange("dec pred fallback".into()))?;
                    eval_cell(cell_tags::DECIMAL, &d.serialize())
                }),
                ColVec::Str { arena, spans, valid, has_nulls, .. } => eval_const!(valid, has_nulls, |i: usize| {
                    let (s, l) = spans[i];
                    eval_cell(cell_tags::STRING, &arena[s as usize..(s + l) as usize])
                }),
            }
        }
    }
    Ok(())
}

fn merge_worker_batches_impl(
    schema: &TableSchema,
    plan: &PartialAggPlan,
    mut batches: Vec<(PartialAggBatch, Option<CellBudget>)>,
    budget: &mut CellBudget,
) -> DbResult<PartialAggBatch> {
    if batches.len() == 1 {
        let (batch, wb) = batches.pop().unwrap();
        if let Some(wb) = wb { wb.release_partition(); }
        return Ok(batch);
    }
    let scope = table_scope(schema, plan.table_alias.as_deref());
    let gb_c: Vec<Collation> = plan.group_by_sql.iter().map(|s| Ok(ex::expr_collation(parse_single_expr(s)?.as_ref(), &scope))).collect::<DbResult<_>>()?;
    let agg_c: Vec<Collation> = plan.agg_items.iter().map(|i| Ok(match i.op.parts() {
        Some((_, e, _)) => ex::expr_collation(parse_single_expr(e)?.as_ref(), &scope),
        None => Collation::Utf8mb4Bin,
    })).collect::<DbResult<_>>()?;
    let (mut gtab, mut total_scanned) = (GroupTable::new(), 0u64);
    let mut it = batches.into_iter();
    let res = (|| -> DbResult<PartialAggBatch> {
        for (b, wb) in it.by_ref() {
            let r = gtab.merge_batch(b, &gb_c, &agg_c, &plan.agg_items, budget);
            if let Some(wb) = wb { wb.release_partition(); }
            total_scanned = total_scanned.saturating_add(r?);
        }
        Ok(gtab.into_batch(total_scanned))
    })();
    if res.is_err() {
        for (_, wb) in it { if let Some(wb) = wb { wb.release_partition(); } }
    }
    res
}

pub fn merge_worker_batches(schema: &TableSchema, plan: &PartialAggPlan, batches: Vec<PartialAggBatch>, budget: &mut CellBudget) -> DbResult<PartialAggBatch> {
    merge_worker_batches_impl(schema, plan, batches.into_iter().map(|b| (b, None)).collect(), budget)
}

/// Merge worker batches while immediately releasing each worker's `CellBudget` partition
/// right after its batch is folded into `gtab`, eliminating W× double-charging.
pub fn merge_worker_batches_releasing(
    schema: &TableSchema,
    plan: &PartialAggPlan,
    batches: Vec<(PartialAggBatch, CellBudget)>,
    budget: &mut CellBudget,
) -> DbResult<PartialAggBatch> {
    merge_worker_batches_impl(schema, plan, batches.into_iter().map(|(b, wb)| (b, Some(wb))).collect(), budget)
}

#[cfg(test)]
mod regression_tests {
    use super::*;
    use simpledb_catalog::{ColumnDef, TableSchema};
    use simpledb_common::{Collation, DataType};

    #[test]
    fn ext_dec_add_slice_respects_first_element_across_batches() {
        let mut max_acc = VecAcc::ExtDec { val: None, scale: 2, is_max: true };
        max_acc.add_slice(&[100, 500, 200]).unwrap();
        // Batch 2 has the global maximum strictly at index 0 (`first`).
        max_acc.add_slice(&[999_999, 10, 20]).unwrap();
        match max_acc.into_wire() {
            PartialAggState::Ext { val: Some(Datum::Decimal(d)), .. } => {
                assert_eq!(d, Decimal::try_from_i128_with_scale(999_999, 2).unwrap());
            }
            other => panic!("unexpected MAX(dec) state: {other:?}"),
        }

        let mut min_acc = VecAcc::ExtDec { val: None, scale: 2, is_max: false };
        min_acc.add_slice(&[500, 100, 200]).unwrap();
        // Batch 2 has the global minimum strictly at index 0 (`first`).
        min_acc.add_slice(&[-50_000, 300, 400]).unwrap();
        match min_acc.into_wire() {
            PartialAggState::Ext { val: Some(Datum::Decimal(d)), .. } => {
                assert_eq!(d, Decimal::try_from_i128_with_scale(-50_000, 2).unwrap());
            }
            other => panic!("unexpected MIN(dec) state: {other:?}"),
        }
    }

    #[test]
    fn try_compile_vec_agg_rejects_constant_non_count_star() {
        let schema = TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id: 1,
            db_id: 1,
            name: "t".into(),
            columns: vec![ColumnDef {
                col_id: 1,
                name: "id".into(),
                data_type: DataType::BigInt,
                declared_type: None,
                nullable: false,
                default_expr_sql: None,
                on_update_precision: None,
                auto_increment: false,
                generated: None,
                collation: Collation::Utf8mb4Bin,
                comment: None,
            }],
            primary_key: vec!["id".into()],
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: 2,
            next_index_id: 1,
            blob_inline_threshold_bytes: 4096,
            partition: None,
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        };
        let plan = PartialAggPlan {
            database: "default".into(),
            table: "t".into(),
            table_alias: None,
            where_sql: None,
            group_by_sql: vec![],
            group_out_names: vec![],
            projection_order: vec![(false, 0, "s".into())],
            agg_items: vec![
                crate::partial_agg::PartialAggItem {
                    out_name: "s".into(),
                    op: PartialAggOp::Sum { expr_sql: "1".into(), distinct: false },
                },
            ],
            having_sql: None,
            order_by: vec![],
            nulls_first: vec![],
            limit: None,
            offset: 0,
        };
        assert!(
            try_compile_vec_agg(&schema, &plan).is_none(),
            "SUM(1) has zero referenced columns and must fall back to exact scalar agg"
        );
    }

    #[test]
    fn merge_worker_batches_releasing_frees_single_worker_budget() {
        let schema = TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id: 1,
            db_id: 1,
            name: "t".into(),
            columns: vec![ColumnDef {
                col_id: 1,
                name: "id".into(),
                data_type: DataType::BigInt,
                declared_type: None,
                nullable: false,
                default_expr_sql: None,
                on_update_precision: None,
                auto_increment: false,
                generated: None,
                collation: Collation::Utf8mb4Bin,
                comment: None,
            }],
            primary_key: vec!["id".into()],
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: 2,
            next_index_id: 1,
            blob_inline_threshold_bytes: 4096,
            partition: None,
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        };
        let plan = PartialAggPlan {
            database: "default".into(),
            table: "t".into(),
            table_alias: None,
            where_sql: None,
            group_by_sql: vec![],
            group_out_names: vec![],
            projection_order: vec![(false, 0, "c".into())],
            agg_items: vec![crate::partial_agg::PartialAggItem {
                out_name: "c".into(),
                op: PartialAggOp::CountStar,
            }],
            having_sql: None,
            order_by: vec![],
            nulls_first: vec![],
            limit: None,
            offset: 0,
        };
        let tenant = simpledb_common::TenantContext::default_tenant();
        let tenant_mem = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let qos = crate::qos::QueryQos::new(&tenant, std::time::Duration::from_secs(10), tenant_mem.clone());
        let mut parent_budget = CellBudget::from_qos(&qos);
        let mut worker_budget = parent_budget.fork_worker(1);
        worker_budget.charge_mem(4096).unwrap();
        assert_eq!(qos.used_bytes(), 4096);

        let batch = PartialAggBatch { rows_scanned: 1, groups: vec![] };
        let merged = merge_worker_batches_releasing(
            &schema,
            &plan,
            vec![(batch, worker_budget)],
            &mut parent_budget,
        )
        .unwrap();
        assert_eq!(merged.rows_scanned, 1);
        assert_eq!(
            qos.used_bytes(),
            0,
            "single-worker merge must immediately release worker CellBudget partition"
        );
        drop(parent_budget);
        drop(qos);
        assert_eq!(tenant_mem.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[test]
    fn try_compile_vec_agg_supports_float64_div_and_5_8_16_64_group_cols() {
        let mk_col = |id: u16, name: String, dt: DataType| ColumnDef {
            col_id: id,
            name,
            data_type: dt,
            declared_type: None,
            nullable: id != 1,
            default_expr_sql: None,
            on_update_precision: None,
            auto_increment: false,
            generated: None,
            collation: Collation::Utf8mb4Bin,
            comment: None,
        };
        let mut columns = Vec::new();
        for i in 0..66usize {
            let dt = match i % 8 {
                0 => DataType::BigInt,
                1 => DataType::Double,
                2 => DataType::Float,
                3 => DataType::Decimal { precision: 12, scale: 2 },
                4 => DataType::Date,
                5 => DataType::Timestamp,
                6 => DataType::Boolean,
                _ => DataType::Varchar(Some(32)),
            };
            columns.push(mk_col((i + 1) as u16, format!("c{i}"), dt));
        }
        columns.push(mk_col(67, "u64_col".into(), DataType::UnsignedBigInt));
        let schema = TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id: 2,
            db_id: 1,
            name: "wide_t".into(),
            columns,
            primary_key: vec!["c0".into()],
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: 68,
            next_index_id: 1,
            blob_inline_threshold_bytes: 4096,
            partition: None,
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        };

        // 1. Float64 expressions (+, -, *, /, unary -, CASE WHEN) + F64 ZoneMap extraction.
        let f_plan = PartialAggPlan {
            database: "default".into(),
            table: "wide_t".into(),
            table_alias: None,
            where_sql: Some("c1 >= 1.5 AND c1 < 100.0".into()),
            group_by_sql: vec!["c1".into()],
            group_out_names: vec!["c1".into()],
            projection_order: vec![(true, 0, "c1".into()), (false, 0, "s".into()), (false, 1, "a".into()), (false, 2, "mn".into()), (false, 3, "mx".into())],
            agg_items: vec![
                crate::partial_agg::PartialAggItem { out_name: "s".into(), op: PartialAggOp::Sum { expr_sql: "CASE WHEN c1 > 2.0 THEN (c1 + c0) / c2 ELSE -c3 * c1 END".into(), distinct: false } },
                crate::partial_agg::PartialAggItem { out_name: "a".into(), op: PartialAggOp::Avg { expr_sql: "c0 / c3".into(), distinct: false } },
                crate::partial_agg::PartialAggItem { out_name: "mn".into(), op: PartialAggOp::Min { expr_sql: "c1 - c2".into() } },
                crate::partial_agg::PartialAggItem { out_name: "mx".into(), op: PartialAggOp::Max { expr_sql: "c1".into() } },
            ],
            having_sql: None,
            order_by: vec![],
            nulls_first: vec![],
            limit: None,
            offset: 0,
        };
        let f_prog = try_compile_vec_agg(&schema, &f_plan).expect("Float64 + / + CASE WHEN must compile");
        assert!(
            f_prog.zone_preds().iter().any(|p| matches!(p, simpledb_storage::ZoneMapPred::F64Range { col_idx: 1, .. })),
            "expected F64Range ZoneMapPred for col 1"
        );

        // 2. Multi-column GROUP BY: 5, 8, 16, and 64 columns must compile; 65 must fall back.
        for ng in [5usize, 8, 16, 64] {
            let mut gcols: Vec<String> = (0..ng - 1).map(|i| format!("c{i}")).collect();
            gcols.push("u64_col".into());
            let plan = PartialAggPlan {
                database: "default".into(),
                table: "wide_t".into(),
                table_alias: None,
                where_sql: None,
                group_by_sql: gcols.clone(),
                group_out_names: gcols,
                projection_order: vec![(false, 0, "cnt".into())],
                agg_items: vec![crate::partial_agg::PartialAggItem {
                    out_name: "cnt".into(),
                    op: PartialAggOp::CountStar,
                }],
                having_sql: None,
                order_by: vec![],
                nulls_first: vec![],
                limit: None,
                offset: 0,
            };
            assert!(
                try_compile_vec_agg(&schema, &plan).is_some(),
                "GROUP BY {ng} cols must compile vectorized"
            );
        }
        let g65: Vec<String> = (0..65).map(|i| format!("c{i}")).collect();
        let plan65 = PartialAggPlan {
            database: "default".into(),
            table: "wide_t".into(),
            table_alias: None,
            where_sql: None,
            group_by_sql: g65.clone(),
            group_out_names: g65,
            projection_order: vec![(false, 0, "cnt".into())],
            agg_items: vec![crate::partial_agg::PartialAggItem {
                out_name: "cnt".into(),
                op: PartialAggOp::CountStar,
            }],
            having_sql: None,
            order_by: vec![],
            nulls_first: vec![],
            limit: None,
            offset: 0,
        };
        assert!(try_compile_vec_agg(&schema, &plan65).is_none(), "GROUP BY 65 cols must fall back");
    }

    #[tokio::test]
    async fn try_compile_vec_agg_div_precision_increment_bounds() {
        let mk_col = |id: u16, name: &str, dt: DataType| ColumnDef {
            col_id: id,
            name: name.into(),
            data_type: dt,
            declared_type: None,
            nullable: false,
            default_expr_sql: None,
            on_update_precision: None,
            auto_increment: false,
            generated: None,
            collation: Collation::Utf8mb4Bin,
            comment: None,
        };
        let schema = TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id: 3,
            db_id: 1,
            name: "div_inc_t".into(),
            columns: vec![
                mk_col(1, "id", DataType::BigInt),
                mk_col(2, "a", DataType::BigInt),
                mk_col(3, "b", DataType::BigInt),
                mk_col(4, "d", DataType::Decimal { precision: 10, scale: 2 }),
            ],
            primary_key: vec!["id".into()],
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: 5,
            next_index_id: 1,
            blob_inline_threshold_bytes: 4096,
            partition: None,
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        };
        let plan_int = PartialAggPlan {
            database: "default".into(),
            table: "div_inc_t".into(),
            table_alias: None,
            where_sql: None,
            group_by_sql: vec![],
            group_out_names: vec![],
            projection_order: vec![(false, 0, "s".into())],
            agg_items: vec![crate::partial_agg::PartialAggItem {
                out_name: "s".into(),
                op: PartialAggOp::Sum { expr_sql: "a / b".into(), distinct: false },
            }],
            having_sql: None,
            order_by: vec![],
            nulls_first: vec![],
            limit: None,
            offset: 0,
        };
        let plan_dec = PartialAggPlan {
            agg_items: vec![crate::partial_agg::PartialAggItem {
                out_name: "s".into(),
                op: PartialAggOp::Sum { expr_sql: "d / b".into(), distinct: false },
            }],
            ..plan_int.clone()
        };
        let sessions = Arc::new(crate::session::Sessions::new(
            Arc::default(),
            crate::qos::TenantMemRegistry::new(),
        ));
        let t = simpledb_common::TenantContext::default_tenant();
        let sid = sessions.open(&t).unwrap();
        sessions
            .run(&t, sid, std::time::Duration::from_secs(5), async {
                for inc in [0u8, 2, 4, 6, 26] {
                    crate::session::set_div_precision_increment(inc)?;
                    assert!(try_compile_vec_agg(&schema, &plan_int).is_some(), "int div inc={inc}");
                    assert!(try_compile_vec_agg(&schema, &plan_dec).is_some(), "dec(2) div inc={inc}");
                }
                // scale = 2 + 27 = 29 > 28 -> dec div declines, int div (0 + 27 = 27 <= 28) still compiles!
                crate::session::set_div_precision_increment(27)?;
                assert!(try_compile_vec_agg(&schema, &plan_int).is_some());
                assert!(try_compile_vec_agg(&schema, &plan_dec).is_none());
                // scale = 0 + 29 = 29 > 28 -> both decline cleanly!
                crate::session::set_div_precision_increment(29)?;
                assert!(try_compile_vec_agg(&schema, &plan_int).is_none());
                assert!(try_compile_vec_agg(&schema, &plan_dec).is_none());
                Ok(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn mixed_float_case_rejected_for_value_aggs_and_arith_allowed_for_count_only() {
        let mk_col = |id: u16, name: &str, dt: DataType| ColumnDef {
            col_id: id,
            name: name.into(),
            data_type: dt,
            declared_type: None,
            nullable: true,
            default_expr_sql: None,
            on_update_precision: None,
            auto_increment: false,
            generated: None,
            collation: Collation::Utf8mb4Bin,
            comment: None,
        };
        let schema = TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id: 4,
            db_id: 1,
            name: "mcase".into(),
            columns: vec![
                mk_col(1, "id", DataType::BigInt),
                mk_col(2, "f64", DataType::Double),
                mk_col(3, "dv", DataType::Decimal { precision: 10, scale: 2 }),
                mk_col(4, "iv", DataType::BigInt),
            ],
            primary_key: vec!["id".into()],
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: 5,
            next_index_id: 1,
            blob_inline_threshold_bytes: 4096,
            partition: None,
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        };
        let mk = |op: PartialAggOp| PartialAggPlan {
            database: "default".into(),
            table: "mcase".into(),
            table_alias: None,
            where_sql: None,
            group_by_sql: vec![],
            group_out_names: vec![],
            projection_order: vec![(false, 0, "r".into())],
            agg_items: vec![crate::partial_agg::PartialAggItem { out_name: "r".into(), op }],
            having_sql: None,
            order_by: vec![],
            nulls_first: vec![],
            limit: None,
            offset: 0,
        };
        // Mixed Float64 + Decimal/Int64 CASE WHEN MUST be rejected for SUM/AVG/MIN/MAX and arithmetic!
        for op in [
            PartialAggOp::Sum { expr_sql: "CASE WHEN id > 10 THEN f64 ELSE dv END".into(), distinct: false },
            PartialAggOp::Avg { expr_sql: "CASE WHEN id > 10 THEN f64 ELSE iv END".into(), distinct: false },
            PartialAggOp::Min { expr_sql: "CASE WHEN id > 1 THEN f64 ELSE dv END".into() },
            PartialAggOp::Max { expr_sql: "CASE WHEN id > 1 THEN f64 ELSE dv END".into() },
            PartialAggOp::Sum { expr_sql: "(CASE WHEN id > 10 THEN f64 ELSE iv END) + 1".into(), distinct: false },
            PartialAggOp::Sum { expr_sql: "(CASE WHEN id > 10 THEN f64 ELSE iv END) / 2".into(), distinct: false },
            PartialAggOp::Sum { expr_sql: "-(CASE WHEN id > 10 THEN f64 ELSE iv END)".into(), distinct: false },
        ] {
            assert!(
                try_compile_vec_agg(&schema, &mk(op.clone())).is_none(),
                "mixed float/exact CASE must fall back to scalar for {op:?}"
            );
        }
        // Allowed for direct COUNT(expr) and for pure-Float64 CASE WHEN branches.
        assert!(try_compile_vec_agg(&schema, &mk(PartialAggOp::CountExpr {
            expr_sql: "CASE WHEN f64 > 5.0 THEN f64 + dv ELSE 0 END".into(),
            distinct: false,
        })).is_some());
        assert!(try_compile_vec_agg(&schema, &mk(PartialAggOp::Sum {
            expr_sql: "CASE WHEN iv <> 0 THEN f64 / iv ELSE -f64 END".into(),
            distinct: false,
        })).is_some());
    }

    #[tokio::test]
    async fn mid_scan_flush_fallback_captures_warnings_and_drops_on_later_overflow() {
        let mk_col = |id: u16, name: &str, dt: DataType, coll: Collation| ColumnDef {
            col_id: id,
            name: name.into(),
            data_type: dt,
            declared_type: None,
            nullable: false,
            default_expr_sql: None,
            on_update_precision: None,
            auto_increment: false,
            generated: None,
            collation: coll,
            comment: None,
        };
        let schema = TableSchema {
            default_collation: Collation::MysqlGeneralCi,
            table_id: 5,
            db_id: 1,
            name: "fb_warn".into(),
            columns: vec![
                mk_col(1, "id", DataType::BigInt, Collation::Utf8mb4Bin),
                mk_col(2, "k", DataType::Varchar(Some(32)), Collation::MysqlGeneralCi),
                mk_col(3, "a", DataType::BigInt, Collation::Utf8mb4Bin),
                mk_col(4, "b", DataType::BigInt, Collation::Utf8mb4Bin),
            ],
            primary_key: vec!["id".into()],
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: 5,
            next_index_id: 1,
            blob_inline_threshold_bytes: 4096,
            partition: None,
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        };
        let plan = PartialAggPlan {
            database: "default".into(),
            table: "fb_warn".into(),
            table_alias: None,
            where_sql: None,
            group_by_sql: vec!["k".into()],
            group_out_names: vec!["k".into()],
            projection_order: vec![(true, 0, "k".into()), (false, 0, "s".into())],
            agg_items: vec![crate::partial_agg::PartialAggItem {
                out_name: "s".into(),
                op: PartialAggOp::Sum { expr_sql: "(a + 1) / b".into(), distinct: false },
            }],
            having_sql: None,
            order_by: vec![],
            nulls_first: vec![],
            limit: None,
            offset: 0,
        };
        let sessions = Arc::new(crate::session::Sessions::new(
            Arc::default(),
            crate::qos::TenantMemRegistry::new(),
        ));
        let t = simpledb_common::TenantContext::default_tenant();
        let sid = sessions.open(&t).unwrap();
        sessions
            .run(&t, sid, std::time::Duration::from_secs(5), async {
                let prog = try_compile_vec_agg(&schema, &plan).expect("plan compiles");
                // 1. Feed >= 1024 non-ASCII rows (forcing mid-scan flush_fallback with div-by-zero),
                //    followed by a row causing i64 addition overflow (`i64::MAX + 1`).
                //    Worker fails with DataOutOfRange -> session warnings MUST remain empty!
                let mut budget = CellBudget::new();
                let mut worker = VecAggWorker::new(&prog, &schema, &plan);
                let fb_row = simpledb_common::codec::encode_row_inline_datums(&[
                    Datum::Int64(1),
                    Datum::String("café".into()),
                    Datum::Int64(10),
                    Datum::Int64(0),
                ]);
                for _ in 0..=VEC_BATCH_CAP {
                    worker.feed_raw(&fb_row, &mut budget)?;
                }
                assert!(
                    crate::session::get_warnings().is_empty(),
                    "mid-scan flush_fallback must buffer warnings, not leak into session before finish()"
                );
                let ov_row = simpledb_common::codec::encode_row_inline_datums(&[
                    Datum::Int64(2),
                    Datum::String("ascii".into()),
                    Datum::Int64(i64::MAX),
                    Datum::Int64(1),
                ]);
                worker.feed_raw(&ov_row, &mut budget)?;
                let err = worker.finish(&mut budget);
                assert!(matches!(err, Err(DbError::DataOutOfRange(_))));
                assert!(
                    crate::session::get_warnings().is_empty(),
                    "failed worker must emit zero warnings into session"
                );

                // 2. Same mid-scan flush_fallback WITHOUT overflow -> finish() emits captured 1365 warnings!
                let mut worker2 = VecAggWorker::new(&prog, &schema, &plan);
                for _ in 0..=VEC_BATCH_CAP {
                    worker2.feed_raw(&fb_row, &mut budget)?;
                }
                let ok_batch = worker2.finish(&mut budget)?;
                assert_eq!(ok_batch.groups.len(), 1);
                let warns = crate::session::get_warnings();
                assert!(!warns.is_empty() && warns.iter().all(|w| w.code == 1365));
                Ok(())
            })
            .await
            .unwrap();
    }
}
