//! Stage 2: Raw-bytes predicate extraction + high-speed `ColumnBatch` vectorized partial
//! aggregation with fused single-pass raw filter+decode, CSE DAG, branchless non-null SIMD
//! loops, stack-inlined `InlineStr16` keys, and tiny-cardinality linear/FNV group table.

use crate::collated_ops::EvalStep;
use crate::dist_cell::{CellBudget, MAX_DIST_CELL_ROWS, decode_row_inline};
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
use simpledb_common::{Collation, DataType, Datum, DbError, DbResult};
use sqlparser::ast::{BinaryOperator as BO, Expr, InTarget, UnaryOperator as UO};
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;
use std::sync::atomic::Ordering;

pub const VEC_BATCH_CAP: usize = 1024;
const LINEAR_GROUP_MAX: usize = 8;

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

/// Fast non-cryptographic FNV-1a hasher for internal short group keys (5x faster than SipHash).
#[derive(Default)]
pub struct FnvHasher(u64);
impl Hasher for FnvHasher {
    #[inline]
    fn finish(&self) -> u64 { self.0 }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = if self.0 == 0 { 0xcbf29ce484222325 } else { self.0 };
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
                        strs.push(s);
                    }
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum KeyAtom {
    Null,
    I64(i64),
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

// ---------------------------------------------------------------------------
// 3. ColumnBatch + CSE expression DAG + vectorized 3VL predicates
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum ColKind {
    Int64,
    Date,
    Timestamp,
    Bool,
    Dec128 { scale: u8 },
    Str { ascii_ci: bool, pad_space: bool },
}

enum ColVec {
    Int64 { vals: Vec<i64>, valid: Vec<bool>, has_nulls: bool },
    Date { vals: Vec<i32>, valid: Vec<bool>, has_nulls: bool },
    Timestamp { vals: Vec<i64>, valid: Vec<bool>, has_nulls: bool },
    Bool { vals: Vec<bool>, valid: Vec<bool>, has_nulls: bool },
    Dec128 { vals: Vec<i128>, valid: Vec<bool>, scale: u8, has_nulls: bool },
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
    fn new(kind: ColKind) -> Self {
        match kind {
            ColKind::Int64 => Self::Int64 { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::Date => Self::Date { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::Timestamp => Self::Timestamp { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::Bool => Self::Bool { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::Dec128 { scale } => Self::Dec128 { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), scale, has_nulls: false },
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
            Self::Int64 { vals, valid, has_nulls } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Date { vals, valid, has_nulls } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Timestamp { vals, valid, has_nulls } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Bool { vals, valid, has_nulls } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Dec128 { vals, valid, has_nulls, .. } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Str { arena, spans, valid, has_nulls, .. } => { arena.clear(); spans.clear(); valid.clear(); *has_nulls = false; }
        }
    }
    fn truncate(&mut self, n: usize) {
        match self {
            Self::Int64 { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Date { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Timestamp { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Bool { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Dec128 { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Str { arena, spans, valid, .. } => {
                if n < spans.len() {
                    let end = if n == 0 {
                        0
                    } else {
                        let (s, l) = spans[n - 1];
                        (s + l) as usize
                    };
                    arena.truncate(end);
                    spans.truncate(n);
                    valid.truncate(n);
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
enum VecPred {
    ColConst { slot: usize, cond: RawPredCond },
    ColCol { left_slot: usize, op: RawCmpOp, right_slot: usize },
    And(Box<VecPred>, Box<VecPred>),
    Or(Box<VecPred>, Box<VecPred>),
    Not(Box<VecPred>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum VecExprOp {
    Col(usize),
    ConstI64(i64),
    ConstDec(i128, u8),
    Add(usize, usize),
    Sub(usize, usize),
    Mul(usize, usize),
    Div(usize, usize),
    Neg(usize),
    CaseWhen { pred_idx: usize, then_id: usize, else_id: Option<usize> },
}
#[derive(Debug, Clone, Copy)]
struct VecExprNode { op: VecExprOp, is_dec: bool, scale: u8 }
#[derive(Debug, Clone, Copy)]
enum VecAggKind { CountStar, CountExpr(usize), Sum(usize), Avg(usize), Min(usize), Max(usize) }

#[derive(Clone)]
pub struct VecAggProgram {
    pub raw_preds: ExtractedRawPreds,
    need_mask: Vec<bool>,
    max_scan_col: usize,
    col_to_slot: Vec<usize>,
    active_cols: Vec<(usize, usize)>,
    slot_kinds: Vec<ColKind>,
    group_slots: Vec<usize>,
    preds: Vec<VecPred>,
    row_pred: Option<usize>,
    nodes: Vec<VecExprNode>,
    agg_kinds: Vec<VecAggKind>,
}

fn col_kind_for(schema: &TableSchema, col_idx: usize) -> Option<ColKind> {
    let col = schema.columns.get(col_idx)?;
    if col.generated.as_ref().is_some_and(|g| !g.stored) { return None; }
    match &col.data_type {
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => Some(ColKind::Int64),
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

struct DagBuilder<'a> {
    schema: &'a TableSchema,
    scope: &'a RowScope,
    col_to_slot: Vec<usize>,
    slot_kinds: Vec<ColKind>,
    preds: Vec<VecPred>,
    nodes: Vec<VecExprNode>,
    cse: HashMap<VecExprOp, usize>,
}
impl<'a> DagBuilder<'a> {
    fn new(schema: &'a TableSchema, scope: &'a RowScope) -> Self {
        Self {
            schema,
            scope,
            col_to_slot: vec![usize::MAX; schema.columns.len()],
            slot_kinds: Vec::new(),
            preds: Vec::new(),
            nodes: Vec::new(),
            cse: HashMap::new(),
        }
    }
    fn ensure_col_slot(&mut self, ci: usize) -> Option<usize> {
        let ex = self.col_to_slot.get(ci).copied()?;
        if ex != usize::MAX { return Some(ex); }
        let slot = self.slot_kinds.len();
        self.slot_kinds.push(col_kind_for(self.schema, ci)?);
        self.col_to_slot[ci] = slot;
        Some(slot)
    }
    fn intern(&mut self, op: VecExprOp, is_dec: bool, scale: u8) -> usize {
        if let Some(&id) = self.cse.get(&op) { return id; }
        let id = self.nodes.len();
        self.nodes.push(VecExprNode { op, is_dec, scale });
        self.cse.insert(op, id);
        id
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
                None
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
        match e {
            Expr::Nested(i) | Expr::UnaryOp { op: UO::Plus, expr: i } => self.compile_expr(i),
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                let slot = self.ensure_col_slot(ex::try_resolve_col(e, self.scope)?)?;
                match self.slot_kinds[slot] {
                    ColKind::Int64 => Some(self.intern(VecExprOp::Col(slot), false, 0)),
                    ColKind::Dec128 { scale } => Some(self.intern(VecExprOp::Col(slot), true, scale)),
                    _ => None,
                }
            }
            Expr::Value(_) => match eval_const(e)? {
                Datum::Int64(v) => Some(self.intern(VecExprOp::ConstI64(v), false, 0)),
                Datum::Decimal(d) if d.scale() <= 18 => Some(self.intern(VecExprOp::ConstDec(d.mantissa(), d.scale() as u8), true, d.scale() as u8)),
                _ => None,
            },
            Expr::UnaryOp { op: UO::Minus, expr } => {
                let c = self.compile_expr(expr)?;
                let cn = self.nodes[c];
                Some(self.intern(VecExprOp::Neg(c), cn.is_dec, cn.scale))
            }
            Expr::BinaryOp { left, op, right } => {
                let (l, r) = (self.compile_expr(left)?, self.compile_expr(right)?);
                let (ln, rn) = (self.nodes[l], self.nodes[r]);
                let is_dec = ln.is_dec || rn.is_dec;
                match op {
                    BO::Plus => {
                        let scale = ln.scale.max(rn.scale);
                        if scale > 28 { return None; }
                        let (a, b) = if l <= r { (l, r) } else { (r, l) };
                        Some(self.intern(VecExprOp::Add(a, b), is_dec, scale))
                    }
                    BO::Minus => {
                        let scale = ln.scale.max(rn.scale);
                        if scale > 28 { return None; }
                        Some(self.intern(VecExprOp::Sub(l, r), is_dec, scale))
                    }
                    BO::Multiply => {
                        let scale = ln.scale.checked_add(rn.scale)?;
                        if scale > 28 { return None; }
                        let (a, b) = if l <= r { (l, r) } else { (r, l) };
                        Some(self.intern(VecExprOp::Mul(a, b), is_dec, scale))
                    }
                    BO::Divide if is_dec => {
                        let scale = ln.scale.max(rn.scale).saturating_add(4).min(18);
                        Some(self.intern(VecExprOp::Div(l, r), true, scale))
                    }
                    _ => None,
                }
            }
            Expr::Case { operand, conditions, else_result, .. } if !conditions.is_empty() => {
                let mut cur_else = match else_result {
                    None => None,
                    Some(ee) => {
                        if matches!(eval_const(ee), Some(Datum::Null)) {
                            None
                        } else {
                            Some(self.compile_expr(ee)?)
                        }
                    }
                };
                for cw in conditions.iter().rev() {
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
                    let then_id = self.compile_expr(&cw.result)?;
                    let tn = self.nodes[then_id];
                    let (is_dec, scale) = match cur_else {
                        Some(eid) => {
                            let en = self.nodes[eid];
                            (tn.is_dec || en.is_dec, tn.scale.max(en.scale))
                        }
                        None => (tn.is_dec, tn.scale),
                    };
                    if scale > 28 {
                        return None;
                    }
                    let cid = self.intern(
                        VecExprOp::CaseWhen { pred_idx, then_id, else_id: cur_else },
                        is_dec,
                        scale,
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
    if schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored)) || plan.group_by_sql.len() > 4 {
        return None;
    }
    let scope = table_scope(schema, plan.table_alias.as_deref());
    let mut b = DagBuilder::new(schema, &scope);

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
        let k = match &item.op {
            PartialAggOp::CountStar => VecAggKind::CountStar,
            PartialAggOp::CountExpr { expr_sql, distinct: false } => VecAggKind::CountExpr(b.compile_expr(parse_single_expr(expr_sql).ok()?.as_ref())?),
            PartialAggOp::Sum { expr_sql, distinct: false } => VecAggKind::Sum(b.compile_expr(parse_single_expr(expr_sql).ok()?.as_ref())?),
            PartialAggOp::Avg { expr_sql, distinct: false } => VecAggKind::Avg(b.compile_expr(parse_single_expr(expr_sql).ok()?.as_ref())?),
            PartialAggOp::Min { expr_sql } => VecAggKind::Min(b.compile_expr(parse_single_expr(expr_sql).ok()?.as_ref())?),
            PartialAggOp::Max { expr_sql } => VecAggKind::Max(b.compile_expr(parse_single_expr(expr_sql).ok()?.as_ref())?),
            _ => return None,
        };
        agg_kinds.push(k);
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
        need_mask,
        max_scan_col,
        col_to_slot: b.col_to_slot,
        active_cols,
        slot_kinds: b.slot_kinds,
        group_slots,
        preds: b.preds,
        row_pred,
        nodes: b.nodes,
        agg_kinds,
    })
}

// ---------------------------------------------------------------------------
// 4. Vectorized batch accumulator & fused single-pass execution loop
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum VecAcc {
    Count(u64),
    SumI128 { sum: i128, overflow: Option<NumSum>, count: u64 },
    SumDec128 { sum: i128, overflow: Option<NumSum>, count: u64, scale: u8 },
    ExtI64 { val: Option<i64>, is_max: bool },
    ExtDec { val: Option<i128>, scale: u8, is_max: bool },
}
impl VecAcc {
    fn new(kind: VecAggKind, nodes: &[VecExprNode]) -> Self {
        match kind {
            VecAggKind::CountStar | VecAggKind::CountExpr(_) => Self::Count(0),
            VecAggKind::Sum(nid) | VecAggKind::Avg(nid) => {
                let n = nodes[nid];
                if n.is_dec { Self::SumDec128 { sum: 0, overflow: None, count: 0, scale: n.scale } }
                else { Self::SumI128 { sum: 0, overflow: None, count: 0 } }
            }
            VecAggKind::Min(nid) | VecAggKind::Max(nid) => {
                let (is_max, n) = (matches!(kind, VecAggKind::Max(_)), nodes[nid]);
                if n.is_dec { Self::ExtDec { val: None, scale: n.scale, is_max } }
                else { Self::ExtI64 { val: None, is_max } }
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
        }
        Ok(())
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
                    let mut cur = val.unwrap_or(first);
                    if *is_max { for &v in rest { if v > cur { cur = v; } } }
                    else { for &v in rest { if v < cur { cur = v; } } }
                    *val = Some(cur);
                }
            }
        }
        Ok(())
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
            Self::ExtI64 { val, is_max } => PartialAggState::Ext { val: val.map(Datum::Int64), is_max },
            Self::ExtDec { val, scale, is_max } => PartialAggState::Ext {
                val: val.map(|m| match Decimal::try_from_i128_with_scale(m, scale as u32) {
                    Ok(d) => Datum::Decimal(d),
                    Err(_) => Datum::exact_decimal(BigDecimal::new(BigInt::from(m), scale as i64)),
                }),
                is_max,
            },
        }
    }
}

fn merge_num_sum(a: NumSum, b: NumSum) -> NumSum {
    let mut sa = PartialAggState::SumAvg { sum: Some(a), count: 1 };
    sa.merge_from(PartialAggState::SumAvg { sum: Some(b), count: 1 });
    match sa { PartialAggState::SumAvg { sum: Some(s), .. } => s, _ => NumSum::Int(0) }
}

pub struct VecAggWorker<'a> {
    prog: &'a VecAggProgram,
    cols: Vec<ColVec>,
    batch_len: usize,
    /// `(vals, valid, has_nulls)` per CSE node.
    node_vals: Vec<(Vec<i128>, Vec<bool>, bool)>,
    /// Reusable 3-valued predicate buffers (`0=False, 1=True, 2=Null`) per `prog.preds` entry.
    pred_bufs: Vec<Vec<u8>>,
    global_accs: Vec<VecAcc>,
    global_seen: bool,
    /// Inline small-cardinality key table (`<= 8` groups -> linear L1 scan; `> 8` -> FNV-1a map).
    small_keys: Vec<SmallGroupKey>,
    group_map: FastMap<SmallGroupKey, usize>,
    groups: Vec<(Vec<Datum>, Vec<VecAcc>)>,
    row_gids: Vec<usize>,
    fallback_rows: Vec<Vec<u8>>,
    pax_sel: Vec<u32>,
    pax_fb: Vec<u32>,
    pax_scratch: Vec<u8>,
    pub rows_scanned: u64,
    pub rows_prefiltered: u64,
    pub rows_decoded: u64,
}

impl<'a> VecAggWorker<'a> {
    pub fn new(prog: &'a VecAggProgram) -> Self {
        Self {
            prog,
            cols: prog.slot_kinds.iter().copied().map(ColVec::new).collect(),
            batch_len: 0,
            node_vals: prog.nodes.iter().map(|_| (Vec::with_capacity(VEC_BATCH_CAP), Vec::with_capacity(VEC_BATCH_CAP), false)).collect(),
            pred_bufs: prog.preds.iter().map(|_| Vec::with_capacity(VEC_BATCH_CAP)).collect(),
            global_accs: prog.agg_kinds.iter().map(|&k| VecAcc::new(k, &prog.nodes)).collect(),
            global_seen: false,
            small_keys: Vec::with_capacity(LINEAR_GROUP_MAX),
            group_map: FastMap::default(),
            groups: Vec::new(),
            row_gids: Vec::with_capacity(VEC_BATCH_CAP),
            fallback_rows: Vec::new(),
            pax_sel: Vec::with_capacity(512),
            pax_fb: Vec::new(),
            pax_scratch: Vec::with_capacity(256),
            rows_scanned: 0,
            rows_prefiltered: 0,
            rows_decoded: 0,
        }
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
                pax.reconstruct_raw_row_into(ri as usize, &mut scratch);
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

        for pred in &self.prog.raw_preds.preds {
            if sel.is_empty() {
                break;
            }
            let ci = pred.col_idx;
            let meta = pax.col_meta(ci).unwrap();
            match (meta.kind, &pred.cond) {
                (PaxColKind::AllNull, RawPredCond::IsNull) => {}
                (PaxColKind::AllNull, _) => {
                    sel.clear();
                }
                (PaxColKind::Date, RawPredCond::DateCmp(op, rhs)) => {
                    let (_, bm, data) = pax.fixed_col_raw(ci).unwrap();
                    let mut w = 0usize;
                    for i in 0..sel.len() {
                        let ri = sel[i] as usize;
                        if let Some(bm) = bm
                            && (bm[ri >> 3] & (1u8 << (ri & 7))) == 0
                        {
                            continue;
                        }
                        let v = i32::from_le_bytes(data[ri * 4..ri * 4 + 4].try_into().unwrap());
                        if op.matches_ord(v.cmp(rhs)) {
                            sel[w] = sel[i];
                            w += 1;
                        }
                    }
                    sel.truncate(w);
                }
                (PaxColKind::Date, RawPredCond::DateBetween(lo, hi)) => {
                    let (_, bm, data) = pax.fixed_col_raw(ci).unwrap();
                    let mut w = 0usize;
                    for i in 0..sel.len() {
                        let ri = sel[i] as usize;
                        if let Some(bm) = bm
                            && (bm[ri >> 3] & (1u8 << (ri & 7))) == 0
                        {
                            continue;
                        }
                        let v = i32::from_le_bytes(data[ri * 4..ri * 4 + 4].try_into().unwrap());
                        if v >= *lo && v <= *hi {
                            sel[w] = sel[i];
                            w += 1;
                        }
                    }
                    sel.truncate(w);
                }
                (PaxColKind::I64, RawPredCond::I64Cmp(op, rhs)) => {
                    let (_, bm, data) = pax.fixed_col_raw(ci).unwrap();
                    let mut w = 0usize;
                    for i in 0..sel.len() {
                        let ri = sel[i] as usize;
                        if let Some(bm) = bm
                            && (bm[ri >> 3] & (1u8 << (ri & 7))) == 0
                        {
                            continue;
                        }
                        let v = i64::from_le_bytes(data[ri * 8..ri * 8 + 8].try_into().unwrap());
                        if op.matches_ord(v.cmp(rhs)) {
                            sel[w] = sel[i];
                            w += 1;
                        }
                    }
                    sel.truncate(w);
                }
                (PaxColKind::I64, RawPredCond::I64Between(lo, hi)) => {
                    let (_, bm, data) = pax.fixed_col_raw(ci).unwrap();
                    let mut w = 0usize;
                    for i in 0..sel.len() {
                        let ri = sel[i] as usize;
                        if let Some(bm) = bm
                            && (bm[ri >> 3] & (1u8 << (ri & 7))) == 0
                        {
                            continue;
                        }
                        let v = i64::from_le_bytes(data[ri * 8..ri * 8 + 8].try_into().unwrap());
                        if v >= *lo && v <= *hi {
                            sel[w] = sel[i];
                            w += 1;
                        }
                    }
                    sel.truncate(w);
                }
                (PaxColKind::I64 | PaxColKind::Date | PaxColKind::Timestamp | PaxColKind::Decimal16 | PaxColKind::Bool | PaxColKind::F64 | PaxColKind::U64, _) => {
                    let (kind, bm, data) = pax.fixed_col_raw(ci).unwrap();
                    let (tag, width) = match kind {
                        PaxColKind::I64 => (cell_tags::INT64, 8usize),
                        PaxColKind::Date => (cell_tags::DATE, 4usize),
                        PaxColKind::Timestamp => (cell_tags::TIMESTAMP, 8usize),
                        PaxColKind::Decimal16 => (cell_tags::DECIMAL, 16usize),
                        PaxColKind::Bool => (cell_tags::BOOL, 1usize),
                        PaxColKind::F64 => (cell_tags::FLOAT64, 8usize),
                        PaxColKind::U64 => (cell_tags::UINT64, 8usize),
                        _ => unreachable!(),
                    };
                    let mut w = 0usize;
                    for i in 0..sel.len() {
                        let ri = sel[i] as usize;
                        let is_null = bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0);
                        let m = if is_null {
                            simpledb_common::codec::eval_raw_cell(cell_tags::NULL, &[], &pred.cond)
                        } else {
                            simpledb_common::codec::eval_raw_cell(
                                tag,
                                &data[ri * width..(ri + 1) * width],
                                &pred.cond,
                            )
                        };
                        match m {
                            RawMatch::ExactMatch => {
                                sel[w] = sel[i];
                                w += 1;
                            }
                            RawMatch::Reject => {}
                            RawMatch::NeedsFallback => fb.push(sel[i]),
                        }
                    }
                    sel.truncate(w);
                }
                (PaxColKind::Str | PaxColKind::Bytes, _) => {
                    let (kind, bm, offs, payload) = pax.var_col_raw(ci).unwrap();
                    let tag = if kind == PaxColKind::Str { cell_tags::STRING } else { cell_tags::BYTES };
                    let mut w = 0usize;
                    for i in 0..sel.len() {
                        let ri = sel[i] as usize;
                        let is_null = bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0);
                        let m = if is_null {
                            simpledb_common::codec::eval_raw_cell(cell_tags::NULL, &[], &pred.cond)
                        } else {
                            let s = u32::from_le_bytes(offs[ri * 4..ri * 4 + 4].try_into().unwrap()) as usize;
                            let e = u32::from_le_bytes(offs[(ri + 1) * 4..(ri + 2) * 4].try_into().unwrap()) as usize;
                            simpledb_common::codec::eval_raw_cell(tag, &payload[s..e], &pred.cond)
                        };
                        match m {
                            RawMatch::ExactMatch => {
                                sel[w] = sel[i];
                                w += 1;
                            }
                            RawMatch::Reject => {}
                            RawMatch::NeedsFallback => fb.push(sel[i]),
                        }
                    }
                    sel.truncate(w);
                }
                (PaxColKind::Generic, _) => {
                    fb.extend_from_slice(&sel);
                    sel.clear();
                }
            }
        }

        let rejected = rows.len() - sel.len() - fb.len();
        self.rows_prefiltered += rejected as u64;

        // Step 2: Ungrouped COUNT(*) — O(1) without touching ANY value columns!
        if self.prog.slot_kinds.is_empty() {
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
            let direct_eligible = self.prog.active_cols.iter().all(|&(ci, slot)| {
                let Some(m) = pax.col_meta(ci) else { return false; };
                match (&self.cols[slot], m.kind) {
                    (ColVec::Int64 { .. }, PaxColKind::I64 | PaxColKind::AllNull) => true,
                    (ColVec::Date { .. }, PaxColKind::Date | PaxColKind::AllNull) => true,
                    (ColVec::Timestamp { .. }, PaxColKind::Timestamp | PaxColKind::AllNull) => true,
                    (ColVec::Bool { .. }, PaxColKind::Bool | PaxColKind::AllNull) => true,
                    (ColVec::Dec128 { .. }, PaxColKind::Decimal16 | PaxColKind::I64 | PaxColKind::AllNull) => true,
                    (ColVec::Str { .. }, PaxColKind::Str | PaxColKind::AllNull) => true,
                    _ => false,
                }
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
                    let mut chunk_ok = true;
                    for &(ci, slot) in &self.prog.active_cols {
                        let kind = pax.col_meta(ci).unwrap().kind;
                        match (&mut self.cols[slot], kind) {
                            (ColVec::Int64 { vals, valid, has_nulls }, PaxColKind::AllNull) => {
                                vals.resize(prev_len + chunk.len(), 0);
                                valid.resize(prev_len + chunk.len(), false);
                                *has_nulls = true;
                            }
                            (ColVec::Int64 { vals, valid, has_nulls }, PaxColKind::I64) => {
                                let (_, bm, data) = pax.fixed_col_raw(ci).unwrap();
                                if let Some(bm) = bm {
                                    for &r in chunk {
                                        let ri = r as usize;
                                        if (bm[ri >> 3] & (1u8 << (ri & 7))) == 0 {
                                            vals.push(0);
                                            valid.push(false);
                                            *has_nulls = true;
                                        } else {
                                            vals.push(i64::from_le_bytes(data[ri * 8..ri * 8 + 8].try_into().unwrap()));
                                            valid.push(true);
                                        }
                                    }
                                } else {
                                    for &r in chunk {
                                        let ri = r as usize;
                                        vals.push(i64::from_le_bytes(data[ri * 8..ri * 8 + 8].try_into().unwrap()));
                                    }
                                    valid.resize(prev_len + chunk.len(), true);
                                }
                            }
                            (ColVec::Date { vals, valid, has_nulls }, PaxColKind::AllNull) => {
                                vals.resize(prev_len + chunk.len(), 0);
                                valid.resize(prev_len + chunk.len(), false);
                                *has_nulls = true;
                            }
                            (ColVec::Date { vals, valid, has_nulls }, PaxColKind::Date) => {
                                let (_, bm, data) = pax.fixed_col_raw(ci).unwrap();
                                if let Some(bm) = bm {
                                    for &r in chunk {
                                        let ri = r as usize;
                                        if (bm[ri >> 3] & (1u8 << (ri & 7))) == 0 {
                                            vals.push(0);
                                            valid.push(false);
                                            *has_nulls = true;
                                        } else {
                                            vals.push(i32::from_le_bytes(data[ri * 4..ri * 4 + 4].try_into().unwrap()));
                                            valid.push(true);
                                        }
                                    }
                                } else {
                                    for &r in chunk {
                                        let ri = r as usize;
                                        vals.push(i32::from_le_bytes(data[ri * 4..ri * 4 + 4].try_into().unwrap()));
                                    }
                                    valid.resize(prev_len + chunk.len(), true);
                                }
                            }
                            (ColVec::Dec128 { vals, valid, has_nulls, .. }, PaxColKind::AllNull) => {
                                vals.resize(prev_len + chunk.len(), 0);
                                valid.resize(prev_len + chunk.len(), false);
                                *has_nulls = true;
                            }
                            (ColVec::Dec128 { vals, valid, scale, has_nulls }, PaxColKind::Decimal16) => {
                                let (_, bm, data) = pax.fixed_col_raw(ci).unwrap();
                                let sc = *scale;
                                for &r in chunk {
                                    let ri = r as usize;
                                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                                        vals.push(0);
                                        valid.push(false);
                                        *has_nulls = true;
                                    } else {
                                        let Some((m, ds)) = simpledb_common::codec::decode_raw_decimal_parts(
                                            data[ri * 16..ri * 16 + 16].try_into().unwrap(),
                                        ) else {
                                            chunk_ok = false;
                                            break;
                                        };
                                        if ds == sc {
                                            vals.push(m);
                                            valid.push(true);
                                        } else if ds < sc {
                                            if let Some(am) = m.checked_mul(POW10[(sc - ds) as usize]) {
                                                vals.push(am);
                                                valid.push(true);
                                            } else {
                                                chunk_ok = false;
                                                break;
                                            }
                                        } else {
                                            chunk_ok = false;
                                            break;
                                        }
                                    }
                                }
                            }
                            (ColVec::Dec128 { vals, valid, scale, has_nulls }, PaxColKind::I64) => {
                                let (_, bm, data) = pax.fixed_col_raw(ci).unwrap();
                                let mult = POW10[*scale as usize];
                                for &r in chunk {
                                    let ri = r as usize;
                                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                                        vals.push(0);
                                        valid.push(false);
                                        *has_nulls = true;
                                    } else {
                                        let v = i64::from_le_bytes(data[ri * 8..ri * 8 + 8].try_into().unwrap()) as i128;
                                        if let Some(am) = v.checked_mul(mult) {
                                            vals.push(am);
                                            valid.push(true);
                                        } else {
                                            chunk_ok = false;
                                            break;
                                        }
                                    }
                                }
                            }
                            (ColVec::Timestamp { vals, valid, has_nulls }, PaxColKind::AllNull) => {
                                vals.resize(prev_len + chunk.len(), 0);
                                valid.resize(prev_len + chunk.len(), false);
                                *has_nulls = true;
                            }
                            (ColVec::Timestamp { vals, valid, has_nulls }, PaxColKind::Timestamp) => {
                                let (_, bm, data) = pax.fixed_col_raw(ci).unwrap();
                                if let Some(bm) = bm {
                                    for &r in chunk {
                                        let ri = r as usize;
                                        if (bm[ri >> 3] & (1u8 << (ri & 7))) == 0 {
                                            vals.push(0);
                                            valid.push(false);
                                            *has_nulls = true;
                                        } else {
                                            vals.push(i64::from_le_bytes(data[ri * 8..ri * 8 + 8].try_into().unwrap()));
                                            valid.push(true);
                                        }
                                    }
                                } else {
                                    for &r in chunk {
                                        let ri = r as usize;
                                        vals.push(i64::from_le_bytes(data[ri * 8..ri * 8 + 8].try_into().unwrap()));
                                    }
                                    valid.resize(prev_len + chunk.len(), true);
                                }
                            }
                            (ColVec::Bool { vals, valid, has_nulls }, PaxColKind::AllNull) => {
                                vals.resize(prev_len + chunk.len(), false);
                                valid.resize(prev_len + chunk.len(), false);
                                *has_nulls = true;
                            }
                            (ColVec::Bool { vals, valid, has_nulls }, PaxColKind::Bool) => {
                                let (_, bm, data) = pax.fixed_col_raw(ci).unwrap();
                                if let Some(bm) = bm {
                                    for &r in chunk {
                                        let ri = r as usize;
                                        if (bm[ri >> 3] & (1u8 << (ri & 7))) == 0 {
                                            vals.push(false);
                                            valid.push(false);
                                            *has_nulls = true;
                                        } else {
                                            vals.push(data[ri] != 0);
                                            valid.push(true);
                                        }
                                    }
                                } else {
                                    for &r in chunk {
                                        vals.push(data[r as usize] != 0);
                                    }
                                    valid.resize(prev_len + chunk.len(), true);
                                }
                            }
                            (ColVec::Str { arena, spans, valid, has_nulls, .. }, PaxColKind::AllNull) => {
                                let off = arena.len() as u32;
                                spans.resize(prev_len + chunk.len(), (off, 0));
                                valid.resize(prev_len + chunk.len(), false);
                                *has_nulls = true;
                            }
                            (ColVec::Str { arena, spans, valid, ascii_ci, has_nulls, .. }, PaxColKind::Str) => {
                                let (_, bm, offs, payload) = pax.var_col_raw(ci).unwrap();
                                let ci_flag = *ascii_ci;
                                for &r in chunk {
                                    let ri = r as usize;
                                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                                        spans.push((arena.len() as u32, 0));
                                        valid.push(false);
                                        *has_nulls = true;
                                    } else {
                                        let s = u32::from_le_bytes(offs[ri * 4..ri * 4 + 4].try_into().unwrap()) as usize;
                                        let e = u32::from_le_bytes(offs[(ri + 1) * 4..(ri + 2) * 4].try_into().unwrap()) as usize;
                                        let sl = &payload[s..e];
                                        if (ci_flag && !sl.is_ascii()) || arena.len().saturating_add(sl.len()) > u32::MAX as usize {
                                            chunk_ok = false;
                                            break;
                                        }
                                        let start = arena.len() as u32;
                                        arena.extend_from_slice(sl);
                                        spans.push((start, sl.len() as u32));
                                        valid.push(true);
                                    }
                                }
                            }
                            _ => {
                                chunk_ok = false;
                            }
                        }
                        if !chunk_ok {
                            break;
                        }
                    }

                    if chunk_ok {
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
                pax.reconstruct_raw_row_into(ri as usize, &mut scratch);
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
        if self.prog.slot_kinds.is_empty() {
            match eval_raw_row_preds_exact(raw, &self.prog.raw_preds.preds, self.prog.raw_preds.max_col)? {
                RawMatch::Reject => { self.rows_prefiltered += 1; return Ok(()); }
                RawMatch::NeedsFallback => {
                    budget.charge_mem(raw.len() as u64 + 32)?;
                    self.fallback_rows.push(raw.to_vec());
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
                    ColVec::Date { vals, valid, has_nulls } => match tag {
                        cell_tags::NULL => { vals.push(0); valid.push(false); *has_nulls = true; Ok(true) }
                        cell_tags::DATE => { vals.push(i32::from_le_bytes(cb.try_into().unwrap())); valid.push(true); Ok(true) }
                        _ => Ok(false),
                    },
                    ColVec::Dec128 { vals, valid, scale, has_nulls } => match tag {
                        cell_tags::NULL => { vals.push(0); valid.push(false); *has_nulls = true; Ok(true) }
                        cell_tags::DECIMAL => {
                            let Some((m, ds)) = simpledb_common::codec::decode_raw_decimal_parts(cb.try_into().unwrap()) else { return Ok(false); };
                            if ds == *scale { vals.push(m); valid.push(true); Ok(true) }
                            else if ds < *scale {
                                match m.checked_mul(POW10[(*scale - ds) as usize]) {
                                    Some(am) => { vals.push(am); valid.push(true); Ok(true) }
                                    None => Ok(false),
                                }
                            } else { Ok(false) }
                        }
                        cell_tags::INT64 => {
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
                            if (*ascii_ci && !cb.is_ascii()) || arena.len().saturating_add(cb.len()) > u32::MAX as usize {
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
                return Ok(());
            }
            RawMatch::NeedsFallback => {
                for c in &mut self.cols { c.truncate(prev_len); }
                self.rows_decoded += 1;
                budget.charge_mem(raw.len() as u64 + 32)?;
                self.fallback_rows.push(raw.to_vec());
                return Ok(());
            }
            RawMatch::ExactMatch => {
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

        // Step 0: Evaluate any compiled vectorized 3VL predicates (used by residual WHERE & CASE WHEN).
        for (pi, pred) in self.prog.preds.iter().enumerate() {
            let buf = &mut self.pred_bufs[pi];
            buf.clear();
            eval_vec_pred(pred, &self.cols, n, buf)?;
        }

        // Step A: Evaluate CSE DAG with branchless non-null fast paths & strict checked overflow (Bug B1 fix)!
        for (nid, node) in self.prog.nodes.iter().enumerate() {
            match node.op {
                VecExprOp::Col(slot) => {
                    let (dv, dok, dnull) = &mut self.node_vals[nid];
                    dv.clear(); dok.clear();
                    match &self.cols[slot] {
                        ColVec::Int64 { vals, valid, has_nulls } => {
                            dv.extend(vals.iter().map(|&v| v as i128));
                            *dnull = *has_nulls;
                            if *has_nulls { dok.extend_from_slice(valid); }
                        }
                        ColVec::Dec128 { vals, valid, has_nulls, .. } => {
                            dv.extend_from_slice(vals);
                            *dnull = *has_nulls;
                            if *has_nulls { dok.extend_from_slice(valid); }
                        }
                        _ => return Err(DbError::Internal("invalid vec col kind in expr".into())),
                    }
                }
                VecExprOp::ConstI64(c) => {
                    let (dv, dok, dnull) = &mut self.node_vals[nid];
                    dv.clear(); dok.clear(); dv.resize(n, c as i128); *dnull = false;
                }
                VecExprOp::ConstDec(m, _) => {
                    let (dv, dok, dnull) = &mut self.node_vals[nid];
                    dv.clear(); dok.clear(); dv.resize(n, m); *dnull = false;
                }
                VecExprOp::Neg(cid) => {
                    let (src, dst) = self.node_vals.split_at_mut(nid);
                    let (sv, sok, snull) = &src[cid];
                    let (dv, dok, dnull) = &mut dst[0];
                    dv.clear(); dok.clear(); *dnull = *snull;
                    if !*snull {
                        for &x in &sv[..n] {
                            let v = x.checked_neg().ok_or_else(|| DbError::DataOutOfRange("neg overflow".into()))?;
                            if !node.is_dec && i64::try_from(v).is_err() {
                                return Err(DbError::DataOutOfRange("i64 neg overflow".into()));
                            }
                            dv.push(v);
                        }
                    } else {
                        for i in 0..n {
                            if sok[i] {
                                let v = sv[i].checked_neg().ok_or_else(|| DbError::DataOutOfRange("neg overflow".into()))?;
                                if !node.is_dec && i64::try_from(v).is_err() {
                                    return Err(DbError::DataOutOfRange("i64 neg overflow".into()));
                                }
                                dv.push(v); dok.push(true);
                            } else { dv.push(0); dok.push(false); }
                        }
                    }
                }
                VecExprOp::Add(a, b) | VecExprOp::Sub(a, b) => {
                    let is_sub = matches!(node.op, VecExprOp::Sub(_, _));
                    let (mul_a, mul_b) = (POW10[(node.scale - self.prog.nodes[a].scale) as usize], POW10[(node.scale - self.prog.nodes[b].scale) as usize]);
                    let (src, dst) = self.node_vals.split_at_mut(nid);
                    let ((av, aok, anull), (bv, bok, bnull)) = (&src[a], &src[b]);
                    let (dv, dok, dnull) = &mut dst[0];
                    dv.clear(); dok.clear(); *dnull = *anull || *bnull;
                    let step = |x: i128, y: i128| -> DbResult<i128> {
                        // Bug B1 fix: checked_mul (never saturating_mul!) + i64 range check for pure-int exprs.
                        let la = if mul_a == 1 { x } else { x.checked_mul(mul_a).ok_or_else(|| DbError::DataOutOfRange("scale mul overflow".into()))? };
                        let rb = if mul_b == 1 { y } else { y.checked_mul(mul_b).ok_or_else(|| DbError::DataOutOfRange("scale mul overflow".into()))? };
                        let v = (if is_sub { la.checked_sub(rb) } else { la.checked_add(rb) })
                            .ok_or_else(|| DbError::DataOutOfRange("add/sub overflow".into()))?;
                        if !node.is_dec && i64::try_from(v).is_err() {
                            return Err(DbError::DataOutOfRange("i64 add/sub overflow".into()));
                        }
                        Ok(v)
                    };
                    if !*dnull {
                        for i in 0..n { dv.push(step(av[i], bv[i])?); }
                    } else {
                        for i in 0..n {
                            if (!*anull || aok[i]) && (!*bnull || bok[i]) { dv.push(step(av[i], bv[i])?); dok.push(true); }
                            else { dv.push(0); dok.push(false); }
                        }
                    }
                }
                VecExprOp::Mul(a, b) => {
                    let (src, dst) = self.node_vals.split_at_mut(nid);
                    let ((av, aok, anull), (bv, bok, bnull)) = (&src[a], &src[b]);
                    let (dv, dok, dnull) = &mut dst[0];
                    dv.clear(); dok.clear(); *dnull = *anull || *bnull;
                    let step = |x: i128, y: i128| -> DbResult<i128> {
                        let v = x.checked_mul(y).ok_or_else(|| DbError::DataOutOfRange("mul overflow".into()))?;
                        if !node.is_dec && i64::try_from(v).is_err() {
                            return Err(DbError::DataOutOfRange("i64 mul overflow".into()));
                        }
                        Ok(v)
                    };
                    if !*dnull {
                        for i in 0..n { dv.push(step(av[i], bv[i])?); }
                    } else {
                        for i in 0..n {
                            if (!*anull || aok[i]) && (!*bnull || bok[i]) { dv.push(step(av[i], bv[i])?); dok.push(true); }
                            else { dv.push(0); dok.push(false); }
                        }
                    }
                }
                VecExprOp::Div(a, b) => {
                    let (sa, sb, st) = (self.prog.nodes[a].scale as u32, self.prog.nodes[b].scale as u32, node.scale as u32);
                    let (src, dst) = self.node_vals.split_at_mut(nid);
                    let ((av, aok, anull), (bv, bok, bnull)) = (&src[a], &src[b]);
                    let (dv, dok, dnull) = &mut dst[0];
                    dv.clear(); dok.clear(); *dnull = *anull || *bnull;
                    let step = |x: i128, y: i128| -> DbResult<i128> {
                        if y == 0 {
                            return Err(DbError::DataOutOfRange("div by zero fallback".into()));
                        }
                        let da = Decimal::try_from_i128_with_scale(x, sa)
                            .map_err(|_| DbError::DataOutOfRange("div operand overflow".into()))?;
                        let db = Decimal::try_from_i128_with_scale(y, sb)
                            .map_err(|_| DbError::DataOutOfRange("div operand overflow".into()))?;
                        let q = da.checked_div(db)
                            .ok_or_else(|| DbError::DataOutOfRange("div overflow".into()))?;
                        let qs = q.scale();
                        if qs == st {
                            Ok(q.mantissa())
                        } else if qs < st {
                            q.mantissa()
                                .checked_mul(POW10[(st - qs) as usize])
                                .ok_or_else(|| DbError::DataOutOfRange("div rescale overflow".into()))
                        } else {
                            // Quotient carries more fractional digits than node.scale: fall back cleanly.
                            Err(DbError::DataOutOfRange("div precision fallback".into()))
                        }
                    };
                    if !*dnull {
                        for i in 0..n { dv.push(step(av[i], bv[i])?); }
                    } else {
                        for i in 0..n {
                            if (!*anull || aok[i]) && (!*bnull || bok[i]) { dv.push(step(av[i], bv[i])?); dok.push(true); }
                            else { dv.push(0); dok.push(false); }
                        }
                    }
                }
                VecExprOp::CaseWhen { pred_idx, then_id, else_id } => {
                    let mul_t = POW10[(node.scale - self.prog.nodes[then_id].scale) as usize];
                    let mul_e = else_id.map_or(1, |eid| POW10[(node.scale - self.prog.nodes[eid].scale) as usize]);
                    let cond = &self.pred_bufs[pred_idx];
                    let (src, dst) = self.node_vals.split_at_mut(nid);
                    let (tv, tok, tnull) = &src[then_id];
                    let (dv, dok, dnull) = &mut dst[0];
                    dv.clear(); dok.clear();
                    match else_id {
                        Some(eid) => {
                            let (ev, eok, enull) = &src[eid];
                            *dnull = *tnull || *enull;
                            if !*dnull {
                                for i in 0..n {
                                    let v = if cond[i] == 1 {
                                        if mul_t == 1 { tv[i] } else { tv[i].checked_mul(mul_t).ok_or_else(|| DbError::DataOutOfRange("case scale overflow".into()))? }
                                    } else if mul_e == 1 {
                                        ev[i]
                                    } else {
                                        ev[i].checked_mul(mul_e).ok_or_else(|| DbError::DataOutOfRange("case scale overflow".into()))?
                                    };
                                    dv.push(v);
                                }
                            } else {
                                for i in 0..n {
                                    if cond[i] == 1 {
                                        if !*tnull || tok[i] {
                                            let v = if mul_t == 1 { tv[i] } else { tv[i].checked_mul(mul_t).ok_or_else(|| DbError::DataOutOfRange("case scale overflow".into()))? };
                                            dv.push(v); dok.push(true);
                                        } else { dv.push(0); dok.push(false); }
                                    } else if !*enull || eok[i] {
                                        let v = if mul_e == 1 { ev[i] } else { ev[i].checked_mul(mul_e).ok_or_else(|| DbError::DataOutOfRange("case scale overflow".into()))? };
                                        dv.push(v); dok.push(true);
                                    } else { dv.push(0); dok.push(false); }
                                }
                            }
                        }
                        None => {
                            *dnull = true;
                            for i in 0..n {
                                if cond[i] == 1 && (!*tnull || tok[i]) {
                                    let v = if mul_t == 1 { tv[i] } else { tv[i].checked_mul(mul_t).ok_or_else(|| DbError::DataOutOfRange("case scale overflow".into()))? };
                                    dv.push(v); dok.push(true);
                                } else {
                                    dv.push(0); dok.push(false);
                                }
                            }
                        }
                    }
                }
            }
        }

        let row_mask = self.prog.row_pred.map(|pi| &self.pred_bufs[pi][..n]);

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
                                let (_, ok, hnull) = &self.node_vals[nid];
                                if let VecAcc::Count(c) = acc {
                                    if !*hnull {
                                        *c += kept;
                                    } else {
                                        for i in 0..n { if mask[i] == 1 && ok[i] { *c += 1; } }
                                    }
                                }
                            }
                            VecAggKind::Sum(nid) | VecAggKind::Avg(nid) | VecAggKind::Min(nid) | VecAggKind::Max(nid) => {
                                let (vals, ok, hnull) = &self.node_vals[nid];
                                if !*hnull {
                                    for i in 0..n { if mask[i] == 1 { acc.add_val(vals[i])?; } }
                                } else {
                                    for i in 0..n { if mask[i] == 1 && ok[i] { acc.add_val(vals[i])?; } }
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
                            let (_, ok, hnull) = &self.node_vals[nid];
                            if let VecAcc::Count(c) = acc {
                                *c += if !*hnull { n as u64 } else { ok.iter().filter(|&&b| b).count() as u64 };
                            }
                        }
                        VecAggKind::Sum(nid) | VecAggKind::Avg(nid) | VecAggKind::Min(nid) | VecAggKind::Max(nid) => {
                            let (vals, ok, hnull) = &self.node_vals[nid];
                            if !*hnull {
                                acc.add_slice(&vals[..n])?;
                            } else {
                                for i in 0..n { if ok[i] { acc.add_val(vals[i])?; } }
                            }
                        }
                    }
                }
            }
        } else {
            let g_len = self.prog.group_slots.len();
            self.row_gids.clear();
            let row_mask_owned = self.prog.row_pred;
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
                    key.atoms[gi] = match &self.cols[slot] {
                        ColVec::Int64 { vals, valid, has_nulls } => if !*has_nulls || valid[row_i] { KeyAtom::I64(vals[row_i]) } else { KeyAtom::Null },
                        ColVec::Date { vals, valid, has_nulls } => if !*has_nulls || valid[row_i] { KeyAtom::Date(vals[row_i]) } else { KeyAtom::Null },
                        ColVec::Timestamp { vals, valid, has_nulls } => if !*has_nulls || valid[row_i] { KeyAtom::Timestamp(vals[row_i]) } else { KeyAtom::Null },
                        ColVec::Bool { vals, valid, has_nulls } => if !*has_nulls || valid[row_i] { KeyAtom::Bool(vals[row_i]) } else { KeyAtom::Null },
                        ColVec::Dec128 { vals, valid, scale, has_nulls } => if !*has_nulls || valid[row_i] { KeyAtom::Dec128(vals[row_i], *scale) } else { KeyAtom::Null },
                        ColVec::Str { arena, spans, valid, ascii_ci, pad_space, has_nulls } => {
                            if !*has_nulls || valid[row_i] {
                                let (s, l) = spans[row_i];
                                let sl = &arena[s as usize..(s + l) as usize];
                                str_bytes_to_key_atom(sl, *ascii_ci, *pad_space)
                                    .ok_or_else(|| DbError::DataOutOfRange("non-ASCII in vec Str".into()))?
                            } else { KeyAtom::Null }
                        }
                    };
                }
                let gidx = if self.group_map.is_empty() {
                    match self.small_keys.iter().position(|k| *k == key) {
                        Some(pos) => pos,
                        None => self.insert_group(key, row_i, budget)?,
                    }
                } else if let Some(&pos) = self.group_map.get(&key) {
                    pos
                } else {
                    self.insert_group(key, row_i, budget)?
                };
                self.row_gids.push(gidx);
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
                        let (_, ok, hnull) = &self.node_vals[nid];
                        if !*hnull && !has_filter {
                            for &g in gids { if let VecAcc::Count(c) = &mut self.groups[g].1[ai] { *c += 1; } }
                        } else {
                            for (i, &g) in gids.iter().enumerate() {
                                if g != usize::MAX && (!*hnull || ok[i]) && let VecAcc::Count(c) = &mut self.groups[g].1[ai] { *c += 1; }
                            }
                        }
                    }
                    VecAggKind::Sum(nid) | VecAggKind::Avg(nid) | VecAggKind::Min(nid) | VecAggKind::Max(nid) => {
                        let (vals, ok, hnull) = &self.node_vals[nid];
                        if !*hnull && !has_filter {
                            for (&g, &v) in gids.iter().zip(&vals[..n]) { self.groups[g].1[ai].add_val(v)?; }
                        } else {
                            for (i, &g) in gids.iter().enumerate() {
                                if g != usize::MAX && (!*hnull || ok[i]) { self.groups[g].1[ai].add_val(vals[i])?; }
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

    #[cold]
    fn insert_group(&mut self, key: SmallGroupKey, row_i: usize, budget: &mut CellBudget) -> DbResult<usize> {
        if self.groups.len() >= MAX_DIST_CELL_ROWS {
            return Err(DbError::QueryLimitExceeded(format!("distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})")));
        }
        let mut orig_gv = Vec::with_capacity(self.prog.group_slots.len());
        for &slot in &self.prog.group_slots {
            let d = match &self.cols[slot] {
                ColVec::Int64 { vals, valid, has_nulls } => if !*has_nulls || valid[row_i] { Datum::Int64(vals[row_i]) } else { Datum::Null },
                ColVec::Date { vals, valid, has_nulls } => if !*has_nulls || valid[row_i] { Datum::Date(vals[row_i]) } else { Datum::Null },
                ColVec::Timestamp { vals, valid, has_nulls } => if !*has_nulls || valid[row_i] { Datum::Timestamp(vals[row_i]) } else { Datum::Null },
                ColVec::Bool { vals, valid, has_nulls } => if !*has_nulls || valid[row_i] { Datum::Bool(vals[row_i]) } else { Datum::Null },
                ColVec::Dec128 { vals, valid, scale, has_nulls } => if !*has_nulls || valid[row_i] {
                    match Decimal::try_from_i128_with_scale(vals[row_i], *scale as u32) {
                        Ok(dec) => Datum::Decimal(dec),
                        Err(_) => Datum::exact_decimal(BigDecimal::new(BigInt::from(vals[row_i]), *scale as i64)),
                    }
                } else { Datum::Null },
                ColVec::Str { arena, spans, valid, has_nulls, .. } => if !*has_nulls || valid[row_i] {
                    let (s, l) = spans[row_i];
                    let sl = &arena[s as usize..(s + l) as usize];
                    Datum::String(std::str::from_utf8(sl).map_err(|_| DbError::Corruption("invalid utf8 in row".into()))?.to_owned())
                } else { Datum::Null },
            };
            orig_gv.push(d);
        }
        budget.charge_mem(approx_row_bytes(&orig_gv) + 96 + (self.prog.agg_kinds.len() as u64) * 48)?;
        let idx = self.groups.len();
        self.groups.push((orig_gv, self.prog.agg_kinds.iter().map(|&k| VecAcc::new(k, &self.prog.nodes)).collect()));
        if self.group_map.is_empty() && self.small_keys.len() < LINEAR_GROUP_MAX {
            self.small_keys.push(key);
        } else {
            if self.group_map.is_empty() {
                for (i, k) in self.small_keys.drain(..).enumerate() { self.group_map.insert(k, i); }
            }
            self.group_map.insert(key, idx);
        }
        Ok(idx)
    }

    pub fn finish(mut self, schema: &TableSchema, plan: &PartialAggPlan, budget: &mut CellBudget) -> DbResult<PartialAggBatch> {
        self.flush_batch(budget)?;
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
        if self.fallback_rows.is_empty() { return Ok(main_batch); }
        let fb_batch = eval_fallback_rows(schema, plan, &self.fallback_rows, budget)?;
        merge_worker_batches(schema, plan, vec![main_batch, fb_batch], budget)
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
        VecPred::And(a, b) => {
            eval_vec_pred(a, cols, n, out)?;
            let mut rhs = Vec::with_capacity(n);
            eval_vec_pred(b, cols, n, &mut rhs)?;
            for (x, y) in out.iter_mut().zip(rhs) {
                *x = if *x == 0 || y == 0 { 0 } else if *x == 1 && y == 1 { 1 } else { 2 };
            }
        }
        VecPred::Or(a, b) => {
            eval_vec_pred(a, cols, n, out)?;
            let mut rhs = Vec::with_capacity(n);
            eval_vec_pred(b, cols, n, &mut rhs)?;
            for (x, y) in out.iter_mut().zip(rhs) {
                *x = if *x == 1 || y == 1 { 1 } else if *x == 0 && y == 0 { 0 } else { 2 };
            }
        }
        VecPred::ColCol { left_slot, op, right_slot } => {
            match (&cols[*left_slot], &cols[*right_slot]) {
                (
                    ColVec::Int64 { vals: lv, valid: lok, has_nulls: ln },
                    ColVec::Int64 { vals: rv, valid: rok, has_nulls: rn },
                ) | (
                    ColVec::Timestamp { vals: lv, valid: lok, has_nulls: ln },
                    ColVec::Timestamp { vals: rv, valid: rok, has_nulls: rn },
                ) => {
                    if !*ln && !*rn {
                        for i in 0..n { out.push(u8::from(op.matches_ord(lv[i].cmp(&rv[i])))); }
                    } else {
                        for i in 0..n {
                            if (*ln && !lok[i]) || (*rn && !rok[i]) { out.push(2); }
                            else { out.push(u8::from(op.matches_ord(lv[i].cmp(&rv[i])))); }
                        }
                    }
                }
                (
                    ColVec::Date { vals: lv, valid: lok, has_nulls: ln },
                    ColVec::Date { vals: rv, valid: rok, has_nulls: rn },
                ) => {
                    if !*ln && !*rn {
                        for i in 0..n { out.push(u8::from(op.matches_ord(lv[i].cmp(&rv[i])))); }
                    } else {
                        for i in 0..n {
                            if (*ln && !lok[i]) || (*rn && !rok[i]) { out.push(2); }
                            else { out.push(u8::from(op.matches_ord(lv[i].cmp(&rv[i])))); }
                        }
                    }
                }
                (
                    ColVec::Bool { vals: lv, valid: lok, has_nulls: ln },
                    ColVec::Bool { vals: rv, valid: rok, has_nulls: rn },
                ) => {
                    for i in 0..n {
                        if (*ln && !lok[i]) || (*rn && !rok[i]) { out.push(2); }
                        else { out.push(u8::from(op.matches_ord(lv[i].cmp(&rv[i])))); }
                    }
                }
                (
                    ColVec::Dec128 { vals: lv, valid: lok, scale: ls, has_nulls: ln },
                    ColVec::Dec128 { vals: rv, valid: rok, scale: rs, has_nulls: rn },
                ) => {
                    if ls == rs {
                        for i in 0..n {
                            if (*ln && !lok[i]) || (*rn && !rok[i]) { out.push(2); }
                            else { out.push(u8::from(op.matches_ord(lv[i].cmp(&rv[i])))); }
                        }
                    } else {
                        for i in 0..n {
                            if (*ln && !lok[i]) || (*rn && !rok[i]) {
                                out.push(2);
                            } else {
                                let dl = Decimal::try_from_i128_with_scale(lv[i], *ls as u32)
                                    .map_err(|_| DbError::DataOutOfRange("dec cmp fallback".into()))?;
                                let dr = Decimal::try_from_i128_with_scale(rv[i], *rs as u32)
                                    .map_err(|_| DbError::DataOutOfRange("dec cmp fallback".into()))?;
                                out.push(u8::from(op.matches_ord(dl.cmp(&dr))));
                            }
                        }
                    }
                }
                _ => return Err(DbError::DataOutOfRange("unsupported col-col pred".into())),
            }
        }
        VecPred::ColConst { slot, cond } => {
            let is_null_check = matches!(cond, RawPredCond::IsNull);
            let is_not_null_check = matches!(cond, RawPredCond::IsNotNull);
            let eval_cell = |tag: u8, bytes: &[u8]| -> DbResult<u8> {
                match simpledb_common::codec::eval_raw_cell(tag, bytes, cond) {
                    RawMatch::ExactMatch => Ok(1),
                    RawMatch::Reject => Ok(0),
                    RawMatch::NeedsFallback => Err(DbError::DataOutOfRange("vec pred fallback".into())),
                }
            };
            match &cols[*slot] {
                ColVec::Int64 { vals, valid, has_nulls } => {
                    for i in 0..n {
                        let null = *has_nulls && !valid[i];
                        if is_null_check { out.push(u8::from(null)); }
                        else if is_not_null_check { out.push(u8::from(!null)); }
                        else if null { out.push(2); }
                        else { out.push(eval_cell(cell_tags::INT64, &vals[i].to_le_bytes())?); }
                    }
                }
                ColVec::Date { vals, valid, has_nulls } => {
                    for i in 0..n {
                        let null = *has_nulls && !valid[i];
                        if is_null_check { out.push(u8::from(null)); }
                        else if is_not_null_check { out.push(u8::from(!null)); }
                        else if null { out.push(2); }
                        else { out.push(eval_cell(cell_tags::DATE, &vals[i].to_le_bytes())?); }
                    }
                }
                ColVec::Timestamp { vals, valid, has_nulls } => {
                    for i in 0..n {
                        let null = *has_nulls && !valid[i];
                        if is_null_check { out.push(u8::from(null)); }
                        else if is_not_null_check { out.push(u8::from(!null)); }
                        else if null { out.push(2); }
                        else { out.push(eval_cell(cell_tags::TIMESTAMP, &vals[i].to_le_bytes())?); }
                    }
                }
                ColVec::Bool { vals, valid, has_nulls } => {
                    for i in 0..n {
                        let null = *has_nulls && !valid[i];
                        if is_null_check { out.push(u8::from(null)); }
                        else if is_not_null_check { out.push(u8::from(!null)); }
                        else if null { out.push(2); }
                        else { out.push(eval_cell(cell_tags::BOOL, &[u8::from(vals[i])])?); }
                    }
                }
                ColVec::Dec128 { vals, valid, scale, has_nulls } => {
                    for i in 0..n {
                        let null = *has_nulls && !valid[i];
                        if is_null_check { out.push(u8::from(null)); }
                        else if is_not_null_check { out.push(u8::from(!null)); }
                        else if null { out.push(2); }
                        else {
                            let d = Decimal::try_from_i128_with_scale(vals[i], *scale as u32)
                                .map_err(|_| DbError::DataOutOfRange("dec pred fallback".into()))?;
                            out.push(eval_cell(cell_tags::DECIMAL, &d.serialize())?);
                        }
                    }
                }
                ColVec::Str { arena, spans, valid, has_nulls, .. } => {
                    for i in 0..n {
                        let null = *has_nulls && !valid[i];
                        if is_null_check { out.push(u8::from(null)); }
                        else if is_not_null_check { out.push(u8::from(!null)); }
                        else if null { out.push(2); }
                        else {
                            let (s, l) = spans[i];
                            out.push(eval_cell(cell_tags::STRING, &arena[s as usize..(s + l) as usize])?);
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn eval_fallback_rows(schema: &TableSchema, plan: &PartialAggPlan, raw_rows: &[Vec<u8>], budget: &mut CellBudget) -> DbResult<PartialAggBatch> {
    let scope = table_scope(schema, plan.table_alias.as_deref());
    let we = plan.where_sql.as_deref().map(parse_single_expr).transpose()?;
    let cw = we.as_ref().and_then(|e| CompiledPred::try_compile(e, &scope));
    let gb_es: Vec<_> = plan.group_by_sql.iter().map(|s| parse_single_expr(s)).collect::<DbResult<_>>()?;
    let gb_c: Vec<_> = gb_es.iter().map(|e| ex::expr_collation(e, &scope)).collect();
    let gb_steps: Vec<_> = gb_es.iter().map(|e| EvalStep::compile(e, &scope)).collect();
    let agg_es: Vec<_> = plan.agg_items.iter().map(|i| i.op.parts().map(|(_, e, _)| parse_single_expr(e)).transpose()).collect::<DbResult<_>>()?;
    let agg_c: Vec<_> = agg_es.iter().map(|e| e.as_ref().map_or(Collation::Utf8mb4Bin, |x| ex::expr_collation(x, &scope))).collect();
    let agg_steps: Vec<_> = agg_es.iter().map(|oe| oe.as_ref().map(|e| EvalStep::compile(e, &scope))).collect();
    let (mut gtab, mut gv_buf, mut gk_buf) = (GroupTable::new(), Vec::with_capacity(gb_steps.len()), Vec::with_capacity(gb_steps.len()));
    for raw in raw_rows {
        let row = decode_row_inline(schema, &bytes::Bytes::copy_from_slice(raw))?;
        let ok = cw.as_ref().map_or_else(|| we.as_deref().map_or(Ok(true), |w| ex::eval_predicate(w, &row, &scope)), |cp| cp.eval(&row))?;
        if !ok { continue; }
        gv_buf.clear();
        for gs in &gb_steps { gv_buf.push(gs.eval(&row, &scope)?); }
        let sts = gtab.get_or_insert_items(&gv_buf, &mut gk_buf, &gb_c, &plan.agg_items, budget)?;
        for (st, (ae, &c)) in sts.iter_mut().zip(agg_steps.iter().zip(&agg_c)) {
            match (ae, st) {
                (Some(ae), st) => st.feed(&ae.eval(&row, &scope)?, c, budget)?,
                (None, AccState::Wire(PartialAggState::Count(n))) => *n += 1,
                _ => {}
            }
        }
    }
    Ok(gtab.into_batch(0))
}

pub fn merge_worker_batches(schema: &TableSchema, plan: &PartialAggPlan, batches: Vec<PartialAggBatch>, budget: &mut CellBudget) -> DbResult<PartialAggBatch> {
    if batches.len() == 1 { return Ok(batches.into_iter().next().unwrap()); }
    let scope = table_scope(schema, plan.table_alias.as_deref());
    let gb_c: Vec<Collation> = plan.group_by_sql.iter().map(|s| Ok(ex::expr_collation(parse_single_expr(s)?.as_ref(), &scope))).collect::<DbResult<_>>()?;
    let agg_c: Vec<Collation> = plan.agg_items.iter().map(|i| Ok(match i.op.parts() {
        Some((_, e, _)) => ex::expr_collation(parse_single_expr(e)?.as_ref(), &scope),
        None => Collation::Utf8mb4Bin,
    })).collect::<DbResult<_>>()?;
    let (mut gtab, mut total_scanned) = (GroupTable::new(), 0u64);
    for b in batches { total_scanned = total_scanned.saturating_add(gtab.merge_batch(b, &gb_c, &agg_c, &plan.agg_items, budget)?); }
    Ok(gtab.into_batch(total_scanned))
}
