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
struct FnvHasher(u64);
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
type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<FnvHasher>>;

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
            if col.collation.pad_space() || col.collation == Collation::GbkChineseCi { return None; }
            let Datum::String(s) = lit else { return None; };
            let ascii_ci = col.collation.is_case_insensitive();
            if ascii_ci && !s.is_ascii() { return None; }
            mk(RawPredCond::StrCmp { op, val: s.clone(), ascii_ci }, !ascii_ci)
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
                    if col.collation.pad_space() || col.collation == Collation::GbkChineseCi { return false; }
                    let ascii_ci = col.collation.is_case_insensitive();
                    let mut strs = Vec::with_capacity(vals.len());
                    for v in vals {
                        let Datum::String(s) = v else { return false; };
                        if ascii_ci && !s.is_ascii() { return false; }
                        strs.push(s);
                    }
                    out.push(RawColPred { col_idx: ci, cond: RawPredCond::StrIn { vals: strs, ascii_ci } });
                    !ascii_ci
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
                0 => RawPredCond::StrCmp { op: RawCmpOp::Eq, val: pat, ascii_ci },
                1 if pat.ends_with('%') => RawPredCond::StrStartsWith { prefix: pat[..pat.len() - 1].into(), ascii_ci },
                1 if pat.starts_with('%') => RawPredCond::StrEndsWith { suffix: pat[1..].into(), ascii_ci },
                2 if pat.starts_with('%') && pat.ends_with('%') => RawPredCond::StrContains { needle: pat[1..pat.len() - 1].into(), ascii_ci },
                _ => return false,
            };
            out.push(RawColPred { col_idx: ci, cond });
            !ascii_ci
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum KeyAtom { Null, I64(i64), Date(i32), Str16(InlineStr16) }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct SmallGroupKey { len: u8, atoms: [KeyAtom; 4] }

// ---------------------------------------------------------------------------
// 3. ColumnBatch + CSE expression DAG
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum ColKind { Int64, Date, Dec128 { scale: u8 }, Str16 { ascii_ci: bool, pad_space: bool } }

enum ColVec {
    Int64 { vals: Vec<i64>, valid: Vec<bool>, has_nulls: bool },
    Date { vals: Vec<i32>, valid: Vec<bool>, has_nulls: bool },
    Dec128 { vals: Vec<i128>, valid: Vec<bool>, scale: u8, has_nulls: bool },
    Str16 { vals: Vec<InlineStr16>, valid: Vec<bool>, ascii_ci: bool, pad_space: bool, has_nulls: bool },
}
impl ColVec {
    fn new(kind: ColKind) -> Self {
        match kind {
            ColKind::Int64 => Self::Int64 { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::Date => Self::Date { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), has_nulls: false },
            ColKind::Dec128 { scale } => Self::Dec128 { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), scale, has_nulls: false },
            ColKind::Str16 { ascii_ci, pad_space } => Self::Str16 { vals: Vec::with_capacity(VEC_BATCH_CAP), valid: Vec::with_capacity(VEC_BATCH_CAP), ascii_ci, pad_space, has_nulls: false },
        }
    }
    fn clear(&mut self) {
        match self {
            Self::Int64 { vals, valid, has_nulls } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Date { vals, valid, has_nulls } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Dec128 { vals, valid, has_nulls, .. } => { vals.clear(); valid.clear(); *has_nulls = false; }
            Self::Str16 { vals, valid, has_nulls, .. } => { vals.clear(); valid.clear(); *has_nulls = false; }
        }
    }
    fn truncate(&mut self, n: usize) {
        match self {
            Self::Int64 { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Date { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Dec128 { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
            Self::Str16 { vals, valid, .. } => { vals.truncate(n); valid.truncate(n); }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum VecExprOp { Col(usize), ConstI64(i64), ConstDec(i128, u8), Add(usize, usize), Sub(usize, usize), Mul(usize, usize), Neg(usize) }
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
    slot_kinds: Vec<ColKind>,
    group_slots: Vec<usize>,
    nodes: Vec<VecExprNode>,
    agg_kinds: Vec<VecAggKind>,
}

fn col_kind_for(schema: &TableSchema, col_idx: usize) -> Option<ColKind> {
    let col = schema.columns.get(col_idx)?;
    if col.generated.as_ref().is_some_and(|g| !g.stored) { return None; }
    match &col.data_type {
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => Some(ColKind::Int64),
        DataType::Date => Some(ColKind::Date),
        DataType::Decimal { scale, .. } if *scale <= 18 => Some(ColKind::Dec128 { scale: *scale }),
        DataType::Varchar(_) | DataType::Text if col.collation != Collation::GbkChineseCi => Some(ColKind::Str16 {
            ascii_ci: col.collation.is_case_insensitive(),
            pad_space: col.collation.pad_space(),
        }),
        _ => None,
    }
}

struct DagBuilder<'a> {
    schema: &'a TableSchema, scope: &'a RowScope,
    col_to_slot: Vec<usize>, slot_kinds: Vec<ColKind>,
    nodes: Vec<VecExprNode>, cse: HashMap<VecExprOp, usize>,
}
impl<'a> DagBuilder<'a> {
    fn new(schema: &'a TableSchema, scope: &'a RowScope) -> Self {
        Self { schema, scope, col_to_slot: vec![usize::MAX; schema.columns.len()], slot_kinds: Vec::new(), nodes: Vec::new(), cse: HashMap::new() }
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
                    _ => None,
                }
            }
            _ => None,
        }
    }
}

pub fn try_compile_vec_agg(schema: &TableSchema, plan: &PartialAggPlan) -> Option<VecAggProgram> {
    if schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored)) || plan.group_by_sql.len() > 4 {
        return None;
    }
    let scope = table_scope(schema, plan.table_alias.as_deref());
    let raw_preds = if let Some(ref wsql) = plan.where_sql {
        let we = parse_single_expr(wsql).ok()?;
        let extracted = extract_raw_preds(we.as_ref(), schema, &scope);
        if !extracted.fully_covered { return None; }
        extracted
    } else {
        ExtractedRawPreds { preds: Vec::new(), max_col: 0, fully_covered: true }
    };

    let mut b = DagBuilder::new(schema, &scope);
    let mut group_slots = Vec::with_capacity(plan.group_by_sql.len());
    for gsql in &plan.group_by_sql {
        let ge = parse_single_expr(gsql).ok()?;
        let slot = b.ensure_col_slot(ex::try_resolve_col(ge.as_ref(), &scope)?)?;
        if matches!(b.slot_kinds[slot], ColKind::Dec128 { .. }) { return None; }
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
    let mut max_needed_col = 0usize;
    for (ci, &slot) in b.col_to_slot.iter().enumerate() {
        if slot != usize::MAX { need_mask[ci] = true; max_needed_col = max_needed_col.max(ci); }
    }
    let max_scan_col = if raw_preds.is_empty() { max_needed_col } else { max_needed_col.max(raw_preds.max_col) };
    Some(VecAggProgram { raw_preds, need_mask, max_scan_col, col_to_slot: b.col_to_slot, slot_kinds: b.slot_kinds, group_slots, nodes: b.nodes, agg_kinds })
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
    global_accs: Vec<VecAcc>,
    global_seen: bool,
    /// Inline small-cardinality key table (`<= 8` groups -> linear L1 scan; `> 8` -> FNV-1a map).
    small_keys: Vec<SmallGroupKey>,
    group_map: FastMap<SmallGroupKey, usize>,
    groups: Vec<(Vec<Datum>, Vec<VecAcc>)>,
    row_gids: Vec<usize>,
    fallback_rows: Vec<Vec<u8>>,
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
            global_accs: prog.agg_kinds.iter().map(|&k| VecAcc::new(k, &prog.nodes)).collect(),
            global_seen: false,
            small_keys: Vec::with_capacity(LINEAR_GROUP_MAX),
            group_map: FastMap::default(),
            groups: Vec::new(),
            row_gids: Vec::with_capacity(VEC_BATCH_CAP),
            fallback_rows: Vec::new(),
            rows_scanned: 0,
            rows_prefiltered: 0,
            rows_decoded: 0,
        }
    }

    #[inline]
    pub fn feed_raw(&mut self, raw: &[u8], budget: &mut CellBudget) -> DbResult<()> {
        self.rows_scanned += 1;
        budget.tick(self.rows_scanned as usize)?;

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
                    ColVec::Str16 { vals, valid, ascii_ci, has_nulls, .. } => match tag {
                        cell_tags::NULL => { vals.push(InlineStr16 { len: 0, buf: [0; 16] }); valid.push(false); *has_nulls = true; Ok(true) }
                        cell_tags::STRING => {
                            if *ascii_ci && !cb.is_ascii() { return Ok(false); }
                            match InlineStr16::from_slice(cb) {
                                Some(s16) => { vals.push(s16); valid.push(true); Ok(true) }
                                None => Ok(false),
                            }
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
            }
        }

        // Step B: Fold vectors into global or grouped accumulators (column-major hoisting)!
        if self.prog.group_slots.is_empty() {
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
        } else {
            let g_len = self.prog.group_slots.len();
            self.row_gids.clear();
            for row_i in 0..n {
                let mut key = SmallGroupKey { len: g_len as u8, atoms: [KeyAtom::Null; 4] };
                for (gi, &slot) in self.prog.group_slots.iter().enumerate() {
                    key.atoms[gi] = match &self.cols[slot] {
                        ColVec::Int64 { vals, valid, has_nulls } => if !*has_nulls || valid[row_i] { KeyAtom::I64(vals[row_i]) } else { KeyAtom::Null },
                        ColVec::Date { vals, valid, has_nulls } => if !*has_nulls || valid[row_i] { KeyAtom::Date(vals[row_i]) } else { KeyAtom::Null },
                        ColVec::Str16 { vals, valid, ascii_ci, pad_space, has_nulls } => {
                            if !*has_nulls || valid[row_i] {
                                KeyAtom::Str16(vals[row_i].normalized(*ascii_ci, *pad_space).ok_or_else(|| DbError::Internal("non-ASCII in Str16".into()))?)
                            } else { KeyAtom::Null }
                        }
                        ColVec::Dec128 { .. } => unreachable!(),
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
            for (ai, &kind) in self.prog.agg_kinds.iter().enumerate() {
                match kind {
                    VecAggKind::CountStar => {
                        for &g in gids { if let VecAcc::Count(c) = &mut self.groups[g].1[ai] { *c += 1; } }
                    }
                    VecAggKind::CountExpr(nid) => {
                        let (_, ok, hnull) = &self.node_vals[nid];
                        if !*hnull {
                            for &g in gids { if let VecAcc::Count(c) = &mut self.groups[g].1[ai] { *c += 1; } }
                        } else {
                            for (i, &g) in gids.iter().enumerate() {
                                if ok[i] && let VecAcc::Count(c) = &mut self.groups[g].1[ai] { *c += 1; }
                            }
                        }
                    }
                    VecAggKind::Sum(nid) | VecAggKind::Avg(nid) | VecAggKind::Min(nid) | VecAggKind::Max(nid) => {
                        let (vals, ok, hnull) = &self.node_vals[nid];
                        if !*hnull {
                            for (&g, &v) in gids.iter().zip(&vals[..n]) { self.groups[g].1[ai].add_val(v)?; }
                        } else {
                            for (i, &g) in gids.iter().enumerate() {
                                if ok[i] { self.groups[g].1[ai].add_val(vals[i])?; }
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
                ColVec::Str16 { vals, valid, has_nulls, .. } => if !*has_nulls || valid[row_i] {
                    Datum::String(std::str::from_utf8(vals[row_i].as_bytes()).map_err(|_| DbError::Corruption("invalid utf8 in row".into()))?.to_owned())
                } else { Datum::Null },
                ColVec::Dec128 { .. } => unreachable!(),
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
