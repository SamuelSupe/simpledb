//! Stage 2: Raw-bytes predicate extraction + lightweight `ColumnBatch` vectorized partial
//! aggregation with Common Subexpression Elimination (CSE) and stack-inlined `InlineStr16` keys.
//!
//! Safety invariant: Every optimization here is strictly semantics-preserving. Any unsupported
//! expression, collation, virtual column, legacy short row, scale mismatch, or arithmetic overflow
//! cleanly falls back to the exact `Datum` / `EvalStep` path without losing or duplicating a row.

use crate::collated_ops::EvalStep;
use crate::dist_cell::{CellBudget, MAX_DIST_CELL_ROWS, decode_row_inline};
use crate::expr::{self as ex, CompiledPred, RowScope};
use crate::partial_agg::{
    AccState, NumSum, PartialAggBatch, PartialAggOp, PartialAggPlan, PartialAggState,
};
use crate::qos::approx_row_bytes;
use crate::row_io::{parse_single_expr, table_scope};
use bigdecimal::{BigDecimal, num_bigint::BigInt};
use rust_decimal::Decimal;
use simpledb_catalog::TableSchema;
use simpledb_common::codec::{
    RawCmpOp, RawColPred, RawPredCond, cell_tags, eval_raw_row_preds,
    visit_raw_row_cells,
};
use simpledb_common::{Collation, DataType, Datum, DbError, DbResult};
use sqlparser::ast::{BinaryOperator as BO, Expr, InTarget, UnaryOperator as UO};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

pub const VEC_BATCH_CAP: usize = 1024;

const POW10: [i128; 29] = [
    1,
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    100_000_000,
    1_000_000_000,
    10_000_000_000,
    100_000_000_000,
    1_000_000_000_000,
    10_000_000_000_000,
    100_000_000_000_000,
    1_000_000_000_000_000,
    10_000_000_000_000_000,
    100_000_000_000_000_000,
    1_000_000_000_000_000_000,
    10_000_000_000_000_000_000,
    100_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000_000,
];

// ---------------------------------------------------------------------------
// 1. Safe raw-bytes predicate extraction (used by PartialAgg, JoinScan, CellTask, ZoneMaps)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ExtractedRawPreds {
    pub preds: Vec<RawColPred>,
    pub max_col: usize,
    /// True iff EVERY conjunct of the input expression was 100% exactly captured by `preds`
    /// without any residual check needed (assuming raw cell tags are standard & non-short row).
    pub fully_covered: bool,
}

impl ExtractedRawPreds {
    pub fn empty() -> Self {
        Self {
            preds: Vec::new(),
            max_col: 0,
            fully_covered: false,
        }
    }
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.preds.is_empty()
    }
}

/// Whitelisted deterministic constant-expression check (zero columns, zero volatile functions).
fn is_safe_const_expr(e: &Expr) -> bool {
    match e {
        Expr::Value(_) | Expr::TypedString(_) | Expr::Interval(_) => true,
        Expr::Nested(inner) => is_safe_const_expr(inner),
        Expr::UnaryOp {
            op: UO::Plus | UO::Minus,
            expr,
        } => is_safe_const_expr(expr),
        Expr::BinaryOp {
            op: BO::Plus | BO::Minus | BO::Multiply | BO::Divide,
            left,
            right,
        } => is_safe_const_expr(left) && is_safe_const_expr(right),
        Expr::Cast { expr, .. } => is_safe_const_expr(expr),
        _ => false,
    }
}

fn eval_const(e: &Expr) -> Option<Datum> {
    if !is_safe_const_expr(e) {
        return None;
    }
    let empty_scope = RowScope::default();
    ex::eval_expr(e, &[], &empty_scope).ok()
}

fn binop_to_raw(op: &BO) -> Option<RawCmpOp> {
    match op {
        BO::Eq => Some(RawCmpOp::Eq),
        BO::NotEq => Some(RawCmpOp::NotEq),
        BO::Lt => Some(RawCmpOp::Lt),
        BO::LtEq => Some(RawCmpOp::LtEq),
        BO::Gt => Some(RawCmpOp::Gt),
        BO::GtEq => Some(RawCmpOp::GtEq),
        _ => None,
    }
}

fn coerce_i64_lit(d: &Datum) -> Option<i64> {
    match d {
        Datum::Int64(v) => Some(*v),
        Datum::UInt64(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

fn coerce_dec_lit(d: &Datum) -> Option<Decimal> {
    match d {
        Datum::Decimal(v) => Some(*v),
        Datum::Int64(v) => Some(Decimal::from(*v)),
        Datum::UInt64(u) => Some(Decimal::from(*u)),
        _ => None,
    }
}

fn coerce_date_lit(d: &Datum) -> Option<i32> {
    match d {
        Datum::Date(v) => Some(*v),
        Datum::String(_) => d.cast_to(&DataType::Date).ok().and_then(|x| match x {
            Datum::Date(v) => Some(v),
            _ => None,
        }),
        _ => None,
    }
}

fn build_cmp_pred(
    col_idx: usize,
    schema: &TableSchema,
    op: RawCmpOp,
    lit: &Datum,
) -> Option<(RawColPred, bool)> {
    let col = schema.columns.get(col_idx)?;
    if col.generated.as_ref().is_some_and(|g| !g.stored) {
        return None;
    }
    if lit.is_null() {
        return None;
    }
    match &col.data_type {
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
            if let Some(v) = coerce_i64_lit(lit) {
                return Some((
                    RawColPred {
                        col_idx,
                        cond: RawPredCond::I64Cmp(op, v),
                    },
                    true,
                ));
            }
            if let Some(d) = coerce_dec_lit(lit) {
                return Some((
                    RawColPred {
                        col_idx,
                        cond: RawPredCond::DecCmp(op, d),
                    },
                    true,
                ));
            }
            None
        }
        DataType::Decimal { .. } => {
            let d = coerce_dec_lit(lit)?;
            Some((
                RawColPred {
                    col_idx,
                    cond: RawPredCond::DecCmp(op, d),
                },
                true,
            ))
        }
        DataType::Date => {
            let d = coerce_date_lit(lit)?;
            Some((
                RawColPred {
                    col_idx,
                    cond: RawPredCond::DateCmp(op, d),
                },
                true,
            ))
        }
        DataType::Timestamp | DataType::DateTime | DataType::TimestampFsp(_) | DataType::DateTimeFsp(_) => {
            if let Datum::Timestamp(ts) = lit {
                return Some((
                    RawColPred {
                        col_idx,
                        cond: RawPredCond::TimestampCmp(op, *ts),
                    },
                    true,
                ));
            }
            None
        }
        DataType::Boolean => {
            if op == RawCmpOp::Eq
                && let Datum::Bool(b) = lit
            {
                return Some((
                    RawColPred {
                        col_idx,
                        cond: RawPredCond::BoolEq(*b),
                    },
                    true,
                ));
            }
            None
        }
        DataType::Varchar(_) | DataType::Text => {
            if col.collation.pad_space() || col.collation == Collation::GbkChineseCi {
                return None;
            }
            let Datum::String(s) = lit else {
                return None;
            };
            let ascii_ci = col.collation.is_case_insensitive();
            if ascii_ci && !s.is_ascii() {
                return None;
            }
            // For CI collation, non-ASCII row bytes fall back to `true`, so mark not strictly exact.
            let exact = !ascii_ci;
            Some((
                RawColPred {
                    col_idx,
                    cond: RawPredCond::StrCmp {
                        op,
                        val: s.clone(),
                        ascii_ci,
                    },
                },
                exact,
            ))
        }
        _ => None,
    }
}

fn try_extract_atom(
    expr: &Expr,
    schema: &TableSchema,
    scope: &RowScope,
    out: &mut Vec<RawColPred>,
) -> bool {
    match expr {
        Expr::Nested(inner) => try_extract_conjuncts(inner, schema, scope, out),
        Expr::IsNull(inner) => {
            if let Some(ci) = ex::try_resolve_col(inner, scope)
                && schema.columns.get(ci).is_some_and(|c| c.generated.as_ref().is_none_or(|g| g.stored))
            {
                out.push(RawColPred {
                    col_idx: ci,
                    cond: RawPredCond::IsNull,
                });
                return true;
            }
            false
        }
        Expr::IsNotNull(inner) => {
            if let Some(ci) = ex::try_resolve_col(inner, scope)
                && schema.columns.get(ci).is_some_and(|c| c.generated.as_ref().is_none_or(|g| g.stored))
            {
                out.push(RawColPred {
                    col_idx: ci,
                    cond: RawPredCond::IsNotNull,
                });
                return true;
            }
            false
        }
        Expr::BinaryOp { left, op, right } => {
            let Some(rop) = binop_to_raw(op) else {
                return false;
            };
            if let Some(ci) = ex::try_resolve_col(left, scope)
                && let Some(lit) = eval_const(right)
                && let Some((pred, exact)) = build_cmp_pred(ci, schema, rop, &lit)
            {
                out.push(pred);
                return exact;
            }
            if let Some(ci) = ex::try_resolve_col(right, scope)
                && let Some(lit) = eval_const(left)
                && let Some((pred, exact)) = build_cmp_pred(ci, schema, rop.flip(), &lit)
            {
                out.push(pred);
                return exact;
            }
            false
        }
        Expr::Between {
            expr: target,
            negated: false,
            low,
            high,
        } => {
            let Some(ci) = ex::try_resolve_col(target, scope) else {
                return false;
            };
            let Some(col) = schema.columns.get(ci) else {
                return false;
            };
            if col.generated.as_ref().is_some_and(|g| !g.stored) {
                return false;
            }
            let (Some(lo), Some(hi)) = (eval_const(low), eval_const(high)) else {
                return false;
            };
            match &col.data_type {
                DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
                    if let (Some(a), Some(b)) = (coerce_i64_lit(&lo), coerce_i64_lit(&hi)) {
                        out.push(RawColPred {
                            col_idx: ci,
                            cond: RawPredCond::I64Between(a, b),
                        });
                        return true;
                    }
                    if let (Some(a), Some(b)) = (coerce_dec_lit(&lo), coerce_dec_lit(&hi)) {
                        out.push(RawColPred {
                            col_idx: ci,
                            cond: RawPredCond::DecBetween(a, b),
                        });
                        return true;
                    }
                    false
                }
                DataType::Decimal { .. } => {
                    let (Some(a), Some(b)) = (coerce_dec_lit(&lo), coerce_dec_lit(&hi)) else {
                        return false;
                    };
                    out.push(RawColPred {
                        col_idx: ci,
                        cond: RawPredCond::DecBetween(a, b),
                    });
                    true
                }
                DataType::Date => {
                    let (Some(a), Some(b)) = (coerce_date_lit(&lo), coerce_date_lit(&hi)) else {
                        return false;
                    };
                    out.push(RawColPred {
                        col_idx: ci,
                        cond: RawPredCond::DateBetween(a, b),
                    });
                    true
                }
                _ => false,
            }
        }
        Expr::In {
            expr: target,
            negated: false,
            target: InTarget::List(list),
            ..
        } if !list.is_empty() && list.len() <= 256 => {
            let Some(ci) = ex::try_resolve_col(target, scope) else {
                return false;
            };
            let Some(col) = schema.columns.get(ci) else {
                return false;
            };
            if col.generated.as_ref().is_some_and(|g| !g.stored) {
                return false;
            }
            let mut vals = Vec::with_capacity(list.len());
            for item in list {
                let Some(d) = eval_const(item) else {
                    return false;
                };
                if d.is_null() {
                    return false;
                }
                vals.push(d);
            }
            match &col.data_type {
                DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
                    let Some(mut ints) = vals.iter().map(coerce_i64_lit).collect::<Option<Vec<_>>>() else {
                        return false;
                    };
                    ints.sort_unstable();
                    ints.dedup();
                    out.push(RawColPred {
                        col_idx: ci,
                        cond: RawPredCond::I64In(ints),
                    });
                    true
                }
                DataType::Varchar(_) | DataType::Text => {
                    if col.collation.pad_space() || col.collation == Collation::GbkChineseCi {
                        return false;
                    }
                    let ascii_ci = col.collation.is_case_insensitive();
                    let mut strs = Vec::with_capacity(vals.len());
                    for v in vals {
                        let Datum::String(s) = v else {
                            return false;
                        };
                        if ascii_ci && !s.is_ascii() {
                            return false;
                        }
                        strs.push(s);
                    }
                    out.push(RawColPred {
                        col_idx: ci,
                        cond: RawPredCond::StrIn {
                            vals: strs,
                            ascii_ci,
                        },
                    });
                    !ascii_ci
                }
                _ => false,
            }
        }
        Expr::Like {
            negated: false,
            expr: target,
            pattern,
            escape_char: None,
            ..
        }
        | Expr::ILike {
            negated: false,
            expr: target,
            pattern,
            escape_char: None,
            ..
        } => {
            let Some(ci) = ex::try_resolve_col(target, scope) else {
                return false;
            };
            let Some(col) = schema.columns.get(ci) else {
                return false;
            };
            if col.generated.as_ref().is_some_and(|g| !g.stored)
                || !matches!(col.data_type, DataType::Varchar(_) | DataType::Text)
                || col.collation == Collation::GbkChineseCi
            {
                return false;
            }
            let Some(Datum::String(pat)) = eval_const(pattern) else {
                return false;
            };
            if pat.contains('_') || pat.contains('\\') {
                return false;
            }
            let ascii_ci = matches!(expr, Expr::ILike { .. }) || col.collation.is_case_insensitive();
            if ascii_ci && !pat.is_ascii() {
                return false;
            }
            let pct_count = pat.bytes().filter(|&b| b == b'%').count();
            let cond = match pct_count {
                0 => RawPredCond::StrCmp {
                    op: RawCmpOp::Eq,
                    val: pat,
                    ascii_ci,
                },
                1 if pat.ends_with('%') => RawPredCond::StrStartsWith {
                    prefix: pat[..pat.len() - 1].to_owned(),
                    ascii_ci,
                },
                1 if pat.starts_with('%') => RawPredCond::StrEndsWith {
                    suffix: pat[1..].to_owned(),
                    ascii_ci,
                },
                2 if pat.starts_with('%') && pat.ends_with('%') && pat.len() >= 2 => {
                    RawPredCond::StrContains {
                        needle: pat[1..pat.len() - 1].to_owned(),
                        ascii_ci,
                    }
                }
                _ => return false,
            };
            out.push(RawColPred { col_idx: ci, cond });
            !ascii_ci
        }
        _ => false,
    }
}

fn try_extract_conjuncts(
    expr: &Expr,
    schema: &TableSchema,
    scope: &RowScope,
    out: &mut Vec<RawColPred>,
) -> bool {
    match expr {
        Expr::Nested(inner) => try_extract_conjuncts(inner, schema, scope, out),
        Expr::BinaryOp {
            left,
            op: BO::And,
            right,
        } => {
            let l = try_extract_conjuncts(left, schema, scope, out);
            let r = try_extract_conjuncts(right, schema, scope, out);
            l && r
        }
        other => try_extract_atom(other, schema, scope, out),
    }
}

/// Extract conjunctive raw-byte predicates from an AST filter expression.
pub fn extract_raw_preds(expr: &Expr, schema: &TableSchema, scope: &RowScope) -> ExtractedRawPreds {
    let mut preds = Vec::new();
    let fully_covered = try_extract_conjuncts(expr, schema, scope, &mut preds);
    if preds.is_empty() {
        return ExtractedRawPreds::empty();
    }
    preds.sort_by_key(|p| p.col_idx);
    let max_col = preds.last().map_or(0, |p| p.col_idx);
    ExtractedRawPreds {
        preds,
        max_col,
        fully_covered,
    }
}

/// Extract raw-byte predicates from a list of conjunctive expressions (used by `CompiledJoinScan`).
pub fn extract_raw_preds_many(
    exprs: &[Arc<Expr>],
    schema: &TableSchema,
    scope: &RowScope,
) -> ExtractedRawPreds {
    let mut preds = Vec::new();
    let mut all_covered = !exprs.is_empty();
    for e in exprs {
        all_covered &= try_extract_conjuncts(e, schema, scope, &mut preds);
    }
    if preds.is_empty() {
        return ExtractedRawPreds::empty();
    }
    preds.sort_by_key(|p| p.col_idx);
    let max_col = preds.last().map_or(0, |p| p.col_idx);
    ExtractedRawPreds {
        preds,
        max_col,
        fully_covered: all_covered,
    }
}

/// Stage 4: Translate numeric/date/decimal `RawColPred`s into SST v3 `ZoneMapPred`s for
/// bottom-level block skipping without reading or decompressing disjoint SST blocks.
pub fn raw_preds_to_zone_preds(preds: &[RawColPred]) -> Vec<simpledb_storage::ZoneMapPred> {
    use simpledb_storage::ZoneMapPred;
    let mut out = Vec::new();
    for p in preds {
        let Ok(ci) = u16::try_from(p.col_idx) else {
            continue;
        };
        match &p.cond {
            RawPredCond::I64Cmp(op, v) => match op {
                RawCmpOp::Eq => out.push(ZoneMapPred::I64Range { col_idx: ci, lo: Some((*v, true)), hi: Some((*v, true)) }),
                RawCmpOp::Lt => out.push(ZoneMapPred::I64Range { col_idx: ci, lo: None, hi: Some((*v, false)) }),
                RawCmpOp::LtEq => out.push(ZoneMapPred::I64Range { col_idx: ci, lo: None, hi: Some((*v, true)) }),
                RawCmpOp::Gt => out.push(ZoneMapPred::I64Range { col_idx: ci, lo: Some((*v, false)), hi: None }),
                RawCmpOp::GtEq => out.push(ZoneMapPred::I64Range { col_idx: ci, lo: Some((*v, true)), hi: None }),
                RawCmpOp::NotEq => {}
            },
            RawPredCond::I64Between(lo, hi) => out.push(ZoneMapPred::I64Range {
                col_idx: ci,
                lo: Some((*lo, true)),
                hi: Some((*hi, true)),
            }),
            RawPredCond::I64In(sorted) if !sorted.is_empty() => out.push(ZoneMapPred::I64Range {
                col_idx: ci,
                lo: Some((sorted[0], true)),
                hi: Some((*sorted.last().unwrap(), true)),
            }),
            RawPredCond::DateCmp(op, v) => match op {
                RawCmpOp::Eq => out.push(ZoneMapPred::DateRange { col_idx: ci, lo: Some((*v, true)), hi: Some((*v, true)) }),
                RawCmpOp::Lt => out.push(ZoneMapPred::DateRange { col_idx: ci, lo: None, hi: Some((*v, false)) }),
                RawCmpOp::LtEq => out.push(ZoneMapPred::DateRange { col_idx: ci, lo: None, hi: Some((*v, true)) }),
                RawCmpOp::Gt => out.push(ZoneMapPred::DateRange { col_idx: ci, lo: Some((*v, false)), hi: None }),
                RawCmpOp::GtEq => out.push(ZoneMapPred::DateRange { col_idx: ci, lo: Some((*v, true)), hi: None }),
                RawCmpOp::NotEq => {}
            },
            RawPredCond::DateBetween(lo, hi) => out.push(ZoneMapPred::DateRange {
                col_idx: ci,
                lo: Some((*lo, true)),
                hi: Some((*hi, true)),
            }),
            RawPredCond::TimestampCmp(op, v) => match op {
                RawCmpOp::Eq => out.push(ZoneMapPred::TimestampRange { col_idx: ci, lo: Some((*v, true)), hi: Some((*v, true)) }),
                RawCmpOp::Lt => out.push(ZoneMapPred::TimestampRange { col_idx: ci, lo: None, hi: Some((*v, false)) }),
                RawCmpOp::LtEq => out.push(ZoneMapPred::TimestampRange { col_idx: ci, lo: None, hi: Some((*v, true)) }),
                RawCmpOp::Gt => out.push(ZoneMapPred::TimestampRange { col_idx: ci, lo: Some((*v, false)), hi: None }),
                RawCmpOp::GtEq => out.push(ZoneMapPred::TimestampRange { col_idx: ci, lo: Some((*v, true)), hi: None }),
                RawCmpOp::NotEq => {}
            },
            RawPredCond::DecCmp(op, v) if v.scale() <= 18 => {
                let (m, s) = (v.mantissa(), v.scale() as u8);
                match op {
                    RawCmpOp::Eq => out.push(ZoneMapPred::DecRange { col_idx: ci, lo: Some((m, s, true)), hi: Some((m, s, true)) }),
                    RawCmpOp::Lt => out.push(ZoneMapPred::DecRange { col_idx: ci, lo: None, hi: Some((m, s, false)) }),
                    RawCmpOp::LtEq => out.push(ZoneMapPred::DecRange { col_idx: ci, lo: None, hi: Some((m, s, true)) }),
                    RawCmpOp::Gt => out.push(ZoneMapPred::DecRange { col_idx: ci, lo: Some((m, s, false)), hi: None }),
                    RawCmpOp::GtEq => out.push(ZoneMapPred::DecRange { col_idx: ci, lo: Some((m, s, true)), hi: None }),
                    RawCmpOp::NotEq => {}
                }
            }
            RawPredCond::DecBetween(lo, hi) if lo.scale() <= 18 && hi.scale() <= 18 => out.push(ZoneMapPred::DecRange {
                col_idx: ci,
                lo: Some((lo.mantissa(), lo.scale() as u8, true)),
                hi: Some((hi.mantissa(), hi.scale() as u8, true)),
            }),
            _ => {}
        }
    }
    out
}

// ---------------------------------------------------------------------------
// 2. Stack-inlined short strings & compact group keys (zero malloc per row)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InlineStr16 {
    len: u8,
    buf: [u8; 16],
}

impl InlineStr16 {
    #[inline]
    pub fn from_slice(s: &[u8]) -> Option<Self> {
        if s.len() > 16 {
            return None;
        }
        let mut buf = [0u8; 16];
        buf[..s.len()].copy_from_slice(s);
        Some(Self {
            len: s.len() as u8,
            buf,
        })
    }
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf[..self.len as usize]
    }
    #[inline]
    pub fn normalized(&self, ascii_ci: bool, pad_space: bool) -> Option<Self> {
        let mut slice = self.as_bytes();
        if pad_space {
            while let Some(&b' ') = slice.last() {
                slice = &slice[..slice.len() - 1];
            }
        }
        if ascii_ci && !slice.is_ascii() {
            return None;
        }
        let mut buf = [0u8; 16];
        if ascii_ci {
            for (dst, &b) in buf.iter_mut().zip(slice.iter()) {
                *dst = b.to_ascii_lowercase();
            }
        } else {
            buf[..slice.len()].copy_from_slice(slice);
        }
        Some(Self {
            len: slice.len() as u8,
            buf,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum KeyAtom {
    Null,
    I64(i64),
    Date(i32),
    Str16(InlineStr16),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct SmallGroupKey {
    len: u8,
    atoms: [KeyAtom; 4],
}

impl SmallGroupKey {
    #[inline]
    fn empty() -> Self {
        Self {
            len: 0,
            atoms: [KeyAtom::Null; 4],
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Columnar batch types + compiled CSE expression DAG
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum ColKind {
    Int64,
    Date,
    Dec128 { scale: u8 },
    Str16 { ascii_ci: bool, pad_space: bool },
}

enum ColVec {
    Int64 { vals: Vec<i64>, valid: Vec<bool> },
    Date { vals: Vec<i32>, valid: Vec<bool> },
    Dec128 { vals: Vec<i128>, valid: Vec<bool>, scale: u8 },
    Str16 { vals: Vec<InlineStr16>, valid: Vec<bool>, ascii_ci: bool, pad_space: bool },
}

impl ColVec {
    fn new(kind: ColKind) -> Self {
        match kind {
            ColKind::Int64 => Self::Int64 {
                vals: Vec::with_capacity(VEC_BATCH_CAP),
                valid: Vec::with_capacity(VEC_BATCH_CAP),
            },
            ColKind::Date => Self::Date {
                vals: Vec::with_capacity(VEC_BATCH_CAP),
                valid: Vec::with_capacity(VEC_BATCH_CAP),
            },
            ColKind::Dec128 { scale } => Self::Dec128 {
                vals: Vec::with_capacity(VEC_BATCH_CAP),
                valid: Vec::with_capacity(VEC_BATCH_CAP),
                scale,
            },
            ColKind::Str16 { ascii_ci, pad_space } => Self::Str16 {
                vals: Vec::with_capacity(VEC_BATCH_CAP),
                valid: Vec::with_capacity(VEC_BATCH_CAP),
                ascii_ci,
                pad_space,
            },
        }
    }
    fn clear(&mut self) {
        match self {
            Self::Int64 { vals, valid } => {
                vals.clear();
                valid.clear();
            }
            Self::Date { vals, valid } => {
                vals.clear();
                valid.clear();
            }
            Self::Dec128 { vals, valid, .. } => {
                vals.clear();
                valid.clear();
            }
            Self::Str16 { vals, valid, .. } => {
                vals.clear();
                valid.clear();
            }
        }
    }
    fn truncate(&mut self, n: usize) {
        match self {
            Self::Int64 { vals, valid } => {
                vals.truncate(n);
                valid.truncate(n);
            }
            Self::Date { vals, valid } => {
                vals.truncate(n);
                valid.truncate(n);
            }
            Self::Dec128 { vals, valid, .. } => {
                vals.truncate(n);
                valid.truncate(n);
            }
            Self::Str16 { vals, valid, .. } => {
                vals.truncate(n);
                valid.truncate(n);
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum VecExprOp {
    Col(usize),
    ConstI64(i64),
    ConstDec(i128, u8),
    Add(usize, usize),
    Sub(usize, usize),
    Mul(usize, usize),
    Neg(usize),
}

#[derive(Debug, Clone, Copy)]
struct VecExprNode {
    op: VecExprOp,
    is_dec: bool,
    scale: u8,
}

#[derive(Debug, Clone, Copy)]
enum VecAggKind {
    CountStar,
    CountExpr(usize),
    Sum(usize),
    Avg(usize),
    Min(usize),
    Max(usize),
}

/// Compiled vectorized partial-aggregation program (with CSE expression DAG).
#[derive(Clone)]
pub struct VecAggProgram {
    pub raw_preds: ExtractedRawPreds,
    need_mask: Vec<bool>,
    max_needed_col: usize,
    /// Mapping from physical table `col_idx` -> batch slot index (`usize::MAX` if unused).
    col_to_slot: Vec<usize>,
    slot_kinds: Vec<ColKind>,
    /// Batch slot indices for `GROUP BY` keys (0..=4 keys).
    group_slots: Vec<usize>,
    /// CSE-deduplicated expression nodes in topological order.
    nodes: Vec<VecExprNode>,
    agg_kinds: Vec<VecAggKind>,
}

fn col_kind_for(schema: &TableSchema, col_idx: usize) -> Option<ColKind> {
    let col = schema.columns.get(col_idx)?;
    if col.generated.as_ref().is_some_and(|g| !g.stored) {
        return None;
    }
    match &col.data_type {
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
            Some(ColKind::Int64)
        }
        DataType::Date => Some(ColKind::Date),
        DataType::Decimal { scale, .. } if *scale <= 18 => Some(ColKind::Dec128 { scale: *scale }),
        DataType::Varchar(max_len) if max_len.is_some_and(|l| l <= 16) => {
            if col.collation == Collation::GbkChineseCi {
                return None;
            }
            Some(ColKind::Str16 {
                ascii_ci: col.collation.is_case_insensitive(),
                pad_space: col.collation.pad_space(),
            })
        }
        DataType::Varchar(_) | DataType::Text => {
            if col.collation == Collation::GbkChineseCi {
                return None;
            }
            // Dynamically falls back to generic row path if any value > 16 bytes!
            Some(ColKind::Str16 {
                ascii_ci: col.collation.is_case_insensitive(),
                pad_space: col.collation.pad_space(),
            })
        }
        _ => None,
    }
}

struct DagBuilder<'a> {
    schema: &'a TableSchema,
    scope: &'a RowScope,
    col_to_slot: Vec<usize>,
    slot_kinds: Vec<ColKind>,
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
            nodes: Vec::new(),
            cse: HashMap::new(),
        }
    }
    fn ensure_col_slot(&mut self, col_idx: usize) -> Option<usize> {
        let existing = self.col_to_slot.get(col_idx).copied()?;
        if existing != usize::MAX {
            return Some(existing);
        }
        let kind = col_kind_for(self.schema, col_idx)?;
        let slot = self.slot_kinds.len();
        self.slot_kinds.push(kind);
        self.col_to_slot[col_idx] = slot;
        Some(slot)
    }
    fn intern(&mut self, op: VecExprOp, is_dec: bool, scale: u8) -> usize {
        if let Some(&id) = self.cse.get(&op) {
            return id;
        }
        let id = self.nodes.len();
        self.nodes.push(VecExprNode { op, is_dec, scale });
        self.cse.insert(op, id);
        id
    }
    fn compile_expr(&mut self, e: &Expr) -> Option<usize> {
        match e {
            Expr::Nested(inner) => self.compile_expr(inner),
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                let ci = ex::try_resolve_col(e, self.scope)?;
                let slot = self.ensure_col_slot(ci)?;
                match self.slot_kinds[slot] {
                    ColKind::Int64 => Some(self.intern(VecExprOp::Col(slot), false, 0)),
                    ColKind::Dec128 { scale } => Some(self.intern(VecExprOp::Col(slot), true, scale)),
                    _ => None,
                }
            }
            Expr::Value(_) => {
                let lit = eval_const(e)?;
                match lit {
                    Datum::Int64(v) => Some(self.intern(VecExprOp::ConstI64(v), false, 0)),
                    Datum::Decimal(d) if d.scale() <= 18 => {
                        Some(self.intern(VecExprOp::ConstDec(d.mantissa(), d.scale() as u8), true, d.scale() as u8))
                    }
                    _ => None,
                }
            }
            Expr::UnaryOp { op: UO::Plus, expr } => self.compile_expr(expr),
            Expr::UnaryOp { op: UO::Minus, expr } => {
                let child = self.compile_expr(expr)?;
                let cn = self.nodes[child];
                Some(self.intern(VecExprOp::Neg(child), cn.is_dec, cn.scale))
            }
            Expr::BinaryOp { left, op, right } => {
                let l = self.compile_expr(left)?;
                let r = self.compile_expr(right)?;
                let (ln, rn) = (self.nodes[l], self.nodes[r]);
                let is_dec = ln.is_dec || rn.is_dec;
                match op {
                    BO::Plus => {
                        let scale = ln.scale.max(rn.scale);
                        if scale > 28 {
                            return None;
                        }
                        // Canonicalize commutative operands for stronger CSE.
                        let (a, b) = if l <= r { (l, r) } else { (r, l) };
                        Some(self.intern(VecExprOp::Add(a, b), is_dec, scale))
                    }
                    BO::Minus => {
                        let scale = ln.scale.max(rn.scale);
                        if scale > 28 {
                            return None;
                        }
                        Some(self.intern(VecExprOp::Sub(l, r), is_dec, scale))
                    }
                    BO::Multiply => {
                        let scale = ln.scale.checked_add(rn.scale)?;
                        if scale > 28 {
                            return None;
                        }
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

/// Attempt to compile a `PartialAggPlan` into a vectorized `ColumnBatch` + CSE program.
/// Returns `None` if any expression/type/predicate cannot be 100% faithfully executed in batch mode.
pub fn try_compile_vec_agg(schema: &TableSchema, plan: &PartialAggPlan) -> Option<VecAggProgram> {
    if schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored)) {
        return None;
    }
    if plan.group_by_sql.len() > 4 {
        return None;
    }
    let scope = table_scope(schema, plan.table_alias.as_deref());
    let raw_preds = if let Some(ref wsql) = plan.where_sql {
        let we = parse_single_expr(wsql).ok()?;
        let extracted = extract_raw_preds(&we, schema, &scope);
        // Require the WHERE filter to be 100% covered by raw predicates for direct batch execution;
        // queries with partial WHERE coverage still get parallel scan + raw prefilter on the fallback path!
        if !extracted.fully_covered {
            return None;
        }
        extracted
    } else {
        ExtractedRawPreds {
            preds: Vec::new(),
            max_col: 0,
            fully_covered: true,
        }
    };

    let mut builder = DagBuilder::new(schema, &scope);
    let mut group_slots = Vec::with_capacity(plan.group_by_sql.len());
    for gsql in &plan.group_by_sql {
        let ge = parse_single_expr(gsql).ok()?;
        let ci = ex::try_resolve_col(&ge, &scope)?;
        let slot = builder.ensure_col_slot(ci)?;
        if matches!(builder.slot_kinds[slot], ColKind::Dec128 { .. }) {
            // Decimal GROUP BY uses exact Datum fallback so scale normalization stays identical.
            return None;
        }
        group_slots.push(slot);
    }

    let mut agg_kinds = Vec::with_capacity(plan.agg_items.len());
    for item in &plan.agg_items {
        match &item.op {
            PartialAggOp::CountStar => agg_kinds.push(VecAggKind::CountStar),
            PartialAggOp::CountExpr { expr_sql, distinct: false } => {
                let e = parse_single_expr(expr_sql).ok()?;
                let nid = builder.compile_expr(&e)?;
                agg_kinds.push(VecAggKind::CountExpr(nid));
            }
            PartialAggOp::Sum { expr_sql, distinct: false } => {
                let e = parse_single_expr(expr_sql).ok()?;
                let nid = builder.compile_expr(&e)?;
                agg_kinds.push(VecAggKind::Sum(nid));
            }
            PartialAggOp::Avg { expr_sql, distinct: false } => {
                let e = parse_single_expr(expr_sql).ok()?;
                let nid = builder.compile_expr(&e)?;
                agg_kinds.push(VecAggKind::Avg(nid));
            }
            PartialAggOp::Min { expr_sql } => {
                let e = parse_single_expr(expr_sql).ok()?;
                let nid = builder.compile_expr(&e)?;
                agg_kinds.push(VecAggKind::Min(nid));
            }
            PartialAggOp::Max { expr_sql } => {
                let e = parse_single_expr(expr_sql).ok()?;
                let nid = builder.compile_expr(&e)?;
                agg_kinds.push(VecAggKind::Max(nid));
            }
            _ => return None,
        }
    }

    let mut need_mask = vec![false; schema.columns.len()];
    let mut max_needed_col = 0usize;
    for (ci, &slot) in builder.col_to_slot.iter().enumerate() {
        if slot != usize::MAX {
            need_mask[ci] = true;
            max_needed_col = max_needed_col.max(ci);
        }
    }

    Some(VecAggProgram {
        raw_preds,
        need_mask,
        max_needed_col,
        col_to_slot: builder.col_to_slot,
        slot_kinds: builder.slot_kinds,
        group_slots,
        nodes: builder.nodes,
        agg_kinds,
    })
}

// ---------------------------------------------------------------------------
// 4. Vectorized batch accumulator & execution loop
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum VecAcc {
    Count(u64),
    SumI128 {
        sum: i128,
        overflow: Option<NumSum>,
        count: u64,
    },
    SumDec128 {
        sum: i128,
        overflow: Option<NumSum>,
        count: u64,
        scale: u8,
    },
    ExtI64 {
        val: Option<i64>,
        is_max: bool,
    },
    ExtDec {
        val: Option<i128>,
        scale: u8,
        is_max: bool,
    },
}

impl VecAcc {
    fn new(kind: VecAggKind, nodes: &[VecExprNode]) -> Self {
        match kind {
            VecAggKind::CountStar | VecAggKind::CountExpr(_) => Self::Count(0),
            VecAggKind::Sum(nid) | VecAggKind::Avg(nid) => {
                let n = nodes[nid];
                if n.is_dec {
                    Self::SumDec128 {
                        sum: 0,
                        overflow: None,
                        count: 0,
                        scale: n.scale,
                    }
                } else {
                    Self::SumI128 {
                        sum: 0,
                        overflow: None,
                        count: 0,
                    }
                }
            }
            VecAggKind::Min(nid) | VecAggKind::Max(nid) => {
                let is_max = matches!(kind, VecAggKind::Max(_));
                let n = nodes[nid];
                if n.is_dec {
                    Self::ExtDec {
                        val: None,
                        scale: n.scale,
                        is_max,
                    }
                } else {
                    Self::ExtI64 { val: None, is_max }
                }
            }
        }
    }

    #[inline]
    fn add_val(&mut self, v: i128) {
        match self {
            Self::Count(c) => *c += 1,
            Self::SumI128 { sum, overflow, count } => {
                *count += 1;
                if let Some(s) = sum.checked_add(v) {
                    *sum = s;
                } else {
                    let cur = BigDecimal::from(*sum) + BigDecimal::from(v);
                    let next = NumSum::Wide(cur.to_plain_string());
                    *overflow = Some(match overflow.take() {
                        Some(prev) => merge_num_sum(prev, next),
                        None => next,
                    });
                    *sum = 0;
                }
            }
            Self::SumDec128 {
                sum,
                overflow,
                count,
                scale,
            } => {
                *count += 1;
                if let Some(s) = sum.checked_add(v) {
                    *sum = s;
                } else {
                    let cur = BigDecimal::new(BigInt::from(*sum) + BigInt::from(v), *scale as i64);
                    let next = NumSum::Wide(cur.to_plain_string());
                    *overflow = Some(match overflow.take() {
                        Some(prev) => merge_num_sum(prev, next),
                        None => next,
                    });
                    *sum = 0;
                }
            }
            Self::ExtI64 { val, is_max } => {
                let v64 = v as i64;
                *val = Some(match *val {
                    None => v64,
                    Some(cur) => if *is_max { cur.max(v64) } else { cur.min(v64) },
                });
            }
            Self::ExtDec { val, is_max, .. } => {
                *val = Some(match *val {
                    None => v,
                    Some(cur) => if *is_max { cur.max(v) } else { cur.min(v) },
                });
            }
        }
    }

    fn into_wire(self) -> PartialAggState {
        match self {
            Self::Count(c) => PartialAggState::Count(c),
            Self::SumI128 { sum, overflow, count } => {
                if count == 0 {
                    return PartialAggState::SumAvg { sum: None, count: 0 };
                }
                let ns = match overflow {
                    None => NumSum::Int(sum),
                    Some(ov) => merge_num_sum(ov, NumSum::Int(sum)),
                };
                PartialAggState::SumAvg {
                    sum: Some(ns),
                    count,
                }
            }
            Self::SumDec128 {
                sum,
                overflow,
                count,
                scale,
            } => {
                if count == 0 {
                    return PartialAggState::SumAvg { sum: None, count: 0 };
                }
                let base = i128_scale_to_numsum(sum, scale);
                let ns = match overflow {
                    None => base,
                    Some(ov) => merge_num_sum(ov, base),
                };
                PartialAggState::SumAvg {
                    sum: Some(ns),
                    count,
                }
            }
            Self::ExtI64 { val, is_max } => PartialAggState::Ext {
                val: val.map(Datum::Int64),
                is_max,
            },
            Self::ExtDec { val, scale, is_max } => PartialAggState::Ext {
                val: val.map(|m| i128_scale_to_datum(m, scale)),
                is_max,
            },
        }
    }
}

#[inline]
fn i128_scale_to_numsum(m: i128, scale: u8) -> NumSum {
    match Decimal::try_from_i128_with_scale(m, scale as u32) {
        Ok(d) => NumSum::Dec(d),
        Err(_) => {
            let bd = BigDecimal::new(BigInt::from(m), scale as i64);
            NumSum::Wide(bd.to_plain_string())
        }
    }
}

#[inline]
fn i128_scale_to_datum(m: i128, scale: u8) -> Datum {
    match Decimal::try_from_i128_with_scale(m, scale as u32) {
        Ok(d) => Datum::Decimal(d),
        Err(_) => Datum::exact_decimal(BigDecimal::new(BigInt::from(m), scale as i64)),
    }
}

fn merge_num_sum(a: NumSum, b: NumSum) -> NumSum {
    let mut sa = PartialAggState::SumAvg {
        sum: Some(a),
        count: 1,
    };
    sa.merge_from(PartialAggState::SumAvg {
        sum: Some(b),
        count: 1,
    });
    match sa {
        PartialAggState::SumAvg { sum: Some(s), .. } => s,
        _ => NumSum::Int(0),
    }
}

/// Stateful per-worker vectorized batch executor.
pub struct VecAggWorker<'a> {
    prog: &'a VecAggProgram,
    cols: Vec<ColVec>,
    batch_len: usize,
    /// Scratch buffers for CSE node evaluation (`node_idx -> (vals, valid)`).
    node_vals: Vec<(Vec<i128>, Vec<bool>)>,
    /// Global accumulator (used when `group_slots.is_empty()`).
    global_accs: Vec<VecAcc>,
    global_seen: bool,
    /// Grouped accumulators: `SmallGroupKey -> index in `groups``.
    group_map: HashMap<SmallGroupKey, usize>,
    groups: Vec<(Vec<Datum>, Vec<VecAcc>)>,
    /// Fallback rows that could not be decoded into `ColumnBatch` (e.g. >16-byte string,
    /// `CELL_WIDE_DECIMAL`, legacy short row, or `i128` mul overflow). Evaluated with exact engine!
    fallback_rows: Vec<Vec<u8>>,
    pub rows_scanned: u64,
    pub rows_prefiltered: u64,
    pub rows_decoded: u64,
}

impl<'a> VecAggWorker<'a> {
    pub fn new(prog: &'a VecAggProgram) -> Self {
        let cols = prog.slot_kinds.iter().copied().map(ColVec::new).collect();
        let node_vals = prog
            .nodes
            .iter()
            .map(|_| (Vec::with_capacity(VEC_BATCH_CAP), Vec::with_capacity(VEC_BATCH_CAP)))
            .collect();
        let global_accs = prog
            .agg_kinds
            .iter()
            .map(|&k| VecAcc::new(k, &prog.nodes))
            .collect();
        Self {
            prog,
            cols,
            batch_len: 0,
            node_vals,
            global_accs,
            global_seen: false,
            group_map: HashMap::new(),
            groups: Vec::new(),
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

        // Step 1: Zero-decode raw-bytes prefilter!
        if !self.prog.raw_preds.is_empty()
            && !eval_raw_row_preds(raw, &self.prog.raw_preds.preds, self.prog.raw_preds.max_col)?
        {
            self.rows_prefiltered += 1;
            return Ok(());
        }
        self.rows_decoded += 1;

        // Fast path for ungrouped `COUNT(*)` with zero column dependencies!
        if self.prog.slot_kinds.is_empty() {
            self.global_seen = true;
            for acc in &mut self.global_accs {
                if let VecAcc::Count(c) = acc {
                    *c += 1;
                }
            }
            return Ok(());
        }

        // Step 2: Decode only needed columns directly from raw bytes into `ColVec` slots.
        let prev_len = self.batch_len;
        let col_to_slot = &self.prog.col_to_slot;
        let cols = &mut self.cols;
        let decoded_ok = visit_raw_row_cells(
            raw,
            &self.prog.need_mask,
            self.prog.max_needed_col,
            |ci, tag, cell_bytes| {
                let slot = col_to_slot[ci];
                if slot == usize::MAX {
                    return Ok(true);
                }
                match &mut cols[slot] {
                    ColVec::Int64 { vals, valid } => match tag {
                        cell_tags::NULL => {
                            vals.push(0);
                            valid.push(false);
                            Ok(true)
                        }
                        cell_tags::INT64 => {
                            vals.push(i64::from_le_bytes(cell_bytes.try_into().unwrap()));
                            valid.push(true);
                            Ok(true)
                        }
                        _ => Ok(false),
                    },
                    ColVec::Date { vals, valid } => match tag {
                        cell_tags::NULL => {
                            vals.push(0);
                            valid.push(false);
                            Ok(true)
                        }
                        cell_tags::DATE => {
                            vals.push(i32::from_le_bytes(cell_bytes.try_into().unwrap()));
                            valid.push(true);
                            Ok(true)
                        }
                        _ => Ok(false),
                    },
                    ColVec::Dec128 { vals, valid, scale } => match tag {
                        cell_tags::NULL => {
                            vals.push(0);
                            valid.push(false);
                            Ok(true)
                        }
                        cell_tags::DECIMAL => {
                            let b: [u8; 16] = cell_bytes.try_into().unwrap();
                            if b[0] != 0 || b[1] != 0 || b[2] > 28 || (b[3] & 0x7f) != 0 {
                                return Ok(false);
                            }
                            let d = Decimal::deserialize(b);
                            let ds = d.scale() as u8;
                            if ds == *scale {
                                vals.push(d.mantissa());
                                valid.push(true);
                                Ok(true)
                            } else if ds < *scale {
                                let diff = (*scale - ds) as usize;
                                if let Some(m) = d.mantissa().checked_mul(POW10[diff]) {
                                    vals.push(m);
                                    valid.push(true);
                                    Ok(true)
                                } else {
                                    Ok(false)
                                }
                            } else {
                                Ok(false)
                            }
                        }
                        cell_tags::INT64 => {
                            let v = i64::from_le_bytes(cell_bytes.try_into().unwrap()) as i128;
                            if let Some(m) = v.checked_mul(POW10[*scale as usize]) {
                                vals.push(m);
                                valid.push(true);
                                Ok(true)
                            } else {
                                Ok(false)
                            }
                        }
                        _ => Ok(false),
                    },
                    ColVec::Str16 {
                        vals,
                        valid,
                        ascii_ci,
                        ..
                    } => match tag {
                        cell_tags::NULL => {
                            vals.push(InlineStr16 {
                                len: 0,
                                buf: [0u8; 16],
                            });
                            valid.push(false);
                            Ok(true)
                        }
                        cell_tags::STRING => {
                            if *ascii_ci && !cell_bytes.is_ascii() {
                                return Ok(false);
                            }
                            if let Some(s16) = InlineStr16::from_slice(cell_bytes) {
                                vals.push(s16);
                                valid.push(true);
                                Ok(true)
                            } else {
                                Ok(false)
                            }
                        }
                        _ => Ok(false),
                    },
                }
            },
        )?;

        if !decoded_ok {
            for c in &mut self.cols {
                c.truncate(prev_len);
            }
            budget.charge_mem(raw.len() as u64 + 32)?;
            self.fallback_rows.push(raw.to_vec());
            return Ok(());
        }

        self.batch_len = prev_len + 1;
        if self.batch_len >= VEC_BATCH_CAP {
            self.flush_batch(budget)?;
        }
        Ok(())
    }

    /// Evaluate the CSE expression DAG over the accumulated batch and fold into accumulators.
    pub fn flush_batch(&mut self, budget: &mut CellBudget) -> DbResult<()> {
        let n = self.batch_len;
        if n == 0 {
            return Ok(());
        }

        // Step A: Evaluate every CSE node once across all `n` rows in tight loops!
        for (nid, node) in self.prog.nodes.iter().enumerate() {
            match node.op {
                VecExprOp::Col(slot) => {
                    let (dst_v, dst_ok) = &mut self.node_vals[nid];
                    dst_v.clear();
                    dst_ok.clear();
                    match &self.cols[slot] {
                        ColVec::Int64 { vals, valid } => {
                            dst_v.extend(vals.iter().map(|&v| v as i128));
                            dst_ok.extend_from_slice(valid);
                        }
                        ColVec::Dec128 { vals, valid, .. } => {
                            dst_v.extend_from_slice(vals);
                            dst_ok.extend_from_slice(valid);
                        }
                        _ => return Err(DbError::Internal("invalid vec col kind in expr".into())),
                    }
                }
                VecExprOp::ConstI64(c) => {
                    let (dst_v, dst_ok) = &mut self.node_vals[nid];
                    dst_v.clear();
                    dst_ok.clear();
                    dst_v.resize(n, c as i128);
                    dst_ok.resize(n, true);
                }
                VecExprOp::ConstDec(m, _) => {
                    let (dst_v, dst_ok) = &mut self.node_vals[nid];
                    dst_v.clear();
                    dst_ok.clear();
                    dst_v.resize(n, m);
                    dst_ok.resize(n, true);
                }
                VecExprOp::Neg(cid) => {
                    let (src_slice, dst_slice) = self.node_vals.split_at_mut(nid);
                    let (sv, sok) = &src_slice[cid];
                    let (dv, dok) = &mut dst_slice[0];
                    dv.clear();
                    dok.clear();
                    for i in 0..n {
                        if sok[i] {
                            dv.push(sv[i].wrapping_neg());
                            dok.push(true);
                        } else {
                            dv.push(0);
                            dok.push(false);
                        }
                    }
                }
                VecExprOp::Add(a, b) | VecExprOp::Sub(a, b) => {
                    let is_sub = matches!(node.op, VecExprOp::Sub(_, _));
                    let sa = self.prog.nodes[a].scale;
                    let sb = self.prog.nodes[b].scale;
                    let mul_a = POW10[(node.scale - sa) as usize];
                    let mul_b = POW10[(node.scale - sb) as usize];
                    let (src_slice, dst_slice) = self.node_vals.split_at_mut(nid);
                    let (av, aok) = &src_slice[a];
                    let (bv, bok) = &src_slice[b];
                    let (dv, dok) = &mut dst_slice[0];
                    dv.clear();
                    dok.clear();
                    for i in 0..n {
                        if aok[i] && bok[i] {
                            let la = if mul_a == 1 { av[i] } else { av[i].saturating_mul(mul_a) };
                            let rb = if mul_b == 1 { bv[i] } else { bv[i].saturating_mul(mul_b) };
                            let r = if is_sub { la.checked_sub(rb) } else { la.checked_add(rb) };
                            if let Some(v) = r {
                                dv.push(v);
                                dok.push(true);
                            } else {
                                return Err(DbError::DataOutOfRange("decimal arithmetic overflow in vectorized agg".into()));
                            }
                        } else {
                            dv.push(0);
                            dok.push(false);
                        }
                    }
                }
                VecExprOp::Mul(a, b) => {
                    let (src_slice, dst_slice) = self.node_vals.split_at_mut(nid);
                    let (av, aok) = &src_slice[a];
                    let (bv, bok) = &src_slice[b];
                    let (dv, dok) = &mut dst_slice[0];
                    dv.clear();
                    dok.clear();
                    for i in 0..n {
                        if aok[i] && bok[i] {
                            if let Some(v) = av[i].checked_mul(bv[i]) {
                                dv.push(v);
                                dok.push(true);
                            } else {
                                return Err(DbError::DataOutOfRange("decimal multiply overflow in vectorized agg".into()));
                            }
                        } else {
                            dv.push(0);
                            dok.push(false);
                        }
                    }
                }
            }
        }

        // Step B: Fold evaluated vectors into global or grouped accumulators!
        if self.prog.group_slots.is_empty() {
            self.global_seen = true;
            for (ai, &kind) in self.prog.agg_kinds.iter().enumerate() {
                let acc = &mut self.global_accs[ai];
                match kind {
                    VecAggKind::CountStar => {
                        if let VecAcc::Count(c) = acc {
                            *c += n as u64;
                        }
                    }
                    VecAggKind::CountExpr(nid) => {
                        let (_, ok) = &self.node_vals[nid];
                        let non_null = ok.iter().filter(|&&b| b).count() as u64;
                        if let VecAcc::Count(c) = acc {
                            *c += non_null;
                        }
                    }
                    VecAggKind::Sum(nid) | VecAggKind::Avg(nid) | VecAggKind::Min(nid) | VecAggKind::Max(nid) => {
                        let (vals, ok) = &self.node_vals[nid];
                        for i in 0..n {
                            if ok[i] {
                                acc.add_val(vals[i]);
                            }
                        }
                    }
                }
            }
        } else {
            let g_len = self.prog.group_slots.len();
            for row_i in 0..n {
                let mut key = SmallGroupKey::empty();
                key.len = g_len as u8;
                for (gi, &slot) in self.prog.group_slots.iter().enumerate() {
                    key.atoms[gi] = match &self.cols[slot] {
                        ColVec::Int64 { vals, valid } => {
                            if valid[row_i] {
                                KeyAtom::I64(vals[row_i])
                            } else {
                                KeyAtom::Null
                            }
                        }
                        ColVec::Date { vals, valid } => {
                            if valid[row_i] {
                                KeyAtom::Date(vals[row_i])
                            } else {
                                KeyAtom::Null
                            }
                        }
                        ColVec::Str16 {
                            vals,
                            valid,
                            ascii_ci,
                            pad_space,
                        } => {
                            if valid[row_i] {
                                let norm = vals[row_i]
                                    .normalized(*ascii_ci, *pad_space)
                                    .ok_or_else(|| DbError::Internal("non-ASCII in Str16".into()))?;
                                KeyAtom::Str16(norm)
                            } else {
                                KeyAtom::Null
                            }
                        }
                        ColVec::Dec128 { .. } => unreachable!(),
                    };
                }
                let gidx = if let Some(&idx) = self.group_map.get(&key) {
                    idx
                } else {
                    if self.groups.len() >= MAX_DIST_CELL_ROWS {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})"
                        )));
                    }
                    let mut orig_gv = Vec::with_capacity(g_len);
                    for &slot in &self.prog.group_slots {
                        let d = match &self.cols[slot] {
                            ColVec::Int64 { vals, valid } => {
                                if valid[row_i] {
                                    Datum::Int64(vals[row_i])
                                } else {
                                    Datum::Null
                                }
                            }
                            ColVec::Date { vals, valid } => {
                                if valid[row_i] {
                                    Datum::Date(vals[row_i])
                                } else {
                                    Datum::Null
                                }
                            }
                            ColVec::Str16 { vals, valid, .. } => {
                                if valid[row_i] {
                                    let s = std::str::from_utf8(vals[row_i].as_bytes())
                                        .map_err(|_| DbError::Corruption("invalid utf8 in row".into()))?;
                                    Datum::String(s.to_owned())
                                } else {
                                    Datum::Null
                                }
                            }
                            ColVec::Dec128 { .. } => unreachable!(),
                        };
                        orig_gv.push(d);
                    }
                    budget.charge_mem(
                        approx_row_bytes(&orig_gv) + 96 + (self.prog.agg_kinds.len() as u64) * 48,
                    )?;
                    let idx = self.groups.len();
                    let accs = self
                        .prog
                        .agg_kinds
                        .iter()
                        .map(|&k| VecAcc::new(k, &self.prog.nodes))
                        .collect();
                    self.groups.push((orig_gv, accs));
                    self.group_map.insert(key, idx);
                    idx
                };
                let accs = &mut self.groups[gidx].1;
                for (ai, &kind) in self.prog.agg_kinds.iter().enumerate() {
                    match kind {
                        VecAggKind::CountStar => {
                            if let VecAcc::Count(c) = &mut accs[ai] {
                                *c += 1;
                            }
                        }
                        VecAggKind::CountExpr(nid) => {
                            if self.node_vals[nid].1[row_i]
                                && let VecAcc::Count(c) = &mut accs[ai]
                            {
                                *c += 1;
                            }
                        }
                        VecAggKind::Sum(nid)
                        | VecAggKind::Avg(nid)
                        | VecAggKind::Min(nid)
                        | VecAggKind::Max(nid) => {
                            if self.node_vals[nid].1[row_i] {
                                accs[ai].add_val(self.node_vals[nid].0[row_i]);
                            }
                        }
                    }
                }
            }
        }

        for c in &mut self.cols {
            c.clear();
        }
        self.batch_len = 0;
        Ok(())
    }

    pub fn finish(
        mut self,
        schema: &TableSchema,
        plan: &PartialAggPlan,
        budget: &mut CellBudget,
    ) -> DbResult<PartialAggBatch> {
        self.flush_batch(budget)?;
        if let Some(prof) = budget.profile() {
            prof.scan_visible_rows.fetch_add(self.rows_scanned, Ordering::Relaxed);
            prof.scan_prefilter_rejected
                .fetch_add(self.rows_prefiltered, Ordering::Relaxed);
            prof.scan_decoded_rows.fetch_add(self.rows_decoded, Ordering::Relaxed);
        }
        let mut main_batch = if self.prog.group_slots.is_empty() {
            let groups = if self.global_seen {
                vec![(
                    Vec::new(),
                    self.global_accs.into_iter().map(VecAcc::into_wire).collect(),
                )]
            } else {
                Vec::new()
            };
            PartialAggBatch {
                groups,
                rows_scanned: self.rows_scanned,
            }
        } else {
            let groups = self
                .groups
                .into_iter()
                .map(|(gv, accs)| (gv, accs.into_iter().map(VecAcc::into_wire).collect()))
                .collect();
            PartialAggBatch {
                groups,
                rows_scanned: self.rows_scanned,
            }
        };

        if self.fallback_rows.is_empty() {
            return Ok(main_batch);
        }

        // Fold any fallback rows through exact SQL evaluation and merge into `main_batch`.
        let fb_batch = eval_fallback_rows(schema, plan, &self.fallback_rows, budget)?;
        let merged = merge_worker_batches(schema, plan, vec![main_batch, fb_batch], budget)?;
        main_batch = merged;
        Ok(main_batch)
    }
}

fn eval_fallback_rows(
    schema: &TableSchema,
    plan: &PartialAggPlan,
    raw_rows: &[Vec<u8>],
    budget: &mut CellBudget,
) -> DbResult<PartialAggBatch> {
    let scope = table_scope(schema, plan.table_alias.as_deref());
    let we = plan.where_sql.as_deref().map(parse_single_expr).transpose()?;
    let cw = we.as_ref().and_then(|e| CompiledPred::try_compile(e, &scope));
    let gb_es: Vec<_> = plan
        .group_by_sql
        .iter()
        .map(|s| parse_single_expr(s))
        .collect::<DbResult<_>>()?;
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
    let agg_steps: Vec<_> = agg_es
        .iter()
        .map(|oe| oe.as_ref().map(|e| EvalStep::compile(e, &scope)))
        .collect();

    let mut groups: Vec<(Vec<Datum>, Vec<AccState>)> = Vec::new();
    let mut fast: HashMap<Vec<ex::EqKey>, usize> = HashMap::new();
    let mut gv_buf = Vec::with_capacity(gb_steps.len());
    let mut gk_buf = Vec::with_capacity(gb_steps.len());
    for raw in raw_rows {
        let row = decode_row_inline(schema, &bytes::Bytes::copy_from_slice(raw))?;
        let ok = cw.as_ref().map_or_else(
            || we.as_deref().map_or(Ok(true), |w| ex::eval_predicate(w, &row, &scope)),
            |cp| cp.eval(&row),
        )?;
        if !ok {
            continue;
        }
        gv_buf.clear();
        for gs in &gb_steps {
            gv_buf.push(gs.eval(&row, &scope)?);
        }
        gk_buf.clear();
        for (i, v) in gv_buf.iter().enumerate() {
            gk_buf.push(ex::EqKey::from_datum(
                v,
                gb_c.get(i).copied().unwrap_or(Collation::Utf8mb4Bin),
            ));
        }
        let gidx = if let Some(&idx) = fast.get(gk_buf.as_slice()) {
            idx
        } else {
            let idx = groups.len();
            fast.insert(gk_buf.clone(), idx);
            groups.push((
                gv_buf.clone(),
                plan.agg_items.iter().map(|it| AccState::empty_for(&it.op)).collect(),
            ));
            idx
        };
        for (st, (ae, &c)) in groups[gidx].1.iter_mut().zip(agg_steps.iter().zip(&agg_c)) {
            match (ae, st) {
                (Some(ae), st) => st.feed(&ae.eval(&row, &scope)?, c, budget)?,
                (None, AccState::Wire(PartialAggState::Count(n))) => *n += 1,
                _ => {}
            }
        }
    }
    Ok(PartialAggBatch {
        groups: groups
            .into_iter()
            .map(|(gv, sts)| {
                (
                    gv,
                    sts.into_iter()
                        .map(|s| match s {
                            AccState::Wire(w) => w,
                            AccState::Distinct(_, vs, _, _) => PartialAggState::Distinct(vs),
                        })
                        .collect(),
                )
            })
            .collect(),
        rows_scanned: 0,
    })
}

/// Merge multiple worker-local `PartialAggBatch`es (from parallel range workers or fallback rows)
/// into a single `PartialAggBatch` respecting collations, DISTINCT budgets, and group limits.
pub fn merge_worker_batches(
    schema: &TableSchema,
    plan: &PartialAggPlan,
    batches: Vec<PartialAggBatch>,
    budget: &mut CellBudget,
) -> DbResult<PartialAggBatch> {
    if batches.len() == 1 {
        return Ok(batches.into_iter().next().unwrap());
    }
    let scope = table_scope(schema, plan.table_alias.as_deref());
    let gb_c: Vec<Collation> = plan
        .group_by_sql
        .iter()
        .map(|s| {
            let e = parse_single_expr(s)?;
            Ok(ex::expr_collation(&e, &scope))
        })
        .collect::<DbResult<_>>()?;
    let agg_c: Vec<Collation> = plan
        .agg_items
        .iter()
        .map(|i| {
            Ok(match i.op.parts() {
                Some((_, e, _)) => {
                    let parsed = parse_single_expr(e)?;
                    ex::expr_collation(&parsed, &scope)
                }
                None => Collation::Utf8mb4Bin,
            })
        })
        .collect::<DbResult<_>>()?;

    let mut total_scanned = 0u64;
    let mut entries: Vec<(Vec<Datum>, Vec<AccState>)> = Vec::new();
    let mut fast: HashMap<Vec<ex::EqKey>, usize> = HashMap::new();
    let mut exact = false;
    let mut col_flags: Vec<u8> = vec![0; gb_c.len()];
    let mut gk = Vec::with_capacity(gb_c.len());

    for batch in batches {
        total_scanned = total_scanned.saturating_add(batch.rows_scanned);
        for (gv, sts) in batch.groups {
            let mut needs_exact = false;
            if col_flags.len() < gv.len() {
                col_flags.resize(gv.len(), 0);
            }
            for (i, d) in gv.iter().enumerate() {
                let c = gb_c.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
                if matches!(d, Datum::Bytes(_) | Datum::Jsonb(_)) && c.normalizes_keys() {
                    needs_exact = true;
                }
                match d {
                    Datum::Bytes(_) => col_flags[i] |= 1,
                    Datum::Enum(..) | Datum::Jsonb(_) => col_flags[i] |= 2,
                    _ => {}
                }
                if col_flags[i] == 3 {
                    needs_exact = true;
                }
            }
            if !exact && needs_exact {
                exact = true;
                fast.clear();
            }
            let idx = if exact {
                entries.iter().position(|(eg, _)| {
                    eg.len() == gv.len()
                        && eg.iter().zip(&gv).enumerate().all(|(i, (a, b))| {
                            let c = gb_c.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
                            ex::cmp_datum_collation(a, b, c) == std::cmp::Ordering::Equal
                        })
                })
            } else {
                gk.clear();
                for (i, v) in gv.iter().enumerate() {
                    gk.push(ex::EqKey::from_datum(
                        v,
                        gb_c.get(i).copied().unwrap_or(Collation::Utf8mb4Bin),
                    ));
                }
                fast.get(gk.as_slice()).copied()
            };
            let pos = if let Some(p) = idx {
                p
            } else {
                if entries.len() >= MAX_DIST_CELL_ROWS {
                    return Err(DbError::QueryLimitExceeded(format!(
                        "distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})"
                    )));
                }
                budget.charge_mem(approx_row_bytes(&gv) + 96 + (plan.agg_items.len() as u64) * 48)?;
                let p = entries.len();
                if !exact {
                    fast.insert(gk.clone(), p);
                }
                entries.push((
                    gv,
                    plan.agg_items.iter().map(|it| AccState::empty_for(&it.op)).collect(),
                ));
                p
            };
            for ((dst, src), &c) in entries[pos].1.iter_mut().zip(sts).zip(&agg_c) {
                dst.merge_wire_pub(src, c, budget)?;
            }
        }
    }

    Ok(PartialAggBatch {
        groups: entries
            .into_iter()
            .map(|(gv, sts)| {
                (
                    gv,
                    sts.into_iter()
                        .map(|s| match s {
                            AccState::Wire(w) => w,
                            AccState::Distinct(_, vs, _, _) => PartialAggState::Distinct(vs),
                        })
                        .collect(),
                )
            })
            .collect(),
        rows_scanned: total_scanned,
    })
}
