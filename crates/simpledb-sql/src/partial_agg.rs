//! Two-Stage Distributed Partial/Final Aggregation Engine (P2).
use self::{NumSum as Ns, PartialAggOp as Op, PartialAggState as St};
use crate::dist_cell::{CellBudget, MAX_DIST_CELL_ROWS, MAX_DIST_DISTINCT, sort_and_slice_collated_nf};
use crate::qos::approx_row_bytes;
use crate::row_io::{parse_single_expr, table_scope};
use crate::{executor::ExecutionOutput, expr::{self as ex, EqKey, RowScope}};
use bigdecimal::BigDecimal as Bd;
use bytes::Bytes;
use rust_decimal::{Decimal as Dec, prelude::ToPrimitive};
use serde::{Deserialize, Serialize};
use simpledb_catalog::TableSchema as Schema;
use simpledb_common::codec::{self as cd, MVCC_SUBTAG_ROW};
use simpledb_common::{Collation as C, ColumnMeta, DataType as Dt, Datum as D, *};
use simpledb_storage::{PercolatorStorage, StorageEngine};
use sqlparser::ast::{Expr, Ident, visit_expressions_mut};
use std::cmp::Ordering::{Equal, Greater, Less};
use std::{collections::{HashMap, HashSet}, ops::ControlFlow, sync::Arc};
pub(crate) struct GroupTable {
    pub(crate) entries: Vec<(Vec<D>, Vec<AccState>)>,
    fast: HashMap<Vec<EqKey>, usize, std::hash::BuildHasherDefault<crate::rel_plan::batch::FastKeyHasher>>,
    exact: bool,
    col_flags: Vec<u8>,
}
impl GroupTable {
    pub(crate) fn new() -> Self {
        Self { entries: Vec::new(), fast: HashMap::default(), exact: false, col_flags: Vec::new() }
    }
    pub(crate) fn get_or_insert_items(
        &mut self,
        gv: &[D],
        gk: &mut Vec<EqKey>,
        gcols: &[C],
        agg_items: &[PartialAggItem],
        budget: &mut CellBudget,
    ) -> DbResult<&mut Vec<AccState>> {
        // Fast path for ungrouped global aggregation: zero hashing, zero EqKey allocations!
        if gv.is_empty() {
            if self.entries.is_empty() {
                budget.charge_mem(96 + (agg_items.len() as u64) * 48)?;
                self.entries.push((Vec::new(), agg_items.iter().map(|it| AccState::empty_for(&it.op)).collect()));
            }
            return Ok(&mut self.entries[0].1);
        }
        if self.col_flags.len() < gv.len() { self.col_flags.resize(gv.len(), 0); }
        let mut needs_exact = false;
        for (i, d) in gv.iter().enumerate() {
            let c = gcols.get(i).copied().unwrap_or(C::Utf8mb4Bin);
            if ex::update_exact_datum_flag(&mut self.col_flags[i], d, c) {
                needs_exact = true;
            }
        }
        if !self.exact && needs_exact { self.exact = true; self.fast.clear(); }
        let idx = if self.exact {
            let mut found = None;
            for (ei, (eg, _)) in self.entries.iter().enumerate() {
                if (ei & 255) == 0 { budget.tick(ei)?; }
                if eg.len() == gv.len() && eg.iter().zip(gv).enumerate().all(|(i, (a, b))| {
                    let c = gcols.get(i).copied().unwrap_or(C::Utf8mb4Bin);
                    ex::cmp_datum_collation(a, b, c) == Equal
                }) {
                    found = Some(ei);
                    break;
                }
            }
            found
        } else {
            gk.clear();
            for (i, v) in gv.iter().enumerate() {
                gk.push(EqKey::from_datum(v, gcols.get(i).copied().unwrap_or(C::Utf8mb4Bin)));
            }
            self.fast.get(gk.as_slice()).copied()
        };
        if let Some(i) = idx { return Ok(&mut self.entries[i].1); }
        if self.entries.len() >= MAX_DIST_CELL_ROWS {
            return Err(DbError::QueryLimitExceeded(format!("distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})")));
        }
        budget.charge_mem(approx_row_bytes(gv) + 96 + (agg_items.len() as u64) * 48)?;
        let pos = self.entries.len();
        if !self.exact { self.fast.insert(gk.clone(), pos); }
        self.entries.push((gv.to_vec(), agg_items.iter().map(|it| AccState::empty_for(&it.op)).collect()));
        Ok(&mut self.entries[pos].1)
    }
    fn get_or_insert_mut(&mut self, gv: &[D], gk: &mut Vec<EqKey>, gcols: &[C], plan: &PartialAggPlan, budget: &mut CellBudget) -> DbResult<&mut Vec<AccState>> {
        self.get_or_insert_items(gv, gk, gcols, &plan.agg_items, budget)
    }
    pub(crate) fn merge_batch(
        &mut self,
        batch: PartialAggBatch,
        gcols: &[C],
        acols: &[C],
        agg_items: &[PartialAggItem],
        budget: &mut CellBudget,
    ) -> DbResult<u64> {
        let mut gk = Vec::with_capacity(gcols.len());
        for (i, (gv, sts)) in batch.groups.into_iter().enumerate() {
            budget.tick(i)?;
            let dsts = self.get_or_insert_items(&gv, &mut gk, gcols, agg_items, budget)?;
            for ((dst, src), &c) in dsts.iter_mut().zip(sts).zip(acols) {
                dst.merge_wire_pub(src, c, budget)?;
            }
        }
        Ok(batch.rows_scanned)
    }
    pub(crate) fn into_batch(self, rows_scanned: u64) -> PartialAggBatch {
        PartialAggBatch {
            groups: self.entries.into_iter().map(|(gv, sts)| (gv, sts.into_iter().map(AccState::into_wire).collect())).collect(),
            rows_scanned,
        }
    }
}
type PlanExprs = (Vec<Arc<Expr>>, Vec<C>, Vec<Option<Arc<Expr>>>, Vec<C>);
macro_rules! go {
    (ret let $p:pat = $e:expr => $v:expr) => { if let $p = $e { return $v; } }; (ret $c:expr => $v:expr) => { if $c { return $v; } };
    (cont $c:expr) => { if $c { continue; } };
}
macro_rules! fns {
    ($($(#[$m:meta])* $v:vis fn $n:ident($($p:tt)*) $(-> $r:ty)? => $b:expr;)*) => { $($(#[$m])* $v fn $n($($p)*) $(-> $r)? { $b })* };
    (async $($(#[$m:meta])* $v:vis fn $n:ident($($p:tt)*) $(-> $r:ty)? => $b:expr;)*) => { $($(#[$m])* $v async fn $n($($p)*) $(-> $r)? { $b })* };
}
type PendingAggBlob = (Vec<D>, Vec<(usize, cd::BlobRef)>);
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartialAggOp {
    CountStar, CountExpr { expr_sql: String, distinct: bool }, Sum { expr_sql: String, distinct: bool }, Avg { expr_sql: String, distinct: bool },
    Min { expr_sql: String }, Max { expr_sql: String },
    GroupConcat { expr_sql: String, distinct: bool, separator: String },
    BitAnd { expr_sql: String }, BitOr { expr_sql: String }, BitXor { expr_sql: String },
}
impl PartialAggOp {
    fns! {
        pub(crate) fn parts(&self) -> Option<(&'static str, &str, bool)> => match self {
            Self::CountStar => None, Self::CountExpr { expr_sql, distinct } => Some(("COUNT", expr_sql, *distinct)),
            Self::Sum { expr_sql, distinct } => Some(("SUM", expr_sql, *distinct)),
            Self::Avg { expr_sql, distinct } => Some(("AVG", expr_sql, *distinct)), Self::Min { expr_sql } => Some(("MIN", expr_sql, false)),
            Self::Max { expr_sql } => Some(("MAX", expr_sql, false)),
            Self::GroupConcat { expr_sql, distinct, .. } => Some(("GROUP_CONCAT", expr_sql, *distinct)),
            Self::BitAnd { expr_sql } => Some(("BIT_AND", expr_sql, false)),
            Self::BitOr { expr_sql } => Some(("BIT_OR", expr_sql, false)),
            Self::BitXor { expr_sql } => Some(("BIT_XOR", expr_sql, false)),
        };
        pub fn expr_sql(&self) -> Option<&str> => self.parts().map(|(_, e, _)| e);
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartialAggItem { pub out_name: String, pub op: PartialAggOp }
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartialAggPlan {
    pub database: String, pub table: String,
    #[serde(default)]
    pub table_alias: Option<String>, pub where_sql: Option<String>, pub group_by_sql: Vec<String>, pub group_out_names: Vec<String>,
    pub projection_order: Vec<(bool, usize, String)>, pub agg_items: Vec<PartialAggItem>,
    pub having_sql: Option<String>, pub order_by: Vec<(usize, bool)>,
    #[serde(default)]
    pub nulls_first: Vec<Option<bool>>, pub limit: Option<usize>, pub offset: usize,
}
mod dec_wire {
    use super::{Dec, Deserialize, Serialize};
    pub fn serialize<S: serde::Serializer>(d: &Dec, s: S) -> Result<S::Ok, S::Error> { d.serialize().serialize(s) }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Dec, D::Error> {
        let r = <[u8; 16]>::deserialize(d)?;
        go!(ret r[0] != 0 || r[1] != 0 || r[2] > 28 || (r[3] & 0x7f) != 0 => Err(serde::de::Error::custom("invalid Decimal wire bytes")));
        Ok(Dec::deserialize(r))
    }
}
/// BUG-V20-13a + SQL-P0-3: Total commutative monoid over `(Int, Dec, Wide, F64)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum NumSum {
    Int(i128), Dec(#[serde(with = "dec_wire")] Dec), Wide(String), F64(f64),
}
impl NumSum {
    fns! {
        pub fn from_decimal_str(s: &str) -> Self => s.parse::<Dec>().map(Self::Dec).unwrap_or_else(|_| Self::Wide(s.to_owned()));
        fn from_datum(v: &D) -> Self => match v {
            D::Int64(n) => Self::Int(*n as i128), D::UInt64(n) => Self::Int(*n as i128),
            D::Bool(b) => Self::Int(i128::from(*b)), D::Float64(f) => Self::F64(*f),
            D::Decimal(d) => Self::Dec(*d), D::WideDecimal(w) => Self::Wide(w.to_plain_string()),
            _ => v.as_decimal().map(Self::Dec).or_else(|| v.as_big_decimal().map(|w| Self::Wide(w.to_plain_string())))
                .or_else(|| v.as_f64().filter(|f| f.is_finite()).map(Self::F64)).unwrap_or(Self::Dec(Dec::ZERO)),
        };
        fn as_big(&self) -> Bd => match self {
            Self::Int(n) => Bd::from(*n), Self::Dec(d) => d.to_string().parse().unwrap_or_default(),
            Self::Wide(s) => s.parse().unwrap_or_default(), Self::F64(f) => Bd::try_from(*f).unwrap_or_default(),
        };
        fn merge(self, o: Self) -> Self => {
            let w = || Self::Wide((self.as_big() + o.as_big()).to_plain_string());
            let bd_to_f64 = |b: &Bd| b.to_f64().unwrap_or_else(|| { if *b < 0 { f64::NEG_INFINITY } else { f64::INFINITY } });
            let f = |x: &Self| match x {
                Self::Int(n) => *n as f64, Self::F64(v) => *v,
                Self::Dec(d) => d.to_f64().unwrap_or_else(|| { if d.is_sign_negative() { f64::NEG_INFINITY } else { f64::INFINITY } }),
                Self::Wide(_) => bd_to_f64(&x.as_big()),
            }; match (&self, &o) {
                (Self::Int(a), Self::Int(b)) => a.checked_add(*b).map_or_else(w, Self::Int), (Self::F64(a), Self::F64(b)) => Self::F64(*a + *b),
                (Self::F64(v), _) | (_, Self::F64(v)) => {
                    if v.is_finite() { Self::F64(bd_to_f64(&(self.as_big() + o.as_big()))) } else { Self::F64(f(&self) + f(&o)) }
                }
                (Self::Dec(a), Self::Dec(b)) => a.checked_add(*b).map_or_else(w, Self::Dec),
                (Self::Int(a), Self::Dec(b)) | (Self::Dec(b), Self::Int(a)) => Dec::try_from_i128_with_scale(*a, 0)
                        .ok().and_then(|x| x.checked_add(*b)).map_or_else(w, Self::Dec),
                _ => w(),
            }
        };
    }
}
fn datum_to_bit_u64(v: &D) -> u64 {
    match v {
        D::UInt64(u) => *u,
        D::Int64(i) => *i as u64,
        D::Bool(b) => u64::from(*b),
        D::Decimal(d) => d.trunc().to_u64().or_else(|| d.trunc().to_i64().map(|x| x as u64)).unwrap_or(0),
        D::WideDecimal(w) => {
            use bigdecimal::ToPrimitive as _;
            let t = w.with_scale(0);
            t.to_u64().or_else(|| t.to_i64().map(|x| x as u64)).unwrap_or(0)
        }
        D::Float64(f) if f.is_finite() => f.trunc() as i64 as u64,
        other => other.as_i64().map(|x| x as u64).or_else(|| other.as_f64().filter(|f| f.is_finite()).map(|f| f.trunc() as i64 as u64)).unwrap_or(0),
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PartialAggState {
    Count(u64), SumAvg { sum: Option<NumSum>, count: u64 }, Ext { val: Option<D>, is_max: bool }, Distinct(Vec<D>),
    Concat(Vec<String>), BitAnd(u64), BitOr(u64), BitXor(u64),
}
impl PartialAggState {
    fns! {
        pub fn empty_for(op: &Op) -> Self => match op {
            Op::GroupConcat { .. } => Self::Concat(Vec::new()),
            Op::BitAnd { .. } => Self::BitAnd(u64::MAX),
            Op::BitOr { .. } => Self::BitOr(0),
            Op::BitXor { .. } => Self::BitXor(0),
            _ => match op.parts() {
                None | Some(("COUNT", _, false)) => Self::Count(0), Some((_, _, true)) => Self::Distinct(Vec::new()),
                Some(("SUM" | "AVG", _, false)) => Self::SumAvg { sum: None, count: 0 }, Some((n, _, _)) => Self::Ext { val: None, is_max: n == "MAX" },
            },
        };
        pub(crate) fn approx_bytes(&self) -> u64 => match self {
            Self::Count(_) | Self::BitAnd(_) | Self::BitOr(_) | Self::BitXor(_)
            | Self::SumAvg { sum: None | Some(Ns::Int(_) | Ns::Dec(_) | Ns::F64(_)), .. } => 48,
            Self::SumAvg { sum: Some(Ns::Wide(w)), .. } => 48 + w.len() as u64,
            Self::Ext { val, .. } => 48 + val.as_ref().map_or(0, |d| approx_row_bytes(std::slice::from_ref(d))),
            Self::Distinct(vs) => 48 + approx_row_bytes(vs),
            Self::Concat(vs) => 48 + vs.iter().map(|s| s.len() as u64 + 24).sum::<u64>(),
        };
        pub fn feed_datum(&mut self, v: &D) -> DbResult<()> => self.feed_collated(v, C::Utf8mb4Bin);
        pub fn feed_collated(&mut self, v: &D, coll: C) -> DbResult<()> => {
            let un = matches!(self, Self::SumAvg { .. }).then(|| unwrap_json_ref(v)).flatten(); let v = un.as_ref().unwrap_or(v);
            go!(ret v.is_null() => Ok(())); match self {
                Self::Count(c) => *c += 1, Self::Distinct(vs) => vs.push(v.clone()),
                Self::SumAvg { sum, count } => add_sum(sum, Some(Ns::from_datum(v)), count, 1),
                Self::Ext { val, is_max } => keep_ext(val, v.clone(), coll, *is_max),
                Self::BitAnd(a) => *a &= datum_to_bit_u64(v),
                Self::BitOr(a) => *a |= datum_to_bit_u64(v),
                Self::BitXor(a) => *a ^= datum_to_bit_u64(v),
                Self::Concat(vs) => {
                    let s = match v {
                        D::String(s) | D::Enum(_, s) => s.clone(),
                        _ => v.cast_to(&Dt::Text).ok().and_then(|d| if let D::String(s) = d { Some(s) } else { None }).unwrap_or_default(),
                    };
                    vs.push(s);
                }
            }
            Ok(())
        };
        pub fn merge_from(&mut self, other: Self) => self.merge_collated(other, C::Utf8mb4Bin);
        fn merge_collated(&mut self, other: Self, coll: C) => match (self, other) {
            (Self::Count(a), Self::Count(b)) => *a = a.saturating_add(b),
            (Self::SumAvg { sum: sa, count: ca }, Self::SumAvg { sum: sb, count: cb }) => add_sum(sa, sb, ca, cb),
            (Self::Ext { val: a, is_max: m }, Self::Ext { val: Some(b), is_max: n })
                if *m == n => keep_ext(a, b, coll, *m),
            (Self::Distinct(a), Self::Distinct(b)) => a.extend(b),
            (Self::Concat(a), Self::Concat(b)) => a.extend(b),
            (Self::BitAnd(a), Self::BitAnd(b)) => *a &= b,
            (Self::BitOr(a), Self::BitOr(b)) => *a |= b,
            (Self::BitXor(a), Self::BitXor(b)) => *a ^= b,
            _ => {}
        };
        pub fn finalize(self, op: &Op) -> D => self.finalize_collated(op, C::Utf8mb4Bin);
        pub fn finalize_collated(self, op: &Op, coll: C) -> D => self.finalize_collated_inner(op, coll, false);
        pub(crate) fn finalize_collated_inner(self, op: &Op, coll: C, sum_int_as_decimal: bool) -> D => match (self, op) {
            (Self::Count(c), _) => D::Int64(c as i64), (Self::Ext { val, .. }, _) => val.unwrap_or(D::Null),
            (Self::BitAnd(v), _) | (Self::BitOr(v), _) | (Self::BitXor(v), _) => D::UInt64(v),
            (Self::SumAvg { sum: Some(s), .. }, Op::Sum { .. }) => match s {
                Ns::Int(n) => if sum_int_as_decimal {
                    Dec::try_from_i128_with_scale(n, 0).map(D::Decimal).unwrap_or_else(|_| D::exact_decimal(Bd::from(n)))
                } else {
                    i64::try_from(n).map(D::Int64).or_else(|_| Dec::try_from_i128_with_scale(n, 0).map(D::Decimal))
                        .unwrap_or_else(|_| D::exact_decimal(Bd::from(n)))
                },
                Ns::Dec(d) => D::Decimal(d), Ns::Wide(w) => w.parse::<Bd>().map(D::exact_decimal).unwrap_or(D::Null), Ns::F64(f) => D::Float64(f),
            }, (Self::SumAvg { sum: Some(Ns::F64(s)), count: c }, Op::Avg { .. }) if c > 0 => D::Float64(s / c as f64),
            (Self::SumAvg { sum: Some(ns), count: c }, Op::Avg { .. }) if c > 0 => match &ns {
                Ns::Dec(d) => Some(*d), Ns::Int(n) => Dec::try_from_i128_with_scale(*n, 0).ok(), _ => None,
            }.and_then(|d| d.checked_div(Dec::from(c))).map_or_else( || D::exact_decimal((ns.as_big() / Bd::from(c)).round(38).normalized()),
                D::Decimal,
            ), (Self::Distinct(mut vs), Op::CountExpr { .. } | Op::Sum { .. } | Op::Avg { .. }) => {
                dedup_datums(&mut vs, coll); go!(ret matches!(op, Op::CountExpr { .. }) => D::Int64(vs.len() as i64));
                let mut acc = Self::SumAvg { sum: None, count: 0 }; vs.iter().for_each(|v| { let _ = acc.feed_datum(v); }); acc.finalize(op)
            }
            (Self::Concat(mut vs), Op::GroupConcat { distinct, separator, .. }) => {
                const MAX_GC_BYTES: usize = 16 << 20;
                if vs.is_empty() { return D::Null; }
                if *distinct {
                    let mut seen: HashSet<EqKey> = HashSet::with_capacity(vs.len());
                    vs.retain(|s| seen.insert(EqKey::from_datum(&D::String(s.clone()), coll)));
                }
                let mut total = 0usize;
                for (i, s) in vs.iter().enumerate() {
                    if i > 0 { total = total.saturating_add(separator.len()); }
                    total = total.saturating_add(s.len());
                }
                if total > MAX_GC_BYTES {
                    let mut out = String::with_capacity(MAX_GC_BYTES);
                    for (i, s) in vs.iter().enumerate() {
                        let need = s.len().saturating_add(if i > 0 { separator.len() } else { 0 });
                        if out.len().saturating_add(need) > MAX_GC_BYTES { break; }
                        if i > 0 { out.push_str(separator); }
                        out.push_str(s);
                    }
                    return D::String(out);
                }
                D::String(vs.join(separator))
            }
            _ => D::Null,
        };
    }
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PartialAggBatch { pub groups: Vec<(Vec<D>, Vec<PartialAggState>)>, pub rows_scanned: u64 }
pub(crate) enum AccState {
    Wire(St),
    /// `(fast_seen, values, unwrap_json_for_sum_avg, flags: bit0=bytes, bit1=enum/json, bit2=exact)`
    Distinct(HashSet<EqKey>, Vec<D>, bool, u8),
    /// O(1) running byte-tracked `GROUP_CONCAT` state including separator length accounting.
    Concat { vals: Vec<String>, total_bytes: usize, sep_len: usize },
}
impl AccState {
    pub(crate) fn empty_for(op: &Op) -> Self {
        if let Op::GroupConcat { separator, .. } = op {
            Self::Concat { vals: Vec::new(), total_bytes: 0, sep_len: separator.len() }
        } else if matches!(op.parts(), Some((_, _, true))) {
            Self::Distinct(HashSet::new(), Vec::new(), matches!(op, Op::Sum {.. } | Op::Avg {.. }), 0)
        } else { Self::Wire(St::empty_for(op)) }
    }
    pub(crate) fn feed(&mut self, v: &D, coll: C, b: &mut CellBudget) -> DbResult<()> {
        match self {
            Self::Distinct(seen, vs, unj, flags) => {
                let un = (*unj).then(|| unwrap_json_ref(v)).flatten(); let v = un.as_ref().unwrap_or(v);
                go!(ret v.is_null() => Ok(()));
                let mut col_f = *flags & !0x80;
                let trigger = ex::update_exact_datum_flag(&mut col_f, v, coll);
                *flags = (*flags & 0x80) | (col_f & !0x80);
                if (*flags & 0x80) == 0 && trigger { *flags |= 0x80; seen.clear(); }
                let is_new = if (*flags & 0x80) != 0 {
                    let mut dup = false;
                    for (vi, o) in vs.iter().enumerate() {
                        if (vi & 255) == 0 { b.tick(vi)?; }
                        if ex::cmp_datum_collation(o, v, coll) == Equal { dup = true; break; }
                    }
                    !dup
                } else { seen.insert(EqKey::from_datum(v, coll)) };
                if is_new {
                    go!(ret vs.len() >= MAX_DIST_DISTINCT => Err(DbError::QueryLimitExceeded(
                        format!("distributed DISTINCT limit exceeded ({MAX_DIST_DISTINCT})")
                    ))); b.charge_mem(approx_row_bytes(std::slice::from_ref(v)) + 48)?; vs.push(v.clone());
                }
                Ok(())
            }
            Self::Concat { vals, total_bytes, sep_len } => {
                go!(ret v.is_null() => Ok(()));
                const MAX_GC_BYTES: usize = 16 << 20;
                let s = v.to_string_lossy().unwrap_or_default();
                let sep_add = if !vals.is_empty() { *sep_len } else { 0 };
                let next_total = total_bytes.saturating_add(sep_add).saturating_add(s.len());
                if next_total > MAX_GC_BYTES {
                    return Err(DbError::QueryLimitExceeded(format!(
                        "GROUP_CONCAT result exceeds max length ({MAX_GC_BYTES} bytes)"
                    )));
                }
                b.charge_mem(s.len() as u64 + 24)?;
                *total_bytes = next_total;
                vals.push(s);
                Ok(())
            }
            Self::Wire(st) => st.feed_collated(v, coll),
        }
    }
    pub(crate) fn merge_wire_pub(&mut self, other: St, coll: C, b: &mut CellBudget) -> DbResult<()> {
        self.merge_wire(other, coll, b)
    }
    fn merge_wire(&mut self, other: St, coll: C, b: &mut CellBudget) -> DbResult<()> {
        match (self, other) {
            (me @ Self::Distinct(..), St::Distinct(ovs)) => {
                for (i, v) in ovs.iter().enumerate() { b.tick(i)?; me.feed(v, coll, b)?; }
                Ok(())
            }
            (Self::Concat { vals, total_bytes, sep_len }, St::Concat(ovs)) => {
                const MAX_GC_BYTES: usize = 16 << 20;
                for (i, s) in ovs.into_iter().enumerate() {
                    b.tick(i)?;
                    let sep_add = if !vals.is_empty() { *sep_len } else { 0 };
                    let next_total = total_bytes.saturating_add(sep_add).saturating_add(s.len());
                    if next_total > MAX_GC_BYTES {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "GROUP_CONCAT result exceeds max length ({MAX_GC_BYTES} bytes)"
                        )));
                    }
                    b.charge_mem(s.len() as u64 + 24)?;
                    *total_bytes = next_total;
                    vals.push(s);
                }
                Ok(())
            }
            (Self::Wire(a), o) => { a.merge_collated(o, coll); Ok(()) }
            _ => Ok(()),
        }
    }
    pub(crate) fn into_wire(self) -> St {
        match self {
            Self::Wire(s) => s,
            Self::Distinct(_, vs, _, _) => St::Distinct(vs),
            Self::Concat { vals, .. } => St::Concat(vals),
        }
    }
    pub(crate) fn finalize(self, op: &Op, coll: C) -> D {
        self.finalize_inner(op, coll, false)
    }
    pub(crate) fn try_finalize_inner(self, op: &Op, coll: C, sum_int_as_decimal: bool) -> DbResult<D> {
        let concat_vals = match &self {
            Self::Concat { vals, .. } => Some(vals.as_slice()),
            Self::Wire(St::Concat(vs)) => Some(vs.as_slice()),
            _ => None,
        };
        if let (Some(vs), Op::GroupConcat { distinct, separator, .. }) = (concat_vals, op) && !vs.is_empty() {
            const MAX_GC_BYTES: usize = 16 << 20;
            let mut total = 0usize;
            if *distinct {
                let mut seen: HashSet<EqKey> = HashSet::with_capacity(vs.len());
                let mut count = 0usize;
                for s in vs {
                    if seen.insert(EqKey::from_datum(&D::String(s.clone()), coll)) {
                        if count > 0 { total = total.saturating_add(separator.len()); }
                        total = total.saturating_add(s.len());
                        count += 1;
                        if total > MAX_GC_BYTES {
                            return Err(DbError::QueryLimitExceeded(format!(
                                "GROUP_CONCAT result exceeds max length ({MAX_GC_BYTES} bytes)"
                            )));
                        }
                    }
                }
            } else {
                for (i, s) in vs.iter().enumerate() {
                    if i > 0 { total = total.saturating_add(separator.len()); }
                    total = total.saturating_add(s.len());
                    if total > MAX_GC_BYTES {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "GROUP_CONCAT result exceeds max length ({MAX_GC_BYTES} bytes)"
                        )));
                    }
                }
            }
        }
        Ok(self.finalize_inner(op, coll, sum_int_as_decimal))
    }
    pub(crate) fn finalize_inner(self, op: &Op, coll: C, sum_int_as_decimal: bool) -> D {
        match (self, op) {
            (Self::Distinct(_, vs, _, _), Op::CountExpr { .. }) => D::Int64(vs.len() as i64),
            (Self::Distinct(_, vs, _, _), Op::Sum { .. } | Op::Avg { .. }) => {
                let mut acc = St::SumAvg { sum: None, count: 0 }; vs.iter().for_each(|v| { let _ = acc.feed_datum(v); }); acc.finalize_collated_inner(op, coll, sum_int_as_decimal)
            }
            (Self::Concat { vals, .. }, _) => St::Concat(vals).finalize_collated_inner(op, coll, sum_int_as_decimal),
            (Self::Wire(s), _) => s.finalize_collated_inner(op, coll, sum_int_as_decimal), _ => D::Null,
        }
    }
}
fns! {
    pub(crate) fn unwrap_json_ref(v: &D) -> Option<D> => match v {
        D::Jsonb(j) if j.as_ref().object_len().is_none() && j.as_ref().array_len().is_none() => Some(j.as_ref().to_datum()), _ => None,
    };
    fn add_sum(d: &mut Option<Ns>, s: Option<Ns>, cnt: &mut u64, n: u64) => {
        if let Some(b) = s { *d = Some(match d.take() { Some(a) => a.merge(b), None => b }); }
        *cnt = cnt.saturating_add(n);
    };
    fn keep_ext(d: &mut Option<D>, v: D, c: C, mx: bool) => {
        let w = if mx { Greater } else { Less }; if d.as_ref().is_none_or(|x| ex::cmp_datum_collation(&v, x, c) == w) { *d = Some(v); }
    };
    fn dedup_datums(vs: &mut Vec<D>, c: C) => {
        let mut flags = 0u8;
        let exact = vs.iter().any(|v| ex::update_exact_datum_flag(&mut flags, v, c));
        if exact {
            let mut out: Vec<D> = Vec::with_capacity(vs.len());
            for v in std::mem::take(vs) { if !v.is_null() && !out.iter().any(|o| ex::cmp_datum_collation(o, &v, c) == Equal) { out.push(v); } }
            *vs = out;
        } else { let mut seen = HashSet::with_capacity(vs.len()); vs.retain(|v| !v.is_null() && seen.insert(EqKey::from_datum(v, c))); }
    };
    fn empty_acc_states(p: &PartialAggPlan) -> Vec<AccState> => p.agg_items.iter().map(|it| AccState::empty_for(&it.op)).collect();
    fn compile_exprs(p: &PartialAggPlan, sc: &RowScope) -> DbResult<PlanExprs> => {
        let ec = |e: &Arc<Expr>| ex::expr_collation(e, sc); let ge: Vec<_> =
            p.group_by_sql.iter().map(|s| parse_single_expr(s)).collect::<DbResult<_>>()?;
        let ae: Vec<_> = p.agg_items.iter().map(|i| i.op.parts().map(|(_, e, _)| parse_single_expr(e)).transpose()).collect::<DbResult<_>>()?;
        let gc = ge.iter().map(ec).collect(); let ac = ae.iter().map(|e| e.as_ref().map_or(C::Utf8mb4Bin, ec)).collect(); Ok((ge, gc, ae, ac))
    };
    pub fn merge_partial_agg_batches(
        plan: &PartialAggPlan, batches: Vec<PartialAggBatch>, lsn: Lsn,
    ) -> DbResult<ExecutionOutput> => merge_for_schema(plan, batches, lsn, None);
    pub fn merge_for_schema(plan: &PartialAggPlan, batches: Vec<PartialAggBatch>, lsn: Lsn, schema: Option<&Schema>) -> DbResult<ExecutionOutput> => {
        let mut merger = PartialAggMerger::new(plan, schema)?; for batch in batches { merger.push_batch(batch)?; }
        merger.finish(lsn)
    };
}
/// R6-D7: Streaming merger that folds each cell's `PartialAggBatch` incrementally under
/// `CellBudget` so oversized fan-outs abort early without buffering all cells' batches in RAM.
pub struct PartialAggMerger<'a> {
    plan: &'a PartialAggPlan, g_c: Vec<C>, a_c: Vec<C>, o_c: Vec<C>,
    cols: Vec<ColumnMeta>, merged: GroupTable, budget: CellBudget, seen_groups: usize,
}
impl<'a> PartialAggMerger<'a> {
    pub fn new(plan: &'a PartialAggPlan, schema: Option<&Schema>) -> DbResult<Self> {
        Self::new_with_budget(plan, schema, CellBudget::new())
    }
    pub fn new_with_qos(plan: &'a PartialAggPlan, schema: Option<&Schema>, qos: &crate::qos::QueryQos) -> DbResult<Self> {
        Self::new_with_budget(plan, schema, CellBudget::from_qos(qos))
    }
    fn new_with_budget(plan: &'a PartialAggPlan, schema: Option<&Schema>, budget: CellBudget) -> DbResult<Self> {
        let scope = schema.map(|s| table_scope(s, plan.table_alias.as_deref())).unwrap_or_default();
        let (_, g_c, _, a_c) = compile_exprs(plan, &scope)?; let (mut o_c, mut cols) = (Vec::with_capacity(plan.projection_order.len()), Vec::new());
        for (g, i, n) in &plan.projection_order {
            o_c.push(*(if *g { &g_c } else { &a_c }).get(*i).unwrap_or(&C::Utf8mb4Bin));
            cols.push(ColumnMeta::simple(n.clone(), "ANY"));
        }
        Ok(Self { plan, g_c, a_c, o_c, cols, merged: GroupTable::new(), budget, seen_groups: 0 })
    }
    pub fn push_batch(&mut self, batch: PartialAggBatch) -> DbResult<()> {
        let mut gk = Vec::with_capacity(self.g_c.len());
        for (gv, sts) in batch.groups {
            self.seen_groups = self.seen_groups.wrapping_add(1); self.budget.tick(self.seen_groups)?;
            let a = self.merged.get_or_insert_mut(&gv, &mut gk, &self.g_c, self.plan, &mut self.budget)?;
            for ((d, s), &c) in a.iter_mut().zip(sts).zip(&self.a_c) { d.merge_wire(s, c, &mut self.budget)?; }
        }
        Ok(())
    }
    pub fn finish(self, lsn: Lsn) -> DbResult<ExecutionOutput> {
        self.finish_with_mode(lsn, false)
    }
    pub(crate) fn finish_local_sql(self, lsn: Lsn) -> DbResult<ExecutionOutput> {
        self.finish_with_mode(lsn, true)
    }
    fn finish_with_mode(self, lsn: Lsn, sum_int_as_decimal: bool) -> DbResult<ExecutionOutput> {
        let (plan, g_c, a_c, o_c, cols) = (self.plan, self.g_c, self.a_c, self.o_c, self.cols);
        let (mut merged, mut budget) = (self.merged, self.budget);
        if merged.entries.is_empty() && plan.group_by_sql.is_empty() { merged.entries.push((Vec::new(), empty_acc_states(plan))); }
        let having = plan.having_sql.as_deref().map(|hsql| -> DbResult<_> {
            // Use the planner's aggregate identity. Folding SQL text would also fold
            // spaces and case inside string literals and bind HAVING to the wrong slot.
            let mut prefix = "__agg_".to_owned(); while cols.iter().map(|c| &c.name).chain(&plan.group_out_names)
                .any(|n| n.get(..prefix.len()).is_some_and(|p| p.eq_ignore_ascii_case(&prefix))) { prefix.push('_'); }
            // Deduplicate identical projected slots (e.g. `SELECT k, k, COUNT(*) ... HAVING k > 5`)
            // while preserving SQL ambiguity if two distinct expressions share an alias.
            let mut hn: Vec<String> = Vec::with_capacity(cols.len() + plan.agg_items.len() + plan.group_by_sql.len());
            let mut seen_same: Vec<(String, bool, usize)> = Vec::new(); for (ci, c) in cols.iter().enumerate() {
                let src = plan.projection_order.get(ci).map(|&(g, i, _)| (g, i)); if let Some((sg, si)) = src
                    && seen_same.iter().any(|(n, g, i)| n.eq_ignore_ascii_case(&c.name) && *g == sg && *i == si)
                { hn.push(format!("{prefix}dup_{ci}")); } else {
                    if let Some((sg, si)) = src { seen_same.push((c.name.clone(), sg, si)); }
                    hn.push(c.name.clone());
                }
            }
            hn.extend((0..plan.agg_items.len()).map(|i| format!("{prefix}{i}")));
            // SQL-P0-3: Bind unprojected GROUP BY columns and expression slots into HAVING scope.
            // Only reuse a projected column slot when it actually projects group key `gi` (never an aggregate alias).
            let tbl = plan.table_alias.clone().unwrap_or_else(|| plan.table.clone()); let mut ex_i = Vec::new();
            let mut grp_slot_names: Vec<String> = Vec::with_capacity(plan.group_by_sql.len());
            for (gi, g) in plan.group_out_names.iter().enumerate() {
                if let Some(pi) = plan.projection_order.iter().position(|&(is_g, idx, _)| is_g && idx == gi)
                { grp_slot_names.push(hn[pi].clone()); } else {
                    let is_bare_ident = g.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_') && !g.is_empty();
                    let shadowed = hn.iter().any(|h| h.eq_ignore_ascii_case(g));
                    let name = if is_bare_ident && !shadowed { g.clone() } else { format!("{prefix}grp_{gi}") }; hn.push(name.clone());
                    ex_i.push(gi); grp_slot_names.push(name);
                }
            }
            let mut he = (*parse_single_expr(hsql)?).clone(); let _ = visit_expressions_mut(&mut he, |sub| {
                let op = match &*sub { Expr::Function(f) => crate::dist_plan::parse_agg_op(f), _ => None }; if let Some(k) = op
                    && let Some(i) = plan.agg_items.iter().position(|item| item.op == k)
                { *sub = Expr::Identifier(Ident::new(hn[cols.len() + i].clone())); } else if let Expr::CompoundIdentifier(ids) = sub && ids.len() == 2
                    && ids[0].value.eq_ignore_ascii_case(&tbl)
                    && let Some(gi) = plan.group_out_names.iter().position(|g| g.eq_ignore_ascii_case(&ids[1].value))
                    && let Some(slot_name) = grp_slot_names.get(gi)
                { *sub = Expr::Identifier(Ident::new(slot_name.clone())); } else if let Expr::Identifier(id) = sub
                    && !hn.iter().any(|h| h.eq_ignore_ascii_case(&id.value))
                    && let Some(gi) = plan.group_out_names.iter().position(|g| g.eq_ignore_ascii_case(&id.value))
                    && let Some(slot_name) = grp_slot_names.get(gi)
                {
                    *sub = Expr::Identifier(Ident::new(slot_name.clone()));
                } else if !matches!(sub, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    let fs = sub.to_string(); if let Some(gi) = plan.group_by_sql.iter().position(|gs| gs.eq_ignore_ascii_case(&fs))
                        && let Some(slot_name) = grp_slot_names.get(gi)
                    { *sub = Expr::Identifier(Ident::new(slot_name.clone())); }
                }
                ControlFlow::<()>::Continue(())
            }); let mut hsc = RowScope::from_names(None, &hn); for (ci, b) in hsc.bindings.iter_mut().enumerate() {
                let is_grp_slot = (ci < cols.len() && plan.projection_order.get(ci).is_some_and(|&(is_g, _, _)| is_g))
                    || ci >= cols.len() + plan.agg_items.len();
                if is_grp_slot { b.table_alias = Some(tbl.clone()); }
            }
            let all_c = o_c.iter().chain(&a_c).copied().chain(ex_i.iter().map(|&gi| g_c.get(gi).copied().unwrap_or(C::Utf8mb4Bin)));
            hsc.bindings.iter_mut().zip(all_c).for_each(|(b, c)| b.collation = c); Ok((he, hsc, ex_i))
        }).transpose()?; let mut rows = Vec::with_capacity(merged.entries.len()); for (ri, (gv, sts)) in merged.entries.into_iter().enumerate() {
            budget.tick(ri)?; let aggs: Vec<_> = sts.into_iter().zip(&plan.agg_items).zip(&a_c).map(|((s, it), &c)| s.try_finalize_inner(&it.op, c, sum_int_as_decimal)).collect::<DbResult<_>>()?;
            let get = |g, i| (if g { &gv } else { &aggs }).get(i).cloned().unwrap_or(D::Null);
            let out: Row = plan.projection_order.iter().map(|&(g, i, _)| get(g, i)).collect(); if let Some((ref he, ref hsc, ref ex_i)) = having {
                let hr: Row = out.iter().chain(&aggs).cloned().chain(ex_i.iter().map(|&gi| get(true, gi))).collect();
                go!(cont !ex::eval_predicate(he, &hr, hsc)?);
            }
            budget.charge_row(&out)?; rows.push(out);
        }
        let ord: Vec<_> = plan.order_by.iter().enumerate().map(|(i, &(c, d))| (c, d, plan.nulls_first.get(i).copied().flatten())).collect();
        sort_and_slice_collated_nf(&mut rows, &ord, plan.offset, plan.limit, &o_c); let mut out = ExecutionOutput::empty_ok(lsn);
        (out.columns, out.rows) = (cols, rows); Ok(out)
    }
}
fns! {
    async
    pub fn execute_partial_agg_on_cell(
        engine: &Arc<dyn StorageEngine>, schema: &Schema, tid: TenantId, plan: &PartialAggPlan, read_ts: u64,
    ) -> DbResult<PartialAggBatch> => execute_partial_agg_with_overlay(engine, schema, tid, plan, read_ts, &HashMap::new()).await;
    pub fn execute_partial_agg_with_overlay(
        engine: &Arc<dyn StorageEngine>, schema: &Schema, tid: TenantId, plan: &PartialAggPlan, read_ts: u64, ov: &HashMap<Bytes, Option<Bytes>>,
    ) -> DbResult<PartialAggBatch> => execute_partial_agg_with_overlay_budgeted(engine, schema, tid, plan, read_ts, ov, CellBudget::new()).await;
    pub fn execute_partial_agg_with_overlay_budgeted(
        engine: &Arc<dyn StorageEngine>, schema: &Schema, tid: TenantId, plan: &PartialAggPlan, read_ts: u64, ov: &HashMap<Bytes, Option<Bytes>>, budget: CellBudget,
    ) -> DbResult<PartialAggBatch> => {
        execute_partial_agg_precompiled(engine, schema, tid, plan, read_ts, ov, budget, None, None).await
    };
    #[allow(clippy::too_many_arguments)]
    pub fn execute_partial_agg_precompiled(
        engine: &Arc<dyn StorageEngine>,
        schema: &Schema,
        tid: TenantId,
        plan: &PartialAggPlan,
        read_ts: u64,
        ov: &HashMap<Bytes, Option<Bytes>>,
        mut budget: CellBudget,
        precompiled_vec: Option<Arc<crate::vec_batch::VecAggProgram>>,
        key_bounds: Option<(Bytes, Bytes)>,
    ) -> DbResult<PartialAggBatch> => {
        let perc = PercolatorStorage::new(engine.clone());
        let (sk, ek) = if let Some(b) = key_bounds {
            b
        } else {
            let s = cd::encode_mvcc_write_subtag_prefix(tid, schema.table_id, MVCC_SUBTAG_ROW);
            let e = cd::prefix_end(&s).ok_or_else(|| DbError::Internal("prefix overflow".into()))?;
            (s, e)
        };
        if sk >= ek {
            return Ok(PartialAggBatch { groups: Vec::new(), rows_scanned: 0 });
        }

        // Stage 1 + Stage 2: When write overlay is empty, check locks once and decide whether to
        // fan out across K logical-key-aligned parallel sub-ranges (vectorized `ColumnBatch` + CSE
        // when supported, otherwise raw-byte prefilter + zero-copy MVCC value scan).
        if ov.is_empty() {
            const PARALLEL_THRESHOLD: u64 = 16_384;
            let approx = perc.approx_row_entries(tid, schema.table_id, &sk, &ek)?;
            let vec_prog = precompiled_vec
                .or_else(|| crate::vec_batch::try_compile_vec_agg(schema, plan).map(Arc::new));
            let workers = if approx >= PARALLEL_THRESHOLD {
                std::thread::available_parallelism().map_or(2, |n| n.get()).clamp(2, 8)
            } else {
                1
            };
            // Wave 5B.2: Morsel-driven work-stealing over fine-grained key ranges (`8x workers`,
            // up to 64 morsels) prevents ZoneMap / skew stragglers while still merging only `W` batches.
            let morsels = crate::cell_task::scheduler::plan_morsels(
                &perc, tid, schema.table_id, &sk, &ek, read_ts, workers, budget.profile().map(Arc::as_ref),
            )
            .await?;

            if morsels.len() > 1 {
                let n_workers = workers.min(morsels.len());
                let morsels = Arc::new(morsels);
                let cursor = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let sess_scope = crate::session::SessionTaskScope::capture();
                let mut handles = Vec::with_capacity(n_workers);
                let mut cancel = crate::cell_task::scheduler::CancelWorkers(Vec::with_capacity(n_workers));
                for _ in 0..n_workers {
                    let eng = engine.clone();
                    let sch = schema.clone();
                    let pl = plan.clone();
                    let vp = vec_prog.clone();
                    let ms = morsels.clone();
                    let cur = cursor.clone();
                    let ss = sess_scope.clone();
                    let wb = budget.fork_worker(n_workers);
                    let h = tokio::spawn(async move {
                        ss.run(async move {
                            let mut guard = crate::cell_task::scheduler::ReleaseBudgetOnDrop(Some(wb));
                            let batch = exec_partial_agg_morsels(
                                &eng, &sch, tid, &pl, read_ts, &ms, &cur, vp.as_deref(), guard.0.as_mut().unwrap(),
                            )
                            .await?;
                            Ok::<_, DbError>((batch, guard.0.take().unwrap()))
                        })
                        .await
                    });
                    cancel.0.push(h.abort_handle());
                    handles.push(h);
                }
                let worker_batches = crate::cell_task::scheduler::drain_morsel_workers(
                    handles,
                    &cancel,
                    "parallel partial_agg worker panicked",
                    |first_err, e| {
                        if first_err.is_none() {
                            *first_err = Some(e);
                        }
                    },
                    DbError::Internal,
                )
                .await?;
                return crate::vec_batch::merge_worker_batches_releasing(schema, plan, worker_batches, &mut budget);
            }

            // Single-range fast path (no spawn overhead): still gets zero-copy MVCC, raw prefilter, and ColumnBatch!
            if let Some(prof) = budget.profile() {
                prof.scan_parallel_workers.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            return exec_partial_agg_subrange(engine, schema, tid, plan, read_ts, &sk, &ek, true, vec_prog.as_deref(), &mut budget).await;
        }

        // Write-overlay path (in-transaction uncommitted writes): apply raw-byte prefilter to storage rows.
        let scope = table_scope(schema, plan.table_alias.as_deref()); let we = plan.where_sql.as_deref().map(parse_single_expr).transpose()?;
        let raw_preds = we.as_ref().map(|e| crate::vec_batch::extract_raw_preds(e, schema, &scope)).unwrap_or_else(crate::vec_batch::ExtractedRawPreds::empty);
        let cw = we.as_ref().and_then(|e| ex::CompiledPred::try_compile(e, &scope)); let (gb_es, gb_c, agg_es, agg_c) = compile_exprs(plan, &scope)?;
        let gb_steps: Vec<crate::collated_ops::EvalStep> = gb_es.iter().map(|e| crate::collated_ops::EvalStep::compile(e, &scope)).collect();
        let agg_steps: Vec<Option<crate::collated_ops::EvalStep>> = agg_es.iter().map(|oe| oe.as_ref().map(|e| crate::collated_ops::EvalStep::compile(e, &scope))).collect();
        let has_virt = schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored));
        let needed_mask = derive_needed_mask(schema, &scope, we.as_deref(), &gb_es, &agg_es, has_virt);
        let (mut gmap, mut scanned) = (GroupTable::new(), 0u64);
        let (mut row_buf, mut blob_buf, mut gv_buf, mut gk_buf) = (
            Vec::with_capacity(schema.columns.len()), Vec::new(), Vec::with_capacity(gb_steps.len()), Vec::with_capacity(gb_steps.len()),
        );
        let mut pending_blobs: Vec<PendingAggBlob> = Vec::new();
        let feed_decoded = |rb: &[D], gmap: &mut GroupTable, gv_buf: &mut Vec<D>, gk_buf: &mut Vec<crate::expr::EqKey>, budget: &mut CellBudget| -> DbResult<bool> {
            let ok = cw.as_ref().map_or_else(|| we.as_deref().map_or(Ok(true), |w| ex::eval_predicate(w, rb, &scope)), |cp| cp.eval(rb))?;
            go!(ret !ok => Ok(true));
            gv_buf.clear();
            for gs in &gb_steps { gv_buf.push(gs.eval(rb, &scope)?); }
            let sts = gmap.get_or_insert_mut(gv_buf, gk_buf, &gb_c, plan, budget)?;
            for (st, (ae, &c)) in sts.iter_mut().zip(agg_steps.iter().zip(&agg_c)) {
                match (ae, st) {
                    (Some(ae), st) => st.feed(&ae.eval(rb, &scope)?, c, budget)?,
                    (None, AccState::Wire(St::Count(n))) => *n += 1,
                    _ => {}
                }
            }
            Ok(true)
        };
        let mut feed = |raw: &Bytes| -> DbResult<bool> {
            scanned += 1; budget.tick(scanned as usize)?;
            if !has_virt && !raw_preds.is_empty() && !cd::eval_raw_row_preds(raw, &raw_preds.preds, raw_preds.max_col)? {
                return Ok(true);
            }
            blob_buf.clear();
            cd::decode_row_into(raw, schema.columns.len(), needed_mask.as_deref(), &mut row_buf, &mut blob_buf)?;
            row_buf.truncate(schema.columns.len());
            if !blob_buf.is_empty() {
                budget.charge_mem(approx_row_bytes(&row_buf) + 64)?;
                pending_blobs.push((row_buf.clone(), std::mem::take(&mut blob_buf)));
                return Ok(true);
            }
            if has_virt {
                crate::row_io::populate_generated_columns(schema, &mut row_buf)?;
            }
            feed_decoded(&row_buf, &mut gmap, &mut gv_buf, &mut gk_buf, &mut budget)
        }; perc.mvcc_visit_puts(tid, schema.table_id, &sk, &ek, read_ts, |k, raw| { if ov.contains_key(k) { Ok(true) } else { feed(raw) } }).await?;
        ov.iter().filter_map(|(k, v)| v.as_ref().filter(|_| k.first() == Some(&MVCC_SUBTAG_ROW))).try_for_each(|raw| feed(raw).map(|_| ()))?;
        for (pbi, (mut rb, rblobs)) in pending_blobs.into_iter().enumerate() {
            budget.tick(pbi)?;
            let epk = crate::row_io::encode_table_pk_suffix(schema, &rb);
            for (bi, br) in rblobs {
                let bk = cd::encode_blob_key(tid, schema.table_id, &epk, br.col_id);
                rb[bi] = engine
                    .get_raw(&bk, read_ts)
                    .await?
                    .map_or(D::Null, |b| D::Jsonb(simpledb_common::jsonb::Jsonb::from_trusted_bytes(b)));
            }
            if has_virt {
                crate::row_io::populate_generated_columns(schema, &mut rb)?;
            }
            feed_decoded(&rb, &mut gmap, &mut gv_buf, &mut gk_buf, &mut budget)?;
        }
        let groups = gmap.entries.into_iter().map(|(gv, sts)| (gv, sts.into_iter().map(AccState::into_wire).collect())).collect();
        Ok(PartialAggBatch { groups, rows_scanned: scanned })
    };
}

fn derive_needed_mask(
    schema: &Schema, scope: &RowScope, we: Option<&Expr>, gb_es: &[Arc<Expr>], agg_es: &[Option<Arc<Expr>>], has_virt: bool,
) -> Option<Vec<bool>> {
    if has_virt {
        return None;
    }
    let mut mask = vec![false; schema.columns.len()];
    let mut mark = |e: &Expr| {
        let _ = sqlparser::ast::visit_expressions(e, |sub| {
            if let Some(ci) = ex::try_resolve_col(sub, scope) && ci < mask.len() { mask[ci] = true; }
            else if matches!(sub, Expr::Wildcard(_) | Expr::QualifiedWildcard(_, _)) { mask.fill(true); }
            ControlFlow::<()>::Continue(())
        });
    };
    if let Some(w) = we { mark(w); }
    for e in gb_es { mark(e); }
    for e in agg_es.iter().flatten() { mark(e); }
    if mask
        .iter()
        .enumerate()
        .any(|(ci, &need)| need && schema.columns.get(ci).is_some_and(|c| c.data_type == simpledb_common::DataType::Json))
    {
        for pk_ci in schema.pk_col_indices() {
            if let Some(slot) = mask.get_mut(pk_ci) {
                *slot = true;
            }
        }
    }
    mask.iter().any(|&v| !v).then_some(mask)
}

/// Run `VecAggWorker` across morsels (either 1 sub-range or work-stealing `cursor`).
/// Returns `Ok(Ok(batch))` on success, `Ok(Err(claimed_morsels))` on `DataOutOfRange` overflow.
#[allow(clippy::too_many_arguments)]
async fn try_run_vec_agg_morsels(
    engine: &Arc<dyn StorageEngine>,
    schema: &Schema,
    tid: TenantId,
    plan: &PartialAggPlan,
    read_ts: u64,
    morsels: &[(Bytes, Bytes)],
    cursor: Option<&std::sync::atomic::AtomicUsize>,
    check_locks: bool,
    bypass_cache: bool,
    prog: &crate::vec_batch::VecAggProgram,
    budget: &mut CellBudget,
) -> DbResult<Result<PartialAggBatch, Vec<usize>>> {
    let perc = PercolatorStorage::new(engine.clone());
    let zm_counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let zps = prog.zone_preds();
    let scan_opts = simpledb_storage::ScanOpts {
        bypass_cache,
        zone_preds: (!zps.is_empty()).then(|| Arc::from(zps)),
        zonemap_blocks_skipped: Some(zm_counter.clone()),
        unordered: true,
        col_mask: None,
    };
    let mut vb = budget.fork_worker(1);
    let mut worker = crate::vec_batch::VecAggWorker::new(prog, schema, plan);
    let mut claimed = Vec::with_capacity(if cursor.is_some() { 16 } else { 1 });
    let mut overflowed = false;
    loop {
        let idx = match cursor {
            Some(c) => c.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            None => if claimed.is_empty() { 0 } else { morsels.len() },
        };
        if idx >= morsels.len() { break; }
        claimed.push(idx);
        let (ref sk, ref ek) = morsels[idx];
        let res = perc
            .mvcc_visit_pax_or_raw_opts(tid, schema.table_id, sk, ek, read_ts, check_locks, &scan_opts, |item| {
                match item {
                    simpledb_storage::PaxOrRaw::Pax(pax, rows) => worker.feed_pax_block(pax, rows, &mut vb)?,
                    simpledb_storage::PaxOrRaw::Raw(raw) => worker.feed_raw(raw, &mut vb)?,
                }
                Ok(true)
            })
            .await;
        match res {
            Ok(()) => {}
            Err(DbError::DataOutOfRange(_) | DbError::Unsupported(_)) => { overflowed = true; break; }
            Err(e) => { vb.release_partition(); return Err(e); }
        }
    }
    if !overflowed {
        match worker.finish(&mut vb) {
            Ok(batch) => {
                if let Some(prof) = budget.profile() {
                    let skp = zm_counter.swap(0, std::sync::atomic::Ordering::Relaxed);
                    if skp > 0 { prof.scan_blocks_skipped_zonemap.fetch_add(skp, std::sync::atomic::Ordering::Relaxed); }
                }
                vb.release_partition();
                return Ok(Ok(batch));
            }
            Err(DbError::DataOutOfRange(_) | DbError::Unsupported(_)) => {}
            Err(e) => { vb.release_partition(); return Err(e); }
        }
    }
    zm_counter.store(0, std::sync::atomic::Ordering::Relaxed);
    vb.release_partition();
    Ok(Err(claimed))
}

/// Wave 5B.2: Worker loop stealing fine-grained `(start, end)` morsels from `cursor` and
/// accumulating into ONE persistent `VecAggWorker` (or merging fallback batches) per worker.
#[allow(clippy::too_many_arguments)]
async fn exec_partial_agg_morsels(
    engine: &Arc<dyn StorageEngine>,
    schema: &Schema,
    tid: TenantId,
    plan: &PartialAggPlan,
    read_ts: u64,
    morsels: &[(Bytes, Bytes)],
    cursor: &std::sync::atomic::AtomicUsize,
    vec_prog: Option<&crate::vec_batch::VecAggProgram>,
    budget: &mut CellBudget,
) -> DbResult<PartialAggBatch> {
    let mut replay = Vec::new();
    if let Some(prog) = vec_prog {
        match try_run_vec_agg_morsels(engine, schema, tid, plan, read_ts, morsels, Some(cursor), false, true, prog, budget).await? {
            Ok(batch) => return Ok(batch),
            Err(claimed) => replay = claimed,
        }
    }
    let mut local_batches = Vec::with_capacity(replay.len() + 4);
    for idx in replay {
        let (ref sk, ref ek) = morsels[idx];
        local_batches.push(exec_partial_agg_subrange(engine, schema, tid, plan, read_ts, sk, ek, false, None, budget).await?);
    }
    loop {
        let idx = cursor.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if idx >= morsels.len() { break; }
        let (ref sk, ref ek) = morsels[idx];
        local_batches.push(exec_partial_agg_subrange(engine, schema, tid, plan, read_ts, sk, ek, false, None, budget).await?);
    }
    if local_batches.is_empty() {
        Ok(PartialAggBatch::default())
    } else {
        crate::vec_batch::merge_worker_batches(schema, plan, local_batches, budget)
    }
}

#[allow(clippy::too_many_arguments)]
async fn exec_partial_agg_subrange(
    engine: &Arc<dyn StorageEngine>,
    schema: &Schema,
    tid: TenantId,
    plan: &PartialAggPlan,
    read_ts: u64,
    sk: &[u8],
    ek: &[u8],
    check_locks: bool,
    vec_prog: Option<&crate::vec_batch::VecAggProgram>,
    budget: &mut CellBudget,
) -> DbResult<PartialAggBatch> {
    let perc = PercolatorStorage::new(engine.clone());
    let approx_entries = perc.approx_row_entries(tid, schema.table_id, sk, ek)?;
    if let Some(prog) = vec_prog {
        let single = [(Bytes::copy_from_slice(sk), Bytes::copy_from_slice(ek))];
        if let Ok(batch) = try_run_vec_agg_morsels(
            engine, schema, tid, plan, read_ts, &single, None, check_locks, approx_entries >= 32_768, prog, budget,
        ).await? {
            return Ok(batch);
        }
    }
    let zm_counter = Arc::new(std::sync::atomic::AtomicU64::new(0));

    // Generic path (still benefits from Stage 1 zero-copy MVCC, Stage 2 raw prefilter, Stage 4 ZoneMaps & cache bypass!).
    let scope = table_scope(schema, plan.table_alias.as_deref());
    let we = plan.where_sql.as_deref().map(parse_single_expr).transpose()?;
    let raw_preds = we
        .as_ref()
        .map(|e| crate::vec_batch::extract_raw_preds(e, schema, &scope))
        .unwrap_or_else(crate::vec_batch::ExtractedRawPreds::empty);
    let has_virt = schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored));
    let zps = if has_virt {
        Vec::new()
    } else {
        crate::vec_batch::raw_preds_to_zone_preds(&raw_preds.preds)
    };
    let scan_opts = simpledb_storage::ScanOpts {
        bypass_cache: approx_entries >= 32_768,
        zone_preds: (!zps.is_empty()).then(|| Arc::from(zps)),
        zonemap_blocks_skipped: Some(zm_counter.clone()),
        unordered: true,
        col_mask: None,
    };
    let cw = we.as_ref().and_then(|e| ex::CompiledPred::try_compile(e, &scope));
    let (gb_es, gb_c, agg_es, agg_c) = compile_exprs(plan, &scope)?;
    let gb_steps: Vec<crate::collated_ops::EvalStep> = gb_es.iter().map(|e| crate::collated_ops::EvalStep::compile(e, &scope)).collect();
    let agg_steps: Vec<Option<crate::collated_ops::EvalStep>> = agg_es.iter().map(|oe| oe.as_ref().map(|e| crate::collated_ops::EvalStep::compile(e, &scope))).collect();
    let needed_mask = derive_needed_mask(schema, &scope, we.as_deref(), &gb_es, &agg_es, has_virt);
    struct RawAggCtx<'a> {
        schema: &'a simpledb_catalog::TableSchema,
        plan: &'a PartialAggPlan,
        scope: &'a RowScope,
        we: &'a Option<Arc<Expr>>,
        cw: &'a Option<ex::CompiledPred>,
        raw_preds: &'a crate::vec_batch::ExtractedRawPreds,
        has_virt: bool,
        needed_mask: &'a Option<Vec<bool>>,
        gb_steps: &'a [crate::collated_ops::EvalStep],
        gb_c: &'a [Collation],
        agg_steps: &'a [Option<crate::collated_ops::EvalStep>],
        agg_c: &'a [Collation],
        gmap: GroupTable,
        scanned: u64,
        prefiltered: u64,
        decoded: u64,
        row_buf: Vec<D>,
        blob_buf: Vec<(usize, cd::BlobRef)>,
        gv_buf: Vec<D>,
        gk_buf: Vec<crate::expr::EqKey>,
        pending_blobs: Vec<PendingAggBlob>,
        budget: &'a mut CellBudget,
    }
    impl RawAggCtx<'_> {
        fn feed_decoded(&mut self, rb: &[D], skip_where: bool) -> DbResult<()> {
            let ok = if skip_where {
                true
            } else {
                self.cw.as_ref().map_or_else(
                    || self.we.as_deref().map_or(Ok(true), |w| ex::eval_predicate(w, rb, self.scope)),
                    |cp| cp.eval(rb),
                )?
            };
            if !ok { return Ok(()); }
            self.gv_buf.clear();
            for gs in self.gb_steps { self.gv_buf.push(gs.eval(rb, self.scope)?); }
            let sts = self.gmap.get_or_insert_mut(&self.gv_buf, &mut self.gk_buf, self.gb_c, self.plan, self.budget)?;
            for (st, (ae, &c)) in sts.iter_mut().zip(self.agg_steps.iter().zip(self.agg_c)) {
                match (ae, st) {
                    (Some(ae), st) => st.feed(&ae.eval(rb, self.scope)?, c, self.budget)?,
                    (None, AccState::Wire(St::Count(n))) => *n += 1,
                    _ => {}
                }
            }
            Ok(())
        }
        fn process_raw(&mut self, raw: &[u8]) -> DbResult<()> {
            self.scanned += 1;
            self.budget.tick(self.scanned as usize)?;
            if !self.has_virt && !self.raw_preds.is_empty() && !cd::eval_raw_row_preds(raw, &self.raw_preds.preds, self.raw_preds.max_col)? {
                self.prefiltered += 1;
                return Ok(());
            }
            self.decoded += 1;
            self.blob_buf.clear();
            let mask = (!self.has_virt).then_some(self.needed_mask.as_deref()).flatten();
            cd::decode_row_into_slice(raw, self.schema.columns.len(), mask, &mut self.row_buf, &mut self.blob_buf)?;
            self.row_buf.truncate(self.schema.columns.len());
            if !self.blob_buf.is_empty() {
                self.budget.charge_mem(approx_row_bytes(&self.row_buf) + 64)?;
                self.pending_blobs.push((self.row_buf.clone(), std::mem::take(&mut self.blob_buf)));
                return Ok(());
            }
            if self.has_virt {
                crate::row_io::populate_generated_columns(self.schema, &mut self.row_buf)?;
            }
            let rb = std::mem::take(&mut self.row_buf);
            let res = self.feed_decoded(&rb, false);
            self.row_buf = rb;
            res
        }
    }
    let mut ctx = RawAggCtx {
        schema,
        plan,
        scope: &scope,
        we: &we,
        cw: &cw,
        raw_preds: &raw_preds,
        has_virt,
        needed_mask: &needed_mask,
        gb_steps: &gb_steps,
        gb_c: &gb_c,
        agg_steps: &agg_steps,
        agg_c: &agg_c,
        gmap: GroupTable::new(),
        scanned: 0,
        prefiltered: 0,
        decoded: 0,
        row_buf: Vec::with_capacity(schema.columns.len()),
        blob_buf: Vec::new(),
        gv_buf: Vec::with_capacity(gb_steps.len()),
        gk_buf: Vec::with_capacity(gb_steps.len()),
        pending_blobs: Vec::new(),
        budget,
    };
    let mut pax_sel: Vec<u32> = Vec::with_capacity(256);
    let mut pax_fb: Vec<u32> = Vec::new();
    let mut pax_scratch: Vec<u8> = Vec::with_capacity(256);
    // Wave 5B.4: Wire direct PAX columnar prefilter + projected-column decoding into generic `PartialAgg`!
    perc.mvcc_visit_pax_or_raw_opts(tid, schema.table_id, sk, ek, read_ts, check_locks, &scan_opts, |item| {
        match item {
            simpledb_storage::PaxOrRaw::Raw(raw) => ctx.process_raw(raw)?,
            simpledb_storage::PaxOrRaw::Pax(pax, vis_rows) => {
                if has_virt || pax.col_count() < schema.columns.len() {
                    for &ri in vis_rows {
                        pax.reconstruct_raw_row_into(ri as usize, &mut pax_scratch)?;
                        ctx.process_raw(&pax_scratch)?;
                    }
                    return Ok(true);
                }
                ctx.scanned += vis_rows.len() as u64;
                ctx.budget.tick(ctx.scanned as usize)?;
                pax_sel.clear();
                pax_fb.clear();
                pax_sel.extend_from_slice(vis_rows);
                if !raw_preds.is_empty() {
                    let rej = crate::cell_task::CompiledCellScan::filter_pax_preds(
                        pax,
                        &raw_preds.preds,
                        &mut pax_sel,
                        &mut pax_fb,
                    )?;
                    ctx.prefiltered += rej as u64;
                }
                for &r in &pax_sel {
                    let ri = r as usize;
                    ctx.decoded += 1;
                    ctx.row_buf.resize(schema.columns.len(), D::Null);
                    let mut direct_ok = true;
                    for ci in 0..schema.columns.len() {
                        if needed_mask.as_deref().is_some_and(|m| !m[ci]) {
                            continue;
                        }
                        if let Some(d) = crate::cell_task::CompiledCellScan::decode_pax_cell(pax, ci, ri) {
                            ctx.row_buf[ci] = d;
                        } else {
                            direct_ok = false;
                            break;
                        }
                    }
                    if !direct_ok {
                        pax.reconstruct_raw_row_into(ri, &mut pax_scratch)?;
                        ctx.blob_buf.clear();
                        cd::decode_row_into_slice(&pax_scratch, schema.columns.len(), needed_mask.as_deref(), &mut ctx.row_buf, &mut ctx.blob_buf)?;
                        ctx.row_buf.truncate(schema.columns.len());
                        if !ctx.blob_buf.is_empty() {
                            ctx.budget.charge_mem(approx_row_bytes(&ctx.row_buf) + 64)?;
                            ctx.pending_blobs.push((ctx.row_buf.clone(), std::mem::take(&mut ctx.blob_buf)));
                            continue;
                        }
                    }
                    let rb = std::mem::take(&mut ctx.row_buf);
                    let res = ctx.feed_decoded(&rb, raw_preds.fully_covered);
                    ctx.row_buf = rb;
                    res?;
                }
                for &r in &pax_fb {
                    pax.reconstruct_raw_row_into(r as usize, &mut pax_scratch)?;
                    ctx.scanned -= 1;
                    ctx.process_raw(&pax_scratch)?;
                }
            }
        }
        Ok(true)
    })
    .await?;
    let pending_blobs = std::mem::take(&mut ctx.pending_blobs);
    for (pbi, (mut rb, rblobs)) in pending_blobs.into_iter().enumerate() {
        ctx.budget.tick(pbi)?;
        let epk = crate::row_io::encode_table_pk_suffix(schema, &rb);
        for (bi, br) in rblobs {
            let bk = cd::encode_blob_key(tid, schema.table_id, &epk, br.col_id);
            rb[bi] = engine
                .get_raw(&bk, read_ts)
                .await?
                .map_or(D::Null, |b| D::Jsonb(simpledb_common::jsonb::Jsonb::from_trusted_bytes(b)));
        }
        if has_virt {
            crate::row_io::populate_generated_columns(schema, &mut rb)?;
        }
        ctx.feed_decoded(&rb, false)?;
    }
    let RawAggCtx { gmap, scanned, prefiltered, decoded, budget, .. } = ctx;
    if let Some(prof) = budget.profile() {
        prof.scan_visible_rows.fetch_add(scanned, std::sync::atomic::Ordering::Relaxed);
        prof.scan_prefilter_rejected.fetch_add(prefiltered, std::sync::atomic::Ordering::Relaxed);
        prof.scan_decoded_rows.fetch_add(decoded, std::sync::atomic::Ordering::Relaxed);
        let skp = zm_counter.swap(0, std::sync::atomic::Ordering::Relaxed);
        if skp > 0 {
            prof.scan_blocks_skipped_zonemap
                .fetch_add(skp, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let groups = gmap.entries.into_iter().map(|(gv, sts)| (gv, sts.into_iter().map(AccState::into_wire).collect())).collect();
    Ok(PartialAggBatch { groups, rows_scanned: scanned })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn inv_v10a_numsum_wide_overflow_maps_to_signed_infinity() {
        let huge = format!("1{}", "0".repeat(400)); let neg_huge = format!("-1{}", "0".repeat(400));
        let pos = NumSum::Wide(huge).merge(NumSum::F64(1.0)); assert_eq!(pos, NumSum::F64(f64::INFINITY));
        let neg = NumSum::Wide(neg_huge).merge(NumSum::F64(1.0)); assert_eq!(neg, NumSum::F64(f64::NEG_INFINITY));
    }

    #[test]
    fn partial_agg_bit_and_or_xor_merge_and_empty() {
        let op_and = PartialAggOp::BitAnd { expr_sql: "v".into() };
        let op_or = PartialAggOp::BitOr { expr_sql: "v".into() };
        let op_xor = PartialAggOp::BitXor { expr_sql: "v".into() };

        // Empty states match MySQL identities
        assert_eq!(PartialAggState::empty_for(&op_and).finalize(&op_and), D::UInt64(u64::MAX));
        assert_eq!(PartialAggState::empty_for(&op_or).finalize(&op_or), D::UInt64(0));
        assert_eq!(PartialAggState::empty_for(&op_xor).finalize(&op_xor), D::UInt64(0));

        // Two shards feeding values + NULLs, then merging
        let mut a1 = PartialAggState::empty_for(&op_and);
        let mut a2 = PartialAggState::empty_for(&op_and);
        a1.feed_datum(&D::Int64(0b1110)).unwrap();
        a1.feed_datum(&D::Null).unwrap();
        a2.feed_datum(&D::Int64(0b1011)).unwrap();
        a1.merge_from(a2);
        assert_eq!(a1.finalize(&op_and), D::UInt64(0b1010));

        let mut o1 = PartialAggState::empty_for(&op_or);
        let mut o2 = PartialAggState::empty_for(&op_or);
        o1.feed_datum(&D::Int64(0b0101)).unwrap();
        o2.feed_datum(&D::Int64(0b1010)).unwrap();
        o2.feed_datum(&D::Null).unwrap();
        o1.merge_from(o2);
        assert_eq!(o1.finalize(&op_or), D::UInt64(0b1111));

        let mut x1 = PartialAggState::empty_for(&op_xor);
        let mut x2 = PartialAggState::empty_for(&op_xor);
        x1.feed_datum(&D::Int64(0b1100)).unwrap();
        x1.feed_datum(&D::Int64(0b1010)).unwrap();
        x2.feed_datum(&D::Int64(0b0011)).unwrap();
        x1.merge_from(x2);
        assert_eq!(x1.finalize(&op_xor), D::UInt64(0b1100 ^ 0b1010 ^ 0b0011));

        // End-to-end PartialAggMerger across 2 batches
        let plan = PartialAggPlan {
            database: "default".into(),
            table: "t".into(),
            table_alias: None,
            where_sql: None,
            group_by_sql: vec![],
            group_out_names: vec![],
            projection_order: vec![
                (false, 0, "ba".into()),
                (false, 1, "bo".into()),
                (false, 2, "bx".into()),
            ],
            agg_items: vec![
                PartialAggItem { out_name: "ba".into(), op: op_and },
                PartialAggItem { out_name: "bo".into(), op: op_or },
                PartialAggItem { out_name: "bx".into(), op: op_xor },
            ],
            having_sql: None,
            order_by: vec![],
            nulls_first: vec![],
            limit: None,
            offset: 0,
        };
        let b1 = PartialAggBatch {
            groups: vec![(vec![], vec![PartialAggState::BitAnd(0b1110), PartialAggState::BitOr(0b0011), PartialAggState::BitXor(0b1010)])],
            rows_scanned: 2,
        };
        let b2 = PartialAggBatch {
            groups: vec![(vec![], vec![PartialAggState::BitAnd(0b1011), PartialAggState::BitOr(0b1100), PartialAggState::BitXor(0b1100)])],
            rows_scanned: 2,
        };
        let merged = merge_partial_agg_batches(&plan, vec![b1, b2], 1).unwrap();
        assert_eq!(merged.rows, vec![vec![D::UInt64(0b1010), D::UInt64(0b1111), D::UInt64(0b0110)]]);
    }

    #[tokio::test]
    async fn parallel_morsels_preserve_session_scope_div_inc_warnings_and_strict_dml() {
        use simpledb_catalog::{ColumnDef, TableSchema};
        use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
        use simpledb_storage::{MutationKind, PercolatorMutation, PrimaryStorage};
        use std::time::Duration;

        let scfg = StorageConfig {
            object_store: ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            sst_block_size_bytes: 8 << 10,
            ..Default::default()
        };
        let storage = PrimaryStorage::open(scfg).await.unwrap();
        let eng: Arc<dyn StorageEngine> = storage.clone();
        let perc = PercolatorStorage::new(eng.clone());
        let tid = 1u64;
        let mk_col = |id: u16, name: &str, dt: Dt, coll: C| ColumnDef {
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
            default_collation: C::MysqlGeneralCi,
            table_id: 42,
            db_id: 1,
            name: "p_div".into(),
            columns: vec![
                mk_col(1, "id", Dt::BigInt, C::Utf8mb4Bin),
                mk_col(2, "k", Dt::Varchar(Some(32)), C::MysqlGeneralCi),
                mk_col(3, "a", Dt::BigInt, C::Utf8mb4Bin),
                mk_col(4, "b", Dt::BigInt, C::Utf8mb4Bin),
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

        // Write 17_000 rows (> PARALLEL_THRESHOLD = 16_384) and flush to PAX v2 SST so
        // `execute_partial_agg_precompiled` genuinely fans out across `tokio::spawn` morsel workers!
        let total_rows = 17_000i64;
        let mut muts = Vec::with_capacity(total_rows as usize);
        for id in 1..=total_rows {
            let (k, a, b) = if id == 1 {
                // Non-ASCII CI key in first morsel forces `VecAggWorker::flush_fallback` inside a spawned worker!
                ("café".to_owned(), 1i64, 3i64)
            } else if id == total_rows - 1 {
                // Zero divisor right before `g_ov` triggers warning 1365 (or DivisionByZero in strict DML)!
                ("g0".to_owned(), 10i64, 0i64)
            } else if id == total_rows {
                // Large dividend in last morsel triggers `u128` overflow replay under high `div_precision_increment`!
                ("g_ov".to_owned(), 9_000_000_000_000_000_000i64, 3i64)
            } else {
                ("g0".to_owned(), 1i64, 3i64)
            };
            let pk_suf = cd::encode_pk_suffix(&[D::Int64(id)]);
            let lk = cd::encode_mvcc_row_logical_key(&pk_suf);
            let raw = cd::encode_row_inline_datums(&[D::Int64(id), D::String(k), D::Int64(a), D::Int64(b)]);
            muts.push(PercolatorMutation { logical_key: lk, kind: MutationKind::Put(raw) });
        }
        let cts = perc.commit_1pc(tid, schema.table_id, 100, muts).await.unwrap();
        storage.flush_memtable().await.unwrap();

        let plan = PartialAggPlan {
            database: "default".into(),
            table: "p_div".into(),
            table_alias: None,
            where_sql: None,
            group_by_sql: vec!["k".into()],
            group_out_names: vec!["k".into()],
            projection_order: vec![(true, 0, "k".into()), (false, 0, "mn".into()), (false, 1, "c".into())],
            agg_items: vec![
                PartialAggItem { out_name: "mn".into(), op: Op::Min { expr_sql: "a / b".into() } },
                PartialAggItem { out_name: "c".into(), op: Op::CountStar },
            ],
            having_sql: None,
            order_by: vec![(0, false)],
            nulls_first: vec![],
            limit: None,
            offset: 0,
        };

        let sessions = Arc::new(crate::session::Sessions::new(
            Arc::default(),
            crate::qos::TenantMemRegistry::new(),
        ));
        let tenant = simpledb_common::TenantContext::default_tenant();
        let sid = sessions.open(&tenant).unwrap();

        // 1. Custom div_precision_increment = 2: BOTH vectorized worker & `flush_fallback` ("café")
        //    must honor scale = 2 (0.33, NOT default 0.3333) and emit warning 1365!
        sessions
            .run(&tenant, sid, Duration::from_secs(10), async {
                crate::session::set_div_precision_increment(2)?;
                crate::session::clear_warnings();
                let batch = execute_partial_agg_on_cell(&eng, &schema, tid, &plan, cts + 1).await?;
                let out = merge_for_schema(&plan, vec![batch], cts + 1, Some(&schema))?;
                let cafe = out.rows.iter().find(|r| r[0] == D::String("café".into())).expect("café group");
                assert_eq!(cafe[1].to_string_lossy().as_deref(), Some("0.33"), "fallback worker must inherit div_precision_increment=2");
                assert_eq!(cafe[2], D::Int64(1));
                let g0 = out.rows.iter().find(|r| r[0] == D::String("g0".into())).expect("g0 group");
                assert_eq!(g0[1].to_string_lossy().as_deref(), Some("0.33"));
                assert_eq!(g0[2], D::Int64(total_rows - 2));
                let warns = crate::session::get_warnings();
                assert_eq!(warns.len(), 1, "parallel morsels must deliver exact div-by-zero warning: {warns:?}");
                assert_eq!(warns[0].code, 1365);

                // 2. div_precision_increment = 29 (forces `vec_prog == None` -> parallel scalar morsels):
                //    must honor scale = 29 (NOT default 4) and deliver warning 1365!
                crate::session::set_div_precision_increment(29)?;
                crate::session::clear_warnings();
                let batch29 = execute_partial_agg_on_cell(&eng, &schema, tid, &plan, cts + 1).await?;
                let out29 = merge_for_schema(&plan, vec![batch29], cts + 1, Some(&schema))?;
                let cafe29 = out29.rows.iter().find(|r| r[0] == D::String("café".into())).unwrap();
                assert_eq!(
                    cafe29[1].to_string_lossy().as_deref(),
                    Some("0.33333333333333333333333333333"),
                    "parallel scalar morsels must inherit div_precision_increment=29"
                );
                let warns29 = crate::session::get_warnings();
                assert_eq!(warns29.len(), 1);
                assert_eq!(warns29[0].code, 1365);

                // 3. div_precision_increment = 22 (forces vectorized -> u128 overflow replay on g_ov):
                //    replayed morsels must inherit scale = 22 (NOT default 4) and emit warning 1365 ONCE!
                crate::session::set_div_precision_increment(22)?;
                crate::session::clear_warnings();
                let batch22 = execute_partial_agg_on_cell(&eng, &schema, tid, &plan, cts + 1).await?;
                let out22 = merge_for_schema(&plan, vec![batch22], cts + 1, Some(&schema))?;
                let g0_22 = out22.rows.iter().find(|r| r[0] == D::String("g0".into())).unwrap();
                assert_eq!(
                    g0_22[1].to_string_lossy().as_deref(),
                    Some("0.3333333333333333333333"),
                    "overflow-replayed parallel morsels must inherit div_precision_increment=22"
                );
                assert_eq!(crate::session::get_warnings().len(), 1);

                // 4. Strict DML `ERROR_FOR_DIVISION_BY_ZERO` inside parallel morsels (both vectorized & scalar fallback)!
                crate::session::set_mode("STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO")?;
                crate::session::set_div_precision_increment(2)?;
                let err_vec = crate::session::scope_dml_write(true, execute_partial_agg_on_cell(&eng, &schema, tid, &plan, cts + 1)).await;
                assert!(matches!(err_vec, Err(DbError::DivisionByZero)), "parallel vec strict DML must error: {err_vec:?}");
                crate::session::set_div_precision_increment(29)?;
                let err_sc = crate::session::scope_dml_write(true, execute_partial_agg_on_cell(&eng, &schema, tid, &plan, cts + 1)).await;
                assert!(matches!(err_sc, Err(DbError::DivisionByZero)), "parallel scalar fallback strict DML must error: {err_sc:?}");
                Ok(())
            })
            .await
            .unwrap();
        storage.graceful_shutdown().await.unwrap();
    }
}
