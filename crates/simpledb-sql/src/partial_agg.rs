//! Two-Stage Distributed Partial/Final Aggregation Engine (P2).
use self::{NumSum as Ns, PartialAggOp as Op, PartialAggState as St};
use crate::dist_cell::{CellBudget, MAX_DIST_CELL_ROWS, MAX_DIST_DISTINCT, decode_row_inline, sort_and_slice_collated_nf};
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
            if matches!(d, D::Bytes(_) | D::Jsonb(_)) && c.normalizes_keys() { needs_exact = true; }
            match d { D::Bytes(_) => self.col_flags[i] |= 1, D::Enum(..) | D::Jsonb(_) => self.col_flags[i] |= 2, _ => {} }
            if self.col_flags[i] == 3 { needs_exact = true; }
        }
        if !self.exact && needs_exact { self.exact = true; self.fast.clear(); }
        let idx = if self.exact {
            self.entries.iter().position(|(eg, _)| {
                eg.len() == gv.len() && eg.iter().zip(gv).enumerate().all(|(i, (a, b))| {
                    let c = gcols.get(i).copied().unwrap_or(C::Utf8mb4Bin);
                    ex::cmp_datum_collation(a, b, c) == Equal
                })
            })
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
}
impl PartialAggOp {
    fns! {
        pub(crate) fn parts(&self) -> Option<(&'static str, &str, bool)> => match self {
            Self::CountStar => None, Self::CountExpr { expr_sql, distinct } => Some(("COUNT", expr_sql, *distinct)),
            Self::Sum { expr_sql, distinct } => Some(("SUM", expr_sql, *distinct)),
            Self::Avg { expr_sql, distinct } => Some(("AVG", expr_sql, *distinct)), Self::Min { expr_sql } => Some(("MIN", expr_sql, false)),
            Self::Max { expr_sql } => Some(("MAX", expr_sql, false)),
            Self::GroupConcat { expr_sql, distinct, .. } => Some(("GROUP_CONCAT", expr_sql, *distinct)),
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
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PartialAggState {
    Count(u64), SumAvg { sum: Option<NumSum>, count: u64 }, Ext { val: Option<D>, is_max: bool }, Distinct(Vec<D>),
    Concat(Vec<String>),
}
impl PartialAggState {
    fns! {
        pub fn empty_for(op: &Op) -> Self => match op {
            Op::GroupConcat { .. } => Self::Concat(Vec::new()),
            _ => match op.parts() {
                None | Some(("COUNT", _, false)) => Self::Count(0), Some((_, _, true)) => Self::Distinct(Vec::new()),
                Some(("SUM" | "AVG", _, false)) => Self::SumAvg { sum: None, count: 0 }, Some((n, _, _)) => Self::Ext { val: None, is_max: n == "MAX" },
            },
        };
        pub(crate) fn approx_bytes(&self) -> u64 => match self {
            Self::Count(_) | Self::SumAvg { sum: None | Some(Ns::Int(_) | Ns::Dec(_) | Ns::F64(_)), .. } => 48,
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
            (Self::Concat(a), Self::Concat(b)) => a.extend(b), _ => {}
        };
        pub fn finalize(self, op: &Op) -> D => self.finalize_collated(op, C::Utf8mb4Bin);
        pub fn finalize_collated(self, op: &Op, coll: C) -> D => self.finalize_collated_inner(op, coll, false);
        pub(crate) fn finalize_collated_inner(self, op: &Op, coll: C, sum_int_as_decimal: bool) -> D => match (self, op) {
            (Self::Count(c), _) => D::Int64(c as i64), (Self::Ext { val, .. }, _) => val.unwrap_or(D::Null),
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
                    let mut seen = HashSet::with_capacity(vs.len());
                    vs.retain(|s| seen.insert(s.clone()));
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
                go!(ret v.is_null() => Ok(())); match v { D::Bytes(_) => *flags |= 1, D::Enum(..) | D::Jsonb(_) => *flags |= 2, _ => {} }
                if (*flags & 4) == 0 && ((*flags & 3) == 3 || (coll.normalizes_keys() && matches!(v, D::Bytes(_) | D::Jsonb(_))))
                { *flags |= 4; seen.clear(); }
                let is_new = if (*flags & 4) != 0 { !vs.iter().any(|o| ex::cmp_datum_collation(o, v, coll) == Equal) } else { seen.insert(EqKey::from_datum(v, coll)) };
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
                let mut seen: HashSet<&str> = HashSet::with_capacity(vs.len());
                let mut count = 0usize;
                for s in vs {
                    if seen.insert(s.as_str()) {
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
        let exact = (c.normalizes_keys() && vs.iter().any(|v| matches!(v, D::Bytes(_) | D::Jsonb(_))))
            || (vs.iter().any(|v| matches!(v, D::Bytes(_))) && vs.iter().any(|v| matches!(v, D::Enum(..) | D::Jsonb(_))));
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
            cols.push(ColumnMeta { name: n.clone(), data_type: "ANY".into() });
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
            let morsels = if workers > 1 {
                let target_morsels = (workers * 8).min(64);
                perc.split_row_ranges(tid, schema.table_id, &sk, &ek, target_morsels).await?
            } else {
                vec![(sk.clone(), ek.clone())]
            };

            if morsels.len() > 1 {
                perc.check_range_read_locks(tid, schema.table_id, &sk, &ek, read_ts)?;
                let n_workers = workers.min(morsels.len());
                if let Some(prof) = budget.profile() {
                    prof.scan_parallel_workers
                        .fetch_add(n_workers as u64, std::sync::atomic::Ordering::Relaxed);
                }
                struct CancelPartialWorkers(Vec<tokio::task::AbortHandle>);
                impl Drop for CancelPartialWorkers {
                    fn drop(&mut self) {
                        for h in &self.0 { h.abort(); }
                    }
                }
                struct ReleaseBudgetOnDrop(Option<CellBudget>);
                impl Drop for ReleaseBudgetOnDrop {
                    fn drop(&mut self) {
                        if let Some(wb) = self.0.take() { wb.release_partition(); }
                    }
                }
                let morsels = Arc::new(morsels);
                let cursor = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let mut handles = Vec::with_capacity(n_workers);
                let mut cancel = CancelPartialWorkers(Vec::with_capacity(n_workers));
                for _ in 0..n_workers {
                    let eng = engine.clone();
                    let sch = schema.clone();
                    let pl = plan.clone();
                    let vp = vec_prog.clone();
                    let ms = morsels.clone();
                    let cur = cursor.clone();
                    let wb = budget.fork_worker(n_workers);
                    let h = tokio::spawn(async move {
                        let mut guard = ReleaseBudgetOnDrop(Some(wb));
                        let batch = exec_partial_agg_morsels(
                            &eng, &sch, tid, &pl, read_ts, &ms, &cur, vp.as_deref(), guard.0.as_mut().unwrap(),
                        )
                        .await?;
                        Ok::<_, DbError>((batch, guard.0.take().unwrap()))
                    });
                    cancel.0.push(h.abort_handle());
                    handles.push(h);
                }
                let mut worker_batches = Vec::with_capacity(n_workers);
                let mut first_err: Option<DbError> = None;
                for h in handles {
                    match h.await {
                        Ok(Ok(item)) => {
                            if first_err.is_some() {
                                item.1.release_partition();
                            } else {
                                worker_batches.push(item);
                            }
                        }
                        Ok(Err(e)) => {
                            if first_err.is_none() {
                                first_err = Some(e);
                                for ah in &cancel.0 { ah.abort(); }
                            }
                        }
                        Err(e) => {
                            if first_err.is_none() {
                                first_err = Some(DbError::Internal(format!("parallel partial_agg worker panicked: {e}")));
                                for ah in &cancel.0 { ah.abort(); }
                            }
                        }
                    }
                }
                if let Some(e) = first_err {
                    for (_, wb) in worker_batches { wb.release_partition(); }
                    return Err(e);
                }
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
    let zps = crate::vec_batch::raw_preds_to_zone_preds(&prog.raw_preds.preds);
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
            Err(DbError::DataOutOfRange(_)) => { overflowed = true; break; }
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
            Err(DbError::DataOutOfRange(_)) => {}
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
    let (mut gmap, mut scanned, mut prefiltered, mut decoded) = (GroupTable::new(), 0u64, 0u64, 0u64);
    let (mut row_buf, mut blob_buf, mut gv_buf, mut gk_buf) = (
        Vec::with_capacity(schema.columns.len()),
        Vec::new(),
        Vec::with_capacity(gb_steps.len()),
        Vec::with_capacity(gb_steps.len()),
    );
    let mut pax_sel: Vec<u32> = Vec::with_capacity(256);
    let mut pax_fb: Vec<u32> = Vec::new();
    let mut pax_scratch: Vec<u8> = Vec::with_capacity(256);
    let mut pending_blobs: Vec<PendingAggBlob> = Vec::new();
    let feed_decoded = |rb: &[D],
                        skip_where: bool,
                        gmap: &mut GroupTable,
                        gv_buf: &mut Vec<D>,
                        gk_buf: &mut Vec<crate::expr::EqKey>,
                        budget: &mut CellBudget|
     -> DbResult<()> {
        let ok = if skip_where {
            true
        } else {
            cw.as_ref().map_or_else(
                || we.as_deref().map_or(Ok(true), |w| ex::eval_predicate(w, rb, &scope)),
                |cp| cp.eval(rb),
            )?
        };
        if !ok {
            return Ok(());
        }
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
        Ok(())
    };
    let process_raw = |raw: &[u8],
                           scanned: &mut u64,
                           prefiltered: &mut u64,
                           decoded: &mut u64,
                           gmap: &mut GroupTable,
                           row_buf: &mut Vec<D>,
                           blob_buf: &mut Vec<(usize, cd::BlobRef)>,
                           pending_blobs: &mut Vec<PendingAggBlob>,
                           gv_buf: &mut Vec<D>,
                           gk_buf: &mut Vec<crate::expr::EqKey>,
                           budget: &mut CellBudget|
     -> DbResult<()> {
        *scanned += 1;
        budget.tick(*scanned as usize)?;
        if !has_virt && !raw_preds.is_empty() && !cd::eval_raw_row_preds(raw, &raw_preds.preds, raw_preds.max_col)? {
            *prefiltered += 1;
            return Ok(());
        }
        *decoded += 1;
        blob_buf.clear();
        if has_virt {
            let raw_b = Bytes::copy_from_slice(raw);
            *row_buf = decode_row_inline(schema, &raw_b)?;
        } else {
            cd::decode_row_into_slice(raw, schema.columns.len(), needed_mask.as_deref(), row_buf, blob_buf)?;
            row_buf.truncate(schema.columns.len());
            if !blob_buf.is_empty() {
                budget.charge_mem(approx_row_bytes(row_buf) + 64)?;
                pending_blobs.push((row_buf.clone(), std::mem::take(blob_buf)));
                return Ok(());
            }
        }
        feed_decoded(row_buf, false, gmap, gv_buf, gk_buf, budget)
    };
    // Wave 5B.4: Wire direct PAX columnar prefilter + projected-column decoding into generic `PartialAgg`!
    perc.mvcc_visit_pax_or_raw_opts(tid, schema.table_id, sk, ek, read_ts, check_locks, &scan_opts, |item| {
        match item {
            simpledb_storage::PaxOrRaw::Raw(raw) => {
                process_raw(
                    raw,
                    &mut scanned,
                    &mut prefiltered,
                    &mut decoded,
                    &mut gmap,
                    &mut row_buf,
                    &mut blob_buf,
                    &mut pending_blobs,
                    &mut gv_buf,
                    &mut gk_buf,
                    budget,
                )?;
            }
            simpledb_storage::PaxOrRaw::Pax(pax, vis_rows) => {
                if has_virt || pax.col_count() < schema.columns.len() {
                    for &ri in vis_rows {
                        pax.reconstruct_raw_row_into(ri as usize, &mut pax_scratch)?;
                        process_raw(
                            &pax_scratch,
                            &mut scanned,
                            &mut prefiltered,
                            &mut decoded,
                            &mut gmap,
                            &mut row_buf,
                            &mut blob_buf,
                            &mut pending_blobs,
                            &mut gv_buf,
                            &mut gk_buf,
                            budget,
                        )?;
                    }
                    return Ok(true);
                }
                scanned += vis_rows.len() as u64;
                budget.tick(scanned as usize)?;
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
                    prefiltered += rej as u64;
                }
                for &r in &pax_sel {
                    let ri = r as usize;
                    decoded += 1;
                    row_buf.resize(schema.columns.len(), D::Null);
                    let mut direct_ok = true;
                    for ci in 0..schema.columns.len() {
                        if needed_mask.as_deref().is_some_and(|m| !m[ci]) {
                            continue;
                        }
                        if let Some(d) = crate::cell_task::CompiledCellScan::decode_pax_cell(pax, ci, ri) {
                            row_buf[ci] = d;
                        } else {
                            direct_ok = false;
                            break;
                        }
                    }
                    if !direct_ok {
                        pax.reconstruct_raw_row_into(ri, &mut pax_scratch)?;
                        blob_buf.clear();
                        cd::decode_row_into_slice(&pax_scratch, schema.columns.len(), needed_mask.as_deref(), &mut row_buf, &mut blob_buf)?;
                        row_buf.truncate(schema.columns.len());
                        if !blob_buf.is_empty() {
                            budget.charge_mem(approx_row_bytes(&row_buf) + 64)?;
                            pending_blobs.push((row_buf.clone(), std::mem::take(&mut blob_buf)));
                            continue;
                        }
                    }
                    feed_decoded(&row_buf, raw_preds.fully_covered, &mut gmap, &mut gv_buf, &mut gk_buf, budget)?;
                }
                for &r in &pax_fb {
                    pax.reconstruct_raw_row_into(r as usize, &mut pax_scratch)?;
                    // Already counted in `scanned` above; adjust counter to avoid double-counting.
                    scanned -= 1;
                    process_raw(
                        &pax_scratch,
                        &mut scanned,
                        &mut prefiltered,
                        &mut decoded,
                        &mut gmap,
                        &mut row_buf,
                        &mut blob_buf,
                        &mut pending_blobs,
                        &mut gv_buf,
                        &mut gk_buf,
                        budget,
                    )?;
                }
            }
        }
        Ok(true)
    })
    .await?;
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
        feed_decoded(&rb, false, &mut gmap, &mut gv_buf, &mut gk_buf, budget)?;
    }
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
}
