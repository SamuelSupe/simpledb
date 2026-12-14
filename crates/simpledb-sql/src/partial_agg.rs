//! Two-Stage Distributed Partial/Final Aggregation Engine (P2).

use crate::dist_cell::sort_and_slice_by_indices;
use crate::executor::ExecutionOutput;
use crate::expr::{CompiledPred, EqKey, RowScope, cmp_datum_collation, eval_expr, eval_predicate};
use crate::row_io::{parse_single_expr, table_scope};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use simpledb_catalog::TableSchema;
use simpledb_common::codec::{
    MVCC_SUBTAG_ROW, StoredCell, decode_row_cells_bytes, encode_mvcc_write_subtag_prefix,
    extract_int_cols_from_row, prefix_end,
};
use simpledb_common::{Collation, ColumnMeta, Datum, DbError, DbResult, Lsn, Row, TenantId};
use simpledb_storage::{PercolatorStorage, StorageEngine};
use std::cmp::Ordering as CmpOrd;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartialAggOp {
    CountStar,
    CountExpr { expr_sql: String, distinct: bool },
    Sum { expr_sql: String, distinct: bool },
    Avg { expr_sql: String, distinct: bool },
    Min { expr_sql: String },
    Max { expr_sql: String },
}
impl PartialAggOp {
    pub fn canonical_sql(&self) -> String {
        let f = |n, e, d| {
            if d {
                format!("{n}(DISTINCT {e})")
            } else {
                format!("{n}({e})")
            }
        };
        match self {
            Self::CountStar => "COUNT(*)".into(),
            Self::CountExpr { expr_sql, distinct } => f("COUNT", expr_sql, *distinct),
            Self::Sum { expr_sql, distinct } => f("SUM", expr_sql, *distinct),
            Self::Avg { expr_sql, distinct } => f("AVG", expr_sql, *distinct),
            Self::Min { expr_sql } => format!("MIN({expr_sql})"),
            Self::Max { expr_sql } => format!("MAX({expr_sql})"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartialAggItem {
    pub out_name: String,
    pub op: PartialAggOp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartialAggPlan {
    pub database: String,
    pub table: String,
    pub where_sql: Option<String>,
    pub group_by_sql: Vec<String>,
    pub group_out_names: Vec<String>,
    pub projection_order: Vec<(bool, usize, String)>,
    pub agg_items: Vec<PartialAggItem>,
    pub having_sql: Option<String>,
    pub order_by: Vec<(usize, bool)>,
    pub limit: Option<usize>,
    pub offset: usize,
}

/// BUG-V20-13a: Total commutative monoid over `(Int, Dec, F64)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum NumSum {
    Int(i128),
    Dec(String),
    F64(f64),
}
impl NumSum {
    fn from_datum(v: &Datum) -> Self {
        match v {
            Datum::Int64(n) => Self::Int(*n as i128),
            Datum::UInt64(n) => Self::Int(*n as i128),
            Datum::Bool(b) => Self::Int(i128::from(*b)),
            Datum::Float64(f) => Self::F64(*f),
            _ => Self::Dec(v.as_decimal().unwrap_or(Decimal::ZERO).to_string()),
        }
    }
    fn as_f64(&self) -> f64 {
        match self {
            Self::Int(n) => *n as f64,
            Self::F64(f) => *f,
            Self::Dec(s) => s
                .parse::<Decimal>()
                .ok()
                .and_then(|d| d.to_f64())
                .unwrap_or(0.0),
        }
    }
    fn as_dec(&self) -> Decimal {
        match self {
            Self::Int(n) => Decimal::from(*n),
            Self::Dec(s) => s.parse().unwrap_or(Decimal::ZERO),
            Self::F64(f) => Decimal::try_from(*f).unwrap_or(Decimal::ZERO),
        }
    }
    fn merge(self, o: Self) -> Self {
        match (self, o) {
            (Self::Int(a), Self::Int(b)) => a
                .checked_add(b)
                .map(Self::Int)
                .unwrap_or_else(|| Self::F64(a as f64 + b as f64)),
            (Self::F64(a), b) => Self::F64(a + b.as_f64()),
            (a, Self::F64(b)) => Self::F64(a.as_f64() + b),
            (a, b) => a
                .as_dec()
                .checked_add(b.as_dec())
                .map(|d| Self::Dec(d.to_string()))
                .unwrap_or_else(|| Self::F64(a.as_f64() + b.as_f64())),
        }
    }
}
fn add_sum(dst: &mut Option<NumSum>, src: Option<NumSum>) {
    if let Some(b) = src {
        *dst = Some(match dst.take() {
            Some(a) => a.merge(b),
            None => b,
        });
    }
}
fn keep_ext(dst: &mut Option<Datum>, cand: Datum, want: CmpOrd) {
    if dst
        .as_ref()
        .is_none_or(|x| cmp_datum_collation(&cand, x, Collation::Utf8mb4Bin) == want)
    {
        *dst = Some(cand);
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PartialAggState {
    Count(u64),
    SumAvg { sum: Option<NumSum>, count: u64 },
    Ext { val: Option<Datum>, is_max: bool },
    Distinct(Vec<Datum>),
}
impl PartialAggState {
    pub fn empty_for(op: &PartialAggOp) -> Self {
        match op {
            PartialAggOp::CountStar
            | PartialAggOp::CountExpr {
                distinct: false, ..
            } => Self::Count(0),
            PartialAggOp::CountExpr { distinct: true, .. }
            | PartialAggOp::Sum { distinct: true, .. }
            | PartialAggOp::Avg { distinct: true, .. } => Self::Distinct(Vec::new()),
            PartialAggOp::Sum { .. } | PartialAggOp::Avg { .. } => Self::SumAvg {
                sum: None,
                count: 0,
            },
            PartialAggOp::Min { .. } => Self::Ext {
                val: None,
                is_max: false,
            },
            PartialAggOp::Max { .. } => Self::Ext {
                val: None,
                is_max: true,
            },
        }
    }
    pub fn feed_datum(&mut self, v: &Datum) -> DbResult<()> {
        if v.is_null() {
            return Ok(());
        }
        match self {
            Self::Count(c) => *c += 1,
            Self::Distinct(vs) => vs.push(v.clone()),
            Self::SumAvg { sum, count } => {
                add_sum(sum, Some(NumSum::from_datum(v)));
                *count += 1;
            }
            Self::Ext { val, is_max } => keep_ext(
                val,
                v.clone(),
                if *is_max {
                    CmpOrd::Greater
                } else {
                    CmpOrd::Less
                },
            ),
        }
        Ok(())
    }
    pub fn merge_from(&mut self, other: Self) {
        match (self, other) {
            (Self::Count(a), Self::Count(b)) => *a = a.saturating_add(b),
            (Self::SumAvg { sum: sa, count: ca }, Self::SumAvg { sum: sb, count: cb }) => {
                add_sum(sa, sb);
                *ca = ca.saturating_add(cb);
            }
            (
                Self::Ext { val: a, is_max: ma },
                Self::Ext {
                    val: Some(b),
                    is_max: mb,
                },
            ) if *ma == mb => keep_ext(a, b, if *ma { CmpOrd::Greater } else { CmpOrd::Less }),
            (Self::Distinct(a), Self::Distinct(b)) => a.extend(b),
            _ => {}
        }
    }
    pub fn finalize(self, op: &PartialAggOp) -> Datum {
        match (self, op) {
            (Self::Count(c), _) => Datum::Int64(c as i64),
            (Self::SumAvg { sum: Some(s), .. }, PartialAggOp::Sum { .. }) => match s {
                NumSum::Int(n) => i64::try_from(n)
                    .map(Datum::Int64)
                    .or_else(|_| Decimal::try_from(n).map(Datum::Decimal))
                    .unwrap_or(Datum::Float64(n as f64)),
                NumSum::Dec(d) => d.parse().map(Datum::Decimal).unwrap_or(Datum::Null),
                NumSum::F64(f) => Datum::Float64(f),
            },
            (
                Self::SumAvg {
                    sum: Some(NumSum::F64(s)),
                    count,
                },
                PartialAggOp::Avg { .. },
            ) if count > 0 => Datum::Float64(s / count as f64),
            (
                Self::SumAvg {
                    sum: Some(ns),
                    count,
                },
                PartialAggOp::Avg { .. },
            ) if count > 0 => Datum::Decimal((ns.as_dec() / Decimal::from(count)).round_dp(4)),
            (Self::Ext { val, .. }, _) => val.unwrap_or(Datum::Null),
            (Self::Distinct(vs), PartialAggOp::CountExpr { .. }) => Datum::Int64(
                vs.into_iter()
                    .filter(|d| !d.is_null())
                    .map(|d| EqKey::from_datum(&d, Collation::Utf8mb4Bin))
                    .collect::<HashSet<_>>()
                    .len() as i64,
            ),
            (Self::Distinct(vs), PartialAggOp::Sum { .. } | PartialAggOp::Avg { .. }) => {
                let (mut seen, mut acc) = (
                    HashSet::new(),
                    Self::SumAvg {
                        sum: None,
                        count: 0,
                    },
                );
                for v in vs {
                    if !v.is_null() && seen.insert(EqKey::from_datum(&v, Collation::Utf8mb4Bin)) {
                        let _ = acc.feed_datum(&v);
                    }
                }
                acc.finalize(op)
            }
            _ => Datum::Null,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PartialAggBatch {
    pub groups: Vec<(Vec<Datum>, Vec<PartialAggState>)>,
    pub rows_scanned: u64,
}

#[derive(Clone)]
struct FastIntAcc {
    count: u64,
    sum: i128,
    min: i64,
    max: i64,
    has: bool,
}
impl Default for FastIntAcc {
    fn default() -> Self {
        Self {
            count: 0,
            sum: 0,
            min: i64::MAX,
            max: i64::MIN,
            has: false,
        }
    }
}

fn plan_fast_int(
    schema: &TableSchema,
    plan: &PartialAggPlan,
) -> Option<(Option<usize>, Vec<(usize, u8)>, Vec<usize>, usize)> {
    if plan.where_sql.is_some() || plan.group_by_sql.len() > 1 {
        return None;
    }
    let mut cols = Vec::new();
    let mut add = |name: &str| {
        let ci = schema.column_index(name.trim().trim_matches('`'))?;
        if !matches!(
            schema.columns[ci].data_type,
            simpledb_common::DataType::Int | simpledb_common::DataType::BigInt
        ) || schema.columns[ci].generated.is_some()
        {
            return None;
        }
        Some(cols.iter().position(|&x| x == ci).unwrap_or_else(|| {
            cols.push(ci);
            cols.len() - 1
        }))
    };
    let gb = if plan.group_by_sql.len() == 1 {
        Some(add(&plan.group_by_sql[0])?)
    } else {
        None
    };
    let ops: Vec<(usize, u8)> = plan
        .agg_items
        .iter()
        .map(|it| match &it.op {
            PartialAggOp::CountStar => Some((0, 0)),
            PartialAggOp::CountExpr {
                expr_sql,
                distinct: false,
            } => Some((add(expr_sql)?, 1)),
            PartialAggOp::Sum {
                expr_sql,
                distinct: false,
            }
            | PartialAggOp::Avg {
                expr_sql,
                distinct: false,
            } => Some((add(expr_sql)?, 2)),
            PartialAggOp::Min { expr_sql } => Some((add(expr_sql)?, 3)),
            PartialAggOp::Max { expr_sql } => Some((add(expr_sql)?, 4)),
            _ => None,
        })
        .collect::<Option<_>>()?;
    let max_t = cols.iter().copied().max().unwrap_or(0);
    Some((gb, ops, cols, max_t))
}

fn fast_to_states(ops: &[(usize, u8)], accs: &[FastIntAcc]) -> Vec<PartialAggState> {
    ops.iter()
        .zip(accs)
        .map(|(&(_, c), a)| match c {
            0 | 1 => PartialAggState::Count(a.count),
            2 => PartialAggState::SumAvg {
                sum: a.has.then_some(NumSum::Int(a.sum)),
                count: a.count,
            },
            3 => PartialAggState::Ext {
                val: a.has.then_some(Datum::Int64(a.min)),
                is_max: false,
            },
            _ => PartialAggState::Ext {
                val: a.has.then_some(Datum::Int64(a.max)),
                is_max: true,
            },
        })
        .collect()
}

pub async fn execute_partial_agg_on_cell(
    engine: &Arc<dyn StorageEngine>,
    schema: &TableSchema,
    tid: TenantId,
    plan: &PartialAggPlan,
    read_ts: u64,
) -> DbResult<PartialAggBatch> {
    let perc = PercolatorStorage::new(engine.clone());
    let sk = encode_mvcc_write_subtag_prefix(tid, schema.table_id, MVCC_SUBTAG_ROW);
    let ek = prefix_end(&sk).ok_or_else(|| DbError::Internal("prefix overflow".into()))?;
    if let Some((gb, ops, targets, max_t)) = plan_fast_int(schema, plan) {
        let (mut vals, mut scanned, mut fb) = (vec![None::<i64>; targets.len()], 0u64, false);
        let (mut single, mut by_k) = (
            vec![FastIntAcc::default(); ops.len()],
            HashMap::<Option<i64>, Vec<FastIntAcc>>::new(),
        );
        perc.mvcc_visit_puts(tid, schema.table_id, &sk, &ek, read_ts, |_lk, raw| {
            scanned += 1;
            if !targets.is_empty() && !extract_int_cols_from_row(raw, &targets, max_t, &mut vals)? {
                fb = true;
                return Ok(false);
            }
            let accs = match gb {
                None => &mut single,
                Some(gs) => by_k
                    .entry(vals[gs])
                    .or_insert_with(|| vec![FastIntAcc::default(); ops.len()]),
            };
            for (a, &(s, code)) in accs.iter_mut().zip(&ops) {
                if code == 0 {
                    a.count = a.count.saturating_add(1);
                } else if let Some(v) = vals[s] {
                    a.count = a.count.saturating_add(1);
                    a.sum = a.sum.saturating_add(v as i128);
                    if !a.has {
                        a.min = v;
                        a.max = v;
                        a.has = true;
                    } else {
                        a.min = a.min.min(v);
                        a.max = a.max.max(v);
                    }
                }
            }
            Ok(true)
        })
        .await?;
        if !fb {
            let groups = match gb {
                None => {
                    if scanned == 0 {
                        Vec::new()
                    } else {
                        vec![(Vec::new(), fast_to_states(&ops, &single))]
                    }
                }
                Some(_) => by_k
                    .into_iter()
                    .map(|(k, a)| {
                        (
                            vec![k.map_or(Datum::Null, Datum::Int64)],
                            fast_to_states(&ops, &a),
                        )
                    })
                    .collect(),
            };
            return Ok(PartialAggBatch {
                groups,
                rows_scanned: scanned,
            });
        }
    }
    let scope = table_scope(schema, None);
    let where_e = plan
        .where_sql
        .as_deref()
        .map(parse_single_expr)
        .transpose()?;
    let c_where = where_e
        .as_ref()
        .and_then(|e| CompiledPred::try_compile(e, &scope));
    let gb_es: Vec<_> = plan
        .group_by_sql
        .iter()
        .map(|s| parse_single_expr(s))
        .collect::<DbResult<_>>()?;
    let agg_es: Vec<_> = plan
        .agg_items
        .iter()
        .map(|it| match &it.op {
            PartialAggOp::CountStar => Ok(None),
            PartialAggOp::CountExpr { expr_sql, .. }
            | PartialAggOp::Sum { expr_sql, .. }
            | PartialAggOp::Avg { expr_sql, .. }
            | PartialAggOp::Min { expr_sql }
            | PartialAggOp::Max { expr_sql } => Ok(Some(parse_single_expr(expr_sql)?)),
        })
        .collect::<DbResult<_>>()?;
    let (mut gmap, mut scanned, ncols) = (
        HashMap::<Vec<EqKey>, (Vec<Datum>, Vec<PartialAggState>)>::new(),
        0u64,
        schema.columns.len(),
    );
    perc.mvcc_visit_puts(tid, schema.table_id, &sk, &ek, read_ts, |_lk, raw| {
        scanned += 1;
        let mut row: Row = decode_row_cells_bytes(raw)?
            .into_iter()
            .map(|c| match c {
                StoredCell::Inline(d) => d,
                _ => Datum::Null,
            })
            .collect();
        row.resize(ncols, Datum::Null);
        let ok = match (&c_where, &where_e) {
            (Some(cp), _) => cp.eval(&row)?,
            (None, Some(we)) => eval_predicate(we, &row, &scope)?,
            _ => true,
        };
        if !ok {
            return Ok(true);
        }
        let (mut gv, mut gk) = (
            Vec::with_capacity(gb_es.len()),
            Vec::with_capacity(gb_es.len()),
        );
        for ge in &gb_es {
            let v = eval_expr(ge, &row, &scope)?;
            gk.push(EqKey::from_datum(&v, Collation::Utf8mb4Bin));
            gv.push(v);
        }
        let e = gmap.entry(gk).or_insert_with(|| {
            (
                gv,
                plan.agg_items
                    .iter()
                    .map(|it| PartialAggState::empty_for(&it.op))
                    .collect(),
            )
        });
        for (i, it) in plan.agg_items.iter().enumerate() {
            if matches!(it.op, PartialAggOp::CountStar) {
                if let PartialAggState::Count(c) = &mut e.1[i] {
                    *c += 1;
                }
            } else if let Some(ref ae) = agg_es[i] {
                e.1[i].feed_datum(&eval_expr(ae, &row, &scope)?)?;
            }
        }
        Ok(true)
    })
    .await?;
    let groups = gmap
        .into_values()
        .map(|(gk, mut sts)| {
            for st in &mut sts {
                if let PartialAggState::Distinct(vs) = st {
                    let mut seen = HashSet::with_capacity(vs.len());
                    vs.retain(|v| seen.insert(EqKey::from_datum(v, Collation::Utf8mb4Bin)));
                }
            }
            (gk, sts)
        })
        .collect();
    Ok(PartialAggBatch {
        groups,
        rows_scanned: scanned,
    })
}

fn rewrite_having(e: &sqlparser::ast::Expr, reps: &[(String, String)]) -> sqlparser::ast::Expr {
    use sqlparser::ast::{Expr, Ident};
    match e {
        Expr::Function(_) => {
            let norm = e.to_string().to_ascii_lowercase().replace(' ', "");
            reps.iter().find(|(k, _)| k == &norm).map_or_else(
                || e.clone(),
                |(_, c)| Expr::Identifier(Ident::new(c.clone())),
            )
        }
        Expr::BinaryOp { left, op, right } => Expr::BinaryOp {
            left: Box::new(rewrite_having(left, reps)),
            op: op.clone(),
            right: Box::new(rewrite_having(right, reps)),
        },
        Expr::UnaryOp { op, expr } => Expr::UnaryOp {
            op: *op,
            expr: Box::new(rewrite_having(expr, reps)),
        },
        Expr::Nested(i) => Expr::Nested(Box::new(rewrite_having(i, reps))),
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => Expr::Between {
            expr: Box::new(rewrite_having(expr, reps)),
            negated: *negated,
            low: Box::new(rewrite_having(low, reps)),
            high: Box::new(rewrite_having(high, reps)),
        },
        Expr::IsNull(i) => Expr::IsNull(Box::new(rewrite_having(i, reps))),
        Expr::IsNotNull(i) => Expr::IsNotNull(Box::new(rewrite_having(i, reps))),
        o => o.clone(),
    }
}

pub fn merge_partial_agg_batches(
    plan: &PartialAggPlan,
    batches: Vec<PartialAggBatch>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let mut merged: HashMap<Vec<EqKey>, (Vec<Datum>, Vec<PartialAggState>)> = HashMap::new();
    for b in batches {
        for (gv, sts) in b.groups {
            let gk: Vec<_> = gv
                .iter()
                .map(|d| EqKey::from_datum(d, Collation::Utf8mb4Bin))
                .collect();
            match merged.get_mut(&gk) {
                Some((_, acc)) => {
                    for (d, s) in acc.iter_mut().zip(sts) {
                        d.merge_from(s);
                    }
                }
                None => {
                    merged.insert(gk, (gv, sts));
                }
            }
        }
    }
    if merged.is_empty() && plan.group_by_sql.is_empty() {
        merged.insert(
            Vec::new(),
            (
                Vec::new(),
                plan.agg_items
                    .iter()
                    .map(|it| PartialAggState::empty_for(&it.op))
                    .collect(),
            ),
        );
    }
    let columns: Vec<_> = plan
        .projection_order
        .iter()
        .map(|(_, _, n)| ColumnMeta {
            name: n.clone(),
            data_type: "ANY".into(),
        })
        .collect();
    let mut hnames: Vec<_> = columns.iter().map(|c| c.name.clone()).collect();
    let reps: Vec<_> = plan
        .agg_items
        .iter()
        .enumerate()
        .map(|(i, it)| {
            let h = format!("__agg_{i}");
            hnames.push(h.clone());
            (
                it.op.canonical_sql().to_ascii_lowercase().replace(' ', ""),
                h,
            )
        })
        .collect();
    let having_e = plan
        .having_sql
        .as_deref()
        .map(parse_single_expr)
        .transpose()?
        .map(|e| rewrite_having(&e, &reps));
    let hscope = RowScope::from_names(None, &hnames);
    let mut rows = Vec::with_capacity(merged.len());
    for (_, (gv, sts)) in merged {
        let aggs: Vec<_> = sts
            .into_iter()
            .zip(&plan.agg_items)
            .map(|(s, it)| s.finalize(&it.op))
            .collect();
        let out: Row = plan
            .projection_order
            .iter()
            .map(|&(g, i, _)| {
                (if g { gv.get(i) } else { aggs.get(i) })
                    .cloned()
                    .unwrap_or(Datum::Null)
            })
            .collect();
        if let Some(ref he) = having_e {
            let mut hr = out.clone();
            hr.extend_from_slice(&aggs);
            if !eval_predicate(he, &hr, &hscope)? {
                continue;
            }
        }
        rows.push(out);
    }
    sort_and_slice_by_indices(&mut rows, &plan.order_by, plan.offset, plan.limit);
    Ok(ExecutionOutput {
        columns,
        rows,
        rows_affected: 0,
        last_insert_id: None,
        lsn,
        new_database: None,
        executed_ddl: false,
        results: Vec::new(),
    })
}
