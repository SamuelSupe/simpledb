//! Stage 3: Unified, Versioned, Bounded `CellTask` Coprocessor.
//!
//! Replaces ad-hoc RPC proliferation with a single composable, memory- and timeout-bounded
//! execution pipeline on Cells supporting:
//! - Full / PK-range scan with Stage 2 raw-byte prefilter and optional intra-Cell parallelism
//! - Routed `BatchKeys` multi-point PK lookup (`PercolatorStorage::mvcc_multi_get`)
//! - `RuntimeFilter` pushdown (`ExactI64`, `ExactStrBin`, `Bloom64`)
//! - `BroadcastHashJoin` (`<= 8 MiB` build side, stream-probing local table with zero probe buffering)
//! - `ColocatedJoin` (bounded hash build on filtered smaller side, stream-probing larger side)
//! - `StreamingGroupAgg` (O(1) RAM ordered PK-prefix `GROUP BY` + `HAVING` on single-Cell-complete groups)
//! - `FusedPartialAgg` (streaming Cell-local partial aggregation on top of scan or join)
//! - `TopN` (bounded heap respecting ASC/DESC, NULLS FIRST/LAST, and collation)

use crate::collated_ops::{EvalStep, PredStep};
use crate::dist_cell::{
    CellBudget, MAX_DIST_CELL_ROWS, decode_row_inline_pruned, join::JoinScan,
    sort_and_slice_collated_nf,
};
use crate::dist_plan as dp;
use crate::expr::{self as ex, CompiledPred, EqKey, RowScope};
use crate::parser::format_mysql_node as fmt_sql;
use crate::partial_agg::{AccState, PartialAggBatch, PartialAggItem, PartialAggState};
use crate::qos::{QueryProfileCounters, QueryProfileSnapshot, QueryQos, approx_row_bytes};
use crate::rel_plan::{RelCol, RelTable, batch::MatchKeys, eval_rel_select};
use crate::row_io::parse_single_expr;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use simpledb_catalog::TableSchema;
use simpledb_common::codec::{self as cd, MVCC_SUBTAG_ROW, RawColPred, RawPredCond, eval_raw_row_preds};
use simpledb_common::error::InputError;
use simpledb_common::{Collation, DataType, Datum, DbError, DbResult, Row, TenantId};
use simpledb_storage::{PercolatorStorage, StorageEngine};
use sqlparser::ast::{
    self as ast, Expr, GroupByExpr, Ident, SelectItem, SetExpr, Statement,
    visit_expressions, visit_expressions_mut,
};
use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::Ordering;

pub const CELL_TASK_VERSION: u16 = 1;
pub const MAX_BROADCAST_BUILD_BYTES: u64 = 8 << 20;
pub const MAX_BROADCAST_BUILD_ROWS: usize = 50_000;
pub const MAX_RUNTIME_FILTER_KEYS: usize = 65_536;
pub const MAX_BATCH_LOOKUP_KEYS: usize = 8_192;
const PARALLEL_PROBE_THRESHOLD: u64 = 16_384;

/// Compact runtime filter pushed from a smaller join build side into a probe table Cell scan.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RuntimeFilter {
    /// Exact sorted deduplicated `i64` set checked directly on raw SST bytes before row decode!
    ExactI64 { col_idx: usize, sorted_keys: Vec<i64> },
    /// Exact sorted deduplicated binary UTF-8 strings checked directly on raw SST bytes.
    ExactStrBin { col_idx: usize, sorted_keys: Vec<String> },
    /// Bounded 64-bit word Bloom filter over `EqKey` hash (zero false negatives).
    Bloom64 {
        col_idx: usize,
        coll: Collation,
        mask: u64,
        words: Vec<u64>,
        k: u8,
    },
}

impl RuntimeFilter {
    /// Build a runtime filter from a slice of non-null `Datum` keys targeting `col_idx` of `schema`.
    pub fn build_from_datums(
        schema: &TableSchema,
        col_idx: usize,
        coll: Collation,
        keys: impl Iterator<Item = Datum>,
    ) -> Option<Self> {
        let col = schema.columns.get(col_idx)?;
        if col.generated.as_ref().is_some_and(|g| !g.stored) {
            return None;
        }
        match &col.data_type {
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
                let mut ints = Vec::new();
                for d in keys {
                    match d {
                        Datum::Int64(v) => ints.push(v),
                        Datum::UInt64(u) => {
                            let Ok(v) = i64::try_from(u) else { return None; };
                            ints.push(v);
                        }
                        Datum::Null => {}
                        _ => return None,
                    }
                    if ints.len() > MAX_RUNTIME_FILTER_KEYS * 2 {
                        ints.sort_unstable();
                        ints.dedup();
                        if ints.len() > MAX_RUNTIME_FILTER_KEYS {
                            return None;
                        }
                    }
                }
                ints.sort_unstable();
                ints.dedup();
                if ints.len() > MAX_RUNTIME_FILTER_KEYS {
                    return None;
                }
                Some(Self::ExactI64 {
                    col_idx,
                    sorted_keys: ints,
                })
            }
            DataType::Varchar(_) | DataType::Text if !coll.normalizes_keys() => {
                let mut strs = Vec::new();
                for d in keys {
                    match d {
                        Datum::String(s) => strs.push(s),
                        Datum::Null => {}
                        _ => return None,
                    }
                    if strs.len() > MAX_RUNTIME_FILTER_KEYS * 2 {
                        strs.sort_unstable();
                        strs.dedup();
                        if strs.len() > MAX_RUNTIME_FILTER_KEYS {
                            return None;
                        }
                    }
                }
                strs.sort_unstable();
                strs.dedup();
                if strs.len() > MAX_RUNTIME_FILTER_KEYS {
                    return None;
                }
                Some(Self::ExactStrBin {
                    col_idx,
                    sorted_keys: strs,
                })
            }
            _ => {
                // Fallback Bloom64 over EqKey hashes (only safe when collation doesn't break EqKey).
                if coll == Collation::GbkChineseCi {
                    return None;
                }
                let mut hashes = Vec::new();
                for d in keys {
                    if d.is_null() {
                        continue;
                    }
                    let mut h = DefaultHasher::new();
                    EqKey::from_datum(&d, coll).hash(&mut h);
                    hashes.push(h.finish());
                    if hashes.len() > MAX_RUNTIME_FILTER_KEYS * 2 {
                        hashes.sort_unstable();
                        hashes.dedup();
                        if hashes.len() > MAX_RUNTIME_FILTER_KEYS {
                            return None;
                        }
                    }
                }
                hashes.sort_unstable();
                hashes.dedup();
                if hashes.len() > MAX_RUNTIME_FILTER_KEYS {
                    return None;
                }
                let bits = (hashes.len().max(64) * 10).next_power_of_two().min(1 << 20);
                let mut words = vec![0u64; bits / 64];
                let mask = (bits - 1) as u64;
                let k = 3u8;
                for h in hashes {
                    let h1 = h;
                    let h2 = h.rotate_right(32) | 1;
                    for i in 0..k as u64 {
                        let bit = (h1.wrapping_add(i.wrapping_mul(h2))) & mask;
                        words[(bit >> 6) as usize] |= 1u64 << (bit & 63);
                    }
                }
                Some(Self::Bloom64 {
                    col_idx,
                    coll,
                    mask,
                    words,
                    k,
                })
            }
        }
    }

    /// Convert exact raw-compatible runtime filters into `RawColPred` for zero-decode filtering!
    pub fn to_raw_pred(&self) -> Option<RawColPred> {
        match self {
            Self::ExactI64 { col_idx, sorted_keys } => Some(RawColPred {
                col_idx: *col_idx,
                cond: RawPredCond::I64In(sorted_keys.clone()),
            }),
            Self::ExactStrBin { col_idx, sorted_keys } if sorted_keys.len() <= 512 => Some(RawColPred {
                col_idx: *col_idx,
                cond: RawPredCond::StrIn {
                    vals: sorted_keys.clone(),
                    ascii_ci: false,
                },
            }),
            _ => None,
        }
    }

    #[inline]
    pub fn test_decoded_row(&self, row: &[Datum]) -> bool {
        match self {
            Self::ExactI64 { col_idx, sorted_keys } => match row.get(*col_idx) {
                Some(Datum::Int64(v)) => sorted_keys.binary_search(v).is_ok(),
                Some(Datum::UInt64(u)) => i64::try_from(*u).is_ok_and(|v| sorted_keys.binary_search(&v).is_ok()),
                Some(Datum::Null) | None => false,
                _ => true,
            },
            Self::ExactStrBin { col_idx, sorted_keys } => match row.get(*col_idx) {
                Some(Datum::String(s)) => sorted_keys.binary_search(s).is_ok(),
                Some(Datum::Null) | None => false,
                _ => true,
            },
            Self::Bloom64 {
                col_idx,
                coll,
                mask,
                words,
                k,
            } => {
                let Some(d) = row.get(*col_idx) else {
                    return false;
                };
                if d.is_null() {
                    return false;
                }
                let mut h = DefaultHasher::new();
                EqKey::from_datum(d, *coll).hash(&mut h);
                let hash = h.finish();
                let h1 = hash;
                let h2 = hash.rotate_right(32) | 1;
                for i in 0..*k as u64 {
                    let bit = (h1.wrapping_add(i.wrapping_mul(h2))) & *mask;
                    if (words[(bit >> 6) as usize] & (1u64 << (bit & 63))) == 0 {
                        return false;
                    }
                }
                true
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CellAccess {
    /// Full table scan (or PK range automatically derived from `filters`).
    Full,
    /// Multi-point PK lookup via `PercolatorStorage::mvcc_multi_get` for keys already routed to this Cell.
    BatchKeys(Vec<Bytes>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellScanSpec {
    pub alias: String,
    pub columns: Vec<usize>,
    pub filters: Vec<String>,
    pub access: CellAccess,
    pub runtime_filters: Vec<RuntimeFilter>,
}

impl CellScanSpec {
    pub fn out_cols(&self, schema: &TableSchema) -> DbResult<Vec<RelCol>> {
        self.columns
            .iter()
            .map(|&ci| {
                let c = schema
                    .columns
                    .get(ci)
                    .ok_or_else(|| DbError::SemanticError("invalid CellScanSpec column index".into()))?;
                Ok(RelCol {
                    alias: Some(self.alias.clone()),
                    name: c.name.clone(),
                    data_type: c.data_type.clone(),
                    collation: c.collation,
                })
            })
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CellJoinKind {
    Inner,
    Left,
    Right,
    Semi,
    Anti,
}

/// Self-contained specification for Cell-local partial aggregation (over scan or join output)
/// OR O(1)-RAM streaming ordered PK-prefix aggregation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FusedAggSpec {
    pub input_cols: Vec<RelCol>,
    pub where_sql: Option<String>,
    pub group_by_sql: Vec<String>,
    pub agg_items: Vec<PartialAggItem>,
}

/// Finalization recipe kept on the Router to turn merged `PartialAggBatch` groups into exact SQL output
/// (supports arbitrary post-aggregate expressions like `100.00 * SUM(a) / SUM(b)`, `HAVING`, `ORDER BY`, `LIMIT`).
#[derive(Debug, Clone)]
pub struct FusedAggPlan {
    pub cell_spec: FusedAggSpec,
    /// Rewritten SELECT query referencing `__fgrp_0..` and `__fagg_0..` with `HAVING` moved to `WHERE`
    /// and `GROUP BY` cleared.
    pub post_query_sql: String,
    pub group_colls: Vec<Collation>,
    pub agg_colls: Vec<Collation>,
    pub post_input_cols: Vec<RelCol>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CellStage {
    BroadcastHashJoin {
        local_is_left: bool,
        kind: CellJoinKind,
        build_cols: Vec<RelCol>,
        build_rows: Vec<Row>,
        equi_pairs_sql: Vec<(String, String)>,
        inequalities_sql: Vec<(String, String)>,
        residual_on_sql: Option<String>,
        membership: bool,
        right_has_null: bool,
    },
    ColocatedJoin {
        right_scan: CellScanSpec,
        kind: CellJoinKind,
        equi_pairs_sql: Vec<(String, String)>,
        inequalities_sql: Vec<(String, String)>,
        residual_on_sql: Option<String>,
        membership: bool,
    },
    /// O(1)-RAM streaming ordered `GROUP BY` when `group_by` is an exact PK prefix containing all
    /// partition columns (single-Cell-complete groups arriving contiguously in PK order).
    StreamingGroupAgg {
        /// Positions in the projected scan output corresponding to the PK-prefix GROUP BY columns.
        projected_group_cols: Vec<usize>,
        agg: FusedAggSpec,
        /// Optional `HAVING` predicate expressed over `[__fgrp_0.., __fagg_0..]` for early Cell filtering!
        having_post_sql: Option<String>,
    },
    FusedPartialAgg(FusedAggSpec),
    TopN {
        order_by: Vec<(usize, bool, Option<bool>)>,
        limit: usize,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellTaskSpec {
    pub version: u16,
    pub scan: CellScanSpec,
    pub stages: Vec<CellStage>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CellTaskOutput {
    Rows {
        cols: Vec<RelCol>,
        rows: Vec<Row>,
        profile: QueryProfileSnapshot,
    },
    PartialAgg {
        batch: PartialAggBatch,
        profile: QueryProfileSnapshot,
    },
}

// ---------------------------------------------------------------------------
// FusedAgg planner & Router merger (supports arbitrary post-agg expressions!)
// ---------------------------------------------------------------------------

/// Try to split a `ProjectFilterAggWindow` SQL query into:
/// - `cell_spec`: Cell-local `FusedAggSpec` (`WHERE` + `GROUP BY` + `PartialAggItem`s)
/// - `post_query_sql`: Router-local finishing query over merged finalized groups `[__fgrp_*, __fagg_*]`.
pub fn try_plan_fused_agg(
    input_cols: &[RelCol],
    query_sql: &str,
    scalars: &HashMap<String, Datum>,
) -> DbResult<Option<FusedAggPlan>> {
    let (stmt_arc, _) = dp::get_or_cache_stmt(query_sql, true)?;
    let Statement::Query(q_ref) = stmt_arc.as_ref() else {
        return Ok(None);
    };
    let mut query = q_ref.clone();
    crate::rel_plan::batch::substitute_scalars(&mut query, scalars);
    let SetExpr::Select(sel) = query.body.as_ref() else {
        return Ok(None);
    };
    if !dp::query_has_agg(sel) || crate::window::projection_has_window(&sel.projection) {
        return Ok(None);
    }
    let GroupByExpr::Expressions(gb_exprs, gb_mods) = &sel.group_by else {
        return Ok(None);
    };
    if !gb_mods.is_empty() {
        return Ok(None);
    }

    let scope = RelTable {
        cols: input_cols.to_vec(),
        rows: Vec::new(),
    }
    .build_scope();

    // 1. Collect all aggregate ops across SELECT, HAVING, ORDER BY and check support.
    let mut agg_items: Vec<PartialAggItem> = Vec::new();
    let mut agg_colls: Vec<Collation> = Vec::new();
    let mut unsupported = false;
    let mut nested_agg = false;
    let mut collect_aggs = |expr: &Expr| {
        let _ = visit_expressions(expr, |sub| {
            if let Expr::Function(f) = sub {
                if f.over.is_some() {
                    unsupported = true;
                    return ControlFlow::Break(());
                }
                let fname = ex::object_name_last(&f.name).to_ascii_uppercase();
                if ex::is_agg_fn_name(&fname) {
                    let Some(op) = dp::parse_agg_op(f) else {
                        unsupported = true;
                        return ControlFlow::Break(());
                    };
                    // Reject nested aggregate inside aggregate argument.
                    if let Some(esql) = op.expr_sql()
                        && let Ok(inner) = parse_single_expr(esql)
                    {
                        let _ = visit_expressions(inner.as_ref(), |s2| {
                            if let Expr::Function(f2) = s2
                                && ex::is_agg_fn_name(&ex::object_name_last(&f2.name).to_ascii_uppercase())
                            {
                                nested_agg = true;
                                return ControlFlow::Break(());
                            }
                            ControlFlow::<()>::Continue(())
                        });
                    }
                    if !agg_items.iter().any(|it| it.op == op) {
                        let idx = agg_items.len();
                        let coll = op
                            .expr_sql()
                            .and_then(|s| parse_single_expr(s).ok())
                            .map_or(Collation::Utf8mb4Bin, |e| ex::expr_collation(&e, &scope));
                        agg_items.push(PartialAggItem {
                            out_name: format!("__fagg_{idx}"),
                            op,
                        });
                        agg_colls.push(coll);
                    }
                }
            }
            ControlFlow::<()>::Continue(())
        });
    };
    for item in &sel.projection {
        match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => collect_aggs(e),
            _ => return Ok(None),
        }
    }
    if let Some(ref h) = sel.having {
        collect_aggs(h);
    }
    if let Some(ref ob) = query.order_by
        && let ast::OrderByKind::Expressions(es) = &ob.kind
    {
        for o in es {
            collect_aggs(&o.expr);
        }
    }
    if unsupported || nested_agg || agg_items.is_empty() {
        return Ok(None);
    }

    let group_by_sql: Vec<String> = gb_exprs.iter().map(fmt_sql).collect();
    let group_colls: Vec<Collation> = gb_exprs.iter().map(|e| ex::expr_collation(e, &scope)).collect();
    let group_col_indices: Vec<Option<usize>> = gb_exprs
        .iter()
        .map(|e| ex::try_resolve_col(e, &scope))
        .collect();

    // 2. Rewrite SELECT, HAVING, ORDER BY expressions to reference `__fgrp_j` / `__fagg_i`.
    let rewrite_expr = |e: &mut Expr| {
        let _ = visit_expressions_mut(e, |sub| {
            if let Expr::Function(f) = sub
                && let Some(op) = dp::parse_agg_op(f)
                && let Some(ai) = agg_items.iter().position(|it| it.op == op)
            {
                *sub = Expr::Identifier(Ident::new(format!("__fagg_{ai}")));
                return ControlFlow::<()>::Continue(());
            }
            if let Some(ci) = ex::try_resolve_col(sub, &scope)
                && let Some(gi) = group_col_indices.iter().position(|g| *g == Some(ci))
            {
                *sub = Expr::Identifier(Ident::new(format!("__fgrp_{gi}")));
                return ControlFlow::<()>::Continue(());
            }
            if !matches!(sub, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                let fs = fmt_sql(sub);
                if let Some(gi) = group_by_sql.iter().position(|gs| gs.eq_ignore_ascii_case(&fs)) {
                    *sub = Expr::Identifier(Ident::new(format!("__fgrp_{gi}")));
                }
            }
            ControlFlow::<()>::Continue(())
        });
    };

    let mut post_query = query.clone();
    let SetExpr::Select(post_sel) = post_query.body.as_mut() else {
        unreachable!()
    };
    let where_sql = post_sel.selection.take().map(|e| fmt_sql(&e));
    let mut defined_aliases: HashSet<String> = HashSet::new();
    for item in &mut post_sel.projection {
        match item {
            SelectItem::UnnamedExpr(e) => {
                let orig_name = match &*e {
                    Expr::Identifier(id) => id.value.clone(),
                    Expr::CompoundIdentifier(ids) => ids.last().map_or_else(|| fmt_sql(e), |i| i.value.clone()),
                    _ => fmt_sql(e),
                };
                rewrite_expr(e);
                defined_aliases.insert(orig_name.to_ascii_lowercase());
                *item = SelectItem::ExprWithAlias {
                    expr: e.clone(),
                    alias: Ident::with_quote('`', orig_name),
                };
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                rewrite_expr(expr);
                defined_aliases.insert(alias.value.to_ascii_lowercase());
            }
            _ => return Ok(None),
        }
    }
    if let Some(mut h) = post_sel.having.take() {
        rewrite_expr(&mut h);
        post_sel.selection = Some(h);
    }
    post_sel.group_by = GroupByExpr::Expressions(Vec::new(), Vec::new());
    if let Some(ref mut ob) = post_query.order_by
        && let ast::OrderByKind::Expressions(es) = &mut ob.kind
    {
        for o in es {
            rewrite_expr(&mut o.expr);
        }
    }

    // 3. Safety check: verify no unreplaced input column identifiers survive in post_query!
    let mut allowed: HashSet<String> = (0..group_by_sql.len())
        .map(|i| format!("__fgrp_{i}"))
        .chain((0..agg_items.len()).map(|i| format!("__fagg_{i}")))
        .collect();
    allowed.extend(defined_aliases);
    let mut stray_col = false;
    let check_clean = |e: &Expr, stray: &mut bool| {
        let _ = visit_expressions(e, |sub| {
            match sub {
                Expr::CompoundIdentifier(_) => {
                    *stray = true;
                    return ControlFlow::Break(());
                }
                Expr::Identifier(id) => {
                    if !allowed.contains(&id.value.to_ascii_lowercase()) {
                        *stray = true;
                        return ControlFlow::Break(());
                    }
                }
                _ => {}
            }
            ControlFlow::<()>::Continue(())
        });
    };
    let SetExpr::Select(ps) = post_query.body.as_ref() else {
        unreachable!()
    };
    for item in &ps.projection {
        if let SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr) = item {
            check_clean(expr, &mut stray_col);
        }
    }
    if let Some(ref w) = ps.selection {
        check_clean(w, &mut stray_col);
    }
    if let Some(ref ob) = post_query.order_by
        && let ast::OrderByKind::Expressions(es) = &ob.kind
    {
        for o in es {
            check_clean(&o.expr, &mut stray_col);
        }
    }
    if stray_col {
        return Ok(None);
    }

    let mut post_input_cols = Vec::with_capacity(group_by_sql.len() + agg_items.len());
    for (gi, &coll) in group_colls.iter().enumerate() {
        let dt = group_col_indices[gi]
            .and_then(|ci| input_cols.get(ci))
            .map_or(DataType::Text, |c| c.data_type.clone());
        post_input_cols.push(RelCol {
            alias: None,
            name: format!("__fgrp_{gi}"),
            data_type: dt,
            collation: coll,
        });
    }
    for (ai, &coll) in agg_colls.iter().enumerate() {
        post_input_cols.push(RelCol {
            alias: None,
            name: format!("__fagg_{ai}"),
            data_type: DataType::Decimal {
                precision: 38,
                scale: 10,
            },
            collation: coll,
        });
    }

    Ok(Some(FusedAggPlan {
        cell_spec: FusedAggSpec {
            input_cols: input_cols.to_vec(),
            where_sql,
            group_by_sql,
            agg_items,
        },
        post_query_sql: fmt_sql(&Statement::Query(post_query)),
        group_colls,
        agg_colls,
        post_input_cols,
    }))
}

/// Extract a Cell-safe `HAVING` predicate from `FusedAggPlan::post_query_sql` when it references
/// ONLY `__fgrp_*` / `__fagg_*` columns (no SELECT aliases), enabling O(1)-RAM Cell-side pruning.
pub fn extract_safe_cell_having(post_query_sql: &str, n_grp: usize, n_agg: usize) -> Option<String> {
    let (stmt, _) = dp::get_or_cache_stmt(post_query_sql, true).ok()?;
    let Statement::Query(q) = stmt.as_ref() else {
        return None;
    };
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    let w = sel.selection.as_ref()?;
    let mut ok = true;
    let _ = visit_expressions(w, |sub| {
        if let Expr::Identifier(id) = sub {
            let low = id.value.to_ascii_lowercase();
            let is_grp = low
                .strip_prefix("__fgrp_")
                .and_then(|s| s.parse::<usize>().ok())
                .is_some_and(|i| i < n_grp);
            let is_agg = low
                .strip_prefix("__fagg_")
                .and_then(|s| s.parse::<usize>().ok())
                .is_some_and(|i| i < n_agg);
            if !is_grp && !is_agg {
                ok = false;
                return ControlFlow::Break(());
            }
        } else if matches!(sub, Expr::CompoundIdentifier(_)) {
            ok = false;
            return ControlFlow::Break(());
        }
        ControlFlow::<()>::Continue(())
    });
    ok.then(|| fmt_sql(w))
}

/// Merge all Cells' `PartialAggBatch` outputs for a `FusedAggPlan` on the Router and evaluate
/// the post-aggregate `SELECT` / `HAVING` / `ORDER BY` / `LIMIT` / `OFFSET` via `eval_rel_select`.
pub fn merge_fused_partial_agg(
    plan: &FusedAggPlan,
    batches: Vec<PartialAggBatch>,
    qos: &QueryQos,
) -> DbResult<RelTable> {
    let mut budget = CellBudget::from_qos(qos);
    let mut entries: Vec<(Vec<Datum>, Vec<AccState>)> = Vec::new();
    let mut fast: HashMap<Vec<EqKey>, usize> = HashMap::new();
    let mut exact = false;
    let mut col_flags: Vec<u8> = vec![0; plan.group_colls.len()];
    let mut gk = Vec::with_capacity(plan.group_colls.len());
    let mut seen = 0usize;

    for batch in batches {
        for (gv, sts) in batch.groups {
            seen = seen.wrapping_add(1);
            budget.tick(seen)?;
            let mut needs_exact = false;
            if col_flags.len() < gv.len() {
                col_flags.resize(gv.len(), 0);
            }
            for (i, d) in gv.iter().enumerate() {
                let c = plan.group_colls.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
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
                            let c = plan.group_colls.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
                            ex::cmp_datum_collation(a, b, c) == std::cmp::Ordering::Equal
                        })
                })
            } else {
                gk.clear();
                for (i, v) in gv.iter().enumerate() {
                    gk.push(EqKey::from_datum(
                        v,
                        plan.group_colls.get(i).copied().unwrap_or(Collation::Utf8mb4Bin),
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
                budget.charge_mem(approx_row_bytes(&gv) + 96 + (plan.cell_spec.agg_items.len() as u64) * 48)?;
                let p = entries.len();
                if !exact {
                    fast.insert(gk.clone(), p);
                }
                entries.push((
                    gv,
                    plan.cell_spec
                        .agg_items
                        .iter()
                        .map(|it| AccState::empty_for(&it.op))
                        .collect(),
                ));
                p
            };
            for ((dst, src), &c) in entries[pos].1.iter_mut().zip(sts).zip(&plan.agg_colls) {
                dst.merge_wire_pub(src, c, &mut budget)?;
            }
        }
    }

    if entries.is_empty() && plan.cell_spec.group_by_sql.is_empty() {
        entries.push((
            Vec::new(),
            plan.cell_spec
                .agg_items
                .iter()
                .map(|it| AccState::empty_for(&it.op))
                .collect(),
        ));
    }

    let mut rows = Vec::with_capacity(entries.len());
    for (gv, sts) in entries {
        let mut r = Vec::with_capacity(gv.len() + sts.len());
        r.extend(gv);
        for ((s, it), &c) in sts
            .into_iter()
            .zip(&plan.cell_spec.agg_items)
            .zip(&plan.agg_colls)
        {
            r.push(s.finalize(&it.op, c));
        }
        rows.push(r);
    }
    budget.release_partition();

    let tbl = RelTable {
        cols: plan.post_input_cols.clone(),
        rows,
    };
    eval_rel_select(tbl, &plan.post_query_sql, &HashMap::new(), qos)
}

// ---------------------------------------------------------------------------
// Cell-side FusedAgg accumulator helper
// ---------------------------------------------------------------------------

struct CompiledFusedAgg {
    spec: FusedAggSpec,
    scope: RowScope,
    where_pred: Option<(Option<CompiledPred>, Arc<Expr>)>,
    gb_steps: Vec<EvalStep>,
    gb_colls: Vec<Collation>,
    agg_steps: Vec<Option<EvalStep>>,
    agg_colls: Vec<Collation>,
}

impl CompiledFusedAgg {
    fn compile(spec: &FusedAggSpec) -> DbResult<Self> {
        let scope = RelTable {
            cols: spec.input_cols.clone(),
            rows: Vec::new(),
        }
        .build_scope();
        let where_pred = spec
            .where_sql
            .as_deref()
            .map(|w| -> DbResult<_> {
                let e = parse_single_expr(w)?;
                let cp = CompiledPred::try_compile(&e, &scope);
                Ok((cp, e))
            })
            .transpose()?;
        let mut gb_steps = Vec::with_capacity(spec.group_by_sql.len());
        let mut gb_colls = Vec::with_capacity(spec.group_by_sql.len());
        for g in &spec.group_by_sql {
            let e = parse_single_expr(g)?;
            gb_colls.push(ex::expr_collation(&e, &scope));
            gb_steps.push(EvalStep::compile(&e, &scope));
        }
        let mut agg_steps = Vec::with_capacity(spec.agg_items.len());
        let mut agg_colls = Vec::with_capacity(spec.agg_items.len());
        for it in &spec.agg_items {
            if let Some((_, esql, _)) = it.op.parts() {
                let e = parse_single_expr(esql)?;
                agg_colls.push(ex::expr_collation(&e, &scope));
                agg_steps.push(Some(EvalStep::compile(&e, &scope)));
            } else {
                agg_colls.push(Collation::Utf8mb4Bin);
                agg_steps.push(None);
            }
        }
        Ok(Self {
            spec: spec.clone(),
            scope,
            where_pred,
            gb_steps,
            gb_colls,
            agg_steps,
            agg_colls,
        })
    }

    fn accept(&self, row: &[Datum]) -> DbResult<bool> {
        match &self.where_pred {
            Some((Some(cp), _)) => cp.eval(row),
            Some((None, e)) => ex::eval_predicate(e, row, &self.scope),
            None => Ok(true),
        }
    }
}

struct FusedAggSink<'a> {
    comp: &'a CompiledFusedAgg,
    entries: Vec<(Vec<Datum>, Vec<AccState>)>,
    fast: HashMap<Vec<EqKey>, usize>,
    exact: bool,
    col_flags: Vec<u8>,
    gv_buf: Vec<Datum>,
    gk_buf: Vec<EqKey>,
    rows_fed: u64,
}

impl<'a> FusedAggSink<'a> {
    fn new(comp: &'a CompiledFusedAgg) -> Self {
        Self {
            comp,
            entries: Vec::new(),
            fast: HashMap::new(),
            exact: false,
            col_flags: vec![0; comp.gb_colls.len()],
            gv_buf: Vec::with_capacity(comp.gb_steps.len()),
            gk_buf: Vec::with_capacity(comp.gb_steps.len()),
            rows_fed: 0,
        }
    }

    fn feed(&mut self, row: &[Datum], budget: &mut CellBudget) -> DbResult<()> {
        self.rows_fed += 1;
        budget.tick(self.rows_fed as usize)?;
        if !self.comp.accept(row)? {
            return Ok(());
        }
        self.gv_buf.clear();
        for gs in &self.comp.gb_steps {
            self.gv_buf.push(gs.eval(row, &self.comp.scope)?);
        }
        let mut needs_exact = false;
        for (i, d) in self.gv_buf.iter().enumerate() {
            let c = self.comp.gb_colls.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
            if matches!(d, Datum::Bytes(_) | Datum::Jsonb(_)) && c.normalizes_keys() {
                needs_exact = true;
            }
            match d {
                Datum::Bytes(_) => self.col_flags[i] |= 1,
                Datum::Enum(..) | Datum::Jsonb(_) => self.col_flags[i] |= 2,
                _ => {}
            }
            if self.col_flags[i] == 3 {
                needs_exact = true;
            }
        }
        if !self.exact && needs_exact {
            self.exact = true;
            self.fast.clear();
        }
        let idx = if self.exact {
            self.entries.iter().position(|(eg, _)| {
                eg.len() == self.gv_buf.len()
                    && eg.iter().zip(&self.gv_buf).enumerate().all(|(i, (a, b))| {
                        let c = self.comp.gb_colls.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
                        ex::cmp_datum_collation(a, b, c) == std::cmp::Ordering::Equal
                    })
            })
        } else {
            self.gk_buf.clear();
            for (i, v) in self.gv_buf.iter().enumerate() {
                self.gk_buf.push(EqKey::from_datum(
                    v,
                    self.comp.gb_colls.get(i).copied().unwrap_or(Collation::Utf8mb4Bin),
                ));
            }
            self.fast.get(self.gk_buf.as_slice()).copied()
        };
        let pos = if let Some(p) = idx {
            p
        } else {
            if self.entries.len() >= MAX_DIST_CELL_ROWS {
                return Err(DbError::QueryLimitExceeded(format!(
                    "distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})"
                )));
            }
            budget.charge_mem(
                approx_row_bytes(&self.gv_buf) + 96 + (self.comp.spec.agg_items.len() as u64) * 48,
            )?;
            let p = self.entries.len();
            if !self.exact {
                self.fast.insert(self.gk_buf.clone(), p);
            }
            self.entries.push((
                self.gv_buf.clone(),
                self.comp
                    .spec
                    .agg_items
                    .iter()
                    .map(|it| AccState::empty_for(&it.op))
                    .collect(),
            ));
            p
        };
        for (st, (ae, &c)) in self.entries[pos]
            .1
            .iter_mut()
            .zip(self.comp.agg_steps.iter().zip(&self.comp.agg_colls))
        {
            match (ae, st) {
                (Some(ae), st) => st.feed(&ae.eval(row, &self.comp.scope)?, c, budget)?,
                (None, AccState::Wire(PartialAggState::Count(n))) => *n += 1,
                _ => {}
            }
        }
        Ok(())
    }

    fn into_batch(self) -> PartialAggBatch {
        PartialAggBatch {
            groups: self
                .entries
                .into_iter()
                .map(|(gv, sts)| (gv, sts.into_iter().map(AccState::into_wire).collect()))
                .collect(),
            rows_scanned: self.rows_fed,
        }
    }
}

fn merge_cell_fused_batches(
    comp: &CompiledFusedAgg,
    batches: Vec<PartialAggBatch>,
    budget: &mut CellBudget,
) -> DbResult<PartialAggBatch> {
    if batches.len() == 1 {
        return Ok(batches.into_iter().next().unwrap());
    }
    let mut entries: Vec<(Vec<Datum>, Vec<AccState>)> = Vec::new();
    let mut fast: HashMap<Vec<EqKey>, usize> = HashMap::new();
    let mut exact = false;
    let mut col_flags: Vec<u8> = vec![0; comp.gb_colls.len()];
    let mut gk = Vec::with_capacity(comp.gb_colls.len());
    let mut total_scanned = 0u64;
    for b in batches {
        total_scanned = total_scanned.saturating_add(b.rows_scanned);
        for (gv, sts) in b.groups {
            let mut needs_exact = false;
            for (i, d) in gv.iter().enumerate() {
                let c = comp.gb_colls.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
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
                            let c = comp.gb_colls.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
                            ex::cmp_datum_collation(a, b, c) == std::cmp::Ordering::Equal
                        })
                })
            } else {
                gk.clear();
                for (i, v) in gv.iter().enumerate() {
                    gk.push(EqKey::from_datum(
                        v,
                        comp.gb_colls.get(i).copied().unwrap_or(Collation::Utf8mb4Bin),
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
                budget.charge_mem(approx_row_bytes(&gv) + 96 + (comp.spec.agg_items.len() as u64) * 48)?;
                let p = entries.len();
                if !exact {
                    fast.insert(gk.clone(), p);
                }
                entries.push((
                    gv,
                    comp.spec
                        .agg_items
                        .iter()
                        .map(|it| AccState::empty_for(&it.op))
                        .collect(),
                ));
                p
            };
            for ((dst, src), &c) in entries[pos].1.iter_mut().zip(sts).zip(&comp.agg_colls) {
                dst.merge_wire_pub(src, c, budget)?;
            }
        }
    }
    Ok(PartialAggBatch {
        groups: entries
            .into_iter()
            .map(|(gv, sts)| (gv, sts.into_iter().map(AccState::into_wire).collect()))
            .collect(),
        rows_scanned: total_scanned,
    })
}

// ---------------------------------------------------------------------------
// Compiled scan + raw-pred + runtime-filter helper
// ---------------------------------------------------------------------------

struct CompiledCellScan {
    compiled: crate::dist_cell::join::CompiledJoinScan,
    raw_rf_preds: Vec<RawColPred>,
    raw_rf_max_col: usize,
    decoded_rfs: Vec<RuntimeFilter>,
    needed_mask: Option<Vec<bool>>,
    out_cols: Vec<RelCol>,
    has_virt: bool,
}

impl CompiledCellScan {
    fn compile(schema: &TableSchema, spec: &CellScanSpec) -> DbResult<Self> {
        let js = JoinScan::from_parts(spec.alias.clone(), spec.columns.clone(), spec.filters.clone());
        let compiled = js.compile(schema)?;
        let out_cols = spec.out_cols(schema)?;
        let has_virt = schema
            .columns
            .iter()
            .any(|c| c.generated.as_ref().is_some_and(|g| !g.stored));

        let mut raw_rf_preds = Vec::new();
        let mut decoded_rfs = Vec::new();
        for rf in &spec.runtime_filters {
            if !has_virt && let Some(rp) = rf.to_raw_pred() {
                raw_rf_preds.push(rp);
            } else {
                decoded_rfs.push(rf.clone());
            }
        }
        raw_rf_preds.sort_by_key(|p| p.col_idx);
        let raw_rf_max_col = raw_rf_preds.last().map_or(0, |p| p.col_idx);

        // Ensure any decoded runtime filter columns are included in needed_mask!
        let needed_mask = if has_virt {
            None
        } else if let Some(base) = compiled.needed_mask() {
            let mut m = base.to_vec();
            for rf in &decoded_rfs {
                let ci = match rf {
                    RuntimeFilter::ExactI64 { col_idx, .. }
                    | RuntimeFilter::ExactStrBin { col_idx, .. }
                    | RuntimeFilter::Bloom64 { col_idx, .. } => *col_idx,
                };
                if ci < m.len() {
                    m[ci] = true;
                }
            }
            m.iter().any(|&v| !v).then_some(m)
        } else {
            None
        };

        Ok(Self {
            compiled,
            raw_rf_preds,
            raw_rf_max_col,
            decoded_rfs,
            needed_mask,
            out_cols,
            has_virt,
        })
    }

    fn write_key_bounds(&self, tid: TenantId, table_id: u32) -> DbResult<(Bytes, Bytes)> {
        let prefix = cd::encode_mvcc_write_subtag_prefix(tid, table_id, MVCC_SUBTAG_ROW);
        let mut end = cd::prefix_end(&prefix).ok_or_else(|| DbError::Corruption("invalid row prefix".into()))?;
        let mut start = prefix;
        if let Some((lo_lk, hi_lk)) = self.compiled.pk_range() {
            if lo_lk >= hi_lk {
                return Ok((end.clone(), end));
            }
            let wk_lo = cd::encode_mvcc_write_key_prefix(tid, table_id, lo_lk);
            let wk_hi = cd::encode_mvcc_write_key_prefix(tid, table_id, hi_lk);
            if wk_lo > start {
                start = wk_lo;
            }
            if wk_hi < end {
                end = wk_hi;
            }
        }
        Ok((start, end))
    }

    /// Evaluate raw filters + runtime filters + decode + project one row from raw SST bytes.
    #[inline]
    fn decode_and_filter(
        &self,
        schema: &TableSchema,
        raw: &[u8],
        prof: &QueryProfileCounters,
    ) -> DbResult<Option<Row>> {
        prof.scan_visible_rows.fetch_add(1, Ordering::Relaxed);
        if !self.has_virt {
            if !self.compiled.eval_raw(raw)? {
                prof.scan_prefilter_rejected.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
            if !self.raw_rf_preds.is_empty()
                && !eval_raw_row_preds(raw, &self.raw_rf_preds, self.raw_rf_max_col)?
            {
                prof.runtime_filter_rejected.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
        }
        prof.scan_decoded_rows.fetch_add(1, Ordering::Relaxed);
        let raw_b = Bytes::copy_from_slice(raw);
        let mut row = decode_row_inline_pruned(schema, &raw_b, self.needed_mask.as_deref())?;
        for rf in &self.decoded_rfs {
            if !rf.test_decoded_row(&row) {
                prof.runtime_filter_rejected.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
        }
        if !self.compiled.project(&mut row)? {
            return Ok(None);
        }
        Ok(Some(row))
    }
}

/// Stream rows from `CellScanSpec` on a given `[sk, ek)` or `BatchKeys` into `on_row`.
#[allow(clippy::too_many_arguments)]
async fn stream_scan_range<F>(
    engine: &Arc<dyn StorageEngine>,
    schema: &TableSchema,
    tid: TenantId,
    read_ts: u64,
    scan_spec: &CellScanSpec,
    compiled: &CompiledCellScan,
    range: Option<(&[u8], &[u8])>,
    check_locks: bool,
    input_idx: usize,
    budget: &mut CellBudget,
    prof: &QueryProfileCounters,
    mut on_row: F,
) -> Result<(), InputError>
where
    F: FnMut(Row, &mut CellBudget) -> DbResult<bool> + Send,
{
    let perc = PercolatorStorage::new(engine.clone());
    match &scan_spec.access {
        CellAccess::BatchKeys(keys) => {
            if keys.len() > MAX_BATCH_LOOKUP_KEYS {
                return Err(DbError::QueryLimitExceeded(format!(
                    "CellTask BatchKeys limit exceeded ({MAX_BATCH_LOOKUP_KEYS})"
                ))
                .into());
            }
            prof.batch_key_lookups
                .fetch_add(keys.len() as u64, Ordering::Relaxed);
            let vals = perc
                .mvcc_multi_get(tid, schema.table_id, keys, read_ts)
                .await
                .map_err(InputError::at(input_idx))?;
            for (i, opt) in vals.into_iter().enumerate() {
                budget.tick(i)?;
                if let Some(raw) = opt
                    && let Some(row) = compiled.decode_and_filter(schema, raw.as_ref(), prof)?
                    && !on_row(row, budget)?
                {
                    break;
                }
            }
            Ok(())
        }
        CellAccess::Full => {
            let (def_s, def_e);
            let (sk, ek) = if let Some((s, e)) = range {
                (s, e)
            } else {
                let (s, e) = compiled.write_key_bounds(tid, schema.table_id)?;
                def_s = s;
                def_e = e;
                (def_s.as_ref(), def_e.as_ref())
            };
            if sk >= ek {
                return Ok(());
            }
            // Stage 4: Build ZoneMapPreds from both static scan predicates AND RuntimeFilter raw preds,
            // plus enable OLTP/OLAP block-cache bypass on large analytical scans (>= 32k entries).
            let mut zps = if compiled.has_virt {
                Vec::new()
            } else {
                let mut v = crate::vec_batch::raw_preds_to_zone_preds(compiled.compiled.raw_preds());
                v.extend(crate::vec_batch::raw_preds_to_zone_preds(&compiled.raw_rf_preds));
                v
            };
            let zm_counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let scan_opts = simpledb_storage::ScanOpts {
                bypass_cache: engine.approx_range_entries(sk, ek) >= 32_768,
                zone_preds: (!zps.is_empty()).then(|| Arc::from(std::mem::take(&mut zps))),
                zonemap_blocks_skipped: Some(zm_counter.clone()),
            };
            let mut seen = 0usize;
            perc.mvcc_visit_raw_values_opts(tid, schema.table_id, sk, ek, read_ts, check_locks, &scan_opts, |raw| {
                seen += 1;
                budget.tick(seen)?;
                if let Some(row) = compiled.decode_and_filter(schema, raw, prof)? {
                    return on_row(row, budget);
                }
                Ok(true)
            })
            .await
            .map_err(InputError::at(input_idx))?;
            let skp = zm_counter.load(Ordering::Relaxed);
            if skp > 0 {
                prof.scan_blocks_skipped_zonemap.fetch_add(skp, Ordering::Relaxed);
            }
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// Main entry point: execute_cell_task
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub async fn execute_cell_task(
    engine: &Arc<dyn StorageEngine>,
    primary: &TableSchema,
    secondary: Option<&TableSchema>,
    tid: TenantId,
    read_ts: u64,
    spec: CellTaskSpec,
    mut budget: CellBudget,
) -> Result<CellTaskOutput, InputError> {
    if spec.version != CELL_TASK_VERSION {
        return Err(DbError::Unsupported(format!(
            "unsupported CellTask version {} (expected {CELL_TASK_VERSION})",
            spec.version
        ))
        .into());
    }
    let prof = Arc::new(QueryProfileCounters::default());
    prof.cell_tasks_executed.fetch_add(1, Ordering::Relaxed);

    let comp_scan = Arc::new(CompiledCellScan::compile(primary, &spec.scan)?);

    // Dispatch cleanly based on stage pipeline shape.
    match spec.stages.as_slice() {
        // 1. Plain scan (with optional RuntimeFilter / BatchKeys / TopN / FusedPartialAgg)
        [] => {
            let mut rows = Vec::new();
            stream_scan_range(
                engine, primary, tid, read_ts, &spec.scan, &comp_scan, None, true, 0, &mut budget, &prof,
                |row, b| {
                    b.charge_row(&row)?;
                    rows.push(row);
                    Ok(true)
                },
            )
            .await?;
            Ok(CellTaskOutput::Rows {
                cols: comp_scan.out_cols.clone(),
                rows,
                profile: prof.snapshot(),
            })
        }
        [CellStage::TopN { order_by, limit }] => {
            let mut rows = Vec::new();
            let colls: Vec<Collation> = comp_scan.out_cols.iter().map(|c| c.collation).collect();
            let cap = (*limit).min(MAX_DIST_CELL_ROWS);
            let flush_cap = cap.saturating_mul(4).max(1024);
            stream_scan_range(
                engine, primary, tid, read_ts, &spec.scan, &comp_scan, None, true, 0, &mut budget, &prof,
                |row, b| {
                    b.charge_row(&row)?;
                    rows.push(row);
                    if rows.len() >= flush_cap && cap > 0 {
                        sort_and_slice_collated_nf(&mut rows, order_by, 0, Some(cap), &colls);
                    }
                    Ok(true)
                },
            )
            .await?;
            sort_and_slice_collated_nf(&mut rows, order_by, 0, Some(cap), &colls);
            Ok(CellTaskOutput::Rows {
                cols: comp_scan.out_cols.clone(),
                rows,
                profile: prof.snapshot(),
            })
        }
        [CellStage::StreamingGroupAgg {
            projected_group_cols,
            agg,
            having_post_sql,
        }] => {
            prof.streaming_aggs.fetch_add(1, Ordering::Relaxed);
            exec_streaming_group_agg(
                engine,
                primary,
                tid,
                read_ts,
                &spec.scan,
                &comp_scan,
                projected_group_cols,
                agg,
                having_post_sql.as_deref(),
                &mut budget,
                &prof,
            )
            .await
        }
        [CellStage::FusedPartialAgg(agg)] => {
            let comp_agg = Arc::new(CompiledFusedAgg::compile(agg)?);
            let mut sink = FusedAggSink::new(&comp_agg);
            stream_scan_range(
                engine, primary, tid, read_ts, &spec.scan, &comp_scan, None, true, 0, &mut budget, &prof,
                |row, b| {
                    sink.feed(&row, b)?;
                    Ok(true)
                },
            )
            .await?;
            Ok(CellTaskOutput::PartialAgg {
                batch: sink.into_batch(),
                profile: prof.snapshot(),
            })
        }
        // 2. BroadcastHashJoin (+ optional FusedPartialAgg)
        [CellStage::BroadcastHashJoin { .. }]
        | [CellStage::BroadcastHashJoin { .. }, CellStage::FusedPartialAgg(_)] => {
            prof.broadcast_joins.fetch_add(1, Ordering::Relaxed);
            let fused_agg = match spec.stages.get(1) {
                Some(CellStage::FusedPartialAgg(a)) => Some(a),
                _ => None,
            };
            let CellStage::BroadcastHashJoin {
                local_is_left,
                kind,
                build_cols,
                build_rows,
                equi_pairs_sql,
                inequalities_sql,
                residual_on_sql,
                membership,
                right_has_null,
            } = &spec.stages[0]
            else {
                unreachable!()
            };
            exec_broadcast_hash_join(
                engine,
                primary,
                tid,
                read_ts,
                &spec.scan,
                &comp_scan,
                *local_is_left,
                *kind,
                build_cols,
                build_rows,
                equi_pairs_sql,
                inequalities_sql,
                residual_on_sql.as_deref(),
                *membership,
                *right_has_null,
                fused_agg,
                &mut budget,
                &prof,
            )
            .await
        }
        // 3. ColocatedJoin (+ optional FusedPartialAgg)
        [CellStage::ColocatedJoin { .. }]
        | [CellStage::ColocatedJoin { .. }, CellStage::FusedPartialAgg(_)] => {
            prof.colocated_joins.fetch_add(1, Ordering::Relaxed);
            let right_schema = secondary.ok_or_else(|| {
                DbError::SemanticError("ColocatedJoin CellTask missing secondary table schema".into())
            })?;
            let fused_agg = match spec.stages.get(1) {
                Some(CellStage::FusedPartialAgg(a)) => Some(a),
                _ => None,
            };
            let CellStage::ColocatedJoin {
                right_scan,
                kind,
                equi_pairs_sql,
                inequalities_sql,
                residual_on_sql,
                membership,
            } = &spec.stages[0]
            else {
                unreachable!()
            };
            exec_colocated_join(
                engine,
                primary,
                right_schema,
                tid,
                read_ts,
                &spec.scan,
                &comp_scan,
                right_scan,
                *kind,
                equi_pairs_sql,
                inequalities_sql,
                residual_on_sql.as_deref(),
                *membership,
                fused_agg,
                &mut budget,
                &prof,
            )
            .await
        }
        _ => Err(DbError::Unsupported("unsupported CellTask stage pipeline".into()).into()),
    }
}

// ---------------------------------------------------------------------------
// Stage implementations
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn exec_streaming_group_agg(
    engine: &Arc<dyn StorageEngine>,
    primary: &TableSchema,
    tid: TenantId,
    read_ts: u64,
    scan_spec: &CellScanSpec,
    comp_scan: &CompiledCellScan,
    projected_group_cols: &[usize],
    agg: &FusedAggSpec,
    having_post_sql: Option<&str>,
    budget: &mut CellBudget,
    prof: &QueryProfileCounters,
) -> Result<CellTaskOutput, InputError> {
    let comp_agg = CompiledFusedAgg::compile(agg)?;
    // Optional Cell-side early HAVING filter over `[__fgrp_0.., __fagg_0..]`.
    let having_eval: Option<(RowScope, PredStep)> = if let Some(hsql) = having_post_sql {
        let mut hcols = Vec::with_capacity(comp_agg.gb_colls.len() + comp_agg.agg_colls.len());
        for (i, &c) in comp_agg.gb_colls.iter().enumerate() {
            hcols.push(RelCol {
                alias: None,
                name: format!("__fgrp_{i}"),
                data_type: DataType::Text,
                collation: c,
            });
        }
        for (i, &c) in comp_agg.agg_colls.iter().enumerate() {
            hcols.push(RelCol {
                alias: None,
                name: format!("__fagg_{i}"),
                data_type: DataType::Decimal {
                    precision: 38,
                    scale: 10,
                },
                collation: c,
            });
        }
        let hscope = RelTable {
            cols: hcols,
            rows: Vec::new(),
        }
        .build_scope();
        let he = parse_single_expr(hsql)?;
        let hp = PredStep::compile(&he, &hscope);
        Some((hscope, hp))
    } else {
        None
    };

    let mut emitted_groups: Vec<(Vec<Datum>, Vec<PartialAggState>)> = Vec::new();
    let mut cur_key: Option<Vec<Datum>> = None;
    let mut cur_accs: Vec<AccState> = Vec::new();
    let mut rows_scanned = 0u64;

    let flush_cur = |cur_key: &mut Option<Vec<Datum>>,
                     cur_accs: &mut Vec<AccState>,
                     emitted: &mut Vec<(Vec<Datum>, Vec<PartialAggState>)>,
                     b: &mut CellBudget|
     -> DbResult<()> {
        let Some(gv) = cur_key.take() else {
            return Ok(());
        };
        let accs = std::mem::take(cur_accs);
        let wire: Vec<PartialAggState> = accs.into_iter().map(AccState::into_wire).collect();
        if let Some((ref hsc, ref hp)) = having_eval {
            let mut hrow = Vec::with_capacity(gv.len() + wire.len());
            hrow.extend(gv.iter().cloned());
            for ((st, it), &c) in wire
                .iter()
                .zip(&comp_agg.spec.agg_items)
                .zip(&comp_agg.agg_colls)
            {
                hrow.push(st.clone().finalize_collated(&it.op, c));
            }
            if !hp.eval(&hrow, hsc)? {
                return Ok(());
            }
        }
        if emitted.len() >= MAX_DIST_CELL_ROWS {
            return Err(DbError::QueryLimitExceeded(format!(
                "distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})"
            )));
        }
        b.charge_mem(approx_row_bytes(&gv) + 96)?;
        emitted.push((gv, wire));
        Ok(())
    };

    // Streaming scan in strict ascending PK order: O(1) RAM active group!
    stream_scan_range(
        engine, primary, tid, read_ts, scan_spec, comp_scan, None, true, 0, budget, prof,
        |row, b| {
            rows_scanned += 1;
            if !comp_agg.accept(&row)? {
                return Ok(true);
            }
            let same_group = cur_key.as_ref().is_some_and(|prev| {
                prev.len() == projected_group_cols.len()
                    && prev.iter().zip(projected_group_cols).enumerate().all(|(i, (a, &ci))| {
                        let c = comp_agg.gb_colls.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
                        let bv = row.get(ci).unwrap_or(&Datum::Null);
                        ex::cmp_datum_collation(a, bv, c) == std::cmp::Ordering::Equal
                    })
            });
            if !same_group {
                flush_cur(&mut cur_key, &mut cur_accs, &mut emitted_groups, b)?;
                let mut new_key = Vec::with_capacity(projected_group_cols.len());
                for &ci in projected_group_cols {
                    new_key.push(row.get(ci).cloned().unwrap_or(Datum::Null));
                }
                cur_key = Some(new_key);
                cur_accs = comp_agg
                    .spec
                    .agg_items
                    .iter()
                    .map(|it| AccState::empty_for(&it.op))
                    .collect();
            }
            for (st, (ae, &c)) in cur_accs
                .iter_mut()
                .zip(comp_agg.agg_steps.iter().zip(&comp_agg.agg_colls))
            {
                match (ae, st) {
                    (Some(ae), st) => st.feed(&ae.eval(&row, &comp_agg.scope)?, c, b)?,
                    (None, AccState::Wire(PartialAggState::Count(n))) => *n += 1,
                    _ => {}
                }
            }
            Ok(true)
        },
    )
    .await?;

    flush_cur(&mut cur_key, &mut cur_accs, &mut emitted_groups, budget)?;

    Ok(CellTaskOutput::PartialAgg {
        batch: PartialAggBatch {
            groups: emitted_groups,
            rows_scanned,
        },
        profile: prof.snapshot(),
    })
}

#[allow(clippy::too_many_arguments)]
async fn exec_broadcast_hash_join(
    engine: &Arc<dyn StorageEngine>,
    primary: &TableSchema,
    tid: TenantId,
    read_ts: u64,
    scan_spec: &CellScanSpec,
    comp_scan: &Arc<CompiledCellScan>,
    local_is_left: bool,
    kind: CellJoinKind,
    build_cols: &[RelCol],
    build_rows: &[Row],
    equi_pairs_sql: &[(String, String)],
    inequalities_sql: &[(String, String)],
    residual_on_sql: Option<&str>,
    membership: bool,
    right_has_null: bool,
    fused_agg: Option<&FusedAggSpec>,
    budget: &mut CellBudget,
    prof: &Arc<QueryProfileCounters>,
) -> Result<CellTaskOutput, InputError> {
    if build_rows.len() > MAX_BROADCAST_BUILD_ROWS {
        return Err(DbError::QueryLimitExceeded(format!(
            "BroadcastHashJoin build rows exceeded limit ({MAX_BROADCAST_BUILD_ROWS})"
        ))
        .into());
    }
    let build_bytes: u64 = build_rows.iter().map(|r| approx_row_bytes(r) + 32).sum();
    if build_bytes > MAX_BROADCAST_BUILD_BYTES {
        return Err(DbError::QueryLimitExceeded(format!(
            "BroadcastHashJoin build bytes exceeded limit ({MAX_BROADCAST_BUILD_BYTES})"
        ))
        .into());
    }
    budget.charge_mem(build_bytes)?;

    let (left_cols, right_cols) = if local_is_left {
        (comp_scan.out_cols.as_slice(), build_cols)
    } else {
        (build_cols, comp_scan.out_cols.as_slice())
    };
    let is_semi_anti = matches!(kind, CellJoinKind::Semi | CellJoinKind::Anti);
    let mut out_cols = left_cols.to_vec();
    if !is_semi_anti {
        out_cols.extend_from_slice(right_cols);
    }

    // Short-circuit `NOT IN` when right subquery contained NULL.
    if membership && kind == CellJoinKind::Anti && right_has_null {
        if fused_agg.is_some() {
            return Ok(CellTaskOutput::PartialAgg {
                batch: PartialAggBatch::default(),
                profile: prof.snapshot(),
            });
        }
        return Ok(CellTaskOutput::Rows {
            cols: out_cols,
            rows: Vec::new(),
            profile: prof.snapshot(),
        });
    }

    let match_keys = Arc::new(MatchKeys::compile(
        left_cols,
        right_cols,
        equi_pairs_sql,
        inequalities_sql,
        residual_on_sql,
        membership,
    )?);

    // Build immutable hash table once from `build_rows` (side 1 if local_is_left, else side 0).
    let build_side = usize::from(local_is_left);
    let probe_side = 1 - build_side;
    const END: usize = usize::MAX;
    let mut ht_index: HashMap<u64, usize> = HashMap::with_capacity(build_rows.len());
    let mut ht_next: Vec<usize> = Vec::with_capacity(build_rows.len());
    let mut build_owned: Vec<Row> = Vec::with_capacity(build_rows.len());
    for (idx, row) in build_rows.iter().enumerate() {
        let next = match_keys
            .hash(row, build_side)?
            .and_then(|h| ht_index.insert(h, idx))
            .unwrap_or(END);
        ht_next.push(next);
        build_owned.push(row.clone());
    }
    let build_empty = build_owned.is_empty();
    let ht = Arc::new((ht_index, ht_next, build_owned));
    let comp_agg = fused_agg.map(CompiledFusedAgg::compile).transpose()?.map(Arc::new);
    let null_pad: Arc<Vec<Datum>> = Arc::new(vec![Datum::Null; build_cols.len()]);

    // Decide whether to parallelize probe across K logical-prefix sub-ranges!
    let (sk, ek) = comp_scan.write_key_bounds(tid, primary.table_id)?;
    let perc = PercolatorStorage::new(engine.clone());
    let ranges = if matches!(scan_spec.access, CellAccess::Full)
        && sk < ek
        && engine.approx_range_entries(&sk, &ek) >= PARALLEL_PROBE_THRESHOLD
    {
        let workers = std::thread::available_parallelism()
            .map_or(2, |n| n.get())
            .clamp(2, 4);
        let splits = perc.split_mvcc_write_ranges(&sk, &ek, workers).await;
        if splits.len() > 1 {
            perc.check_range_read_locks(tid, primary.table_id, &sk, &ek, read_ts)
                .map_err(InputError::at(0))?;
            prof.scan_parallel_workers
                .fetch_add(splits.len() as u64, Ordering::Relaxed);
        }
        splits
    } else {
        vec![(sk, ek)]
    };

    let multi = ranges.len() > 1;
    let mut handles = Vec::with_capacity(ranges.len());
    for (r_start, r_end) in ranges {
        let eng = engine.clone();
        let sch = primary.clone();
        let scan_s = scan_spec.clone();
        let cscan = comp_scan.clone();
        let mk = match_keys.clone();
        let ht_c = ht.clone();
        let cagg = comp_agg.clone();
        let pad = null_pad.clone();
        let pr = prof.clone();
        let mut wb = budget.fork_worker(if multi { 4 } else { 1 });
        let fut = async move {
            let mut local_rows: Vec<Row> = Vec::new();
            let mut local_sink = cagg.as_deref().map(FusedAggSink::new);
            let check_locks = !multi;
            let range_opt = matches!(scan_s.access, CellAccess::Full)
                .then_some((r_start.as_ref(), r_end.as_ref()));
            stream_scan_range(
                &eng, &sch, tid, read_ts, &scan_s, &cscan, range_opt, check_locks, 0, &mut wb, &pr,
                |probe_row, b| {
                    let h = mk.hash(&probe_row, probe_side)?;
                    let mut i = h.and_then(|k| ht_c.0.get(&k).copied()).unwrap_or(END);
                    let mut matched = false;
                    let mut steps = 0usize;
                    while i != END {
                        let cand = &ht_c.2[i];
                        i = ht_c.1[i];
                        steps += 1;
                        if steps & 1023 == 0 {
                            b.check_deadline()?;
                        }
                        let (l, r) = if local_is_left {
                            (&probe_row, cand)
                        } else {
                            (cand, &probe_row)
                        };
                        if !mk.matches(l, r)? {
                            continue;
                        }
                        matched = true;
                        match kind {
                            CellJoinKind::Semi | CellJoinKind::Anti => break,
                            CellJoinKind::Inner | CellJoinKind::Left | CellJoinKind::Right => {
                                let joined = [&l[..], &r[..]].concat();
                                if let Some(ref mut sink) = local_sink {
                                    sink.feed(&joined, b)?;
                                } else {
                                    b.charge_row(&joined)?;
                                    local_rows.push(joined);
                                }
                            }
                        }
                    }
                    match kind {
                        CellJoinKind::Semi => {
                            if matched && (!membership || h.is_some()) {
                                if let Some(ref mut sink) = local_sink {
                                    sink.feed(&probe_row, b)?;
                                } else {
                                    b.charge_row(&probe_row)?;
                                    local_rows.push(probe_row);
                                }
                            }
                        }
                        CellJoinKind::Anti => {
                            if !matched && (!membership || build_empty || (!right_has_null && h.is_some())) {
                                if let Some(ref mut sink) = local_sink {
                                    sink.feed(&probe_row, b)?;
                                } else {
                                    b.charge_row(&probe_row)?;
                                    local_rows.push(probe_row);
                                }
                            }
                        }
                        CellJoinKind::Left if local_is_left && !matched => {
                            let joined = [&probe_row[..], &pad[..]].concat();
                            if let Some(ref mut sink) = local_sink {
                                sink.feed(&joined, b)?;
                            } else {
                                b.charge_row(&joined)?;
                                local_rows.push(joined);
                            }
                        }
                        CellJoinKind::Right if !local_is_left && !matched => {
                            let joined = [&pad[..], &probe_row[..]].concat();
                            if let Some(ref mut sink) = local_sink {
                                sink.feed(&joined, b)?;
                            } else {
                                b.charge_row(&joined)?;
                                local_rows.push(joined);
                            }
                        }
                        _ => {}
                    }
                    Ok(true)
                },
            )
            .await?;
            Ok::<_, InputError>((local_rows, local_sink.map(FusedAggSink::into_batch)))
        };
        if multi {
            handles.push(tokio::spawn(fut));
        } else {
            let (rows, batch_opt) = fut.await?;
            if let Some(batch) = batch_opt {
                return Ok(CellTaskOutput::PartialAgg {
                    batch,
                    profile: prof.snapshot(),
                });
            }
            return Ok(CellTaskOutput::Rows {
                cols: out_cols,
                rows,
                profile: prof.snapshot(),
            });
        }
    }

    let mut all_rows = Vec::new();
    let mut all_batches = Vec::with_capacity(handles.len());
    for h in handles {
        let (rows, batch_opt) = h
            .await
            .map_err(|e| DbError::Internal(format!("parallel BroadcastHashJoin worker panicked: {e}")))??;
        if let Some(b) = batch_opt {
            all_batches.push(b);
        } else {
            all_rows.extend(rows);
        }
    }
    if let Some(ref cagg) = comp_agg {
        let merged = merge_cell_fused_batches(cagg, all_batches, budget)?;
        return Ok(CellTaskOutput::PartialAgg {
            batch: merged,
            profile: prof.snapshot(),
        });
    }
    Ok(CellTaskOutput::Rows {
        cols: out_cols,
        rows: all_rows,
        profile: prof.snapshot(),
    })
}

#[allow(clippy::too_many_arguments)]
async fn exec_colocated_join(
    engine: &Arc<dyn StorageEngine>,
    left_schema: &TableSchema,
    right_schema: &TableSchema,
    tid: TenantId,
    read_ts: u64,
    left_scan: &CellScanSpec,
    comp_left: &CompiledCellScan,
    right_scan: &CellScanSpec,
    kind: CellJoinKind,
    equi_pairs_sql: &[(String, String)],
    inequalities_sql: &[(String, String)],
    residual_on_sql: Option<&str>,
    membership: bool,
    fused_agg: Option<&FusedAggSpec>,
    budget: &mut CellBudget,
    prof: &QueryProfileCounters,
) -> Result<CellTaskOutput, InputError> {
    let comp_right = CompiledCellScan::compile(right_schema, right_scan)?;
    let left_cols = comp_left.out_cols.as_slice();
    let right_cols = comp_right.out_cols.as_slice();
    let is_semi_anti = matches!(kind, CellJoinKind::Semi | CellJoinKind::Anti);
    let mut out_cols = left_cols.to_vec();
    if !is_semi_anti {
        out_cols.extend_from_slice(right_cols);
    }

    let mk = MatchKeys::compile(
        left_cols,
        right_cols,
        equi_pairs_sql,
        inequalities_sql,
        residual_on_sql,
        membership,
    )?;

    // Choose build side: build the smaller table (by approximate entries) whenever join semantics allow
    // (Inner allows either side; Left/Semi/Anti build right and stream-probe left; Right builds left).
    let (l_sk, l_ek) = comp_left.write_key_bounds(tid, left_schema.table_id)?;
    let (r_sk, r_ek) = comp_right.write_key_bounds(tid, right_schema.table_id)?;
    let l_est = engine.approx_range_entries(&l_sk, &l_ek);
    let r_est = engine.approx_range_entries(&r_sk, &r_ek);
    let build_left = match kind {
        CellJoinKind::Inner => l_est < r_est,
        CellJoinKind::Right => true,
        CellJoinKind::Left | CellJoinKind::Semi | CellJoinKind::Anti => false,
    };

    const END: usize = usize::MAX;
    let mut ht_index: HashMap<u64, usize> = HashMap::new();
    let mut ht_rows: Vec<(Row, usize)> = Vec::new();
    let mut right_has_null = false;

    if build_left {
        stream_scan_range(
            engine, left_schema, tid, read_ts, left_scan, comp_left, None, true, 0, budget, prof,
            |row, b| {
                b.charge_row(&row)?;
                let idx = ht_rows.len();
                let next = mk
                    .hash(&row, 0)?
                    .and_then(|h| ht_index.insert(h, idx))
                    .unwrap_or(END);
                ht_rows.push((row, next));
                Ok(true)
            },
        )
        .await?;
    } else {
        stream_scan_range(
            engine, right_schema, tid, read_ts, right_scan, &comp_right, None, true, 1, budget, prof,
            |row, b| {
                b.charge_row(&row)?;
                let h = mk.hash(&row, 1)?;
                if membership && h.is_none() {
                    right_has_null = true;
                }
                let idx = ht_rows.len();
                let next = h.and_then(|k| ht_index.insert(k, idx)).unwrap_or(END);
                ht_rows.push((row, next));
                Ok(true)
            },
        )
        .await?;
    }

    let build_empty = ht_rows.is_empty();
    let comp_agg = fused_agg.map(CompiledFusedAgg::compile).transpose()?;
    let mut agg_sink = comp_agg.as_ref().map(FusedAggSink::new);
    let mut out_rows = Vec::new();
    let pad_left = vec![Datum::Null; left_cols.len()];
    let pad_right = vec![Datum::Null; right_cols.len()];

    // Short-circuit empty inner / semi / NOT IN-with-NULL before scanning the probe table!
    let skip_probe = (kind == CellJoinKind::Inner && build_empty)
        || (kind == CellJoinKind::Semi && build_empty)
        || (membership && kind == CellJoinKind::Anti && right_has_null);

    if !skip_probe {
        let (probe_schema, probe_spec, probe_comp, probe_side, probe_input_idx) = if build_left {
            (right_schema, right_scan, &comp_right, 1usize, 1usize)
        } else {
            (left_schema, left_scan, comp_left, 0usize, 0usize)
        };
        stream_scan_range(
            engine, probe_schema, tid, read_ts, probe_spec, probe_comp, None, true, probe_input_idx, budget, prof,
            |probe_row, b| {
                let h = mk.hash(&probe_row, probe_side)?;
                let mut i = h.and_then(|k| ht_index.get(&k).copied()).unwrap_or(END);
                let mut matched = false;
                let mut steps = 0usize;
                while i != END {
                    let (cand, next) = &ht_rows[i];
                    i = *next;
                    steps += 1;
                    if steps & 1023 == 0 {
                        b.check_deadline()?;
                    }
                    let (l, r) = if build_left {
                        (cand, &probe_row)
                    } else {
                        (&probe_row, cand)
                    };
                    if !mk.matches(l, r)? {
                        continue;
                    }
                    matched = true;
                    match kind {
                        CellJoinKind::Semi | CellJoinKind::Anti => break,
                        CellJoinKind::Inner | CellJoinKind::Left | CellJoinKind::Right => {
                            let joined = [&l[..], &r[..]].concat();
                            if let Some(ref mut sink) = agg_sink {
                                sink.feed(&joined, b)?;
                            } else {
                                b.charge_row(&joined)?;
                                out_rows.push(joined);
                            }
                        }
                    }
                }
                match kind {
                    CellJoinKind::Semi => {
                        if matched && (!membership || h.is_some()) {
                            if let Some(ref mut sink) = agg_sink {
                                sink.feed(&probe_row, b)?;
                            } else {
                                b.charge_row(&probe_row)?;
                                out_rows.push(probe_row);
                            }
                        }
                    }
                    CellJoinKind::Anti => {
                        if !matched && (!membership || build_empty || (!right_has_null && h.is_some())) {
                            if let Some(ref mut sink) = agg_sink {
                                sink.feed(&probe_row, b)?;
                            } else {
                                b.charge_row(&probe_row)?;
                                out_rows.push(probe_row);
                            }
                        }
                    }
                    CellJoinKind::Left if !build_left && !matched => {
                        let joined = [&probe_row[..], &pad_right[..]].concat();
                        if let Some(ref mut sink) = agg_sink {
                            sink.feed(&joined, b)?;
                        } else {
                            b.charge_row(&joined)?;
                            out_rows.push(joined);
                        }
                    }
                    CellJoinKind::Right if build_left && !matched => {
                        let joined = [&pad_left[..], &probe_row[..]].concat();
                        if let Some(ref mut sink) = agg_sink {
                            sink.feed(&joined, b)?;
                        } else {
                            b.charge_row(&joined)?;
                            out_rows.push(joined);
                        }
                    }
                    _ => {}
                }
                Ok(true)
            },
        )
        .await?;
    }

    if let Some(sink) = agg_sink {
        return Ok(CellTaskOutput::PartialAgg {
            batch: sink.into_batch(),
            profile: prof.snapshot(),
        });
    }
    Ok(CellTaskOutput::Rows {
        cols: out_cols,
        rows: out_rows,
        profile: prof.snapshot(),
    })
}
