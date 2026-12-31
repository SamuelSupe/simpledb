//! Stage 3: Unified, Versioned, Bounded `CellTask` Coprocessor.
//!
//! Single composable, memory- and timeout-bounded Cell execution pipeline supporting:
//! - Full / PK-range scan with Stage 2 raw-byte prefilter, Stage 4 ZoneMaps, and intra-Cell parallelism
//! - Routed `BatchKeys` multi-point PK lookup (`PercolatorStorage::mvcc_multi_get`)
//! - `RuntimeFilter` pushdown (`ExactI64`, `ExactStrBin`, `Bloom64`) with strict EqKey domain safety
//! - `BroadcastHashJoin` & `ColocatedJoin` (unified zero-alloc probe/emit loop)
//! - `StreamingGroupAgg` (O(1) RAM ordered PK-prefix `GROUP BY` + early `HAVING`)
//! - `FusedPartialAgg` (reusing `partial_agg::GroupTable` on top of scan or join)
//! - `TopN` (strictly memory- and row-bounded partial sort releasing evicted row bytes)

use crate::collated_ops::{EvalStep, PredStep};
use crate::dist_cell::{CellBudget, MAX_DIST_CELL_ROWS, cmp_keys, join::JoinScan, sort_and_slice_collated_nf};
use crate::dist_plan as dp;
use crate::expr::{self as ex, CompiledPred, EqKey, RowScope};
use crate::parser::format_mysql_node as fmt_sql;
use crate::partial_agg::{AccState, GroupTable, PartialAggBatch, PartialAggItem, PartialAggPlan, PartialAggState};
use crate::qos::{QueryProfileCounters, QueryProfileSnapshot, QueryQos, approx_row_bytes};
use crate::rel_plan::{RelCol, RelTable, batch::MatchKeys, eval_rel_select};
use crate::row_io::{parse_single_expr, populate_generated_columns};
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

mod compound;
pub use compound::build_bytes as compound_build_bytes;
mod fast_bcast;
pub use fast_bcast::try_exec_router_int_join_agg;
mod peer_groups;
mod selection;
pub(crate) mod scheduler;

pub const CELL_TASK_VERSION: u16 = 1;
pub const MAX_BROADCAST_BUILD_BYTES: u64 = 16 << 20;
pub const MAX_BROADCAST_BUILD_ROWS: usize = 120_000;

/// Ordinary broadcast retains a hash-table entry in addition to each row.
pub fn broadcast_build_bytes(row_bytes: u64, rows: usize) -> u64 {
    row_bytes.saturating_add((rows as u64).saturating_mul(32))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CompactBroadcastMap {
    Empty,
    /// Dense lookup array `slots[key - min_key] = dict_id + 1` (0 = absent).
    DenseU16 { min_key: i64, slots: Vec<u16> },
    /// Sorted unique `(keys[i], gids[i])` for sparse key ranges.
    SparseU16 { keys: Vec<i64>, gids: Vec<u16> },
}

pub fn compact_broadcast_bytes(dict: &[Vec<Datum>], map: &CompactBroadcastMap) -> u64 {
    let dict_bytes: u64 = dict.iter().map(|r| approx_row_bytes(r)).sum();
    let map_bytes: u64 = match map {
        CompactBroadcastMap::Empty => 0,
        CompactBroadcastMap::DenseU16 { slots, .. } => (slots.len() as u64).saturating_mul(4),
        CompactBroadcastMap::SparseU16 { keys, .. } => (keys.len() as u64).saturating_mul(32),
    };
    dict_bytes.saturating_add(map_bytes).saturating_add(1024)
}

pub const MAX_RUNTIME_FILTER_KEYS: usize = 65_536;
pub const MAX_BATCH_LOOKUP_KEYS: usize = 8_192;
const PARALLEL_PROBE_THRESHOLD: u64 = 16_384;
const END: usize = usize::MAX;

// A distinct internal refusal keeps the v1 wire shape. Only this condition allows
// the Router to abandon the unary task. Tenant/node limits and timeouts propagate.
const PAGED_JOIN: &str = "cell join requires paged input";

pub fn paged_join_refusal() -> DbError {
    DbError::QueryLimitExceeded(PAGED_JOIN.to_owned())
}

pub fn needs_paged_join(err: &DbError) -> bool {
    matches!(err, DbError::QueryLimitExceeded(reason) if reason == PAGED_JOIN)
}

#[inline]
fn charge_join_row(b: &mut CellBudget, row: &[Datum]) -> DbResult<()> {
    b.charge_row_with_limit_reason(row, Some(PAGED_JOIN))
}

/// Soundness guard (Bug B7): returns true iff build datum `d` belongs to the SAME `EqKey`
/// equivalence domain as probe column type `probe_dt` under `coll`, guaranteeing zero false negatives:
/// `cmp_datum_collation(probe_val, d, coll) == Equal ==> EqKey(probe_val, coll) == EqKey(d, coll)`.
#[inline]
pub fn rf_datum_compatible(probe_dt: &DataType, coll: Collation, d: &Datum) -> bool {
    match probe_dt {
        DataType::TinyInt
        | DataType::SmallInt
        | DataType::Int
        | DataType::BigInt
        | DataType::UnsignedTinyInt
        | DataType::UnsignedSmallInt
        | DataType::UnsignedInt
        | DataType::UnsignedBigInt
        | DataType::Float
        | DataType::Double
        | DataType::Decimal { .. }
        | DataType::Boolean => matches!(
            d,
            Datum::Bool(_)
                | Datum::Int64(_)
                | Datum::UInt64(_)
                | Datum::Float64(_)
                | Datum::Decimal(_)
                | Datum::WideDecimal(_)
        ),
        DataType::Date => matches!(d, Datum::Date(_)),
        DataType::Timestamp => matches!(d, Datum::Timestamp(_)),
        DataType::Varchar(_) | DataType::Text => matches!(d, Datum::String(_)),
        DataType::Blob => !coll.normalizes_keys() && matches!(d, Datum::Bytes(_)),
        _ => false,
    }
}

/// Compact runtime filter pushed from a smaller join build side into a probe table Cell scan.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RuntimeFilter {
    /// Exact sorted deduplicated `i64` set checked directly on raw SST bytes before row decode.
    ExactI64 { col_idx: usize, sorted_keys: Vec<i64> },
    /// Exact sorted deduplicated binary UTF-8 strings checked directly on raw SST bytes.
    ExactStrBin { col_idx: usize, sorted_keys: Vec<String> },
    /// Exact sorted deduplicated ASCII strings checked directly on raw SST bytes under CI/PAD collations.
    ExactStrCi {
        col_idx: usize,
        ascii_ci: bool,
        pad_space: bool,
        sorted_norm_keys: Vec<String>,
    },
    /// Bounded 64-bit word Bloom filter over `EqKey` hash (zero false negatives for compatible domains).
    Bloom64 { col_idx: usize, coll: Collation, mask: u64, words: Vec<u64>, k: u8 },
}

fn dedup_capped<T: Ord>(v: &mut Vec<T>) -> bool {
    v.sort_unstable();
    v.dedup();
    v.len() <= MAX_RUNTIME_FILTER_KEYS
}

impl RuntimeFilter {
    /// Build a runtime filter from non-null `Datum` keys targeting `col_idx` of `schema`.
    /// Returns `None` if ANY build datum crosses an incompatible `EqKey` domain (Bug B7 fix)
    /// or if cardinality exceeds `MAX_RUNTIME_FILTER_KEYS`.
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
        let mut all_keys = Vec::new();
        for d in keys {
            if d.is_null() {
                continue;
            }
            if !rf_datum_compatible(&col.data_type, coll, &d) {
                return None;
            }
            all_keys.push(d);
        }
        if all_keys.is_empty() {
            return None;
        }

        // Fast exact raw-byte variants when probe + build types match tightly.
        if matches!(col.data_type, DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt) {
            let mut ints = Vec::with_capacity(all_keys.len().min(MAX_RUNTIME_FILTER_KEYS));
            let mut all_i64 = true;
            for d in &all_keys {
                match *d {
                    Datum::Int64(v) => ints.push(v),
                    Datum::UInt64(u) => if let Ok(v) = i64::try_from(u) { ints.push(v); } else { all_i64 = false; break; },
                    _ => { all_i64 = false; break; }
                }
                if ints.len() > MAX_RUNTIME_FILTER_KEYS * 2 && !dedup_capped(&mut ints) {
                    return None;
                }
            }
            if all_i64 {
                return dedup_capped(&mut ints).then_some(Self::ExactI64 { col_idx, sorted_keys: ints });
            }
        }
        if matches!(col.data_type, DataType::Varchar(_) | DataType::Text) && coll != Collation::GbkChineseCi {
            let ascii_ci = coll.is_case_insensitive();
            let pad_space = coll.pad_space();
            if !ascii_ci && !pad_space {
                let mut strs = Vec::with_capacity(all_keys.len().min(MAX_RUNTIME_FILTER_KEYS));
                for d in all_keys {
                    let Datum::String(s) = d else { return None };
                    strs.push(s);
                    if strs.len() > MAX_RUNTIME_FILTER_KEYS * 2 && !dedup_capped(&mut strs) {
                        return None;
                    }
                }
                return dedup_capped(&mut strs).then_some(Self::ExactStrBin { col_idx, sorted_keys: strs });
            }
            if all_keys.iter().all(|d| matches!(d, Datum::String(s) if !ascii_ci || s.is_ascii())) {
                let mut strs = Vec::with_capacity(all_keys.len().min(MAX_RUNTIME_FILTER_KEYS));
                for d in &all_keys {
                    let Datum::String(s) = d else { return None };
                    let trimmed = if pad_space { s.trim_end_matches(' ') } else { s.as_str() };
                    let norm = if ascii_ci { trimmed.to_ascii_uppercase() } else { trimmed.to_owned() };
                    strs.push(norm);
                    if strs.len() > MAX_RUNTIME_FILTER_KEYS * 2 && !dedup_capped(&mut strs) {
                        return None;
                    }
                }
                if dedup_capped(&mut strs) {
                    return Some(Self::ExactStrCi {
                        col_idx,
                        ascii_ci,
                        pad_space,
                        sorted_norm_keys: strs,
                    });
                }
            }
        }

        // Domain-verified Bloom64 over EqKey hashes.
        if coll == Collation::GbkChineseCi {
            return None;
        }
        let mut hashes = Vec::with_capacity(all_keys.len().min(MAX_RUNTIME_FILTER_KEYS));
        for d in &all_keys {
            let mut h = DefaultHasher::new();
            EqKey::from_datum(d, coll).hash(&mut h);
            hashes.push(h.finish());
            if hashes.len() > MAX_RUNTIME_FILTER_KEYS * 2 && !dedup_capped(&mut hashes) {
                return None;
            }
        }
        if !dedup_capped(&mut hashes) {
            return None;
        }
        let bits = (hashes.len().max(64) * 10).next_power_of_two().min(1 << 20);
        let (mut words, mask, k) = (vec![0u64; bits / 64], (bits - 1) as u64, 3u8);
        for h in hashes {
            let (h1, h2) = (h, h.rotate_right(32) | 1);
            for i in 0..k as u64 {
                let bit = h1.wrapping_add(i.wrapping_mul(h2)) & mask;
                words[(bit >> 6) as usize] |= 1u64 << (bit & 63);
            }
        }
        Some(Self::Bloom64 { col_idx, coll, mask, words, k })
    }

    pub fn col_idx(&self) -> usize {
        match self {
            Self::ExactI64 { col_idx, .. }
            | Self::ExactStrBin { col_idx, .. }
            | Self::ExactStrCi { col_idx, .. }
            | Self::Bloom64 { col_idx, .. } => *col_idx,
        }
    }

    pub fn to_raw_pred(&self) -> Option<RawColPred> {
        match self {
            Self::ExactI64 { col_idx, sorted_keys } => Some(RawColPred {
                col_idx: *col_idx,
                cond: RawPredCond::I64In(sorted_keys.clone()),
            }),
            Self::ExactStrBin { col_idx, sorted_keys } if sorted_keys.len() <= 512 => Some(RawColPred {
                col_idx: *col_idx,
                cond: RawPredCond::StrIn { vals: sorted_keys.clone(), ascii_ci: false, pad_space: false },
            }),
            Self::ExactStrCi { col_idx, ascii_ci, pad_space, sorted_norm_keys } if sorted_norm_keys.len() <= 512 => Some(RawColPred {
                col_idx: *col_idx,
                cond: RawPredCond::StrIn {
                    vals: sorted_norm_keys.clone(),
                    ascii_ci: *ascii_ci,
                    pad_space: *pad_space,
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
            Self::ExactStrCi { col_idx, ascii_ci, pad_space, sorted_norm_keys } => match row.get(*col_idx) {
                Some(Datum::String(s)) => {
                    if *ascii_ci && !s.is_ascii() {
                        return true;
                    }
                    let trimmed = if *pad_space { s.trim_end_matches(' ') } else { s.as_str() };
                    if *ascii_ci {
                        sorted_norm_keys
                            .binary_search_by(|k| {
                                for (kb, sb) in k.bytes().zip(trimmed.bytes()) {
                                    let ord = kb.cmp(&sb.to_ascii_uppercase());
                                    if ord != std::cmp::Ordering::Equal {
                                        return ord;
                                    }
                                }
                                k.len().cmp(&trimmed.len())
                            })
                            .is_ok()
                    } else {
                        sorted_norm_keys.binary_search_by(|k| k.as_str().cmp(trimmed)).is_ok()
                    }
                }
                Some(Datum::Null) | None => false,
                _ => true,
            },
            Self::Bloom64 { col_idx, coll, mask, words, k } => {
                let Some(d) = row.get(*col_idx) else { return false };
                if d.is_null() {
                    return false;
                }
                let mut h = DefaultHasher::new();
                EqKey::from_datum(d, *coll).hash(&mut h);
                let hash = h.finish();
                let (h1, h2) = (hash, hash.rotate_right(32) | 1);
                (0..(*k).min(16) as u64).all(|i| {
                    let bit = h1.wrapping_add(i.wrapping_mul(h2)) & *mask;
                    words
                        .get((bit >> 6) as usize)
                        .is_some_and(|w| (*w & (1u64 << (bit & 63))) != 0)
                })
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CellAccess {
    Full,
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
                Ok(RelCol { alias: Some(self.alias.clone()), name: c.name.clone(), data_type: c.data_type.clone(), collation: c.collation })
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FusedAggSpec {
    pub input_cols: Vec<RelCol>,
    pub where_sql: Option<String>,
    pub group_by_sql: Vec<String>,
    pub agg_items: Vec<PartialAggItem>,
    /// Collision-free synthetic column prefix (Bug B9 fix; empty defaults to `"__f"`).
    #[serde(default)]
    pub col_prefix: String,
}

impl FusedAggSpec {
    #[inline]
    pub fn eff_prefix(&self) -> &str {
        if self.col_prefix.is_empty() { "__f" } else { &self.col_prefix }
    }
}

#[derive(Debug, Clone)]
pub struct FusedAggPlan {
    pub cell_spec: FusedAggSpec,
    pub post_query_sql: String,
    pub group_colls: Vec<Collation>,
    pub agg_colls: Vec<Collation>,
    pub post_input_cols: Vec<RelCol>,
}

fn default_true() -> bool {
    true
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
    StreamingGroupAgg {
        projected_group_cols: Vec<usize>,
        agg: FusedAggSpec,
        having_post_sql: Option<String>,
    },
    FusedPartialAgg(FusedAggSpec),
    TopN {
        order_by: Vec<(usize, bool, Option<bool>)>,
        limit: usize,
    },
    /// Collapse correlated self-semi/anti-join peer tests `(group = g, peer != p)` in
    /// complete, PK-ordered, co-partitioned groups.
    ///
    /// Defaults preserve backward wire compatibility with legacy Q21 payloads.
    PeerGroups {
        group: usize,
        peer: usize,
        predicate_sql: String,
        #[serde(default)]
        allowed: Option<Vec<i64>>,
        #[serde(default = "default_true")]
        require_other_peer: bool,
        #[serde(default = "default_true")]
        forbid_other_qualifying_peer: bool,
        #[serde(default)]
        qualifying_predicate_sql: Option<String>,
        #[serde(default)]
        require_predicate_sql: Option<String>,
        #[serde(default)]
        output_cols: Vec<usize>,
    },
    /// PAX-direct dictionary-encoded `(i64_key -> dict_group_id)` extraction for star-schema dimensions.
    CompactIntDimExtract {
        key_phys_col: usize,
        val_phys_cols: Vec<(usize, Collation)>,
    },
    /// Dictionary-encoded compact integer broadcast join fused with `FusedPartialAgg`.
    CompactIntBroadcastJoin {
        local_is_left: bool,
        build_cols: Vec<RelCol>,
        build_gb_cols: Vec<(usize, Collation)>,
        dict: Vec<Vec<Datum>>,
        map: CompactBroadcastMap,
        equi_pair_sql: (String, String),
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellTaskSpec {
    pub version: u16,
    pub scan: CellScanSpec,
    pub stages: Vec<CellStage>,
}

impl CellTaskSpec {
    /// True for narrow OLTP point-batch or bounded small-LIMIT leaf scans that should
    /// execute on the low-latency OLTP lane instead of contending for the heavy OLAP pool.
    pub fn is_lightweight_oltp(&self) -> bool {
        match (&self.scan.access, self.stages.as_slice()) {
            (CellAccess::BatchKeys(ks), []) if ks.len() <= 512 => true,
            (CellAccess::BatchKeys(ks), [CellStage::TopN { limit, .. }])
                if ks.len() <= 512 && *limit <= 512 =>
            {
                true
            }
            (_, [CellStage::TopN { limit, .. }]) if *limit <= 512 => true,
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CellTaskOutput {
    Rows { cols: Vec<RelCol>, rows: Vec<Row>, profile: QueryProfileSnapshot },
    PartialAgg { batch: PartialAggBatch, profile: QueryProfileSnapshot },
    CompactDim {
        dict: Vec<Vec<Datum>>,
        keys: Vec<i64>,
        gids: Vec<u16>,
        profile: QueryProfileSnapshot,
    },
}

// ---------------------------------------------------------------------------
// FusedAgg planner & Router merger (Bugs B8 & B9 fixed; reuses GroupTable!)
// ---------------------------------------------------------------------------

pub fn try_plan_fused_agg(
    input_cols: &[RelCol],
    query_sql: &str,
    scalars: &HashMap<String, Datum>,
) -> DbResult<Option<FusedAggPlan>> {
    let (stmt_arc, _) = dp::get_or_cache_stmt(query_sql, true)?;
    let Statement::Query(q_ref) = stmt_arc.as_ref() else { return Ok(None) };
    let mut query = q_ref.clone();
    crate::rel_plan::batch::substitute_scalars(&mut query, scalars);
    let SetExpr::Select(sel) = query.body.as_ref() else { return Ok(None) };
    if !dp::query_has_agg(sel) || crate::window::projection_has_window(&sel.projection) {
        return Ok(None);
    }
    let GroupByExpr::Expressions(gb_exprs, gb_mods) = &sel.group_by else { return Ok(None) };
    if !gb_mods.is_empty() {
        return Ok(None);
    }
    let scope = RelTable { cols: input_cols.to_vec(), rows: Vec::new() }.build_scope();

    // Synthesize collision-free prefix disjoint from all input_cols and SELECT aliases (Bug B9 fix).
    let mut used_names: Vec<String> = input_cols.iter().map(|c| c.name.to_ascii_lowercase()).collect();
    for item in &sel.projection {
        match item {
            SelectItem::ExprWithAlias { alias, .. } => used_names.push(alias.value.to_ascii_lowercase()),
            SelectItem::UnnamedExpr(Expr::Identifier(id)) => used_names.push(id.value.to_ascii_lowercase()),
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(ids)) => {
                if let Some(last) = ids.last() {
                    used_names.push(last.value.to_ascii_lowercase());
                }
            }
            SelectItem::UnnamedExpr(_) => {}
            _ => return Ok(None),
        }
    }
    let mut pfx = "__f".to_owned();
    let mut nonce = 0usize;
    while used_names.iter().any(|n| n.starts_with(&format!("{pfx}grp_")) || n.starts_with(&format!("{pfx}agg_"))) {
        nonce += 1;
        pfx = format!("__f{nonce}_");
    }

    // 1. Collect all aggregate ops across SELECT, HAVING, ORDER BY.
    let (mut agg_items, mut agg_colls, mut bad) = (Vec::new(), Vec::new(), false);
    let mut collect_aggs = |expr: &Expr| {
        let _ = visit_expressions(expr, |sub| {
            if let Expr::Function(f) = sub {
                if f.over.is_some() {
                    bad = true;
                    return ControlFlow::Break(());
                }
                if ex::is_agg_fn_name(&ex::object_name_last(&f.name).to_ascii_uppercase()) {
                    let Some(op) = dp::parse_agg_op(f) else {
                        bad = true;
                        return ControlFlow::Break(());
                    };
                    if let Some(esql) = op.expr_sql()
                        && let Ok(inner) = parse_single_expr(esql)
                    {
                        let _ = visit_expressions(inner.as_ref(), |s2| {
                            if let Expr::Function(f2) = s2
                                && ex::is_agg_fn_name(&ex::object_name_last(&f2.name).to_ascii_uppercase())
                            {
                                bad = true;
                                return ControlFlow::Break(());
                            }
                            ControlFlow::<()>::Continue(())
                        });
                    }
                    if !agg_items.iter().any(|it: &PartialAggItem| it.op == op) {
                        let coll = op
                            .expr_sql()
                            .and_then(|s| parse_single_expr(s).ok())
                            .map_or(Collation::Utf8mb4Bin, |e| ex::expr_collation(&e, &scope));
                        agg_items.push(PartialAggItem { out_name: format!("{pfx}agg_{}", agg_items.len()), op });
                        agg_colls.push(coll);
                    }
                }
            }
            ControlFlow::<()>::Continue(())
        });
    };
    for item in &sel.projection {
        if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } = item {
            collect_aggs(e);
        }
    }
    if let Some(ref h) = sel.having { collect_aggs(h); }
    if let Some(ref ob) = query.order_by && let ast::OrderByKind::Expressions(es) = &ob.kind {
        for o in es { collect_aggs(&o.expr); }
    }
    if bad || agg_items.is_empty() {
        return Ok(None);
    }

    let group_by_sql: Vec<String> = gb_exprs.iter().map(fmt_sql).collect();
    let group_colls: Vec<Collation> = gb_exprs.iter().map(|e| ex::expr_collation(e, &scope)).collect();
    let group_col_indices: Vec<Option<usize>> = gb_exprs.iter().map(|e| ex::try_resolve_col(e, &scope)).collect();

    let rewrite_expr = |e: &mut Expr| {
        let _ = visit_expressions_mut(e, |sub| {
            if let Expr::Function(f) = sub
                && let Some(op) = dp::parse_agg_op(f)
                && let Some(ai) = agg_items.iter().position(|it| it.op == op)
            {
                *sub = Expr::Identifier(Ident::new(format!("{pfx}agg_{ai}")));
            } else if let Some(ci) = ex::try_resolve_col(sub, &scope)
                && let Some(gi) = group_col_indices.iter().position(|g| *g == Some(ci))
            {
                *sub = Expr::Identifier(Ident::new(format!("{pfx}grp_{gi}")));
            } else if !matches!(sub, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                let fs = fmt_sql(sub);
                if let Some(gi) = group_by_sql.iter().position(|gs| gs.eq_ignore_ascii_case(&fs)) {
                    *sub = Expr::Identifier(Ident::new(format!("{pfx}grp_{gi}")));
                }
            }
            ControlFlow::<()>::Continue(())
        });
    };

    let mut post_query = query.clone();
    let SetExpr::Select(post_sel) = post_query.body.as_mut() else { unreachable!() };
    let where_sql = post_sel.selection.take().map(|e| fmt_sql(&e));
    // Track alias -> rewritten expression (Option::None marks ambiguous duplicate aliases) for HAVING expansion (Bug B8).
    // Track explicit `AS alias` names separately so `ORDER BY <alias>` does not rewrite to a shadowed input column.
    let mut alias_exprs: HashMap<String, Option<Expr>> = HashMap::new();
    let mut explicit_aliases: HashSet<String> = HashSet::new();
    for item in &mut post_sel.projection {
        match item {
            SelectItem::UnnamedExpr(e) => {
                let orig = match &*e {
                    Expr::Identifier(id) => id.value.clone(),
                    Expr::CompoundIdentifier(ids) => ids.last().map_or_else(|| fmt_sql(e), |i| i.value.clone()),
                    _ => fmt_sql(e),
                };
                rewrite_expr(e);
                let low = orig.to_ascii_lowercase();
                alias_exprs.entry(low).and_modify(|v| *v = None).or_insert_with(|| Some(e.clone()));
                *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: Ident::with_quote('`', orig) };
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                rewrite_expr(expr);
                let low = alias.value.to_ascii_lowercase();
                explicit_aliases.insert(low.clone());
                alias_exprs.entry(low).and_modify(|v| *v = None).or_insert_with(|| Some(expr.clone()));
            }
            _ => return Ok(None),
        }
    }
    if let Some(mut h) = post_sel.having.take() {
        rewrite_expr(&mut h);
        // Bug B8 fix: expand unambiguous SELECT aliases in HAVING into `{pfx}grp_*`/`{pfx}agg_*` before moving to WHERE!
        let _ = visit_expressions_mut(&mut h, |sub| {
            if let Expr::Identifier(id) = sub
                && let Some(Some(repl)) = alias_exprs.get(&id.value.to_ascii_lowercase())
            {
                *sub = match repl {
                    Expr::Identifier(_) => repl.clone(),
                    _ => Expr::Nested(Box::new(repl.clone())),
                };
            }
            ControlFlow::<()>::Continue(())
        });
        post_sel.selection = Some(h);
    }
    post_sel.group_by = GroupByExpr::Expressions(Vec::new(), Vec::new());
    if let Some(ref mut ob) = post_query.order_by && let ast::OrderByKind::Expressions(es) = &mut ob.kind {
        for o in es {
            if let Expr::Identifier(id) = &o.expr {
                let low = id.value.to_ascii_lowercase();
                if explicit_aliases.contains(&low) && alias_exprs.get(&low).is_some_and(Option::is_some) {
                    continue;
                }
            }
            rewrite_expr(&mut o.expr);
        }
    }

    // 3. Safety check: SELECT & moved HAVING (WHERE) may ONLY reference synthetic `{pfx}grp_*`/`{pfx}agg_*`!
    // ORDER BY may additionally reference unambiguous SELECT output aliases.
    let synth_allowed: HashSet<String> = (0..group_by_sql.len())
        .map(|i| format!("{pfx}grp_{i}"))
        .chain((0..agg_items.len()).map(|i| format!("{pfx}agg_{i}")))
        .collect();
    let mut order_allowed = synth_allowed.clone();
    order_allowed.extend(alias_exprs.keys().cloned());
    let has_stray = |e: &Expr, allowed: &HashSet<String>| -> bool {
        let mut stray = false;
        let _ = visit_expressions(e, |sub| match sub {
            Expr::CompoundIdentifier(_) => { stray = true; ControlFlow::Break(()) }
            Expr::Identifier(id) if !allowed.contains(&id.value.to_ascii_lowercase()) => {
                stray = true;
                ControlFlow::Break(())
            }
            _ => ControlFlow::<()>::Continue(()),
        });
        stray
    };
    let SetExpr::Select(ps) = post_query.body.as_ref() else { unreachable!() };
    if ps.projection.iter().any(|it| match it {
        SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr) => has_stray(expr, &synth_allowed),
        _ => true,
    }) || ps.selection.as_ref().is_some_and(|w| has_stray(w, &synth_allowed))
        || post_query.order_by.as_ref().is_some_and(|ob| match &ob.kind {
            ast::OrderByKind::Expressions(es) => es.iter().any(|o| has_stray(&o.expr, &order_allowed)),
            _ => true,
        })
    {
        return Ok(None);
    }

    let post_input_cols = build_post_input_cols(&pfx, &group_colls, &group_col_indices, input_cols, &agg_colls);
    Ok(Some(FusedAggPlan {
        cell_spec: FusedAggSpec { input_cols: input_cols.to_vec(), where_sql, group_by_sql, agg_items, col_prefix: pfx },
        post_query_sql: fmt_sql(&Statement::Query(post_query)),
        group_colls,
        agg_colls,
        post_input_cols,
    }))
}

fn build_post_input_cols(
    pfx: &str,
    group_colls: &[Collation],
    group_col_indices: &[Option<usize>],
    input_cols: &[RelCol],
    agg_colls: &[Collation],
) -> Vec<RelCol> {
    let mut cols = Vec::with_capacity(group_colls.len() + agg_colls.len());
    for (gi, &coll) in group_colls.iter().enumerate() {
        let dt = group_col_indices
            .get(gi)
            .and_then(|o| *o)
            .and_then(|ci| input_cols.get(ci))
            .map_or(DataType::Text, |c| c.data_type.clone());
        cols.push(RelCol { alias: None, name: format!("{pfx}grp_{gi}"), data_type: dt, collation: coll });
    }
    for (ai, &coll) in agg_colls.iter().enumerate() {
        cols.push(RelCol { alias: None, name: format!("{pfx}agg_{ai}"), data_type: DataType::Decimal { precision: 38, scale: 10 }, collation: coll });
    }
    cols
}

/// Extract Cell-safe `HAVING` predicate from `FusedAggPlan` when it references ONLY synthetic cols.
pub fn extract_safe_cell_having(plan: &FusedAggPlan) -> Option<String> {
    let (stmt, _) = dp::get_or_cache_stmt(&plan.post_query_sql, true).ok()?;
    let Statement::Query(q) = stmt.as_ref() else { return None };
    let SetExpr::Select(sel) = q.body.as_ref() else { return None };
    let w = sel.selection.as_ref()?;
    let pfx = plan.cell_spec.eff_prefix();
    let (gp, ap) = (format!("{pfx}grp_"), format!("{pfx}agg_"));
    let (n_grp, n_agg) = (plan.cell_spec.group_by_sql.len(), plan.cell_spec.agg_items.len());
    let mut ok = true;
    let _ = visit_expressions(w, |sub| {
        match sub {
            Expr::Identifier(id) => {
                let low = id.value.to_ascii_lowercase();
                let is_g = low.strip_prefix(&gp).and_then(|s| s.parse::<usize>().ok()).is_some_and(|i| i < n_grp);
                let is_a = low.strip_prefix(&ap).and_then(|s| s.parse::<usize>().ok()).is_some_and(|i| i < n_agg);
                if !is_g && !is_a {
                    ok = false;
                    return ControlFlow::Break(());
                }
            }
            Expr::CompoundIdentifier(_) => { ok = false; return ControlFlow::Break(()); }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    ok.then(|| fmt_sql(w))
}

/// Merge all Cells' `PartialAggBatch` outputs for a `FusedAggPlan` on the Router using `GroupTable`.
pub fn merge_fused_partial_agg(plan: &FusedAggPlan, batches: Vec<PartialAggBatch>, qos: &QueryQos) -> DbResult<RelTable> {
    let mut merger = FusedAggMerger::new(plan, qos);
    for b in batches {
        merger.merge(b)?;
    }
    merger.finish()
}

/// One merge per execution attempt. Dropping an unfinished attempt also returns
/// its group-table reservation before a paged fallback starts.
pub struct FusedAggMerger<'a> {
    plan: &'a FusedAggPlan,
    qos: &'a QueryQos,
    budget: CellBudget,
    groups: GroupTable,
}
impl Drop for FusedAggMerger<'_> {
    fn drop(&mut self) {
        std::mem::take(&mut self.budget).release_partition();
    }
}
impl<'a> FusedAggMerger<'a> {
    pub fn new(plan: &'a FusedAggPlan, qos: &'a QueryQos) -> Self {
        Self { plan, qos, budget: CellBudget::from_qos(qos), groups: GroupTable::new() }
    }
    pub fn merge(&mut self, batch: PartialAggBatch) -> DbResult<()> {
        let plan = self.plan;
        self.groups.merge_batch(batch, &plan.group_colls, &plan.agg_colls, &plan.cell_spec.agg_items, &mut self.budget).map(|_| ())
    }
    pub fn finish(mut self) -> DbResult<RelTable> {
        let (plan, qos) = (self.plan, self.qos);
        let mut entries = std::mem::take(&mut self.groups.entries);
        if entries.is_empty() && plan.cell_spec.group_by_sql.is_empty() {
            entries.push((Vec::new(), plan.cell_spec.agg_items.iter().map(|it| AccState::empty_for(&it.op)).collect()));
        }
        let rows = entries
            .into_iter()
            .map(|(gv, sts)| {
                let mut r = Vec::with_capacity(gv.len() + sts.len());
                r.extend(gv);
                for ((s, it), &c) in sts.into_iter().zip(&plan.cell_spec.agg_items).zip(&plan.agg_colls) {
                    r.push(s.finalize(&it.op, c));
                }
                r
            })
            .collect();
        drop(self);
        eval_rel_select(RelTable { cols: plan.post_input_cols.clone(), rows }, &plan.post_query_sql, &HashMap::new(), qos)
    }
}

// ---------------------------------------------------------------------------
// Compiled Cell-side FusedAgg & Scan helpers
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
        let scope = RelTable { cols: spec.input_cols.clone(), rows: Vec::new() }.build_scope();
        let where_pred = spec
            .where_sql
            .as_deref()
            .map(|w| -> DbResult<_> {
                let e = parse_single_expr(w)?;
                Ok((CompiledPred::try_compile(&e, &scope), e))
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
        Ok(Self { spec: spec.clone(), scope, where_pred, gb_steps, gb_colls, agg_steps, agg_colls })
    }

    #[inline]
    fn accept(&self, row: &[Datum]) -> DbResult<bool> {
        match &self.where_pred {
            Some((Some(cp), _)) => cp.eval(row),
            Some((None, e)) => ex::eval_predicate(e, row, &self.scope),
            None => Ok(true),
        }
    }

    fn feed_accs(&self, accs: &mut [AccState], row: &[Datum], budget: &mut CellBudget) -> DbResult<()> {
        for (st, (ae, &c)) in accs.iter_mut().zip(self.agg_steps.iter().zip(&self.agg_colls)) {
            match (ae, st) {
                (Some(ae), st) => st.feed(&ae.eval(row, &self.scope)?, c, budget)?,
                (None, AccState::Wire(PartialAggState::Count(n))) => *n += 1,
                _ => {}
            }
        }
        Ok(())
    }
}

struct FusedAggSink<'a> {
    comp: &'a CompiledFusedAgg,
    gtab: GroupTable,
    gv_buf: Vec<Datum>,
    gk_buf: Vec<EqKey>,
    rows_fed: u64,
}

impl<'a> FusedAggSink<'a> {
    fn new(comp: &'a CompiledFusedAgg) -> Self {
        Self {
            comp,
            gtab: GroupTable::new(),
            gv_buf: Vec::with_capacity(comp.gb_steps.len()),
            gk_buf: Vec::with_capacity(comp.gb_steps.len()),
            rows_fed: 0,
        }
    }

    #[inline]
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
        let accs = self.gtab.get_or_insert_items(
            &self.gv_buf,
            &mut self.gk_buf,
            &self.comp.gb_colls,
            &self.comp.spec.agg_items,
            budget,
        )?;
        self.comp.feed_accs(accs, row, budget)
    }

    fn into_batch(self) -> PartialAggBatch {
        self.gtab.into_batch(self.rows_fed)
    }
}

pub(crate) struct CompiledCellScan {
    compiled: crate::dist_cell::join::CompiledJoinScan,
    raw_rf_preds: Vec<RawColPred>,
    pax_raw_rf_preds: Vec<RawColPred>,
    dense_i64_rfs: Vec<fast_bcast::DenseI64Bitset>,
    raw_rf_max_col: usize,
    decoded_rfs: Vec<RuntimeFilter>,
    needed_mask: Option<Vec<bool>>,
    out_cols: Vec<RelCol>,
    has_virt: bool,
}

impl CompiledCellScan {
    fn compile(schema: &TableSchema, spec: &CellScanSpec) -> DbResult<Self> {
        let compiled = JoinScan::from_parts(spec.alias.clone(), spec.columns.clone(), spec.filters.clone()).compile(schema)?;
        let out_cols = spec.out_cols(schema)?;
        let has_virt = schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored));
        let (mut raw_rf_preds, mut pax_raw_rf_preds, mut dense_i64_rfs, mut decoded_rfs) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for rf in &spec.runtime_filters {
            if let RuntimeFilter::Bloom64 { mask, words, k, .. } = rf
                && (*k == 0 || *k > 16 || words.is_empty() || ((*mask >> 6) as usize) >= words.len())
            {
                return Err(DbError::Corruption("invalid runtime bloom64 filter parameters".into()));
            }
            if !has_virt && let Some(rp) = rf.to_raw_pred() {
                if let RuntimeFilter::ExactI64 { col_idx, sorted_keys } = rf
                    && let Some(bs) = fast_bcast::DenseI64Bitset::try_from_sorted(*col_idx, sorted_keys)
                {
                    dense_i64_rfs.push(bs);
                } else {
                    pax_raw_rf_preds.push(rp.clone());
                }
                raw_rf_preds.push(rp);
            } else {
                decoded_rfs.push(rf.clone());
            }
        }
        raw_rf_preds.sort_by_key(|p| p.col_idx);
        pax_raw_rf_preds.sort_by_key(|p| p.col_idx);
        let raw_rf_max_col = raw_rf_preds.last().map_or(0, |p| p.col_idx);
        let needed_mask = if has_virt {
            None
        } else {
            compiled.needed_mask().and_then(|base| {
                let mut m = base.to_vec();
                for rf in &decoded_rfs {
                    if let Some(slot) = m.get_mut(rf.col_idx()) {
                        *slot = true;
                    }
                }
                if m.iter().enumerate().any(|(ci, &req)| {
                    req && schema
                        .columns
                        .get(ci)
                        .is_some_and(|c| matches!(c.data_type, simpledb_common::DataType::Json))
                }) {
                    for pk_ci in schema.pk_col_indices() {
                        if let Some(slot) = m.get_mut(pk_ci) {
                            *slot = true;
                        }
                    }
                }
                m.iter().any(|&v| !v).then_some(m)
            })
        };
        Ok(Self {
            compiled,
            raw_rf_preds,
            pax_raw_rf_preds,
            dense_i64_rfs,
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
            if wk_lo > start { start = wk_lo; }
            if wk_hi < end { end = wk_hi; }
        }
        Ok((start, end))
    }

    /// Directly decode a single typed PAX cell into a `Datum` without row reconstruction.
    /// Returns `None` for `Generic` or invalid UTF-8 so caller falls back cleanly to exact scalar decode.
    #[inline]
    pub(crate) fn decode_pax_cell(pax: &simpledb_storage::PaxBlock, ci: usize, ri: usize) -> Option<Datum> {
        use simpledb_storage::PaxColKind;
        let m = pax.col_meta(ci)?;
        macro_rules! dec_fixed {
            ($w:expr, $make:expr) => {{
                let (_, bm, data) = pax.fixed_col_raw(ci)?;
                if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) { Some(Datum::Null) }
                else { Some($make(&data[ri * $w..(ri + 1) * $w])) }
            }};
        }
        match m.kind {
            PaxColKind::AllNull => Some(Datum::Null),
            PaxColKind::I64 => dec_fixed!(8, |s: &[u8]| Datum::Int64(i64::from_le_bytes(s.try_into().unwrap()))),
            PaxColKind::Date => dec_fixed!(4, |s: &[u8]| Datum::Date(i32::from_le_bytes(s.try_into().unwrap()))),
            PaxColKind::Timestamp => dec_fixed!(8, |s: &[u8]| Datum::Timestamp(i64::from_le_bytes(s.try_into().unwrap()))),
            PaxColKind::Decimal16 => {
                let (_, bm, data) = pax.fixed_col_raw(ci)?;
                if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                    Some(Datum::Null)
                } else {
                    let s = &data[ri * 16..(ri + 1) * 16];
                    if s[0] != 0 || s[1] != 0 || s[2] > 28 || (s[3] & 0x7f) != 0 {
                        return None;
                    }
                    Some(Datum::Decimal(simpledb_common::Decimal::deserialize(
                        s.try_into().unwrap(),
                    )))
                }
            }
            PaxColKind::Bool => dec_fixed!(1, |s: &[u8]| Datum::Bool(s[0] != 0)),
            PaxColKind::F64 => dec_fixed!(8, |s: &[u8]| Datum::Float64(f64::from_le_bytes(s.try_into().unwrap()))),
            PaxColKind::U64 => dec_fixed!(8, |s: &[u8]| Datum::UInt64(u64::from_le_bytes(s.try_into().unwrap()))),
            PaxColKind::Str => match pax.var_cell_at(ci, ri) {
                None => Some(Datum::Null),
                Some(b) => std::str::from_utf8(b).ok().map(|s| Datum::String(s.to_owned())),
            },
            PaxColKind::Bytes => Some(pax.var_cell_at(ci, ri).map_or(Datum::Null, |b| Datum::Bytes(Bytes::copy_from_slice(b)))),
            PaxColKind::Generic => None,
        }
    }

    /// Evaluate conjunctive `RawColPred`s directly on contiguous `PaxBlock` column arrays.
    /// Splits `rows` into `sel` (`ExactMatch`) and `fb` (`NeedsFallback`); returns `rejected_count`.
    pub(crate) fn filter_pax_preds(
        pax: &simpledb_storage::PaxBlock,
        preds: &[RawColPred],
        sel: &mut Vec<u32>,
        fb: &mut Vec<u32>,
    ) -> DbResult<usize> {
        use simpledb_common::codec::{RawPredCond as C, cell_tags};
        use simpledb_storage::PaxColKind;
        let corrupt = |ci: usize| DbError::Corruption(format!("PAX column {ci} metadata/payload mismatch"));
        let (start_n, fb_start) = (sel.len(), fb.len());
        macro_rules! filt_fixed {
            ($ci:expr, $w:expr, $ty:ty, $pred:expr) => {{
                let (_, bm, data) = pax.fixed_col_raw($ci).ok_or_else(|| corrupt($ci))?;
                let mut w = 0usize;
                for i in 0..sel.len() {
                    let ri = sel[i] as usize;
                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) { continue; }
                    let v = <$ty>::from_le_bytes(data[ri * $w..(ri + 1) * $w].try_into().unwrap());
                    if ($pred)(v) { sel[w] = sel[i]; w += 1; }
                }
                sel.truncate(w);
            }};
        }
        for pred in preds {
            if sel.is_empty() { break; }
            let ci = pred.col_idx;
            let Some(meta) = pax.col_meta(ci) else { fb.extend_from_slice(sel); sel.clear(); break; };
            match (meta.kind, &pred.cond) {
                (PaxColKind::AllNull, C::IsNull) => {}
                (PaxColKind::AllNull, _) => sel.clear(),
                (PaxColKind::Date, C::DateCmp(op, rhs)) => filt_fixed!(ci, 4, i32, |v: i32| op.matches_ord(v.cmp(rhs))),
                (PaxColKind::Date, C::DateBetween(lo, hi)) => filt_fixed!(ci, 4, i32, |v: i32| v >= *lo && v <= *hi),
                (PaxColKind::I64, C::I64Cmp(op, rhs)) => filt_fixed!(ci, 8, i64, |v: i64| op.matches_ord(v.cmp(rhs))),
                (PaxColKind::I64, C::I64Between(lo, hi)) => filt_fixed!(ci, 8, i64, |v: i64| v >= *lo && v <= *hi),
                (PaxColKind::I64 | PaxColKind::Date | PaxColKind::Timestamp | PaxColKind::Decimal16 | PaxColKind::Bool | PaxColKind::F64 | PaxColKind::U64, _) => {
                    let (kind, bm, data) = pax.fixed_col_raw(ci).ok_or_else(|| corrupt(ci))?;
                    let (tag, width) = match kind {
                        PaxColKind::I64 => (cell_tags::INT64, 8), PaxColKind::Date => (cell_tags::DATE, 4),
                        PaxColKind::Timestamp => (cell_tags::TIMESTAMP, 8), PaxColKind::Decimal16 => (cell_tags::DECIMAL, 16),
                        PaxColKind::Bool => (cell_tags::BOOL, 1), PaxColKind::F64 => (cell_tags::FLOAT64, 8),
                        PaxColKind::U64 => (cell_tags::UINT64, 8), _ => unreachable!(),
                    };
                    let mut w = 0usize;
                    for i in 0..sel.len() {
                        let ri = sel[i] as usize;
                        let m = if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                            cd::eval_raw_cell(cell_tags::NULL, &[], &pred.cond)
                        } else { cd::eval_raw_cell(tag, &data[ri * width..(ri + 1) * width], &pred.cond) };
                        match m {
                            cd::RawMatch::ExactMatch => { sel[w] = sel[i]; w += 1; }
                            cd::RawMatch::Reject => {}
                            cd::RawMatch::NeedsFallback => fb.push(sel[i]),
                        }
                    }
                    sel.truncate(w);
                }
                (PaxColKind::Str | PaxColKind::Bytes, _) => {
                    let (kind, bm, offs, payload) = pax.var_col_raw(ci).ok_or_else(|| corrupt(ci))?;
                    let tag = if kind == PaxColKind::Str { cell_tags::STRING } else { cell_tags::BYTES };
                    let mut w = 0usize;
                    for i in 0..sel.len() {
                        let ri = sel[i] as usize;
                        let m = if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                            cd::eval_raw_cell(cell_tags::NULL, &[], &pred.cond)
                        } else {
                            let s = u32::from_le_bytes(offs[ri * 4..ri * 4 + 4].try_into().unwrap()) as usize;
                            let e = u32::from_le_bytes(offs[(ri + 1) * 4..(ri + 2) * 4].try_into().unwrap()) as usize;
                            cd::eval_raw_cell(tag, &payload[s..e], &pred.cond)
                        };
                        match m {
                            cd::RawMatch::ExactMatch => { sel[w] = sel[i]; w += 1; }
                            cd::RawMatch::Reject => {}
                            cd::RawMatch::NeedsFallback => fb.push(sel[i]),
                        }
                    }
                    sel.truncate(w);
                }
                (PaxColKind::Generic, _) => { fb.extend_from_slice(sel); sel.clear(); }
            }
        }
        Ok(start_n - sel.len() - (fb.len() - fb_start))
    }

    /// Decode ONLY projected/needed columns for row `ri` directly from a `PaxBlock` without
    /// reconstructing full row bytes or touching unreferenced wide columns.
    #[inline]
    fn decode_pax_projected(
        &self,
        schema: &TableSchema,
        pax: &simpledb_storage::PaxBlock,
        ri: usize,
        row_buf: &mut Row,
    ) -> DbResult<Option<Option<Row>>> {
        if self.has_virt || pax.col_count() < schema.columns.len() {
            return Ok(None);
        }
        row_buf.resize(schema.columns.len(), Datum::Null);
        for ci in 0..schema.columns.len() {
            if self.needed_mask.as_deref().is_some_and(|m| !m[ci]) {
                continue;
            }
            let Some(d) = Self::decode_pax_cell(pax, ci, ri) else {
                return Ok(None);
            };
            row_buf[ci] = d;
        }
        for rf in &self.decoded_rfs {
            if !rf.test_decoded_row(row_buf) {
                return Ok(Some(None));
            }
        }
        self.compiled.project_out(row_buf).map(Some)
    }

    /// Finalize an already-decoded (and blob-resolved) row: virtual columns, decoded runtime
    /// filters, and output projection.
    #[inline]
    fn finish_decoded_row(
        &self,
        schema: &TableSchema,
        prof: &QueryProfileCounters,
        row_buf: &mut Row,
    ) -> DbResult<Option<Row>> {
        if self.has_virt {
            populate_generated_columns(schema, row_buf)?;
        }
        for rf in &self.decoded_rfs {
            if !rf.test_decoded_row(row_buf) {
                prof.runtime_filter_rejected.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
        }
        self.compiled.project_out(row_buf)
    }

    /// Zero-`Bytes` raw filter + runtime filter + pruned slice decode into reusable scratch + right-sized projection.
    /// If the row contains out-of-line `BlobRef`s, returns `Ok(None)` with `row_buf` and `blobs`
    /// populated so the async caller can resolve `DATA_TAG_BLOB` and call `finish_decoded_row`.
    #[inline]
    fn decode_and_filter(
        &self,
        schema: &TableSchema,
        raw: &[u8],
        prof: &QueryProfileCounters,
        row_buf: &mut Row,
        blobs: &mut Vec<(usize, cd::BlobRef)>,
    ) -> DbResult<Option<Row>> {
        blobs.clear();
        prof.scan_visible_rows.fetch_add(1, Ordering::Relaxed);
        if !self.has_virt {
            if !self.compiled.eval_raw(raw)? {
                prof.scan_prefilter_rejected.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
            if !self.raw_rf_preds.is_empty() && !eval_raw_row_preds(raw, &self.raw_rf_preds, self.raw_rf_max_col)? {
                prof.runtime_filter_rejected.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
        }
        prof.scan_decoded_rows.fetch_add(1, Ordering::Relaxed);
        cd::decode_row_into_slice(raw, schema.columns.len(), self.needed_mask.as_deref(), row_buf, blobs)?;
        row_buf.truncate(schema.columns.len());
        if !blobs.is_empty() {
            return Ok(None);
        }
        self.finish_decoded_row(schema, prof, row_buf)
    }
}

async fn resolve_row_blobs(
    engine: &Arc<dyn StorageEngine>,
    schema: &TableSchema,
    tid: TenantId,
    read_ts: u64,
    row_buf: &mut Row,
    blobs: &mut Vec<(usize, cd::BlobRef)>,
) -> DbResult<()> {
    if blobs.is_empty() {
        return Ok(());
    }
    let pk_suffix = crate::row_io::encode_table_pk_suffix(schema, row_buf);
    for (col_idx, bref) in blobs.drain(..) {
        let bk = cd::encode_blob_key(tid, schema.table_id, &pk_suffix, bref.col_id);
        let val = engine
            .get_raw(&bk, read_ts)
            .await?
            .map_or(Datum::Null, |b| Datum::Jsonb(simpledb_common::jsonb::Jsonb::from_trusted_bytes(b)));
        if col_idx < row_buf.len() {
            row_buf[col_idx] = val;
        }
    }
    Ok(())
}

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
    on_row: F,
) -> Result<(), InputError>
where
    F: FnMut(Row, &mut CellBudget) -> DbResult<bool> + Send,
{
    stream_scan_range_opts(
        engine, schema, tid, read_ts, scan_spec, compiled, range, check_locks, false, input_idx, budget, prof, on_row,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn stream_scan_range_opts<F>(
    engine: &Arc<dyn StorageEngine>,
    schema: &TableSchema,
    tid: TenantId,
    read_ts: u64,
    scan_spec: &CellScanSpec,
    compiled: &CompiledCellScan,
    range: Option<(&[u8], &[u8])>,
    check_locks: bool,
    unordered: bool,
    input_idx: usize,
    budget: &mut CellBudget,
    prof: &QueryProfileCounters,
    mut on_row: F,
) -> Result<(), InputError>
where
    F: FnMut(Row, &mut CellBudget) -> DbResult<bool> + Send,
{
    let perc = PercolatorStorage::new(engine.clone());
    let mut row_buf = Vec::with_capacity(schema.columns.len());
    let mut blobs = Vec::new();
    match &scan_spec.access {
        CellAccess::BatchKeys(keys) => {
            if keys.len() > MAX_BATCH_LOOKUP_KEYS {
                return Err(DbError::QueryLimitExceeded(format!("CellTask BatchKeys limit exceeded ({MAX_BATCH_LOOKUP_KEYS})")).into());
            }
            prof.batch_key_lookups.fetch_add(keys.len() as u64, Ordering::Relaxed);
            let vals = perc.mvcc_multi_get(tid, schema.table_id, keys, read_ts).await.map_err(InputError::at(input_idx))?;
            for (i, opt) in vals.into_iter().enumerate() {
                budget.tick(i)?;
                if let Some(raw) = opt {
                    let row_opt = match compiled.decode_and_filter(schema, raw.as_ref(), prof, &mut row_buf, &mut blobs)? {
                        Some(row) => Some(row),
                        None if !blobs.is_empty() => {
                            resolve_row_blobs(engine, schema, tid, read_ts, &mut row_buf, &mut blobs)
                                .await
                                .map_err(InputError::at(input_idx))?;
                            compiled.finish_decoded_row(schema, prof, &mut row_buf)?
                        }
                        None => None,
                    };
                    if let Some(row) = row_opt && !on_row(row, budget)? {
                        break;
                    }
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
                (def_s, def_e) = (s, e);
                (def_s.as_ref(), def_e.as_ref())
            };
            if sk >= ek {
                return Ok(());
            }
            let zps = if compiled.has_virt {
                Vec::new()
            } else {
                let mut v = crate::vec_batch::raw_preds_to_zone_preds(compiled.compiled.raw_preds());
                v.extend(crate::vec_batch::raw_preds_to_zone_preds(&compiled.raw_rf_preds));
                v
            };
            let zm_counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let scan_opts = simpledb_storage::ScanOpts {
                bypass_cache: perc.approx_row_entries(tid, schema.table_id, sk, ek)? >= 32_768,
                zone_preds: (!zps.is_empty()).then(|| Arc::from(zps)),
                zonemap_blocks_skipped: Some(zm_counter.clone()),
                unordered,
                col_mask: None,
            };
            enum DeferredItem {
                Ready(Row),
                Blob(Row, Vec<(usize, cd::BlobRef)>),
            }
            struct ScanEmit<'a, F> {
                schema: &'a TableSchema,
                compiled: &'a CompiledCellScan,
                prof: &'a crate::qos::QueryProfileCounters,
                unordered: bool,
                vector: Option<(selection::Selection, u64)>,
                row_buf: &'a mut Row,
                blobs: &'a mut Vec<(usize, cd::BlobRef)>,
                pax_scratch: Vec<u8>,
                defer_ordered: bool,
                deferred: Vec<DeferredItem>,
                budget: &'a mut CellBudget,
                on_row: F,
            }
            impl<F: FnMut(Row, &mut CellBudget) -> DbResult<bool>> ScanEmit<'_, F> {
                fn emit_or_defer(&mut self, row: Row) -> DbResult<bool> {
                    if self.defer_ordered {
                        self.budget.charge_mem(approx_row_bytes(&row) + 32)?;
                        self.deferred.push(DeferredItem::Ready(row));
                        Ok(true)
                    } else {
                        (self.on_row)(row, self.budget)
                    }
                }
                fn push_blob(&mut self) -> DbResult<()> {
                    self.budget.charge_mem(approx_row_bytes(self.row_buf) + 64)?;
                    if !self.unordered { self.defer_ordered = true; }
                    self.deferred.push(DeferredItem::Blob(self.row_buf.clone(), std::mem::take(self.blobs)));
                    Ok(())
                }
                fn drain_vec(&mut self) -> DbResult<bool> {
                    if !self.defer_ordered && let Some((sel, _)) = &mut self.vector {
                        return sel.drain(self.prof, self.budget, &mut self.on_row);
                    }
                    Ok(true)
                }
                fn decode_raw_slice(&mut self, raw: &[u8]) -> DbResult<bool> {
                    if let Some(row) = self.compiled.decode_and_filter(self.schema, raw, self.prof, self.row_buf, self.blobs)? {
                        self.emit_or_defer(row)
                    } else {
                        if !self.blobs.is_empty() { self.push_blob()?; }
                        Ok(true)
                    }
                }
                fn emit_sel(&mut self, pax: &simpledb_storage::PaxBlock, ri: usize) -> DbResult<bool> {
                    if !self.defer_ordered && let Some((sel, _)) = &mut self.vector {
                        if sel.push_pax_row(pax, ri) {
                            return Ok(!sel.full() || sel.drain(self.prof, self.budget, &mut self.on_row)?);
                        }
                        if !sel.drain(self.prof, self.budget, &mut self.on_row)? { return Ok(false); }
                    }
                    self.prof.scan_decoded_rows.fetch_add(1, Ordering::Relaxed);
                    match self.compiled.decode_pax_projected(self.schema, pax, ri, self.row_buf)? {
                        Some(Some(row)) => self.emit_or_defer(row),
                        Some(None) => { self.prof.runtime_filter_rejected.fetch_add(1, Ordering::Relaxed); Ok(true) }
                        None => {
                            pax.reconstruct_raw_row_into(ri, &mut self.pax_scratch)?;
                            cd::decode_row_into_slice(&self.pax_scratch, self.schema.columns.len(), self.compiled.needed_mask.as_deref(), self.row_buf, self.blobs)?;
                            self.row_buf.truncate(self.schema.columns.len());
                            if !self.blobs.is_empty() {
                                self.push_blob()?;
                                Ok(true)
                            } else if let Some(row) = self.compiled.finish_decoded_row(self.schema, self.prof, self.row_buf)? {
                                self.emit_or_defer(row)
                            } else { Ok(true) }
                        }
                    }
                }
                fn emit_fb(&mut self, pax: &simpledb_storage::PaxBlock, ri: usize) -> DbResult<bool> {
                    if !self.drain_vec()? { return Ok(false); }
                    pax.reconstruct_raw_row_into(ri, &mut self.pax_scratch)?;
                    self.prof.scan_visible_rows.fetch_sub(1, Ordering::Relaxed);
                    let raw = std::mem::take(&mut self.pax_scratch);
                    let res = self.decode_raw_slice(&raw);
                    self.pax_scratch = raw;
                    res
                }
            }
            let mut ctx = ScanEmit {
                schema,
                compiled,
                prof,
                unordered,
                vector: selection::Selection::plan(schema, scan_spec, compiled, budget),
                row_buf: &mut row_buf,
                blobs: &mut blobs,
                pax_scratch: Vec::with_capacity(256),
                defer_ordered: false,
                deferred: Vec::new(),
                budget,
                on_row,
            };
            let mut seen = 0usize;
            let mut stopped = false;
            let mut pax_sel: Vec<u32> = Vec::with_capacity(512);
            let mut pax_fb: Vec<u32> = Vec::new();
            let result = perc.mvcc_visit_pax_or_raw_opts(tid, schema.table_id, sk, ek, read_ts, check_locks, &scan_opts, |item| {
                match item {
                    simpledb_storage::PaxOrRaw::Pax(pax, vis_rows) => {
                        if vis_rows.is_empty() { return Ok(true); }
                        seen += vis_rows.len();
                        ctx.budget.tick(seen)?;
                        if compiled.has_virt {
                            for &r in vis_rows {
                                pax.reconstruct_raw_row_into(r as usize, &mut ctx.pax_scratch)?;
                                let raw = std::mem::take(&mut ctx.pax_scratch);
                                let cont = ctx.decode_raw_slice(&raw);
                                ctx.pax_scratch = raw;
                                if !cont? { stopped = true; return Ok(false); }
                            }
                            return Ok(true);
                        }
                        fast_bcast::filter_pax_scan_preds(pax, compiled, vis_rows, &mut pax_sel, &mut pax_fb, prof)?;
                        if !unordered && !pax_fb.is_empty() {
                            if !ctx.drain_vec()? { stopped = true; return Ok(false); }
                            pax_fb.sort_unstable();
                            let (mut si, mut fi) = (0usize, 0usize);
                            while si < pax_sel.len() || fi < pax_fb.len() {
                                let cont = if fi >= pax_fb.len() || (si < pax_sel.len() && pax_sel[si] < pax_fb[fi]) {
                                    let ri = pax_sel[si] as usize; si += 1;
                                    ctx.emit_sel(pax, ri)?
                                } else {
                                    let ri = pax_fb[fi] as usize; fi += 1;
                                    ctx.emit_fb(pax, ri)?
                                };
                                if !cont { stopped = true; return Ok(false); }
                            }
                            return Ok(true);
                        }
                        for &r in &pax_sel {
                            if !ctx.emit_sel(pax, r as usize)? { stopped = true; return Ok(false); }
                        }
                        for &r in &pax_fb {
                            if !ctx.emit_fb(pax, r as usize)? { stopped = true; return Ok(false); }
                        }
                        Ok(!stopped)
                    }
                    simpledb_storage::PaxOrRaw::Raw(raw) => {
                        seen += 1;
                        ctx.budget.tick(seen)?;
                        if !ctx.defer_ordered && let Some((sel, _)) = &mut ctx.vector {
                            match sel.add(raw, compiled.compiled.raw_preds())? {
                                cd::RawMatch::Reject => {
                                    prof.scan_visible_rows.fetch_add(1, Ordering::Relaxed);
                                    prof.scan_prefilter_rejected.fetch_add(1, Ordering::Relaxed);
                                    return Ok(true);
                                }
                                cd::RawMatch::ExactMatch => {
                                    prof.scan_visible_rows.fetch_add(1, Ordering::Relaxed);
                                    stopped = sel.full() && !sel.drain(prof, ctx.budget, &mut ctx.on_row)?;
                                    return Ok(!stopped);
                                }
                                cd::RawMatch::NeedsFallback => {
                                    stopped = !sel.drain(prof, ctx.budget, &mut ctx.on_row)?;
                                    if stopped { return Ok(false); }
                                }
                            }
                        }
                        stopped = !ctx.decode_raw_slice(raw)?;
                        Ok(!stopped)
                    }
                }
            }).await.map_err(InputError::at(input_idx));
            let ScanEmit { vector, deferred, budget, mut on_row, .. } = ctx;
            if let Some((mut sel, reserved)) = vector {
                let flushed = if result.is_ok() && !stopped { sel.drain(prof, budget, &mut on_row) } else { Ok(false) };
                drop(sel);
                budget.release_mem(reserved);
                flushed?;
                tracing::debug!(read_ts, table = schema.table_id, seen, reserved, "column comparison batch scan");
            }
            result?;
            if !stopped && !deferred.is_empty() {
                for (di, item) in deferred.into_iter().enumerate() {
                    budget.tick(di)?;
                    let row_opt = match item {
                        DeferredItem::Ready(row) => Some(row),
                        DeferredItem::Blob(mut rb, mut row_blobs) => {
                            resolve_row_blobs(engine, schema, tid, read_ts, &mut rb, &mut row_blobs)
                                .await
                                .map_err(InputError::at(input_idx))?;
                            compiled.finish_decoded_row(schema, prof, &mut rb)?
                        }
                    };
                    if let Some(row) = row_opt && !on_row(row, budget)? {
                        break;
                    }
                }
            }
            let skp = zm_counter.load(Ordering::Relaxed);
            if skp > 0 {
                prof.scan_blocks_skipped_zonemap.fetch_add(skp, Ordering::Relaxed);
            }
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// Shared hash join build & zero-alloc probe/emit engine
// ---------------------------------------------------------------------------

struct JoinHashTable {
    index: HashMap<u64, usize, std::hash::BuildHasherDefault<crate::rel_plan::batch::IdU64Hasher>>,
    next: Vec<usize>,
    rows: Vec<Row>,
}

impl JoinHashTable {
    fn with_capacity(cap: usize) -> Self {
        Self {
            index: HashMap::with_capacity_and_hasher(cap, Default::default()),
            next: Vec::with_capacity(cap),
            rows: Vec::with_capacity(cap),
        }
    }
    #[inline]
    fn insert(&mut self, row: Row, hash: Option<u64>) {
        let idx = self.rows.len();
        let prev = hash.and_then(|k| self.index.insert(k, idx)).unwrap_or(END);
        self.next.push(prev);
        self.rows.push(row);
    }
}

#[inline]
fn emit_joined(
    l: &[Datum],
    r: &[Datum],
    sink: &mut Option<FusedAggSink<'_>>,
    out_rows: &mut Vec<Row>,
    joined_buf: &mut Row,
    b: &mut CellBudget,
) -> DbResult<()> {
    if let Some(s) = sink {
        joined_buf.clear();
        joined_buf.extend_from_slice(l);
        joined_buf.extend_from_slice(r);
        s.feed(joined_buf, b)
    } else {
        let mut row = Vec::with_capacity(l.len() + r.len());
        row.extend_from_slice(l);
        row.extend_from_slice(r);
        charge_join_row(b, &row)?;
        out_rows.push(row);
        Ok(())
    }
}

#[inline]
fn emit_single(row: Row, sink: &mut Option<FusedAggSink<'_>>, out_rows: &mut Vec<Row>, b: &mut CellBudget) -> DbResult<()> {
    if let Some(s) = sink {
        s.feed(&row, b)
    } else {
        charge_join_row(b, &row)?;
        out_rows.push(row);
        Ok(())
    }
}

/// Unified probe+emit loop shared by BOTH `BroadcastHashJoin` and `ColocatedJoin`!
#[allow(clippy::too_many_arguments)]
#[inline]
fn probe_join_row(
    probe_row: Row,
    probe_is_left: bool,
    kind: CellJoinKind,
    membership: bool,
    right_has_null: bool,
    mk: &MatchKeys,
    ht: &JoinHashTable,
    pad: &[Datum],
    sink: &mut Option<FusedAggSink<'_>>,
    out_rows: &mut Vec<Row>,
    joined_buf: &mut Row,
    b: &mut CellBudget,
) -> DbResult<()> {
    let probe_side = usize::from(!probe_is_left);
    let h = mk.hash(&probe_row, probe_side)?;
    let (mut i, mut matched, mut steps) = (h.and_then(|k| ht.index.get(&k).copied()).unwrap_or(END), false, 0usize);
    while i != END {
        let cand = &ht.rows[i];
        i = ht.next[i];
        steps += 1;
        if steps & 1023 == 0 {
            b.check_deadline()?;
        }
        let (l, r) = if probe_is_left { (&probe_row, cand) } else { (cand, &probe_row) };
        if !mk.matches_with_scratch(l, r, joined_buf)? {
            continue;
        }
        matched = true;
        if matches!(kind, CellJoinKind::Semi | CellJoinKind::Anti) {
            break;
        }
        emit_joined(l, r, sink, out_rows, joined_buf, b)?;
    }
    match kind {
        CellJoinKind::Semi if matched && (!membership || h.is_some()) => emit_single(probe_row, sink, out_rows, b)?,
        CellJoinKind::Anti if !matched && (!membership || ht.rows.is_empty() || (!right_has_null && h.is_some())) => {
            emit_single(probe_row, sink, out_rows, b)?
        }
        CellJoinKind::Left if probe_is_left && !matched => emit_joined(&probe_row, pad, sink, out_rows, joined_buf, b)?,
        CellJoinKind::Right if !probe_is_left && !matched => emit_joined(pad, &probe_row, sink, out_rows, joined_buf, b)?,
        _ => {}
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Main entry point: execute_cell_task
// ---------------------------------------------------------------------------

/// Convert a single-table `CellScanSpec` + `FusedAggSpec` into a `PartialAggPlan`
/// ONLY when column identity/aliasing matches `primary` 1-to-1 and `VecAggProgram` compiles.
fn try_fused_as_vec_partial_agg(
    primary: &TableSchema,
    scan: &CellScanSpec,
    comp_scan: &CompiledCellScan,
    agg: &FusedAggSpec,
) -> Option<(PartialAggPlan, Arc<crate::vec_batch::VecAggProgram>)> {
    if !matches!(scan.access, CellAccess::Full)
        || !scan.runtime_filters.is_empty()
        || comp_scan.has_virt
        || agg.input_cols.len() != scan.columns.len()
    {
        return None;
    }
    for (rc, &ci) in agg.input_cols.iter().zip(&scan.columns) {
        let col = primary.columns.get(ci)?;
        if rc.alias.as_deref() != Some(scan.alias.as_str()) || !rc.name.eq_ignore_ascii_case(&col.name) {
            return None;
        }
    }
    let mut parts = Vec::with_capacity(scan.filters.len() + usize::from(agg.where_sql.is_some()));
    for f in &scan.filters {
        parts.push(format!("({f})"));
    }
    if let Some(w) = &agg.where_sql {
        parts.push(format!("({w})"));
    }
    let where_sql = (!parts.is_empty()).then(|| parts.join(" AND "));
    let plan = PartialAggPlan {
        database: String::new(),
        table: primary.name.clone(),
        table_alias: Some(scan.alias.clone()),
        where_sql,
        group_by_sql: agg.group_by_sql.clone(),
        group_out_names: agg.group_by_sql.clone(),
        projection_order: Vec::new(),
        agg_items: agg.agg_items.clone(),
        having_sql: None,
        order_by: Vec::new(),
        nulls_first: Vec::new(),
        limit: None,
        offset: 0,
    };
    crate::vec_batch::try_compile_vec_agg(primary, &plan).map(|vp| (plan, Arc::new(vp)))
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_cell_task(
    engine: &Arc<dyn StorageEngine>,
    primary: &TableSchema,
    secondary: Option<&TableSchema>,
    tid: TenantId,
    read_ts: u64,
    spec: CellTaskSpec,
    budget: CellBudget,
) -> Result<CellTaskOutput, InputError> {
    execute_cell_task_ref(engine, primary, secondary, tid, read_ts, &spec, budget).await
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_cell_task_ref(
    engine: &Arc<dyn StorageEngine>,
    primary: &TableSchema,
    secondary: Option<&TableSchema>,
    tid: TenantId,
    read_ts: u64,
    spec: &CellTaskSpec,
    budget: CellBudget,
) -> Result<CellTaskOutput, InputError> {
    execute_cell_task_ref_cached(engine, primary, secondary, tid, read_ts, spec, budget, None).await
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_cell_task_ref_cached(
    engine: &Arc<dyn StorageEngine>,
    primary: &TableSchema,
    secondary: Option<&TableSchema>,
    tid: TenantId,
    read_ts: u64,
    spec: &CellTaskSpec,
    mut budget: CellBudget,
    op_cache_id: Option<u64>,
) -> Result<CellTaskOutput, InputError> {
    if spec.version != CELL_TASK_VERSION {
        return Err(DbError::Unsupported(format!("unsupported CellTask version {} (expected {CELL_TASK_VERSION})", spec.version)).into());
    }
    let _admission = scheduler::admit(&spec.scan.access, &budget).await?;
    let prof = Arc::new(QueryProfileCounters::default());
    prof.cell_tasks_executed.fetch_add(1, Ordering::Relaxed);
    let comp_scan = Arc::new(CompiledCellScan::compile(primary, &spec.scan)?);

    match spec.stages.as_slice() {
        [] => {
            let mut rows = Vec::new();
            stream_scan_range_opts(engine, primary, tid, read_ts, &spec.scan, &comp_scan, None, true, true, 0, &mut budget, &prof, |row, b| {
                if spec.scan.runtime_filters.is_empty() { b.charge_row(&row)?; } else { charge_join_row(b, &row)?; }
                rows.push(row);
                Ok(true)
            })
            .await?;
            Ok(CellTaskOutput::Rows { cols: comp_scan.out_cols.clone(), rows, profile: prof.snapshot() })
        }
        // Bug B10 fix + Phase 3 bounded max-heap TopN + early-stop fast paths for
        // unordered LIMIT, PK-ASC ordered LIMIT, and Native PK-DESC reverse LIMIT.
        [CellStage::TopN { order_by, limit }] => {
            let cap = (*limit).min(MAX_DIST_CELL_ROWS);
            if cap == 0 {
                return Ok(CellTaskOutput::Rows { cols: comp_scan.out_cols.clone(), rows: Vec::new(), profile: prof.snapshot() });
            }
            if order_by.is_empty() {
                let mut rows = Vec::with_capacity(cap.min(256));
                let mut seen = 0usize;
                stream_scan_range_opts(engine, primary, tid, read_ts, &spec.scan, &comp_scan, None, true, true, 0, &mut budget, &prof, |row, b| {
                    seen += 1;
                    b.tick(seen)?;
                    b.charge_mem(approx_row_bytes(&row))?;
                    rows.push(row);
                    Ok(rows.len() < cap)
                })
                .await?;
                return Ok(CellTaskOutput::Rows { cols: comp_scan.out_cols.clone(), rows, profile: prof.snapshot() });
            }
            // Check whether `order_by` matches a prefix of the table's PRIMARY KEY in
            // uniform ASC or DESC direction (with non-normalizing collations & matching NULL order).
            let pk_order_dir: Option<bool> = if matches!(spec.scan.access, CellAccess::Full) && !primary.has_implicit_rowid {
                let pk_cols = primary.pk_col_indices();
                if !pk_cols.is_empty() && order_by.len() <= pk_cols.len() {
                    let want_desc = order_by[0].1;
                    let ok = order_by.iter().enumerate().all(|(pos, &(proj_i, desc, nf))| {
                        let Some(&schema_ci) = spec.scan.columns.get(proj_i) else {
                            return false;
                        };
                        if schema_ci != pk_cols[pos] || desc != want_desc {
                            return false;
                        }
                        let col = &primary.columns[schema_ci];
                        if matches!(col.data_type, DataType::Json | DataType::Enum(_))
                            || col.collation.normalizes_keys()
                        {
                            return false;
                        }
                        let asc = !desc;
                        !(col.nullable && nf.unwrap_or(asc) != asc)
                    });
                    ok.then_some(want_desc)
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(desc) = pk_order_dir
                && engine.direct_cell_rows()
                && spec.scan.runtime_filters.is_empty()
                && cap <= 1024
            {
                let base_pfx = cd::encode_table_row_prefix(tid, primary.table_id);
                let mut s = base_pfx.clone();
                let mut e = cd::prefix_end(&base_pfx)
                    .ok_or_else(|| DbError::Corruption("invalid row prefix".into()))?;
                let mut empty_range = false;
                if let Some((lo_lk, hi_lk)) = comp_scan.compiled.pk_range() {
                    if lo_lk >= hi_lk {
                        empty_range = true;
                    } else {
                        if let Some(lo_pk) = lo_lk.strip_prefix(&[MVCC_SUBTAG_ROW]) {
                            let rk = cd::encode_row_key_from_pk_bytes(tid, primary.table_id, lo_pk);
                            if rk > s { s = rk; }
                        }
                        if let Some(hi_pk) = hi_lk.strip_prefix(&[MVCC_SUBTAG_ROW]) {
                            let rk = cd::encode_row_key_from_pk_bytes(tid, primary.table_id, hi_pk);
                            if rk < e { e = rk; }
                        }
                    }
                }
                if empty_range || s >= e {
                    return Ok(CellTaskOutput::Rows { cols: comp_scan.out_cols.clone(), rows: Vec::new(), profile: prof.snapshot() });
                }
                let snap = read_ts.min(engine.visible_lsn());
                let mut rows = Vec::with_capacity(cap.min(256));
                let mut row_buf = Vec::with_capacity(primary.columns.len());
                let mut blobs = Vec::new();
                let (mut cur_start, mut cur_end) = (s.clone(), e.clone());
                let mut page = cap.clamp(16, 256);
                let mut seen = 0usize;
                while rows.len() < cap && cur_start < cur_end {
                    let kvs = engine
                        .scan_raw_ordered_projected(
                            &cur_start,
                            &cur_end,
                            snap,
                            Some(page),
                            desc,
                            comp_scan.needed_mask.as_deref(),
                        )
                        .await
                        .map_err(InputError::at(0))?;
                    if kvs.is_empty() {
                        break;
                    }
                    let got = kvs.len();
                    let last_k = kvs.last().unwrap().0.clone();
                    for (_, raw) in &kvs {
                        seen += 1;
                        budget.tick(seen)?;
                        let row_opt = match comp_scan.decode_and_filter(primary, raw.as_ref(), &prof, &mut row_buf, &mut blobs)? {
                            Some(row) => Some(row),
                            None if !blobs.is_empty() => {
                                resolve_row_blobs(engine, primary, tid, read_ts, &mut row_buf, &mut blobs)
                                    .await
                                    .map_err(InputError::at(0))?;
                                comp_scan.finish_decoded_row(primary, &prof, &mut row_buf)?
                            }
                            None => None,
                        };
                        if let Some(row) = row_opt {
                            budget.charge_mem(approx_row_bytes(&row))?;
                            rows.push(row);
                            if rows.len() >= cap {
                                break;
                            }
                        }
                    }
                    if rows.len() >= cap || got < page {
                        break;
                    }
                    if desc {
                        if last_k <= cur_start {
                            break;
                        }
                        cur_end = last_k;
                    } else {
                        let mut next_k = last_k.to_vec();
                        next_k.push(0);
                        let next_b = Bytes::from(next_k);
                        if next_b >= cur_end {
                            break;
                        }
                        cur_start = next_b;
                    }
                    page = page.saturating_mul(2).clamp(32, 1024);
                }
                return Ok(CellTaskOutput::Rows { cols: comp_scan.out_cols.clone(), rows, profile: prof.snapshot() });
            }
            if pk_order_dir == Some(false) {
                let mut rows = Vec::with_capacity(cap.min(256));
                let mut seen = 0usize;
                stream_scan_range_opts(engine, primary, tid, read_ts, &spec.scan, &comp_scan, None, true, false, 0, &mut budget, &prof, |row, b| {
                    seen += 1;
                    b.tick(seen)?;
                    b.charge_mem(approx_row_bytes(&row))?;
                    rows.push(row);
                    Ok(rows.len() < cap)
                })
                .await?;
                return Ok(CellTaskOutput::Rows { cols: comp_scan.out_cols.clone(), rows, profile: prof.snapshot() });
            }
            let colls: Vec<Collation> = comp_scan.out_cols.iter().map(|c| c.collation).collect();
            if cap <= 2048 {
                let mut heap: Vec<Row> = Vec::with_capacity(cap.min(256));
                let mut seen = 0usize;
                let sift_up = |h: &mut [Row], mut i: usize| {
                    while i > 0 {
                        let p = (i - 1) / 2;
                        if cmp_keys(&h[i], &h[p], order_by, &colls) == std::cmp::Ordering::Greater {
                            h.swap(i, p);
                            i = p;
                        } else {
                            break;
                        }
                    }
                };
                let sift_down = |h: &mut [Row], mut i: usize| {
                    let n = h.len();
                    loop {
                        let l = 2 * i + 1;
                        if l >= n { break; }
                        let r = l + 1;
                        let mut worst = l;
                        if r < n && cmp_keys(&h[r], &h[l], order_by, &colls) == std::cmp::Ordering::Greater {
                            worst = r;
                        }
                        if cmp_keys(&h[worst], &h[i], order_by, &colls) == std::cmp::Ordering::Greater {
                            h.swap(i, worst);
                            i = worst;
                        } else {
                            break;
                        }
                    }
                };
                stream_scan_range_opts(engine, primary, tid, read_ts, &spec.scan, &comp_scan, None, true, true, 0, &mut budget, &prof, |row, b| {
                    seen += 1;
                    b.tick(seen)?;
                    if heap.len() < cap {
                        let rb = approx_row_bytes(&row);
                        b.charge_mem(rb)?;
                        heap.push(row);
                        let last = heap.len() - 1;
                        sift_up(&mut heap, last);
                    } else if cmp_keys(&row, &heap[0], order_by, &colls) == std::cmp::Ordering::Less {
                        let new_b = approx_row_bytes(&row);
                        let old_b = approx_row_bytes(&heap[0]);
                        if new_b > old_b {
                            b.charge_mem(new_b - old_b)?;
                        } else {
                            b.release_mem(old_b - new_b);
                        }
                        heap[0] = row;
                        sift_down(&mut heap, 0);
                    }
                    Ok(true)
                })
                .await?;
                heap.sort_by(|a, b| cmp_keys(a, b, order_by, &colls));
                return Ok(CellTaskOutput::Rows { cols: comp_scan.out_cols.clone(), rows: heap, profile: prof.snapshot() });
            }
            let flush_cap = cap.saturating_mul(4).max(1024);
            let (mut rows, mut retained_bytes, mut seen) = (Vec::with_capacity(flush_cap.min(4096)), 0u64, 0usize);
            let trim = |rows: &mut Vec<Row>, retained: &mut u64, b: &mut CellBudget| {
                sort_and_slice_collated_nf(rows, order_by, 0, Some(cap), &colls);
                let new_bytes: u64 = rows.iter().map(|r| approx_row_bytes(r)).sum();
                b.release_mem(retained.saturating_sub(new_bytes));
                *retained = new_bytes;
            };
            stream_scan_range_opts(engine, primary, tid, read_ts, &spec.scan, &comp_scan, None, true, true, 0, &mut budget, &prof, |row, b| {
                seen += 1;
                b.tick(seen)?;
                let rb = approx_row_bytes(&row);
                b.charge_mem(rb)?;
                retained_bytes += rb;
                rows.push(row);
                if rows.len() >= flush_cap {
                    trim(&mut rows, &mut retained_bytes, b);
                }
                Ok(true)
            })
            .await?;
            trim(&mut rows, &mut retained_bytes, &mut budget);
            Ok(CellTaskOutput::Rows { cols: comp_scan.out_cols.clone(), rows, profile: prof.snapshot() })
        }
        [CellStage::PeerGroups {
            group,
            peer,
            predicate_sql,
            allowed,
            require_other_peer,
            forbid_other_qualifying_peer,
            qualifying_predicate_sql,
            require_predicate_sql,
            output_cols,
        }] => {
            prof.streaming_aggs.fetch_add(1, Ordering::Relaxed);
            let out_indices: Vec<usize> = if output_cols.is_empty() {
                vec![*group.min(peer), *group.max(peer)]
            } else {
                output_cols.clone()
            };
            let mut groups = peer_groups::Groups::new(
                primary,
                &spec.scan,
                &comp_scan.out_cols,
                *group,
                *peer,
                predicate_sql,
                allowed.as_deref(),
                *require_other_peer,
                *forbid_other_qualifying_peer,
                qualifying_predicate_sql.as_deref(),
                require_predicate_sql.as_deref(),
                &out_indices,
            )?;
            stream_scan_range(engine, primary, tid, read_ts, &spec.scan, &comp_scan, None, true, 0, &mut budget, &prof, |row, b| {
                groups.push(&row, b)?;
                Ok(true)
            }).await?;
            groups.flush(&mut budget)?;
            let cols = out_indices.iter().map(|&i| comp_scan.out_cols[i].clone()).collect();
            Ok(CellTaskOutput::Rows { cols, rows: groups.rows, profile: prof.snapshot() })
        }
        [CellStage::StreamingGroupAgg { projected_group_cols, agg, having_post_sql }] => {
            prof.streaming_aggs.fetch_add(1, Ordering::Relaxed);
            exec_streaming_group_agg(engine, primary, tid, read_ts, &spec.scan, &comp_scan, projected_group_cols, agg, having_post_sql.as_deref(), &mut budget, &prof).await
        }
        [CellStage::FusedPartialAgg(agg)] => {
            if let Some((vec_plan, vec_prog)) = try_fused_as_vec_partial_agg(primary, &spec.scan, &comp_scan, agg) {
                let bounds = comp_scan.compiled.pk_range().is_some().then(|| comp_scan.write_key_bounds(tid, primary.table_id)).transpose()?;
                let batch = crate::partial_agg::execute_partial_agg_precompiled(
                    engine,
                    primary,
                    tid,
                    &vec_plan,
                    read_ts,
                    &HashMap::new(),
                    budget,
                    Some(vec_prog),
                    bounds,
                )
                .await?;
                prof.scan_visible_rows.fetch_add(batch.rows_scanned, Ordering::Relaxed);
                return Ok(CellTaskOutput::PartialAgg { batch, profile: prof.snapshot() });
            }
            let comp_agg = CompiledFusedAgg::compile(agg)?;
            let mut sink = FusedAggSink::new(&comp_agg);
            stream_scan_range_opts(engine, primary, tid, read_ts, &spec.scan, &comp_scan, None, true, true, 0, &mut budget, &prof, |row, b| {
                sink.feed(&row, b)?;
                Ok(true)
            })
            .await?;
            Ok(CellTaskOutput::PartialAgg { batch: sink.into_batch(), profile: prof.snapshot() })
        }
        [CellStage::BroadcastHashJoin { .. }, CellStage::ColocatedJoin { .. }]
        | [CellStage::BroadcastHashJoin { .. }, CellStage::ColocatedJoin { .. }, CellStage::FusedPartialAgg(_)] => {
            let header = secondary.ok_or_else(|| DbError::SemanticError("compound join requires secondary table".into()))?;
            let mut stages = spec.stages.clone();
            compound::execute(engine, primary, header, tid, read_ts, &spec.scan, &comp_scan, &mut stages, &mut budget, &prof).await
        }
        [CellStage::BroadcastHashJoin { .. }] | [CellStage::BroadcastHashJoin { .. }, CellStage::FusedPartialAgg(_)] => {
            prof.broadcast_joins.fetch_add(1, Ordering::Relaxed);
            let fused = match spec.stages.get(1) { Some(CellStage::FusedPartialAgg(a)) => Some(a), _ => None };
            let CellStage::BroadcastHashJoin {
                local_is_left, kind, build_cols, build_rows, equi_pairs_sql, inequalities_sql, residual_on_sql, membership, right_has_null,
            } = &spec.stages[0] else { unreachable!() };
            exec_broadcast_hash_join(
                engine, primary, tid, read_ts, &spec.scan, &comp_scan, *local_is_left, *kind, build_cols, build_rows,
                equi_pairs_sql, inequalities_sql, residual_on_sql.as_deref(), *membership, *right_has_null, fused,
                op_cache_id, &mut budget, &prof,
            ).await
        }
        [CellStage::CompactIntDimExtract { key_phys_col, val_phys_cols }] => {
            fast_bcast::exec_compact_int_dim_extract(
                engine, primary, tid, read_ts, &spec.scan, &comp_scan,
                *key_phys_col, val_phys_cols, &mut budget, &prof,
            ).await
        }
        [CellStage::CompactIntBroadcastJoin { local_is_left, build_cols, build_gb_cols, dict, map, equi_pair_sql }, CellStage::FusedPartialAgg(fused)] => {
            prof.broadcast_joins.fetch_add(1, Ordering::Relaxed);
            fast_bcast::exec_compact_int_broadcast_agg(
                engine, primary, tid, read_ts, &spec.scan, &comp_scan,
                *local_is_left, build_cols, build_gb_cols, dict, map, equi_pair_sql,
                fused, op_cache_id, &mut budget, &prof,
            ).await
        }
        [CellStage::ColocatedJoin { .. }] | [CellStage::ColocatedJoin { .. }, CellStage::FusedPartialAgg(_)] => {
            prof.colocated_joins.fetch_add(1, Ordering::Relaxed);
            let right_schema = secondary.ok_or_else(|| DbError::SemanticError("ColocatedJoin CellTask missing secondary table schema".into()))?;
            let fused = match spec.stages.get(1) { Some(CellStage::FusedPartialAgg(a)) => Some(a), _ => None };
            let CellStage::ColocatedJoin { right_scan, kind, equi_pairs_sql, inequalities_sql, residual_on_sql, membership } = &spec.stages[0] else { unreachable!() };
            exec_colocated_join(
                engine, primary, right_schema, tid, read_ts, &spec.scan, &comp_scan, right_scan, *kind,
                equi_pairs_sql, inequalities_sql, residual_on_sql.as_deref(), *membership, fused, &mut budget, &prof,
            ).await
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
    let having_eval: Option<(RowScope, PredStep)> = if let Some(hsql) = having_post_sql {
        let hcols = build_post_input_cols(agg.eff_prefix(), &comp_agg.gb_colls, &[], &[], &comp_agg.agg_colls);
        let hscope = RelTable { cols: hcols, rows: Vec::new() }.build_scope();
        let he = parse_single_expr(hsql)?;
        Some((hscope.clone(), PredStep::compile(&he, &hscope)))
    } else {
        None
    };

    let (mut emitted, mut cur_key, mut cur_accs, mut rows_scanned, mut group_start_mem) =
        (Vec::new(), None::<Vec<Datum>>, Vec::new(), 0u64, budget.used_mem());
    let flush_cur = |cur_key: &mut Option<Vec<Datum>>,
                     cur_accs: &mut Vec<AccState>,
                     group_start_mem: &mut u64,
                     out: &mut Vec<(Vec<Datum>, Vec<PartialAggState>)>,
                     b: &mut CellBudget|
     -> DbResult<()> {
        let Some(gv) = cur_key.take() else { return Ok(()) };
        let group_mem = b.used_mem().saturating_sub(*group_start_mem);
        let wire: Vec<PartialAggState> = std::mem::take(cur_accs).into_iter().map(AccState::into_wire).collect();
        if let Some((ref hsc, ref hp)) = having_eval {
            let mut hrow = Vec::with_capacity(gv.len() + wire.len());
            hrow.extend(gv.iter().cloned());
            for ((st, it), &c) in wire.iter().zip(&comp_agg.spec.agg_items).zip(&comp_agg.agg_colls) {
                hrow.push(st.clone().finalize_collated(&it.op, c));
            }
            if !hp.eval(&hrow, hsc)? {
                b.release_mem(group_mem);
                *group_start_mem = b.used_mem();
                return Ok(());
            }
        }
        if out.len() >= MAX_DIST_CELL_ROWS {
            b.release_mem(group_mem);
            return Err(DbError::QueryLimitExceeded(format!("distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})")));
        }
        let wire_bytes: u64 = wire.iter().map(PartialAggState::approx_bytes).sum();
        b.release_mem(group_mem);
        b.charge_mem(approx_row_bytes(&gv).saturating_add(wire_bytes).saturating_add(96))?;
        *group_start_mem = b.used_mem();
        out.push((gv, wire));
        Ok(())
    };

    stream_scan_range(engine, primary, tid, read_ts, scan_spec, comp_scan, None, true, 0, budget, prof, |row, b| {
        rows_scanned += 1;
        if !comp_agg.accept(&row)? {
            return Ok(true);
        }
        let same = cur_key.as_ref().is_some_and(|prev| {
            prev.len() == projected_group_cols.len()
                && prev.iter().zip(projected_group_cols).enumerate().all(|(i, (a, &ci))| {
                    let c = comp_agg.gb_colls.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
                    ex::cmp_datum_collation(a, row.get(ci).unwrap_or(&Datum::Null), c) == std::cmp::Ordering::Equal
                })
        });
        if !same {
            flush_cur(&mut cur_key, &mut cur_accs, &mut group_start_mem, &mut emitted, b)?;
            group_start_mem = b.used_mem();
            cur_key = Some(projected_group_cols.iter().map(|&ci| row.get(ci).cloned().unwrap_or(Datum::Null)).collect());
            cur_accs = comp_agg.spec.agg_items.iter().map(|it| AccState::empty_for(&it.op)).collect();
        }
        comp_agg.feed_accs(&mut cur_accs, &row, b)?;
        Ok(true)
    })
    .await?;
    flush_cur(&mut cur_key, &mut cur_accs, &mut group_start_mem, &mut emitted, budget)?;
    Ok(CellTaskOutput::PartialAgg { batch: PartialAggBatch { groups: emitted, rows_scanned }, profile: prof.snapshot() })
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
    op_cache_id: Option<u64>,
    budget: &mut CellBudget,
    prof: &Arc<QueryProfileCounters>,
) -> Result<CellTaskOutput, InputError> {
    if build_rows.len() > MAX_BROADCAST_BUILD_ROWS {
        return Err(DbError::QueryLimitExceeded(format!("BroadcastHashJoin build rows exceeded limit ({MAX_BROADCAST_BUILD_ROWS})")).into());
    }
    let build_bytes = broadcast_build_bytes(build_rows.iter().map(|r| approx_row_bytes(r)).sum(), build_rows.len());
    if build_bytes > MAX_BROADCAST_BUILD_BYTES {
        return Err(DbError::QueryLimitExceeded(format!("BroadcastHashJoin build bytes exceeded limit ({MAX_BROADCAST_BUILD_BYTES})")).into());
    }
    budget.charge_mem(build_bytes)?;

    let (left_cols, right_cols) = if local_is_left { (comp_scan.out_cols.as_slice(), build_cols) } else { (build_cols, comp_scan.out_cols.as_slice()) };
    let mut out_cols = left_cols.to_vec();
    if !matches!(kind, CellJoinKind::Semi | CellJoinKind::Anti) {
        out_cols.extend_from_slice(right_cols);
    }
    if membership && kind == CellJoinKind::Anti && right_has_null {
        return Ok(if fused_agg.is_some() {
            CellTaskOutput::PartialAgg { batch: PartialAggBatch::default(), profile: prof.snapshot() }
        } else {
            CellTaskOutput::Rows { cols: out_cols, rows: Vec::new(), profile: prof.snapshot() }
        });
    }

    let plan = fast_bcast::get_or_build_broadcast_plan(
        op_cache_id,
        primary,
        scan_spec,
        comp_scan,
        local_is_left,
        kind,
        build_cols,
        build_rows,
        equi_pairs_sql,
        inequalities_sql,
        residual_on_sql,
        membership,
        fused_agg,
    )
    .await?;
    let (mk, ht) = match plan.as_ref() {
        fast_bcast::CachedBroadcastPlan::FastIntAgg(fast_build) => {
            return fast_bcast::exec_fast_int_broadcast_agg(
                engine, primary, tid, read_ts, comp_scan, fast_build, budget, prof,
            )
            .await;
        }
        fast_bcast::CachedBroadcastPlan::Generic { mk, ht } => (mk.clone(), ht.clone()),
    };
    let comp_agg = fused_agg.map(CompiledFusedAgg::compile).transpose()?.map(Arc::new);
    let null_pad: Arc<Vec<Datum>> = Arc::new(vec![Datum::Null; build_cols.len()]);

    let (sk, ek) = comp_scan.write_key_bounds(tid, primary.table_id)?;
    let perc = PercolatorStorage::new(engine.clone());
    let (workers, _extra) = if matches!(scan_spec.access, CellAccess::Full) && sk < ek && perc.approx_row_entries(tid, primary.table_id, &sk, &ek)? >= PARALLEL_PROBE_THRESHOLD {
        scheduler::probe_workers()
    } else { (1, None) };
    let morsels = scheduler::plan_morsels(&perc, tid, primary.table_id, &sk, &ek, read_ts, workers, Some(prof))
        .await
        .map_err(InputError::at(0))?;

    let n_workers = workers.min(morsels.len()).max(1);
    let multi = n_workers > 1;
    let morsels = Arc::new(morsels);
    let cursor = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut handles = Vec::with_capacity(n_workers);
    let mut cancel = scheduler::CancelWorkers::default();
    for _ in 0..n_workers {
        let (eng, sch, scan_s, cscan, mk, ht_c, cagg, pad, pr, ms, cur) = (
            engine.clone(), primary.clone(), scan_spec.clone(), comp_scan.clone(), mk.clone(), ht.clone(),
            comp_agg.clone(), null_pad.clone(), prof.clone(), morsels.clone(), cursor.clone(),
        );
        let wb = budget.fork_worker(if multi { 4 } else { 1 });
        let fut = async move {
            let mut wb_guard = scheduler::ReleaseBudgetOnDrop(Some(wb));
            let (mut local_rows, mut local_sink, mut joined_buf) = (Vec::new(), cagg.as_deref().map(FusedAggSink::new), Vec::new());
            loop {
                let idx = cur.fetch_add(1, Ordering::Relaxed);
                if idx >= ms.len() {
                    break;
                }
                let (ref r_start, ref r_end) = ms[idx];
                let range_opt = matches!(scan_s.access, CellAccess::Full).then_some((r_start.as_ref(), r_end.as_ref()));
                stream_scan_range_opts(&eng, &sch, tid, read_ts, &scan_s, &cscan, range_opt, !multi, true, 0, wb_guard.0.as_mut().unwrap(), &pr, |probe_row, b| {
                    probe_join_row(probe_row, local_is_left, kind, membership, right_has_null, &mk, &ht_c, &pad, &mut local_sink, &mut local_rows, &mut joined_buf, b)?;
                    Ok(true)
                })
                .await?;
            }
            Ok::<_, InputError>(((local_rows, local_sink.map(FusedAggSink::into_batch)), wb_guard.0.take().unwrap()))
        };
        if multi {
            let worker = tokio::spawn(fut);
            cancel.0.push(worker.abort_handle());
            handles.push(worker);
        } else {
            let ((rows, batch_opt), _wb) = fut.await?;
            return Ok(match batch_opt {
                Some(batch) => CellTaskOutput::PartialAgg { batch, profile: prof.snapshot() },
                None => CellTaskOutput::Rows { cols: out_cols, rows, profile: prof.snapshot() },
            });
        }
    }

    let worker_outs = scheduler::drain_morsel_workers(
        handles,
        &cancel,
        "parallel BroadcastHashJoin worker panicked",
        |failure, e: InputError| {
            if failure.is_none() || !needs_paged_join(&e.error) {
                *failure = Some(e);
            }
        },
        |msg| DbError::Internal(msg).into(),
    )
    .await?;
    let (mut all_rows, mut all_batches, mut row_wbs) = (Vec::new(), Vec::with_capacity(worker_outs.len()), Vec::with_capacity(worker_outs.len()));
    for ((rows, batch_opt), wb) in worker_outs {
        if let Some(b) = batch_opt {
            all_batches.push((b, wb));
        } else {
            all_rows.extend(rows);
            row_wbs.push(wb);
        }
    }
    let _ = row_wbs;
    if let Some(ref cagg) = comp_agg {
        let (mut gtab, mut scanned) = (GroupTable::new(), 0u64);
        let mut it = all_batches.into_iter();
        let res = (|| -> DbResult<CellTaskOutput> {
            for (b, wb) in it.by_ref() {
                let r = gtab.merge_batch(b, &cagg.gb_colls, &cagg.agg_colls, &cagg.spec.agg_items, budget);
                wb.release_partition();
                scanned = scanned.saturating_add(r?);
            }
            Ok(CellTaskOutput::PartialAgg { batch: gtab.into_batch(scanned), profile: prof.snapshot() })
        })();
        if res.is_err() {
            for (_, wb) in it { wb.release_partition(); }
        }
        return res.map_err(Into::into);
    }
    Ok(CellTaskOutput::Rows { cols: out_cols, rows: all_rows, profile: prof.snapshot() })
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
    let (left_cols, right_cols) = (comp_left.out_cols.as_slice(), comp_right.out_cols.as_slice());
    let mut out_cols = left_cols.to_vec();
    if !matches!(kind, CellJoinKind::Semi | CellJoinKind::Anti) {
        out_cols.extend_from_slice(right_cols);
    }
    let mk = MatchKeys::compile(left_cols, right_cols, equi_pairs_sql, inequalities_sql, residual_on_sql, membership)?;
    let ((l_sk, l_ek), (r_sk, r_ek)) = (
        comp_left.write_key_bounds(tid, left_schema.table_id)?,
        comp_right.write_key_bounds(tid, right_schema.table_id)?,
    );
    let perc = PercolatorStorage::new(engine.clone());
    let ln = perc.approx_row_entries(tid, left_schema.table_id, &l_sk, &l_ek)?;
    let rn = perc.approx_row_entries(tid, right_schema.table_id, &r_sk, &r_ek)?;
    // File bounds include unrelated rows when an SST spans several tables.
    // A pushed exact membership test is applied before retaining build rows.
    let weight = |n: u64, scan: &CellScanSpec| {
        if scan.runtime_filters.iter().any(|f| matches!(f, RuntimeFilter::ExactI64{..} | RuntimeFilter::ExactStrBin{..})) {
            n.div_ceil(4)
        } else { n }
    };
    let build_left = match kind {
        CellJoinKind::Inner => weight(ln, left_scan) < weight(rn, right_scan),
        CellJoinKind::Semi => ln < rn && !membership && inequalities_sql.is_empty() && residual_on_sql.is_none(),
        CellJoinKind::Right => true,
        CellJoinKind::Left | CellJoinKind::Anti => false,
    };

    tracing::debug!(read_ts, left = left_schema.table_id, right = right_schema.table_id, ln, rn,
        left_filters = left_scan.runtime_filters.len(), right_filters = right_scan.runtime_filters.len(),
        build_left, "colocated join estimates");
    let (mut ht, mut right_has_null) = (JoinHashTable::with_capacity(0), false);
    let (b_schema, b_spec, b_comp, b_side, b_idx) = if build_left {
        (left_schema, left_scan, comp_left, 0usize, 0usize)
    } else {
        (right_schema, right_scan, &comp_right, 1usize, 1usize)
    };
    stream_scan_range_opts(engine, b_schema, tid, read_ts, b_spec, b_comp, None, true, true, b_idx, budget, prof, |row, b| {
        charge_join_row(b, &row)?;
        let h = mk.hash(&row, b_side)?;
        if !build_left && membership && h.is_none() {
            right_has_null = true;
        }
        ht.insert(row, h);
        Ok(true)
    })
    .await?;

    let comp_agg = fused_agg.map(CompiledFusedAgg::compile).transpose()?;
    let (mut agg_sink, mut out_rows, mut joined_buf) = (comp_agg.as_ref().map(FusedAggSink::new), Vec::new(), Vec::new());
    let skip_probe = (matches!(kind, CellJoinKind::Inner | CellJoinKind::Semi) && ht.rows.is_empty())
        || (membership && kind == CellJoinKind::Anti && right_has_null);
    if !skip_probe && build_left && kind == CellJoinKind::Semi {
        // One bit per retained left row, including duplicates. A repeated
        // match on the probe side must not multiply the left row.
        budget.charge_mem(ht.rows.len().div_ceil(8) as u64)?;
        let mut matched = vec![0u8; ht.rows.len().div_ceil(8)];
        stream_scan_range_opts(engine, right_schema, tid, read_ts, right_scan, &comp_right, None, true, true, 1, budget, prof, |row, b| {
            let mut i = mk.hash(&row, 1)?.and_then(|k| ht.index.get(&k).copied()).unwrap_or(END);
            let mut steps = 0;
            while i != END {
                steps += 1;
                b.tick(steps)?;
                let bit = 1 << (i % 8);
                if matched[i/8] & bit == 0 && mk.matches(&ht.rows[i], &row)? {
                    matched[i/8] |= bit;
                }
                i = ht.next[i];
            }
            Ok(true)
        }).await?;
        for (i, row) in ht.rows.into_iter().enumerate() {
            budget.tick(i)?;
            if matched[i/8] & (1 << (i%8)) != 0 {
                // The build row has already been charged.
                if let Some(s) = &mut agg_sink { s.feed(&row, budget)?; }
                else { out_rows.push(row); }
            }
        }
    } else if !skip_probe {
        // Range counts ignore predicates. Wait for the filtered build, then
        // estimate inner matches assuming uniform keys. Skew or probe filters
        // can invalidate that estimate, so every emitted row is still charged.
        if kind == CellJoinKind::Inner && fused_agg.is_none() {
            let (build, probe) = if build_left { (ln, rn) } else { (rn, ln) };
            let row_bytes = (32 + out_cols.len() * std::mem::size_of::<Datum>()) as u64;
            let matches = probe.saturating_mul(ht.rows.len() as u64) / build.max(1);
            if matches.saturating_mul(row_bytes) > budget.remaining_bytes() {
                return Err(paged_join_refusal().into());
            }
        }
        let pad = vec![Datum::Null; if build_left { left_cols.len() } else { right_cols.len() }];
        let (p_schema, p_spec, p_comp, p_idx) = if build_left {
            (right_schema, right_scan, &comp_right, 1usize)
        } else {
            (left_schema, left_scan, comp_left, 0usize)
        };
        stream_scan_range_opts(engine, p_schema, tid, read_ts, p_spec, p_comp, None, true, true, p_idx, budget, prof, |probe_row, b| {
            probe_join_row(probe_row, !build_left, kind, membership, right_has_null, &mk, &ht, &pad, &mut agg_sink, &mut out_rows, &mut joined_buf, b)?;
            Ok(true)
        })
        .await?;
    }
    Ok(match agg_sink {
        Some(sink) => CellTaskOutput::PartialAgg { batch: sink.into_batch(), profile: prof.snapshot() },
        None => CellTaskOutput::Rows { cols: out_cols, rows: out_rows, profile: prof.snapshot() },
    })
}

pub type CellBatchKeys = Vec<(String, Vec<Bytes>)>;

/// Wave 5B.1: Compiled shard-pushdown plan for a single-table `DistributedSelect` query,
/// optionally wiring `CellStage::TopN` so each shard returns at most `limit + offset` rows,
/// and per-cell routed `BatchKeys` when `WHERE pk IN (...)` matches the partition key.
#[derive(Clone)]
pub struct NativeSelectPushdown {
    pub spec: CellTaskSpec,
    pub columns: Vec<simpledb_common::ColumnMeta>,
    pub scan_colls: Vec<Collation>,
    pub visible_remap: Vec<usize>,
    pub order_by: Vec<(usize, bool, Option<bool>)>,
    pub distinct: bool,
    pub offset: usize,
    pub limit: Option<usize>,
    pub batch_keys_by_cell: Option<CellBatchKeys>,
}

fn coerce_exact_pk_literal(v: Datum, pk_dt: &DataType) -> Option<Datum> {
    // I-UNSIGNED-TAG: Match `Datum::cast_to` storage tags: UnsignedTinyInt/SmallInt/Int are stored
    // as `Datum::Int64` (`MC_INT64`), whereas only `UnsignedBigInt` uses `Datum::UInt64` (`MC_UINT64`).
    match pk_dt {
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
            let n = match v {
                Datum::Int64(i) => i,
                Datum::UInt64(u) => i64::try_from(u).ok()?,
                _ => return None,
            };
            let ok = match pk_dt {
                DataType::TinyInt => i8::try_from(n).is_ok(),
                DataType::SmallInt => i16::try_from(n).is_ok(),
                DataType::Int => i32::try_from(n).is_ok(),
                _ => true,
            };
            ok.then_some(Datum::Int64(n))
        }
        DataType::UnsignedTinyInt | DataType::UnsignedSmallInt | DataType::UnsignedInt => {
            let u = match v {
                Datum::UInt64(u) => u,
                Datum::Int64(i) if i >= 0 => i as u64,
                _ => return None,
            };
            let ok = match pk_dt {
                DataType::UnsignedTinyInt => u8::try_from(u).is_ok(),
                DataType::UnsignedSmallInt => u16::try_from(u).is_ok(),
                DataType::UnsignedInt => u32::try_from(u).is_ok(),
                _ => false,
            };
            ok.then_some(Datum::Int64(u as i64))
        }
        DataType::UnsignedBigInt => match v {
            Datum::UInt64(_) => Some(v),
            Datum::Int64(i) if i >= 0 => Some(Datum::UInt64(i as u64)),
            _ => None,
        },
        DataType::Date => matches!(v, Datum::Date(_)).then_some(v),
        DataType::Timestamp => matches!(v, Datum::Timestamp(_)).then_some(v),
        DataType::Varchar(_) | DataType::Text => matches!(v, Datum::String(_)).then_some(v),
        _ => None,
    }
}

fn collect_and_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Nested(inner) => collect_and_conjuncts(inner, out),
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            collect_and_conjuncts(left, out);
            collect_and_conjuncts(right, out);
        }
        other => out.push(other),
    }
}

/// Extract per-cell routed `CellAccess::BatchKeys` when a single-column PK partitioned on
/// that same PK column has a constant `WHERE pk IN (k1, ..., kN)` predicate.
fn extract_pk_in_batch_keys(
    schema: &TableSchema,
    selection: Option<&Expr>,
    scope: &RowScope,
) -> DbResult<Option<CellBatchKeys>> {
    let Some(where_expr) = selection else {
        return Ok(None);
    };
    if schema.has_implicit_rowid {
        return Ok(None);
    }
    let pk_indices = schema.pk_col_indices();
    if pk_indices.len() != 1 {
        return Ok(None);
    }
    let pk_ci = pk_indices[0];
    let pk_col = &schema.columns[pk_ci];
    if matches!(pk_col.data_type, DataType::Varchar(_) | DataType::Text)
        && pk_col.collation.normalizes_keys()
    {
        return Ok(None);
    }
    let Some(part_spec) = schema.partition.as_ref() else {
        return Ok(None);
    };
    let part_cols = part_spec.partition_columns();
    if part_cols.len() != 1 || schema.column_index(part_cols[0]) != Some(pk_ci) {
        return Ok(None);
    }

    let mut conjuncts = Vec::new();
    collect_and_conjuncts(where_expr, &mut conjuncts);
    for conj in conjuncts {
        let Expr::In {
            expr,
            target: ast::InTarget::List(list),
            negated: false,
            ..
        } = conj
        else {
            continue;
        };
        if list.is_empty() || list.len() > MAX_BATCH_LOOKUP_KEYS {
            continue;
        }
        if ex::try_resolve_col(expr, scope) != Some(pk_ci) {
            continue;
        }
        let empty_scope = RowScope::default();
        let mut per_cell: std::collections::BTreeMap<String, std::collections::BTreeSet<Bytes>> =
            std::collections::BTreeMap::new();
        let mut all_valid = true;
        for item in list {
            let Ok(val) = ex::eval_expr(item, &[], &empty_scope) else {
                all_valid = false;
                break;
            };
            if val.is_null() {
                continue;
            }
            let Some(exact) = coerce_exact_pk_literal(val, &pk_col.data_type) else {
                all_valid = false;
                break;
            };
            let part_idx = part_spec.route_values(std::slice::from_ref(&exact))?;
            let Some(pl) = part_spec.placement_for(part_idx) else {
                all_valid = false;
                break;
            };
            let key = cd::encode_mvcc_row_logical_key(&cd::encode_pk_suffix(&[exact]));
            per_cell.entry(pl.cell_id.clone()).or_default().insert(key);
        }
        if all_valid {
            return Ok(Some(
                per_cell
                    .into_iter()
                    .map(|(cid, ks)| (cid, ks.into_iter().collect()))
                    .collect(),
            ));
        }
    }
    Ok(None)
}

/// Try to compile a single-table `DistributedSelect` SQL string into a pushed-down `CellTaskSpec`
/// (projected columns, pushed WHERE filters, and `CellStage::TopN` when `ORDER BY / LIMIT` applies).
/// Returns `Ok(None)` for shapes that need full SQL engine expression projection or row locking.
pub fn try_build_select_cell_task(
    schema: &TableSchema,
    sql: &str,
    params: &[Datum],
    sl: &dp::SortLimit,
) -> DbResult<Option<NativeSelectPushdown>> {
    let has_json = schema.columns.iter().any(|c| matches!(c.data_type, simpledb_common::DataType::Json));
    if sl.lock_for_update || sl.lock_for_share || sl.hidden_pk > 0 || (schema.has_implicit_rowid && has_json) {
        return Ok(None);
    }
    let mut stmt = (*dp::get_or_cache_stmt(sql, true)?.0).clone();
    if !params.is_empty() {
        ex::bind_params(&mut stmt, params, &mut 0)?;
    }
    let Statement::Query(q) = stmt else {
        return Ok(None);
    };
    if q.with.is_some() {
        return Ok(None);
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return Ok(None);
    };
    if sel.from.len() != 1
        || !sel.from[0].joins.is_empty()
        || sel.having.is_some()
        || sel.qualify.is_some()
        || sel.top.is_some()
        || !matches!(&sel.group_by, GroupByExpr::Expressions(g, m) if g.is_empty() && m.is_empty())
        || crate::window::projection_has_window(&sel.projection)
    {
        return Ok(None);
    }
    let has_subq = visit_expressions(&q, |e| {
        if matches!(
            e,
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::In { target: ast::InTarget::Subquery(_), .. }
        ) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break();
    if has_subq {
        return Ok(None);
    }
    let ast::TableFactor::Table { alias, .. } = &sel.from[0].relation else {
        return Ok(None);
    };
    let rel_alias = alias
        .as_ref()
        .map(|a| ex::ident_name(&a.name))
        .unwrap_or_else(|| schema.name.clone());
    let scope = crate::row_io::table_scope(schema, Some(&rel_alias));

    let mut raw_cols: Vec<usize> = Vec::with_capacity(sel.projection.len());
    let mut out_metas: Vec<simpledb_common::ColumnMeta> = Vec::with_capacity(sel.projection.len());
    for item in &sel.projection {
        match item {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                for (ci, col) in schema.visible_columns() {
                    raw_cols.push(ci);
                    out_metas.push(simpledb_common::ColumnMeta::simple(col.name.clone(), col.data_type.to_string()));
                }
            }
            SelectItem::UnnamedExpr(e) => {
                let Some(ci) = ex::try_resolve_col(e, &scope) else {
                    return Ok(None);
                };
                let col = &schema.columns[ci];
                raw_cols.push(ci);
                out_metas.push(simpledb_common::ColumnMeta::simple(col.name.clone(), col.data_type.to_string()));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let Some(ci) = ex::try_resolve_col(expr, &scope) else {
                    return Ok(None);
                };
                let col = &schema.columns[ci];
                raw_cols.push(ci);
                out_metas.push(simpledb_common::ColumnMeta::simple(ex::ident_name(alias), col.data_type.to_string()));
            }
            _ => return Ok(None),
        }
    }
    if raw_cols.is_empty() || sl.hidden > raw_cols.len() {
        return Ok(None);
    }
    let visible_cols = raw_cols.len() - sl.hidden;
    let mut order_by_schema: Vec<(usize, bool, Option<bool>)> = Vec::new();
    let mut unique_scan_cols: Vec<usize> = raw_cols.clone();
    if let Some(ast::OrderByKind::Expressions(oes)) = q.order_by.as_ref().map(|o| &o.kind) {
        if sl.hidden > 0 && sl.hidden == oes.len() {
            for (i, o) in oes.iter().enumerate() {
                let desc = matches!(o.options.sort, Some(ast::OrderBySort::Desc));
                order_by_schema.push((raw_cols[visible_cols + i], desc, o.options.nulls_first));
            }
        } else {
            for o in oes {
                let desc = matches!(o.options.sort, Some(ast::OrderBySort::Desc));
                let schema_ci = if let Expr::Value(v) = &o.expr
                    && let ast::Value::Number(n, _) = &v.value
                    && let Ok(p) = n.parse::<usize>()
                    && p >= 1
                    && p <= visible_cols
                {
                    raw_cols[p - 1]
                } else if let Some(ci) = ex::try_resolve_col(&o.expr, &scope) {
                    unique_scan_cols.push(ci);
                    ci
                } else if let Expr::Identifier(id) = &o.expr
                    && let Some(existing) = out_metas[..visible_cols]
                        .iter()
                        .position(|m| m.name.eq_ignore_ascii_case(&id.value))
                {
                    raw_cols[existing]
                } else {
                    return Ok(None);
                };
                order_by_schema.push((schema_ci, desc, o.options.nulls_first));
            }
        }
    }
    // CellScanSpec / JoinScan strictly requires ascending unique schema column indices.
    unique_scan_cols.sort_unstable();
    unique_scan_cols.dedup();
    let scan_colls: Vec<Collation> = unique_scan_cols
        .iter()
        .map(|&ci| schema.columns[ci].collation)
        .collect();
    let visible_remap: Vec<usize> = raw_cols[..visible_cols]
        .iter()
        .map(|ci| unique_scan_cols.binary_search(ci).unwrap())
        .collect();
    let order_by: Vec<(usize, bool, Option<bool>)> = order_by_schema
        .into_iter()
        .map(|(ci, desc, nf)| (unique_scan_cols.binary_search(&ci).unwrap(), desc, nf))
        .collect();
    out_metas.truncate(visible_cols);
    let filters = sel
        .selection
        .as_ref()
        .map(|w| vec![fmt_sql(w)])
        .unwrap_or_default();
    let stages = match sl.limit {
        Some(lim) if !sl.distinct => {
            let cap = lim.saturating_add(sl.offset);
            if cap <= MAX_DIST_CELL_ROWS {
                vec![CellStage::TopN {
                    order_by: order_by.clone(),
                    limit: cap,
                }]
            } else {
                vec![]
            }
        }
        _ => vec![],
    };
    let batch_keys_by_cell = extract_pk_in_batch_keys(schema, sel.selection.as_ref(), &scope)?;
    let spec = CellTaskSpec {
        version: CELL_TASK_VERSION,
        scan: CellScanSpec {
            alias: rel_alias,
            columns: unique_scan_cols,
            filters,
            access: CellAccess::Full,
            runtime_filters: Vec::new(),
        },
        stages,
    };
    Ok(Some(NativeSelectPushdown {
        spec,
        columns: out_metas,
        scan_colls,
        visible_remap,
        order_by,
        distinct: sl.distinct,
        offset: sl.offset,
        limit: sl.limit,
        batch_keys_by_cell,
    }))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PkRangeBoundOp {
    Ge,
    Gt,
    Le,
    Lt,
}

struct DirectPkRangeFast {
    out_cols: Vec<simpledb_common::ColumnMeta>,
    proj_col_indices: Vec<usize>,
    col_mask: Option<Vec<bool>>,
    reverse: bool,
    limit: usize,
    table_id: simpledb_common::TableId,
    num_schema_cols: usize,
    has_dup_proj: bool,
}

/// Instantiated single-partition PK range LIMIT fast scan metadata for 0-RTT leader-lease reads.
pub struct SingleShardRangeFast<'a> {
    pub cell_id: String,
    pub start_key: Bytes,
    pub end_key: Bytes,
    pub limit: usize,
    pub reverse: bool,
    pub col_mask: Option<&'a [bool]>,
    pub out_cols: &'a [simpledb_common::ColumnMeta],
    pub proj_col_indices: &'a [usize],
    pub num_schema_cols: usize,
    pub has_dup_proj: bool,
}

/// Precompiled template for parameterized single-table PK range `DistributedSelect` queries
/// (e.g. `SELECT ... FROM t WHERE id >= ? AND id < ? ORDER BY id ASC LIMIT 100`).
/// Instantiating with concrete `params` skips `plan_distributed_sql`, AST cloning, `bind_params`,
/// and `try_build_select_cell_task` completely while preserving exact partition pruning & filters.
pub struct ParamRangeSelectTemplate {
    pub meta: Arc<simpledb_catalog::GlobalTableMeta>,
    pub db: String,
    pub table: String,
    pk_col_idx: usize,
    pk_ident: String,
    param_count: usize,
    bounds: Vec<(PkRangeBoundOp, usize)>,
    static_filters: Vec<String>,
    prune_on_pk: bool,
    base_pushdown: NativeSelectPushdown,
    direct_fast: Option<DirectPkRangeFast>,
}

fn expr_has_placeholder(expr: &Expr) -> bool {
    visit_expressions(expr, |e| {
        if matches!(e, Expr::Value(v) if matches!(v.value, ast::Value::Placeholder(_))) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

fn is_bare_qmark(expr: &Expr) -> bool {
    let mut cur = expr;
    while let Expr::Nested(inner) = cur {
        cur = inner;
    }
    matches!(cur, Expr::Value(v) if matches!(&v.value, ast::Value::Placeholder(s) if s == "?"))
}

fn tighten_pk_bound(
    cur: &mut std::ops::Bound<Datum>,
    cand: std::ops::Bound<Datum>,
    is_lower: bool,
) {
    use simpledb_catalog::partition::cmp_partition_datum;
    use std::cmp::Ordering;
    use std::ops::Bound::*;
    let replace = match (&*cur, &cand) {
        (Unbounded, _) => true,
        (Included(a), Included(b)) => {
            if is_lower {
                cmp_partition_datum(b, a) == Ordering::Greater
            } else {
                cmp_partition_datum(b, a) == Ordering::Less
            }
        }
        (Included(a), Excluded(b)) => {
            if is_lower {
                cmp_partition_datum(b, a) != Ordering::Less
            } else {
                cmp_partition_datum(b, a) != Ordering::Greater
            }
        }
        (Excluded(a), Included(b)) => {
            if is_lower {
                cmp_partition_datum(b, a) == Ordering::Greater
            } else {
                cmp_partition_datum(b, a) == Ordering::Less
            }
        }
        (Excluded(a), Excluded(b)) => {
            if is_lower {
                cmp_partition_datum(b, a) == Ordering::Greater
            } else {
                cmp_partition_datum(b, a) == Ordering::Less
            }
        }
        (_, Unbounded) => false,
    };
    if replace {
        *cur = cand;
    }
}

pub fn try_compile_param_range_select(
    meta: &Arc<simpledb_catalog::GlobalTableMeta>,
    raw_sql: &str,
    pushdown: &NativeSelectPushdown,
) -> Option<ParamRangeSelectTemplate> {
    if pushdown.batch_keys_by_cell.is_some() {
        return None;
    }
    let schema = &meta.schema;
    if schema.primary_key.len() != 1 {
        return None;
    }
    let pk_col_idx = schema.column_index(&schema.primary_key[0])?;
    let pk_col = &schema.columns[pk_col_idx];
    if !matches!(
        pk_col.data_type,
        DataType::TinyInt
            | DataType::SmallInt
            | DataType::Int
            | DataType::BigInt
            | DataType::UnsignedTinyInt
            | DataType::UnsignedSmallInt
            | DataType::UnsignedInt
            | DataType::UnsignedBigInt
    ) {
        return None;
    }
    let spec = schema.partition.as_ref()?;
    let stmt = dp::get_or_cache_stmt(raw_sql, true).ok()?.0;
    let Statement::Query(q) = stmt.as_ref() else {
        return None;
    };
    if q.with.is_some() {
        return None;
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    if sel.from.len() != 1 || !sel.from[0].joins.is_empty() {
        return None;
    }
    let where_expr = sel.selection.as_ref()?;
    // Count total `?` placeholders in the entire query vs inside WHERE so no placeholder in
    // SELECT / ORDER BY / LIMIT / OFFSET is ever missed.
    let mut total_ph = 0usize;
    let _ = visit_expressions(q, |e| {
        if matches!(e, Expr::Value(v) if matches!(v.value, ast::Value::Placeholder(_))) {
            total_ph += 1;
        }
        ControlFlow::<()>::Continue(())
    });
    let mut where_ph = 0usize;
    let _ = visit_expressions(where_expr, |e| {
        if matches!(e, Expr::Value(v) if matches!(v.value, ast::Value::Placeholder(_))) {
            where_ph += 1;
        }
        ControlFlow::<()>::Continue(())
    });
    if total_ph == 0 || total_ph != where_ph {
        return None;
    }
    let ast::TableFactor::Table { alias, .. } = &sel.from[0].relation else {
        return None;
    };
    let rel_alias = alias
        .as_ref()
        .map(|a| ex::ident_name(&a.name))
        .unwrap_or_else(|| schema.name.clone());
    let scope = crate::row_io::table_scope(schema, Some(&rel_alias));
    let mut conjuncts = Vec::new();
    collect_and_conjuncts(where_expr, &mut conjuncts);
    let mut bounds: Vec<(PkRangeBoundOp, usize)> = Vec::new();
    let mut static_filters: Vec<String> = Vec::new();
    let mut next_param = 0usize;
    for conj in conjuncts {
        if !expr_has_placeholder(conj) {
            static_filters.push(fmt_sql(conj));
            continue;
        }
        let mut cur = conj;
        while let Expr::Nested(inner) = cur {
            cur = inner;
        }
        match cur {
            Expr::BinaryOp { left, op, right } => {
                if ex::try_resolve_col(left, &scope) == Some(pk_col_idx) && is_bare_qmark(right) {
                    let bop = match op {
                        ast::BinaryOperator::GtEq => PkRangeBoundOp::Ge,
                        ast::BinaryOperator::Gt => PkRangeBoundOp::Gt,
                        ast::BinaryOperator::LtEq => PkRangeBoundOp::Le,
                        ast::BinaryOperator::Lt => PkRangeBoundOp::Lt,
                        _ => return None,
                    };
                    bounds.push((bop, next_param));
                    next_param += 1;
                } else if is_bare_qmark(left)
                    && ex::try_resolve_col(right, &scope) == Some(pk_col_idx)
                {
                    let bop = match op {
                        ast::BinaryOperator::GtEq => PkRangeBoundOp::Le,
                        ast::BinaryOperator::Gt => PkRangeBoundOp::Lt,
                        ast::BinaryOperator::LtEq => PkRangeBoundOp::Ge,
                        ast::BinaryOperator::Lt => PkRangeBoundOp::Gt,
                        _ => return None,
                    };
                    bounds.push((bop, next_param));
                    next_param += 1;
                } else {
                    return None;
                }
            }
            Expr::Between {
                expr,
                negated: false,
                low,
                high,
            } if ex::try_resolve_col(expr, &scope) == Some(pk_col_idx)
                && is_bare_qmark(low)
                && is_bare_qmark(high) =>
            {
                bounds.push((PkRangeBoundOp::Ge, next_param));
                bounds.push((PkRangeBoundOp::Le, next_param + 1));
                next_param += 2;
            }
            _ => return None,
        }
    }
    if bounds.is_empty() || next_param != total_ph {
        return None;
    }
    let pcols = spec.partition_columns();
    let prune_on_pk = pcols.len() == 1 && pcols[0].eq_ignore_ascii_case(&pk_col.name);
    if !prune_on_pk && !static_filters.is_empty() {
        return None;
    }
    let direct_fast = (prune_on_pk
        && static_filters.is_empty()
        && !schema.has_implicit_rowid
        && !schema
            .columns
            .iter()
            .any(|c| c.generated.as_ref().is_some_and(|g| !g.stored) || c.default_expr_sql.is_some())
        && !pushdown.distinct
        && pushdown.offset == 0)
        .then(|| {
            let limit = pushdown.limit.filter(|&l| (1..=1024).contains(&l))?;
            let reverse = match pushdown.order_by.as_slice() {
                [] => false,
                [(scan_pos, desc, _)]
                    if pushdown.spec.scan.columns.get(*scan_pos) == Some(&pk_col_idx) =>
                {
                    *desc
                }
                _ => return None,
            };
            let proj_col_indices: Vec<usize> = pushdown
                .visible_remap
                .iter()
                .map(|&sp| pushdown.spec.scan.columns.get(sp).copied())
                .collect::<Option<Vec<_>>>()?;
            if proj_col_indices.len() != pushdown.columns.len() {
                return None;
            }
            let num_schema_cols = schema.columns.len();
            let mut mask = vec![false; num_schema_cols];
            let mut has_dup_proj = false;
            for &ci in &proj_col_indices {
                if ci >= num_schema_cols {
                    return None;
                }
                if mask[ci] {
                    has_dup_proj = true;
                }
                mask[ci] = true;
            }
            let col_mask = mask.iter().any(|&b| !b).then_some(mask);
            Some(DirectPkRangeFast {
                out_cols: pushdown.columns.clone(),
                proj_col_indices,
                col_mask,
                reverse,
                limit,
                table_id: schema.table_id,
                num_schema_cols,
                has_dup_proj,
            })
        })
        .flatten();
    let mut base_pushdown = pushdown.clone();
    base_pushdown.spec.scan.filters.clear();
    let escaped = pk_col.name.replace('`', "``");
    Some(ParamRangeSelectTemplate {
        meta: meta.clone(),
        db: meta.db_name.clone(),
        table: meta.schema.name.clone(),
        pk_col_idx,
        pk_ident: format!("`{escaped}`"),
        param_count: total_ph,
        bounds,
        static_filters,
        prune_on_pk,
        base_pushdown,
        direct_fast,
    })
}

impl ParamRangeSelectTemplate {
    /// Instantiate a 0-RTT direct single-partition PK range LIMIT scan when the concrete
    /// `params` prune to exactly one `Active` partition and the query has zero residual filters.
    pub fn instantiate_single_shard_fast(
        &self,
        tid: TenantId,
        params: &[Datum],
    ) -> Option<SingleShardRangeFast<'_>> {
        let fast = self.direct_fast.as_ref()?;
        if params.len() != self.param_count {
            return None;
        }
        let pk_col = self.meta.schema.columns.get(self.pk_col_idx)?;
        let spec = self.meta.schema.partition.as_ref()?;
        let mut lo = std::ops::Bound::Unbounded;
        let mut hi = std::ops::Bound::Unbounded;
        for &(op, pidx) in &self.bounds {
            let v = coerce_exact_pk_literal(params[pidx].clone(), &pk_col.data_type)?;
            match op {
                PkRangeBoundOp::Ge => {
                    tighten_pk_bound(&mut lo, std::ops::Bound::Included(v), true);
                }
                PkRangeBoundOp::Gt => {
                    tighten_pk_bound(&mut lo, std::ops::Bound::Excluded(v), true);
                }
                PkRangeBoundOp::Le => {
                    tighten_pk_bound(&mut hi, std::ops::Bound::Included(v), false);
                }
                PkRangeBoundOp::Lt => {
                    tighten_pk_bound(&mut hi, std::ops::Bound::Excluded(v), false);
                }
            }
        }
        let parts = spec.prune_range(lo.as_ref(), hi.as_ref());
        if parts.len() != 1 {
            return None;
        }
        let pl = spec.placement_for(parts[0])?;
        if pl.state != simpledb_catalog::PartitionState::Active {
            return None;
        }
        let table_prefix = cd::encode_table_row_prefix(tid, fast.table_id);
        let table_end = cd::prefix_end(&table_prefix)?;
        let start_key = match &lo {
            std::ops::Bound::Unbounded => table_prefix,
            std::ops::Bound::Included(d) => {
                cd::encode_row_key(tid, fast.table_id, std::slice::from_ref(d))
            }
            std::ops::Bound::Excluded(d) => {
                let k = cd::encode_row_key(tid, fast.table_id, std::slice::from_ref(d));
                cd::prefix_end(&k)?
            }
        };
        let end_key = match &hi {
            std::ops::Bound::Unbounded => table_end,
            std::ops::Bound::Excluded(d) => {
                cd::encode_row_key(tid, fast.table_id, std::slice::from_ref(d))
            }
            std::ops::Bound::Included(d) => {
                let k = cd::encode_row_key(tid, fast.table_id, std::slice::from_ref(d));
                cd::prefix_end(&k)?
            }
        };
        Some(SingleShardRangeFast {
            cell_id: pl.cell_id.clone(),
            start_key,
            end_key,
            limit: fast.limit,
            reverse: fast.reverse,
            col_mask: fast.col_mask.as_deref(),
            out_cols: &fast.out_cols,
            proj_col_indices: &fast.proj_col_indices,
            num_schema_cols: fast.num_schema_cols,
            has_dup_proj: fast.has_dup_proj,
        })
    }

    pub fn instantiate(
        &self,
        params: &[Datum],
    ) -> Option<(Vec<simpledb_catalog::PartitionPlacement>, NativeSelectPushdown)> {
        if params.len() != self.param_count {
            return None;
        }
        let pk_col = self.meta.schema.columns.get(self.pk_col_idx)?;
        let spec = self.meta.schema.partition.as_ref()?;
        let mut lo = std::ops::Bound::Unbounded;
        let mut hi = std::ops::Bound::Unbounded;
        let mut parts: Vec<String> =
            Vec::with_capacity(self.bounds.len() + self.static_filters.len());
        for &(op, pidx) in &self.bounds {
            let v = coerce_exact_pk_literal(params[pidx].clone(), &pk_col.data_type)?;
            let lit = match &v {
                Datum::Int64(n) => n.to_string(),
                Datum::UInt64(u) => u.to_string(),
                _ => return None,
            };
            let op_s = match op {
                PkRangeBoundOp::Ge => {
                    tighten_pk_bound(&mut lo, std::ops::Bound::Included(v), true);
                    ">="
                }
                PkRangeBoundOp::Gt => {
                    tighten_pk_bound(&mut lo, std::ops::Bound::Excluded(v), true);
                    ">"
                }
                PkRangeBoundOp::Le => {
                    tighten_pk_bound(&mut hi, std::ops::Bound::Included(v), false);
                    "<="
                }
                PkRangeBoundOp::Lt => {
                    tighten_pk_bound(&mut hi, std::ops::Bound::Excluded(v), false);
                    "<"
                }
            };
            parts.push(format!("{} {op_s} {lit}", self.pk_ident));
        }
        for sf in &self.static_filters {
            parts.push(format!("({sf})"));
        }
        let targets = if self.prune_on_pk {
            spec.prune_range(lo.as_ref(), hi.as_ref())
                .into_iter()
                .filter_map(|p| spec.placement_for(p).cloned())
                .collect()
        } else {
            spec.all_active_placements().into_iter().cloned().collect()
        };
        let mut pushdown = self.base_pushdown.clone();
        if !parts.is_empty() {
            pushdown.spec.scan.filters = vec![parts.join(" AND ")];
        }
        Some((targets, pushdown))
    }
}

#[cfg(test)]
mod param_range_cache_tests {
    use super::*;
    use simpledb_catalog::{ColumnDef, GlobalTableMeta, PartitionSpec, TableSchema};

    fn range_meta() -> Arc<GlobalTableMeta> {
        let mk_col = |col_id: u16, name: &str, data_type: DataType| ColumnDef {
            col_id,
            name: name.into(),
            data_type,
            declared_type: None,
            nullable: false,
            default_expr_sql: None,
            on_update_precision: None,
            auto_increment: false,
            generated: None,
            collation: Collation::default(),
            comment: None,
        };
        let cells = vec!["c0".into(), "c1".into(), "c2".into()];
        let spec = PartitionSpec::new_range(
            "id".into(),
            vec![
                ("p0".into(), Some(Datum::Int64(1000))),
                ("p1".into(), Some(Datum::Int64(2000))),
                ("p2".into(), None),
            ],
            &cells,
        )
        .unwrap();
        let schema = TableSchema {
            default_collation: Collation::default(),
            table_id: 10,
            db_id: 1,
            name: "bench_kv".into(),
            columns: vec![
                mk_col(0, "id", DataType::BigInt),
                mk_col(1, "grp", DataType::Int),
                mk_col(2, "val", DataType::Varchar(Some(256))),
            ],
            primary_key: vec!["id".into()],
            has_implicit_rowid: false,
            indexes: Vec::new(),
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: 3,
            next_index_id: 1,
            blob_inline_threshold_bytes: 4096,
            partition: Some(spec),
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        };
        Arc::new(GlobalTableMeta {
            tenant_slug: "default".into(),
            tenant_id: 1,
            db_name: "bench".into(),
            db_id: 1,
            schema,
            schema_version: 1,
            partition_epoch: 1,
            updated_at_ms: 0,
            state: simpledb_catalog::SchemaState::Public,
            index_states: Default::default(),
        })
    }

    #[test]
    fn compiles_and_instantiates_param_pk_range_select_with_exact_pruning() {
        let meta = range_meta();
        let sql = "SELECT id, grp FROM bench_kv WHERE id >= ? AND id < ? ORDER BY id ASC LIMIT 100";
        let sl = dp::SortLimit {
            order_by: vec![("id".into(), false)],
            limit: Some(100),
            ..Default::default()
        };
        let init = try_build_select_cell_task(
            &meta.schema,
            sql,
            &[Datum::Int64(10), Datum::Int64(50)],
            &sl,
        )
        .unwrap()
        .expect("should build pushdown");
        let tmpl = try_compile_param_range_select(&meta, sql, &init)
            .expect("should compile parameterized PK range template");

        // Single-partition range [100, 500) -> only p0 (c0)
        let (t1, p1) = tmpl
            .instantiate(&[Datum::Int64(100), Datum::Int64(500)])
            .expect("instantiate 1");
        assert_eq!(t1.len(), 1);
        assert_eq!(t1[0].cell_id, "c0");
        assert_eq!(p1.spec.scan.filters, vec!["`id` >= 100 AND `id` < 500"]);

        // Cross-partition range [900, 1500) -> p0 (c0) and p1 (c1)
        let (t2, p2) = tmpl
            .instantiate(&[Datum::Int64(900), Datum::Int64(1500)])
            .expect("instantiate 2");
        assert_eq!(t2.len(), 2);
        assert_eq!(t2[0].cell_id, "c0");
        assert_eq!(t2[1].cell_id, "c1");
        assert_eq!(p2.spec.scan.filters, vec!["`id` >= 900 AND `id` < 1500"]);

        // Empty range [500, 500) -> 0 targets
        let (t3, _) = tmpl
            .instantiate(&[Datum::Int64(500), Datum::Int64(500)])
            .expect("instantiate empty");
        assert!(t3.is_empty());

        // Non-integer param falls back (returns None)
        assert!(
            tmpl.instantiate(&[Datum::String("100".into()), Datum::Int64(500)])
                .is_none()
        );

        // Single-partition fast path yields exact physical row keys, limit, direction, and column mask.
        let fast = tmpl
            .instantiate_single_shard_fast(1, &[Datum::Int64(100), Datum::Int64(500)])
            .expect("single-shard fast range");
        assert_eq!(fast.cell_id, "c0");
        assert_eq!(fast.limit, 100);
        assert!(!fast.reverse);
        assert_eq!(fast.proj_col_indices, &[0, 1]);
        assert_eq!(fast.col_mask, Some([true, true, false].as_slice()));
        assert!(!fast.has_dup_proj);
        assert_eq!(fast.start_key, cd::encode_row_key(1, 10, &[Datum::Int64(100)]));
        assert_eq!(fast.end_key, cd::encode_row_key(1, 10, &[Datum::Int64(500)]));

        // Cross-partition range [900, 1500) must fall back (returns None).
        assert!(
            tmpl.instantiate_single_shard_fast(1, &[Datum::Int64(900), Datum::Int64(1500)])
                .is_none()
        );
    }

    #[test]
    fn single_shard_fast_handles_desc_exclusive_dup_proj_and_rejects_static_filters() {
        let meta = range_meta();
        // DESC with > and <= and duplicate projected column
        let sql_desc =
            "SELECT id, val, id FROM bench_kv WHERE id > ? AND id <= ? ORDER BY id DESC LIMIT 20";
        let sl_desc = dp::SortLimit {
            order_by: vec![("id".into(), true)],
            limit: Some(20),
            ..Default::default()
        };
        let init_desc = try_build_select_cell_task(
            &meta.schema,
            sql_desc,
            &[Datum::Int64(1000), Datum::Int64(1500)],
            &sl_desc,
        )
        .unwrap()
        .unwrap();
        let tmpl_desc = try_compile_param_range_select(&meta, sql_desc, &init_desc).unwrap();
        let fast = tmpl_desc
            .instantiate_single_shard_fast(1, &[Datum::Int64(1000), Datum::Int64(1500)])
            .expect("DESC fast range");
        assert_eq!(fast.cell_id, "c1");
        assert_eq!(fast.limit, 20);
        assert!(fast.reverse);
        assert_eq!(fast.proj_col_indices, &[0, 2, 0]);
        assert_eq!(fast.col_mask, Some([true, false, true].as_slice()));
        assert!(fast.has_dup_proj);
        // Exclusive > 1000 starts at key(1001); inclusive <= 1500 ends at key(1501).
        assert_eq!(fast.start_key, cd::encode_row_key(1, 10, &[Datum::Int64(1001)]));
        assert_eq!(fast.end_key, cd::encode_row_key(1, 10, &[Datum::Int64(1501)]));

        // Static residual filter (`AND grp = 5`) must NOT enable direct_fast (would truncate before filtering).
        let sql_filt = "SELECT id, grp FROM bench_kv WHERE id >= ? AND id < ? AND grp = 5 ORDER BY id ASC LIMIT 20";
        let sl_asc = dp::SortLimit {
            order_by: vec![("id".into(), false)],
            limit: Some(20),
            ..Default::default()
        };
        let init_filt = try_build_select_cell_task(
            &meta.schema,
            sql_filt,
            &[Datum::Int64(10), Datum::Int64(50)],
            &sl_asc,
        )
        .unwrap()
        .unwrap();
        let tmpl_filt = try_compile_param_range_select(&meta, sql_filt, &init_filt).unwrap();
        assert!(
            tmpl_filt
                .instantiate_single_shard_fast(1, &[Datum::Int64(10), Datum::Int64(50)])
                .is_none()
        );

        // Non-PK ORDER BY must NOT enable direct_fast.
        let sql_ord = "SELECT id, grp FROM bench_kv WHERE id >= ? AND id < ? ORDER BY grp ASC LIMIT 20";
        let sl_grp = dp::SortLimit {
            order_by: vec![("grp".into(), false)],
            limit: Some(20),
            ..Default::default()
        };
        let init_ord = try_build_select_cell_task(
            &meta.schema,
            sql_ord,
            &[Datum::Int64(10), Datum::Int64(50)],
            &sl_grp,
        )
        .unwrap()
        .unwrap();
        let tmpl_ord = try_compile_param_range_select(&meta, sql_ord, &init_ord).unwrap();
        assert!(
            tmpl_ord
                .instantiate_single_shard_fast(1, &[Datum::Int64(10), Datum::Int64(50)])
                .is_none()
        );
    }

    #[test]
    fn rejects_non_pk_or_limit_placeholders() {
        let meta = range_meta();
        let sl = dp::SortLimit {
            limit: Some(10),
            ..Default::default()
        };
        let sql_grp = "SELECT id FROM bench_kv WHERE id >= ? AND grp = ? LIMIT 10";
        let init = try_build_select_cell_task(
            &meta.schema,
            sql_grp,
            &[Datum::Int64(1), Datum::Int64(2)],
            &sl,
        )
        .unwrap()
        .unwrap();
        assert!(try_compile_param_range_select(&meta, sql_grp, &init).is_none());
    }
}

#[cfg(test)]
mod olap_part2_stage_tests {
    use super::*;
    use crate::dist_cell::cell_stage_insert_rows_budgeted;
    use simpledb_catalog::{ColumnDef, HashAlgo, PartitionSpec};
    use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
    use simpledb_common::{TenantContext, TenantQuota};
    use simpledb_storage::PrimaryStorage;
    use std::time::Duration;

    fn mk_col(col_id: u16, name: &str, data_type: DataType, nullable: bool) -> ColumnDef {
        ColumnDef {
            col_id,
            name: name.into(),
            data_type,
            declared_type: None,
            nullable,
            default_expr_sql: None,
            auto_increment: false,
            collation: Collation::Utf8mb4Bin,
            generated: None,
            on_update_precision: None,
            comment: None,
        }
    }

    fn mk_part_schema(
        table_id: u32,
        name: &str,
        cols: Vec<ColumnDef>,
        pk: Vec<&str>,
        part_col: &str,
    ) -> TableSchema {
        let part = PartitionSpec::new_hash(
            vec![part_col.into()],
            HashAlgo::ConsistentFmix,
            1,
            &["c0".into()],
        )
        .unwrap();
        let next_col_id = (cols.len() + 1) as u16;
        TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id,
            db_id: 1,
            name: name.into(),
            columns: cols,
            primary_key: pk.into_iter().map(str::to_owned).collect(),
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id,
            next_index_id: 1,
            blob_inline_threshold_bytes: 32,
            partition: Some(part),
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        }
    }

    #[tokio::test]
    async fn peer_groups_wire_serde_backward_compat_and_all_modes_execution() {
        // 1. Legacy JSON payload without the new fields deserializes with Q21 defaults.
        let legacy_json = r#"{"PeerGroups":{"group":0,"peer":1,"predicate_sql":"l1.l_receiptdate > l1.l_commitdate","allowed":[10,20]}}"#;
        let decoded: CellStage = serde_json::from_str(legacy_json).unwrap();
        match decoded {
            CellStage::PeerGroups {
                group,
                peer,
                predicate_sql,
                allowed,
                require_other_peer,
                forbid_other_qualifying_peer,
                qualifying_predicate_sql,
                require_predicate_sql,
                output_cols,
            } => {
                assert_eq!((group, peer), (0, 1));
                assert_eq!(predicate_sql, "l1.l_receiptdate > l1.l_commitdate");
                assert_eq!(allowed, Some(vec![10, 20]));
                assert!(require_other_peer);
                assert!(forbid_other_qualifying_peer);
                assert!(qualifying_predicate_sql.is_none());
                assert!(require_predicate_sql.is_none());
                assert!(output_cols.is_empty());
            }
            other => panic!("expected PeerGroups, got {other:?}"),
        }

        // JSON roundtrip of generalized PeerGroups stage.
        let stage_gen = CellStage::PeerGroups {
            group: 0,
            peer: 2,
            predicate_sql: String::new(),
            allowed: None,
            require_other_peer: false,
            forbid_other_qualifying_peer: true,
            qualifying_predicate_sql: Some("l1.l_receiptdate > l1.l_commitdate".into()),
            require_predicate_sql: None,
            output_cols: vec![0, 1, 2, 3],
        };
        let encoded = serde_json::to_string(&stage_gen).unwrap();
        let _: CellStage = serde_json::from_str(&encoded).unwrap();

        // 2. Real storage execution across ALL modes.
        let cfg = StorageConfig {
            object_store: ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            ..StorageConfig::default()
        };
        let primary = PrimaryStorage::open(cfg).await.unwrap();
        let eng: Arc<dyn StorageEngine> = primary.clone();
        let tenant = TenantContext::default_tenant();
        let qos = QueryQos::new(&tenant, Duration::from_secs(10), Default::default());

        let li_sch = mk_part_schema(
            610,
            "lineitem",
            vec![
                mk_col(1, "l_orderkey", DataType::BigInt, false),
                mk_col(2, "l_linenumber", DataType::BigInt, false),
                mk_col(3, "l_suppkey", DataType::BigInt, false),
                mk_col(4, "l_quantity", DataType::BigInt, false),
                mk_col(5, "l_commitdate", DataType::BigInt, false),
                mk_col(6, "l_receiptdate", DataType::BigInt, false),
            ],
            vec!["l_orderkey", "l_linenumber"],
            "l_orderkey",
        );
        // Groups:
        // Order 1: supp 10 (late, q=5), supp 10 (late, q=7), supp 20 (ontime, q=3)
        //   -> supp 10 is ONLY late supplier, has other peer (20).
        // Order 2: supp 10 (late, q=9), supp 20 (late, q=4)
        //   -> TWO distinct late suppliers -> fails NOT EXISTS late!
        // Order 3: supp 10 (late, q=11) only
        //   -> NO other peer -> fails EXISTS other peer, PASSES standalone NOT EXISTS!
        // Order 4: supp 10 (ontime, q=2), supp 20 (ontime, q=6)
        //   -> NO late rows at all!
        let rows = vec![
            vec![Datum::Int64(1), Datum::Int64(1), Datum::Int64(10), Datum::Int64(5), Datum::Int64(100), Datum::Int64(110)],
            vec![Datum::Int64(1), Datum::Int64(2), Datum::Int64(10), Datum::Int64(7), Datum::Int64(100), Datum::Int64(105)],
            vec![Datum::Int64(1), Datum::Int64(3), Datum::Int64(20), Datum::Int64(3), Datum::Int64(100), Datum::Int64(90)],
            vec![Datum::Int64(2), Datum::Int64(1), Datum::Int64(10), Datum::Int64(9), Datum::Int64(100), Datum::Int64(120)],
            vec![Datum::Int64(2), Datum::Int64(2), Datum::Int64(20), Datum::Int64(4), Datum::Int64(100), Datum::Int64(130)],
            vec![Datum::Int64(3), Datum::Int64(1), Datum::Int64(10), Datum::Int64(11), Datum::Int64(100), Datum::Int64(150)],
            vec![Datum::Int64(4), Datum::Int64(1), Datum::Int64(10), Datum::Int64(2), Datum::Int64(100), Datum::Int64(80)],
            vec![Datum::Int64(4), Datum::Int64(2), Datum::Int64(20), Datum::Int64(6), Datum::Int64(100), Datum::Int64(70)],
        ];
        let mut ov = HashMap::new();
        let (_, muts) = cell_stage_insert_rows_budgeted(
            &eng,
            &li_sch,
            1,
            &rows,
            false,
            10,
            &mut ov,
            CellBudget::from_qos(&qos),
        )
        .await
        .unwrap();
        PercolatorStorage::new(eng.clone())
            .commit_1pc(1, li_sch.table_id, 20, muts)
            .await
            .unwrap();

        let base_scan = CellScanSpec {
            alias: "l1".into(),
            columns: vec![0, 1, 2, 3, 4, 5],
            filters: vec![],
            access: CellAccess::Full,
            runtime_filters: vec![],
        };

        // Mode A: Q21 paired EXISTS + NOT EXISTS, allowed = Some([10]), 2 cols (fast_pair_mode).
        let out_a = execute_cell_task(
            &eng,
            &li_sch,
            None,
            1,
            30,
            CellTaskSpec {
                version: CELL_TASK_VERSION,
                scan: base_scan.clone(),
                stages: vec![CellStage::PeerGroups {
                    group: 0,
                    peer: 2,
                    predicate_sql: "l1.l_receiptdate > l1.l_commitdate".into(),
                    allowed: Some(vec![10]),
                    require_other_peer: true,
                    forbid_other_qualifying_peer: true,
                    qualifying_predicate_sql: None,
                    require_predicate_sql: None,
                    output_cols: vec![0, 2],
                }],
            },
            CellBudget::from_qos(&qos),
        )
        .await
        .unwrap();
        let CellTaskOutput::Rows { rows: ra, .. } = out_a else { panic!() };
        assert_eq!(
            ra,
            vec![
                vec![Datum::Int64(1), Datum::Int64(10)],
                vec![Datum::Int64(1), Datum::Int64(10)],
            ]
        );

        // Mode B: Standalone NOT EXISTS (filtered qualifying pred, unfiltered outer, allowed = None, 4 extra cols!).
        // Order 1: supp 10 rows PASS (supp 20 is not late), supp 20 row FAILS (supp 10 IS late).
        // Order 2: both FAIL.
        // Order 3: supp 10 PASSES.
        // Order 4: BOTH supp 10 & supp 20 PASS (no late rows at all).
        let out_b = execute_cell_task(
            &eng,
            &li_sch,
            None,
            1,
            30,
            CellTaskSpec {
                version: CELL_TASK_VERSION,
                scan: base_scan.clone(),
                stages: vec![CellStage::PeerGroups {
                    group: 0,
                    peer: 2,
                    predicate_sql: String::new(),
                    allowed: None,
                    require_other_peer: false,
                    forbid_other_qualifying_peer: true,
                    qualifying_predicate_sql: Some("l1.l_receiptdate > l1.l_commitdate".into()),
                    require_predicate_sql: None,
                    output_cols: vec![0, 1, 2, 3],
                }],
            },
            CellBudget::from_qos(&qos),
        )
        .await
        .unwrap();
        let CellTaskOutput::Rows { rows: rb, .. } = out_b else { panic!() };
        assert_eq!(
            rb,
            vec![
                vec![Datum::Int64(1), Datum::Int64(1), Datum::Int64(10), Datum::Int64(5)],
                vec![Datum::Int64(1), Datum::Int64(2), Datum::Int64(10), Datum::Int64(7)],
                vec![Datum::Int64(3), Datum::Int64(1), Datum::Int64(10), Datum::Int64(11)],
                vec![Datum::Int64(4), Datum::Int64(1), Datum::Int64(10), Datum::Int64(2)],
                vec![Datum::Int64(4), Datum::Int64(2), Datum::Int64(20), Datum::Int64(6)],
            ]
        );

        // Mode C: Standalone EXISTS other peer (outer late filter, allowed = None, extra col l_quantity).
        // Order 1: supp 10 rows (2 rows); Order 2: supp 10 & 20 (2 rows); Order 3: FAILS (no other peer); Order 4: fails outer filter.
        let out_c = execute_cell_task(
            &eng,
            &li_sch,
            None,
            1,
            30,
            CellTaskSpec {
                version: CELL_TASK_VERSION,
                scan: base_scan.clone(),
                stages: vec![CellStage::PeerGroups {
                    group: 0,
                    peer: 2,
                    predicate_sql: "l1.l_receiptdate > l1.l_commitdate".into(),
                    allowed: None,
                    require_other_peer: true,
                    forbid_other_qualifying_peer: false,
                    qualifying_predicate_sql: None,
                    require_predicate_sql: None,
                    output_cols: vec![0, 2, 3],
                }],
            },
            CellBudget::from_qos(&qos),
        )
        .await
        .unwrap();
        let CellTaskOutput::Rows { rows: rc, .. } = out_c else { panic!() };
        assert_eq!(
            rc,
            vec![
                vec![Datum::Int64(1), Datum::Int64(10), Datum::Int64(5)],
                vec![Datum::Int64(1), Datum::Int64(10), Datum::Int64(7)],
                vec![Datum::Int64(2), Datum::Int64(10), Datum::Int64(9)],
                vec![Datum::Int64(2), Datum::Int64(20), Datum::Int64(4)],
            ]
        );

        // Mode D: Tight memory budget triggers paged_join_refusal cleanly without leaking.
        let mut tight_t = TenantContext::default_tenant();
        tight_t.quota = TenantQuota {
            max_query_memory_bytes: 64 << 10,
            max_tenant_memory_bytes: 128 << 10,
            ..TenantQuota::default()
        };
        let tight_qos = QueryQos::new(&tight_t, Duration::from_secs(10), Default::default());
        let pre_hold = (64 << 10) - 64;
        tight_qos.try_alloc(pre_hold).unwrap();
        let err = execute_cell_task(
            &eng,
            &li_sch,
            None,
            1,
            30,
            CellTaskSpec {
                version: CELL_TASK_VERSION,
                scan: base_scan,
                stages: vec![CellStage::PeerGroups {
                    group: 0,
                    peer: 2,
                    predicate_sql: String::new(),
                    allowed: None,
                    require_other_peer: false,
                    forbid_other_qualifying_peer: true,
                    qualifying_predicate_sql: Some("l1.l_receiptdate > l1.l_commitdate".into()),
                    require_predicate_sql: None,
                    output_cols: vec![0, 1, 2, 3],
                }],
            },
            CellBudget::from_qos(&tight_qos),
        )
        .await
        .unwrap_err();
        assert!(needs_paged_join(&err.error), "tight budget must return PAGED_JOIN refusal");
        tight_qos.release_mem(pre_hold);
        assert_eq!(tight_qos.used_bytes(), 0);

        primary.graceful_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn compound_cell_task_supports_1key_2key_duplicates_and_optional_agg() {
        let cfg = StorageConfig {
            object_store: ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            ..StorageConfig::default()
        };
        let primary = PrimaryStorage::open(cfg).await.unwrap();
        let eng: Arc<dyn StorageEngine> = primary.clone();
        let tenant = TenantContext::default_tenant();
        let qos = QueryQos::new(&tenant, Duration::from_secs(10), Default::default());

        let fact_sch = mk_part_schema(
            620,
            "lineitem",
            vec![
                mk_col(1, "l_orderkey", DataType::BigInt, false),
                mk_col(2, "l_linenumber", DataType::BigInt, false),
                mk_col(3, "l_partkey", DataType::BigInt, false),
                mk_col(4, "l_suppkey", DataType::BigInt, false),
                mk_col(5, "l_quantity", DataType::BigInt, false),
                mk_col(6, "l_extendedprice", DataType::BigInt, false),
            ],
            vec!["l_orderkey", "l_linenumber"],
            "l_orderkey",
        );
        let hdr_sch = mk_part_schema(
            621,
            "orders",
            vec![
                mk_col(1, "o_orderkey", DataType::BigInt, false),
                mk_col(2, "o_year", DataType::BigInt, false),
            ],
            vec!["o_orderkey"],
            "o_orderkey",
        );
        let fact_rows = vec![
            vec![Datum::Int64(1), Datum::Int64(1), Datum::Int64(10), Datum::Int64(100), Datum::Int64(25), Datum::Int64(500)],
            vec![Datum::Int64(1), Datum::Int64(2), Datum::Int64(20), Datum::Int64(200), Datum::Int64(5), Datum::Int64(100)],
            vec![Datum::Int64(2), Datum::Int64(1), Datum::Int64(10), Datum::Int64(100), Datum::Int64(10), Datum::Int64(300)],
        ];
        let hdr_rows = vec![
            vec![Datum::Int64(1), Datum::Int64(1995)],
            vec![Datum::Int64(2), Datum::Int64(1996)],
        ];
        for (sch, rws) in [(&fact_sch, &fact_rows), (&hdr_sch, &hdr_rows)] {
            let mut ov = HashMap::new();
            let (_, muts) = cell_stage_insert_rows_budgeted(
                &eng,
                sch,
                1,
                rws,
                false,
                10,
                &mut ov,
                CellBudget::from_qos(&qos),
            )
            .await
            .unwrap();
            PercolatorStorage::new(eng.clone())
                .commit_1pc(1, sch.table_id, 20, muts)
                .await
                .unwrap();
        }

        let fact_scan = CellScanSpec {
            alias: "l".into(),
            columns: vec![0, 2, 3, 4, 5],
            filters: vec![],
            access: CellAccess::Full,
            runtime_filters: vec![],
        };
        let hdr_scan = CellScanSpec {
            alias: "o".into(),
            columns: vec![0, 1],
            filters: vec![],
            access: CellAccess::Full,
            runtime_filters: vec![],
        };
        let dim_cols_1k = vec![
            RelCol { alias: Some("p".into()), name: "p_partkey".into(), data_type: DataType::BigInt, collation: Collation::Utf8mb4Bin },
            RelCol { alias: Some("p".into()), name: "p_type".into(), data_type: DataType::Varchar(Some(16)), collation: Collation::Utf8mb4Bin },
        ];
        let dim_rows_1k = vec![
            vec![Datum::Int64(10), Datum::String("PROMO".into())],
        ];
        let mut stage_input_cols = fact_scan.out_cols(&fact_sch).unwrap();
        stage_input_cols.extend(hdr_scan.out_cols(&hdr_sch).unwrap());
        stage_input_cols.extend(dim_cols_1k.clone());

        // 1. 1-key lookup + ColocatedJoin(orders) + FusedPartialAgg with CASE WHEN expression.
        let fused = try_plan_fused_agg(
            &stage_input_cols,
            "SELECT p.p_type, SUM(CASE WHEN l.l_quantity > 20 THEN l.l_extendedprice * 2 ELSE l.l_extendedprice END) AS adj FROM __in GROUP BY p.p_type",
            &HashMap::new(),
        )
        .unwrap()
        .unwrap();
        let out_1k = execute_cell_task(
            &eng,
            &fact_sch,
            Some(&hdr_sch),
            1,
            30,
            CellTaskSpec {
                version: CELL_TASK_VERSION,
                scan: fact_scan.clone(),
                stages: vec![
                    CellStage::BroadcastHashJoin {
                        local_is_left: true,
                        kind: CellJoinKind::Inner,
                        build_cols: dim_cols_1k.clone(),
                        build_rows: dim_rows_1k.clone(),
                        equi_pairs_sql: vec![("l.l_partkey".into(), "p.p_partkey".into())],
                        inequalities_sql: vec![],
                        residual_on_sql: None,
                        membership: false,
                        right_has_null: false,
                    },
                    CellStage::ColocatedJoin {
                        right_scan: hdr_scan.clone(),
                        kind: CellJoinKind::Inner,
                        equi_pairs_sql: vec![("l.l_orderkey".into(), "o.o_orderkey".into())],
                        inequalities_sql: vec![],
                        residual_on_sql: None,
                        membership: false,
                    },
                    CellStage::FusedPartialAgg(fused.cell_spec.clone()),
                ],
            },
            CellBudget::from_qos(&qos),
        )
        .await
        .unwrap();
        let CellTaskOutput::PartialAgg { batch, .. } = out_1k else { panic!() };
        let merged = merge_fused_partial_agg(&fused, vec![batch], &qos).unwrap();
        // Order 1 (qty=25 > 20 -> 500*2 = 1000) + Order 2 (qty=10 -> 300) = 1300!
        assert_eq!(merged.rows, vec![vec![Datum::String("PROMO".into()), Datum::Int64(1300)]]);

        // 2. 1-key lookup + ColocatedJoin(orders) WITHOUT FusedPartialAgg (returns Rows).
        let out_rows = execute_cell_task(
            &eng,
            &fact_sch,
            Some(&hdr_sch),
            1,
            30,
            CellTaskSpec {
                version: CELL_TASK_VERSION,
                scan: fact_scan.clone(),
                stages: vec![
                    CellStage::BroadcastHashJoin {
                        local_is_left: true,
                        kind: CellJoinKind::Inner,
                        build_cols: dim_cols_1k,
                        build_rows: dim_rows_1k,
                        equi_pairs_sql: vec![("l.l_partkey".into(), "p.p_partkey".into())],
                        inequalities_sql: vec![],
                        residual_on_sql: None,
                        membership: false,
                        right_has_null: false,
                    },
                    CellStage::ColocatedJoin {
                        right_scan: hdr_scan.clone(),
                        kind: CellJoinKind::Inner,
                        equi_pairs_sql: vec![("l.l_orderkey".into(), "o.o_orderkey".into())],
                        inequalities_sql: vec![],
                        residual_on_sql: None,
                        membership: false,
                    },
                ],
            },
            CellBudget::from_qos(&qos),
        )
        .await
        .unwrap();
        let CellTaskOutput::Rows { rows: jr, .. } = out_rows else { panic!() };
        assert_eq!(jr.len(), 2);

        // 3. 2-key lookup with duplicate dimension keys falls back seamlessly from PairI64Unique to General!
        let dim_cols_2k = vec![
            RelCol { alias: Some("ps".into()), name: "ps_partkey".into(), data_type: DataType::BigInt, collation: Collation::Utf8mb4Bin },
            RelCol { alias: Some("ps".into()), name: "ps_suppkey".into(), data_type: DataType::BigInt, collation: Collation::Utf8mb4Bin },
            RelCol { alias: Some("ps".into()), name: "tag".into(), data_type: DataType::BigInt, collation: Collation::Utf8mb4Bin },
        ];
        let dim_rows_dup = vec![
            vec![Datum::Int64(10), Datum::Int64(100), Datum::Int64(1)],
            vec![Datum::Int64(10), Datum::Int64(100), Datum::Int64(2)],
        ];
        let out_dup = execute_cell_task(
            &eng,
            &fact_sch,
            Some(&hdr_sch),
            1,
            30,
            CellTaskSpec {
                version: CELL_TASK_VERSION,
                scan: fact_scan,
                stages: vec![
                    CellStage::BroadcastHashJoin {
                        local_is_left: true,
                        kind: CellJoinKind::Inner,
                        build_cols: dim_cols_2k,
                        build_rows: dim_rows_dup,
                        equi_pairs_sql: vec![
                            ("l.l_partkey".into(), "ps.ps_partkey".into()),
                            ("l.l_suppkey".into(), "ps.ps_suppkey".into()),
                        ],
                        inequalities_sql: vec![],
                        residual_on_sql: None,
                        membership: false,
                        right_has_null: false,
                    },
                    CellStage::ColocatedJoin {
                        right_scan: hdr_scan,
                        kind: CellJoinKind::Inner,
                        equi_pairs_sql: vec![("l.l_orderkey".into(), "o.o_orderkey".into())],
                        inequalities_sql: vec![],
                        residual_on_sql: None,
                        membership: false,
                    },
                ],
            },
            CellBudget::from_qos(&qos),
        )
        .await
        .unwrap();
        let CellTaskOutput::Rows { rows: dr, .. } = out_dup else { panic!() };
        // 2 matching fact rows * 2 duplicate dim rows = 4 output rows!
        assert_eq!(dr.len(), 4);

        primary.graceful_shutdown().await.unwrap();
    }
}
