//! Vectorized, node-shared `BroadcastHashJoin + FusedPartialAgg` and fused in-memory
//! integer-key Router Join+Agg engine.
//!
//! Eliminates:
//! - Duplicate hash-table builds across shards co-located on the same node (`OnceCell` cache)
//! - Per-row `Vec<Datum>` / `String` cloning during probe + `joined_buf` + `GroupTable` feeding
//! - `O(log N)` binary searches on dense `ExactI64` runtime filters (`DenseI64Bitset`)
//! - Router-side materialized joined-row intermediates when a join feeds a `FusedPartialAgg`

use super::*;
use crate::partial_agg::NumSum;
use crate::rel_plan::batch::FastKeyHasher;
use crate::rel_plan::physical::leaf::is_signed_int;
use bigdecimal::BigDecimal;
use std::collections::VecDeque;
use std::hash::BuildHasherDefault;
use std::sync::OnceLock;

type FastIntMap<K, V> = HashMap<K, V, BuildHasherDefault<FastKeyHasher>>;

const MAX_DENSE_SPAN: i128 = 4_000_000;
const FAST_PARALLEL_PROBE_THRESHOLD: u64 = 8_192;
const BCAST_CACHE_CAP: usize = 24;
const NULL_STR_ID: u32 = u32::MAX;

// ---------------------------------------------------------------------------
// 1. O(1) Dense I64 Bitset for RuntimeFilter::ExactI64
// ---------------------------------------------------------------------------

pub(super) struct DenseI64Bitset {
    pub(super) col_idx: usize,
    min: i64,
    len: u64,
    words: Vec<u64>,
}

impl DenseI64Bitset {
    pub(super) fn try_from_sorted(col_idx: usize, sorted_keys: &[i64]) -> Option<Self> {
        if sorted_keys.len() < 64 {
            return None;
        }
        let min = *sorted_keys.first()?;
        let max = *sorted_keys.last()?;
        let span = (max as i128) - (min as i128) + 1;
        if span <= 0 || span > MAX_DENSE_SPAN {
            return None;
        }
        let len = span as u64;
        let mut words = vec![0u64; (len as usize).div_ceil(64)];
        for &k in sorted_keys {
            let off = k.wrapping_sub(min) as u64 as usize;
            words[off >> 6] |= 1u64 << (off & 63);
        }
        Some(Self { col_idx, min, len, words })
    }

    #[inline]
    pub(super) fn contains(&self, v: i64) -> bool {
        let off = v.wrapping_sub(self.min) as u64;
        if off >= self.len {
            return false;
        }
        let idx = off as usize;
        (self.words[idx >> 6] & (1u64 << (idx & 63))) != 0
    }

    pub(super) fn filter_pax(
        &self,
        pax: &simpledb_storage::PaxBlock,
        sel: &mut Vec<u32>,
        fb: &mut Vec<u32>,
    ) -> DbResult<usize> {
        use simpledb_storage::PaxColKind;
        let start_n = sel.len();
        let fb_start = fb.len();
        let Some(meta) = pax.col_meta(self.col_idx) else {
            fb.extend_from_slice(sel);
            sel.clear();
            return Ok(0);
        };
        match meta.kind {
            PaxColKind::AllNull => {
                sel.clear();
                Ok(start_n)
            }
            PaxColKind::I64 => {
                let (_, bm, data) = pax
                    .fixed_col_raw(self.col_idx)
                    .ok_or_else(|| DbError::Corruption("PAX I64 bitset column mismatch".into()))?;
                let mut w = 0usize;
                for i in 0..sel.len() {
                    let ri = sel[i] as usize;
                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                        continue;
                    }
                    let v = i64::from_le_bytes(data[ri * 8..(ri + 1) * 8].try_into().unwrap());
                    if self.contains(v) {
                        sel[w] = sel[i];
                        w += 1;
                    }
                }
                sel.truncate(w);
                Ok(start_n - w - (fb.len() - fb_start))
            }
            _ => {
                fb.extend_from_slice(sel);
                sel.clear();
                Ok(0)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 2. Node-Shared Compiled Broadcast Plan Cache (OnceCell-deduplicated)
// ---------------------------------------------------------------------------

pub(super) enum CachedBroadcastPlan {
    FastIntAgg(Arc<FastIntJoinAggBuild>),
    Generic { mk: Arc<MatchKeys>, ht: Arc<JoinHashTable> },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BroadcastCacheKey {
    op_cache_id: u64,
    table_id: u32,
    schema_version: u64,
    local_is_left: bool,
    has_fused: bool,
    cols_sig: u64,
}

type BroadcastCacheEntry = (
    BroadcastCacheKey,
    Arc<tokio::sync::OnceCell<Arc<CachedBroadcastPlan>>>,
);

static BROADCAST_BUILD_CACHE: OnceLock<parking_lot::Mutex<VecDeque<BroadcastCacheEntry>>> =
    OnceLock::new();

fn hash_scan_cols(cols: &[usize]) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for &c in cols {
        h ^= c as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn get_or_build_broadcast_plan(
    op_cache_id: Option<u64>,
    primary: &TableSchema,
    scan_spec: &CellScanSpec,
    comp_scan: &CompiledCellScan,
    local_is_left: bool,
    kind: CellJoinKind,
    build_cols: &[RelCol],
    build_rows: &[Row],
    equi_pairs_sql: &[(String, String)],
    inequalities_sql: &[(String, String)],
    residual_on_sql: Option<&str>,
    membership: bool,
    fused_agg: Option<&FusedAggSpec>,
) -> DbResult<Arc<CachedBroadcastPlan>> {
    let build_once = || -> DbResult<Arc<CachedBroadcastPlan>> {
        if let Some(agg) = fused_agg
            && let Some(fast) = FastIntJoinAggBuild::try_compile_cell(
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
                agg,
            )?
        {
            return Ok(Arc::new(CachedBroadcastPlan::FastIntAgg(Arc::new(fast))));
        }
        let (left_cols, right_cols) = if local_is_left {
            (comp_scan.out_cols.as_slice(), build_cols)
        } else {
            (build_cols, comp_scan.out_cols.as_slice())
        };
        let mk = Arc::new(MatchKeys::compile(
            left_cols,
            right_cols,
            equi_pairs_sql,
            inequalities_sql,
            residual_on_sql,
            membership,
        )?);
        let build_side = usize::from(local_is_left);
        let mut ht = JoinHashTable::with_capacity(build_rows.len());
        for row in build_rows {
            let h = mk.hash(row, build_side)?;
            ht.insert(row.clone(), h);
        }
        Ok(Arc::new(CachedBroadcastPlan::Generic {
            mk,
            ht: Arc::new(ht),
        }))
    };

    let Some(op_id) = op_cache_id else {
        return build_once();
    };
    let key = BroadcastCacheKey {
        op_cache_id: op_id,
        table_id: primary.table_id,
        schema_version: primary.schema_version,
        local_is_left,
        has_fused: fused_agg.is_some(),
        cols_sig: hash_scan_cols(&scan_spec.columns),
    };
    let cache = BROADCAST_BUILD_CACHE.get_or_init(|| parking_lot::Mutex::new(VecDeque::new()));
    let cell = {
        let mut g = cache.lock();
        if let Some((_, existing)) = g.iter().find(|(k, _)| k == &key) {
            existing.clone()
        } else {
            let c = Arc::new(tokio::sync::OnceCell::new());
            if g.len() >= BCAST_CACHE_CAP {
                g.pop_front();
            }
            g.push_back((key, c.clone()));
            c
        }
    };
    cell.get_or_try_init(|| async { build_once() })
        .await
        .cloned()
}

// ---------------------------------------------------------------------------
// 3. Compact Fast Integer Join + Aggregation Plan & Build Index
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum GbOutputSource {
    /// Index into `build_groups[bgid][idx]`
    Build(usize),
    /// Index into `probe_gb_specs`
    Probe(usize),
}

#[derive(Debug, Clone, Copy)]
enum ProbeGbKind {
    Int,
    Str(Collation),
}

#[derive(Debug, Clone, Copy)]
struct ProbeGbSpec {
    /// Physical column index in `primary` (for cell PAX scan) OR index in probe `Row` (for router).
    col_idx: usize,
    kind: ProbeGbKind,
}

#[derive(Debug, Clone, Copy)]
enum AggOpKind {
    CountStar,
    /// Counts non-NULL values of any probe/build column
    CountCol,
    SumInt,
    AvgInt,
    MinInt,
    MaxInt,
}

#[derive(Debug, Clone, Copy)]
enum AggInputSource {
    None,
    /// Physical column index in probe table (cell scan) or probe row (router)
    Probe { col_idx: usize, is_int: bool },
    /// Index into `build_agg_vals[row_idx * build_agg_stride + slot]`
    Build { slot: usize },
}

#[derive(Debug, Clone, Copy)]
struct FastAggSpec {
    op: AggOpKind,
    src: AggInputSource,
}

enum FastIntIndex {
    Empty,
    /// Direct flat array `slots[key - min_key]` storing `payload_id + 1` (0 = miss).
    /// When `build_agg_stride == 0`, `payload_id` IS `build_group_id` directly!
    DenseUnique { min_key: i64, slots: Vec<u32> },
    /// Hash map with linked chain for sparse or duplicate build keys.
    /// `heads[key]` -> row index `r`; `next[r]` -> next row index (`u32::MAX` = end).
    HashMulti { heads: FastIntMap<i64, u32>, next: Vec<u32>, row_group_ids: Vec<u32> },
}

pub(super) struct FastIntJoinAggBuild {
    /// Probe join key column index (physical column in `primary` for CellTask, row index for Router).
    probe_key_col: usize,
    /// Unique build group tuples (indexed by `build_group_id: u32`).
    build_groups: Vec<Vec<Datum>>,
    /// Per-row build agg values (only populated when `build_agg_stride > 0`).
    /// For `CountCol` on non-int build cols, stores `Some(1)` for non-null and `None` for null.
    build_agg_stride: usize,
    build_agg_vals: Vec<Option<i64>>,
    /// Maps each build row index -> `build_group_id` when `DenseUnique` AND `build_agg_stride > 0`.
    dense_row_group_ids: Vec<u32>,
    index: FastIntIndex,
    min_key: i64,
    max_key: i64,
    has_keys: bool,
    gb_output_map: Vec<GbOutputSource>,
    probe_gb_specs: Vec<ProbeGbSpec>,
    agg_specs: Vec<FastAggSpec>,
    gb_colls: Vec<Collation>,
    agg_colls: Vec<Collation>,
    agg_items: Vec<PartialAggItem>,
    /// Physical columns needed from probe table during raw fallback decoding (CellTask only).
    probe_needed_mask: Option<Vec<bool>>,
    /// Whether `comp_scan.compiled.filters` are fully covered by `raw_preds`.
    filters_fully_covered: bool,
}

impl FastIntJoinAggBuild {
    #[allow(clippy::too_many_arguments)]
    fn try_compile_common(
        probe_cols: &[RelCol],
        probe_phys_map: Option<(&TableSchema, &[usize])>,
        build_cols: &[RelCol],
        build_rows: &[Row],
        local_is_left: bool,
        equi_pairs_sql: &[(String, String)],
        fused_agg: &FusedAggSpec,
        filters_fully_covered: bool,
        extra_needed_phys: Option<&[bool]>,
    ) -> DbResult<Option<Self>> {
        if equi_pairs_sql.len() != 1 || fused_agg.where_sql.is_some() {
            return Ok(None);
        }
        let (left_cols, right_cols) = if local_is_left {
            (probe_cols, build_cols)
        } else {
            (build_cols, probe_cols)
        };
        let total_cols = left_cols.len() + right_cols.len();
        if fused_agg.input_cols.len() != total_cols {
            return Ok(None);
        }
        let left_scope = RelTable { cols: left_cols.to_vec(), rows: Vec::new() }.build_scope();
        let right_scope = RelTable { cols: right_cols.to_vec(), rows: Vec::new() }.build_scope();
        let (lsql, rsql) = &equi_pairs_sql[0];
        let Some(lci) = parse_single_expr(lsql).ok().and_then(|e| ex::try_resolve_col(&e, &left_scope)) else {
            return Ok(None);
        };
        let Some(rci) = parse_single_expr(rsql).ok().and_then(|e| ex::try_resolve_col(&e, &right_scope)) else {
            return Ok(None);
        };
        let (probe_key_proj, build_key_ci) = if local_is_left { (lci, rci) } else { (rci, lci) };
        let (Some(probe_key_rel), Some(build_key_rel)) = (probe_cols.get(probe_key_proj), build_cols.get(build_key_ci)) else {
            return Ok(None);
        };
        if !is_signed_int(&probe_key_rel.data_type) || !is_signed_int(&build_key_rel.data_type) {
            return Ok(None);
        }
        let map_probe_col = |proj_ci: usize| -> Option<usize> {
            match probe_phys_map {
                Some((_, cols)) => cols.get(proj_ci).copied(),
                None => Some(proj_ci),
            }
        };
        let Some(probe_key_col) = map_probe_col(probe_key_proj) else {
            return Ok(None);
        };
        if let Some((schema, _)) = probe_phys_map
            && !schema.columns.get(probe_key_col).is_some_and(|c| is_signed_int(&c.data_type))
        {
            return Ok(None);
        }

        // Map fused_agg.input_cols index -> (is_probe, side_col_idx)
        let probe_start = if local_is_left { 0 } else { build_cols.len() };
        let probe_end = probe_start + probe_cols.len();
        let build_start = if local_is_left { probe_cols.len() } else { 0 };
        let agg_scope = RelTable { cols: fused_agg.input_cols.clone(), rows: Vec::new() }.build_scope();

        let mut build_gb_cols: Vec<(usize, Collation)> = Vec::new();
        let mut probe_gb_specs: Vec<ProbeGbSpec> = Vec::new();
        let mut gb_output_map: Vec<GbOutputSource> = Vec::with_capacity(fused_agg.group_by_sql.len());
        let mut gb_colls: Vec<Collation> = Vec::with_capacity(fused_agg.group_by_sql.len());

        for gsql in &fused_agg.group_by_sql {
            let Ok(ge) = parse_single_expr(gsql) else { return Ok(None) };
            let Some(ici) = ex::try_resolve_col(&ge, &agg_scope) else { return Ok(None) };
            let coll = ex::expr_collation(&ge, &agg_scope);
            if coll == Collation::GbkChineseCi {
                return Ok(None);
            }
            gb_colls.push(coll);
            if ici >= probe_start && ici < probe_end {
                let pproj = ici - probe_start;
                let Some(pcol) = map_probe_col(pproj) else { return Ok(None) };
                let dt = &probe_cols[pproj].data_type;
                let kind = if is_signed_int(dt) {
                    ProbeGbKind::Int
                } else if matches!(dt, DataType::Varchar(_) | DataType::Text) {
                    ProbeGbKind::Str(coll)
                } else {
                    return Ok(None);
                };
                let idx = probe_gb_specs.len();
                probe_gb_specs.push(ProbeGbSpec { col_idx: pcol, kind });
                gb_output_map.push(GbOutputSource::Probe(idx));
            } else {
                let bci = ici - build_start;
                let idx = build_gb_cols.len();
                build_gb_cols.push((bci, coll));
                gb_output_map.push(GbOutputSource::Build(idx));
            }
        }
        if probe_gb_specs.len() > 4 {
            return Ok(None);
        }

        let mut build_agg_cols: Vec<(usize, bool)> = Vec::new(); // (build_ci, is_int)
        let mut agg_specs: Vec<FastAggSpec> = Vec::with_capacity(fused_agg.agg_items.len());
        let mut agg_colls: Vec<Collation> = Vec::with_capacity(fused_agg.agg_items.len());
        for it in &fused_agg.agg_items {
            match &it.op {
                crate::partial_agg::PartialAggOp::CountStar => {
                    agg_colls.push(Collation::Utf8mb4Bin);
                    agg_specs.push(FastAggSpec { op: AggOpKind::CountStar, src: AggInputSource::None });
                }
                crate::partial_agg::PartialAggOp::CountExpr { expr_sql, distinct: false }
                | crate::partial_agg::PartialAggOp::Sum { expr_sql, distinct: false }
                | crate::partial_agg::PartialAggOp::Avg { expr_sql, distinct: false }
                | crate::partial_agg::PartialAggOp::Min { expr_sql }
                | crate::partial_agg::PartialAggOp::Max { expr_sql } => {
                    let Ok(ae) = parse_single_expr(expr_sql) else { return Ok(None) };
                    let Some(ici) = ex::try_resolve_col(&ae, &agg_scope) else { return Ok(None) };
                    let coll = ex::expr_collation(&ae, &agg_scope);
                    let kind = match &it.op {
                        crate::partial_agg::PartialAggOp::CountExpr { .. } => AggOpKind::CountCol,
                        crate::partial_agg::PartialAggOp::Sum { .. } => AggOpKind::SumInt,
                        crate::partial_agg::PartialAggOp::Avg { .. } => AggOpKind::AvgInt,
                        crate::partial_agg::PartialAggOp::Min { .. } => AggOpKind::MinInt,
                        crate::partial_agg::PartialAggOp::Max { .. } => AggOpKind::MaxInt,
                        _ => unreachable!(),
                    };
                    let needs_int = !matches!(kind, AggOpKind::CountCol);
                    agg_colls.push(coll);
                    if ici >= probe_start && ici < probe_end {
                        let pproj = ici - probe_start;
                        let dt = &probe_cols[pproj].data_type;
                        let is_int = is_signed_int(dt);
                        if needs_int && !is_int {
                            return Ok(None);
                        }
                        let Some(pcol) = map_probe_col(pproj) else { return Ok(None) };
                        agg_specs.push(FastAggSpec {
                            op: kind,
                            src: AggInputSource::Probe { col_idx: pcol, is_int },
                        });
                    } else {
                        let bci = ici - build_start;
                        let dt = &build_cols[bci].data_type;
                        let is_int = is_signed_int(dt);
                        if needs_int && !is_int {
                            return Ok(None);
                        }
                        let slot = build_agg_cols.len();
                        build_agg_cols.push((bci, is_int));
                        agg_specs.push(FastAggSpec {
                            op: kind,
                            src: AggInputSource::Build { slot },
                        });
                    }
                }
                _ => return Ok(None),
            }
        }

        // Build dictionary of unique build group tuples and extract keys + optional build agg vals.
        let mut build_groups: Vec<Vec<Datum>> = Vec::new();
        let mut bg_map: HashMap<Vec<EqKey>, u32, BuildHasherDefault<FastKeyHasher>> = HashMap::default();
        let mut keys: Vec<i64> = Vec::with_capacity(build_rows.len());
        let mut row_group_ids: Vec<u32> = Vec::with_capacity(build_rows.len());
        let build_agg_stride = build_agg_cols.len();
        let mut build_agg_vals: Vec<Option<i64>> = Vec::with_capacity(build_rows.len() * build_agg_stride);
        let mut eq_scratch: Vec<EqKey> = Vec::with_capacity(build_gb_cols.len());
        let mut min_key = i64::MAX;
        let mut max_key = i64::MIN;

        for row in build_rows {
            let key = match row.get(build_key_ci) {
                None | Some(Datum::Null) => continue,
                Some(Datum::Int64(v)) => *v,
                Some(Datum::UInt64(u)) => match i64::try_from(*u) {
                    Ok(v) => v,
                    Err(_) => return Ok(None),
                },
                _ => return Ok(None),
            };
            if key < min_key { min_key = key; }
            if key > max_key { max_key = key; }

            let bgid = if build_gb_cols.is_empty() {
                if build_groups.is_empty() {
                    build_groups.push(Vec::new());
                }
                0u32
            } else {
                eq_scratch.clear();
                for &(bci, coll) in &build_gb_cols {
                    let d = row.get(bci).unwrap_or(&Datum::Null);
                    if matches!(d, Datum::Bytes(_) | Datum::Jsonb(_)) && coll.normalizes_keys() {
                        return Ok(None);
                    }
                    eq_scratch.push(EqKey::from_datum(d, coll));
                }
                if let Some(&id) = bg_map.get(eq_scratch.as_slice()) {
                    id
                } else {
                    let id = build_groups.len() as u32;
                    let tuple = build_gb_cols
                        .iter()
                        .map(|&(bci, _)| row.get(bci).cloned().unwrap_or(Datum::Null))
                        .collect();
                    bg_map.insert(eq_scratch.clone(), id);
                    build_groups.push(tuple);
                    id
                }
            };

            if build_agg_stride > 0 {
                for &(bci, is_int) in &build_agg_cols {
                    let val = match row.get(bci) {
                        None | Some(Datum::Null) => None,
                        Some(Datum::Int64(v)) if is_int => Some(*v),
                        Some(Datum::UInt64(u)) if is_int => match i64::try_from(*u) {
                            Ok(v) => Some(v),
                            Err(_) => return Ok(None),
                        },
                        Some(_) if !is_int => Some(1),
                        _ => return Ok(None),
                    };
                    build_agg_vals.push(val);
                }
            }
            keys.push(key);
            row_group_ids.push(bgid);
        }

        let has_keys = !keys.is_empty();
        let mut dense_row_group_ids = Vec::new();
        let index = if !has_keys {
            FastIntIndex::Empty
        } else {
            let span = (max_key as i128) - (min_key as i128) + 1;
            let dense_limit = ((keys.len() as i128).saturating_mul(4)).clamp(4096, MAX_DENSE_SPAN);
            let mut dense_ok = span > 0 && span <= dense_limit;
            let mut dense_slots = if dense_ok {
                vec![0u32; span as usize]
            } else {
                Vec::new()
            };
            if dense_ok {
                for (ri, &k) in keys.iter().enumerate() {
                    let off = k.wrapping_sub(min_key) as u64 as usize;
                    if dense_slots[off] != 0 {
                        dense_ok = false;
                        break;
                    }
                    let payload = if build_agg_stride == 0 {
                        row_group_ids[ri]
                    } else {
                        ri as u32
                    };
                    dense_slots[off] = payload + 1;
                }
            }
            if dense_ok {
                if build_agg_stride > 0 {
                    dense_row_group_ids = row_group_ids;
                }
                FastIntIndex::DenseUnique { min_key, slots: dense_slots }
            } else {
                let mut heads: FastIntMap<i64, u32> =
                    FastIntMap::with_capacity_and_hasher(keys.len(), Default::default());
                let mut next = vec![u32::MAX; keys.len()];
                for (ri, &k) in keys.iter().enumerate() {
                    if let Some(prev) = heads.insert(k, ri as u32) {
                        next[ri] = prev;
                    }
                }
                FastIntIndex::HashMulti { heads, next, row_group_ids }
            }
        };

        let probe_needed_mask = probe_phys_map.map(|(schema, _)| {
            let mut mask = vec![false; schema.columns.len()];
            mask[probe_key_col] = true;
            for pg in &probe_gb_specs {
                mask[pg.col_idx] = true;
            }
            for ag in &agg_specs {
                if let AggInputSource::Probe { col_idx, .. } = ag.src {
                    mask[col_idx] = true;
                }
            }
            if let Some(extra) = extra_needed_phys {
                for (m, &e) in mask.iter_mut().zip(extra) {
                    *m |= e;
                }
            }
            mask
        });

        Ok(Some(Self {
            probe_key_col,
            build_groups,
            build_agg_stride,
            build_agg_vals,
            dense_row_group_ids,
            index,
            min_key,
            max_key,
            has_keys,
            gb_output_map,
            probe_gb_specs,
            agg_specs,
            gb_colls,
            agg_colls,
            agg_items: fused_agg.agg_items.clone(),
            probe_needed_mask,
            filters_fully_covered,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn try_compile_compact_cell(
        primary: &TableSchema,
        scan_spec: &CellScanSpec,
        comp_scan: &CompiledCellScan,
        local_is_left: bool,
        build_cols: &[RelCol],
        build_gb_cols: &[(usize, Collation)],
        dict: &[Vec<Datum>],
        map: &CompactBroadcastMap,
        equi_pair_sql: &(String, String),
        fused_agg: &FusedAggSpec,
    ) -> DbResult<Option<Self>> {
        if comp_scan.has_virt
            || !matches!(scan_spec.access, CellAccess::Full)
            || !comp_scan.decoded_rfs.is_empty()
            || fused_agg.where_sql.is_some()
        {
            return Ok(None);
        }
        let probe_cols = &comp_scan.out_cols;
        let (left_cols, right_cols) = if local_is_left {
            (probe_cols.as_slice(), build_cols)
        } else {
            (build_cols, probe_cols.as_slice())
        };
        if fused_agg.input_cols.len() != left_cols.len() + right_cols.len() {
            return Ok(None);
        }
        let left_scope = RelTable { cols: left_cols.to_vec(), rows: Vec::new() }.build_scope();
        let right_scope = RelTable { cols: right_cols.to_vec(), rows: Vec::new() }.build_scope();
        let Some(lci) = parse_single_expr(&equi_pair_sql.0)
            .ok()
            .and_then(|e| ex::try_resolve_col(&e, &left_scope))
        else {
            return Ok(None);
        };
        let Some(rci) = parse_single_expr(&equi_pair_sql.1)
            .ok()
            .and_then(|e| ex::try_resolve_col(&e, &right_scope))
        else {
            return Ok(None);
        };
        let (probe_key_proj, build_key_ci) = if local_is_left { (lci, rci) } else { (rci, lci) };
        let (Some(probe_key_rel), Some(build_key_rel)) =
            (probe_cols.get(probe_key_proj), build_cols.get(build_key_ci))
        else {
            return Ok(None);
        };
        if !is_signed_int(&probe_key_rel.data_type) || !is_signed_int(&build_key_rel.data_type) {
            return Ok(None);
        }
        let Some(&probe_key_col) = scan_spec.columns.get(probe_key_proj) else {
            return Ok(None);
        };
        if !primary
            .columns
            .get(probe_key_col)
            .is_some_and(|c| is_signed_int(&c.data_type))
        {
            return Ok(None);
        }

        let probe_start = if local_is_left { 0 } else { build_cols.len() };
        let probe_end = probe_start + probe_cols.len();
        let build_start = if local_is_left { probe_cols.len() } else { 0 };
        let agg_scope = RelTable { cols: fused_agg.input_cols.clone(), rows: Vec::new() }.build_scope();

        let mut probe_gb_specs: Vec<ProbeGbSpec> = Vec::new();
        let mut gb_output_map: Vec<GbOutputSource> = Vec::with_capacity(fused_agg.group_by_sql.len());
        let mut gb_colls: Vec<Collation> = Vec::with_capacity(fused_agg.group_by_sql.len());
        for gsql in &fused_agg.group_by_sql {
            let Ok(ge) = parse_single_expr(gsql) else { return Ok(None) };
            let Some(ici) = ex::try_resolve_col(&ge, &agg_scope) else { return Ok(None) };
            let coll = ex::expr_collation(&ge, &agg_scope);
            if coll == Collation::GbkChineseCi {
                return Ok(None);
            }
            gb_colls.push(coll);
            if ici >= probe_start && ici < probe_end {
                let pproj = ici - probe_start;
                let Some(&pcol) = scan_spec.columns.get(pproj) else { return Ok(None) };
                let dt = &probe_cols[pproj].data_type;
                let kind = if is_signed_int(dt) {
                    ProbeGbKind::Int
                } else if matches!(dt, DataType::Varchar(_) | DataType::Text) {
                    ProbeGbKind::Str(coll)
                } else {
                    return Ok(None);
                };
                let idx = probe_gb_specs.len();
                probe_gb_specs.push(ProbeGbSpec { col_idx: pcol, kind });
                gb_output_map.push(GbOutputSource::Probe(idx));
            } else {
                let bci = ici - build_start;
                let Some(pos) = build_gb_cols.iter().position(|&(c, _)| c == bci) else {
                    return Ok(None);
                };
                gb_output_map.push(GbOutputSource::Build(pos));
            }
        }
        if probe_gb_specs.len() > 4 {
            return Ok(None);
        }

        let mut agg_specs: Vec<FastAggSpec> = Vec::with_capacity(fused_agg.agg_items.len());
        let mut agg_colls: Vec<Collation> = Vec::with_capacity(fused_agg.agg_items.len());
        for it in &fused_agg.agg_items {
            match &it.op {
                crate::partial_agg::PartialAggOp::CountStar => {
                    agg_colls.push(Collation::Utf8mb4Bin);
                    agg_specs.push(FastAggSpec { op: AggOpKind::CountStar, src: AggInputSource::None });
                }
                crate::partial_agg::PartialAggOp::CountExpr { expr_sql, distinct: false }
                | crate::partial_agg::PartialAggOp::Sum { expr_sql, distinct: false }
                | crate::partial_agg::PartialAggOp::Avg { expr_sql, distinct: false }
                | crate::partial_agg::PartialAggOp::Min { expr_sql }
                | crate::partial_agg::PartialAggOp::Max { expr_sql } => {
                    let Ok(ae) = parse_single_expr(expr_sql) else { return Ok(None) };
                    let Some(ici) = ex::try_resolve_col(&ae, &agg_scope) else { return Ok(None) };
                    if ici < probe_start || ici >= probe_end {
                        return Ok(None);
                    }
                    let coll = ex::expr_collation(&ae, &agg_scope);
                    let kind = match &it.op {
                        crate::partial_agg::PartialAggOp::CountExpr { .. } => AggOpKind::CountCol,
                        crate::partial_agg::PartialAggOp::Sum { .. } => AggOpKind::SumInt,
                        crate::partial_agg::PartialAggOp::Avg { .. } => AggOpKind::AvgInt,
                        crate::partial_agg::PartialAggOp::Min { .. } => AggOpKind::MinInt,
                        crate::partial_agg::PartialAggOp::Max { .. } => AggOpKind::MaxInt,
                        _ => unreachable!(),
                    };
                    let pproj = ici - probe_start;
                    let is_int = is_signed_int(&probe_cols[pproj].data_type);
                    if !matches!(kind, AggOpKind::CountCol) && !is_int {
                        return Ok(None);
                    }
                    let Some(&pcol) = scan_spec.columns.get(pproj) else { return Ok(None) };
                    agg_colls.push(coll);
                    agg_specs.push(FastAggSpec {
                        op: kind,
                        src: AggInputSource::Probe { col_idx: pcol, is_int },
                    });
                }
                _ => return Ok(None),
            }
        }

        let (index, min_key, max_key, has_keys) = match map {
            CompactBroadcastMap::Empty => (FastIntIndex::Empty, i64::MAX, i64::MIN, false),
            CompactBroadcastMap::DenseU16 { min_key, slots } => {
                if slots.is_empty() {
                    (FastIntIndex::Empty, i64::MAX, i64::MIN, false)
                } else {
                    let u32_slots: Vec<u32> = slots.iter().map(|&v| v as u32).collect();
                    let max_k = min_key.saturating_add((slots.len() - 1) as i64);
                    (
                        FastIntIndex::DenseUnique { min_key: *min_key, slots: u32_slots },
                        *min_key,
                        max_k,
                        true,
                    )
                }
            }
            CompactBroadcastMap::SparseU16 { keys, gids } => {
                if keys.is_empty() || keys.len() != gids.len() {
                    (FastIntIndex::Empty, i64::MAX, i64::MIN, false)
                } else {
                    let mut heads: FastIntMap<i64, u32> =
                        FastIntMap::with_capacity_and_hasher(keys.len(), Default::default());
                    let mut next = vec![u32::MAX; keys.len()];
                    let mut row_group_ids = Vec::with_capacity(gids.len());
                    let (mut mn, mut mx) = (i64::MAX, i64::MIN);
                    for (ri, (&k, &g)) in keys.iter().zip(gids.iter()).enumerate() {
                        mn = mn.min(k);
                        mx = mx.max(k);
                        if let Some(prev) = heads.insert(k, ri as u32) {
                            next[ri] = prev;
                        }
                        row_group_ids.push(g as u32);
                    }
                    (FastIntIndex::HashMulti { heads, next, row_group_ids }, mn, mx, true)
                }
            }
        };

        let extra_mask = if comp_scan.compiled.filters_fully_covered() {
            None
        } else {
            comp_scan.needed_mask.as_deref()
        };
        let mut mask = vec![false; primary.columns.len()];
        mask[probe_key_col] = true;
        for pg in &probe_gb_specs {
            mask[pg.col_idx] = true;
        }
        for ag in &agg_specs {
            if let AggInputSource::Probe { col_idx, .. } = ag.src {
                mask[col_idx] = true;
            }
        }
        if let Some(extra) = extra_mask {
            for (m, &e) in mask.iter_mut().zip(extra) {
                *m |= e;
            }
        }

        Ok(Some(Self {
            probe_key_col,
            build_groups: dict.to_vec(),
            build_agg_stride: 0,
            build_agg_vals: Vec::new(),
            dense_row_group_ids: Vec::new(),
            index,
            min_key,
            max_key,
            has_keys,
            gb_output_map,
            probe_gb_specs,
            agg_specs,
            gb_colls,
            agg_colls,
            agg_items: fused_agg.agg_items.clone(),
            probe_needed_mask: Some(mask),
            filters_fully_covered: comp_scan.compiled.filters_fully_covered(),
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn try_compile_cell(
        primary: &TableSchema,
        scan_spec: &CellScanSpec,
        comp_scan: &CompiledCellScan,
        local_is_left: bool,
        kind: CellJoinKind,
        build_cols: &[RelCol],
        build_rows: &[Row],
        equi_pairs_sql: &[(String, String)],
        inequalities_sql: &[(String, String)],
        residual_on_sql: Option<&str>,
        membership: bool,
        fused_agg: &FusedAggSpec,
    ) -> DbResult<Option<Self>> {
        if kind != CellJoinKind::Inner
            || !inequalities_sql.is_empty()
            || residual_on_sql.is_some()
            || membership
            || comp_scan.has_virt
            || !matches!(scan_spec.access, CellAccess::Full)
            || !comp_scan.decoded_rfs.is_empty()
        {
            return Ok(None);
        }
        let extra_mask = if comp_scan.compiled.filters_fully_covered() {
            None
        } else {
            comp_scan.needed_mask.as_deref()
        };
        Self::try_compile_common(
            &comp_scan.out_cols,
            Some((primary, &scan_spec.columns)),
            build_cols,
            build_rows,
            local_is_left,
            equi_pairs_sql,
            fused_agg,
            comp_scan.compiled.filters_fully_covered(),
            extra_mask,
        )
    }
}

// ---------------------------------------------------------------------------
// 4. Per-Worker Zero-Allocation Accumulators & Probe String Interner
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum FastAcc {
    Count(u64),
    SumAvg { count: u64, sum: i128, wide: Option<BigDecimal> },
    Ext { val: Option<i64>, is_max: bool },
}

impl FastAcc {
    #[inline]
    fn empty_for(op: AggOpKind) -> Self {
        match op {
            AggOpKind::CountStar | AggOpKind::CountCol => Self::Count(0),
            AggOpKind::SumInt | AggOpKind::AvgInt => Self::SumAvg { count: 0, sum: 0, wide: None },
            AggOpKind::MinInt => Self::Ext { val: None, is_max: false },
            AggOpKind::MaxInt => Self::Ext { val: None, is_max: true },
        }
    }

    #[inline]
    fn feed_count_star(&mut self) {
        if let Self::Count(c) = self {
            *c += 1;
        }
    }

    #[inline]
    fn feed_opt_i64(&mut self, v: Option<i64>) {
        let Some(v) = v else { return };
        match self {
            Self::Count(c) => *c += 1,
            Self::SumAvg { count, sum, wide } => {
                *count += 1;
                if let Some(w) = wide {
                    *w += BigDecimal::from(v);
                } else if let Some(s) = sum.checked_add(v as i128) {
                    *sum = s;
                } else {
                    *wide = Some(BigDecimal::from(*sum) + BigDecimal::from(v));
                }
            }
            Self::Ext { val, is_max } => match val {
                None => *val = Some(v),
                Some(cur) => {
                    if (*is_max && v > *cur) || (!*is_max && v < *cur) {
                        *cur = v;
                    }
                }
            },
        }
    }

    fn into_wire(self) -> PartialAggState {
        match self {
            Self::Count(c) => PartialAggState::Count(c),
            Self::SumAvg { count: 0, .. } => PartialAggState::SumAvg { sum: None, count: 0 },
            Self::SumAvg { count, sum, wide: None } => {
                PartialAggState::SumAvg { sum: Some(NumSum::Int(sum)), count }
            }
            Self::SumAvg { count, wide: Some(w), .. } => {
                PartialAggState::SumAvg { sum: Some(NumSum::Wide(w.to_plain_string())), count }
            }
            Self::Ext { val, is_max } => {
                PartialAggState::Ext { val: val.map(Datum::Int64), is_max }
            }
        }
    }
}

struct ProbeStrInterner {
    coll: Collation,
    map: FastIntMap<Vec<u8>, u32>,
    vals: Vec<Datum>,
    scratch: Vec<u8>,
}

impl ProbeStrInterner {
    fn new(coll: Collation) -> Self {
        Self {
            coll,
            map: FastIntMap::default(),
            vals: Vec::new(),
            scratch: Vec::with_capacity(64),
        }
    }

    #[inline]
    fn intern_bytes(&mut self, raw: &[u8]) -> Option<u32> {
        let key: &[u8] = if self.coll == Collation::Utf8mb4Bin {
            raw
        } else if raw.is_ascii() {
            let trimmed = if self.coll.pad_space() {
                let mut end = raw.len();
                while end > 0 && raw[end - 1] == b' ' {
                    end -= 1;
                }
                &raw[..end]
            } else {
                raw
            };
            if self.coll.is_case_insensitive() {
                self.scratch.clear();
                self.scratch.extend(trimmed.iter().map(u8::to_ascii_lowercase));
                self.scratch.as_slice()
            } else {
                trimmed
            }
        } else {
            let s = std::str::from_utf8(raw).ok()?;
            let norm = ex::normalize_datum_for_collation(&Datum::String(s.to_owned()), self.coll);
            self.scratch.clear();
            match norm {
                Datum::String(ns) => self.scratch.extend_from_slice(ns.as_bytes()),
                Datum::Bytes(nb) => self.scratch.extend_from_slice(&nb),
                _ => return None,
            }
            self.scratch.as_slice()
        };
        if let Some(&id) = self.map.get(key) {
            return Some(id);
        }
        let s = std::str::from_utf8(raw).ok()?;
        let id = self.vals.len() as u32;
        self.map.insert(key.to_vec(), id);
        self.vals.push(Datum::String(s.to_owned()));
        Some(id)
    }

    #[inline]
    fn intern_datum(&mut self, d: &Datum) -> Option<u32> {
        match d {
            Datum::Null => Some(NULL_STR_ID),
            Datum::String(s) => self.intern_bytes(s.as_bytes()),
            _ => None,
        }
    }

    #[inline]
    fn get_datum(&self, id: u32) -> Datum {
        if id == NULL_STR_ID {
            Datum::Null
        } else {
            self.vals[id as usize].clone()
        }
    }
}

enum WorkerGroups {
    /// 0 probe group-by columns: flat direct-indexed `Vec` by `build_group_id` (ZERO hashing!)
    BuildOnly {
        populated: Vec<bool>,
        accs: Vec<FastAcc>,
        n_agg: usize,
        num_populated: usize,
    },
    /// 1+ probe group-by columns: compact `[u64; 5]` key (`[bgid, k0, k1, k2, k3]` + null bitmask)
    Mixed {
        map: FastIntMap<([u64; 5], u8), usize>,
        keys: Vec<([u64; 5], u8)>,
        accs: Vec<FastAcc>,
        n_agg: usize,
    },
}

struct WorkerState<'a> {
    build: &'a FastIntJoinAggBuild,
    groups: WorkerGroups,
    interners: Vec<Option<ProbeStrInterner>>,
    rows_matched: u64,
    agg_buf: Vec<Option<i64>>,
}

impl<'a> WorkerState<'a> {
    fn new(build: &'a FastIntJoinAggBuild) -> Self {
        let n_agg = build.agg_specs.len();
        let groups = if build.probe_gb_specs.is_empty() {
            let n_bg = build.build_groups.len();
            let mut accs = Vec::with_capacity(n_bg * n_agg);
            for _ in 0..n_bg {
                for sp in &build.agg_specs {
                    accs.push(FastAcc::empty_for(sp.op));
                }
            }
            WorkerGroups::BuildOnly {
                populated: vec![false; n_bg],
                accs,
                n_agg,
                num_populated: 0,
            }
        } else {
            WorkerGroups::Mixed {
                map: FastIntMap::default(),
                keys: Vec::new(),
                accs: Vec::new(),
                n_agg,
            }
        };
        let interners = build
            .probe_gb_specs
            .iter()
            .map(|sp| match sp.kind {
                ProbeGbKind::Str(c) => Some(ProbeStrInterner::new(c)),
                ProbeGbKind::Int => None,
            })
            .collect();
        Self {
            build,
            groups,
            interners,
            rows_matched: 0,
            agg_buf: vec![None; n_agg],
        }
    }

    #[inline]
    fn get_or_create_accs<'g>(
        groups: &'g mut WorkerGroups,
        build: &FastIntJoinAggBuild,
        bgid: u32,
        probe_keys: &[u64; 4],
        null_mask: u8,
        budget: &mut CellBudget,
    ) -> DbResult<&'g mut [FastAcc]> {
        match groups {
            WorkerGroups::BuildOnly { populated, accs, n_agg, num_populated } => {
                let idx = bgid as usize;
                if !populated[idx] {
                    if *num_populated >= MAX_DIST_CELL_ROWS {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})"
                        )));
                    }
                    populated[idx] = true;
                    *num_populated += 1;
                }
                let base = idx * *n_agg;
                Ok(&mut accs[base..base + *n_agg])
            }
            WorkerGroups::Mixed { map, keys, accs, n_agg } => {
                let k = ([bgid as u64, probe_keys[0], probe_keys[1], probe_keys[2], probe_keys[3]], null_mask);
                let slot = if let Some(&s) = map.get(&k) {
                    s
                } else {
                    let s = keys.len();
                    if s >= MAX_DIST_CELL_ROWS {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})"
                        )));
                    }
                    budget.charge_mem(96 + (*n_agg as u64) * 32)?;
                    map.insert(k, s);
                    keys.push(k);
                    for sp in &build.agg_specs {
                        accs.push(FastAcc::empty_for(sp.op));
                    }
                    s
                };
                let base = slot * *n_agg;
                Ok(&mut accs[base..base + *n_agg])
            }
        }
    }

    #[inline]
    fn feed_matched(
        &mut self,
        bgid: u32,
        build_row_idx: usize,
        probe_keys: &[u64; 4],
        null_mask: u8,
        budget: &mut CellBudget,
    ) -> DbResult<()> {
        self.rows_matched += 1;
        let accs = Self::get_or_create_accs(
            &mut self.groups,
            self.build,
            bgid,
            probe_keys,
            null_mask,
            budget,
        )?;
        let build_base = build_row_idx * self.build.build_agg_stride;
        for (i, sp) in self.build.agg_specs.iter().enumerate() {
            match (sp.op, sp.src) {
                (AggOpKind::CountStar, _) => accs[i].feed_count_star(),
                (_, AggInputSource::Probe { .. }) => accs[i].feed_opt_i64(self.agg_buf[i]),
                (_, AggInputSource::Build { slot }) => {
                    accs[i].feed_opt_i64(self.build.build_agg_vals[build_base + slot]);
                }
                (_, AggInputSource::None) => {}
            }
        }
        Ok(())
    }

    #[inline]
    fn probe_key_and_feed(
        &mut self,
        key: i64,
        probe_keys: &[u64; 4],
        null_mask: u8,
        budget: &mut CellBudget,
    ) -> DbResult<()> {
        match &self.build.index {
            FastIntIndex::Empty => Ok(()),
            FastIntIndex::DenseUnique { min_key, slots } => {
                let off = key.wrapping_sub(*min_key) as u64;
                if off >= slots.len() as u64 {
                    return Ok(());
                }
                let raw = slots[off as usize];
                if raw == 0 {
                    return Ok(());
                }
                let payload = raw - 1;
                let (bgid, brow) = if self.build.build_agg_stride == 0 {
                    (payload, 0)
                } else {
                    let ri = payload as usize;
                    (self.build.dense_row_group_ids[ri], ri)
                };
                self.feed_matched(bgid, brow, probe_keys, null_mask, budget)
            }
            FastIntIndex::HashMulti { heads, next, row_group_ids } => {
                let Some(&head) = heads.get(&key) else {
                    return Ok(());
                };
                let mut cur = head;
                let mut steps = 0usize;
                while cur != u32::MAX {
                    steps += 1;
                    if steps & 1023 == 0 {
                        budget.check_deadline()?;
                    }
                    let ri = cur as usize;
                    let bgid = row_group_ids[ri];
                    cur = next[ri];
                    self.feed_matched(bgid, ri, probe_keys, null_mask, budget)?;
                }
                Ok(())
            }
        }
    }

    /// Probe using an already-decoded probe row (either full physical row in CellTask fallback
    /// or projected probe row in Router in-memory join).
    fn feed_decoded_row(&mut self, row: &[Datum], budget: &mut CellBudget) -> DbResult<()> {
        let key = match row.get(self.build.probe_key_col) {
            None | Some(Datum::Null) => return Ok(()),
            Some(Datum::Int64(v)) => *v,
            Some(Datum::UInt64(u)) => match i64::try_from(*u) {
                Ok(v) => v,
                Err(_) => return Ok(()),
            },
            _ => return Ok(()),
        };
        // Quick key existence probe before touching probe group-by strings!
        let has_match = match &self.build.index {
            FastIntIndex::Empty => false,
            FastIntIndex::DenseUnique { min_key, slots } => {
                let off = key.wrapping_sub(*min_key) as u64;
                off < slots.len() as u64 && slots[off as usize] != 0
            }
            FastIntIndex::HashMulti { heads, .. } => heads.contains_key(&key),
        };
        if !has_match {
            return Ok(());
        }
        let mut pkeys = [0u64; 4];
        let mut nmask = 0u8;
        for (pi, sp) in self.build.probe_gb_specs.iter().enumerate() {
            let d = row.get(sp.col_idx).unwrap_or(&Datum::Null);
            match sp.kind {
                ProbeGbKind::Int => match d {
                    Datum::Null => nmask |= 1u8 << pi,
                    Datum::Int64(v) => pkeys[pi] = *v as u64,
                    Datum::UInt64(u) => pkeys[pi] = *u,
                    _ => return Err(DbError::Corruption("unexpected non-int probe group value".into())),
                },
                ProbeGbKind::Str(_) => {
                    let id = self.interners[pi]
                        .as_mut()
                        .unwrap()
                        .intern_datum(d)
                        .ok_or_else(|| DbError::Corruption("invalid probe group string".into()))?;
                    if id == NULL_STR_ID {
                        nmask |= 1u8 << pi;
                    }
                    pkeys[pi] = id as u64;
                }
            }
        }
        for (i, sp) in self.build.agg_specs.iter().enumerate() {
            if let AggInputSource::Probe { col_idx, is_int } = sp.src {
                self.agg_buf[i] = match row.get(col_idx) {
                    None | Some(Datum::Null) => None,
                    Some(Datum::Int64(v)) if is_int => Some(*v),
                    Some(Datum::UInt64(u)) if is_int => i64::try_from(*u).ok(),
                    Some(_) if !is_int => Some(1),
                    _ => None,
                };
            }
        }
        self.probe_key_and_feed(key, &pkeys, nmask, budget)
    }

    /// PAX-direct zero-allocation probe & aggregation over filtered row indices `sel`.
    /// Returns `Ok(true)` if handled directly on PAX columns, or `Ok(false)` to fall back to row decode.
    fn feed_pax_block(
        &mut self,
        pax: &simpledb_storage::PaxBlock,
        sel: &[u32],
        budget: &mut CellBudget,
    ) -> DbResult<bool> {
        use simpledb_storage::PaxColKind;
        if sel.is_empty() {
            return Ok(true);
        }
        let Some(kmeta) = pax.col_meta(self.build.probe_key_col) else {
            return Ok(false);
        };
        if kmeta.kind == PaxColKind::AllNull {
            return Ok(true);
        }
        if kmeta.kind != PaxColKind::I64 {
            return Ok(false);
        }
        let Some((_, key_bm, key_data)) = pax.fixed_col_raw(self.build.probe_key_col) else {
            return Ok(false);
        };

        // Pre-resolve probe group-by column raw slices.
        enum PaxGbCol<'p> {
            AllNull,
            I64(Option<&'p [u8]>, &'p [u8]),
            Str(Option<&'p [u8]>, &'p [u8], &'p [u8]),
        }
        let mut pax_gb_cols: Vec<PaxGbCol<'_>> = Vec::with_capacity(self.build.probe_gb_specs.len());
        for sp in &self.build.probe_gb_specs {
            let Some(m) = pax.col_meta(sp.col_idx) else { return Ok(false) };
            match (sp.kind, m.kind) {
                (_, PaxColKind::AllNull) => pax_gb_cols.push(PaxGbCol::AllNull),
                (ProbeGbKind::Int, PaxColKind::I64) => {
                    let Some((_, bm, data)) = pax.fixed_col_raw(sp.col_idx) else { return Ok(false) };
                    pax_gb_cols.push(PaxGbCol::I64(bm, data));
                }
                (ProbeGbKind::Str(_), PaxColKind::Str) => {
                    let Some((_, bm, offs, payload)) = pax.var_col_raw(sp.col_idx) else { return Ok(false) };
                    pax_gb_cols.push(PaxGbCol::Str(bm, offs, payload));
                }
                _ => return Ok(false),
            }
        }

        // Pre-resolve probe agg column raw slices.
        enum PaxAggCol<'p> {
            NotProbe,
            AllNull,
            I64(Option<&'p [u8]>, &'p [u8]),
            NonNullPresence(Option<&'p [u8]>),
        }
        let mut pax_agg_cols: Vec<PaxAggCol<'_>> = Vec::with_capacity(self.build.agg_specs.len());
        for sp in &self.build.agg_specs {
            match sp.src {
                AggInputSource::None | AggInputSource::Build { .. } => {
                    pax_agg_cols.push(PaxAggCol::NotProbe);
                }
                AggInputSource::Probe { col_idx, is_int } => {
                    let Some(m) = pax.col_meta(col_idx) else { return Ok(false) };
                    match m.kind {
                        PaxColKind::AllNull => pax_agg_cols.push(PaxAggCol::AllNull),
                        PaxColKind::I64 if is_int => {
                            let Some((_, bm, data)) = pax.fixed_col_raw(col_idx) else { return Ok(false) };
                            pax_agg_cols.push(PaxAggCol::I64(bm, data));
                        }
                        _ if !is_int => {
                            let bm = if matches!(m.kind, PaxColKind::Str | PaxColKind::Bytes) {
                                pax.var_col_raw(col_idx).map(|(_, bm, _, _)| bm)
                            } else if m.kind != PaxColKind::Generic {
                                pax.fixed_col_raw(col_idx).map(|(_, bm, _)| bm)
                            } else {
                                return Ok(false);
                            };
                            let Some(bm) = bm else { return Ok(false) };
                            pax_agg_cols.push(PaxAggCol::NonNullPresence(bm));
                        }
                        _ => return Ok(false),
                    }
                }
            }
        }

        // Ultra-fast specialized inner loop for DenseUnique + BuildOnly + single CountStar/SumInt!
        if let FastIntIndex::DenseUnique { min_key, slots } = &self.build.index
            && self.build.build_agg_stride == 0
            && pax_gb_cols.is_empty()
            && let WorkerGroups::BuildOnly { populated, accs, n_agg, num_populated } = &mut self.groups
        {
            let slots_len = slots.len() as u64;
            let n_agg_val = *n_agg;
            for &ri_u32 in sel {
                let ri = ri_u32 as usize;
                if key_bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                    continue;
                }
                let k = i64::from_le_bytes(key_data[ri * 8..(ri + 1) * 8].try_into().unwrap());
                let off = k.wrapping_sub(*min_key) as u64;
                if off >= slots_len {
                    continue;
                }
                let raw = slots[off as usize];
                if raw == 0 {
                    continue;
                }
                let bgid = (raw - 1) as usize;
                self.rows_matched += 1;
                if !populated[bgid] {
                    if *num_populated >= MAX_DIST_CELL_ROWS {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "distributed cell group limit exceeded ({MAX_DIST_CELL_ROWS})"
                        )));
                    }
                    populated[bgid] = true;
                    *num_populated += 1;
                }
                let base = bgid * n_agg_val;
                for i in 0..n_agg_val {
                    match &pax_agg_cols[i] {
                        PaxAggCol::NotProbe => accs[base + i].feed_count_star(),
                        PaxAggCol::AllNull => {}
                        PaxAggCol::I64(bm, data) => {
                            if bm.is_none_or(|b| (b[ri >> 3] & (1u8 << (ri & 7))) != 0) {
                                let v = i64::from_le_bytes(data[ri * 8..(ri + 1) * 8].try_into().unwrap());
                                accs[base + i].feed_opt_i64(Some(v));
                            }
                        }
                        PaxAggCol::NonNullPresence(bm) => {
                            if bm.is_none_or(|b| (b[ri >> 3] & (1u8 << (ri & 7))) != 0) {
                                accs[base + i].feed_opt_i64(Some(1));
                            }
                        }
                    }
                }
            }
            return Ok(true);
        }

        // General zero-alloc PAX loop supporting Mixed probe+build groups, HashMulti, and build aggs.
        for &ri_u32 in sel {
            let ri = ri_u32 as usize;
            if key_bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                continue;
            }
            let key = i64::from_le_bytes(key_data[ri * 8..(ri + 1) * 8].try_into().unwrap());
            let has_match = match &self.build.index {
                FastIntIndex::Empty => false,
                FastIntIndex::DenseUnique { min_key, slots } => {
                    let off = key.wrapping_sub(*min_key) as u64;
                    off < slots.len() as u64 && slots[off as usize] != 0
                }
                FastIntIndex::HashMulti { heads, .. } => heads.contains_key(&key),
            };
            if !has_match {
                continue;
            }
            let mut pkeys = [0u64; 4];
            let mut nmask = 0u8;
            for (pi, pcol) in pax_gb_cols.iter().enumerate() {
                match pcol {
                    PaxGbCol::AllNull => nmask |= 1u8 << pi,
                    PaxGbCol::I64(bm, data) => {
                        if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                            nmask |= 1u8 << pi;
                        } else {
                            let v = i64::from_le_bytes(data[ri * 8..(ri + 1) * 8].try_into().unwrap());
                            pkeys[pi] = v as u64;
                        }
                    }
                    PaxGbCol::Str(bm, offs, payload) => {
                        if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                            nmask |= 1u8 << pi;
                            pkeys[pi] = NULL_STR_ID as u64;
                        } else {
                            let s = u32::from_le_bytes(offs[ri * 4..ri * 4 + 4].try_into().unwrap()) as usize;
                            let e = u32::from_le_bytes(offs[(ri + 1) * 4..(ri + 2) * 4].try_into().unwrap()) as usize;
                            let Some(id) = self.interners[pi].as_mut().unwrap().intern_bytes(&payload[s..e]) else {
                                return Ok(false);
                            };
                            pkeys[pi] = id as u64;
                        }
                    }
                }
            }
            for (i, acol) in pax_agg_cols.iter().enumerate() {
                self.agg_buf[i] = match acol {
                    PaxAggCol::NotProbe | PaxAggCol::AllNull => None,
                    PaxAggCol::I64(bm, data) => {
                        if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                            None
                        } else {
                            Some(i64::from_le_bytes(data[ri * 8..(ri + 1) * 8].try_into().unwrap()))
                        }
                    }
                    PaxAggCol::NonNullPresence(bm) => {
                        if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                            None
                        } else {
                            Some(1)
                        }
                    }
                };
            }
            self.probe_key_and_feed(key, &pkeys, nmask, budget)?;
        }
        Ok(true)
    }

    fn into_batch(self) -> PartialAggBatch {
        let rows_scanned = self.rows_matched;
        let build = self.build;
        let interners = self.interners;
        let groups = match self.groups {
            WorkerGroups::BuildOnly { populated, accs, n_agg, .. } => {
                let mut out = Vec::new();
                let mut acc_iter = accs.into_iter();
                for (bgid, pop) in populated.into_iter().enumerate() {
                    let row_accs: Vec<PartialAggState> = acc_iter.by_ref().take(n_agg).map(FastAcc::into_wire).collect();
                    if !pop {
                        continue;
                    }
                    let gv: Vec<Datum> = build
                        .gb_output_map
                        .iter()
                        .map(|src| match *src {
                            GbOutputSource::Build(bi) => build.build_groups[bgid][bi].clone(),
                            GbOutputSource::Probe(_) => unreachable!(),
                        })
                        .collect();
                    out.push((gv, row_accs));
                }
                out
            }
            WorkerGroups::Mixed { keys, accs, n_agg, .. } => {
                let mut out = Vec::with_capacity(keys.len());
                let mut acc_iter = accs.into_iter();
                for (k, nmask) in keys {
                    let row_accs: Vec<PartialAggState> = acc_iter.by_ref().take(n_agg).map(FastAcc::into_wire).collect();
                    let bgid = k[0] as usize;
                    let gv: Vec<Datum> = build
                        .gb_output_map
                        .iter()
                        .map(|src| match *src {
                            GbOutputSource::Build(bi) => build.build_groups[bgid][bi].clone(),
                            GbOutputSource::Probe(pi) => {
                                if (nmask & (1u8 << pi)) != 0 {
                                    Datum::Null
                                } else {
                                    match build.probe_gb_specs[pi].kind {
                                        ProbeGbKind::Int => Datum::Int64(k[pi + 1] as i64),
                                        ProbeGbKind::Str(_) => {
                                            interners[pi].as_ref().unwrap().get_datum(k[pi + 1] as u32)
                                        }
                                    }
                                }
                            }
                        })
                        .collect();
                    out.push((gv, row_accs));
                }
                out
            }
        };
        PartialAggBatch { groups, rows_scanned }
    }
}

// ---------------------------------------------------------------------------
// 5. Morsel-Parallel PAX-Direct BroadcastHashJoin + FusedPartialAgg Executor
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub(super) async fn exec_fast_int_broadcast_agg(
    engine: &Arc<dyn StorageEngine>,
    primary: &TableSchema,
    tid: TenantId,
    read_ts: u64,
    comp_scan: &Arc<CompiledCellScan>,
    build: &Arc<FastIntJoinAggBuild>,
    budget: &mut CellBudget,
    prof: &Arc<QueryProfileCounters>,
) -> Result<CellTaskOutput, InputError> {
    if !build.has_keys {
        return Ok(CellTaskOutput::PartialAgg {
            batch: PartialAggBatch::default(),
            profile: prof.snapshot(),
        });
    }
    let (sk, ek) = comp_scan.write_key_bounds(tid, primary.table_id)?;
    if sk >= ek {
        return Ok(CellTaskOutput::PartialAgg {
            batch: PartialAggBatch::default(),
            profile: prof.snapshot(),
        });
    }

    let perc = PercolatorStorage::new(engine.clone());
    let approx = perc.approx_row_entries(tid, primary.table_id, &sk, &ek)?;
    let (workers, _extra) = if approx >= FAST_PARALLEL_PROBE_THRESHOLD {
        scheduler::probe_workers()
    } else {
        (1, None)
    };
    let morsels = if workers > 1 {
        let target_morsels = (workers * 8).min(64);
        let splits = perc.split_row_ranges(tid, primary.table_id, &sk, &ek, target_morsels).await?;
        if splits.len() > 1 {
            perc.check_range_read_locks(tid, primary.table_id, &sk, &ek, read_ts)
                .map_err(InputError::at(0))?;
            prof.scan_parallel_workers
                .fetch_add(workers.min(splits.len()) as u64, Ordering::Relaxed);
        }
        splits
    } else {
        vec![(sk, ek)]
    };

    let n_workers = workers.min(morsels.len()).max(1);
    let multi = n_workers > 1;
    let morsels = Arc::new(morsels);
    let cursor = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    // Build ZoneMap predicates once (scan filters + runtime filters + [min_key, max_key] join hint!).
    let mut zps = crate::vec_batch::raw_preds_to_zone_preds(comp_scan.compiled.raw_preds());
    zps.extend(crate::vec_batch::raw_preds_to_zone_preds(&comp_scan.raw_rf_preds));
    if let Ok(col_idx) = u16::try_from(build.probe_key_col) {
        zps.push(simpledb_storage::ZoneMapPred::I64Range {
            col_idx,
            lo: Some((build.min_key, true)),
            hi: Some((build.max_key, true)),
        });
    }
    let zone_preds: Option<Arc<[simpledb_storage::ZoneMapPred]>> =
        (!zps.is_empty()).then(|| Arc::from(zps));
    let bypass_cache = approx >= 32_768;

    struct ReleaseBudgetOnDrop(Option<CellBudget>);
    impl Drop for ReleaseBudgetOnDrop {
        fn drop(&mut self) {
            if let Some(wb) = self.0.take() {
                wb.release_partition();
            }
        }
    }

    let mut handles = Vec::with_capacity(n_workers);
    let mut cancel = scheduler::CancelWorkers::default();
    for _ in 0..n_workers {
        let (eng, sch, cscan, bld, pr, ms, cur, zp) = (
            engine.clone(),
            primary.clone(),
            comp_scan.clone(),
            build.clone(),
            prof.clone(),
            morsels.clone(),
            cursor.clone(),
            zone_preds.clone(),
        );
        let wb = budget.fork_worker(if multi { 4 } else { 1 });
        let fut = async move {
            let mut wb_guard = ReleaseBudgetOnDrop(Some(wb));
            let perc = PercolatorStorage::new(eng.clone());
            let mut ws = WorkerState::new(&bld);
            let mut pax_sel: Vec<u32> = Vec::with_capacity(512);
            let mut pax_fb: Vec<u32> = Vec::new();
            let mut pax_scratch: Vec<u8> = Vec::with_capacity(256);
            let mut row_buf: Row = Vec::with_capacity(sch.columns.len());
            let mut blobs: Vec<(usize, cd::BlobRef)> = Vec::new();
            let mut deferred_blobs: Vec<(Row, Vec<(usize, cd::BlobRef)>)> = Vec::new();
            let zm_counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let needed = bld.probe_needed_mask.as_deref();
            let probe_col_mask: Option<Arc<[bool]>> = needed.map(Arc::from);
            let check_residual = !bld.filters_fully_covered;
            let mut seen = 0usize;

            loop {
                let idx = cur.fetch_add(1, Ordering::Relaxed);
                if idx >= ms.len() {
                    break;
                }
                let (ref r_start, ref r_end) = ms[idx];
                if r_start >= r_end {
                    continue;
                }
                let scan_opts = simpledb_storage::ScanOpts {
                    bypass_cache,
                    zone_preds: zp.clone(),
                    zonemap_blocks_skipped: Some(zm_counter.clone()),
                    unordered: true,
                    col_mask: probe_col_mask.clone(),
                };
                let wb_ref = wb_guard.0.as_mut().unwrap();
                perc.mvcc_visit_pax_or_raw_opts(
                    tid,
                    sch.table_id,
                    r_start.as_ref(),
                    r_end.as_ref(),
                    read_ts,
                    !multi,
                    &scan_opts,
                    |item| {
                        match item {
                            simpledb_storage::PaxOrRaw::Pax(pax, vis_rows) => {
                                if vis_rows.is_empty() {
                                    return Ok(true);
                                }
                                seen += vis_rows.len();
                                wb_ref.tick(seen)?;
                                pax_sel.clear();
                                pax_fb.clear();
                                pax_sel.extend_from_slice(vis_rows);
                                let raw_rej = if !cscan.compiled.raw_preds().is_empty() {
                                    CompiledCellScan::filter_pax_preds(
                                        pax,
                                        cscan.compiled.raw_preds(),
                                        &mut pax_sel,
                                        &mut pax_fb,
                                    )?
                                } else {
                                    0
                                };
                                let mut rf_rej = 0usize;
                                for bs in &cscan.dense_i64_rfs {
                                    if !pax_sel.is_empty() {
                                        rf_rej += bs.filter_pax(pax, &mut pax_sel, &mut pax_fb)?;
                                    }
                                }
                                if !cscan.pax_raw_rf_preds.is_empty() && !pax_sel.is_empty() {
                                    rf_rej += CompiledCellScan::filter_pax_preds(
                                        pax,
                                        &cscan.pax_raw_rf_preds,
                                        &mut pax_sel,
                                        &mut pax_fb,
                                    )?;
                                }
                                pr.scan_visible_rows.fetch_add(vis_rows.len() as u64, Ordering::Relaxed);
                                if raw_rej > 0 {
                                    pr.scan_prefilter_rejected.fetch_add(raw_rej as u64, Ordering::Relaxed);
                                }
                                if rf_rej > 0 {
                                    pr.runtime_filter_rejected.fetch_add(rf_rej as u64, Ordering::Relaxed);
                                }
                                if !pax_sel.is_empty() {
                                    let handled = !check_residual && ws.feed_pax_block(pax, &pax_sel, wb_ref)?;
                                    if !handled {
                                        for &ri_u32 in &pax_sel {
                                            pax.reconstruct_raw_row_into(ri_u32 as usize, &mut pax_scratch)?;
                                            blobs.clear();
                                            cd::decode_row_into_slice(&pax_scratch, sch.columns.len(), needed, &mut row_buf, &mut blobs)?;
                                            row_buf.truncate(sch.columns.len());
                                            if !blobs.is_empty() {
                                                wb_ref.charge_mem(approx_row_bytes(&row_buf) + 64)?;
                                                deferred_blobs.push((row_buf.clone(), std::mem::take(&mut blobs)));
                                            } else if !check_residual || cscan.compiled.eval_filters(&row_buf)? {
                                                ws.feed_decoded_row(&row_buf, wb_ref)?;
                                            }
                                        }
                                    }
                                }
                                for &ri_u32 in &pax_fb {
                                    pax.reconstruct_raw_row_into(ri_u32 as usize, &mut pax_scratch)?;
                                    if !cscan.compiled.eval_raw(&pax_scratch)? {
                                        pr.scan_prefilter_rejected.fetch_add(1, Ordering::Relaxed);
                                        continue;
                                    }
                                    if !cscan.raw_rf_preds.is_empty()
                                        && !eval_raw_row_preds(&pax_scratch, &cscan.raw_rf_preds, cscan.raw_rf_max_col)?
                                    {
                                        pr.runtime_filter_rejected.fetch_add(1, Ordering::Relaxed);
                                        continue;
                                    }
                                    blobs.clear();
                                    cd::decode_row_into_slice(&pax_scratch, sch.columns.len(), needed, &mut row_buf, &mut blobs)?;
                                    row_buf.truncate(sch.columns.len());
                                    if !blobs.is_empty() {
                                        wb_ref.charge_mem(approx_row_bytes(&row_buf) + 64)?;
                                        deferred_blobs.push((row_buf.clone(), std::mem::take(&mut blobs)));
                                    } else if !check_residual || cscan.compiled.eval_filters(&row_buf)? {
                                        ws.feed_decoded_row(&row_buf, wb_ref)?;
                                    }
                                }
                                Ok(true)
                            }
                            simpledb_storage::PaxOrRaw::Raw(raw) => {
                                seen += 1;
                                wb_ref.tick(seen)?;
                                pr.scan_visible_rows.fetch_add(1, Ordering::Relaxed);
                                if !cscan.compiled.eval_raw(raw)? {
                                    pr.scan_prefilter_rejected.fetch_add(1, Ordering::Relaxed);
                                    return Ok(true);
                                }
                                if !cscan.raw_rf_preds.is_empty()
                                    && !eval_raw_row_preds(raw, &cscan.raw_rf_preds, cscan.raw_rf_max_col)?
                                {
                                    pr.runtime_filter_rejected.fetch_add(1, Ordering::Relaxed);
                                    return Ok(true);
                                }
                                blobs.clear();
                                cd::decode_row_into_slice(raw, sch.columns.len(), needed, &mut row_buf, &mut blobs)?;
                                row_buf.truncate(sch.columns.len());
                                if !blobs.is_empty() {
                                    wb_ref.charge_mem(approx_row_bytes(&row_buf) + 64)?;
                                    deferred_blobs.push((row_buf.clone(), std::mem::take(&mut blobs)));
                                } else if !check_residual || cscan.compiled.eval_filters(&row_buf)? {
                                    ws.feed_decoded_row(&row_buf, wb_ref)?;
                                }
                                Ok(true)
                            }
                        }
                    },
                )
                .await
                .map_err(InputError::at(0))?;
            }
            if !deferred_blobs.is_empty() {
                let wb_ref = wb_guard.0.as_mut().unwrap();
                for (di, (mut rb, mut row_blobs)) in deferred_blobs.into_iter().enumerate() {
                    wb_ref.tick(di)?;
                    resolve_row_blobs(&eng, &sch, tid, read_ts, &mut rb, &mut row_blobs)
                        .await
                        .map_err(InputError::at(0))?;
                    if !check_residual || cscan.compiled.eval_filters(&rb)? {
                        ws.feed_decoded_row(&rb, wb_ref)?;
                    }
                }
            }
            let skp = zm_counter.load(Ordering::Relaxed);
            if skp > 0 {
                pr.scan_blocks_skipped_zonemap.fetch_add(skp, Ordering::Relaxed);
            }
            Ok::<_, InputError>((ws.into_batch(), wb_guard.0.take().unwrap()))
        };
        if multi {
            let worker = tokio::spawn(fut);
            cancel.0.push(worker.abort_handle());
            handles.push(worker);
        } else {
            let (batch, _wb) = fut.await?;
            return Ok(CellTaskOutput::PartialAgg { batch, profile: prof.snapshot() });
        }
    }

    let mut all_batches = Vec::with_capacity(handles.len());
    let mut failure: Option<InputError> = None;
    for h in handles {
        let (batch, wb) = match h.await {
            Ok(Ok(out)) => out,
            Ok(Err(e)) => {
                if failure.is_none() || !needs_paged_join(&e.error) {
                    failure = Some(e);
                }
                for ah in &cancel.0 {
                    ah.abort();
                }
                continue;
            }
            Err(e) => {
                if failure.is_none() {
                    failure = Some(
                        DbError::Internal(format!("parallel fast BroadcastHashJoin worker panicked: {e}")).into(),
                    );
                    for ah in &cancel.0 {
                        ah.abort();
                    }
                }
                continue;
            }
        };
        if failure.is_some() {
            wb.release_partition();
        } else {
            all_batches.push((batch, wb));
        }
    }
    if let Some(e) = failure {
        for (_, wb) in all_batches {
            wb.release_partition();
        }
        return Err(e);
    }

    let (mut gtab, mut scanned) = (GroupTable::new(), 0u64);
    let mut it = all_batches.into_iter();
    let res = (|| -> DbResult<CellTaskOutput> {
        for (b, wb) in it.by_ref() {
            let r = gtab.merge_batch(b, &build.gb_colls, &build.agg_colls, &build.agg_items, budget);
            wb.release_partition();
            scanned = scanned.saturating_add(r?);
        }
        Ok(CellTaskOutput::PartialAgg {
            batch: gtab.into_batch(scanned),
            profile: prof.snapshot(),
        })
    })();
    if res.is_err() {
        for (_, wb) in it {
            wb.release_partition();
        }
    }
    res.map_err(Into::into)
}

// ---------------------------------------------------------------------------
// 5b. Compact PAX-Direct Star-Schema Dimension Extract & Broadcast Agg
// ---------------------------------------------------------------------------

enum DimDict<'a> {
    Empty {
        dict: Vec<Vec<Datum>>,
    },
    SingleStr {
        interner: ProbeStrInterner,
        null_id: Option<u16>,
        dict: Vec<Vec<Datum>>,
    },
    General {
        val_cols: &'a [(usize, Collation)],
        map: HashMap<Vec<EqKey>, u16, BuildHasherDefault<FastKeyHasher>>,
        dict: Vec<Vec<Datum>>,
        scratch: Vec<EqKey>,
    },
}

impl<'a> DimDict<'a> {
    fn new(schema: &TableSchema, val_cols: &'a [(usize, Collation)]) -> Self {
        if val_cols.is_empty() {
            Self::Empty { dict: Vec::new() }
        } else if val_cols.len() == 1
            && val_cols[0].1 != Collation::GbkChineseCi
            && schema
                .columns
                .get(val_cols[0].0)
                .is_some_and(|c| matches!(c.data_type, DataType::Varchar(_) | DataType::Text))
        {
            Self::SingleStr {
                interner: ProbeStrInterner::new(val_cols[0].1),
                null_id: None,
                dict: Vec::new(),
            }
        } else {
            Self::General {
                val_cols,
                map: HashMap::default(),
                dict: Vec::new(),
                scratch: Vec::with_capacity(val_cols.len()),
            }
        }
    }

    #[inline]
    fn intern_str_bytes(&mut self, raw: Option<&[u8]>, budget: &mut CellBudget) -> DbResult<Option<u16>> {
        let Self::SingleStr { interner, null_id, dict } = self else {
            return Ok(None);
        };
        let Some(bytes) = raw else {
            if let Some(id) = *null_id {
                return Ok(Some(id));
            }
            if dict.len() >= 65_534 {
                return Err(paged_join_refusal());
            }
            let id = dict.len() as u16;
            *null_id = Some(id);
            dict.push(vec![Datum::Null]);
            budget.charge_mem(32)?;
            return Ok(Some(id));
        };
        let before = interner.vals.len();
        let Some(iid) = interner.intern_bytes(bytes) else {
            return Ok(None);
        };
        if interner.vals.len() > before {
            if dict.len() >= 65_534 {
                return Err(paged_join_refusal());
            }
            let d = interner.vals[iid as usize].clone();
            budget.charge_mem(approx_row_bytes(std::slice::from_ref(&d)) + 48)?;
            let id = dict.len() as u16;
            dict.push(vec![d]);
            // Note: `interner` ids map 1:1 to non-null entries; if `null_id` was inserted earlier,
            // map `iid` via `dict` index stored inside `interner.map`!
            debug_assert!(id as usize >= iid as usize);
            // Store exact `dict` index inside `interner` only if null wasn't inserted first;
            // to guarantee exactness regardless of null ordering, remap via `null_id`.
            return Ok(Some(id));
        }
        // Existing interned string: its `dict` slot is `iid` if no null preceded it, or `iid + 1` if `null_id <= iid`.
        let slot = match *null_id {
            Some(nid) if (nid as u32) <= iid => (iid + 1) as u16,
            _ => iid as u16,
        };
        Ok(Some(slot))
    }

    fn intern_row(&mut self, row: &[Datum], val_cols: &[(usize, Collation)], budget: &mut CellBudget) -> DbResult<u16> {
        match self {
            Self::Empty { dict } => {
                if dict.is_empty() {
                    dict.push(Vec::new());
                }
                Ok(0)
            }
            Self::SingleStr { .. } => {
                let d = row.get(val_cols[0].0).unwrap_or(&Datum::Null);
                let opt = match d {
                    Datum::Null => self.intern_str_bytes(None, budget)?,
                    Datum::String(s) => self.intern_str_bytes(Some(s.as_bytes()), budget)?,
                    _ => return Err(paged_join_refusal()),
                };
                opt.ok_or_else(paged_join_refusal)
            }
            Self::General { val_cols: vcs, map, dict, scratch } => {
                scratch.clear();
                for &(ci, coll) in *vcs {
                    let d = row.get(ci).unwrap_or(&Datum::Null);
                    if matches!(d, Datum::Bytes(_) | Datum::Jsonb(_)) && coll.normalizes_keys() {
                        return Err(paged_join_refusal());
                    }
                    scratch.push(EqKey::from_datum(d, coll));
                }
                if let Some(&id) = map.get(scratch.as_slice()) {
                    return Ok(id);
                }
                if dict.len() >= 65_534 {
                    return Err(paged_join_refusal());
                }
                let id = dict.len() as u16;
                let tuple: Vec<Datum> = vcs
                    .iter()
                    .map(|&(ci, _)| row.get(ci).cloned().unwrap_or(Datum::Null))
                    .collect();
                budget.charge_mem(approx_row_bytes(&tuple) + 64)?;
                map.insert(scratch.clone(), id);
                dict.push(tuple);
                Ok(id)
            }
        }
    }

    fn into_dict(self) -> Vec<Vec<Datum>> {
        match self {
            Self::Empty { dict } | Self::SingleStr { dict, .. } | Self::General { dict, .. } => dict,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn exec_compact_int_dim_extract(
    engine: &Arc<dyn StorageEngine>,
    primary: &TableSchema,
    tid: TenantId,
    read_ts: u64,
    scan_spec: &CellScanSpec,
    comp_scan: &Arc<CompiledCellScan>,
    key_phys_col: usize,
    val_phys_cols: &[(usize, Collation)],
    budget: &mut CellBudget,
    prof: &Arc<QueryProfileCounters>,
) -> Result<CellTaskOutput, InputError> {
    if comp_scan.has_virt
        || val_phys_cols.len() > 4
        || !matches!(scan_spec.access, CellAccess::Full)
        || !comp_scan.decoded_rfs.is_empty()
        || !primary
            .columns
            .get(key_phys_col)
            .is_some_and(|c| is_signed_int(&c.data_type))
    {
        return Err(paged_join_refusal().into());
    }
    let (sk, ek) = comp_scan.write_key_bounds(tid, primary.table_id)?;
    if sk >= ek {
        return Ok(CellTaskOutput::CompactDim {
            dict: Vec::new(),
            keys: Vec::new(),
            gids: Vec::new(),
            profile: prof.snapshot(),
        });
    }
    let perc = PercolatorStorage::new(engine.clone());
    let approx = perc.approx_row_entries(tid, primary.table_id, &sk, &ek)?;
    let mut zps = crate::vec_batch::raw_preds_to_zone_preds(comp_scan.compiled.raw_preds());
    zps.extend(crate::vec_batch::raw_preds_to_zone_preds(&comp_scan.raw_rf_preds));
    let zm_counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let check_residual = !comp_scan.compiled.filters_fully_covered();
    let mut needed = vec![false; primary.columns.len()];
    needed[key_phys_col] = true;
    for &(ci, _) in val_phys_cols {
        if ci >= needed.len() {
            return Err(paged_join_refusal().into());
        }
        needed[ci] = true;
    }
    if check_residual && let Some(extra) = comp_scan.needed_mask.as_deref() {
        for (m, &e) in needed.iter_mut().zip(extra) {
            *m |= e;
        }
    }
    let scan_opts = simpledb_storage::ScanOpts {
        bypass_cache: approx >= 32_768,
        zone_preds: (!zps.is_empty()).then(|| Arc::from(zps)),
        zonemap_blocks_skipped: Some(zm_counter.clone()),
        unordered: true,
        col_mask: Some(Arc::from(needed.as_slice())),
    };

    let cap = (approx as usize).min(MAX_BROADCAST_BUILD_ROWS).min(16_384);
    let mut dict = DimDict::new(primary, val_phys_cols);
    let mut keys: Vec<i64> = Vec::with_capacity(cap);
    let mut gids: Vec<u16> = Vec::with_capacity(cap);
    let mut pax_sel: Vec<u32> = Vec::with_capacity(512);
    let mut pax_fb: Vec<u32> = Vec::new();
    let mut pax_scratch: Vec<u8> = Vec::with_capacity(256);
    let mut row_buf: Row = Vec::with_capacity(primary.columns.len());
    let mut blobs: Vec<(usize, cd::BlobRef)> = Vec::new();
    let mut deferred_blobs: Vec<(Row, Vec<(usize, cd::BlobRef)>)> = Vec::new();
    let mut seen = 0usize;

    let push_pair = |k: i64, gid: u16, keys: &mut Vec<i64>, gids: &mut Vec<u16>, b: &mut CellBudget| -> DbResult<()> {
        if keys.len() >= MAX_BROADCAST_BUILD_ROWS {
            return Err(paged_join_refusal());
        }
        keys.push(k);
        gids.push(gid);
        if keys.len() & 255 == 0 {
            b.charge_mem(256 * 10)?;
        }
        Ok(())
    };
    let feed_decoded = |row: &[Datum], dict: &mut DimDict<'_>, keys: &mut Vec<i64>, gids: &mut Vec<u16>, b: &mut CellBudget| -> DbResult<()> {
        let key = match row.get(key_phys_col) {
            None | Some(Datum::Null) => return Ok(()),
            Some(Datum::Int64(v)) => *v,
            Some(Datum::UInt64(u)) => i64::try_from(*u).map_err(|_| paged_join_refusal())?,
            _ => return Err(paged_join_refusal()),
        };
        let gid = dict.intern_row(row, val_phys_cols, b)?;
        push_pair(key, gid, keys, gids, b)
    };

    perc.mvcc_visit_pax_or_raw_opts(
        tid,
        primary.table_id,
        sk.as_ref(),
        ek.as_ref(),
        read_ts,
        true,
        &scan_opts,
        |item| match item {
            simpledb_storage::PaxOrRaw::Pax(pax, vis_rows) => {
                if vis_rows.is_empty() {
                    return Ok(true);
                }
                seen += vis_rows.len();
                budget.tick(seen)?;
                pax_sel.clear();
                pax_fb.clear();
                pax_sel.extend_from_slice(vis_rows);
                let raw_rej = if !comp_scan.compiled.raw_preds().is_empty() {
                    CompiledCellScan::filter_pax_preds(
                        pax,
                        comp_scan.compiled.raw_preds(),
                        &mut pax_sel,
                        &mut pax_fb,
                    )?
                } else {
                    0
                };
                let mut rf_rej = 0usize;
                for bs in &comp_scan.dense_i64_rfs {
                    if !pax_sel.is_empty() {
                        rf_rej += bs.filter_pax(pax, &mut pax_sel, &mut pax_fb)?;
                    }
                }
                if !comp_scan.pax_raw_rf_preds.is_empty() && !pax_sel.is_empty() {
                    rf_rej += CompiledCellScan::filter_pax_preds(
                        pax,
                        &comp_scan.pax_raw_rf_preds,
                        &mut pax_sel,
                        &mut pax_fb,
                    )?;
                }
                prof.scan_visible_rows.fetch_add(vis_rows.len() as u64, Ordering::Relaxed);
                if raw_rej > 0 {
                    prof.scan_prefilter_rejected.fetch_add(raw_rej as u64, Ordering::Relaxed);
                }
                if rf_rej > 0 {
                    prof.runtime_filter_rejected.fetch_add(rf_rej as u64, Ordering::Relaxed);
                }
                if !pax_sel.is_empty() {
                    let mut handled = false;
                    if !check_residual
                        && let Some(km) = pax.col_meta(key_phys_col)
                        && km.kind == simpledb_storage::PaxColKind::I64
                        && let Some((_, kbm, kdata)) = pax.fixed_col_raw(key_phys_col)
                    {
                        if val_phys_cols.is_empty() {
                            if let DimDict::Empty { dict: d } = &mut dict
                                && d.is_empty()
                            {
                                d.push(Vec::new());
                            }
                            for &ri_u32 in &pax_sel {
                                let ri = ri_u32 as usize;
                                if kbm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                                    continue;
                                }
                                let key = i64::from_le_bytes(kdata[ri * 8..(ri + 1) * 8].try_into().unwrap());
                                push_pair(key, 0, &mut keys, &mut gids, budget)?;
                            }
                            handled = true;
                        } else if matches!(dict, DimDict::SingleStr { .. })
                            && let Some(vm) = pax.col_meta(val_phys_cols[0].0)
                        {
                            if vm.kind == simpledb_storage::PaxColKind::AllNull {
                                handled = true;
                                for &ri_u32 in &pax_sel {
                                    let ri = ri_u32 as usize;
                                    if kbm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                                        continue;
                                    }
                                    let key = i64::from_le_bytes(kdata[ri * 8..(ri + 1) * 8].try_into().unwrap());
                                    let Some(gid) = dict.intern_str_bytes(None, budget)? else {
                                        handled = false;
                                        break;
                                    };
                                    push_pair(key, gid, &mut keys, &mut gids, budget)?;
                                }
                            } else if vm.kind == simpledb_storage::PaxColKind::Str
                                && let Some((_, vbm, voffs, vpay)) = pax.var_col_raw(val_phys_cols[0].0)
                            {
                                let start_len = keys.len();
                                handled = true;
                                for &ri_u32 in &pax_sel {
                                    let ri = ri_u32 as usize;
                                    if kbm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                                        continue;
                                    }
                                    let key = i64::from_le_bytes(kdata[ri * 8..(ri + 1) * 8].try_into().unwrap());
                                    let raw_str = if vbm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                                        None
                                    } else {
                                        let s = u32::from_le_bytes(voffs[ri * 4..ri * 4 + 4].try_into().unwrap()) as usize;
                                        let e = u32::from_le_bytes(voffs[(ri + 1) * 4..(ri + 2) * 4].try_into().unwrap()) as usize;
                                        Some(&vpay[s..e])
                                    };
                                    let Some(gid) = dict.intern_str_bytes(raw_str, budget)? else {
                                        keys.truncate(start_len);
                                        gids.truncate(start_len);
                                        handled = false;
                                        break;
                                    };
                                    push_pair(key, gid, &mut keys, &mut gids, budget)?;
                                }
                            }
                        }
                    }
                    if !handled {
                        for &ri_u32 in &pax_sel {
                            pax.reconstruct_raw_row_into(ri_u32 as usize, &mut pax_scratch)?;
                            blobs.clear();
                            cd::decode_row_into_slice(&pax_scratch, primary.columns.len(), Some(&needed), &mut row_buf, &mut blobs)?;
                            row_buf.truncate(primary.columns.len());
                            if !blobs.is_empty() {
                                budget.charge_mem(approx_row_bytes(&row_buf) + 64)?;
                                deferred_blobs.push((row_buf.clone(), std::mem::take(&mut blobs)));
                            } else if !check_residual || comp_scan.compiled.eval_filters(&row_buf)? {
                                feed_decoded(&row_buf, &mut dict, &mut keys, &mut gids, budget)?;
                            }
                        }
                    }
                }
                for &ri_u32 in &pax_fb {
                    pax.reconstruct_raw_row_into(ri_u32 as usize, &mut pax_scratch)?;
                    if !comp_scan.compiled.eval_raw(&pax_scratch)? {
                        prof.scan_prefilter_rejected.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    if !comp_scan.raw_rf_preds.is_empty()
                        && !eval_raw_row_preds(&pax_scratch, &comp_scan.raw_rf_preds, comp_scan.raw_rf_max_col)?
                    {
                        prof.runtime_filter_rejected.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    blobs.clear();
                    cd::decode_row_into_slice(&pax_scratch, primary.columns.len(), Some(&needed), &mut row_buf, &mut blobs)?;
                    row_buf.truncate(primary.columns.len());
                    if !blobs.is_empty() {
                        budget.charge_mem(approx_row_bytes(&row_buf) + 64)?;
                        deferred_blobs.push((row_buf.clone(), std::mem::take(&mut blobs)));
                    } else if !check_residual || comp_scan.compiled.eval_filters(&row_buf)? {
                        feed_decoded(&row_buf, &mut dict, &mut keys, &mut gids, budget)?;
                    }
                }
                Ok(true)
            }
            simpledb_storage::PaxOrRaw::Raw(raw) => {
                seen += 1;
                budget.tick(seen)?;
                prof.scan_visible_rows.fetch_add(1, Ordering::Relaxed);
                if !comp_scan.compiled.eval_raw(raw)? {
                    prof.scan_prefilter_rejected.fetch_add(1, Ordering::Relaxed);
                    return Ok(true);
                }
                if !comp_scan.raw_rf_preds.is_empty()
                    && !eval_raw_row_preds(raw, &comp_scan.raw_rf_preds, comp_scan.raw_rf_max_col)?
                {
                    prof.runtime_filter_rejected.fetch_add(1, Ordering::Relaxed);
                    return Ok(true);
                }
                blobs.clear();
                cd::decode_row_into_slice(raw, primary.columns.len(), Some(&needed), &mut row_buf, &mut blobs)?;
                row_buf.truncate(primary.columns.len());
                if !blobs.is_empty() {
                    budget.charge_mem(approx_row_bytes(&row_buf) + 64)?;
                    deferred_blobs.push((row_buf.clone(), std::mem::take(&mut blobs)));
                } else if !check_residual || comp_scan.compiled.eval_filters(&row_buf)? {
                    feed_decoded(&row_buf, &mut dict, &mut keys, &mut gids, budget)?;
                }
                Ok(true)
            }
        },
    )
    .await
    .map_err(InputError::at(0))?;

    if !deferred_blobs.is_empty() {
        for (di, (mut rb, mut row_blobs)) in deferred_blobs.into_iter().enumerate() {
            budget.tick(di)?;
            resolve_row_blobs(engine, primary, tid, read_ts, &mut rb, &mut row_blobs)
                .await
                .map_err(InputError::at(0))?;
            if !check_residual || comp_scan.compiled.eval_filters(&rb)? {
                feed_decoded(&rb, &mut dict, &mut keys, &mut gids, budget)?;
            }
        }
    }
    let skp = zm_counter.load(Ordering::Relaxed);
    if skp > 0 {
        prof.scan_blocks_skipped_zonemap.fetch_add(skp, Ordering::Relaxed);
    }
    Ok(CellTaskOutput::CompactDim {
        dict: dict.into_dict(),
        keys,
        gids,
        profile: prof.snapshot(),
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn exec_compact_int_broadcast_agg(
    engine: &Arc<dyn StorageEngine>,
    primary: &TableSchema,
    tid: TenantId,
    read_ts: u64,
    scan_spec: &CellScanSpec,
    comp_scan: &Arc<CompiledCellScan>,
    local_is_left: bool,
    build_cols: &[RelCol],
    build_gb_cols: &[(usize, Collation)],
    dict: &[Vec<Datum>],
    map: &CompactBroadcastMap,
    equi_pair_sql: &(String, String),
    fused_agg: &FusedAggSpec,
    op_cache_id: Option<u64>,
    budget: &mut CellBudget,
    prof: &Arc<QueryProfileCounters>,
) -> Result<CellTaskOutput, InputError> {
    let build_bytes = compact_broadcast_bytes(dict, map);
    if build_bytes > MAX_BROADCAST_BUILD_BYTES {
        return Err(paged_join_refusal().into());
    }
    budget.charge_mem(build_bytes)?;

    let build_once = || -> DbResult<Arc<CachedBroadcastPlan>> {
        let Some(fast) = FastIntJoinAggBuild::try_compile_compact_cell(
            primary,
            scan_spec,
            comp_scan,
            local_is_left,
            build_cols,
            build_gb_cols,
            dict,
            map,
            equi_pair_sql,
            fused_agg,
        )?
        else {
            return Err(paged_join_refusal());
        };
        Ok(Arc::new(CachedBroadcastPlan::FastIntAgg(Arc::new(fast))))
    };
    let plan = if let Some(op_id) = op_cache_id {
        let key = BroadcastCacheKey {
            op_cache_id: op_id,
            table_id: primary.table_id,
            schema_version: primary.schema_version,
            local_is_left,
            has_fused: true,
            cols_sig: hash_scan_cols(&scan_spec.columns),
        };
        let cache = BROADCAST_BUILD_CACHE.get_or_init(|| parking_lot::Mutex::new(VecDeque::new()));
        let cell = {
            let mut g = cache.lock();
            if let Some((_, existing)) = g.iter().find(|(k, _)| k == &key) {
                existing.clone()
            } else {
                let c = Arc::new(tokio::sync::OnceCell::new());
                if g.len() >= BCAST_CACHE_CAP {
                    g.pop_front();
                }
                g.push_back((key, c.clone()));
                c
            }
        };
        cell.get_or_try_init(|| async { build_once() })
            .await
            .cloned()?
    } else {
        build_once()?
    };
    let CachedBroadcastPlan::FastIntAgg(fast_build) = plan.as_ref() else {
        return Err(paged_join_refusal().into());
    };
    exec_fast_int_broadcast_agg(engine, primary, tid, read_ts, comp_scan, fast_build, budget, prof).await
}

// ---------------------------------------------------------------------------
// 6. Fused In-Memory Integer-Key Router HashJoin + PartialAgg
// ---------------------------------------------------------------------------

/// Execute an in-memory Inner integer equi-join directly into a `PartialAggBatch` without
/// materializing intermediate joined `Row`s or running a second Router `GroupStage` pass.
/// Returns `Ok(None)` cleanly if the query shape does not qualify for the fast path.
#[allow(clippy::too_many_arguments)]
pub fn try_exec_router_int_join_agg(
    left_cols: &[RelCol],
    left_rows: &[Row],
    right_cols: &[RelCol],
    right_rows: &[Row],
    equi_pairs_sql: &[(String, String)],
    fused_agg: &FusedAggSpec,
    qos: &QueryQos,
) -> DbResult<Option<PartialAggBatch>> {
    // Build on the smaller side so the dense array / hash table stays compact in L2 cache.
    let build_right = right_rows.len() <= left_rows.len();
    let (probe_cols, probe_rows, build_cols, build_rows, local_is_left) = if build_right {
        (left_cols, left_rows, right_cols, right_rows, true)
    } else {
        (right_cols, right_rows, left_cols, left_rows, false)
    };
    let Some(build) = FastIntJoinAggBuild::try_compile_common(
        probe_cols,
        None,
        build_cols,
        build_rows,
        local_is_left,
        equi_pairs_sql,
        fused_agg,
        true,
        None,
    )?
    else {
        return Ok(None);
    };
    if !build.has_keys || probe_rows.is_empty() {
        return Ok(Some(PartialAggBatch::default()));
    }
    let mut budget = CellBudget::from_qos(qos);
    let mut ws = WorkerState::new(&build);
    for (i, row) in probe_rows.iter().enumerate() {
        if i & 1023 == 0 {
            budget.check_deadline()?;
        }
        ws.feed_decoded_row(row, &mut budget)?;
    }
    let batch = ws.into_batch();
    budget.release_partition();
    Ok(Some(batch))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::partial_agg::{PartialAggItem, PartialAggOp};
    use simpledb_common::TenantContext;
    use std::sync::atomic::AtomicU64;
    use std::time::Duration;

    fn test_qos() -> QueryQos {
        QueryQos::new(
            &TenantContext::default_tenant(),
            Duration::from_secs(10),
            Arc::new(AtomicU64::new(0)),
        )
    }

    #[test]
    fn dense_bitset_exact_equivalence() {
        let mut keys: Vec<i64> = (0..300).map(|i| -50 + i * 7).collect();
        keys.sort_unstable();
        let bs = DenseI64Bitset::try_from_sorted(0, &keys).expect("dense bitset");
        for v in -100..2200 {
            assert_eq!(bs.contains(v), keys.binary_search(&v).is_ok(), "mismatch at {v}");
        }
    }

    #[test]
    fn router_int_join_agg_matches_generic_dense_and_duplicate_and_nulls() {
        let left_cols = vec![
            RelCol { alias: Some("o".into()), name: "acct_id".into(), data_type: DataType::BigInt, collation: Collation::Utf8mb4Bin },
            RelCol { alias: Some("o".into()), name: "status".into(), data_type: DataType::Varchar(Some(16)), collation: Collation::Utf8mb4GeneralCi },
            RelCol { alias: Some("o".into()), name: "amount".into(), data_type: DataType::BigInt, collation: Collation::Utf8mb4Bin },
        ];
        let right_cols = vec![
            RelCol { alias: Some("a".into()), name: "id".into(), data_type: DataType::BigInt, collation: Collation::Utf8mb4Bin },
            RelCol { alias: Some("a".into()), name: "owner_city".into(), data_type: DataType::Varchar(Some(32)), collation: Collation::Utf8mb4Bin },
        ];
        let mut input_cols = left_cols.clone();
        input_cols.extend(right_cols.clone());

        let left_rows = vec![
            vec![Datum::Int64(1), Datum::String("PAID".into()), Datum::Int64(100)],
            vec![Datum::Int64(1), Datum::String("paid".into()), Datum::Int64(50)],
            vec![Datum::Int64(2), Datum::Null, Datum::Int64(200)],
            vec![Datum::Int64(2), Datum::String("OPEN".into()), Datum::Null],
            vec![Datum::Null, Datum::String("PAID".into()), Datum::Int64(999)],
            vec![Datum::Int64(999), Datum::String("PAID".into()), Datum::Int64(777)],
        ];

        // Case 1: Unique dense build keys; Case 2: Duplicate build keys (HashMulti).
        for (name, right_rows) in [
            (
                "dense_unique",
                vec![
                    vec![Datum::Int64(1), Datum::String("Tokyo".into())],
                    vec![Datum::Int64(2), Datum::String("Seoul".into())],
                    vec![Datum::Null, Datum::String("Ghost".into())],
                ],
            ),
            (
                "hash_multi_dups",
                vec![
                    vec![Datum::Int64(1), Datum::String("Tokyo".into())],
                    vec![Datum::Int64(1), Datum::String("Osaka".into())],
                    vec![Datum::Int64(2), Datum::String("Seoul".into())],
                    vec![Datum::Int64(2), Datum::String("Seoul".into())],
                ],
            ),
        ] {
            let agg = FusedAggSpec {
                input_cols: input_cols.clone(),
                where_sql: None,
                group_by_sql: vec!["a.owner_city".into(), "o.status".into()],
                agg_items: vec![
                    PartialAggItem { out_name: "c".into(), op: PartialAggOp::CountStar },
                    PartialAggItem { out_name: "ca".into(), op: PartialAggOp::CountExpr { expr_sql: "o.amount".into(), distinct: false } },
                    PartialAggItem { out_name: "s".into(), op: PartialAggOp::Sum { expr_sql: "o.amount".into(), distinct: false } },
                    PartialAggItem { out_name: "mn".into(), op: PartialAggOp::Min { expr_sql: "o.amount".into() } },
                    PartialAggItem { out_name: "mx".into(), op: PartialAggOp::Max { expr_sql: "o.amount".into() } },
                ],
                col_prefix: "__f".into(),
            };
            let qos = test_qos();
            let fast = try_exec_router_int_join_agg(
                &left_cols,
                &left_rows,
                &right_cols,
                &right_rows,
                &[("o.acct_id".into(), "a.id".into())],
                &agg,
                &qos,
            )
            .unwrap()
            .expect("fast path should trigger");

            // Reference oracle via CompiledFusedAgg + nested loop.
            let comp = CompiledFusedAgg::compile(&agg).unwrap();
            let mut sink = FusedAggSink::new(&comp);
            let mut b = CellBudget::from_qos(&qos);
            for l in &left_rows {
                for r in &right_rows {
                    if let (Datum::Int64(lk), Datum::Int64(rk)) = (&l[0], &r[0])
                        && lk == rk
                    {
                        let mut joined = l.clone();
                        joined.extend(r.iter().cloned());
                        sink.feed(&joined, &mut b).unwrap();
                    }
                }
            }
            let oracle = sink.into_batch();
            assert_eq!(fast.rows_scanned, oracle.rows_scanned, "{name}: rows_scanned");

            let norm = |batch: PartialAggBatch| -> Vec<(Vec<EqKey>, Vec<PartialAggState>)> {
                let mut v: Vec<_> = batch
                    .groups
                    .into_iter()
                    .map(|(gv, sts)| {
                        let ks = gv
                            .iter()
                            .zip(&comp.gb_colls)
                            .map(|(d, &c)| EqKey::from_datum(d, c))
                            .collect::<Vec<_>>();
                        (ks, sts)
                    })
                    .collect();
                v.sort_by(|a, b| format!("{:?}", a.0).cmp(&format!("{:?}", b.0)));
                v
            };
            assert_eq!(norm(fast), norm(oracle), "{name}: group states differ");
        }
    }

    #[test]
    fn dim_dict_single_str_handles_null_ordering_consistently() {
        let qos = test_qos();
        let mut budget = CellBudget::from_qos(&qos);
        let mut d = DimDict::SingleStr {
            interner: ProbeStrInterner::new(Collation::Utf8mb4Bin),
            null_id: None,
            dict: Vec::new(),
        };
        let id_a1 = d.intern_str_bytes(Some(b"tokyo"), &mut budget).unwrap().unwrap();
        let id_null1 = d.intern_str_bytes(None, &mut budget).unwrap().unwrap();
        let id_b1 = d.intern_str_bytes(Some(b"seoul"), &mut budget).unwrap().unwrap();
        let id_a2 = d.intern_str_bytes(Some(b"tokyo"), &mut budget).unwrap().unwrap();
        let id_null2 = d.intern_str_bytes(None, &mut budget).unwrap().unwrap();
        let id_b2 = d.intern_str_bytes(Some(b"seoul"), &mut budget).unwrap().unwrap();
        assert_eq!(id_a1, id_a2);
        assert_eq!(id_null1, id_null2);
        assert_eq!(id_b1, id_b2);
        let dict = d.into_dict();
        assert_eq!(dict[id_a1 as usize], vec![Datum::String("tokyo".into())]);
        assert_eq!(dict[id_null1 as usize], vec![Datum::Null]);
        assert_eq!(dict[id_b1 as usize], vec![Datum::String("seoul".into())]);
    }
}
