use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use dashmap::{DashMap, DashSet};
use simpledb_catalog::{CatalogManager, ColumnStats, HistBucket, IndexDef, IndexKind, IndexState, TableSchema, TableStats, TenantRegistry};
use simpledb_common::codec::{decode_row_cells_bytes, encode_table_row_prefix, prefix_end};
use simpledb_common::{Datum, DbResult, Lsn, Row, TableId, TenantId, TenantStatus, now_unix_secs, splitmix64};
use simpledb_storage::{StorageEngine, TenantScopedStorage};
use simpledb_txn::TxnManager;
use sqlparser::ast::{BinaryOperator, Expr};
use crate::expr::normalize_datum_for_collation;
use crate::planner::{
    AccessPath, RangeBound, collect_and_conjuncts, exact_eq_cast, extract_inverted_preds,
    find_col_eq_for, find_col_in_list_for, find_col_range_for, find_expr_sql_eq,
    is_col_ref_for, match_col_sequence_bounds, match_col_sequence_in_list,
    match_multivalued_bounds, unique_btree_null_complete,
};

pub const MAX_STATS_SAMPLE_ROWS: usize = 4_096;
const MAX_MCV_ITEMS: usize = 8;
const MAX_HIST_BUCKETS: usize = 32;

const COST_SEQ_ROW: f64 = 1.0;
const COST_PK_RANGE_ROW: f64 = 0.55;
const COST_INDEX_SEEK: f64 = 4.0;
const COST_INDEX_ROW: f64 = 0.6;
const COST_RANDOM_FETCH: f64 = 4.0;

#[derive(Debug, Clone)]
pub struct CboAccessChoice {
    pub path: AccessPath,
    pub est_rows: u64,
    pub est_cost: f64,
    pub used_stats: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhysicalJoinKind {
    Inlj,
    HashJoin { build_left: bool },
    MergeJoin { left_sorted: bool, right_sorted: bool },
    NestedLoop,
}

#[derive(Default)]
pub struct AutoAnalyzeTracker {
    mutations: DashMap<(TenantId, String, TableId), (AtomicU64, AtomicU64)>,
    in_flight: DashSet<(TenantId, String, TableId)>,
    txn_mgr: Option<Weak<TxnManager>>,
    tenants: Option<Weak<TenantRegistry>>,
}

impl AutoAnalyzeTracker {
    pub fn new() -> Arc<Self> { Arc::new(Self::default()) }
    pub fn new_with_gates(txn_mgr: &Arc<TxnManager>, tenants: &Arc<TenantRegistry>) -> Arc<Self> {
        Arc::new(Self {
            mutations: DashMap::new(),
            in_flight: DashSet::new(),
            txn_mgr: Some(Arc::downgrade(txn_mgr)),
            tenants: Some(Arc::downgrade(tenants)),
        })
    }
    pub fn remove_tenant(&self, tid: TenantId) {
        self.mutations.retain(|(t, _, _), _| *t != tid);
        self.in_flight.retain(|(t, _, _)| *t != tid);
    }
    pub fn remove_table(&self, tid: TenantId, table_id: TableId) {
        self.mutations.retain(|(t, _, tb), _| !(*t == tid && *tb == table_id));
        self.in_flight.retain(|(t, _, tb)| !(*t == tid && *tb == table_id));
    }

    pub fn record_write_and_maybe_spawn(
        self: &Arc<Self>,
        engine: Arc<dyn StorageEngine>,
        catalog: Arc<CatalogManager>,
        tid: TenantId,
        database: &str,
        schema: Arc<TableSchema>,
        rows_delta: u64,
    ) {
        if engine.is_read_only() || rows_delta == 0 { return; }
        let db_lower = database.to_ascii_lowercase();
        let key = (tid, db_lower.clone(), schema.table_id);
        let entry = self.mutations
            .entry(key.clone())
            .or_insert_with(|| (AtomicU64::new(0), AtomicU64::new(256)));
        let total = entry.0.fetch_add(rows_delta, AtomicOrdering::Relaxed).saturating_add(rows_delta);
        let thresh = entry.1.load(AtomicOrdering::Relaxed).max(256);
        if total < thresh { return; }
        if !self.in_flight.insert(key.clone()) { return; }
        entry.0.store(0, AtomicOrdering::Relaxed);
        drop(entry);
        let tracker = self.clone();
        tokio::spawn(async move {
            let tm_opt = tracker.txn_mgr.as_ref().and_then(Weak::upgrade);
            let _wgate = match &tm_opt {
                Some(tm) => Some(tm.acquire_tenant_write_gate(tid).await),
                None => None,
            };
            let tenant_active = match tracker.tenants.as_ref().and_then(Weak::upgrade) {
                Some(tr) => tr.list_tenants().await.ok().is_none_or(|ms| ms.iter().find(|m| m.tenant_id == tid).is_none_or(|m| m.status == TenantStatus::Active)),
                None => true,
            };
            if tenant_active {
                let lsn = engine.visible_lsn();
                let still_same = catalog.get_table_arc(tid, &db_lower, &schema.name, None).await.ok().flatten()
                    .is_some_and(|cur| cur.table_id == schema.table_id);
                if still_same
                    && let Ok(stats) = compute_table_stats_storage(&engine, tid, &schema, lsn, None).await
                {
                    let col_ids: Vec<u16> = schema.columns.iter().map(|c| c.col_id).collect();
                    let saved = match &tm_opt {
                        Some(tm) => catalog.save_table_stats_checked(tid, &schema.name, &col_ids, stats, tm.lock_manager()).await.ok().flatten(),
                        None => catalog.save_table_stats(tid, stats).await.ok(),
                    };
                    if let Some(st) = saved
                        && let Some(e) = tracker.mutations.get(&key)
                    {
                        e.1.store((st.row_count / 5).max(256), AtomicOrdering::Relaxed);
                    }
                }
            }
            tracker.in_flight.remove(&key);
        });
    }
}

pub async fn compute_table_stats_storage(
    engine: &Arc<dyn StorageEngine>,
    tid: TenantId,
    schema: &TableSchema,
    snapshot_lsn: Lsn,
    tx: Option<&simpledb_txn::Transaction>,
) -> DbResult<TableStats> {
    let scoped = TenantScopedStorage::new(engine.clone(), tid);
    let pfx = encode_table_row_prefix(tid, schema.table_id);
    let end = prefix_end(&pfx).unwrap();
    let decode_inline = |raw: &bytes::Bytes| -> DbResult<Row> {
        let cells = decode_row_cells_bytes(raw)?;
        let mut row = vec![Datum::Null; schema.columns.len()];
        for (i, cell) in cells.into_iter().enumerate().take(schema.columns.len()) {
            if let simpledb_common::codec::StoredCell::Inline(d) = cell { row[i] = d; }
        }
        Ok(row)
    };
    let mut sample: Vec<Row> = Vec::with_capacity(MAX_STATS_SAMPLE_ROWS.min(256));
    let mut rng_state: u64 = 0x9e37_79b9_7f4a_7c15 ^ (schema.table_id as u64) ^ snapshot_lsn;
    let mut total_rows = 0u64;
    const MAX_SCAN_ROWS: u64 = 131_072;
    let mut feed = |v: &bytes::Bytes| -> DbResult<bool> {
        let idx = total_rows as usize;
        total_rows += 1;
        if idx < MAX_STATS_SAMPLE_ROWS {
            sample.push(decode_inline(v)?);
        } else {
            let r = (splitmix64(&mut rng_state) as usize) % (idx + 1);
            if r < MAX_STATS_SAMPLE_ROWS { sample[r] = decode_inline(v)?; }
        }
        Ok(total_rows < MAX_SCAN_ROWS)
    };
    let mut capped = false;
    let use_tx = tx.filter(|t| !t.write_buffer.is_empty());
    if use_tx.is_none()
        && let Some(res) = scoped.try_visit_memtable_puts(&pfx, &end, snapshot_lsn, &mut |_k, v| feed(v))
    {
        res?;
    } else {
        const PAGE: usize = 1024;
        let mut cursor = pfx.clone();
        loop {
            let page = match use_tx {
                Some(t) => t.scan_at_limit(&scoped, &cursor, &end, snapshot_lsn, PAGE).await?,
                None => scoped.scan_limit(&cursor, &end, snapshot_lsn, PAGE).await?,
            };
            if page.is_empty() { break; }
            let is_last = page.len() < PAGE;
            let last_key = page.last().unwrap().0.clone();
            for (_k, v) in page {
                if !feed(&v)? { capped = true; break; }
            }
            if is_last || capped { break; }
            let mut next = bytes::BytesMut::with_capacity(last_key.len() + 1);
            next.extend_from_slice(&last_key);
            next.extend_from_slice(&[0]);
            cursor = next.freeze();
        }
    }
    if total_rows >= MAX_SCAN_ROWS { capped = true; }
    let est_total = if capped { total_rows.max(scoped.approx_range_entries(&pfx, &end)) } else { total_rows };
    Ok(build_table_stats_from_sample(schema, est_total, snapshot_lsn, &sample))
}

pub async fn analyze_table_storage(
    engine: &Arc<dyn StorageEngine>,
    catalog: &Arc<CatalogManager>,
    tid: TenantId,
    schema: &TableSchema,
    snapshot_lsn: Lsn,
) -> DbResult<Arc<TableStats>> {
    let stats = compute_table_stats_storage(engine, tid, schema, snapshot_lsn, None).await?;
    catalog.save_table_stats(tid, stats).await
}

pub fn build_table_stats_from_sample(
    schema: &TableSchema,
    total_rows: u64,
    analyzed_lsn: Lsn,
    sample: &[Row],
) -> TableStats {
    let sample_rows = sample.len() as u64;
    let mut columns = HashMap::with_capacity(schema.columns.len());
    for (ci, col) in schema.visible_columns() {
        let mut null_count = 0u64;
        let mut non_nulls: Vec<Datum> = Vec::with_capacity(sample.len());
        let mut freqs: HashMap<Datum, u64> = HashMap::new();
        for row in sample {
            let val = row.get(ci).cloned().unwrap_or(Datum::Null);
            if val.is_null() {
                null_count += 1;
            } else {
                let norm = normalize_datum_for_collation(&val, col.collation);
                *freqs.entry(norm.clone()).or_insert(0) += 1;
                non_nulls.push(norm);
            }
        }

        let sample_distinct = freqs.len() as u64;
        let est_ndv = if total_rows <= sample_rows || sample_rows == 0 {
            sample_distinct
        } else {
            // Chao-style singleton scaling bounded by [sample_distinct, total_rows]
            let f1 = freqs.values().filter(|&&c| c == 1).count() as f64;
            let scale = (total_rows as f64) / (sample_rows as f64);
            let extrapolated = (sample_distinct as f64) + f1 * (scale - 1.0) * 0.7;
            (extrapolated.round() as u64).clamp(sample_distinct, total_rows)
        };

        // Top-K MCV
        let mut freq_vec: Vec<(Datum, u64)> = freqs.into_iter().collect();
        freq_vec.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp_total(&b.0)));
        let mcv: Vec<(Datum, u64)> = freq_vec
            .into_iter()
            .filter(|(_, c)| *c >= 2 || sample_distinct <= MAX_MCV_ITEMS as u64)
            .take(MAX_MCV_ITEMS)
            .collect();

        non_nulls.sort_by(Datum::cmp_total);
        let min_val = non_nulls.first().cloned();
        let max_val = non_nulls.last().cloned();

        // Equi-depth histogram
        let mut histogram = Vec::new();
        if !non_nulls.is_empty() {
            let n_buckets = MAX_HIST_BUCKETS.min(non_nulls.len()).max(1);
            let scale = if sample_rows > 0 { (total_rows as f64) / (sample_rows as f64) } else { 1.0 };
            for b in 0..n_buckets {
                let start = (b * non_nulls.len()) / n_buckets;
                let end = (((b + 1) * non_nulls.len()) / n_buckets).max(start + 1).min(non_nulls.len());
                if start >= end { continue; }
                let slice = &non_nulls[start..end];
                let mut b_ndv = 1u64;
                for w in slice.windows(2) {
                    if w[0].cmp_total(&w[1]) != Ordering::Equal { b_ndv += 1; }
                }
                histogram.push(HistBucket {
                    lower: slice[0].clone(),
                    upper: slice[slice.len() - 1].clone(),
                    count: ((slice.len() as f64) * scale).round().max(1.0) as u64,
                    ndv: b_ndv,
                });
            }
        }

        columns.insert(
            col.name.to_ascii_lowercase(),
            ColumnStats { ndv: est_ndv, null_count, min_val, max_val, mcv, histogram },
        );
    }

    TableStats {
        db_id: schema.db_id,
        table_id: schema.table_id,
        row_count: total_rows,
        sample_rows,
        updated_at_unix: now_unix_secs(),
        analyzed_lsn,
        columns,
    }
}

fn datum_to_f64_for_interp(d: &Datum) -> Option<f64> {
    match d {
        Datum::Int64(i) => Some(*i as f64),
        Datum::Float64(f) if f.is_finite() => Some(*f),
        Datum::Decimal(_) => d.as_f64(),
        Datum::Date(days) => Some(*days as f64),
        Datum::Timestamp(us) => Some(*us as f64),
        Datum::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        _ => None,
    }
}

pub fn estimate_eq_selectivity(cs: &ColumnStats, total_rows: u64, sample_rows: u64, val: &Datum) -> f64 {
    if total_rows == 0 || sample_rows == 0 { return 0.1; }
    let min_sel = 1.0 / (total_rows as f64);
    if let Some((_, cnt)) = cs.mcv.iter().find(|(v, _)| v.cmp_total(val) == Ordering::Equal) {
        return (*cnt as f64 / sample_rows as f64).clamp(min_sel, 1.0);
    }
    if let (Some(lo), Some(hi)) = (&cs.min_val, &cs.max_val)
        && (val.cmp_total(lo) == Ordering::Less || val.cmp_total(hi) == Ordering::Greater)
    {
        return (0.5 / total_rows as f64).clamp(1e-6, 0.002);
    }
    let null_frac = (cs.null_count as f64 / sample_rows as f64).clamp(0.0, 1.0);
    let mcv_cnt: u64 = cs.mcv.iter().map(|(_, c)| *c).sum();
    let mcv_frac = (mcv_cnt as f64 / sample_rows as f64).clamp(0.0, 1.0 - null_frac);
    let rem_frac = (1.0 - null_frac - mcv_frac).max(0.01);
    let rem_ndv = cs.ndv.saturating_sub(cs.mcv.len() as u64).max(1);
    (rem_frac / rem_ndv as f64).clamp(min_sel, 1.0)
}

pub fn estimate_range_selectivity(
    cs: &ColumnStats,
    total_rows: u64,
    sample_rows: u64,
    low: &RangeBound<Datum>,
    high: &RangeBound<Datum>,
) -> f64 {
    if matches!(low, RangeBound::Unbounded) && matches!(high, RangeBound::Unbounded) {
        return 1.0;
    }
    if total_rows == 0 || sample_rows == 0 || cs.histogram.is_empty() {
        return match (low, high) {
            (RangeBound::Unbounded, _) | (_, RangeBound::Unbounded) => 0.33,
            _ => 0.20,
        };
    }
    let mut covered = 0.0f64;
    let total_hist: f64 = cs.histogram.iter().map(|b| b.count as f64).sum::<f64>().max(1.0);
    for b in &cs.histogram {
        // Check completely outside low
        let below_low = match low {
            RangeBound::Unbounded => false,
            RangeBound::Included(v) => b.upper.cmp_total(v) == Ordering::Less,
            RangeBound::Excluded(v) => b.upper.cmp_total(v) != Ordering::Greater,
        };
        if below_low { continue; }
        // Check completely outside high
        let above_high = match high {
            RangeBound::Unbounded => false,
            RangeBound::Included(v) => b.lower.cmp_total(v) == Ordering::Greater,
            RangeBound::Excluded(v) => b.lower.cmp_total(v) != Ordering::Less,
        };
        if above_high { continue; }

        let lo_inside = match low {
            RangeBound::Unbounded => true,
            RangeBound::Included(v) => b.lower.cmp_total(v) != Ordering::Less,
            RangeBound::Excluded(v) => b.lower.cmp_total(v) == Ordering::Greater,
        };
        let hi_inside = match high {
            RangeBound::Unbounded => true,
            RangeBound::Included(v) => b.upper.cmp_total(v) != Ordering::Greater,
            RangeBound::Excluded(v) => b.upper.cmp_total(v) == Ordering::Less,
        };

        if lo_inside && hi_inside {
            covered += b.count as f64;
        } else if let (Some(bl), Some(bh)) = (datum_to_f64_for_interp(&b.lower), datum_to_f64_for_interp(&b.upper)) && bh > bl {
            let span = bh - bl;
            let eff_lo = match low {
                RangeBound::Included(v) | RangeBound::Excluded(v) => datum_to_f64_for_interp(v).unwrap_or(bl).clamp(bl, bh),
                RangeBound::Unbounded => bl,
            };
            let eff_hi = match high {
                RangeBound::Included(v) | RangeBound::Excluded(v) => datum_to_f64_for_interp(v).unwrap_or(bh).clamp(bl, bh),
                RangeBound::Unbounded => bh,
            };
            let frac = ((eff_hi - eff_lo) / span).clamp(0.05, 1.0);
            covered += (b.count as f64) * frac;
        } else {
            let frac = if !lo_inside && !hi_inside { 0.35 } else { 0.5 };
            covered += (b.count as f64) * frac;
        }
    }
    let null_frac = (cs.null_count as f64 / sample_rows as f64).clamp(0.0, 1.0);
    let non_null_frac = (1.0 - null_frac).max(0.01);
    // An open range beyond a sampled histogram can include an entire newly
    // appended tail. A one-row estimate erases the selectivity advantage of
    // an additional equality prefix on another index.
    let resolution = if covered == 0.0 && matches!((low, high), (RangeBound::Unbounded, _) | (_, RangeBound::Unbounded)) {
        sample_rows.min(total_rows)
    } else {
        total_rows
    };
    ((covered / total_hist) * non_null_frac).max(1.0 / resolution as f64).min(non_null_frac)
}

fn estimate_seq_selectivity(
    schema: &TableSchema,
    stats: Option<&TableStats>,
    cols: &[String],
    eq_prefix: &[Datum],
    low: &RangeBound<Datum>,
    high: &RangeBound<Datum>,
    has_range: bool,
) -> f64 {
    let mut sel = 1.0f64;
    for (i, val) in eq_prefix.iter().enumerate() {
        let Some(cn) = cols.get(i) else { break; };
        let col_sel = stats
            .and_then(|st| st.columns.get(&cn.to_ascii_lowercase()).map(|cs| estimate_eq_selectivity(cs, st.row_count, st.sample_rows, val)))
            .unwrap_or(0.08);
        sel *= col_sel;
    }
    if has_range && let Some(cn) = cols.get(eq_prefix.len()) {
        let r_sel = stats
            .and_then(|st| st.columns.get(&cn.to_ascii_lowercase()).map(|cs| estimate_range_selectivity(cs, st.row_count, st.sample_rows, low, high)))
            .unwrap_or(match (low, high) {
                (RangeBound::Unbounded, _) | (_, RangeBound::Unbounded) => 0.33,
                _ => 0.20,
            });
        sel *= r_sel;
    }
    let min_sel = stats.map_or(1e-6, |st| 1.0 / st.row_count.max(1) as f64);
    let _ = schema;
    sel.clamp(min_sel, 1.0)
}

pub fn estimate_filter_selectivity(
    schema: &TableSchema,
    stats: Option<&TableStats>,
    eff_rel: Option<&str>,
    filter: &Expr,
) -> f64 {
    let mut conjuncts = Vec::new();
    collect_and_conjuncts(filter, &mut conjuncts);
    let mut total_sel = 1.0f64;
    let mut matched_any_col = false;
    for col in &schema.columns {
        if schema.has_implicit_rowid && col.name == "_rowid" { continue; }
        let cs = stats.and_then(|st| st.columns.get(&col.name.to_ascii_lowercase()));
        let (tr, sr) = stats.map_or((0, 0), |st| (st.row_count, st.sample_rows));
        if let Some(v) = find_col_eq_for(&conjuncts, eff_rel, &col.name, col.collation)
            .and_then(|v| exact_eq_cast(&v, &col.data_type))
            .map(|c| normalize_datum_for_collation(&c, col.collation))
        {
            matched_any_col = true;
            total_sel *= cs.map_or(0.08, |c| estimate_eq_selectivity(c, tr, sr, &v));
            continue;
        }
        if let Some(vals) = find_col_in_list_for(&conjuncts, eff_rel, &col.name, &col.data_type, col.collation) {
            matched_any_col = true;
            let in_sel: f64 = match cs {
                Some(c) if tr > 0 && sr > 0 => vals.iter().map(|v| estimate_eq_selectivity(c, tr, sr, v)).sum::<f64>().min(1.0),
                _ => (vals.len() as f64 * 0.08).min(0.85),
            };
            total_sel *= in_sel;
            continue;
        }
        if let Some((lo, hi)) = find_col_range_for(&conjuncts, eff_rel, &col.name, &col.data_type, col.collation) {
            matched_any_col = true;
            total_sel *= cs.map_or(0.25, |c| estimate_range_selectivity(c, tr, sr, &lo, &hi));
        }
    }
    for c in &conjuncts {
        match c {
            Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
                if let Some(col) = schema.columns.iter().find(|col| is_col_ref_for(inner, eff_rel, &col.name)) {
                    matched_any_col = true;
                    let nf = stats
                        .and_then(|st| st.columns.get(&col.name.to_ascii_lowercase()).map(|cs| cs.null_count as f64 / st.sample_rows.max(1) as f64))
                        .unwrap_or(0.05);
                    total_sel *= if matches!(c, Expr::IsNull(_)) { nf.clamp(0.001, 1.0) } else { (1.0 - nf).clamp(0.01, 1.0) };
                }
            }
            Expr::BinaryOp { left, op: BinaryOperator::Or, right } => {
                matched_any_col = true;
                let s1 = estimate_filter_selectivity(schema, stats, eff_rel, left);
                let s2 = estimate_filter_selectivity(schema, stats, eff_rel, right);
                total_sel *= (s1 + s2 - s1 * s2).clamp(0.01, 1.0);
            }
            _ => {}
        }
    }
    if !matched_any_col { total_sel = 0.33; }
    let min_sel = stats.map_or(1e-6, |st| 1.0 / st.row_count.max(1) as f64);
    total_sel.clamp(min_sel, 1.0)
}

/// True cost-based access path chooser comparing TableScan, PK access, and ALL candidate secondary/JSON indexes.
pub fn choose_access_path_cbo(
    schema: &TableSchema,
    eff_rel: Option<&str>,
    filter: Option<&Expr>,
    stats: Option<&TableStats>,
    approx_base_rows: u64,
    is_covering: impl Fn(&IndexDef) -> bool,
) -> CboAccessChoice {
    choose_access_path_cbo_inner(schema, eff_rel, filter, stats, approx_base_rows, false, &is_covering)
}

pub(crate) fn choose_access_path_cbo_inner(
    schema: &TableSchema,
    eff_rel: Option<&str>,
    filter: Option<&Expr>,
    stats: Option<&TableStats>,
    approx_base_rows: u64,
    prefer_any_index: bool,
    is_covering: &dyn Fn(&IndexDef) -> bool,
) -> CboAccessChoice {
    let base_rows = stats.map_or(approx_base_rows.max(1), |s| s.row_count.max(1));
    let used_stats = stats.is_some();
    let Some(where_expr) = filter else {
        return CboAccessChoice {
            path: AccessPath::TableScan,
            est_rows: base_rows,
            est_cost: base_rows as f64 * COST_SEQ_ROW,
            used_stats,
        };
    };

    let mut conjuncts = Vec::new();
    collect_and_conjuncts(where_expr, &mut conjuncts);

    // 1. Exact PK Point Get always wins
    if !schema.has_implicit_rowid && !schema.primary_key.is_empty() {
        let mut pk_vals = Vec::with_capacity(schema.primary_key.len());
        if schema.primary_key.iter().all(|pk| {
            schema.column_index(pk).and_then(|ci| {
                let col = &schema.columns[ci];
                find_col_eq_for(&conjuncts, eff_rel, pk, col.collation)
                    .and_then(|v| exact_eq_cast(&v, &col.data_type))
                    .map(|c| normalize_datum_for_collation(&c, col.collation))
            }).is_some_and(|c| { pk_vals.push(c); true })
        }) {
            return CboAccessChoice { path: AccessPath::PkPointGet { pk_vals }, est_rows: 1, est_cost: COST_INDEX_SEEK, used_stats };
        }
    }

    // Start baseline with TableScan (or +INF in heuristic prefer-index mode)
    let filter_sel = estimate_filter_selectivity(schema, stats, eff_rel, where_expr);
    let table_out_est = ((base_rows as f64) * filter_sel).round().max(1.0) as u64;
    let table_scan_cost = base_rows as f64 * COST_SEQ_ROW;
    let mut best = CboAccessChoice {
        path: AccessPath::TableScan,
        est_rows: table_out_est,
        est_cost: if prefer_any_index { f64::INFINITY } else { table_scan_cost },
        used_stats,
    };

    let mut consider = |path: AccessPath, est_rows: u64, est_cost: f64| {
        if est_cost + 1e-6 < best.est_cost {
            best = CboAccessChoice { path, est_rows: est_rows.max(1), est_cost, used_stats };
        }
    };

    // 2. PK Multi-Point & PK Range Scan
    if !schema.has_implicit_rowid && !schema.primary_key.is_empty() {
        if let Some((pinned_len, pk_vals_list)) = match_col_sequence_in_list(schema, eff_rel, &schema.primary_key, &conjuncts)
            && pinned_len == schema.primary_key.len()
        {
            let k = pk_vals_list.len().max(1) as f64;
            let cost = k * COST_INDEX_SEEK;
            consider(AccessPath::PkMultiPointGet { pk_vals_list }, k as u64, cost);
        }
        if let Some((eq_prefix, low, high, has_range)) = match_col_sequence_bounds(schema, eff_rel, &schema.primary_key, &conjuncts) {
            let sel = estimate_seq_selectivity(schema, stats, &schema.primary_key, &eq_prefix, &low, &high, has_range);
            let scan_rows = ((base_rows as f64) * sel).max(1.0);
            let cost = COST_INDEX_SEEK + scan_rows * COST_PK_RANGE_ROW;
            consider(AccessPath::PkRangeScan { eq_prefix, low, high }, scan_rows.round() as u64, cost);
        }
    }

    // 3. Evaluate ALL Ready Secondary / Functional / MultiValued / Inverted Indexes by Cost
    for idx in schema.indexes.iter().filter(|i| i.state == IndexState::Ready) {
        let cov = is_covering(idx);
        let row_cost = if cov { COST_INDEX_ROW } else { COST_INDEX_ROW + COST_RANDOM_FETCH };
        match &idx.kind {
            IndexKind::BTree => {
                if let Some((eq_prefix, low, high, has_range)) = match_col_sequence_bounds(schema, eff_rel, &idx.columns, &conjuncts)
                    && unique_btree_null_complete(schema, idx, eq_prefix.len() + usize::from(has_range))
                {
                    let is_unique_point = idx.is_unique && eq_prefix.len() == idx.columns.len() && !idx.columns.is_empty();
                    let scan_rows = if is_unique_point {
                        1.0
                    } else {
                        let sel = estimate_seq_selectivity(schema, stats, &idx.columns, &eq_prefix, &low, &high, has_range);
                        ((base_rows as f64) * sel).max(1.0)
                    };
                    let cost = COST_INDEX_SEEK + scan_rows * row_cost;
                    consider(AccessPath::IndexScan { index: idx.clone(), eq_prefix, low, high }, scan_rows.round() as u64, cost);
                }
                if let Some((pinned_len, tuples)) = match_col_sequence_in_list(schema, eff_rel, &idx.columns, &conjuncts)
                    && unique_btree_null_complete(schema, idx, pinned_len)
                {
                    let scan_rows = if idx.is_unique && pinned_len == idx.columns.len() {
                        tuples.len().max(1) as f64
                    } else {
                        let est: f64 = tuples.iter().map(|t| {
                            let sel = estimate_seq_selectivity(schema, stats, &idx.columns, t, &RangeBound::Unbounded, &RangeBound::Unbounded, false);
                            ((base_rows as f64) * sel).max(1.0)
                        }).sum();
                        est.min(base_rows as f64).max(1.0)
                    };
                    let cost = (tuples.len().max(1) as f64) * COST_INDEX_SEEK + scan_rows * row_cost;
                    consider(AccessPath::IndexMultiPointScan { index: idx.clone(), prefix_list: tuples }, scan_rows.round() as u64, cost);
                }
            }
            IndexKind::Functional { expr_sql } => {
                if let Some(v) = find_expr_sql_eq(&conjuncts, expr_sql, schema) {
                    let scan_rows = if idx.is_unique { 1.0 } else { (base_rows as f64 * 0.05).max(1.0) };
                    let cost = COST_INDEX_SEEK + scan_rows * row_cost;
                    consider(
                        AccessPath::IndexScan { index: idx.clone(), eq_prefix: vec![v], low: RangeBound::Unbounded, high: RangeBound::Unbounded },
                        scan_rows.round() as u64,
                        cost,
                    );
                }
            }
            IndexKind::MultiValued { expr_sql, elem_type } => {
                if let Some((low, high)) = match_multivalued_bounds(&conjuncts, expr_sql, elem_type) {
                    let scan_rows = (base_rows as f64 * 0.08).max(1.0);
                    let cost = COST_INDEX_SEEK + scan_rows * (COST_INDEX_ROW + COST_RANDOM_FETCH);
                    consider(AccessPath::MultiValuedIndexScan { index: idx.clone(), low, high }, scan_rows.round() as u64, cost);
                }
            }
            IndexKind::Inverted(opts) => {
                if let Some(jcol) = idx.columns.first()
                    && schema.column_index(jcol).is_some_and(|ci| schema.columns[ci].data_type == simpledb_common::DataType::Json)
                {
                    let preds = extract_inverted_preds(&conjuncts, eff_rel, jcol, opts);
                    if !preds.is_empty() {
                        let sel = 0.08f64.powi(preds.len().min(3) as i32);
                        let scan_rows = (base_rows as f64 * sel).max(1.0);
                        let cost = (preds.len() as f64) * COST_INDEX_SEEK + scan_rows * (COST_INDEX_ROW + COST_RANDOM_FETCH);
                        consider(AccessPath::InvertedIndexScan { index: idx.clone(), preds }, scan_rows.round() as u64, cost);
                    }
                }
            }
        }
    }

    // If no stats exist and an index matched on a small un-analyzed table, keep heuristic preference
    if !prefer_any_index && !used_stats && matches!(best.path, AccessPath::TableScan) && base_rows <= 64 {
        let heur = choose_access_path_cbo_inner(schema, eff_rel, filter, None, 10_000, true, is_covering).path;
        if !matches!(heur, AccessPath::TableScan) {
            return CboAccessChoice { path: heur, est_rows: table_out_est, est_cost: table_scan_cost, used_stats: false };
        }
    }
    if matches!(best.path, AccessPath::TableScan) { best.est_cost = table_scan_cost; }
    best
}

/// Cost-based physical join algorithm selector (INLJ vs HashJoin vs MergeJoin vs NestedLoop).
#[allow(clippy::too_many_arguments)]
pub fn choose_physical_join(
    has_equi: bool,
    can_inlj: bool,
    inlj_unique: bool,
    is_inner: bool,
    left_rows: u64,
    right_rows: u64,
    left_sorted: bool,
    right_sorted: bool,
    order_matches_join_key: bool,
    max_hash_mem_rows: u64,
) -> PhysicalJoinKind {
    if !has_equi {
        return PhysicalJoinKind::NestedLoop;
    }
    let l = left_rows.max(1) as f64;
    let r = right_rows.max(1) as f64;

    // 1. INLJ cost (when right side index is usable and driving side isn't huge)
    let inlj_cost = if can_inlj && left_rows <= 4_096 {
        let fanout = if inlj_unique { 1.0 } else { (r * 0.05).clamp(1.0, 64.0) };
        l * (COST_INDEX_SEEK + fanout * COST_RANDOM_FETCH)
    } else {
        f64::INFINITY
    };

    // 2. Hash Join cost
    let build_left = is_inner && left_rows < right_rows;
    let build_rows = if build_left { left_rows } else { right_rows };
    let hash_cost = if build_rows <= max_hash_mem_rows {
        let (b, p) = if build_left { (l, r) } else { (r, l) };
        b * 1.8 + p * 1.2
    } else {
        // Too big for hash build memory budget; penalize heavily in favor of MergeJoin
        (l + r) * 20.0
    };

    // 3. Merge Join cost (cheap when inputs are already ordered on join key or query wants that order!)
    let sort_l = if left_sorted { 0.0 } else { l * l.log2().max(1.0) * 0.35 };
    let sort_r = if right_sorted { 0.0 } else { r * r.log2().max(1.0) * 0.35 };
    let order_bonus = if order_matches_join_key { (l + r) * 0.5 } else { 0.0 };
    let merge_cost = (sort_l + sort_r + (l + r) * 1.0 - order_bonus).max(1.0);

    if inlj_cost <= hash_cost && inlj_cost <= merge_cost {
        PhysicalJoinKind::Inlj
    } else if merge_cost < hash_cost || (left_sorted && right_sorted) {
        PhysicalJoinKind::MergeJoin { left_sorted, right_sorted }
    } else {
        PhysicalJoinKind::HashJoin { build_left }
    }
}
