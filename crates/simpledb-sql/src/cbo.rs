use crate::expr::normalize_datum_for_collation;
use crate::planner::{
    AccessPath, RangeBound, collect_and_conjuncts, exact_eq_cast_for_collation,
    extract_inverted_preds, find_col_eq_for, find_col_in_list_for, find_col_range_for,
    find_expr_sql_eq, is_col_ref_for, match_col_sequence_bounds, match_col_sequence_in_list,
    match_multivalued_bounds, unique_btree_null_complete,
};
use dashmap::{DashMap, DashSet};
use simpledb_catalog::{
    CatalogManager, ColumnStats, HistBucket, IndexDef, IndexKind, IndexState, TableSchema,
    TableStats, TenantRegistry,
};
use simpledb_common::codec::{decode_row_cells_bytes, encode_table_row_prefix, prefix_end};
use simpledb_common::{
    Datum, DbResult, Lsn, Row, TableId, TenantId, TenantStatus, now_unix_secs, splitmix64,
};
use simpledb_storage::{StorageEngine, TenantScopedStorage};
use simpledb_txn::TxnManager;
use sqlparser::ast::{BinaryOperator, Expr};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Weak};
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
    HashJoin {
        build_left: bool,
    },
    MergeJoin {
        left_sorted: bool,
        right_sorted: bool,
    },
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
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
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
        self.mutations
            .retain(|(t, _, tb), _| !(*t == tid && *tb == table_id));
        self.in_flight
            .retain(|(t, _, tb)| !(*t == tid && *tb == table_id));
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
        if engine.is_read_only() || rows_delta == 0 {
            return;
        }
        let (db_lower, key) = (
            database.to_ascii_lowercase(),
            (tid, database.to_ascii_lowercase(), schema.table_id),
        );
        let entry = self
            .mutations
            .entry(key.clone())
            .or_insert_with(|| (AtomicU64::new(0), AtomicU64::new(256)));
        let total = entry
            .0
            .fetch_add(rows_delta, AtomicOrdering::Relaxed)
            .saturating_add(rows_delta);
        if total < entry.1.load(AtomicOrdering::Relaxed).max(256)
            || !self.in_flight.insert(key.clone())
        {
            return;
        }
        entry.0.store(0, AtomicOrdering::Relaxed);
        drop(entry);
        let tracker = self.clone();
        tokio::spawn(async move {
            let tm_opt = tracker.txn_mgr.as_ref().and_then(Weak::upgrade);
            let _wgate = match &tm_opt {
                Some(tm) => Some(tm.acquire_tenant_write_gate(tid).await),
                None => None,
            };
            let active = match tracker.tenants.as_ref().and_then(Weak::upgrade) {
                Some(tr) => tr.list_tenants().await.ok().is_none_or(|ms| {
                    ms.iter()
                        .find(|m| m.tenant_id == tid)
                        .is_none_or(|m| m.status == TenantStatus::Active)
                }),
                None => true,
            };
            if active
                && catalog
                    .get_table_arc(tid, &db_lower, &schema.name, None)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|c| c.table_id == schema.table_id)
                && let Ok(stats) =
                    compute_table_stats_storage(&engine, tid, &schema, engine.visible_lsn(), None)
                        .await
            {
                let cids: Vec<u16> = schema.columns.iter().map(|c| c.col_id).collect();
                let saved = match &tm_opt {
                    Some(tm) => catalog
                        .save_table_stats_checked(
                            tid,
                            &schema.name,
                            &cids,
                            stats,
                            tm.lock_manager(),
                        )
                        .await
                        .ok()
                        .flatten(),
                    None => catalog.save_table_stats(tid, stats).await.ok(),
                };
                if let Some(st) = saved
                    && let Some(e) = tracker.mutations.get(&key)
                {
                    e.1.store((st.row_count / 5).max(256), AtomicOrdering::Relaxed);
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
    let (scoped, pfx) = (
        TenantScopedStorage::new(engine.clone(), tid),
        encode_table_row_prefix(tid, schema.table_id),
    );
    let end = prefix_end(&pfx).unwrap();
    let decode_inline = |raw: &bytes::Bytes| -> DbResult<Row> {
        let mut row = vec![Datum::Null; schema.columns.len()];
        for (i, cell) in decode_row_cells_bytes(raw)?
            .into_iter()
            .enumerate()
            .take(schema.columns.len())
        {
            if let simpledb_common::codec::StoredCell::Inline(d) = cell {
                row[i] = d;
            }
        }
        Ok(row)
    };
    let (mut sample, mut rng, mut total_rows, mut capped) = (
        Vec::with_capacity(MAX_STATS_SAMPLE_ROWS.min(256)),
        0x9e37_79b9_7f4a_7c15u64 ^ (schema.table_id as u64) ^ snapshot_lsn,
        0u64,
        false,
    );
    const MAX_SCAN_ROWS: u64 = 131_072;
    let mut feed = |v: &bytes::Bytes| -> DbResult<bool> {
        let idx = total_rows as usize;
        total_rows += 1;
        if idx < MAX_STATS_SAMPLE_ROWS {
            sample.push(decode_inline(v)?);
        } else {
            let r = (splitmix64(&mut rng) as usize) % (idx + 1);
            if r < MAX_STATS_SAMPLE_ROWS {
                sample[r] = decode_inline(v)?;
            }
        }
        Ok(total_rows < MAX_SCAN_ROWS)
    };
    let use_tx = tx.filter(|t| !t.write_buffer.is_empty());
    if use_tx.is_none()
        && let Some(res) =
            scoped.try_visit_memtable_puts(&pfx, &end, snapshot_lsn, &mut |_, v| feed(v))
    {
        res?;
    } else {
        let mut cursor = pfx.clone();
        loop {
            let page = match use_tx {
                Some(t) => {
                    t.scan_at_limit(&scoped, &cursor, &end, snapshot_lsn, 1024)
                        .await?
                }
                None => scoped.scan_limit(&cursor, &end, snapshot_lsn, 1024).await?,
            };
            if page.is_empty() {
                break;
            }
            let (is_last, last_key) = (page.len() < 1024, page.last().unwrap().0.clone());
            for (_, v) in page {
                if !feed(&v)? {
                    capped = true;
                    break;
                }
            }
            if is_last || capped {
                break;
            }
            let mut next = bytes::BytesMut::with_capacity(last_key.len() + 1);
            next.extend_from_slice(&last_key);
            next.extend_from_slice(&[0]);
            cursor = next.freeze();
        }
    }
    if total_rows >= MAX_SCAN_ROWS {
        capped = true;
    }
    Ok(build_table_stats_from_sample(
        schema,
        if capped {
            total_rows.max(scoped.approx_range_entries(&pfx, &end))
        } else {
            total_rows
        },
        snapshot_lsn,
        &sample,
    ))
}
pub async fn analyze_table_storage(
    engine: &Arc<dyn StorageEngine>,
    catalog: &Arc<CatalogManager>,
    tid: TenantId,
    schema: &TableSchema,
    snapshot_lsn: Lsn,
) -> DbResult<Arc<TableStats>> {
    catalog
        .save_table_stats(
            tid,
            compute_table_stats_storage(engine, tid, schema, snapshot_lsn, None).await?,
        )
        .await
}
pub fn build_table_stats_from_sample(
    schema: &TableSchema,
    total_rows: u64,
    analyzed_lsn: Lsn,
    sample: &[Row],
) -> TableStats {
    let (sample_rows, mut columns) = (
        sample.len() as u64,
        HashMap::with_capacity(schema.columns.len()),
    );
    for (ci, col) in schema.visible_columns() {
        let (mut null_count, mut non_nulls, mut freqs) = (
            0u64,
            Vec::with_capacity(sample.len()),
            HashMap::<Datum, u64>::new(),
        );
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
            let f1 = freqs.values().filter(|&&c| c == 1).count() as f64;
            (((sample_distinct as f64) + f1 * (total_rows as f64 / sample_rows as f64 - 1.0) * 0.7)
                .round() as u64)
                .clamp(sample_distinct, total_rows)
        };
        let mut fv: Vec<_> = freqs.into_iter().collect();
        fv.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp_total(&b.0)));
        let mcv = fv
            .into_iter()
            .filter(|(_, c)| *c >= 2 || sample_distinct <= MAX_MCV_ITEMS as u64)
            .take(MAX_MCV_ITEMS)
            .collect();
        non_nulls.sort_by(Datum::cmp_total);
        let (min_val, max_val, mut histogram) = (
            non_nulls.first().cloned(),
            non_nulls.last().cloned(),
            Vec::new(),
        );
        if !non_nulls.is_empty() {
            let (nb, scale) = (
                MAX_HIST_BUCKETS.min(non_nulls.len()).max(1),
                if sample_rows > 0 {
                    total_rows as f64 / sample_rows as f64
                } else {
                    1.0
                },
            );
            for b in 0..nb {
                let (s, e) = (
                    (b * non_nulls.len()) / nb,
                    (((b + 1) * non_nulls.len()) / nb)
                        .max((b * non_nulls.len()) / nb + 1)
                        .min(non_nulls.len()),
                );
                if s >= e {
                    continue;
                }
                let sl = &non_nulls[s..e];
                histogram.push(HistBucket {
                    lower: sl[0].clone(),
                    upper: sl[sl.len() - 1].clone(),
                    count: ((sl.len() as f64) * scale).round().max(1.0) as u64,
                    ndv: 1 + sl
                        .windows(2)
                        .filter(|w| w[0].cmp_total(&w[1]) != Ordering::Equal)
                        .count() as u64,
                });
            }
        }
        columns.insert(
            col.name.to_ascii_lowercase(),
            ColumnStats {
                ndv: est_ndv,
                null_count,
                min_val,
                max_val,
                mcv,
                histogram,
            },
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
pub fn estimate_eq_selectivity(
    cs: &ColumnStats,
    total_rows: u64,
    sample_rows: u64,
    val: &Datum,
) -> f64 {
    if total_rows == 0 || sample_rows == 0 {
        return 0.1;
    }
    let min_sel = 1.0 / (total_rows as f64);
    if let Some((_, cnt)) = cs
        .mcv
        .iter()
        .find(|(v, _)| v.cmp_total(val) == Ordering::Equal)
    {
        return (*cnt as f64 / sample_rows as f64).clamp(min_sel, 1.0);
    }
    if let (Some(lo), Some(hi)) = (&cs.min_val, &cs.max_val)
        && (val.cmp_total(lo) == Ordering::Less || val.cmp_total(hi) == Ordering::Greater)
    {
        return (0.5 / total_rows as f64).clamp(1e-6, 0.002);
    }
    let null_frac = (cs.null_count as f64 / sample_rows as f64).clamp(0.0, 1.0);
    let mcv_frac = (cs.mcv.iter().map(|(_, c)| *c).sum::<u64>() as f64 / sample_rows as f64)
        .clamp(0.0, 1.0 - null_frac);
    ((1.0 - null_frac - mcv_frac).max(0.01)
        / cs.ndv.saturating_sub(cs.mcv.len() as u64).max(1) as f64)
        .clamp(min_sel, 1.0)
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
    let one_sided = matches!(
        (low, high),
        (RangeBound::Unbounded, _) | (_, RangeBound::Unbounded)
    );
    if total_rows == 0 || sample_rows == 0 || cs.histogram.is_empty() {
        return if one_sided { 0.33 } else { 0.20 };
    }
    let (mut covered, total_hist) = (
        0.0f64,
        cs.histogram
            .iter()
            .map(|b| b.count as f64)
            .sum::<f64>()
            .max(1.0),
    );
    for b in &cs.histogram {
        let below = match low {
            RangeBound::Unbounded => false,
            RangeBound::Included(v) => b.upper.cmp_total(v) == Ordering::Less,
            RangeBound::Excluded(v) => b.upper.cmp_total(v) != Ordering::Greater,
        };
        let above = match high {
            RangeBound::Unbounded => false,
            RangeBound::Included(v) => b.lower.cmp_total(v) == Ordering::Greater,
            RangeBound::Excluded(v) => b.lower.cmp_total(v) != Ordering::Less,
        };
        if below || above {
            continue;
        }
        let lo_in = match low {
            RangeBound::Unbounded => true,
            RangeBound::Included(v) => b.lower.cmp_total(v) != Ordering::Less,
            RangeBound::Excluded(v) => b.lower.cmp_total(v) == Ordering::Greater,
        };
        let hi_in = match high {
            RangeBound::Unbounded => true,
            RangeBound::Included(v) => b.upper.cmp_total(v) != Ordering::Greater,
            RangeBound::Excluded(v) => b.upper.cmp_total(v) == Ordering::Less,
        };
        covered += if lo_in && hi_in {
            b.count as f64
        } else if let (Some(bl), Some(bh)) = (
            datum_to_f64_for_interp(&b.lower),
            datum_to_f64_for_interp(&b.upper),
        ) && bh > bl
        {
            let eff_lo = match low {
                RangeBound::Included(v) | RangeBound::Excluded(v) => {
                    datum_to_f64_for_interp(v).unwrap_or(bl).clamp(bl, bh)
                }
                RangeBound::Unbounded => bl,
            };
            let eff_hi = match high {
                RangeBound::Included(v) | RangeBound::Excluded(v) => {
                    datum_to_f64_for_interp(v).unwrap_or(bh).clamp(bl, bh)
                }
                RangeBound::Unbounded => bh,
            };
            (b.count as f64) * ((eff_hi - eff_lo) / (bh - bl)).clamp(0.05, 1.0)
        } else {
            (b.count as f64) * if !lo_in && !hi_in { 0.35 } else { 0.5 }
        };
    }
    let non_null_frac =
        (1.0 - (cs.null_count as f64 / sample_rows as f64).clamp(0.0, 1.0)).max(0.01);
    let res = if covered == 0.0 && one_sided {
        sample_rows.min(total_rows)
    } else {
        total_rows
    };
    ((covered / total_hist) * non_null_frac)
        .max(1.0 / res as f64)
        .min(non_null_frac)
}
fn estimate_seq_selectivity(
    stats: Option<&TableStats>,
    cols: &[String],
    eq_prefix: &[Datum],
    low: &RangeBound<Datum>,
    high: &RangeBound<Datum>,
    has_range: bool,
) -> f64 {
    let mut sel = 1.0f64;
    for (i, val) in eq_prefix.iter().enumerate() {
        if let Some(cn) = cols.get(i) {
            sel *= stats
                .and_then(|st| {
                    st.columns
                        .get(&cn.to_ascii_lowercase())
                        .map(|cs| estimate_eq_selectivity(cs, st.row_count, st.sample_rows, val))
                })
                .unwrap_or(0.08);
        }
    }
    if has_range && let Some(cn) = cols.get(eq_prefix.len()) {
        sel *= stats
            .and_then(|st| {
                st.columns.get(&cn.to_ascii_lowercase()).map(|cs| {
                    estimate_range_selectivity(cs, st.row_count, st.sample_rows, low, high)
                })
            })
            .unwrap_or(
                if matches!(
                    (low, high),
                    (RangeBound::Unbounded, _) | (_, RangeBound::Unbounded)
                ) {
                    0.33
                } else {
                    0.20
                },
            );
    }
    sel.clamp(
        stats.map_or(1e-6, |st| 1.0 / st.row_count.max(1) as f64),
        1.0,
    )
}
pub fn estimate_filter_selectivity(
    schema: &TableSchema,
    stats: Option<&TableStats>,
    eff_rel: Option<&str>,
    filter: &Expr,
) -> f64 {
    let mut conjuncts = Vec::new();
    collect_and_conjuncts(filter, &mut conjuncts);
    let (mut total_sel, mut matched, (tr, sr)) = (
        1.0f64,
        false,
        stats.map_or((0, 0), |st| (st.row_count, st.sample_rows)),
    );
    for col in &schema.columns {
        if schema.has_implicit_rowid && col.name == "_rowid" {
            continue;
        }
        let cs = stats.and_then(|st| st.columns.get(&col.name.to_ascii_lowercase()));
        if let Some(v) = find_col_eq_for(&conjuncts, eff_rel, &col.name, col.collation)
            .and_then(|v| exact_eq_cast_for_collation(&v, &col.data_type, col.collation))
            .map(|c| normalize_datum_for_collation(&c, col.collation))
        {
            matched = true;
            total_sel *= cs.map_or(0.08, |c| estimate_eq_selectivity(c, tr, sr, &v));
            continue;
        }
        if let Some(vals) = find_col_in_list_for(
            &conjuncts,
            eff_rel,
            &col.name,
            &col.data_type,
            col.collation,
        ) {
            matched = true;
            total_sel *= match cs {
                Some(c) if tr > 0 && sr > 0 => vals
                    .iter()
                    .map(|v| estimate_eq_selectivity(c, tr, sr, v))
                    .sum::<f64>()
                    .min(1.0),
                _ => (vals.len() as f64 * 0.08).min(0.85),
            };
            continue;
        }
        if let Some((lo, hi)) = find_col_range_for(
            &conjuncts,
            eff_rel,
            &col.name,
            &col.data_type,
            col.collation,
        ) {
            matched = true;
            total_sel *= cs.map_or(0.25, |c| estimate_range_selectivity(c, tr, sr, &lo, &hi));
        }
    }
    for c in &conjuncts {
        match c {
            Expr::IsNull(i) | Expr::IsNotNull(i) => {
                if let Some(col) = schema
                    .columns
                    .iter()
                    .find(|col| is_col_ref_for(i, eff_rel, &col.name))
                {
                    matched = true;
                    let nf = stats
                        .and_then(|st| {
                            st.columns
                                .get(&col.name.to_ascii_lowercase())
                                .map(|cs| cs.null_count as f64 / st.sample_rows.max(1) as f64)
                        })
                        .unwrap_or(0.05);
                    total_sel *= if matches!(c, Expr::IsNull(_)) {
                        nf.clamp(0.001, 1.0)
                    } else {
                        (1.0 - nf).clamp(0.01, 1.0)
                    };
                }
            }
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Or,
                right,
            } => {
                matched = true;
                let (s1, s2) = (
                    estimate_filter_selectivity(schema, stats, eff_rel, left),
                    estimate_filter_selectivity(schema, stats, eff_rel, right),
                );
                total_sel *= (s1 + s2 - s1 * s2).clamp(0.01, 1.0);
            }
            _ => {}
        }
    }
    (if matched { total_sel } else { 0.33 }).clamp(
        stats.map_or(1e-6, |st| 1.0 / st.row_count.max(1) as f64),
        1.0,
    )
}
pub fn choose_access_path_cbo(
    schema: &TableSchema,
    eff_rel: Option<&str>,
    filter: Option<&Expr>,
    stats: Option<&TableStats>,
    approx_base_rows: u64,
    is_covering: impl Fn(&IndexDef) -> bool,
) -> CboAccessChoice {
    choose_access_path_cbo_inner(
        schema,
        eff_rel,
        filter,
        stats,
        approx_base_rows,
        false,
        &is_covering,
    )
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
    let (base_rows, used_stats) = (
        stats.map_or(approx_base_rows.max(1), |s| s.row_count.max(1)),
        stats.is_some(),
    );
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
    if !schema.has_implicit_rowid && !schema.primary_key.is_empty() {
        let mut pk_vals = Vec::with_capacity(schema.primary_key.len());
        if schema.primary_key.iter().all(|pk| {
            schema
                .column_index(pk)
                .and_then(|ci| {
                    let col = &schema.columns[ci];
                    find_col_eq_for(&conjuncts, eff_rel, pk, col.collation)
                        .and_then(|v| {
                            exact_eq_cast_for_collation(&v, &col.data_type, col.collation)
                        })
                        .map(|c| normalize_datum_for_collation(&c, col.collation))
                })
                .is_some_and(|c| {
                    pk_vals.push(c);
                    true
                })
        }) {
            return CboAccessChoice {
                path: AccessPath::PkPointGet { pk_vals },
                est_rows: 1,
                est_cost: COST_INDEX_SEEK,
                used_stats,
            };
        }
    }
    let (table_out_est, table_scan_cost) = (
        ((base_rows as f64) * estimate_filter_selectivity(schema, stats, eff_rel, where_expr))
            .round()
            .max(1.0) as u64,
        base_rows as f64 * COST_SEQ_ROW,
    );
    let mut best = CboAccessChoice {
        path: AccessPath::TableScan,
        est_rows: table_out_est,
        est_cost: if prefer_any_index {
            f64::INFINITY
        } else {
            table_scan_cost
        },
        used_stats,
    };
    let mut consider = |path: AccessPath, est_rows: u64, est_cost: f64| {
        if est_cost + 1e-6 < best.est_cost {
            best = CboAccessChoice {
                path,
                est_rows: est_rows.max(1),
                est_cost,
                used_stats,
            };
        }
    };
    if !schema.has_implicit_rowid && !schema.primary_key.is_empty() {
        if let Some((pinned, pk_vals_list)) =
            match_col_sequence_in_list(schema, eff_rel, &schema.primary_key, &conjuncts)
            && pinned == schema.primary_key.len()
        {
            let k = pk_vals_list.len().max(1) as f64;
            consider(
                AccessPath::PkMultiPointGet { pk_vals_list },
                k as u64,
                k * COST_INDEX_SEEK,
            );
        }
        if let Some((eq_prefix, low, high, has_range)) =
            match_col_sequence_bounds(schema, eff_rel, &schema.primary_key, &conjuncts)
        {
            let sr = ((base_rows as f64)
                * estimate_seq_selectivity(
                    stats,
                    &schema.primary_key,
                    &eq_prefix,
                    &low,
                    &high,
                    has_range,
                ))
            .max(1.0);
            consider(
                AccessPath::PkRangeScan {
                    eq_prefix,
                    low,
                    high,
                },
                sr.round() as u64,
                COST_INDEX_SEEK + sr * COST_PK_RANGE_ROW,
            );
        }
    }
    for idx in schema
        .indexes
        .iter()
        .filter(|i| i.state == IndexState::Ready)
    {
        let row_cost = if is_covering(idx) {
            COST_INDEX_ROW
        } else {
            COST_INDEX_ROW + COST_RANDOM_FETCH
        };
        match &idx.kind {
            IndexKind::BTree => {
                if let Some((eq_prefix, low, high, has_range)) =
                    match_col_sequence_bounds(schema, eff_rel, &idx.columns, &conjuncts)
                    && unique_btree_null_complete(
                        schema,
                        idx,
                        eq_prefix.len() + usize::from(has_range),
                    )
                {
                    let sr = if idx.is_unique
                        && eq_prefix.len() == idx.columns.len()
                        && !idx.columns.is_empty()
                    {
                        1.0
                    } else {
                        ((base_rows as f64)
                            * estimate_seq_selectivity(
                                stats,
                                &idx.columns,
                                &eq_prefix,
                                &low,
                                &high,
                                has_range,
                            ))
                        .max(1.0)
                    };
                    consider(
                        AccessPath::IndexScan {
                            index: idx.clone(),
                            eq_prefix,
                            low,
                            high,
                        },
                        sr.round() as u64,
                        COST_INDEX_SEEK + sr * row_cost,
                    );
                }
                if let Some((pinned, tuples)) =
                    match_col_sequence_in_list(schema, eff_rel, &idx.columns, &conjuncts)
                    && unique_btree_null_complete(schema, idx, pinned)
                {
                    let sr = if idx.is_unique && pinned == idx.columns.len() {
                        tuples.len().max(1) as f64
                    } else {
                        tuples
                            .iter()
                            .map(|t| {
                                ((base_rows as f64)
                                    * estimate_seq_selectivity(
                                        stats,
                                        &idx.columns,
                                        t,
                                        &RangeBound::Unbounded,
                                        &RangeBound::Unbounded,
                                        false,
                                    ))
                                .max(1.0)
                            })
                            .sum::<f64>()
                            .min(base_rows as f64)
                            .max(1.0)
                    };
                    consider(
                        AccessPath::IndexMultiPointScan {
                            index: idx.clone(),
                            prefix_list: tuples.clone(),
                        },
                        sr.round() as u64,
                        (tuples.len().max(1) as f64) * COST_INDEX_SEEK + sr * row_cost,
                    );
                }
            }
            IndexKind::Functional { expr_sql } => {
                if let Some(v) = find_expr_sql_eq(&conjuncts, expr_sql, schema) {
                    let sr = if idx.is_unique {
                        1.0
                    } else {
                        (base_rows as f64 * 0.05).max(1.0)
                    };
                    consider(
                        AccessPath::IndexScan {
                            index: idx.clone(),
                            eq_prefix: vec![v],
                            low: RangeBound::Unbounded,
                            high: RangeBound::Unbounded,
                        },
                        sr.round() as u64,
                        COST_INDEX_SEEK + sr * row_cost,
                    );
                }
            }
            IndexKind::MultiValued {
                expr_sql,
                elem_type,
            } => {
                if let Some((low, high)) = match_multivalued_bounds(&conjuncts, expr_sql, elem_type)
                {
                    let sr = (base_rows as f64 * 0.08).max(1.0);
                    consider(
                        AccessPath::MultiValuedIndexScan {
                            index: idx.clone(),
                            low,
                            high,
                        },
                        sr.round() as u64,
                        COST_INDEX_SEEK + sr * (COST_INDEX_ROW + COST_RANDOM_FETCH),
                    );
                }
            }
            IndexKind::Inverted(opts) => {
                if let Some(jcol) = idx.columns.first()
                    && schema.column_index(jcol).is_some_and(|ci| {
                        schema.columns[ci].data_type == simpledb_common::DataType::Json
                    })
                {
                    let preds = extract_inverted_preds(&conjuncts, eff_rel, jcol, opts);
                    if !preds.is_empty() {
                        let sr =
                            (base_rows as f64 * 0.08f64.powi(preds.len().min(3) as i32)).max(1.0);
                        consider(
                            AccessPath::InvertedIndexScan {
                                index: idx.clone(),
                                preds: preds.clone(),
                            },
                            sr.round() as u64,
                            (preds.len() as f64) * COST_INDEX_SEEK
                                + sr * (COST_INDEX_ROW + COST_RANDOM_FETCH),
                        );
                    }
                }
            }
        }
    }
    if !prefer_any_index
        && !used_stats
        && matches!(best.path, AccessPath::TableScan)
        && base_rows <= 64
    {
        let heur =
            choose_access_path_cbo_inner(schema, eff_rel, filter, None, 10_000, true, is_covering)
                .path;
        if !matches!(heur, AccessPath::TableScan) {
            return CboAccessChoice {
                path: heur,
                est_rows: table_out_est,
                est_cost: table_scan_cost,
                used_stats: false,
            };
        }
    }
    if matches!(best.path, AccessPath::TableScan) {
        best.est_cost = table_scan_cost;
    }
    best
}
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
    let ((l, r), build_left) = (
        (left_rows.max(1) as f64, right_rows.max(1) as f64),
        is_inner && left_rows < right_rows,
    );
    let inlj_cost = if can_inlj && left_rows <= 4_096 {
        l * (COST_INDEX_SEEK
            + if inlj_unique {
                1.0
            } else {
                (r * 0.05).clamp(1.0, 64.0)
            } * COST_RANDOM_FETCH)
    } else {
        f64::INFINITY
    };
    let hash_cost = if (if build_left { left_rows } else { right_rows }) <= max_hash_mem_rows {
        let (b, p) = if build_left { (l, r) } else { (r, l) };
        b * 1.8 + p * 1.2
    } else {
        (l + r) * 20.0
    };
    let merge_cost = ((if left_sorted {
        0.0
    } else {
        l * l.log2().max(1.0) * 0.35
    }) + (if right_sorted {
        0.0
    } else {
        r * r.log2().max(1.0) * 0.35
    }) + (l + r)
        - if order_matches_join_key {
            (l + r) * 0.5
        } else {
            0.0
        })
    .max(1.0);
    if inlj_cost <= hash_cost && inlj_cost <= merge_cost {
        PhysicalJoinKind::Inlj
    } else if merge_cost < hash_cost || (left_sorted && right_sorted) {
        PhysicalJoinKind::MergeJoin {
            left_sorted,
            right_sorted,
        }
    } else {
        PhysicalJoinKind::HashJoin { build_left }
    }
}
