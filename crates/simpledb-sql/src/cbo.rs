use self::{estimate_eq_selectivity as eq_sel, estimate_range_selectivity as rng_sel};
use crate::expr::normalize_datum_for_collation;
use crate::planner::{AccessPath::*, RangeBound::*, *};
use dashmap::{DashMap, DashSet};
use simpledb_catalog::*;
use simpledb_common::codec::{StoredCell::Inline, decode_row_cells_bytes, encode_table_row_prefix, prefix_end};
use simpledb_common::{TenantStatus::Active, *};
use simpledb_storage::{StorageEngine, TenantScopedStorage};
use simpledb_txn::TxnManager;
use sqlparser::ast::{BinaryOperator, Expr};
use std::cmp::Ordering::{Equal, Greater, Less};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock, Weak};
pub const MAX_STATS_SAMPLE_ROWS: usize = 4_096;
macro_rules! go {
    (ret let $p:pat = $e:expr => $v:expr) => { if let $p = $e { return $v; } }; (ret $c:expr => ()) => { if $c { return; } };
    (ret $c:expr => $v:expr) => { if $c { return $v; } }; (some $e:expr => ()) => { match $e { Some(x) => x, None => return } };
    (some $e:expr => $v:expr) => { match $e { Some(x) => x, None => return $v } }; (iff $c:expr => $t:expr, $f:expr) => { if $c { $t } else { $f } };
    (mk $($t:ident)::+ => $($f:ident $(: $v:expr)?),* $(,)?) => { $($t)::+ { $($f $(: $v)?),* } };
}
macro_rules! fns {
    () => {}; ($(#[$m:meta])* $v:vis fn $n:ident $(<$($lt:lifetime),*>)? ($($p:tt)*) $(-> $r:ty)? => $b:block; $($t:tt)*) => {
        $(#[$m])* $v fn $n $(<$($lt),*>)? ($($p)*) $(-> $r)? $b
        fns!($($t)*);
    }; ($(#[$m:meta])* $v:vis async fn $n:ident ($($p:tt)*) $(-> $r:ty)? => $b:block; $($t:tt)*) => {
        $(#[$m])* $v async fn $n ($($p)*) $(-> $r)? $b
        fns!($($t)*);
    };
}
#[derive(Debug, Clone)]
pub struct CboAccessChoice { pub path: AccessPath, pub est_rows: u64, pub est_cost: f64, pub used_stats: bool }
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhysicalJoinKind { Inlj, HashJoin { build_left: bool }, MergeJoin { left_sorted: bool, right_sorted: bool }, NestedLoop }
type Ak = (TenantId, String, TableId);
type Gates = (Option<Weak<TxnManager>>, Option<Weak<TenantRegistry>>);
type Stats<'a> = Option<&'a TableStats>;
type Bounds<'a> = (&'a RangeBound<Datum>, &'a RangeBound<Datum>);
#[derive(Default)]
pub struct AutoAnalyzeTracker(DashMap<Ak, (AtomicU64, AtomicU64)>, DashSet<Ak>, Gates);
impl AutoAnalyzeTracker {
    fns! {
    pub fn new() -> Arc<Self> => { Arc::new(Self::default()) };
    pub fn new_with_gates(tm: &Arc<TxnManager>, tn: &Arc<TenantRegistry>) -> Arc<Self> => {
        let g = (Some(Arc::downgrade(tm)), Some(Arc::downgrade(tn))); Arc::new(Self(DashMap::new(), DashSet::new(), g))
    };
    pub fn remove_tenant(&self, tid: TenantId) => { self.0.retain(|k, _| k.0 != tid); self.1.retain(|k| k.0 != tid); };
    pub fn remove_table(&self, tid: TenantId, table_id: TableId) => {
        self.0.retain(|k, _| (k.0, k.2) != (tid, table_id)); self.1.retain(|k| (k.0, k.2) != (tid, table_id));
    };
    pub fn record_write_and_maybe_spawn(
        self: &Arc<Self>, eng: Arc<dyn StorageEngine>, cat: Arc<CatalogManager>, tid: TenantId, database: &str, sc: Arc<TableSchema>, rows_delta: u64,
    ) => {
        go!(ret eng.is_read_only() || rows_delta == 0 => ()); let (key, tr) = ((tid, database.to_ascii_lowercase(), sc.table_id), self.clone());
        let e = self.0.entry(key.clone()).or_insert_with(|| (0.into(), 256.into()));
        let tot = e.0.fetch_add(rows_delta, Relaxed).saturating_add(rows_delta);
        go!(ret tot < e.1.load(Relaxed).max(256) || !self.1.insert(key.clone()) => ()); e.0.store(0, Relaxed); drop(e);
        let bg_eng = eng.clone();
        bg_eng.spawn_background(Box::pin(async move {
            struct Guard(Arc<AutoAnalyzeTracker>, Ak);
            impl Drop for Guard { fn drop(&mut self) { self.0.1.remove(&self.1); } }
            let _g = Guard(tr.clone(), key.clone());
            let _ = tokio::time::timeout(std::time::Duration::from_secs(60), try_auto_analyze(&tr, eng, cat, &key, sc)).await;
        }));
    }; }
}
fns! {
async fn tenant_active(tr: &AutoAnalyzeTracker, tid: TenantId) -> bool => {
    if let Some(r) = tr.2.1.as_ref().and_then(Weak::upgrade) && let Ok(ms) = r.list_tenants_arc().await
    { !ms.iter().any(|m| m.tenant_id == tid && m.status != Active) } else { true }
};
async fn try_auto_analyze(tr: &AutoAnalyzeTracker, eng: Arc<dyn StorageEngine>, cat: Arc<CatalogManager>, key: &Ak, sc: Arc<TableSchema>) => {
    let (tid, tm) = (key.0, tr.2.0.as_ref().and_then(Weak::upgrade)); go!(ret !tenant_active(tr, tid).await => ());
    let cur = cat.get_table_arc(tid, &key.1, &sc.name, None).await.ok().flatten(); go!(ret cur.is_none_or(|c| c.table_id != sc.table_id) => ());
    let s = compute_table_stats_storage(&eng, tid, &sc, eng.visible_lsn(), None).await; let st = go!(some s.ok() => ()); let sv = match &tm {
        Some(t) => {
            let _g = t.acquire_tenant_write_gate(tid).await; go!(ret !tenant_active(tr, tid).await => ());
            let cur = cat.get_table_arc(tid, &key.1, &sc.name, None).await.ok().flatten();
            go!(ret cur.is_none_or(|c| c.table_id != sc.table_id) => ()); let cs: Vec<_> = sc.columns.iter().map(|c| c.col_id).collect();
            cat.save_table_stats_checked(tid, &sc.name, &cs, st, t.lock_manager()).await.ok().flatten()
        }
        None => cat.save_table_stats(tid, st).await.ok(),
    }; if let Some((s, e)) = sv.zip(tr.0.get(key)) { e.1.store((s.row_count / 5).max(256), Relaxed); }
};
pub async fn compute_table_stats_storage(
    engine: &Arc<dyn StorageEngine>, tid: TenantId, schema: &TableSchema, lsn: Lsn, tx: Option<&simpledb_txn::Transaction>,
) -> DbResult<TableStats> => {
    let sc = TenantScopedStorage::new(engine.clone(), tid); let pfx = encode_table_row_prefix(tid, schema.table_id);
    let (end, nc) = (prefix_end(&pfx).unwrap(), schema.columns.len()); let (mut sample, mut total) = (Vec::with_capacity(256), 0u64);
    let mut rng = 0x9e37_79b9_7f4a_7c15u64 ^ (schema.table_id as u64) ^ lsn; let mut feed = |v: &bytes::Bytes| -> DbResult<bool> {
        let (i, n) = (total as usize, MAX_STATS_SAMPLE_ROWS); total += 1;
        let d = go!(iff i < n => i, (splitmix64(&mut rng) as usize) % (i + 1)); if d < n {
            let f = |c| if let Inline(x) = c { x } else { Datum::Null };
            let mut r: Row = decode_row_cells_bytes(v)?.into_iter().take(nc).map(f).collect(); r.resize(nc, Datum::Null);
            go!(iff d < sample.len() => sample[d] = r, sample.push(r));
        }
        Ok(total < 131_072)
    }; let utx = tx.filter(|t| !t.write_buffer.is_empty());
    if utx.is_none() && let Some(r) = sc.try_visit_memtable_puts(&pfx, &end, lsn, &mut |_, v| feed(v))
    { r?; } else {
        let (mut cur, mut ok) = (Some(pfx.clone()), true); let nxt = |lk: bytes::Bytes| bytes::Bytes::from([&lk[..], &[0u8][..]].concat());
        while let Some(k) = cur.take() {
            let pg = match utx { Some(t) => t.scan_at_limit(&sc, &k, &end, lsn, 1024).await?, None => sc.scan_limit(&k, &end, lsn, 1024).await? };
            let (done, last) = (pg.len() < 1024, pg.last().map(|(k, _)| k.clone())); for (_, v) in pg { ok = ok && feed(&v)?; }
            cur = last.filter(|_| !done && ok).map(nxt);
        }
    }
    let n = go!(iff total < 131_072 => total, total.max(sc.approx_range_entries(&pfx, &end)));
    Ok(build_table_stats_from_sample(schema, n, lsn, &sample))
};
pub fn build_table_stats_from_sample(s: &TableSchema, tr: u64, analyzed_lsn: Lsn, sample: &[Row]) -> TableStats => {
    let (sr, mut columns) = (sample.len() as u64, HashMap::with_capacity(s.columns.len())); let sc = if sr > 0 { tr as f64 / sr as f64 } else { 1.0 };
    for (ci, col) in s.visible_columns() {
        let (mut nn, mut fq) = (Vec::with_capacity(sample.len()), HashMap::new());
        for v in sample.iter().filter_map(|r| r.get(ci).filter(|v| !v.is_null())) {
            let norm = normalize_datum_for_collation(v, col.collation); *fq.entry(norm.clone()).or_insert(0u64) += 1; nn.push(norm);
        }
        let (null_count, sd) = ((sample.len() - nn.len()) as u64, fq.len() as u64); let ndv = go!(iff tr <= sr || sr == 0 => sd, {
            let f1 = fq.values().filter(|&&c| c == 1).count() as f64; ((sd as f64 + f1 * (sc - 1.0) * 0.7).round() as u64).clamp(sd, tr)
        }); let mut mcv: Vec<_> = fq.into_iter().collect();
        mcv.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp_total(&b.0))); mcv.retain(|(_, c)| *c >= 2 || sd <= 8);
        mcv.truncate(8); nn.sort_by(Datum::cmp_total); let (n, nb) = (nn.len(), 32usize.min(nn.len())); let bkt = |b: usize| {
            let st = (b * n) / nb; let sl = &nn[st..(((b + 1) * n) / nb).max(st + 1).min(n)];
            let d = 1 + sl.windows(2).filter(|w| w[0].cmp_total(&w[1]) != Equal).count() as u64;
            let count = (sl.len() as f64 * sc).round().max(1.0) as u64; let (lower, upper) = (sl[0].clone(), sl[sl.len() - 1].clone());
            go!(mk HistBucket => lower, upper, count, ndv: d)
        }; let (min_val, max_val) = (nn.first().cloned(), nn.last().cloned());
        let histogram = (0..nb).map(bkt).collect(); let cs = go!(mk ColumnStats => ndv, null_count, min_val, max_val, mcv, histogram);
        columns.insert(col.name.to_ascii_lowercase(), cs);
    }
    go!(mk TableStats => db_id: s.db_id, table_id: s.table_id, row_count: tr,
        sample_rows: sr, updated_at_unix: now_unix_secs(), analyzed_lsn, columns)
};
fn interp_f64(d: &Datum) -> Option<f64> => { match d {
    Datum::Int64(x) | Datum::Timestamp(x) => Some(*x as f64), Datum::Float64(f) if f.is_finite() => Some(*f),
    Datum::Decimal(_) => d.as_f64(), Datum::Date(x) => Some(*x as f64), Datum::Bool(b) => Some(f64::from(*b)), _ => None,
} };
fn in_bound(d: &Datum, b: &RangeBound<Datum>, lo: bool) -> bool => { match b {
    Unbounded => true, Included(v) => d.cmp_total(v) != [Greater, Less][usize::from(lo)],
    Excluded(v) => d.cmp_total(v) == [Less, Greater][usize::from(lo)],
} };
fn col_stats<'a>(st: Stats<'a>, c: &str) -> Option<(&'a ColumnStats, u64, u64)> => {
    st.and_then(|s| Some((s.columns.get(&c.to_ascii_lowercase())?, s.row_count, s.sample_rows)))
};
fn min_sel(st: Stats<'_>) -> f64 => { st.map_or(1e-6, |s| 1.0 / s.row_count.max(1) as f64) };
fn seq_rows(st: Stats<'_>, bf: f64, cols: &[String], eq: &[Datum], rng: Option<Bounds<'_>>) -> f64 => {
    let mut sel = eq.iter().zip(cols).fold(1.0, |a, (v, c)| { a * col_stats(st, c).map_or(0.08, |(x, t, s)| eq_sel(x, t, s, v)) });
    if let Some((lo, hi)) = rng && let Some(c) = cols.get(eq.len()) {
        let d = [0.20, 0.33][usize::from(matches!((lo, hi), (Unbounded, _) | (_, Unbounded)))];
        sel *= col_stats(st, c).map_or(d, |(x, t, s)| rng_sel(x, t, s, lo, hi));
    }
    (bf * sel.clamp(min_sel(st), 1.0)).max(1.0)
};
pub fn estimate_eq_selectivity(cs: &ColumnStats, tr: u64, sr: u64, val: &Datum) -> f64 => {
    go!(ret tr == 0 || sr == 0 => 0.1); let (trf, srf, ms) = (tr as f64, sr as f64, 1.0 / tr as f64);
    let hit = cs.mcv.iter().find(|(v, _)| v.cmp_total(val) == Equal); go!(ret let Some((_, c)) = hit => (*c as f64 / srf).clamp(ms, 1.0));
    let oob = |l, h| val.cmp_total(l) == Less || val.cmp_total(h) == Greater; let mm = cs.min_val.as_ref().zip(cs.max_val.as_ref());
    go!(ret mm.is_some_and(|(l, h)| oob(l, h)) => (0.5 / trf).clamp(1e-6, 0.002)); let nf = (cs.null_count as f64 / srf).clamp(0.0, 1.0);
    let mf = (cs.mcv.iter().map(|(_, c)| *c).sum::<u64>() as f64 / srf).clamp(0.0, 1.0 - nf);
    let rem = cs.ndv.saturating_sub(cs.mcv.len() as u64).max(1) as f64; ((1.0 - nf - mf).max(0.01) / rem).clamp(ms, 1.0)
};
pub fn estimate_range_selectivity(cs: &ColumnStats, tr: u64, sr: u64, low: &RangeBound<Datum>, high: &RangeBound<Datum>) -> f64 => {
    go!(ret matches!((low, high), (Unbounded, Unbounded)) => 1.0); let one = matches!((low, high), (Unbounded, _) | (_, Unbounded));
    go!(ret tr == 0 || sr == 0 || cs.histogram.is_empty() => if one { 0.33 } else { 0.20 });
    let bv = |b: &RangeBound<_>| match b { Included(v) | Excluded(v) => interp_f64(v), _ => None };
    let (lo_f, hi_f, mut th, mut cov) = (bv(low), bv(high), 0.0f64, 0.0f64);
    let iv = |(l, h): (f64, f64)| { ((hi_f.unwrap_or(h).clamp(l, h) - lo_f.unwrap_or(l).clamp(l, h)) / (h - l)).clamp(0.05, 1.0) };
    for b in &cs.histogram {
        th += b.count as f64; if in_bound(&b.upper, low, true) && in_bound(&b.lower, high, false) {
            let (li, hi) = (in_bound(&b.lower, low, true), in_bound(&b.upper, high, false)); let d = [0.5, 0.35][usize::from(!li && !hi)];
            let p = interp_f64(&b.lower).zip(interp_f64(&b.upper)).filter(|(l, h)| h > l);
            cov += b.count as f64 * if li && hi { 1.0 } else { p.map_or(d, iv) };
        }
    }
    let nn = (1.0 - (cs.null_count as f64 / sr as f64).clamp(0.0, 1.0)).max(0.01); let res = if cov == 0.0 && one { sr.min(tr) } else { tr };
    ((cov / th.max(1.0)) * nn).max(1.0 / res as f64).min(nn)
};
fn add_conjunct_cols<'a>(mut e: &'a Expr, rel: Option<&str>, out: &mut Vec<&'a str>) => {
    loop {
        match e {
            Expr::Nested(i) => e = i, Expr::BinaryOp { left, op: BinaryOperator::Or, right } => {
                e = go!(iff matches!(right.as_ref(), Expr::BinaryOp { op: BinaryOperator::Or,.. }) => left, right);
            }
            _ => break,
        }
    }
    let mut push = |mut x: &'a Expr| {
        while let Expr::Nested(i) = x { x = i; }
        let name = match x {
            Expr::Identifier(i) => Some(i.value.as_str()), Expr::CompoundIdentifier(v) => rel.map_or_else(
                || v.last().map(|i| i.value.as_str()), |r| (v.len() == 2 && v[0].value.eq_ignore_ascii_case(r)).then(|| v[1].value.as_str()),
            ), _ => None,
        }; if let Some(n) = name && !out.iter().any(|p| p.eq_ignore_ascii_case(n)) { out.push(n); }
    }; match e {
        Expr::BinaryOp { left, right, .. } => { push(left); push(right); }
        Expr::Between { expr, .. } | Expr::In { expr, .. } | Expr::Like { expr, .. } => push(expr),
        _ => if let Some((t, _, false)) = crate::expr::parse_in_set_call(e) { push(t); }
    }
};
fn estimate_filter_sel_inner(sc: &TableSchema, st: Option<&TableStats>, rel: Option<&str>, filter: &Expr, budget: &mut usize) -> f64 => {
    go!(ret *budget == 0 => 0.5); *budget -= 1; let (mut cs, mut sel, mut hit) = (Vec::new(), 1.0, false); collect_and_conjuncts(filter, &mut cs);
    let (mut non_or, mut cand) = (Vec::with_capacity(cs.len()), Vec::new());
    for &c in &cs { if !matches!(c, Expr::BinaryOp { op: BinaryOperator::Or,.. }) { add_conjunct_cols(c, rel, &mut cand); non_or.push(c); } }
    let in_sel = |cn: &str, vs: &[Datum]| -> f64 {
        let def = (vs.len() as f64 * 0.08).min(0.85); let sum = |(c, t, s)| vs.iter().map(|v| eq_sel(c, t, s, v)).sum::<f64>().min(1.0);
        col_stats(st, cn).filter(|(_, t, s)| *t > 0 && *s > 0).map_or(def, sum)
    }; let vis = |c: &ColumnDef| !sc.has_implicit_rowid || c.name != "_rowid";
    for col in sc.columns.iter().filter(|c| vis(c) && cand.iter().any(|n| n.eq_ignore_ascii_case(&c.name))) {
        let (cn, ty, cl) = (&col.name, &col.data_type, col.collation);
        let eq = find_col_eq_for(&non_or, rel, cn, cl).and_then(|v| comparison_key(col, &v)); if let Some(v) = eq {
            sel *= col_stats(st, cn).map_or(0.08, |(c, t, s)| eq_sel(c, t, s, &v));
        } else if let Some(vs) = find_col_in_list_for(&non_or, rel, cn, ty, cl) {
            sel *= in_sel(cn, &vs);
        } else if let Some((lo, hi)) = find_col_range_for(&non_or, rel, cn, ty, cl) {
            sel *= col_stats(st, cn).map_or(0.25, |(c, t, s)| rng_sel(c, t, s, &lo, &hi));
        } else { continue; }
        hit = true;
    }
    for &c in &cs {
        if let Expr::IsNull(i) | Expr::IsNotNull(i) = c && let Some(col) = sc.columns.iter().find(|x| is_col_ref_for(i, rel, &x.name))
        {
            let nf = col_stats(st, &col.name).map_or(0.05, |(cs, _, s)| cs.null_count as f64 / s.max(1) as f64);
            let (v, lo) = if matches!(c, Expr::IsNull(_)) { (nf, 0.001) } else { (1.0 - nf, 0.01) }; (sel, hit) = (sel * v.clamp(lo, 1.0), true);
        } else if let Expr::BinaryOp { left, op: BinaryOperator::Or, right } = c {
            let mut oc = Vec::new(); add_conjunct_cols(c, rel, &mut oc);
            let col = oc.first().and_then(|n| sc.columns.iter().find(|x| vis(x) && x.name.eq_ignore_ascii_case(n))); if let Some(col) = col
                && let Some(vs) = find_col_in_list_for(&[c], rel, &col.name, &col.data_type, col.collation)
            { (sel, hit) = (sel * in_sel(&col.name, &vs), true); } else {
                let s1 = estimate_filter_sel_inner(sc, st, rel, left, budget); let s2 = estimate_filter_sel_inner(sc, st, rel, right, budget);
                (sel, hit) = (sel * (s1 + s2 - s1 * s2).clamp(0.01, 1.0), true);
            }
        }
    }
    (if hit { sel } else { 0.33 }).clamp(min_sel(st), 1.0)
};
pub fn estimate_filter_selectivity(
    sc: &TableSchema, st: Option<&TableStats>, rel: Option<&str>, filter: &Expr,
) -> f64 => { estimate_filter_sel_inner(sc, st, rel, filter, &mut 64) };
pub fn choose_access_path_cbo(
    sc: &TableSchema, rel: Option<&str>, filter: Option<&Expr>, st: Option<&TableStats>, approx: u64, is_cov: impl Fn(&IndexDef) -> bool,
) -> CboAccessChoice => { choose_access_path_cbo_inner(&LogicalScan::bind(sc, rel, filter), st, approx, false, &is_cov, None) };
pub fn choose_access_path_cbo_with_hints(
    sc: &TableSchema, rel: Option<&str>, filter: Option<&Expr>, st: Option<&TableStats>, approx: u64,
    is_cov: impl Fn(&IndexDef) -> bool, hints: Option<&IndexHintFilter>,
) -> CboAccessChoice => { choose_access_path_cbo_inner(&LogicalScan::bind(sc, rel, filter), st, approx, false, &is_cov, hints) };
pub(crate) fn choose_access_path_cbo_inner(
    scan: &LogicalScan<'_>, st: Option<&TableStats>, approx: u64, prefer_idx: bool, is_cov: &dyn Fn(&IndexDef) -> bool,
    hints: Option<&IndexHintFilter>,
) -> CboAccessChoice => {
    let (sc, rel, cs) = (scan.schema, scan.relation, &scan.conjuncts);
    let (base, u) = (st.map_or(approx.max(1), |s| s.row_count.max(1)), st.is_some()); let bf = base as f64;
    let mk = |p, r, c| go!(mk CboAccessChoice => path: p, est_rows: r, est_cost: c, used_stats: u);
    let allow_pk = hints.is_none_or(IndexHintFilter::allows_primary);
    let force = hints.is_some_and(|h| h.force);
    let prefer = prefer_idx || force;
    let we = go!(some scan.filter => mk(TableScan, base, bf));
    if allow_pk {
        go!(ret let Some(pk_vals) = scan.primary_key() => mk(PkPointGet { pk_vals }, 1, 4.0));
    }
    let out = (bf * estimate_filter_selectivity(sc, st, rel, we)).round().max(1.0) as u64;
    let mut best = mk(TableScan, out, if prefer { f64::INFINITY } else { bf });
    let mut consider = |path: AccessPath, rows: f64, seeks: f64, rc: f64| {
        let (c, r) = (seeks * 4.0 + rows * rc, rows.round().max(1.0) as u64); let _ = (c + 1e-6 < best.est_cost).then(|| best = mk(path, r, c));
    }; if allow_pk && !sc.has_implicit_rowid && !sc.primary_key.is_empty() {
        let pk = &sc.primary_key; if let Some((p, pks)) = match_col_sequence_in_list(sc, rel, pk, cs) && p == pk.len() {
            let k = pks.len().max(1) as f64; consider(PkMultiPointGet { pk_vals_list: pks }, k, k, 0.0);
        }
        if let Some((eq_prefix, low, high, hr)) = match_col_sequence_bounds(sc, rel, pk, cs) {
            let sr = seq_rows(st, bf, pk, &eq_prefix, hr.then_some((&low, &high)));
            consider(go!(mk PkRangeScan => eq_prefix, low, high), sr, 1.0, 0.55);
        }
    }
    for idx in sc.indexes.iter().filter(|i| i.state == IndexState::Ready && i.visible && hints.is_none_or(|h| h.allows_index(&i.name))) {
        let rc = 0.6 + f64::from(!is_cov(idx)) * 4.0; match &idx.kind {
            IndexKind::BTree => {
                let cols = &idx.columns; if let Some((eq, low, high, hr)) = match_col_sequence_bounds_pfx(sc, rel, cols, &idx.prefix_lens, cs)
                    && unique_btree_null_complete(sc, idx, eq.len() + usize::from(hr))
                {
                    let uq = idx.is_unique && eq.len() == cols.len() && !cols.is_empty() && !idx.has_prefix(); let rb = hr.then_some((&low, &high));
                    let sr = go!(iff uq => 1.0, seq_rows(st, bf, cols, &eq, rb));
                    let p = go!(mk IndexScan => index: idx.clone(), eq_prefix: eq, low, high); consider(p, sr, 1.0, rc);
                }
                if let Some((p, ts)) = match_col_sequence_in_list_pfx(sc, rel, cols, &idx.prefix_lens, cs) && unique_btree_null_complete(sc, idx, p)
                {
                    let (k, uq) = (ts.len().max(1) as f64, idx.is_unique && p == cols.len() && !idx.has_prefix());
                    let sum = ts.iter().map(|t| seq_rows(st, bf, cols, t, None)).sum::<f64>(); let sr = go!(iff uq => k, sum.clamp(1.0, bf));
                    let p = go!(mk IndexMultiPointScan => index: idx.clone(), prefix_list: ts); consider(p, sr, k, rc);
                }
            }
            IndexKind::Functional { expr_sql } => {
                if let Some(v) = find_expr_sql_eq(cs, expr_sql, sc) {
                    let sr = [(bf * 0.05).max(1.0), 1.0][usize::from(idx.is_unique)];
                    let p = go!(mk IndexScan => index: idx.clone(), eq_prefix: vec![v], low: Unbounded, high: Unbounded); consider(p, sr, 1.0, rc);
                }
            }
            IndexKind::MultiValued { expr_sql, elem_type } => if let Some((low, high)) = match_multivalued_bounds(cs, expr_sql, elem_type) {
                    let p = go!(mk MultiValuedIndexScan => index: idx.clone(), low, high); consider(p, (bf * 0.08).max(1.0), 1.0, 4.6);
                }
            IndexKind::Inverted(o) => {
                let jc = idx.columns.first().filter(|c| sc.column_index(c.as_str()).is_some_and(|i| sc.columns[i].data_type == DataType::Json));
                let ps = jc.map(|c| extract_inverted_preds(cs, rel, c, o)).unwrap_or_default(); if !ps.is_empty() {
                    let (k, p3) = (ps.len() as f64, ps.len().min(3) as i32); let sr = (bf * 0.08f64.powi(p3)).max(1.0);
                    let p = go!(mk InvertedIndexScan => index: idx.clone(), preds: ps); consider(p, sr, k, 4.6);
                }
            }
        }
    }
    // Cross-column OR Index Merge: `WHERE a = 1 OR b = 2` where every OR branch resolves to an indexed path.
    for &c in cs {
        if matches!(c, Expr::BinaryOp { op: BinaryOperator::Or, .. }) {
            let mut brs = Vec::new();
            collect_or_branches(c, &mut brs);
            if (2..=16).contains(&brs.len()) {
                let mut paths = Vec::with_capacity(brs.len());
                let (mut tot_rows, mut tot_cost, mut all_idx) = (0.0f64, 0.0f64, true);
                for br in brs {
                    let sub = choose_access_path_cbo_inner(&LogicalScan::bind(sc, rel, Some(br)), st, approx, false, &|_| false, hints);
                    if matches!(sub.path, TableScan | IndexMerge { .. }) {
                        all_idx = false;
                        break;
                    }
                    tot_rows += sub.est_rows as f64;
                    tot_cost += sub.est_cost;
                    paths.push(sub.path);
                }
                if all_idx && (prefer || (tot_rows < bf * 0.45 && tot_cost + 1e-6 < best.est_cost)) {
                    let r = tot_rows.min(bf).round().max(1.0) as u64;
                    if tot_cost + 1e-6 < best.est_cost {
                        best = mk(IndexMerge { branches: paths }, r, tot_cost);
                    }
                }
            }
        }
    }
    if matches!(best.path, TableScan) && !prefer && !u && base <= 64 {
        let h = choose_access_path_cbo_inner(scan, None, 10_000, true, is_cov, hints).path; go!(ret !matches!(h, TableScan) => mk(h, out, bf));
    }
    let _ = matches!(best.path, TableScan).then(|| best.est_cost = bf); best
};
#[allow(clippy::too_many_arguments)]
pub fn choose_physical_join(
    has_equi: bool, can_inlj: bool, inlj_unique: bool, is_inner: bool, lr: u64, rr: u64,
    left_sorted: bool, right_sorted: bool, order_matches_join_key: bool, max_mem: u64,
) -> PhysicalJoinKind => {
    use PhysicalJoinKind::*;
    go!(ret !has_equi => NestedLoop); let ((l, r), bl) = ((lr.max(1) as f64, rr.max(1) as f64), is_inner && lr < rr);
    let fan = [(r * 0.05).clamp(1.0, 64.0), 1.0][usize::from(inlj_unique)];
    let inlj = go!(iff can_inlj && lr <= 4_096 => l * (4.0 + fan * 4.0), f64::INFINITY);
    let ((b, p, br), sum) = (if bl { (l, r, lr) } else { (r, l, rr) }, l + r); let hash = [sum * 20.0, b * 1.8 + p * 1.2][usize::from(br <= max_mem)];
    let sc = |n: f64, s: bool| f64::from(!s) * n * n.log2().max(1.0) * 0.35;
    let merge = (sc(l, left_sorted) + sc(r, right_sorted) + sum - f64::from(order_matches_join_key) * sum * 0.5).max(1.0);
    go!(ret inlj <= hash && inlj <= merge => Inlj);
    go!(iff merge < hash || (left_sorted && right_sorted) => go!(mk MergeJoin => left_sorted, right_sorted), HashJoin { build_left: bl })
};
}

/// Stage 4: Calibrated distributed join strategy selected by the Router physical planner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistJoinStrategy {
    ColocatedLocal,
    BatchKeyLookup { build_left: bool },
    BroadcastToCells { build_left: bool },
    RuntimeFilterProbe { build_left: bool },
    RouterHash,
}

/// Clean generic neutral row-count prior used ONLY when neither `TableStats` nor
/// live online row-count estimates (SST/MemTable metadata or observed scans) exist.
pub const NEUTRAL_LEAF_ROW_PRIOR: f64 = 10_000.0;

const MAX_ONLINE_ROW_CACHE_ENTRIES: usize = 4_096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OnlineRowObservation {
    rows: u64,
    exact: bool,
}

type OnlineRowKey = (TenantId, DatabaseId, TableId, u64, u64);

fn online_row_cache() -> &'static DashMap<OnlineRowKey, OnlineRowObservation> {
    static CACHE: OnceLock<DashMap<OnlineRowKey, OnlineRowObservation>> = OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

/// Record a live online row-count observation for a distributed/local table version.
/// Exact observations (e.g., unfiltered full-table scans) replace prior values;
/// non-exact observations (e.g., filtered scans) act as monotonic lower bounds.
pub fn record_online_table_rows(
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
    schema_version: u64,
    partition_epoch: u64,
    rows: u64,
    exact: bool,
) {
    let cache = online_row_cache();
    let key = (tenant_id, db_id, table_id, schema_version, partition_epoch);
    if !cache.contains_key(&key) && cache.len() >= MAX_ONLINE_ROW_CACHE_ENTRIES {
        let victims: Vec<OnlineRowKey> = cache
            .iter()
            .take(MAX_ONLINE_ROW_CACHE_ENTRIES / 4)
            .map(|e| *e.key())
            .collect();
        for vk in victims {
            cache.remove(&vk);
        }
    }
    if exact {
        cache.insert(key, OnlineRowObservation { rows, exact: true });
    } else if rows > 0 {
        cache
            .entry(key)
            .and_modify(|obs| {
                if rows > obs.rows {
                    obs.rows = rows;
                    obs.exact = false;
                }
            })
            .or_insert(OnlineRowObservation { rows, exact: false });
    }
}

/// Look up the latest online row-count estimate recorded for a table version.
pub fn lookup_online_table_rows(
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
    schema_version: u64,
    partition_epoch: u64,
) -> Option<u64> {
    online_row_cache()
        .get(&(tenant_id, db_id, table_id, schema_version, partition_epoch))
        .map(|e| e.rows)
}

/// Clear cached online row-count observations for a table (e.g., after DDL/drop or in tests).
pub fn clear_online_table_rows(tenant_id: TenantId, db_id: DatabaseId, table_id: TableId) {
    online_row_cache().retain(|k, _| (k.0, k.1, k.2) != (tenant_id, db_id, table_id));
}

/// Lightweight online table row-count estimator reading persisted `TableStats` first,
/// then live `StorageEngine::approx_table_rows` (MemTable + SST manifest entry metadata),
/// returning `None` when neither signal is available so callers fall back to `NEUTRAL_LEAF_ROW_PRIOR`.
pub fn approx_table_rows(
    engine: Option<&dyn StorageEngine>,
    tid: TenantId,
    schema: &TableSchema,
    stats: Option<&TableStats>,
) -> Option<u64> {
    if let Some(st) = stats {
        return Some(st.row_count);
    }
    engine
        .map(|e| e.approx_table_rows(tid, schema.table_id))
        .filter(|&n| n > 0)
}

/// Resolve base table cardinality from `TableStats`, online `approx_rows`, or the
/// clean schema-agnostic neutral prior `NEUTRAL_LEAF_ROW_PRIOR`.
pub fn resolve_base_table_rows(stats: Option<&TableStats>, approx_rows: Option<u64>) -> f64 {
    if let Some(st) = stats {
        return st.row_count.max(1) as f64;
    }
    if let Some(n) = approx_rows {
        return n.max(1) as f64;
    }
    NEUTRAL_LEAF_ROW_PRIOR
}

/// Estimate leaf row cardinality after pushed filters using live `TableStats` (with full
/// filter selectivity when `filter` is provided) or online `approx_rows`, falling back to
/// `NEUTRAL_LEAF_ROW_PRIOR` with standard filter attenuation.
pub fn estimate_leaf_rows_online(
    schema: &TableSchema,
    rel: Option<&str>,
    filter: Option<&Expr>,
    stats: Option<&TableStats>,
    approx_rows: Option<u64>,
    pushed_filters: usize,
) -> f64 {
    let base_rows = resolve_base_table_rows(stats, approx_rows);
    let sel = match (stats, filter) {
        (Some(st), Some(f)) => estimate_filter_selectivity(schema, Some(st), rel, f),
        _ => 0.25_f64.powi(pushed_filters.min(4) as i32),
    };
    (base_rows * sel).max(1.0)
}

/// Estimate leaf join cost (`estimated_rows * row_width`) using live stats or online
/// approximate row counts when available.
pub fn estimate_leaf_join_cost_online(
    schema: &TableSchema,
    rel: Option<&str>,
    filter: Option<&Expr>,
    stats: Option<&TableStats>,
    approx_rows: Option<u64>,
    pushed_filters: usize,
) -> f64 {
    let width = (schema.columns.len().max(1) as f64) * 16.0;
    estimate_leaf_rows_online(schema, rel, filter, stats, approx_rows, pushed_filters) * width
}

/// Lightweight fallback join cost when neither `TableStats` nor online row counts are available.
pub fn estimate_leaf_join_cost(schema: &TableSchema, pushed_filters: usize) -> f64 {
    estimate_leaf_join_cost_online(schema, None, None, None, None, pushed_filters)
}

/// Clean generic fallback cardinality prior when neither `TableStats` nor online row counts exist.
pub fn estimate_leaf_rows(schema: &TableSchema, pushed_filters: usize) -> f64 {
    estimate_leaf_rows_online(schema, None, None, None, None, pushed_filters)
}

/// Stage 4 CBO: Calibrated distributed join strategy selector balancing network bytes, Cell CPU,
/// and Router memory budget across `ColocatedLocal`, `BatchKeyLookup`, `BroadcastToCells`,
/// `RuntimeFilterProbe`, and `RouterHash`.
#[allow(clippy::too_many_arguments)]
pub fn choose_dist_join_strategy(
    colocated: bool,
    can_batch_keys_build_left: bool,
    can_batch_keys_build_right: bool,
    can_broadcast_left: bool,
    can_broadcast_right: bool,
    left_rows: u64,
    left_bytes: u64,
    right_rows: u64,
    right_bytes: u64,
    num_cells: usize,
    max_broadcast_bytes: u64,
    max_broadcast_rows: usize,
) -> DistJoinStrategy {
    if colocated {
        return DistJoinStrategy::ColocatedLocal;
    }
    let cells = num_cells.max(1) as f64;
    if can_batch_keys_build_left && left_rows <= 8_192 && left_rows < right_rows / 4 {
        return DistJoinStrategy::BatchKeyLookup { build_left: true };
    }
    if can_batch_keys_build_right && right_rows <= 8_192 && right_rows < left_rows / 4 {
        return DistJoinStrategy::BatchKeyLookup { build_left: false };
    }
    let l_bcast_ok = can_broadcast_left && left_bytes <= max_broadcast_bytes && left_rows <= max_broadcast_rows as u64;
    let r_bcast_ok = can_broadcast_right && right_bytes <= max_broadcast_bytes && right_rows <= max_broadcast_rows as u64;
    // Compare network transfer cost: broadcast sends `build_bytes * cells` once vs RouterHash pulling `probe_bytes`.
    let l_bcast_cost = if l_bcast_ok { (left_bytes as f64) * cells } else { f64::INFINITY };
    let r_bcast_cost = if r_bcast_ok { (right_bytes as f64) * cells } else { f64::INFINITY };
    let router_net_cost = (left_bytes.saturating_add(right_bytes) as f64).max(1.0);
    if l_bcast_cost < r_bcast_cost && l_bcast_cost < router_net_cost {
        return DistJoinStrategy::BroadcastToCells { build_left: true };
    }
    if r_bcast_cost <= l_bcast_cost && r_bcast_cost < router_net_cost {
        return DistJoinStrategy::BroadcastToCells { build_left: false };
    }
    if left_rows <= 65_536 && left_rows < right_rows {
        return DistJoinStrategy::RuntimeFilterProbe { build_left: true };
    }
    if right_rows <= 65_536 && right_rows <= left_rows {
        return DistJoinStrategy::RuntimeFilterProbe { build_left: false };
    }
    DistJoinStrategy::RouterHash
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
    use simpledb_storage::{PrimaryStorage, WriteOp};

    fn mk_schema(table_id: TableId, name: &str, pk: Vec<&str>, ncols: usize) -> TableSchema {
        let columns = (0..ncols)
            .map(|i| ColumnDef {
                col_id: (i + 1) as u16,
                name: pk
                    .get(i)
                    .map(|s| (*s).to_owned())
                    .unwrap_or_else(|| format!("c{i}")),
                data_type: DataType::BigInt,
                declared_type: None,
                nullable: i >= pk.len(),
                default_expr_sql: None,
                auto_increment: false,
                collation: Collation::Utf8mb4Bin,
                generated: None,
                on_update_precision: None,
                comment: None,
            })
            .collect();
        TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id,
            db_id: 1,
            name: name.into(),
            columns,
            primary_key: pk.into_iter().map(str::to_owned).collect(),
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: (ncols + 1) as u16,
            next_index_id: 1,
            blob_inline_threshold_bytes: 32,
            partition: None,
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        }
    }

    #[test]
    fn fallback_leaf_row_prior_is_schema_agnostic_no_tpch_magic_numbers() {
        let comp_pk_wide = mk_schema(9001, "fact_like", vec!["k1", "k2"], 16);
        let single_pk_wide = mk_schema(9002, "order_like", vec!["id"], 10);
        let single_pk_narrow = mk_schema(9003, "dim_like", vec!["id"], 3);

        // Without TableStats or live online counts, ALL schemas share the exact neutral prior.
        for sch in [&comp_pk_wide, &single_pk_wide, &single_pk_narrow] {
            assert_eq!(estimate_leaf_rows(sch, 0), NEUTRAL_LEAF_ROW_PRIOR);
            assert_eq!(estimate_leaf_rows(sch, 1), NEUTRAL_LEAF_ROW_PRIOR * 0.25);
            assert_eq!(estimate_leaf_rows(sch, 2), NEUTRAL_LEAF_ROW_PRIOR * 0.0625);
        }
        assert_ne!(estimate_leaf_rows(&comp_pk_wide, 0), 400_000.0);
        assert_ne!(estimate_leaf_rows(&single_pk_wide, 0), 150_000.0);
        assert_ne!(estimate_leaf_rows(&single_pk_narrow, 0), 30_000.0);
    }

    #[tokio::test]
    async fn live_storage_approx_table_rows_overrides_fallback_across_memtable_and_sst() {
        let cfg = StorageConfig {
            object_store: ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            ..StorageConfig::default()
        };
        let primary = PrimaryStorage::open(cfg).await.unwrap();
        let eng: Arc<dyn StorageEngine> = primary.clone();

        // Small composite-PK table (15 rows) vs larger narrow single-PK table (250 rows):
        // old TPC-H heuristic guessed 400_000 vs 30_000 (completely backwards!).
        let small_comp = mk_schema(9101, "small_comp", vec!["k1", "k2"], 12);
        let big_narrow = mk_schema(9102, "big_narrow", vec!["id"], 3);
        let empty_tbl = mk_schema(9103, "empty_tbl", vec!["id"], 4);

        let mut ops = Vec::new();
        for i in 0..15i64 {
            let k = simpledb_common::codec::encode_row_key(
                1,
                small_comp.table_id,
                &[Datum::Int64(i), Datum::Int64(i * 10)],
            );
            ops.push(WriteOp::Put {
                key: k,
                value: bytes::Bytes::from_static(b"v"),
            });
        }
        for i in 0..250i64 {
            let k = simpledb_common::codec::encode_row_key(
                1,
                big_narrow.table_id,
                &[Datum::Int64(i)],
            );
            ops.push(WriteOp::Put {
                key: k,
                value: bytes::Bytes::from_static(b"v"),
            });
        }
        eng.commit_batch(1, ops, Durability::Sync).await.unwrap();

        // 1. Live MemTable estimation before flush
        let small_mem = approx_table_rows(Some(eng.as_ref()), 1, &small_comp, None).unwrap();
        let big_mem = approx_table_rows(Some(eng.as_ref()), 1, &big_narrow, None).unwrap();
        assert_eq!(small_mem, 15);
        assert_eq!(big_mem, 250);
        assert!(approx_table_rows(Some(eng.as_ref()), 1, &empty_tbl, None).is_none());

        // 2. Flush to real SSTs and verify metadata-only SST estimation remains accurate
        eng.flush_memtable().await.unwrap();
        let small_sst = approx_table_rows(Some(eng.as_ref()), 1, &small_comp, None).unwrap();
        let big_sst = approx_table_rows(Some(eng.as_ref()), 1, &big_narrow, None).unwrap();
        assert!(small_sst > 0 && big_sst > 0);
        assert!(approx_table_rows(Some(eng.as_ref()), 1, &empty_tbl, None).is_none());

        // 3. Explicit stats override approx_table_rows, and online estimates rank small_comp < big_narrow.
        let small_est =
            estimate_leaf_rows_online(&small_comp, None, None, None, Some(small_mem), 0);
        let big_est = estimate_leaf_rows_online(&big_narrow, None, None, None, Some(big_mem), 0);
        assert!(small_est < big_est, "{small_est} should be < {big_est}");

        let stats = TableStats {
            db_id: 1,
            table_id: small_comp.table_id,
            row_count: 42,
            sample_rows: 42,
            updated_at_unix: 0,
            analyzed_lsn: 1,
            columns: HashMap::new(),
        };
        assert_eq!(
            approx_table_rows(Some(eng.as_ref()), 1, &small_comp, Some(&stats)),
            Some(42)
        );
        assert_eq!(
            estimate_leaf_rows_online(&empty_tbl, None, None, None, None, 0),
            NEUTRAL_LEAF_ROW_PRIOR
        );

        // 4. Online observation cache records exact & monotonic lower-bound counts.
        record_online_table_rows(1, 1, 9104, 1, 1, 50, false);
        assert_eq!(lookup_online_table_rows(1, 1, 9104, 1, 1), Some(50));
        record_online_table_rows(1, 1, 9104, 1, 1, 20, false);
        assert_eq!(lookup_online_table_rows(1, 1, 9104, 1, 1), Some(50));
        record_online_table_rows(1, 1, 9104, 1, 1, 120, false);
        assert_eq!(lookup_online_table_rows(1, 1, 9104, 1, 1), Some(120));
        record_online_table_rows(1, 1, 9104, 1, 1, 80, true);
        assert_eq!(lookup_online_table_rows(1, 1, 9104, 1, 1), Some(80));
        clear_online_table_rows(1, 1, 9104);
        assert_eq!(lookup_online_table_rows(1, 1, 9104, 1, 1), None);

        primary.graceful_shutdown().await.unwrap();
    }
}
