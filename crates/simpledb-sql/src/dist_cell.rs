//! Cell-side SQL execution, mutation staging, hash-join, and compiled point fast-paths.
use crate::dist_plan::{self as dp, CompiledPointSql, FastSetVal, PointOp};
use crate::executor::ExecutionOutput as ExecOut;
use crate::expr::*;
use crate::planner::{AccessPath, InvertedPred, RangeBound, choose_access_path_for, comparison_key};
use crate::qos::{QueryQos, approx_row_bytes};
use crate::row_io::{self as rio, cast_column, parse_single_expr, table_scope};
use bytes::{Bytes, BytesMut};
use simpledb_catalog::{IndexDef, IndexKind, TableSchema as Schema};
use simpledb_common::codec::*;
use simpledb_common::jsonb::{CanonicalJsonVal as JV, Jsonb};
use simpledb_common::{Collation as C, ColumnMeta as CM, DataType as DT, Datum as D, *};
use simpledb_storage::StorageEngine as Engine;
use simpledb_storage::{MutationKind, PercolatorMutation as PercMut, PercolatorStorage};
use sqlparser::ast::{self, Expr as E, OrderBy, Select, SelectItem, SetExpr, Statement, visit_expressions};
use std::{
    cmp::Ordering, collections::{BTreeSet, BinaryHeap, HashMap, HashSet}, ops::ControlFlow, sync::{Arc, atomic::AtomicU64}, time::{Duration, Instant},
};
pub mod join;
macro_rules! go {
    (bail $c:expr => $e:expr) => { if $c { return Err($e); } }; (ret let $p:pat = $e:expr => $v:expr) => { if let $p = $e { return $v; } };
    (ret $c:expr => $v:expr) => { if $c { return $v; } }; (cont $c:expr) => { if $c { continue; } };
    (do let $p:pat = $e:expr => $s:expr) => { if let $p = $e { $s; } }; (do $c:expr => $s:expr) => { if $c { $s; } };
    (for $p:pat in $it:expr => $s:expr) => { for $p in $it { $s; } }; (some $e:expr => $d:expr) => { match $e { Some(v) => v, None => $d } };
    (iff $c:expr => $t:expr, $f:expr) => { if $c { $t } else { $f } };
}
macro_rules! items { ($($i:item)*) => { $($i)* }; }
items! {
type Ov = HashMap<Bytes, Option<Bytes>>;
type Muts = Vec<PercMut>;
pub(crate) const MAX_DIST_CELL_MEM: u64 = 64 << 20;
pub(crate) const MAX_DIST_CELL_ROWS: usize = 1_000_000;
pub(crate) const MAX_DIST_DISTINCT: usize = 500_000;
const DIST_CELL_TIMEOUT: Duration = Duration::from_secs(60);
pub struct CellBudget { qos: Option<QueryQos>, mem: u64, max_mem: u64, rows: usize, deadline: Instant }
impl Default for CellBudget { fn default() -> Self { Self::new() } }
impl CellBudget {
    pub fn new() -> Self { Self { qos: None, mem: 0, max_mem: MAX_DIST_CELL_MEM, rows: 0, deadline: Instant::now() + DIST_CELL_TIMEOUT } }
    /// Phase 2.6: Tenant-aware budget backed by `TenantMemRegistry` (`QueryQos`) & `TenantQuota`.
    pub fn for_tenant(tenant: &TenantContext, tmem: Arc<AtomicU64>) -> Self {
        Self::for_tenant_with_global(tenant, tmem, None)
    }
    pub fn for_tenant_with_global(tenant: &TenantContext, tmem: Arc<AtomicU64>, global: Option<Arc<simpledb_common::GlobalMemoryBudget>>) -> Self {
        let timeout = Duration::from_millis(tenant.quota.max_query_timeout_ms.max(1_000)); let qos = QueryQos::new_with_global(tenant, timeout, tmem, global);
        Self::from_qos(&qos)
    }
    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = self.deadline.min(deadline);
        self
    }
    /// Releases the charges owned by this partition after its rows have been consumed.
    pub fn release_partition(self) {
        if let Some(qos) = self.qos { qos.release_mem(self.mem); }
    }
    pub fn from_qos(qos: &QueryQos) -> Self {
        Self { qos: Some(qos.clone()), mem: 0, max_mem: u64::MAX, rows: 0, deadline: qos.deadline }
    }
    /// Fork a worker-scoped budget sharing the parent's `QueryQos` and deadline.
    pub fn fork_worker(&self, workers: usize) -> Self {
        Self {
            qos: self.qos.clone(),
            mem: 0,
            max_mem: if self.qos.is_some() { u64::MAX } else { (self.max_mem / (workers.max(1) as u64)).max(4 << 20) },
            rows: 0,
            deadline: self.deadline,
        }
    }
    #[inline]
    pub fn profile(&self) -> Option<&Arc<crate::qos::QueryProfileCounters>> {
        self.qos.as_ref().map(|q| q.profile())
    }
    #[inline]
    pub(crate) fn deadline(&self) -> Instant { self.deadline }
    #[inline]
    pub(crate) fn check_deadline(&self) -> DbResult<()> {
        go!(bail Instant::now() >= self.deadline => DbError::QueryLimitExceeded("distributed cell execution timeout exceeded".into())); Ok(())
    }
    #[inline]
    pub(crate) fn tick(&self, i: usize) -> DbResult<()> { if i & 255 == 0 { self.check_deadline()?; } Ok(()) }
    pub(crate) fn remaining_bytes(&self) -> u64 {
        self.qos.as_ref().map_or_else(|| self.max_mem.saturating_sub(self.mem), QueryQos::remaining_budget_bytes)
    }
    #[inline]
    pub(crate) fn charge_mem(&mut self, bytes: u64) -> DbResult<()> {
        self.charge_mem_with_limit_reason(bytes, None)
    }
    #[inline]
    fn charge_mem_with_limit_reason(&mut self, bytes: u64, reason: Option<&'static str>) -> DbResult<()> {
        let next = self.mem.saturating_add(bytes);
        if let Some(ref qos) = self.qos {
            qos.alloc_with_limit_reason(bytes, reason)?;
        } else if next > self.max_mem {
            return Err(DbError::QueryLimitExceeded(reason.map_or_else(
                || format!("distributed cell memory limit exceeded ({next} > {} bytes)", self.max_mem), str::to_owned,
            )));
        }
        self.mem = next;
        Ok(())
    }
    #[inline]
    pub(crate) fn release_mem(&mut self, bytes: u64) {
        if let Some(ref qos) = self.qos {
            qos.release_mem(bytes);
            self.mem = self.mem.saturating_sub(bytes);
        } else {
            self.mem = self.mem.saturating_sub(bytes);
        }
    }
    #[inline]
    pub(crate) fn charge_row(&mut self, row: &[D]) -> DbResult<()> {
        self.charge_row_with_limit_reason(row, None)
    }
    #[inline]
    pub(crate) fn charge_row_with_limit_reason(&mut self, row: &[D], reason: Option<&'static str>) -> DbResult<()> {
        self.rows += 1; if self.rows & 255 == 0 { self.check_deadline()?; }
        go!(bail self.rows > MAX_DIST_CELL_ROWS => DbError::QueryLimitExceeded(reason.map_or_else(
            || format!("distributed cell row limit exceeded ({MAX_DIST_CELL_ROWS})"), str::to_owned
        )));
        self.charge_mem_with_limit_reason(approx_row_bytes(row), reason)
    }
}
struct LayeredOv<'a>(&'a Ov, Ov);
impl<'a> LayeredOv<'a> {
    fn new(base: &'a Ov) -> Self { Self(base, Ov::new()) }
    fn get(&self, k: &Bytes) -> Option<&Option<Bytes>> { self.1.get(k).or_else(|| self.0.get(k)) }
    fn stage(&mut self, logical_key: Bytes, val: Option<Bytes>) -> PercMut {
        self.1.insert(logical_key.clone(), val.clone()); PercMut { logical_key, kind: val.map_or(MutationKind::Delete, MutationKind::Put) }
    }
    fn into_delta(self) -> Ov { self.1 }
}
type ProjTbl<'a> = (&'a str, &'a [CM], &'a [usize]);
type KeyRows = Vec<(Bytes, Row)>;
type ScanOpt = (Option<usize>, Option<Vec<Bytes>>);
type SelParts = (Box<Select>, Option<OrderBy>, (Option<usize>, usize));
fn sem(m: impl Into<String>) -> DbError { DbError::SemanticError(m.into()) }
fn unsup(m: impl Into<String>) -> DbError { DbError::Unsupported(m.into()) }
fn nn(m: String) -> DbError { DbError::NotNullViolation(m) }
fn meta(name: String, dt: impl Into<String>) -> CM { CM { name, data_type: dt.into() } }
fn rows_out(cols: Vec<CM>, rows: Vec<Row>, lsn: Lsn) -> ExecOut { let mut o = ExecOut::empty_ok(lsn); (o.columns, o.rows) = (cols, rows); o }
fn stage_ov(ov: &mut Ov, logical_key: Bytes, val: Option<Bytes>) -> PercMut {
    ov.insert(logical_key.clone(), val.clone()); PercMut { logical_key, kind: val.map_or(MutationKind::Delete, MutationKind::Put) }
}
fn tf_alias(tf: &ast::TableFactor) -> Option<String> {
    match tf { ast::TableFactor::Table { alias: Some(a), .. } => Some(ident_name(&a.name)), _ => None }
}
fn pk_lk(s: &Schema, row: &[D]) -> Bytes { encode_mvcc_row_logical_key(&rio::encode_table_pk_suffix(s, row)) }
fn col_metas(s: &Schema, vis: bool) -> (Vec<CM>, Vec<usize>) {
    let it = go!(iff vis => s.visible_columns(), s.columns.iter().enumerate().collect());
    let cs = it.iter().map(|(_, c)| meta(c.name.clone(), c.data_type.to_string())).collect(); (cs, it.iter().map(|(i, _)| *i).collect())
}
fn parse_bound_stmt(sql: &str, ps: &[D]) -> DbResult<Statement> {
    let mut st = (*dp::get_or_cache_stmt(sql, true)?.0).clone(); go!(do !ps.is_empty() => bind_params(&mut st, ps, &mut 0)?); Ok(st)
}
fn parse_select(sql: &str, ps: &[D]) -> DbResult<SelParts> {
    let Statement::Query(q) = parse_bound_stmt(sql, ps)? else { return Err(sem("expected SELECT")) };
    let lim = dp::extract_limit_offset(&q)?; match *q.body { SetExpr::Select(s) => Ok((s, q.order_by, lim)), _ => Err(unsup("non-SELECT body")) }
}
pub(crate) fn cmp_keys(a: &[D], b: &[D], ord: &[(usize, bool, Option<bool>)], cs: &[C]) -> Ordering {
    for &(ci, desc, nf) in ord {
        let (x, y) = (a.get(ci).unwrap_or(&D::Null), b.get(ci).unwrap_or(&D::Null)); let (xn, yn) = (x.is_null(), y.is_null());
        let o = if xn || yn { go!(iff nf.unwrap_or(!desc) => yn.cmp(&xn), xn.cmp(&yn)) }
            else { let c = cmp_datum_sort(x, y, cs.get(ci).copied().unwrap_or(C::Utf8mb4Bin)); go!(iff desc => c.reverse(), c) };
        go!(ret o != Ordering::Equal => o);
    }
    Ordering::Equal
}
pub fn sort_and_slice_by_indices(rows: &mut Vec<Row>, order_by: &[(usize, bool)], offset: usize,
    limit: Option<usize>) { sort_and_slice_collated(rows, order_by, offset, limit, &[]) }
pub fn sort_and_slice_collated(rows: &mut Vec<Row>, order_by: &[(usize, bool)], offset: usize, limit: Option<usize>, collations: &[C]) {
    let o: Vec<_> = order_by.iter().map(|&(i, d)| (i, d, None)).collect(); sort_and_slice_collated_nf(rows, &o, offset, limit, collations);
}
pub fn sort_and_slice_collated_nf(rows: &mut Vec<Row>, ord: &[(usize, bool, Option<bool>)], offset: usize, limit: Option<usize>, colls: &[C]) {
    if !ord.is_empty() {
        if let Some(lim) = limit {
            let keep = offset.saturating_add(lim);
            if keep > 0 && keep.saturating_mul(4) < rows.len() {
                rows.select_nth_unstable_by(keep - 1, |a, b| cmp_keys(a, b, ord, colls));
                rows.truncate(keep);
            }
        }
        rows.sort_by(|a, b| cmp_keys(a, b, ord, colls));
    }
    rows.drain(..offset.min(rows.len()));
    rows.truncate(limit.unwrap_or(usize::MAX));
}
pub fn decode_row_inline(schema: &Schema, raw: &Bytes) -> DbResult<Row> { decode_row_inline_pruned(schema, raw, None) }
/// Phase 2.6: Decode a partitioned MVCC row with optional column-pruning mask `needed`,
/// skipping deserialization of unreferenced wide columns (TEXT/BLOB/JSONB).
pub fn decode_row_inline_pruned(schema: &Schema, raw: &Bytes, needed: Option<&[bool]>) -> DbResult<Row> {
    let has_v = schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored)); let eff = (!has_v).then_some(needed).flatten();
    let mut r = decode_row_datums(raw, schema.columns.len(), eff)?.0; r.truncate(schema.columns.len());
    go!(do has_v => rio::populate_generated_columns(schema, &mut r)?); Ok(r)
}
fn select_needed_mask(schema: &Schema, sel: &Select, order_by: Option<&OrderBy>, alias: Option<&str>) -> Option<Vec<bool>> {
    if schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored)) { return None; }
    let rel = alias.unwrap_or(&schema.name);
    let mut wildcard = sel.projection.iter().any(|it| matches!(it, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)));
    if wildcard { return None; }
    let mut mask = vec![false; schema.columns.len()];
    let mut mark_name = |name: &str| { if let Some(ci) = schema.column_index(name) { mask[ci] = true; } }; let mut visit_e = |e: &E| {
        match e {
            E::Identifier(id) => mark_name(&id.value), E::CompoundIdentifier(ids) => {
                if let [.., tbl, col] = ids.as_slice() && tbl.value.eq_ignore_ascii_case(rel) {
                    mark_name(&col.value);
                } else if let Some(col) = ids.last() { mark_name(&col.value); }
            }
            E::Wildcard(_) | E::QualifiedWildcard(_, _) => wildcard = true, _ => {}
        }
        ControlFlow::<()>::Continue(())
    }; let _ = visit_expressions(sel, &mut visit_e); if let Some(ob) = order_by { let _ = visit_expressions(ob, &mut visit_e); }
    (!wildcard && mask.iter().any(|&b| !b)).then_some(mask)
}
fn encode_mvcc_inv_path_prefix(idx_id: u32, norm_path: &str) -> Bytes {
    let mut buf = BytesMut::with_capacity(norm_path.len() + 16); encode_bytes_ascending(norm_path.as_bytes(), &mut buf);
    encode_mvcc_index_logical_key(idx_id, &buf)
}
fn encode_mvcc_inv_key(idx_id: u32, norm_path: &str, val: &JV, pk_suffix: &[u8]) -> Bytes {
    let mut buf = BytesMut::with_capacity(norm_path.len() + pk_suffix.len() + 24); encode_bytes_ascending(norm_path.as_bytes(), &mut buf);
    encode_canonical_json_val(val, &mut buf); buf.extend_from_slice(pk_suffix); encode_mvcc_index_logical_key(idx_id, &buf)
}
fn mvcc_range_bounds<T>(base: &[u8], lo: &RangeBound<T>, hi: &RangeBound<T>, enc: impl Fn(&mut BytesMut, &T)) -> DbResult<(Bytes, Bytes)> {
    let base_end = prefix_end(base).ok_or_else(|| DbError::Corruption("unbounded MVCC range prefix".into()))?;
    let mk = |v: &T| { let mut b = BytesMut::from(base); enc(&mut b, v); b.freeze() }; let start = match lo {
        RangeBound::Unbounded => Bytes::copy_from_slice(base), RangeBound::Included(v) => mk(v),
        RangeBound::Excluded(v) => { let k = mk(v); prefix_end(&k).unwrap_or_else(|| base_end.clone()) }
    }; let end = match hi {
        RangeBound::Unbounded => base_end, RangeBound::Included(v) => { let k = mk(v); prefix_end(&k).unwrap_or(base_end) }
        RangeBound::Excluded(v) => mk(v),
    }; Ok((start, end))
}
fn extract_btree_non_unique_pk(idx: &IndexDef, logical_idx_key: &[u8]) -> DbResult<Bytes> {
    go!(bail logical_idx_key.len() < 5 => DbError::Corruption("truncated btree index key".into())); let mut rem = &logical_idx_key[5..];
    for _ in 0..idx.columns.len() { let (_, next) = decode_datum_memcomparable(rem)?; rem = next; }
    Ok(encode_mvcc_row_logical_key(rem))
}
fn can_cover_btree_non_unique(schema: &Schema, idx: &IndexDef, needed: Option<&[bool]>) -> bool {
    if idx.is_unique || idx.is_global || idx.kind != IndexKind::BTree { return false; }
    let Some(mask) = needed else { return false }; let pk_cis = schema.pk_col_indices(); for (ci, &req) in mask.iter().enumerate() {
        if !req { continue; }
        let col = &schema.columns[ci]; let in_idx = idx.columns.iter().any(|n| n.eq_ignore_ascii_case(&col.name));
        let in_pk = pk_cis.contains(&ci); if (!in_idx && !in_pk)
            || col.collation.normalizes_keys() || matches!(col.data_type, DT::Enum(_) | DT::Decimal { .. } | DT::Json)
        { return false; }
    }
    true
}
fn decode_covering_btree_row(schema: &Schema, idx: &IndexDef, logical_idx_key: &[u8]) -> DbResult<(Bytes, Row)> {
    go!(bail logical_idx_key.len() < 5 => DbError::Corruption("truncated btree index key".into())); let mut row = vec![D::Null; schema.columns.len()];
    let mut rem = &logical_idx_key[5..]; for cn in &idx.columns {
        let (d, next) = decode_datum_memcomparable(rem)?; if let Some(ci) = schema.column_index(cn) { row[ci] = d; }
        rem = next;
    }
    let pk_lk = encode_mvcc_row_logical_key(rem); let mut pk_rem = rem;
    for pk_ci in schema.pk_col_indices() { let (d, next) = decode_datum_memcomparable(pk_rem)?; row[pk_ci] = d; pk_rem = next; }
    Ok((pk_lk, row))
}
pub fn encode_row_inline(row: &[D]) -> Bytes { simpledb_common::codec::encode_row_inline_datums(row) }
struct CheckedRowValidator<'a> {
    schema: &'a Schema,
    scope: Option<RowScope>,
    checks: Vec<(String, Arc<E>)>,
}
impl<'a> CheckedRowValidator<'a> {
    fn compile(s: &'a Schema) -> DbResult<Self> {
        if s.check_constraints.is_empty() {
            return Ok(Self { schema: s, scope: None, checks: Vec::new() });
        }
        let scope = Some(table_scope(s, None));
        let checks = s.check_constraints.iter().map(|ck| Ok((ck.name.clone(), parse_single_expr(&ck.expr_sql)?))).collect::<DbResult<_>>()?;
        Ok(Self { schema: s, scope, checks })
    }
    fn validate(&self, row: &Row) -> DbResult<()> {
        go!(for (i, c) in self.schema.columns.iter().enumerate() => go!(bail !c.nullable && row.get(i).is_none_or(D::is_null) => nn(c.name.clone())));
        if let Some(ref sc) = self.scope {
            for (name, expr) in &self.checks {
                let v = eval_expr(expr, row, sc)?;
                go!(bail !v.is_null() && v.as_bool() == Some(false) => DbError::CheckConstraintViolation(name.clone()));
            }
        }
        Ok(())
    }
}
pub fn logical_bounds(tid: TenantId, table: u32, pfx: &[u8]) -> DbResult<(Bytes, Bytes)> {
    let end = prefix_end(pfx).ok_or_else(|| DbError::Corruption("unbounded index prefix".into()))?;
    let w = |p: &[u8]| encode_mvcc_write_key_prefix(tid, table, p); Ok((w(pfx), w(&end)))
}
struct CellCtx<'a>(PercolatorStorage, &'a Schema, TenantId, u64);
impl<'a> CellCtx<'a> {
    fn new(e: &Arc<dyn Engine>, s: &'a Schema, t: TenantId, ts: u64) -> Self { Self(PercolatorStorage::new(e.clone()), s, t, ts) }
    async fn get(&self, ov: &Ov, lk: &Bytes) -> DbResult<Option<Bytes>> {
        go!(ret let Some(o) = ov.get(lk) => Ok(o.clone())); self.0.mvcc_get(self.2, self.1.table_id, lk, self.3).await
    }
    async fn get_layered(&self, ov: &LayeredOv<'_>, lk: &Bytes) -> DbResult<Option<Bytes>> {
        go!(ret let Some(o) = ov.get(lk) => Ok(o.clone())); self.0.mvcc_get(self.2, self.1.table_id, lk, self.3).await
    }
    async fn visit_rows<F>(&self, f: F) -> DbResult<()> where F: FnMut(&[u8], &Bytes) -> DbResult<bool> + Send {
        let sk = encode_mvcc_write_subtag_prefix(self.2, self.1.table_id, MVCC_SUBTAG_ROW);
        let ek = prefix_end(&sk).ok_or_else(|| DbError::Internal("prefix overflow".into()))?;
        self.0.mvcc_visit_puts(self.2, self.1.table_id, &sk, &ek, self.3, f).await
    }
    fn fast_pk(&self, sql: &str, ps: &[D]) -> Option<(Arc<CompiledPointSql>, usize, Bytes)> {
        let (_, Some(f)) = (!ps.is_empty()).then(|| dp::get_or_cache_stmt(sql, true).ok())?? else { return None };
        let pci = self.1.column_index(&f.col)?; let pv = (self.1.pk_col_indices().as_slice() == [pci]).then(|| ps.get(f.param_idx))??;
        let col = &self.1.columns[pci];
        // Bytes vs String/Enum compares by raw bytes (ignoring normalizing collations, and
        // never equal to Enum); fall back to full predicate evaluation to avoid false hits/corruption.
        if matches!(pv, D::Bytes(_)) && (col.collation.normalizes_keys() || matches!(col.data_type, simpledb_common::DataType::Enum(_)))
        { return None; }
        let k = comparison_key(col, pv)?; Some((f, pci, encode_mvcc_row_logical_key(&encode_pk_suffix(&[k]))))
    }
    async fn idx_muts(&self, ov: &mut LayeredOv<'_>, pair: [Option<&Row>; 2], out: &mut Muts) -> DbResult<()> {
        let enc = |idx: &IndexDef, r: &Row| -> DbResult<(Bytes, bool, Bytes)> {
            let (mut buf, mut uniq) = (BytesMut::with_capacity(24), idx.is_unique); for c in &idx.columns {
                let ci = self.1.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
                let v = normalize_datum_for_collation(r.get(ci).unwrap_or(&D::Null), self.1.columns[ci].collation); uniq &= !v.is_null();
                encode_datum_memcomparable(&v, &mut buf);
            }
            let owner = pk_lk(self.1, r); buf.extend_from_slice(go!(iff uniq => &[], &owner[1..]));
            Ok((encode_mvcc_index_logical_key(idx.index_id, &buf), uniq, owner))
        }; let mut pend = Vec::new(); for idx in self.1.indexes.iter().filter(|i| !i.is_global) {
            match &idx.kind {
                IndexKind::BTree => {
                    let (old, new) = (pair[0].map(|r| enc(idx, r)).transpose()?, pair[1].map(|r| enc(idx, r)).transpose()?); go!(cont old == new);
                    pend.extend(old.map(|(k, _, _)| (k, None))); if let Some((k, uniq, owner)) = new {
                        go!(bail uniq && self.get_layered(ov, &k).await?.is_some() => DbError::DuplicateKey(idx.name.clone()));
                        pend.push((k, Some(go!(iff uniq => owner, Bytes::new()))));
                    }
                }
                IndexKind::Inverted(opts) => {
                    let ci = go!(some idx.columns.first().and_then(|n| self.1.column_index(n)) => continue);
                    let owner = pair[1].or(pair[0]).map(|r| pk_lk(self.1, r)); let Some(owner) = owner else { continue }; let pk_sfx = &owner[1..];
                    fn jr(r: Option<&Row>, ci: usize) -> Option<&Jsonb> { match r?.get(ci)? { D::Jsonb(j) => Some(j), _ => None } }
                    let (md, ex) = (opts.max_depth, &opts.exclude_paths);
                    let ext = |j: &Jsonb| j.extract_leaves(md, ex).into_iter().collect::<Vec<_>>();
                    let (rem, add) = match (jr(pair[0], ci), jr(pair[1], ci)) {
                        (Some(a), Some(b)) if a.as_bytes() == b.as_bytes() => continue, (Some(a), Some(b)) => Jsonb::diff_leaves(a, b, md, ex),
                        (Some(a), None) => (ext(a), Vec::new()), (None, Some(b)) => (Vec::new(), ext(b)), (None, None) => continue,
                    }; for (p, v) in rem { pend.push((encode_mvcc_inv_key(idx.index_id, &p, &v, pk_sfx), None)); }
                    for (p, v) in add { pend.push((encode_mvcc_inv_key(idx.index_id, &p, &v, pk_sfx), Some(Bytes::new()))); }
                }
                _ => {}
            }
        }
        out.extend(pend.into_iter().map(|(k, v)| ov.stage(k, v))); Ok(())
    }
    /// Check if an ascending non-global BTree `IndexScan` physically satisfies `ORDER BY` so we can
    /// stream candidates in batches, batch-lookup base rows, and stop after `limit + offset` rows.
    fn index_satisfies_order(&self, idx: &IndexDef, eq_len: usize, order_by: Option<&OrderBy>, rel: &str) -> bool {
        let Some(ast::OrderByKind::Expressions(oes)) = order_by.map(|o| &o.kind) else { return false };
        if oes.is_empty() || idx.is_global || idx.kind != IndexKind::BTree { return false; }
        let mut idx_cols: Vec<usize> = Vec::with_capacity(idx.columns.len() + self.1.primary_key.len());
        for cn in &idx.columns {
            let Some(ci) = self.1.column_index(cn) else { return false };
            idx_cols.push(ci);
        }
        if !idx.is_unique {
            for pci in self.1.pk_col_indices() {
                if !idx_cols.contains(&pci) { idx_cols.push(pci); }
            }
        }
        let pinned = &idx_cols[..eq_len.min(idx_cols.len())];
        let mut cursor = eq_len.min(idx_cols.len());
        for o in oes {
            if matches!(o.options.sort, Some(ast::OrderBySort::Desc)) { return false; }
            if o.options.nulls_first == Some(false) { return false; }
            let col_name = match &o.expr {
                E::Identifier(id) => id.value.as_str(),
                E::CompoundIdentifier(ids) if ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(rel) => ids[1].value.as_str(),
                _ => return false,
            };
            let Some(ci) = self.1.column_index(col_name) else { return false };
            let col = &self.1.columns[ci];
            let mem_order_ok = matches!(col.data_type, DT::TinyInt | DT::SmallInt | DT::Int | DT::BigInt | DT::UnsignedBigInt | DT::Boolean | DT::Date | DT::DateTime | DT::Timestamp | DT::TimestampFsp(_))
                || (matches!(col.data_type, DT::Varchar(_) | DT::Text) && col.collation == C::Utf8mb4Bin);
            if !mem_order_ok { return false; }
            if pinned.contains(&ci) { continue; }
            if idx_cols.get(cursor) != Some(&ci) { return false; }
            cursor += 1;
        }
        true
    }
    #[allow(clippy::too_many_arguments)]
    async fn collect(&self, s: Option<&E>, c: &RowScope, o: &Ov, p: ScanOpt, order_by: Option<&OrderBy>, order_cap: Option<usize>, needed: Option<&[bool]>, need_keys: bool, b: &mut CellBudget) -> DbResult<(KeyRows, bool)> {
        let cp = s.and_then(|e| CompiledPred::try_compile(e, c));
        let hit = |r: &Row| match (&cp, s) { (Some(p), _) => p.eval(r), (None, Some(w)) => eval_predicate(w, r, c), _ => Ok(true) };
        let rel = c.bindings.first().and_then(|b| b.table_alias.as_deref()); let ap = p.1.is_none().then(|| choose_access_path_for(self.1, rel, s));
        // Phase 2.6: PkRangeScan executes bounded O(log N + K) MVCC range scan (with overlay support).
        if let Some(AccessPath::PkRangeScan { eq_prefix, low, high }) = &ap {
            let base = encode_mvcc_row_logical_key(&encode_pk_suffix(eq_prefix));
            let (lo_lk, hi_lk) = mvcc_range_bounds(&base, low, high, |buf, d| encode_datum_memcomparable(d, buf))?;
            if lo_lk >= hi_lk { return Ok((Vec::new(), false)); }
            let wk_lo = encode_mvcc_write_key_prefix(self.2, self.1.table_id, &lo_lk);
            let wk_hi = encode_mvcc_write_key_prefix(self.2, self.1.table_id, &hi_lk);
            let (mut out, mut seen, mut scanned) = (Vec::new(), HashSet::new(), 0usize);
            self.0.mvcc_visit_puts(self.2, self.1.table_id, &wk_lo, &wk_hi, self.3, |lk, raw| {
                scanned += 1; b.tick(scanned)?;
                let (lkb, eff) = if !o.is_empty() {
                    let k = Bytes::copy_from_slice(lk);
                    if let Some(ov) = o.get(&k) { seen.insert(k.clone()); (k, go!(some ov => return Ok(true))) } else { (k, raw) }
                } else { (if need_keys { Bytes::copy_from_slice(lk) } else { Bytes::new() }, raw) };
                let r = decode_row_inline_pruned(self.1, eff, needed)?; if hit(&r)? { b.charge_row(&r)?; out.push((lkb, r)); }
                Ok(!(o.is_empty() && p.0.is_some_and(|lim| out.len() >= lim)))
            }).await?; for (i, (k, v)) in o.iter().enumerate() {
                b.tick(i)?; if !seen.contains(k) && k.as_ref() >= lo_lk.as_ref() && k.as_ref() < hi_lk.as_ref() && let Some(raw) = v {
                    let r = decode_row_inline_pruned(self.1, raw, needed)?; if hit(&r)? { b.charge_row(&r)?; out.push((k.clone(), r)); }
                }
            }
            return Ok((out, false));
        }
        // Phase 2.6: Covering non-unique BTree index scan avoids base-row point lookups altogether.
        if let Some(AccessPath::IndexScan { index: i, eq_prefix: eq, low, high }) = &ap && o.is_empty()
            && can_cover_btree_non_unique(self.1, i, needed)
        {
            let eff_lim = p.0.or_else(|| order_cap.filter(|_| self.index_satisfies_order(i, eq.len(), order_by, rel.unwrap_or(&self.1.name))));
            let base = encode_mvcc_index_logical_key(i.index_id, &encode_pk_suffix(eq));
            let (lo_lk, hi_lk) = mvcc_range_bounds(&base, low, high, |buf, d| encode_datum_memcomparable(d, buf))?;
            if lo_lk >= hi_lk { return Ok((Vec::new(), false)); }
            let wk_lo = encode_mvcc_write_key_prefix(self.2, self.1.table_id, &lo_lk);
            let wk_hi = encode_mvcc_write_key_prefix(self.2, self.1.table_id, &hi_lk); let (mut out, mut scanned) = (Vec::new(), 0usize);
            self.0.mvcc_visit_puts(self.2, self.1.table_id, &wk_lo, &wk_hi, self.3, |k, _| {
                scanned += 1; b.tick(scanned)?;
                let (lkb, r) = decode_covering_btree_row(self.1, i, k)?; if hit(&r)? { b.charge_row(&r)?; out.push((lkb, r)); }
                Ok(!eff_lim.is_some_and(|lim| out.len() >= lim))
            }).await?; return Ok((out, false));
        }
        // Ordered non-covering BTree index early-stop + batched base-row lookup:
        // stream index candidates in bounded batches, batch-fetch rows, and stop once `k` valid rows are found.
        if let Some(AccessPath::IndexScan { index: i, eq_prefix: eq, low, high }) = &ap && o.is_empty()
            && !i.is_global && i.kind == IndexKind::BTree
            && let Some(lim) = p.0.or_else(|| order_cap.filter(|_| self.index_satisfies_order(i, eq.len(), order_by, rel.unwrap_or(&self.1.name))))
        {
            let base = encode_mvcc_index_logical_key(i.index_id, &encode_pk_suffix(eq));
            let (lo_lk, hi_lk) = mvcc_range_bounds(&base, low, high, |buf, d| encode_datum_memcomparable(d, buf))?;
            if lo_lk >= hi_lk { return Ok((Vec::new(), false)); }
            let mut wk_lo = encode_mvcc_write_key_prefix(self.2, self.1.table_id, &lo_lk);
            let wk_hi = encode_mvcc_write_key_prefix(self.2, self.1.table_id, &hi_lk);
            let batch_sz = lim.saturating_mul(2).clamp(32, 256);
            let (mut out, mut total_idx) = (Vec::with_capacity(lim.min(256)), 0usize);
            while out.len() < lim && wk_lo < wk_hi {
                let (mut batch_ks, mut last_idx_k, mut hit_batch_cap) = (Vec::with_capacity(batch_sz), Vec::new(), false);
                self.0.mvcc_visit_puts(self.2, self.1.table_id, &wk_lo, &wk_hi, self.3, |k, v| {
                    total_idx += 1; b.tick(total_idx)?;
                    go!(bail total_idx > MAX_DIST_CELL_ROWS => DbError::QueryLimitExceeded(
                        format!("distributed cell row limit exceeded ({MAX_DIST_CELL_ROWS})")
                    ));
                    if i.is_unique && !v.is_empty() { batch_ks.push(v.clone()); } else { batch_ks.push(extract_btree_non_unique_pk(i, k)?); }
                    last_idx_k.clear(); last_idx_k.extend_from_slice(k);
                    if batch_ks.len() >= batch_sz { hit_batch_cap = true; return Ok(false); }
                    Ok(true)
                }).await?;
                if batch_ks.is_empty() { break; }
                let fetched = self.0.mvcc_multi_get(self.2, self.1.table_id, &batch_ks, self.3).await?;
                for (lk, raw_opt) in batch_ks.into_iter().zip(fetched) {
                    if let Some(raw) = raw_opt {
                        let r = decode_row_inline_pruned(self.1, &raw, needed)?;
                        if hit(&r)? {
                            b.charge_row(&r)?;
                            out.push((lk, r));
                            if out.len() >= lim { break; }
                        }
                    }
                }
                if !hit_batch_cap || out.len() >= lim { break; }
                let Some(next_wk) = prefix_end(&encode_mvcc_write_key_prefix(self.2, self.1.table_id, &last_idx_k)) else { break };
                wk_lo = next_wk;
            }
            return Ok((out, false));
        }
        let mut used_point_get = false;
        let cands = if p.1.is_some() { p.1 } else {
            match ap.unwrap_or(AccessPath::TableScan) {
                AccessPath::PkPointGet { pk_vals: v } => {
                    used_point_get = true;
                    Some(vec![encode_mvcc_row_logical_key(&encode_pk_suffix(&v))])
                }
                AccessPath::PkMultiPointGet { pk_vals_list } => {
                    let mut ks = Vec::with_capacity(pk_vals_list.len());
                    for v in pk_vals_list { ks.push(encode_mvcc_row_logical_key(&encode_pk_suffix(&v))); }
                    Some(ks)
                }
                AccessPath::IndexScan { index: i, eq_prefix: eq, low, high }
                    if !i.is_global && i.kind == IndexKind::BTree && o.is_empty() => {
                    let full_eq = !eq.is_empty() && eq.len() == i.columns.len()
                        && matches!(low, RangeBound::Unbounded) && matches!(high, RangeBound::Unbounded) && !eq.iter().any(D::is_null);
                    let base = encode_mvcc_index_logical_key(i.index_id, &encode_pk_suffix(&eq));
                    if full_eq && i.is_unique {
                        used_point_get = true;
                        Some(self.get(o, &base).await?.into_iter().collect())
                    } else {
                        let (lo_lk, hi_lk) = mvcc_range_bounds(&base, &low, &high, |buf, d| encode_datum_memcomparable(d, buf))?;
                        if lo_lk >= hi_lk { Some(Vec::new()) } else {
                            let wk_lo = encode_mvcc_write_key_prefix(self.2, self.1.table_id, &lo_lk);
                            let wk_hi = encode_mvcc_write_key_prefix(self.2, self.1.table_id, &hi_lk); let mut ks = Vec::new();
                            self.0.mvcc_visit_puts(self.2, self.1.table_id, &wk_lo, &wk_hi, self.3, |k, v| {
                                b.tick(ks.len())?; go!(bail ks.len() >= MAX_DIST_CELL_ROWS => DbError::QueryLimitExceeded(
                                    format!("distributed cell row limit exceeded ({MAX_DIST_CELL_ROWS})")
                                )); b.charge_mem(k.len() as u64 + 32)?;
                                if i.is_unique && !v.is_empty() { ks.push(v.clone()); } else { ks.push(extract_btree_non_unique_pk(&i, k)?); }
                                Ok(true)
                            }).await?; Some(ks)
                        }
                    }
                }
                AccessPath::IndexMultiPointScan { index: i, prefix_list }
                    if !i.is_global && i.kind == IndexKind::BTree && o.is_empty() => {
                    let mut seen_ks = BTreeSet::new(); for eq in prefix_list {
                        let base = encode_mvcc_index_logical_key(i.index_id, &encode_pk_suffix(&eq));
                        if i.is_unique && eq.len() == i.columns.len() && !eq.iter().any(D::is_null) {
                            used_point_get = true;
                            if let Some(owner) = self.get(o, &base).await? { seen_ks.insert(owner); }
                        } else {
                            let (lo, hi) = logical_bounds(self.2, self.1.table_id, &base)?;
                            self.0.mvcc_visit_puts(self.2, self.1.table_id, &lo, &hi, self.3, |k, v| {
                                b.tick(seen_ks.len())?; go!(bail seen_ks.len() >= MAX_DIST_CELL_ROWS => DbError::QueryLimitExceeded(
                                    format!("distributed cell row limit exceeded ({MAX_DIST_CELL_ROWS})")
                                )); b.charge_mem(k.len() as u64 + 32)?;
                                let rk = if i.is_unique && !v.is_empty() { v.clone() } else { extract_btree_non_unique_pk(&i, k)? }; seen_ks.insert(rk); Ok(true)
                            }).await?;
                        }
                    }
                    Some(seen_ks.into_iter().collect())
                }
                AccessPath::InvertedIndexScan { index: i, preds }
                    if !i.is_global && matches!(i.kind, IndexKind::Inverted(_)) && o.is_empty() && !preds.is_empty() => {
                    let mut cur: Option<BTreeSet<Bytes>> = None; for pred in &preds {
                        let (path, also_wc) = match pred {
                            InvertedPred::Eq { norm_path, also_array_wildcard, .. }
                            | InvertedPred::Range { norm_path, also_array_wildcard, .. } => (norm_path, *also_array_wildcard),
                        }; let wc = also_wc.then(|| format!("{path}[*]"));
                        let mut pred_pks = BTreeSet::new(); for p_str in std::iter::once(path.as_str()).chain(wc.as_deref()) {
                            let path_pfx = encode_mvcc_inv_path_prefix(i.index_id, p_str);
                            let scans = crate::collated_ops::expand_inverted_pred_scans(
                                pred,
                                |v| {
                                    let mut bm = BytesMut::from(path_pfx.as_ref()); encode_canonical_json_val(v, &mut bm); let lo = bm.freeze();
                                    let hi = prefix_end(&lo).ok_or_else(|| DbError::Corruption("inverted eq prefix overflow".into()))?;
                                    Ok((lo, hi))
                                },
                                |low, nhi| {
                                    let (lo, hi) = mvcc_range_bounds(&path_pfx, low, nhi, |buf, v| encode_canonical_json_val(v, buf))?;
                                    Ok((lo < hi).then_some((lo, hi)))
                                },
                            )?;
                            for (lo_lk, hi_lk) in scans {
                                let wk_lo = encode_mvcc_write_key_prefix(self.2, self.1.table_id, &lo_lk);
                                let wk_hi = encode_mvcc_write_key_prefix(self.2, self.1.table_id, &hi_lk);
                                self.0.mvcc_visit_puts(self.2, self.1.table_id, &wk_lo, &wk_hi, self.3, |k, _| {
                                    b.tick(pred_pks.len())?; go!(bail pred_pks.len() >= MAX_DIST_CELL_ROWS => DbError::QueryLimitExceeded(
                                        format!("distributed cell row limit exceeded ({MAX_DIST_CELL_ROWS})")
                                    )); b.charge_mem(k.len() as u64 + 32)?; if k.len() > path_pfx.len() {
                                        let pk_sfx = skip_canonical_json_val(&k[path_pfx.len()..])?;
                                        pred_pks.insert(encode_mvcc_row_logical_key(pk_sfx));
                                    }
                                    Ok(true)
                                }).await?;
                            }
                        }
                        if let Some(prev) = cur.as_mut() { prev.retain(|k| pred_pks.contains(k)); } else { cur = Some(pred_pks); }
                        if cur.as_ref().is_some_and(BTreeSet::is_empty) { break; }
                    }
                    Some(cur.unwrap_or_default().into_iter().collect())
                }
                _ => None,
            }
        }; let (mut out, mut scanned) = (Vec::new(), 0usize); if let Some(keys) = cands {
            if o.is_empty() && keys.len() > 1 {
                for (ci, chunk) in keys.chunks(256).enumerate() {
                    b.tick(ci * 256)?;
                    let fetched = self.0.mvcc_multi_get(self.2, self.1.table_id, chunk, self.3).await?;
                    for (lk, raw_opt) in chunk.iter().zip(fetched) {
                        if let Some(raw) = raw_opt {
                            let r = decode_row_inline_pruned(self.1, &raw, needed)?;
                            if hit(&r)? { b.charge_row(&r)?; out.push((lk.clone(), r)); }
                        }
                    }
                }
            } else {
                if !keys.is_empty() { used_point_get = true; }
                for (i, lk) in keys.into_iter().enumerate() {
                    b.tick(i)?; if let Some(raw) = self.get(o, &lk).await? {
                        let r = decode_row_inline_pruned(self.1, &raw, needed)?; if hit(&r)? { b.charge_row(&r)?; out.push((lk, r)); }
                    }
                }
            }
            return Ok((out, used_point_get));
        }
        let mut seen = HashSet::new(); self.visit_rows(|lk, raw| {
            scanned += 1; b.tick(scanned)?;
            let (lkb, eff) = if !o.is_empty() {
                let k = Bytes::copy_from_slice(lk);
                if let Some(ov) = o.get(&k) { seen.insert(k.clone()); (k, go!(some ov => return Ok(true))) } else { (k, raw) }
            } else { (if need_keys { Bytes::copy_from_slice(lk) } else { Bytes::new() }, raw) };
            let r = decode_row_inline_pruned(self.1, eff, needed)?; if hit(&r)? { b.charge_row(&r)?; out.push((lkb, r)); }
            Ok(!(o.is_empty() && p.0.is_some_and(|lim| out.len() >= lim)))
        }).await?; for (i, (k, v)) in o.iter().enumerate() {
            b.tick(i)?; if !seen.contains(k) && k.first() == Some(&MVCC_SUBTAG_ROW) && let Some(raw) = v {
                let r = decode_row_inline_pruned(self.1, raw, needed)?; if hit(&r)? { b.charge_row(&r)?; out.push((k.clone(), r)); }
            }
        }
        Ok((out, false))
    }
    /// Multi-column (1..=4) integer bounded TopK heap: extracts only sort columns directly from
    /// raw row bytes without full row decoding, keeps at most `k` raw rows in a max-heap, and
    /// decodes projected columns only for the `<= k` winners.
    async fn top_k_multi(&self, specs: &[(usize, bool, bool)], k: usize, needed: Option<&[bool]>, b: &mut CellBudget) -> DbResult<Option<Vec<Row>>> {
        let n = specs.len();
        if n == 0 || n > 4 { return Ok(None); }
        let cols: Vec<usize> = specs.iter().map(|s| s.0).collect();
        let max_col = cols.iter().copied().max().unwrap_or(0);
        let (mut h, mut fb, mut seq, mut cur_b, mut peak_b) = (BinaryHeap::<([(bool, i64); 4], u64, Bytes)>::new(), false, 0usize, 0u64, 0u64);
        let mut vals = [None::<i64>; 4];
        self.visit_rows(|_, raw| {
            seq += 1; b.tick(seq)?;
            if !extract_int_cols_from_row(raw, &cols, max_col, &mut vals[..n])? { fb = true; return Ok(false); }
            let mut key = [(false, 0i64); 4];
            for (idx, &(_, desc, nf)) in specs.iter().enumerate() {
                let v = vals[idx];
                key[idx] = (go!(iff nf => v.is_some(), v.is_none()), v.map_or(0, |x| go!(iff desc => !x, x)));
            }
            if h.len() < k || h.peek().is_some_and(|t| key < t.0) {
                if h.len() == k && let Some((_, _, old)) = h.pop() { cur_b = cur_b.saturating_sub(old.len() as u64 + 64); }
                cur_b = cur_b.saturating_add(raw.len() as u64 + 64); if cur_b > peak_b { b.charge_mem(cur_b - peak_b)?; peak_b = cur_b; }
                h.push((key, seq as u64, raw.clone()));
            }
            Ok(true)
        }).await?; go!(ret fb => Ok(None));
        let mut out = Vec::with_capacity(h.len()); for (i, (_, _, raw)) in h.into_sorted_vec().into_iter().enumerate() {
            b.tick(i)?; let r = decode_row_inline_pruned(self.1, &raw, needed)?; b.charge_row(&r)?; out.push(r);
        }
        Ok(Some(out))
    }
}
pub async fn cell_stage_insert_rows_with_overlay(engine: &Arc<dyn Engine>, schema: &Schema,
    tid: TenantId, rows: &[Row], ignore: bool, start_ts: u64, ov: &mut HashMap<Bytes, Option<Bytes>>) -> DbResult<(u64, Vec<PercMut>)> {
    cell_stage_insert_rows_budgeted(engine, schema, tid, rows, ignore, start_ts, ov, CellBudget::new()).await
}
#[allow(clippy::too_many_arguments)]
pub async fn cell_stage_insert_rows_budgeted(engine: &Arc<dyn Engine>, schema: &Schema,
    tid: TenantId, rows: &[Row], ignore: bool, start_ts: u64,
    ov: &mut HashMap<Bytes, Option<Bytes>>, mut b: CellBudget) -> DbResult<(u64, Vec<PercMut>)> {
    let ctx = CellCtx::new(engine, schema, tid, start_ts); let validator = CheckedRowValidator::compile(schema)?;
    let (mut muts, mut seen, mut aff) = (Vec::with_capacity(rows.len()), HashSet::new(), 0u64);
    let mut work = LayeredOv::new(ov); for (i, row) in rows.iter().enumerate() {
        b.tick(i)?; validator.validate(row)?;
        let lk = pk_lk(schema, row); if !seen.insert(lk.clone()) || ctx.get_layered(&work, &lk).await?.is_some() {
            go!(cont ignore); return Err(DbError::DuplicateKey("PRIMARY".into()));
        }
        if let Err(e) = ctx.idx_muts(&mut work, [None, Some(row)], &mut muts).await {
            if ignore && matches!(e, DbError::DuplicateKey(_)) { seen.remove(&lk); continue; }
            return Err(e);
        }
        let raw = encode_row_inline(row); b.charge_mem(raw.len() as u64 + lk.len() as u64 + 64)?; muts.push(work.stage(lk, Some(raw))); aff += 1;
    }
    let delta = work.into_delta(); ov.extend(delta); Ok((aff, muts))
}
#[allow(clippy::too_many_arguments)]
pub async fn cell_stage_upsert_rows_budgeted(
    engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId, rows: &[Row],
    replace_into: bool, on_dup_sql: Option<&str>, row_alias: Option<&str>, col_aliases: Option<&[String]>,
    start_ts: u64, ov: &mut HashMap<Bytes, Option<Bytes>>, mut b: CellBudget,
) -> DbResult<(u64, Vec<PercMut>, Vec<(Option<Row>, Option<Row>)>)> {
    let ctx = CellCtx::new(engine, schema, tid, start_ts);
    let validator = CheckedRowValidator::compile(schema)?;
    let track_g = schema.indexes.iter().any(|i| i.is_global);
    let assigns: Option<Vec<ast::Assignment>> = match on_dup_sql {
        Some(sql) => {
            let dummy = format!("UPDATE __t SET {sql}");
            let st = parse_bound_stmt(&dummy, &[])?;
            match st { Statement::Update(u) => Some(u.assignments), _ => return Err(sem("invalid ON DUPLICATE KEY UPDATE assignments")) }
        }
        None => None,
    };
    let sc = table_scope(schema, None);
    let (mut muts, mut deltas, mut aff) = (Vec::with_capacity(rows.len()), Vec::new(), 0u64);
    let mut work = LayeredOv::new(ov);
    for (i, row) in rows.iter().enumerate() {
        b.tick(i)?;
        validator.validate(row)?;
        let lk = pk_lk(schema, row);
        // Check PK conflict first, then local unique B-Tree index conflicts.
        let mut conflict_lks: Vec<Bytes> = Vec::new();
        if ctx.get_layered(&work, &lk).await?.is_some() { conflict_lks.push(lk.clone()); }
        for idx in schema.indexes.iter().filter(|i| i.is_unique && !i.is_global && matches!(i.kind, IndexKind::BTree)) {
            let (mut buf, mut all_nn) = (BytesMut::with_capacity(24), true);
            for c in &idx.columns {
                let ci = schema.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
                let v = normalize_datum_for_collation(row.get(ci).unwrap_or(&D::Null), schema.columns[ci].collation);
                if v.is_null() { all_nn = false; break; }
                encode_datum_memcomparable(&v, &mut buf);
            }
            if all_nn {
                let ik = encode_mvcc_index_logical_key(idx.index_id, &buf);
                if let Some(owner_lk) = ctx.get_layered(&work, &ik).await?
                    && !conflict_lks.contains(&owner_lk)
                {
                    conflict_lks.push(owner_lk);
                }
            }
        }
        if conflict_lks.is_empty() {
            ctx.idx_muts(&mut work, [None, Some(row)], &mut muts).await?;
            let raw = encode_row_inline(row); b.charge_mem(raw.len() as u64 + lk.len() as u64 + 64)?;
            muts.push(work.stage(lk, Some(raw)));
            if track_g { deltas.push((None, Some(row.clone()))); }
            aff += 1;
        } else if replace_into {
            for clk in conflict_lks {
                if let Some(old_raw) = ctx.get_layered(&work, &clk).await? {
                    let old_r = decode_row_inline(schema, &old_raw)?;
                    muts.push(work.stage(clk, None));
                    ctx.idx_muts(&mut work, [Some(&old_r), None], &mut muts).await?;
                    if track_g { deltas.push((Some(old_r), None)); }
                    aff += 1;
                }
            }
            ctx.idx_muts(&mut work, [None, Some(row)], &mut muts).await?;
            let raw = encode_row_inline(row); b.charge_mem(raw.len() as u64 + lk.len() as u64 + 64)?;
            muts.push(work.stage(lk, Some(raw)));
            if track_g { deltas.push((None, Some(row.clone()))); }
            aff += 1;
        } else if let Some(ref asgs) = assigns {
            let clk = &conflict_lks[0];
            let old_raw = ctx.get_layered(&work, clk).await?.ok_or_else(|| DbError::Internal("conflict row missing".into()))?;
            let old_r = decode_row_inline(schema, &old_raw)?;
            let mut nr = old_r.clone();
            let mut set = vec![false; schema.columns.len()];
            for a in asgs {
                let ast::AssignmentTarget::ColumnName(obj) = &a.target else { return Err(unsup("tuple assignment")); };
                let cn = object_name_last(obj);
                let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn))?;
                let col = &schema.columns[ci];
                go!(bail col.generated.is_some() => sem(format!("The value specified for generated column '{}' in table '{}' is not allowed", col.name, schema.name)));
                let mut ve = a.value.clone();
                let res = sqlparser::ast::visit_expressions_mut(&mut ve, |e| {
                    if let E::Function(f) = e && object_name_last(&f.name).eq_ignore_ascii_case("VALUES")
                        && let [a0] = fn_arg_exprs(&f.args).as_slice()
                        && let Some(c) = match a0 {
                            E::Identifier(id) => Some(id.value.as_str()),
                            E::CompoundIdentifier(ids) => ids.last().map(|id| id.value.as_str()),
                            _ => None,
                        }
                    {
                        let Some(vci) = schema.column_index(c) else { return ControlFlow::Break(DbError::ColumnNotFound(c.into())); };
                        *e = wrap_column_collation(datum_to_ast_expr(&row[vci]), schema.columns[vci].collation);
                    } else if let Some(ran) = row_alias
                        && let E::CompoundIdentifier(ids) = e && ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(ran)
                    {
                        let c = &ids[1].value;
                        let vci = if let Some(cas) = col_aliases.filter(|c| !c.is_empty()) {
                            let Some(pos) = cas.iter().position(|x| x.eq_ignore_ascii_case(c)) else { return ControlFlow::Break(DbError::ColumnNotFound(c.clone())); };
                            let vis: Vec<usize> = schema.visible_columns().into_iter().map(|(k, _)| k).collect();
                            let Some(&k) = vis.get(pos) else { return ControlFlow::Break(DbError::ColumnNotFound(c.clone())); };
                            k
                        } else {
                            let Some(k) = schema.column_index(c) else { return ControlFlow::Break(DbError::ColumnNotFound(c.clone())); };
                            k
                        };
                        *e = wrap_column_collation(datum_to_ast_expr(&row[vci]), schema.columns[vci].collation);
                    }
                    ControlFlow::Continue(())
                });
                if let ControlFlow::Break(err) = res { return Err(err); }
                set[ci] = true;
                nr[ci] = cast_column(&eval_expr(&ve, &old_r, &sc)?, col)?;
            }
            if nr != old_r {
                let now = chrono::Utc::now().timestamp_micros();
                for (k, c) in schema.columns.iter().enumerate() {
                    if !set[k] && let Some(p) = c.on_update_precision { nr[k] = D::Timestamp(now - now % 10_i64.pow(6 - u32::from(p))); }
                }
            }
            rio::populate_generated_columns(schema, &mut nr)?;
            validator.validate(&nr)?;
            go!(bail pk_lk(schema, &nr) != *clk => unsup("ON DUPLICATE KEY UPDATE cannot change PRIMARY KEY / partition key on partitioned table"));
            let raw = encode_row_inline(&nr); b.charge_mem(raw.len() as u64 + clk.len() as u64 + 64)?;
            muts.push(work.stage(clk.clone(), Some(raw)));
            ctx.idx_muts(&mut work, [Some(&old_r), Some(&nr)], &mut muts).await?;
            if track_g { deltas.push((Some(old_r), Some(nr))); }
            aff += 2;
        } else {
            return Err(DbError::DuplicateKey("PRIMARY".into()));
        }
    }
    let delta = work.into_delta(); ov.extend(delta);
    Ok((aff, muts, deltas))
}
pub async fn cell_stage_dml_with_overlay_and_deltas(engine: &Arc<dyn Engine>, schema: &Schema,
    tid: TenantId, sql: &str, params: &[D], start_ts: u64, ov: &mut HashMap<Bytes, Option<Bytes>>)
    -> DbResult<(ExecOut, Vec<PercMut>, Vec<(Option<Row>, Option<Row>)>)> {
    cell_stage_dml_budgeted(engine, schema, tid, sql, params, start_ts, ov, CellBudget::new()).await
}
#[allow(clippy::too_many_arguments)]
pub async fn cell_stage_dml_budgeted(engine: &Arc<dyn Engine>, schema: &Schema,
    tid: TenantId, sql: &str, params: &[D], start_ts: u64, ov: &mut HashMap<Bytes, Option<Bytes>>, mut b: CellBudget)
    -> DbResult<(ExecOut, Vec<PercMut>, Vec<(Option<Row>, Option<Row>)>)> {
    let ctx = CellCtx::new(engine, schema, tid, start_ts);
    // R2-STAB-4: guard fast-path against indexes/checks/triggers/generated/on_update columns.
    let simple = schema.indexes.is_empty() && schema.check_constraints.is_empty() && !schema.has_triggers
        && !schema.columns.iter().any(|c| c.generated.is_some() || c.on_update_precision.is_some());
    if simple && let Some((fast, pci, lk)) = ctx.fast_pk(sql, params) && let PointOp::Update { fast_set: Some((sc, fv, sign)) } = &fast.op
        && let Some(sci) = schema.column_index(sc).filter(|&i| i != pci)
        && let Some(vv) = match fv { FastSetVal::Param(vp) => params.get(*vp), FastSetVal::Const(c) => Some(c) }
    {
        let raw = go!(some ctx.get(ov, &lk).await? => return Ok((ExecOut::affected(0, None, start_ts), vec![], vec![])));
        let mut row = decode_row_inline(schema, &raw)?; let nv = match (*sign, &row[sci], vv) {
            (0, _, v) => Some(v.clone()), (1, D::Int64(a), D::Int64(b)) => a.checked_add(*b).map(D::Int64),
            (-1, D::Int64(a), D::Int64(b)) => a.checked_sub(*b).map(D::Int64), (1, D::Float64(a), D::Float64(b)) => Some(D::Float64(a + b)),
            (-1, D::Float64(a), D::Float64(b)) => Some(D::Float64(a - b)), _ => None,
        }; if let Some(nv) = nv {
            let col = &schema.columns[sci]; row[sci] = cast_column(&nv, col)?;
            go!(bail !col.nullable && row[sci].is_null() => nn(col.name.clone())); let m = stage_ov(ov, lk, Some(encode_row_inline(&row)));
            return Ok((ExecOut::affected(1, None, start_ts), vec![m], vec![]));
        }
    }
    let stmt = parse_bound_stmt(sql, params)?; let track_g = schema.indexes.iter().any(|i| i.is_global);
    dp::check_write_shape(&stmt)?; let (alias, sel, assigns) = match &stmt {
        Statement::Update(u) => (tf_alias(&u.table.relation), u.selection.as_ref(), Some(&u.assignments)), Statement::Delete(d) => {
            let from = match &d.from { ast::FromTable::WithFromKeyword(v) | ast::FromTable::WithoutKeyword(v) => v };
            (from.first().and_then(|t| tf_alias(&t.relation)), d.selection.as_ref(), None)
        }
        o => return Err(unsup(format!("cell_stage_dml unsupported: {o}"))),
    }; let sc = table_scope(schema, alias.as_deref()); let (cands, _) = ctx.collect(sel, &sc, ov, (None, None), None, None, None, true, &mut b).await?;
    let validator = CheckedRowValidator::compile(schema)?;
    let (mut muts, mut deltas, aff) = (Vec::with_capacity(cands.len()), vec![], cands.len() as u64); let mut work = LayeredOv::new(ov);
    let build_new = |old_lk: &Bytes, old_r: &Row, asgs: &[ast::Assignment]| -> DbResult<Row> {
        let (mut nr, mut set) = (old_r.clone(), vec![false; schema.columns.len()]); for a in asgs {
            let ast::AssignmentTarget::ColumnName(obj) = &a.target else { return Err(unsup("tuple assignment")) };
            let cn = object_name_last(obj); let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn))?;
            let col = &schema.columns[ci]; go!(bail col.generated.is_some() => sem(format!(
                "The value specified for generated column '{}' in table '{}' is not allowed", col.name, schema.name)));
            set[ci] = true; nr[ci] = cast_column(&eval_expr(&a.value, old_r, &sc)?, col)?;
        }
        if nr != *old_r {
            let now = chrono::Utc::now().timestamp_micros(); go!(for (i, c) in schema.columns.iter().enumerate() => go!(do !set[i] =>
                go!(do let Some(p) = c.on_update_precision => nr[i] = D::Timestamp(now - now % 10_i64.pow(6 - u32::from(p))))));
        }
        rio::populate_generated_columns(schema, &mut nr)?; validator.validate(&nr)?;
        go!(bail pk_lk(schema, &nr) != *old_lk => unsup("updating PK/partition key requires DELETE + INSERT")); Ok(nr)
    }; if let Some(asgs) = assigns && cands.len() > 1 && schema.indexes.iter().any(|i| i.is_unique) {
        let mut staged = Vec::with_capacity(cands.len()); for (i, (old_lk, old_r)) in cands.into_iter().enumerate() {
            b.tick(i)?; let new_r = build_new(&old_lk, &old_r, asgs)?; b.charge_mem(approx_row_bytes(&new_r))?; staged.push((old_lk, old_r, new_r));
        }
        for (i, (old_lk, old_r, new_r)) in staged.iter().enumerate() {
            b.tick(i)?; let raw = encode_row_inline(new_r); b.charge_mem(raw.len() as u64 + 64)?; muts.push(work.stage(old_lk.clone(), Some(raw)));
            ctx.idx_muts(&mut work, [Some(old_r), None], &mut muts).await?;
        }
        for (i, (_, old_r, new_r)) in staged.into_iter().enumerate() {
            b.tick(i)?; ctx.idx_muts(&mut work, [None, Some(&new_r)], &mut muts).await?; deltas.extend(track_g.then_some((Some(old_r), Some(new_r))));
        }
    } else {
        for (i, (old_lk, old_r)) in cands.into_iter().enumerate() {
            b.tick(i)?; let new_r = assigns.map(|asgs| build_new(&old_lk, &old_r, asgs)).transpose()?;
            let raw = new_r.as_deref().map(encode_row_inline); b.charge_mem(raw.as_ref().map_or(0, |r| r.len() as u64) + 64)?;
            muts.push(work.stage(old_lk, raw)); ctx.idx_muts(&mut work, [Some(&old_r), new_r.as_ref()], &mut muts).await?;
            deltas.extend(track_g.then_some((Some(old_r), new_r)));
        }
    }
    let delta = work.into_delta(); ov.extend(delta); Ok((ExecOut::affected(aff, None, start_ts), muts, deltas))
}
pub async fn cell_execute_select_with_overlay(engine: &Arc<dyn Engine>, schema: &Schema,
    tid: TenantId, sql: &str, params: &[D], read_ts: u64,
    ov: &HashMap<Bytes, Option<Bytes>>) -> DbResult<ExecOut> { select_with_keys(engine, schema, tid, sql, params, read_ts, ov, None).await }
#[allow(clippy::too_many_arguments)]
pub async fn select_with_keys(engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId,
    sql: &str, params: &[D], read_ts: u64, ov: &HashMap<Bytes, Option<Bytes>>, hints: Option<Vec<Bytes>>) -> DbResult<ExecOut> {
    select_with_keys_budgeted(engine, schema, tid, sql, params, read_ts, ov, hints, CellBudget::new()).await
}
#[allow(clippy::too_many_arguments)]
pub async fn select_with_keys_budgeted(engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId,
    sql: &str, params: &[D], read_ts: u64, ov: &HashMap<Bytes, Option<Bytes>>, hints: Option<Vec<Bytes>>, b: CellBudget) -> DbResult<ExecOut> {
    select_with_keys_budgeted_dep(engine, schema, tid, sql, params, read_ts, ov, hints, b).await.map(|(o, _)| o)
}
/// Variant of `select_with_keys_budgeted` that also returns `Some(dep_lsn)` when execution
/// completed strictly via the single-key PK point-get fast path (without write overlay),
/// allowing Primary `PartialRead` to wait only on the physical LSNs that actually determined
/// this lookup instead of unrelated concurrent 1PC sync writes on the same Cell.
#[allow(clippy::too_many_arguments)]
pub async fn select_with_keys_budgeted_dep(engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId,
    sql: &str, params: &[D], read_ts: u64, ov: &HashMap<Bytes, Option<Bytes>>, hints: Option<Vec<Bytes>>, mut b: CellBudget) -> DbResult<(ExecOut, Option<Lsn>)> {
    let ctx = CellCtx::new(engine, schema, tid, read_ts); if hints.is_none() && let Some((fast, _, lk)) = ctx.fast_pk(sql, params)
        && let PointOp::Select { proj: Some(proj), limit, offset } = &fast.op
    {
        struct FastPtProj {
            schema_fp: u64,
            sql: Box<str>,
            idxs: Vec<usize>,
            cols: Vec<ColumnMeta>,
            mask: Vec<bool>,
            ascending: bool,
            simple_inline: bool,
        }
        fn schema_fp(tid: TenantId, s: &Schema) -> u64 {
            use std::hash::{Hash, Hasher};
            let mut h = std::collections::hash_map::DefaultHasher::new();
            tid.hash(&mut h);
            s.db_id.hash(&mut h);
            s.table_id.hash(&mut h);
            s.schema_version.hash(&mut h);
            s.name.hash(&mut h);
            s.columns.len().hash(&mut h);
            for c in &s.columns {
                c.col_id.hash(&mut h);
                c.name.hash(&mut h);
                c.data_type.hash(&mut h);
                c.nullable.hash(&mut h);
                c.default_expr_sql.is_some().hash(&mut h);
                c.generated.is_some().hash(&mut h);
            }
            h.finish()
        }
        static PT_PROJ_CACHE: std::sync::OnceLock<moka::sync::Cache<(u64, u64), Arc<FastPtProj>>> = std::sync::OnceLock::new();
        let cache = PT_PROJ_CACHE.get_or_init(|| moka::sync::Cache::new(4096));
        let fp = schema_fp(tid, schema);
        let key = (fp, simpledb_common::fnv1a_64(sql.as_bytes()));
        let plan = if let Some(h) = cache.get(&key).filter(|h| h.schema_fp == fp && h.sql.as_ref() == sql) {
            Some(h)
        } else if let Some(idxs) = proj.iter().try_fold(Vec::new(), |mut a, p| {
            match p {
                None => a.extend(schema.visible_columns().into_iter().map(|(i, _)| i)),
                Some(cn) => a.push(schema.column_index(cn)?),
            }
            Some(a)
        }) {
            let cols: Vec<_> = idxs.iter().map(|&i| &schema.columns[i]).map(|c| meta(c.name.clone(), c.data_type.to_string())).collect();
            let mut mask = vec![false; schema.columns.len()];
            for &i in &idxs { mask[i] = true; }
            let ascending = idxs.windows(2).all(|w| w[0] < w[1]);
            let simple_inline = !schema.has_generated_columns() && schema.columns.iter().all(|c| c.default_expr_sql.is_none());
            let arc = Arc::new(FastPtProj { schema_fp: fp, sql: sql.into(), idxs, cols, mask, ascending, simple_inline });
            cache.insert(key, arc.clone());
            Some(arc)
        } else {
            None
        }; if let Some(p) = plan {
            let mut rows = Vec::new();
            let mut exact_dep = None;
            if *offset == 0 && limit.is_none_or(|l| l > 0) {
                let raw_opt = if ov.is_empty() {
                    let (v, dep) = ctx.0.mvcc_get_dep(ctx.2, ctx.1.table_id, &lk, ctx.3).await?;
                    exact_dep = Some(dep);
                    v
                } else {
                    ctx.get(ov, &lk).await?
                };
                if let Some(raw) = raw_opt {
                    let out_row = if p.simple_inline
                        && let Some(pr) = simpledb_common::codec::decode_projected_row(&raw, schema.columns.len(), &p.idxs, &p.mask, p.ascending)?
                    { pr } else {
                        let needed = p.mask.iter().any(|&v| !v).then_some(p.mask.as_slice()); let r = decode_row_inline_pruned(schema, &raw, needed)?;
                        p.idxs.iter().map(|&i| r.get(i).cloned().unwrap_or(D::Null)).collect()
                    }; b.charge_row(&out_row)?; rows.push(out_row);
                }
            } else if ov.is_empty() {
                exact_dep = Some(engine.catalog_meta_lsn().max(engine.cluster_meta_lsn()));
            }
            return Ok((rows_out(p.cols.clone(), rows, read_ts), exact_dep));
        }
    }
    let (sel, order_by, (lim, off)) = parse_select(sql, params)?; let alias = sel.from.first().and_then(|t| tf_alias(&t.relation));
    let (sc, (cols, idxs)) = (table_scope(schema, alias.as_deref()), col_metas(schema, true));
    let rel_name = alias.as_deref().unwrap_or(&schema.name); let cap = sel.distinct.is_none().then(|| lim.map(|l| l.saturating_add(off))).flatten();
    let needed = select_needed_mask(schema, &sel, order_by.as_ref(), alias.as_deref());
    // STOR-P1-3 + Multi-col TopK: support 1..=4 integer ORDER BY columns with zero-decode bounded heap.
    if hints.is_none() && ov.is_empty() && sel.selection.is_none() && let Some(k @ 1..=65536) = cap
        && let Some(ast::OrderByKind::Expressions(ord)) = order_by.as_ref().map(|o| &o.kind)
        && !ord.is_empty() && ord.len() <= 4
    {
        let mut specs = Vec::with_capacity(ord.len());
        let mut all_int = true;
        for o in ord {
            let cname = match &o.expr {
                E::Identifier(name) => Some(name.value.as_str()),
                E::CompoundIdentifier(ids) if ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(rel_name) => Some(ids[1].value.as_str()),
                _ => None,
            };
            let Some(ci) = cname.and_then(|cn| schema.column_index(cn)) else { all_int = false; break; };
            let col = &schema.columns[ci];
            if col.generated.is_some() || col.default_expr_sql.is_some()
                || !matches!(col.data_type, DT::TinyInt | DT::SmallInt | DT::Int | DT::BigInt)
            { all_int = false; break; }
            let desc = matches!(o.options.sort, Some(ast::OrderBySort::Desc));
            specs.push((ci, desc, o.options.nulls_first.unwrap_or(!desc)));
        }
        if all_int {
            go!(ret let Some(rows) = ctx.top_k_multi(&specs, k, needed.as_deref(), &mut b).await? =>
                project(&[(rel_name, &cols, &idxs)], &sel, &sc, rows, read_ts, &mut b).map(|(o, _)| (o, None)));
        }
    }
    let (got, used_point_get) = ctx.collect(sel.selection.as_ref(), &sc, ov, (order_by.is_none().then_some(cap).flatten(), hints), order_by.as_ref(), cap, needed.as_deref(), false, &mut b).await?;
    let mut rows: Vec<Row> = got.into_iter().map(|(_, r)| r).collect();
    if let Some(ast::OrderByKind::Expressions(oes)) = order_by.as_ref().map(|o| &o.kind) {
        let steps: Vec<_> = oes.iter().map(|o| crate::collated_ops::EvalStep::compile(&o.expr, &sc)).collect();
        let mut kd = Vec::with_capacity(rows.len()); for (i, r) in rows.into_iter().enumerate() {
            b.tick(i)?; let ks: Vec<_> = steps.iter().map(|st| st.eval(&r, &sc)).collect::<DbResult<_>>()?;
            b.charge_mem(approx_row_bytes(&ks))?; kd.push((ks, r));
        }
        let ord: Vec<_> = oes.iter().enumerate().map(|(i, o)| (i,
            matches!(o.options.sort, Some(ast::OrderBySort::Desc)), o.options.nulls_first)).collect();
        let cs: Vec<_> = oes.iter().map(|o| expr_collation(&o.expr, &sc)).collect();
        let cmp = |a: &(Row, Row), b: &(Row, Row)| cmp_keys(&a.0, &b.0, &ord, &cs);
        if let Some(k) = cap && k < kd.len() { kd.select_nth_unstable_by(k, cmp); kd.truncate(k); }
        kd.sort_by(cmp); rows = kd.into_iter().map(|(_, r)| r).collect();
    }
    rows.truncate(cap.unwrap_or(usize::MAX));
    // BUG-T2: When `collect()` used a `mvcc_get`-based point lookup (which skips `c > rts`),
    // return `Some(visible_lsn)` so `CellCoprCache` never caches a cold-restart historical point-get.
    let dep = used_point_get.then(|| engine.visible_lsn());
    project(&[(rel_name, &cols, &idxs)], &sel, &sc, rows, read_ts, &mut b).map(|(o, _)| (o, dep))
}
#[allow(clippy::too_many_arguments)]
pub fn execute_hash_join(left: &Schema, right: Option<&Schema>, la: &str, lc: &[CM],
    l_rows: &[Row], l_ki: usize, ra: &str, rc: &[CM], r_rows: &[Row], r_ki: usize, is_left: bool,
    sql: &str, params: &[D], lsn: Lsn) -> DbResult<ExecOut> {
    execute_hash_join_collated(left, right, la, lc, l_rows, l_ki, ra, rc, r_rows, r_ki, is_left, sql, params, lsn).map(|(o, _)| o)
}
#[allow(clippy::too_many_arguments)]
pub fn execute_hash_join_collated(left: &Schema, right: Option<&Schema>, la: &str, lc: &[CM],
    l_rows: &[Row], l_ki: usize, ra: &str, rc: &[CM], r_rows: &[Row], r_ki: usize, is_left: bool,
    sql: &str, params: &[D], lsn: Lsn) -> DbResult<(ExecOut, Vec<C>)> {
    execute_hash_join_inner(left, right, la, lc, l_rows, l_ki, ra, rc, r_rows, r_ki, is_left, sql, params, lsn, CellBudget::new())
}
#[allow(clippy::too_many_arguments)]
fn execute_hash_join_inner(left: &Schema, right: Option<&Schema>, la: &str, lc: &[CM],
    l_rows: &[Row], l_ki: usize, ra: &str, rc: &[CM], r_rows: &[Row], r_ki: usize, is_left: bool,
    sql: &str, params: &[D], lsn: Lsn, budget: CellBudget) -> DbResult<(ExecOut, Vec<C>)> {
    let mut op = join::Join::new(left, right, la, lc, l_ki, ra, rc, r_ki, is_left, sql, params, lsn, false)?; op.budget = budget;
    let build = op.build(r_rows)?; op.probe(&build, l_rows)?; op.finish()
}
pub async fn cell_execute_colocated_join(e: &Arc<dyn Engine>, ls: &Schema, rs: &Schema,
    tid: TenantId, sql: &str, ps: &[D], ts: u64) -> DbResult<ExecOut> {
    cell_execute_colocated_join_inputs(e, ls, rs, tid, sql, ps, ts).await.map_err(|e| e.error)
}
/// Preserve which scan blocked so recovery never guesses between joined tables.
pub async fn cell_execute_colocated_join_inputs(e: &Arc<dyn Engine>, ls: &Schema, rs: &Schema,
    tid: TenantId, sql: &str, ps: &[D], ts: u64) -> Result<ExecOut, simpledb_common::error::InputError> {
    cell_execute_colocated_join_budgeted(e, ls, rs, tid, sql, ps, ts, CellBudget::new()).await
}
#[allow(clippy::too_many_arguments)]
pub async fn cell_execute_colocated_join_budgeted(e: &Arc<dyn Engine>, ls: &Schema, rs: &Schema,
    tid: TenantId, sql: &str, ps: &[D], ts: u64, mut b: CellBudget) -> Result<ExecOut, simpledb_common::error::InputError> {
    use simpledb_common::error::InputError;
    use ast::{JoinConstraint::On, JoinOperator::*};
    let (sel, _, _) = parse_select(sql, ps)?;
    let al = |tf: &ast::TableFactor, d: &str| match tf { ast::TableFactor::Table { alias: Some(a),.. } => ident_name(&a.name), _ => d.into() };
    let join = sel.from[0].joins.first().ok_or_else(|| sem("missing JOIN"))?;
    let (la, ra) = (al(&sel.from[0].relation, &ls.name), al(&join.relation, &rs.name)); let (left, on) = match &join.join_operator {
        Inner(On(x)) | Join(On(x)) => (false, x), Left(On(x)) | LeftOuter(On(x)) => (true, x), _ => return Err(unsup("JOIN requires ON").into()),
    }; let (ln, rn) = dp::extract_equi_join_cols(on, &la, &ra).ok_or_else(|| unsup("JOIN requires table-qualified equi-join"))?;
    let lk = ls.column_index(&ln).ok_or(DbError::ColumnNotFound(ln))?; let rk = rs.column_index(&rn).ok_or(DbError::ColumnNotFound(rn))?;
    let lr = scan_rows_budgeted(e, ls, tid, ts, &mut b).await.map_err(InputError::at(0))?;
    let rr = scan_rows_budgeted(e, rs, tid, ts, &mut b).await.map_err(InputError::at(1))?;
    let (lc, rc) = (col_metas(ls, false).0, col_metas(rs, false).0);
    execute_hash_join_inner(ls, Some(rs), &la, &lc, &lr, lk, &ra, &rc, &rr, rk, left, sql, ps, ts, b).map(|(o, _)| o).map_err(Into::into)
}
async fn scan_rows_budgeted(engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId, read_ts: u64, b: &mut CellBudget) -> DbResult<Vec<Row>> {
    let mut rows = Vec::new(); CellCtx::new(engine, schema, tid, read_ts).visit_rows(|_, raw| {
        let r = decode_row_inline(schema, raw)?; b.charge_row(&r)?; rows.push(r); Ok(true)
    }).await?; Ok(rows)
}
pub async fn scan_all_partition_rows(engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId, read_ts: u64) -> DbResult<Vec<Row>> { scan_rows_budgeted(engine, schema, tid, read_ts, &mut CellBudget::new()).await }
pub async fn scan_all_partition_rows_budgeted(engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId,
    read_ts: u64, mut b: CellBudget) -> DbResult<Vec<Row>> { scan_rows_budgeted(engine, schema, tid, read_ts, &mut b).await }
pub async fn scan_index_owners(engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId,
    pfx: &[u8], n: usize, uniq: bool, read_ts: u64) -> DbResult<Vec<Row>> {
    let (perc, mut rows, mut b) = (PercolatorStorage::new(engine.clone()), Vec::new(), CellBudget::new());
    let mut push = |raw: &Bytes| -> DbResult<bool> {
        b.tick(rows.len())?; let r = decode_row_inline(schema, raw)?;
        let Some(D::Bytes(pk)) = r.get(n) else { return Err(DbError::Corruption("missing index owner".into())); };
        let row = vec![D::Bytes(pk.clone())]; b.charge_row(&row)?; rows.push(row); Ok(true)
    }; if uniq { if let Some(raw) = perc.mvcc_get(tid, schema.table_id, pfx, read_ts).await? { push(&raw)?; } } else {
        let (lo, hi) = logical_bounds(tid, schema.table_id, pfx)?;
        perc.mvcc_visit_puts(tid, schema.table_id, &lo, &hi, read_ts, |_, r| push(r)).await?;
    }
    Ok(rows)
}
fn project(t: &[ProjTbl<'_>], s: &Select, sc: &RowScope, rs: Vec<Row>, lsn: Lsn, b: &mut CellBudget) -> DbResult<(ExecOut, Vec<C>)> {
    let plan = Projection::compile(t, s, sc)?; let mut out = Vec::with_capacity(rs.len());
    for (i, r) in rs.into_iter().enumerate() { b.tick(i)?; let pr = plan.eval(&r, sc)?; b.charge_mem(approx_row_bytes(&pr))?; out.push(pr); }
    Ok((rows_out(plan.cols, out, lsn), plan.colls))
}
use crate::collated_ops::EvalStep as ProjectionStep;
struct Projection { cols: Vec<CM>, colls: Vec<C>, steps: Vec<ProjectionStep> }
impl Projection {
    fn eval(&self, r: &Row, sc: &RowScope) -> DbResult<Row> {
        self.steps.iter().map(|x| x.eval(r, sc)).collect()
    }
    fn compile(t: &[ProjTbl<'_>], s: &Select, sc: &RowScope) -> DbResult<Self> {
        let (mut cols, mut colls, mut steps) = (Vec::new(), Vec::new(), Vec::new()); for it in &s.projection {
            match it {
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                    let qn = match it {
                        SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(o), _) => Some(object_name_last(o)),
                        SelectItem::QualifiedWildcard(q, _) => Some(q.to_string().trim_end_matches(".*").trim_matches(['`', '"']).into()), _ => None,
                    }; for &(al, cs, is) in t {
                        go!(cont !qn.as_deref().is_none_or(|q| al.eq_ignore_ascii_case(q))); cols.extend(cs.iter().cloned());
                        colls.extend(is.iter().map(|&i| sc.bindings.get(i).map_or(C::Utf8mb4Bin, |b| b.collation)));
                        steps.extend(is.iter().map(|&i| ProjectionStep::Col(i)));
                    }
                }
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                    let nm = match it {
                        SelectItem::ExprWithAlias { alias, .. } => ident_name(alias), _ => dp::col_id_bare(e).unwrap_or_else(|| e.to_string()),
                    };
                    cols.push(meta(nm, "ANY"));
                    colls.push(expr_collation(e, sc));
                    steps.push(ProjectionStep::compile(e, sc));
                }
                _ => return Err(unsup("unsupported projection item")),
            }
        }
        Ok(Self { cols, colls, steps })
    }
}
/// Build a pruned Cell-side SQL scan query for a distributed window SELECT so each pruned Cell
/// executes `PkRangeScan` / `IndexScan` + `WHERE` pushdown and transfers ONLY the base columns
/// needed for window evaluation, projection, and final ordering.
pub fn build_window_cell_scan_sql(schema: &Schema, sql: &str, params: &[D]) -> DbResult<(String, Vec<usize>)> {
    let (sel, order_by, _) = parse_select(sql, params)?;
    let alias = sel.from.first().and_then(|t| tf_alias(&t.relation));
    let rel = alias.as_deref().unwrap_or(&schema.name);
    let mut wildcard = sel.projection.iter().any(|it| matches!(it, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)));
    let mut needed = vec![false; schema.columns.len()];
    let mut visit_e = |e: &E| {
        match e {
            E::Identifier(id) => { if let Some(ci) = schema.column_index(&id.value) { needed[ci] = true; } }
            E::CompoundIdentifier(ids) => {
                if let [.., tbl, col] = ids.as_slice() && tbl.value.eq_ignore_ascii_case(rel) {
                    if let Some(ci) = schema.column_index(&col.value) { needed[ci] = true; }
                } else if let Some(col) = ids.last() && let Some(ci) = schema.column_index(&col.value) {
                    needed[ci] = true;
                }
            }
            E::Wildcard(_) | E::QualifiedWildcard(_, _) => wildcard = true,
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    };
    let _ = visit_expressions(sel.as_ref(), &mut visit_e);
    if let Some(ob) = &order_by { let _ = visit_expressions(ob, &mut visit_e); }
    let col_indices: Vec<usize> = if wildcard {
        schema.visible_columns().into_iter().map(|(i, _)| i).collect()
    } else {
        let mut v: Vec<usize> = needed.iter().enumerate().filter_map(|(i, &b)| b.then_some(i)).collect();
        if v.is_empty() && let Some((i, _)) = schema.visible_columns().into_iter().next() { v.push(i); }
        v
    };
    let esc = |s: &str| format!("`{}`", s.replace('`', "``"));
    let col_list = col_indices.iter().map(|&i| esc(&schema.columns[i].name)).collect::<Vec<_>>().join(", ");
    let from_clause = match alias.as_deref() {
        Some(a) if !a.eq_ignore_ascii_case(&schema.name) => format!("{} AS {}", esc(&schema.name), esc(a)),
        _ => esc(&schema.name),
    };
    let scan_sql = match &sel.selection {
        Some(w) => format!("SELECT {col_list} FROM {from_clause} WHERE {}", crate::parser::format_mysql_node(w)),
        None => format!("SELECT {col_list} FROM {from_clause}"),
    };
    Ok((scan_sql, col_indices))
}
/// Wave 5B.1: Build a pushed-down `CellTaskSpec` for `DistributedWindow` so Native shards execute
/// PAX + ZoneMap + filter + column projection directly on the home replica instead of full KV scans.
pub fn build_window_cell_task(
    schema: &Schema,
    sql: &str,
    params: &[D],
) -> DbResult<Option<(crate::cell_task::CellTaskSpec, Vec<usize>)>> {
    let (sel, order_by, _) = parse_select(sql, params)?;
    let alias = sel.from.first().and_then(|t| tf_alias(&t.relation));
    let rel = alias.as_deref().unwrap_or(&schema.name);
    if let Some(w) = &sel.selection {
        let has_subq = visit_expressions(w, |e| {
            if matches!(
                e,
                E::Subquery(_) | E::Exists { .. } | E::In { target: ast::InTarget::Subquery(_), .. }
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
    }
    let mut wildcard = sel.projection.iter().any(|it| matches!(it, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)));
    let mut needed = vec![false; schema.columns.len()];
    let mut visit_e = |e: &E| {
        match e {
            E::Identifier(id) => { if let Some(ci) = schema.column_index(&id.value) { needed[ci] = true; } }
            E::CompoundIdentifier(ids) => {
                if let [.., tbl, col] = ids.as_slice() && tbl.value.eq_ignore_ascii_case(rel) {
                    if let Some(ci) = schema.column_index(&col.value) { needed[ci] = true; }
                } else if let Some(col) = ids.last() && let Some(ci) = schema.column_index(&col.value) {
                    needed[ci] = true;
                }
            }
            E::Wildcard(_) | E::QualifiedWildcard(_, _) => wildcard = true,
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    };
    let _ = visit_expressions(sel.as_ref(), &mut visit_e);
    if let Some(ob) = &order_by { let _ = visit_expressions(ob, &mut visit_e); }
    let col_indices: Vec<usize> = if wildcard {
        schema.visible_columns().into_iter().map(|(i, _)| i).collect()
    } else {
        let mut v: Vec<usize> = needed.iter().enumerate().filter_map(|(i, &b)| b.then_some(i)).collect();
        if v.is_empty() && let Some((i, _)) = schema.visible_columns().into_iter().next() { v.push(i); }
        v
    };
    let filters = sel
        .selection
        .as_ref()
        .map(|w| vec![crate::parser::format_mysql_node(w)])
        .unwrap_or_default();
    let spec = crate::cell_task::CellTaskSpec {
        version: crate::cell_task::CELL_TASK_VERSION,
        scan: crate::cell_task::CellScanSpec {
            alias: rel.to_owned(),
            columns: col_indices.clone(),
            filters,
            access: crate::cell_task::CellAccess::Full,
            runtime_filters: Vec::new(),
        },
        stages: Vec::new(),
    };
    Ok(Some((spec, col_indices)))
}
/// Evaluate window functions, final projection, DISTINCT, ORDER BY, OFFSET, and LIMIT on
/// router-collected rows reusing the exact local `crate::window::evaluate_windows` engine.
pub fn eval_distributed_window(
    schema: &Schema, sql: &str, params: &[D], mut rows: Vec<Row>, read_ts: u64, qos: &crate::qos::QueryQos,
) -> DbResult<ExecOut> {
    let (mut sel, order_by, (limit, offset)) = parse_select(sql, params)?;
    let alias = sel.from.first().and_then(|t| tf_alias(&t.relation));
    let rel_name = alias.as_deref().unwrap_or(&schema.name);
    let mut sc = table_scope(schema, alias.as_deref());
    let mut col_types: Vec<DT> = schema.columns.iter().map(|c| c.data_type.clone()).collect();
    crate::window::evaluate_windows(&mut sel.projection, &mut rows, &mut sc, &mut col_types, qos)?;
    let (cols, idxs) = col_metas(schema, true);
    let mut plan = Projection::compile(&[(rel_name, &cols, &idxs)], &sel, &sc)?;
    let mut ord_spec: Vec<(usize, bool, Option<bool>)> = Vec::new();
    let vis_len = plan.cols.len();
    if let Some(ast::OrderByKind::Expressions(oes)) = order_by.as_ref().map(|o| &o.kind) {
        for o in oes {
            let (desc, nf) = (matches!(o.options.sort, Some(ast::OrderBySort::Desc)), o.options.nulls_first);
            if let E::Value(v) = &o.expr && let ast::Value::Number(n, _) = &v.value && let Ok(pos) = n.parse::<usize>() {
                let pi = pos.checked_sub(1).filter(|&i| i < vis_len).ok_or_else(|| sem(format!("ORDER BY ordinal {pos} out of range")))?;
                ord_spec.push((pi, desc, nf));
            } else {
                let (ke, _) = crate::collated_ops::expand_select_aliases(&o.expr, &sel.projection, &sc)?;
                let slot = plan.steps.len();
                plan.colls.push(expr_collation(&ke, &sc));
                plan.steps.push(ProjectionStep::compile(&ke, &sc));
                ord_spec.push((slot, desc, nf));
            }
        }
    }
    let mut out_rows = Vec::with_capacity(rows.len());
    for (i, r) in rows.into_iter().enumerate() {
        if (i & 255) == 0 { qos.check_deadline()?; }
        let pr = plan.eval(&r, &sc)?;
        qos.try_alloc(approx_row_bytes(&pr))?;
        out_rows.push(pr);
    }
    crate::collated_ops::sort_dedup_slice_collated(&mut out_rows, vis_len, sel.distinct.is_some(), &ord_spec, offset, limit, &plan.colls, Some(qos))?;
    if plan.steps.len() > vis_len {
        for r in &mut out_rows { r.truncate(vis_len); }
    }
    Ok(rows_out(plan.cols, out_rows, read_ts))
}
}
