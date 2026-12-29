use crate::expr::{ident_name, normalize_datum_for_collation, object_name_last, object_name_part};
use crate::planner::{explicit_collation_conflicts, extract_json_path_ref, path_covered};
use crate::qos::{TenantMemRegistry, approx_row_bytes};
use crate::{executor::ExecutionOutput, parser::ParsedSql};
use bytes::{Bytes, BytesMut};
use simpledb_catalog::{CatalogManager, ColumnDef, IndexDef, IndexKind, IndexState, TableSchema};
use simpledb_common::{
    Collation, ColumnMeta, DataType, Datum, DbError, DbResult, Lsn, Privilege, TableId, TenantContext, TenantId, codec as cd, jsonb::CanonicalJsonVal,
};
use simpledb_storage::{StorageEngine, TenantScopedStorage};
use sqlparser::ast::{self as ast, Expr, LimitClause as LC, SelectItem, Value};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};
use std::sync::{Arc, RwLock, atomic::AtomicU64};
use std::time::{Duration, Instant};
macro_rules! g {
    (if $c:expr => $v:expr) => { if $c { return $v; } }; (some $e:expr => $v:expr) => { match $e { Some(x) => x, None => return $v } };
    ($p:pat = $e:expr) => { let $p = $e else { return None; }; };
}
macro_rules! fns {
    ($($(#[$m:meta])* $v:vis fn $n:ident $(<$($lt:lifetime),*>)? ($($a:ident:$t:ty),*) -> $r:ty => $b:expr;)*) => {
        $($(#[$m])* $v fn $n $(<$($lt),*>)? ($($a: $t),*) -> $r { $b })*
    };
}
macro_rules! afns {
    ($($(#[$m:meta])* $v:vis async fn $n:ident ($($a:ident:$t:ty),*) -> $r:ty => $b:expr;)*) => {
        $($(#[$m])* $v async fn $n ($($a: $t),*) -> $r { $b })*
    };
}
#[derive(Clone)]
enum FastArg { Param(usize), LitInt(i64), LitStr(String) }
// `None` = `*`, `Some(cols)` = `[(col_name, output_name)]`
type RawProj = Option<Vec<(String, String)>>;
type ScanOpt = (usize, Option<usize>, usize, Instant, Lsn);
#[derive(Clone)]
enum FastKind {
    SingleColEq(RawProj, String, FastArg), PkMultiGet(RawProj, String, Vec<FastArg>),
    PkRangeLimit(RawProj, String, FastArg, FastArg, bool, bool), CoveringInvEq(Vec<(Option<String>, String)>, String, String, usize, FastArg),
}
struct TemplateSpec(Option<String>, String, FastKind, usize, Option<usize>, usize, String);
pub(crate) struct FastReadTemplate { spec: TemplateSpec, cache: RwLock<Vec<Arc<ResolvedCacheEntry>>> }
impl FastReadTemplate {
    fn cached(&self, tid: TenantId, ep: u64, db: &str) -> Option<Arc<ResolvedCacheEntry>> {
        let g = self.cache.read().unwrap_or_else(|e| e.into_inner()); let ok =
            |e: &&Arc<ResolvedCacheEntry>| e.0 == tid && e.2 == ep && e.1.eq_ignore_ascii_case(db);
        g.iter().find(ok).cloned()
    }
    pub(crate) fn is_single_col_eq(&self) -> bool {
        matches!(self.spec.2, FastKind::SingleColEq(..))
    }
    pub(crate) fn is_pk_range_limit(&self) -> bool {
        matches!(self.spec.2, FastKind::PkRangeLimit(..))
            && self.spec.3 == 0
            && self.spec.4.is_some_and(|l| (1..=1024).contains(&l))
    }
    pub(crate) fn is_native_fast_read(&self) -> bool {
        match &self.spec.2 {
            FastKind::SingleColEq(..)
            | FastKind::PkMultiGet(..)
            | FastKind::CoveringInvEq(..) => true,
            FastKind::PkRangeLimit(..) => {
                self.spec.4.is_some_and(|l| self.spec.3.saturating_add(l) <= 4096)
            }
        }
    }
    pub(crate) fn needs_async_timeout(&self, timeout: Duration, tid: TenantId, database: &str, catalog_epoch: u64) -> bool {
        g!(if timeout < Duration::from_secs(10) => true); let eff_db = self.spec.0.as_deref().unwrap_or(database);
        let hit = self.cached(tid, catalog_epoch, eff_db); let pk = matches!(self.spec.2, FastKind::SingleColEq(..))
            && hit.is_some_and(|e| matches!(e.3, ResolvedPlan::TableScan(_)));
        g!(if pk => false); match &self.spec.2 {
            FastKind::PkMultiGet(_, _, args) => args.len() > 256, _ => self.spec.4.is_none_or(|l| self.spec.3.saturating_add(l) > 1024),
        }
    }
}
type TMem = Option<Arc<AtomicU64>>;
// [0:max_q, 1:max_t, 2:local, 3:charged, 4:flush]
struct FastMemGuard<'a>([u64; 5], &'a TenantMemRegistry, TMem, &'a TenantContext);
impl<'a> FastMemGuard<'a> {
    #[inline]
    fn new(t: &'a TenantContext, reg: &'a TenantMemRegistry) -> Self {
        let mq = t.quota.max_query_memory_bytes.max(64 << 10); let mt = t.quota.max_tenant_memory_bytes.max(64 << 10);
        let fl = if mt <= 4 << 20 { 1 } else { 16 << 10 }; Self([mq, mt, 0, 0, fl], reg, None, t)
    }
    #[inline]
    fn charge(&mut self, bytes: u64) -> DbResult<()> {
        g!(if bytes == 0 => Ok(())); let next = self.0[2].saturating_add(bytes);
        if next > self.0[0] || next.saturating_sub(self.0[3]) >= self.0[4] { return self.slow(next); }
        self.0[2] = next; Ok(())
    }
    #[cold]
    fn slow(&mut self, next: u64) -> DbResult<()> {
        let (mq, mt) = (self.0[0], self.0[1]); if next > mq { return Err(lim_err(format!("query memory quota exceeded ({next} > {mq} bytes)"))); }
        self.0[2] = next; let d = next.saturating_sub(self.0[3]); let ctr = self.2.get_or_insert_with(|| self.1.counter_for(self.3.tenant_id));
        let upd = |c: u64| (c.saturating_add(d) <= mt).then(|| c + d); if let Err(cur) = ctr.try_update(AcqRel, Relaxed, upd) {
            let (s, o) = (&self.3.tenant_slug, cur.saturating_add(d));
            let m = format!("tenant '{s}' working memory quota exceeded ({o} > {mt} bytes)"); return Err(lim_err(m));
        }
        if let Some(gb) = self.1.global_budget() && !gb.try_reserve_sql(d) {
            ctr.fetch_sub(d, AcqRel);
            return Err(lim_err(format!(
                "node global SQL memory budget exceeded ({} + {d} > {} bytes)",
                gb.sql_qos_in_use_bytes(), gb.sql_qos_budget_bytes()
            )));
        }
        self.0[3] = self.0[3].saturating_add(d); Ok(())
    }
}
impl Drop for FastMemGuard<'_> {
    fn drop(&mut self) {
        if self.0[3] > 0 {
            if let Some(c) = &self.2 { c.fetch_sub(self.0[3], AcqRel); }
            if let Some(gb) = self.1.global_budget() { gb.release_sql(self.0[3]); }
        }
    }
}
struct ResolvedCacheEntry(TenantId, String, u64, ResolvedPlan);
struct TableScan(String, TableId, DataType, usize, Vec<usize>, Vec<bool>, bool, Vec<ColumnMeta>);
struct CovMeta(String, TableId, u32, usize, Vec<Option<usize>>, Vec<ColumnMeta>);
enum ResolvedPlan {
    Unsupported, TableScan(TableScan), CoveringInvEq(CovMeta, String, AtomicU64), CoveringBTreeEq(CovMeta, bool, DataType, Collation, bool),
    BTreeEqLookup(TableScan, u32, bool, DataType, Collation),
}
enum CovMode<'a> { Inv(Datum), BTree(bool, bool, bool, &'a Datum, &'a Datum) }
fns! {
    fn lim_err(m: impl Into<String>) -> DbError => DbError::QueryLimitExceeded(m.into());
    fn cor(m: &str) -> DbError => DbError::Corruption(m.into());
    fn to_err() -> DbError => lim_err("query execution timeout exceeded");
    fn scan_err(n: usize) -> DbError => lim_err(format!("scan exceeded max_scan_rows ({n})"));
    fn arg_mp(a: &FastArg) -> usize => match *a { FastArg::Param(i) => i + 1, _ => 0 };
    fn is_plain_int(dt: &DataType) -> bool => matches!(dt, DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt);
    fn is_plain_uint(dt: &DataType) -> bool => matches!(dt, DataType::UnsignedTinyInt | DataType::UnsignedSmallInt | DataType::UnsignedInt | DataType::UnsignedBigInt);
    fn is_fast_pk_col(col: &ColumnDef) -> bool => is_plain_int(&col.data_type)
        || is_plain_uint(&col.data_type)
        || (matches!(col.data_type, DataType::Varchar(_) | DataType::Text) && !col.collation.normalizes_keys());
    fn cm(name: String, dt: &str) -> ColumnMeta => ColumnMeta::simple(name, dt);
    fn mk_tpl(spec: TemplateSpec) -> Option<FastReadTemplate> => Some(FastReadTemplate { spec, cache: RwLock::new(Vec::new()) });
    #[inline] fn unwrap_nested(e: &Expr) -> &Expr => { let mut cur = e; while let Expr::Nested(inner) = cur { cur = inner; } cur };
    fn sel_expr(it: &SelectItem) -> Option<(&Expr, Option<String>)> => match it {
        SelectItem::UnnamedExpr(e) => Some((e, None)), SelectItem::ExprWithAlias { expr, alias } => Some((expr, Some(ident_name(alias)))), _ => None,
    };
    fn col_for_rel(e: &Expr, rel: &str) -> Option<String> => match unwrap_nested(e) {
        Expr::Identifier(id) => Some(id.value.clone()), Expr::CompoundIdentifier(i) if i.len() == 2 && i[0].value.eq_ignore_ascii_case(rel) =>
            Some(i[1].value.clone()),
        _ => None,
    };
    fn static_usize(e: &Expr) -> Option<usize> => match unwrap_nested(e) {
        Expr::Value(v) => match &v.value { Value::Number(s, false) => s.parse().ok(), _ => None }, _ => None,
    };
    fn is_lossless(col: &ColumnDef) -> bool => !col.generated.as_ref().is_some_and(|g| !g.stored) && match &col.data_type {
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
            | DataType::UnsignedBigInt | DataType::Boolean | DataType::Date
            | DataType::DateTime | DataType::Timestamp | DataType::TimestampFsp(_) => true,
            DataType::Varchar(_) | DataType::Text => !col.collation.normalizes_keys(), _ => false,
        };
    fn lossless_pks(s: &TableSchema) -> Option<Vec<usize>> => {
        let p = s.pk_col_indices(); (!p.is_empty() && p.iter().all(|&i| is_lossless(&s.columns[i]))).then_some(p)
    };
    fn find_idx<'a>(s: &'a TableSchema, c: &str, f: impl Fn(&IndexKind) -> bool) -> Option<&'a IndexDef> => s.indexes.iter().find(|ix| {
            ix.state == IndexState::Ready
                && ix.visible
                && f(&ix.kind)
                && ix.columns.len() == 1
                && ix.columns[0].eq_ignore_ascii_case(c)
                && !ix.has_desc()
                && !ix.has_prefix()
        });
    fn rows_out(columns: &[ColumnMeta], rows: Vec<Vec<Datum>>, lsn: Lsn) -> ExecutionOutput => {
        let mut out = ExecutionOutput::empty_ok(lsn); (out.columns, out.rows) = (columns.to_vec(), rows); out
    };
    #[inline] fn eval_str<'a>(arg: &'a FastArg, p: &'a [Datum]) -> Option<&'a str> => match arg {
        FastArg::LitStr(s) => Some(s.as_str()), FastArg::Param(i) => match p.get(*i)? { Datum::String(s) => Some(s), _ => None },
        FastArg::LitInt(_) => None,
    };
    #[inline] fn eval_int(arg: &FastArg, p: &[Datum], dt: &DataType) -> Option<i64> => {
        let v = match arg {
            FastArg::LitInt(i) => *i,
            FastArg::Param(i) => match p.get(*i)? { Datum::Int64(v) => *v, Datum::UInt64(u) => i64::try_from(*u).ok()?, _ => return None },
            FastArg::LitStr(_) => return None,
        }; match dt {
            DataType::TinyInt => i8::try_from(v).ok().map(|_| v), DataType::SmallInt => i16::try_from(v).ok().map(|_| v),
            DataType::Int => i32::try_from(v).ok().map(|_| v), DataType::BigInt => Some(v), _ => None,
        }
    };
    #[inline] fn eval_uint(arg: &FastArg, p: &[Datum], dt: &DataType) -> Option<u64> => {
        let v = match arg {
            FastArg::LitInt(i) => u64::try_from(*i).ok()?,
            FastArg::Param(i) => match p.get(*i)? {
                Datum::UInt64(u) => *u,
                Datum::Int64(v) => u64::try_from(*v).ok()?,
                _ => return None,
            },
            FastArg::LitStr(_) => return None,
        };
        match dt {
            DataType::UnsignedTinyInt => u8::try_from(v).ok().map(|_| v),
            DataType::UnsignedSmallInt => u16::try_from(v).ok().map(|_| v),
            DataType::UnsignedInt => u32::try_from(v).ok().map(|_| v),
            DataType::UnsignedBigInt => Some(v),
            _ => None,
        }
    };
    #[inline] fn eval_typed(a: &FastArg, p: &[Datum], dt: &DataType) -> Option<Datum> => match dt {
        DataType::Varchar(_) | DataType::Text => eval_str(a, p).map(|s| Datum::String(s.into())),
        dt if is_plain_int(dt) => eval_int(a, p, dt).map(Datum::Int64),
        DataType::UnsignedTinyInt | DataType::UnsignedSmallInt | DataType::UnsignedInt => {
            eval_uint(a, p, dt).map(|u| Datum::Int64(u as i64))
        }
        DataType::UnsignedBigInt => eval_uint(a, p, dt).map(Datum::UInt64),
        _ => None,
    };
    fn decode_pks(rem: &[u8], pk_len: usize) -> DbResult<Vec<Datum>> => {
        let (mut r, mut pks) = (rem, Vec::with_capacity(pk_len));
        for _ in 0..pk_len { let (d, next) = cd::decode_datum_memcomparable(r)?; r = next; pks.push(d); }
        Ok(pks)
    };
    fn extract_json_col(e: &Expr, rel: &str) -> Option<String> => match unwrap_nested(e) {
        Expr::BinaryOp { left, op: ast::BinaryOperator::LongArrow, .. } => col_for_rel(left, rel),
        Expr::JsonAccess { value, .. } => col_for_rel(value, rel), Expr::Function(f) => {
            g!(ast::FunctionArguments::List(l) = &f.args); g!(Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(a0))) = l.args.first());
            match (object_name_last(&f.name).to_ascii_uppercase().as_str(), l.args.len()) {
                ("JSON_UNQUOTE", 1) => extract_json_col(a0, rel), ("JSON_EXTRACT", 2) => col_for_rel(a0, rel), _ => None,
            }
        }
        _ => None,
    };
    fn extract_arg(e: &Expr, nq: &mut usize) -> Option<FastArg> => match unwrap_nested(e) {
        Expr::Value(vw) => match &vw.value {
            Value::Placeholder(p) if p == "?" => { *nq += 1; Some(FastArg::Param(*nq - 1)) }
            Value::Placeholder(p) => p.strip_prefix('$')?.parse::<usize>().ok()?.checked_sub(1).map(FastArg::Param),
            Value::Number(s, false) => s.parse().ok().map(FastArg::LitInt), Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) =>
                Some(FastArg::LitStr(s.clone())),
            _ => None,
        }, Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr } => {
            g!(Expr::Value(vw) = unwrap_nested(expr)); g!(Value::Number(s, false) = &vw.value); format!("-{s}").parse().ok().map(FastArg::LitInt)
        }
        _ => None,
    };
    fn try_inv_kind(items: &[SelectItem], we: &Expr, rel: &str) -> Option<(FastKind, usize)> => {
        g!(Expr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } = unwrap_nested(we)); let bin = Collation::Utf8mb4Bin;
        let ec = |e| explicit_collation_conflicts(e, bin); g!(if ec(left) || ec(right) => None); let side = |je: &Expr, ve: &Expr| {
            let jcol = extract_json_col(je, rel)?; let (np, depth, uq, wc) = extract_json_path_ref(je, Some(rel), &jcol)?;
            g!(if !uq || wc || np.contains("[*]") => None); Some((jcol, np, depth, extract_arg(ve, &mut 0)?))
        }; let (jcol, np, depth, arg) = side(left, right).or_else(|| side(right, left))?;
        let mut projs = Vec::with_capacity(items.len()); for it in items {
            let (e, alias) = sel_expr(it)?;
            if let Some(cn) = col_for_rel(e, rel) { projs.push((Some(cn.clone()), alias.unwrap_or(cn))); } else if !ec(e)
                && let Some((p, _, true, false)) = extract_json_path_ref(e, Some(rel), &jcol) && p == np
            { projs.push((None, alias.unwrap_or_else(|| e.to_string()))); } else { return None; }
        }
        let mp = arg_mp(&arg); (!projs.is_empty()).then_some((FastKind::CoveringInvEq(projs, jcol, np, depth, arg), mp))
    }; pub(crate) fn compile_fast_read(parsed: &ParsedSql) -> Option<FastReadTemplate> => {
        g!([ast::Statement::Query(q)] = parsed.statements.as_slice()); g!(ast::SetExpr::Select(sel) = q.body.as_ref());
        g!([from] = sel.from.as_slice()); g!(ast::GroupByExpr::Expressions(gr, md) = &sel.group_by);
        g!(ast::TableFactor::Table { name, alias, index_directives, .. } = &from.relation);
        let bad = parsed.extended.is_some() || !index_directives.is_empty() || q.with.is_some() || q.fetch.is_some()
            || q.for_clause.is_some() || q.settings.is_some() || q.format_clause.is_some()
            || sel.distinct.is_some() || sel.having.is_some() || sel.qualify.is_some()
            || sel.top.is_some() || sel.prewhere.is_some() || sel.into.is_some() || alias.as_ref().is_some_and(|a| !a.columns.is_empty());
        let mut n = q.locks.len() + q.pipe_operators.len() + gr.len() + md.len() + from.joins.len();
        n += sel.named_window.len() + sel.lateral_views.len() + sel.cluster_by.len();
        g!(if bad || n + sel.distribute_by.len() + sel.sort_by.len() > 0 => None);
        let (db, tbl) = match name.0.as_slice() {
            [t] => (None, object_name_part(t)),
            [d, t] => {
                let db = object_name_part(d);
                g!(if db.eq_ignore_ascii_case("information_schema") => None);
                (Some(db), object_name_part(t))
            }
            _ => return None,
        }; let rel = alias.as_ref().map_or_else(|| tbl.clone(), |a| ident_name(&a.name)); let (off, lim) = match &q.limit_clause {
            None => (0, None), Some(LC::LimitOffset { limit, offset, limit_by, .. }) if limit_by.is_empty() => (
                match offset { Some(o) => static_usize(&o.value)?, None => 0 }, match limit { Some(l) => Some(static_usize(l)?), None => None },
            ), Some(LC::OffsetCommaLimit { offset, limit }) => (static_usize(offset)?, Some(static_usize(limit)?)), _ => return None,
        }; let we = sel.selection.as_ref()?; if q.order_by.is_none() && let Some((k, mp)) = try_inv_kind(&sel.projection, we, &rel) {
            return mk_tpl(TemplateSpec(db, tbl, k, off, lim, mp, rel));
        }
        let proj = if matches!(sel.projection.as_slice(), [SelectItem::Wildcard(_)]) { None } else {
            let mut cols = Vec::with_capacity(sel.projection.len());
            for it in &sel.projection { let (e, al) = sel_expr(it)?; let cn = col_for_rel(e, &rel)?; cols.push((cn.clone(), al.unwrap_or(cn))); }
            g!(if cols.is_empty() => None); Some(cols)
        }; let mut nq = 0; let (kind, mp) = match unwrap_nested(we) {
            Expr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } if q.order_by.is_none() => {
                let (wc, arg) = if let Some(c) = col_for_rel(left, &rel) {
                    (c, extract_arg(right, &mut nq)?)
                } else { (col_for_rel(right, &rel)?, extract_arg(left, &mut nq)?) }; let mp = arg_mp(&arg); (FastKind::SingleColEq(proj, wc, arg), mp)
            }
            Expr::In { expr, target: ast::InTarget::List(l), negated: false, .. }
                if q.order_by.is_none() && !l.is_empty() && l.len() <= 1024 => {
                let wc = col_for_rel(expr, &rel)?; let mut args = Vec::with_capacity(l.len()); for it in l { args.push(extract_arg(it, &mut nq)?); }
                let mp = args.iter().map(arg_mp).max().unwrap_or(0); (FastKind::PkMultiGet(proj, wc, args), mp)
            }
            Expr::Between { expr, negated: false, low, high } => {
                let wc = col_for_rel(expr, &rel)?; let rev = if let Some(ob) = &q.order_by {
                    g!(ast::OrderByKind::Expressions(oes) = &ob.kind); g!([oe] = oes.as_slice());
                    g!(if oe.options.nulls_first.is_some() => None); if let (Expr::Identifier(id), Some(cs)) = (unwrap_nested(&oe.expr), &proj) {
                        let sh = cs.iter().any(|(c, o)| { o.eq_ignore_ascii_case(&id.value) && !c.eq_ignore_ascii_case(o) }); g!(if sh => None);
                    }
                    g!(if !col_for_rel(&oe.expr, &rel)?.eq_ignore_ascii_case(&wc) => None); matches!(oe.options.sort, Some(ast::OrderBySort::Desc))
                } else { false }; let (lo, hi) = (extract_arg(low, &mut nq)?, extract_arg(high, &mut nq)?);
                let mp = arg_mp(&lo).max(arg_mp(&hi)); (FastKind::PkRangeLimit(proj, wc, lo, hi, true, rev), mp)
            }
            Expr::BinaryOp { left, op: ast::BinaryOperator::And, right } => {
                // Match `col >= lo AND col < hi`, `col >= lo AND col <= hi` (in either order or flipped operands).
                enum BoundSide { Lo(String, FastArg), Hi(String, FastArg, bool) }
                let parse_side = |e: &Expr, nq: &mut usize| -> Option<BoundSide> {
                    g!(Expr::BinaryOp { left: l, op, right: r } = unwrap_nested(e));
                    match op {
                        ast::BinaryOperator::GtEq => {
                            if let Some(c) = col_for_rel(l, &rel) { Some(BoundSide::Lo(c, extract_arg(r, nq)?)) }
                            else { let arg = extract_arg(l, nq)?; Some(BoundSide::Hi(col_for_rel(r, &rel)?, arg, true)) }
                        }
                        ast::BinaryOperator::LtEq => {
                            if let Some(c) = col_for_rel(l, &rel) { Some(BoundSide::Hi(c, extract_arg(r, nq)?, true)) }
                            else { let arg = extract_arg(l, nq)?; Some(BoundSide::Lo(col_for_rel(r, &rel)?, arg)) }
                        }
                        ast::BinaryOperator::Lt => {
                            if let Some(c) = col_for_rel(l, &rel) { Some(BoundSide::Hi(c, extract_arg(r, nq)?, false)) }
                            else { None }
                        }
                        ast::BinaryOperator::Gt => {
                            if col_for_rel(l, &rel).is_none() {
                                let arg = extract_arg(l, nq)?;
                                Some(BoundSide::Hi(col_for_rel(r, &rel)?, arg, false))
                            } else { None }
                        }
                        _ => None,
                    }
                };
                let s1 = parse_side(left, &mut nq)?;
                let s2 = parse_side(right, &mut nq)?;
                let (wc, lo, hi, hi_inc) = match (s1, s2) {
                    (BoundSide::Lo(c1, lo), BoundSide::Hi(c2, hi, inc)) if c1.eq_ignore_ascii_case(&c2) => (c1, lo, hi, inc),
                    (BoundSide::Hi(c2, hi, inc), BoundSide::Lo(c1, lo)) if c1.eq_ignore_ascii_case(&c2) => (c1, lo, hi, inc),
                    _ => return None,
                };
                let rev = if let Some(ob) = &q.order_by {
                    g!(ast::OrderByKind::Expressions(oes) = &ob.kind); g!([oe] = oes.as_slice());
                    g!(if oe.options.nulls_first.is_some() => None); if let (Expr::Identifier(id), Some(cs)) = (unwrap_nested(&oe.expr), &proj) {
                        let sh = cs.iter().any(|(c, o)| { o.eq_ignore_ascii_case(&id.value) && !c.eq_ignore_ascii_case(o) }); g!(if sh => None);
                    }
                    g!(if !col_for_rel(&oe.expr, &rel)?.eq_ignore_ascii_case(&wc) => None); matches!(oe.options.sort, Some(ast::OrderBySort::Desc))
                } else { false };
                let mp = arg_mp(&lo).max(arg_mp(&hi));
                (FastKind::PkRangeLimit(proj, wc, lo, hi, hi_inc, rev), mp)
            }
            _ => return None,
        }; mk_tpl(TemplateSpec(db, tbl, kind, off, lim, mp, rel))
    };
    fn build_proj_scan(s: &TableSchema, rel: &str, proj: &RawProj, dt: DataType) -> Option<TableScan> => {
        g!(if s.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored)) => None);
        let (mut pc, mut cols, mut need) = (Vec::new(), Vec::new(), vec![false; s.columns.len()]);
        let mut add = |ci: usize, out: String| { pc.push(ci); need[ci] = true; cols.push(crate::expr::schema_col_meta(s, ci, Some(rel), out)); };
        if let Some(list) = proj { for (c, o) in list { add(s.column_index(c)?, o.clone()); } } else {
            for (i, c) in s.columns.iter().enumerate() { if !(s.has_implicit_rowid && c.name == "_rowid") { add(i, c.name.clone()); } }
        }
        let id_pfx = pc.windows(2).all(|w| w[0] < w[1]); let (nm, tid, n) = (s.name.clone(), s.table_id, s.columns.len());
        Some(TableScan(nm, tid, dt, n, pc, need, id_pfx, cols))
    };
    fn build_table_scan(s: &TableSchema, rel: &str, proj: &RawProj, wcol: &str) -> Option<TableScan> => {
        g!(if s.primary_key.len() != 1 => None);
        let pk = &s.columns[s.pk_col_indices()[0]]; g!(if !pk.name.eq_ignore_ascii_case(wcol) || !is_fast_pk_col(pk) => None);
        build_proj_scan(s, rel, proj, pk.data_type.clone())
    };
    fn build_cov<'a>(
        s: &TableSchema, rel: &str, idx: (u32, Option<usize>), pks: &[usize], items: impl Iterator<Item = (Option<&'a str>, &'a str)>
    ) -> Option<(CovMeta, bool)> => {
        let ((iid, eq_ci), mut projs, mut cols, mut nv) = (idx, Vec::new(), Vec::new(), false); for (col_opt, out) in items {
            let Some(cn) = col_opt else { projs.push(None); cols.push(cm(out.into(), "TEXT")); continue; }; let ci = s.column_index(cn)?;
            match pks.iter().position(|&p| p == ci) {
                Some(pos) => projs.push(Some(pos)), None if eq_ci == Some(ci) => { projs.push(None); nv = true; }
                None => return None,
            }
            cols.push(crate::expr::schema_col_meta(s, ci, Some(rel), out));
        }
        Some((CovMeta(s.name.clone(), s.table_id, iid, pks.len(), projs, cols), nv))
    };
    fn resolve_plan(tpl: &FastReadTemplate, s: &TableSchema) -> Option<ResolvedPlan> => match &tpl.spec.2 {
            FastKind::SingleColEq(p, w, _) => {
                let rel = tpl.spec.6.as_str();
                if let Some(ts) = build_table_scan(s, rel, p, w) { return Some(ResolvedPlan::TableScan(ts)); }
                let idx_ci = s.column_index(w)?; let ic = &s.columns[idx_ci];
                g!(if ic.generated.as_ref().is_some_and(|g| !g.stored) => None);
                let ix = find_idx(s, w, |k| matches!(k, IndexKind::BTree))?;
                if let Some(list) = p.as_ref()
                    && let Some(pks) = lossless_pks(s)
                    && let Some((meta, nv)) = build_cov(s, rel, (ix.index_id, Some(idx_ci)), &pks, list.iter().map(|(c, o)| (Some(c.as_str()), o.as_str())))
                {
                    let norm_ok = matches!(ic.data_type, DataType::Varchar(_) | DataType::Text)
                        && ic.collation.normalizes_keys() && (!nv || !ix.is_unique);
                    if is_lossless(ic) || norm_ok {
                        return Some(ResolvedPlan::CoveringBTreeEq(meta, ix.is_unique, ic.data_type.clone(), ic.collation, nv));
                    }
                }
                let bounded = ix.is_unique || tpl.spec.4.is_some_and(|l| tpl.spec.3.saturating_add(l) <= 4096);
                let dt_ok = is_plain_int(&ic.data_type)
                    || is_plain_uint(&ic.data_type)
                    || (matches!(ic.data_type, DataType::Varchar(_) | DataType::Text) && ic.collation != Collation::GbkChineseCi);
                g!(if !bounded || !dt_ok || s.has_implicit_rowid => None);
                let ts = build_proj_scan(s, rel, p, ic.data_type.clone())?;
                Some(ResolvedPlan::BTreeEqLookup(ts, ix.index_id, ix.is_unique, ic.data_type.clone(), ic.collation))
            }
            FastKind::PkMultiGet(p, w, _) | FastKind::PkRangeLimit(p, w, ..) => build_table_scan(s, tpl.spec.6.as_str(), p, w).map(ResolvedPlan::TableScan),
            FastKind::CoveringInvEq(rp, jc, np, d, _) => {
                let pks = lossless_pks(s)?; let ix = find_idx(s, jc, |k| { matches!(k, IndexKind::Inverted(o) if path_covered(np, *d, o)) })?;
                let it = rp.iter().map(|(c, o)| (c.as_deref(), o.as_str())); let (meta, _) = build_cov(s, tpl.spec.6.as_str(), (ix.index_id, None), &pks, it)?;
                Some(ResolvedPlan::CoveringInvEq(meta, np.clone(), AtomicU64::new(0)))
            }
        };
    fn finish_table_rows<'a>(
        ts: &TableScan, raws: impl Iterator<Item = Option<&'a Bytes>>, meta: (usize, u64), opt: ScanOpt, mem: &mut FastMemGuard<'_>
    ) -> DbResult<Option<ExecutionOutput>> => {
        let ((count, raw_b), (off, lim, max_s, dl, lsn)) = (meta, opt); g!(if count > max_s => Err(scan_err(max_s)));
        mem.charge(raw_b)?; let (mut rows, mut matched) = (Vec::with_capacity(lim.unwrap_or(16).min(1024)), 0usize);
        for (i, raw) in raws.enumerate() {
            g!(if i & 63 == 0 && Instant::now() >= dl => Err(to_err())); let Some(raw) = raw else { continue; }; matched += 1; if matched > off {
                let r = cd::decode_projected_row(raw, ts.3, &ts.4, &ts.5, ts.6)?; let row = g!(some r => Ok(None));
                mem.charge(approx_row_bytes(&row))?; rows.push(row); if lim.is_some_and(|l| rows.len() >= l) { break; }
            }
        }
        Ok(Some(rows_out(&ts.7, rows, lsn)))
    };
}
afns! {
    async fn visit_covering(
        scoped: &TenantScopedStorage, meta: &CovMeta, pfx: &[u8], opt: ScanOpt, mem: &mut FastMemGuard<'_>, mode: CovMode<'_>
    ) -> DbResult<Option<ExecutionOutput>> => {
        let (off, lim, max_s, dl, lsn) = opt; let end = cd::prefix_end(pfx).unwrap();
        let cap = lim.unwrap_or(16).min(1024); let (mut rows, mut seen, mut fb) = (Vec::with_capacity(cap), 0usize, false);
        scoped.visit_puts(pfx, &end, lsn, &mut |k, v| {
            seen += 1; g!(if seen & 63 == 0 && Instant::now() >= dl => Err(to_err()));
            g!(if seen > max_s => Err(scan_err(max_s))); g!(if seen <= off => Ok(true));
            let sfx = |m| k.get(pfx.len()..).ok_or_else(|| cor(m));
            let (rem, eq_owned): (&[u8], Option<Datum>) = match &mode {
                CovMode::Inv(_) => (sfx("short inverted index key")?, None),
                CovMode::BTree(uniq, needs_v, norm_k, eq, norm) => {
                    let val = match (*needs_v, *norm_k, v.as_ref()) {
                        (false, _, _) => None,
                        (true, false, _) => Some((*eq).clone()),
                        (true, true, [1]) => Some((*norm).clone()),
                        (true, true, [2, r @ ..]) => {
                            let e = |_| cor("invalid utf8 in CI index payload");
                            Some(Datum::String(std::str::from_utf8(r).map_err(e)?.into()))
                        }
                        _ => { fb = true; return Ok(false); }
                    };
                    let r = if *uniq { v.as_ref() } else { sfx("short btree index key")? };
                    (r, val)
                }
            };
            let eq_ref: &Datum = match (&mode, &eq_owned) {
                (CovMode::Inv(eq), _) => eq,
                (_, Some(v)) => v,
                _ => &Datum::Null,
            };
            let pks = decode_pks(rem, meta.3)?;
            let proj = |p: &Option<usize>| p.map_or_else(|| eq_ref.clone(), |i| pks[i].clone());
            let row: Vec<_> = meta.4.iter().map(proj).collect();
            mem.charge(approx_row_bytes(&row))?; rows.push(row); Ok(lim.is_none_or(|l| rows.len() < l))
        }).await?; Ok((!fb).then(|| rows_out(&meta.5, rows, lsn)))
    };
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_fast_read(
        tpl: &FastReadTemplate, engine: &Arc<dyn StorageEngine>, catalog: &Arc<CatalogManager>,
        tenant_mem_reg: &TenantMemRegistry, tenant: &TenantContext, database: &str, snap_lsn: Lsn, params: &[Datum], deadline: Instant
    ) -> DbResult<Option<ExecutionOutput>> => {
        let TemplateSpec(exp_db, t_nm, kind, off, lim, min_p, _) = &tpl.spec; let (off, lim) = (*off, *lim);
        g!(if params.len() != *min_p || crate::expr::pad_char_to_full_length() => Ok(None)); let (eff_db, tid) = (exp_db.as_deref().unwrap_or(database), tenant.tenant_id);
        g!(if eff_db.eq_ignore_ascii_case("information_schema") || crate::session::has_temp_table(eff_db, t_nm) => Ok(None)); catalog.table_locks.check(tid, eff_db, t_nm, false)?;
        let max_scan = tenant.quota.max_scan_rows as usize; let (ep, clsn) = engine.tenant_catalog_meta(tid);
        g!(if max_scan == 0 || snap_lsn < clsn => Ok(None)); let entry = match tpl.cached(tid, ep, eff_db) {
            Some(e) => e, None => {
                let vw = catalog.get_view_at(tid, eff_db, t_nm, None, Some(snap_lsn)).await?; g!(if vw.is_some() => Ok(None));
                let s = catalog.get_table_arc_at(tid, eff_db, t_nm, None, Some(snap_lsn)); let s = g!(some s.await? => Ok(None));
                let plan = if s.partition.is_some() && !engine.supports_partitioned_fast_read() {
                    ResolvedPlan::Unsupported
                } else {
                    resolve_plan(tpl, &s).unwrap_or(ResolvedPlan::Unsupported)
                };
                let e = Arc::new(ResolvedCacheEntry(tid, eff_db.to_ascii_lowercase(), ep, plan));
                let mut g = tpl.cache.write().unwrap_or_else(|e| e.into_inner()); g.retain(|x| !(x.0 == tid && x.1 == e.1));
                if g.len() >= 16 { g.remove(0); }
                g.push(e.clone()); e
            }
        }; let tname = match &entry.3 {
            ResolvedPlan::Unsupported => return Ok(None), ResolvedPlan::TableScan(t) | ResolvedPlan::BTreeEqLookup(t, ..) => &t.0,
            ResolvedPlan::CoveringInvEq(m, ..) | ResolvedPlan::CoveringBTreeEq(m, ..) => &m.0,
        }; tenant.check_privilege(eff_db, Some(tname), Privilege::Select)?;
        let empty = |c: &[ColumnMeta]| Ok(Some(rows_out(c, Vec::new(), snap_lsn)));
        // Zero-allocation fast path for single-PK point SELECT (`SELECT ... WHERE pk = ?`):
        // avoids BytesMut key alloc, TenantScopedStorage clone, and FastMemGuard DashMap+Arc clones!
        if let (ResolvedPlan::TableScan(ts), FastKind::SingleColEq(_, _, arg)) = (&entry.3, kind) {
            let pk = g!(some eval_typed(arg, params, &ts.2) => Ok(None));
            g!(if lim == Some(0) || off > 0 => empty(&ts.7));
            let mut stack_k = [0u8; 24];
            let heap_k: Bytes;
            let k_slice: &[u8] = match pk {
                Datum::Int64(v) => {
                    stack_k[0] = cd::NS_TENANT;
                    stack_k[1..9].copy_from_slice(&tid.to_be_bytes());
                    stack_k[9] = cd::TENANT_NS_DATA;
                    stack_k[10..14].copy_from_slice(&ts.1.to_be_bytes());
                    stack_k[14] = cd::DATA_TAG_ROW;
                    stack_k[15] = 2u8; // MC_INT64
                    stack_k[16..24].copy_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
                    &stack_k
                }
                _ => {
                    heap_k = cd::encode_row_key(tid, ts.1, std::slice::from_ref(&pk));
                    &heap_k
                }
            };
            let raw = engine.get_raw(k_slice, snap_lsn).await?;
            let Some(raw) = raw else { return empty(&ts.7); };
            let r = cd::decode_projected_row(&raw, ts.3, &ts.4, &ts.5, ts.6)?;
            let row = g!(some r => Ok(None));
            let rb = approx_row_bytes(&row);
            if rb > tenant.quota.max_query_memory_bytes {
                return Err(DbError::QueryLimitExceeded(format!(
                    "query memory quota exceeded ({rb} > {} bytes)",
                    tenant.quota.max_query_memory_bytes
                )));
            }
            return Ok(Some(rows_out(&ts.7, vec![row], snap_lsn)));
        }
        let scoped = TenantScopedStorage::new(engine.clone(), tid); let mut mem = FastMemGuard::new(tenant, tenant_mem_reg);
        let opt = (off, lim, max_scan, deadline, snap_lsn);
        let rk = |t, v: &Datum| cd::encode_row_key(tid, t, std::slice::from_ref(v)); match (&entry.3, kind) {
            (ResolvedPlan::TableScan(ts), FastKind::SingleColEq(_, _, arg)) => {
                let pk = g!(some eval_typed(arg, params, &ts.2) => Ok(None)); g!(if lim == Some(0) || off > 0 => empty(&ts.7));
                let raw = scoped.get(&rk(ts.1, &pk), snap_lsn).await?; let it = raw.as_ref().into_iter().map(Some);
                let p_opt = (0, Some(1), max_scan, deadline, snap_lsn); finish_table_rows(ts, it, (0, 0), p_opt, &mut mem)
            }
            (ResolvedPlan::TableScan(ts), FastKind::PkMultiGet(_, _, args)) => {
                let mut keys: Vec<Bytes> = Vec::with_capacity(args.len());
                for a in args {
                    let pk = g!(some eval_typed(a, params, &ts.2) => Ok(None));
                    keys.push(rk(ts.1, &pk));
                }
                keys.sort_unstable(); keys.dedup(); g!(if keys.len() > max_scan => Err(scan_err(max_scan))); g!(if lim == Some(0) => empty(&ts.7));
                let vals = scoped.multi_get(&keys, snap_lsn).await?;
                let raw_b: u64 = vals.iter().flatten().map(|b| (b.len() + 24) as u64).sum();
                finish_table_rows(ts, vals.iter().map(|v| v.as_ref()), (0, raw_b), opt, &mut mem)
            }
            (ResolvedPlan::TableScan(ts), FastKind::PkRangeLimit(_, _, lo, hi, hi_inc, rev)) => {
                let lv = g!(some eval_typed(lo, params, &ts.2) => Ok(None)); let hv = g!(some eval_typed(hi, params, &ts.2) => Ok(None));
                let (sk, hk) = (rk(ts.1, &lv), rk(ts.1, &hv));
                let ek = if *hi_inc { g!(some cd::prefix_end(&hk) => Ok(None)) } else { hk };
                g!(if sk >= ek || lim == Some(0) => empty(&ts.7));
                let mut rows = Vec::with_capacity(lim.unwrap_or(16).min(1024));
                let (mut seen, mut fb) = (0usize, false);
                if !*rev && lim.is_none() {
                    scoped.visit_puts(&sk, &ek, snap_lsn, &mut |_k, v| {
                        seen += 1;
                        g!(if seen & 63 == 0 && Instant::now() >= deadline => Err(to_err()));
                        g!(if seen > max_scan => Err(scan_err(max_scan)));
                        g!(if seen <= off => Ok(true));
                        let Some(row) = cd::decode_projected_row(v, ts.3, &ts.4, &ts.5, ts.6)? else {
                            fb = true;
                            return Ok(false);
                        };
                        mem.charge(approx_row_bytes(&row))?;
                        rows.push(row);
                        Ok(true)
                    }).await?;
                } else {
                    const PAGE_ROWS: usize = 512;
                    let (mut cur_start, mut cur_end) = (sk.clone(), ek.clone());
                    while lim.is_none_or(|l| rows.len() < l) {
                        g!(if Instant::now() >= deadline => Err(to_err()));
                        let rem_scan = max_scan.saturating_add(1).saturating_sub(seen);
                        g!(if rem_scan == 0 => Err(scan_err(max_scan)));
                        let want = lim.map_or(rem_scan, |l| off.saturating_add(l).saturating_sub(seen).min(rem_scan));
                        let chunk = want.min(PAGE_ROWS);
                        if chunk == 0 { break; }
                        let kvs = scoped.scan_ordered(&cur_start, &cur_end, snap_lsn, Some(chunk), *rev).await?;
                        if kvs.is_empty() { break; }
                        let got = kvs.len();
                        let last_k = kvs.last().unwrap().0.clone();
                        for (i, (_, v)) in kvs.iter().enumerate() {
                            seen += 1;
                            g!(if i & 63 == 0 && Instant::now() >= deadline => Err(to_err()));
                            g!(if seen > max_scan => Err(scan_err(max_scan)));
                            if seen <= off { continue; }
                            let Some(row) = cd::decode_projected_row(v, ts.3, &ts.4, &ts.5, ts.6)? else {
                                fb = true;
                                break;
                            };
                            mem.charge(approx_row_bytes(&row))?;
                            rows.push(row);
                            if lim.is_some_and(|l| rows.len() >= l) { break; }
                        }
                        if fb || got < chunk { break; }
                        if *rev {
                            if last_k <= sk { break; }
                            cur_end = last_k;
                        } else {
                            let mut next = last_k.to_vec();
                            next.push(0);
                            cur_start = Bytes::from(next);
                            if cur_start >= ek { break; }
                        }
                    }
                }
                Ok((!fb).then(|| rows_out(&ts.7, rows, snap_lsn)))
            }
            (ResolvedPlan::BTreeEqLookup(ts, iid, uq, ct, cl), FastKind::SingleColEq(.., arg)) => {
                let eq = g!(some eval_typed(arg, params, ct) => Ok(None)); g!(if lim == Some(0) => empty(&ts.7));
                let nk = cl.normalizes_keys(); let norm_o = nk.then(|| normalize_datum_for_collation(&eq, *cl));
                let norm = norm_o.as_ref().unwrap_or(&eq); let mut sb = BytesMut::with_capacity(48);
                sb.extend_from_slice(&cd::encode_index_prefix(tid, ts.1, *iid)); cd::encode_datum_memcomparable(norm, &mut sb);
                let pfx = sb.freeze(); let end = g!(some cd::prefix_end(&pfx) => Ok(None));
                let lcap = max_scan.saturating_add(1);
                let cap = if *uq { 1 } else { lim.map_or(lcap, |l| off.saturating_add(l).min(lcap)) };
                let kvs = scoped.scan_ordered(&pfx, &end, snap_lsn, Some(cap), false).await?;
                g!(if kvs.len() > max_scan => Err(scan_err(max_scan)));
                if kvs.len() <= off { return empty(&ts.7); }
                let mut rks = Vec::with_capacity(kvs.len() - off);
                for (k, v) in &kvs[off..] {
                    let epk = if *uq { v.as_ref() } else { k.get(pfx.len()..).ok_or_else(|| cor("short btree index key"))? };
                    rks.push(cd::encode_row_key_from_pk_bytes(tid, ts.1, epk));
                }
                let vals = scoped.multi_get(&rks, snap_lsn).await?;
                let raw_b: u64 = vals.iter().flatten().map(|b| (b.len() + 24) as u64).sum();
                let r_opt = (0, lim, max_scan, deadline, snap_lsn);
                finish_table_rows(ts, vals.iter().map(|v| v.as_ref()), (kvs.len(), raw_b), r_opt, &mut mem)
            }
            (ResolvedPlan::CoveringInvEq(m, np, cpid), FastKind::CoveringInvEq(.., arg)) => {
                let eq_s = g!(some eval_str(arg, params) => Ok(None)); let tr = eq_s.trim();
                let non_s = matches!(tr, "true" | "false" | "null") || tr.starts_with(['{', '[']);
                g!(if non_s || tr.parse::<f64>().is_ok() => Ok(None)); g!(if lim == Some(0) => empty(&m.5)); let pid = match cpid.load(Acquire) {
                    c @ 1.. => (c - 1) as u32, 0 => {
                        let p = catalog.lookup_path_id_at(tid, m.1, m.2, np, None, Some(snap_lsn)); let p = g!(some p.await? => empty(&m.5));
                        cpid.store(u64::from(p) + 1, Release); p
                    }
                }; let cv = CanonicalJsonVal::String(eq_s.to_owned());
                let pfx = cd::encode_inverted_val_prefix(tid, m.1, m.2, pid, &cv); let md = CovMode::Inv(Datum::String(eq_s.into()));
                visit_covering(&scoped, m, &pfx, opt, &mut mem, md).await
            }
            (ResolvedPlan::CoveringBTreeEq(m, uq, ct, cl, nv), FastKind::SingleColEq(.., arg)) => {
                let eq = g!(some eval_typed(arg, params, ct) => Ok(None)); g!(if lim == Some(0) => empty(&m.5));
                let nk = cl.normalizes_keys(); let norm_o = nk.then(|| normalize_datum_for_collation(&eq, *cl));
                let norm = norm_o.as_ref().unwrap_or(&eq); let mut sb = BytesMut::with_capacity(48);
                sb.extend_from_slice(&cd::encode_index_prefix(tid, m.1, m.2)); cd::encode_datum_memcomparable(norm, &mut sb);
                let mode = CovMode::BTree(*uq, *nv, nk, &eq, norm); visit_covering(&scoped, m, &sb.freeze(), opt, &mut mem, mode).await
            }
            _ => Ok(None),
        }
    };
}

/// 0/1-hop linearizable leader-lease PK point lookup bypassing Meta TSO when the
/// `FastReadTemplate` already has a cached `ResolvedPlan::TableScan` for `SingleColEq`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_fast_lease_point_read(
    tpl: &FastReadTemplate,
    engine: &Arc<dyn StorageEngine>,
    catalog: &Arc<CatalogManager>,
    tenant_mem_reg: &TenantMemRegistry,
    tenant: &TenantContext,
    database: &str,
    min_lsn: Option<Lsn>,
    params: &[Datum],
    deadline: Instant,
) -> DbResult<Option<ExecutionOutput>> {
    let TemplateSpec(exp_db, t_nm, kind, off, lim, min_p, _) = &tpl.spec;
    let FastKind::SingleColEq(_, _, arg) = kind else {
        return Ok(None);
    };
    if params.len() != *min_p || *off > 0 || *lim == Some(0) || crate::expr::pad_char_to_full_length() {
        return Ok(None);
    }
    let (eff_db, tid) = (exp_db.as_deref().unwrap_or(database), tenant.tenant_id);
    if eff_db.eq_ignore_ascii_case("information_schema")
        || crate::session::has_temp_table(eff_db, t_nm)
    {
        return Ok(None);
    }
    let max_scan = tenant.quota.max_scan_rows as usize;
    if max_scan == 0 {
        return Ok(None);
    }
    let (ep, _) = engine.tenant_catalog_meta(tid);
    if ep == 0 {
        return Ok(None);
    }
    let Some(entry) = tpl.cached(tid, ep, eff_db) else {
        return Ok(None);
    };
    let ResolvedPlan::TableScan(ts) = &entry.3 else {
        return Ok(None);
    };
    catalog.table_locks.check(tid, eff_db, t_nm, false)?;
    tenant.check_privilege(eff_db, Some(&ts.0), Privilege::Select)?;
    let Some(pk) = eval_typed(arg, params, &ts.2) else {
        return Ok(None);
    };
    let rk = cd::encode_row_key(tid, ts.1, std::slice::from_ref(&pk));
    let Some((read_ts, raw)) = engine.try_fast_lease_point_get(&rk, ep, min_lsn).await? else {
        return Ok(None);
    };
    let mut mem = FastMemGuard::new(tenant, tenant_mem_reg);
    let it = raw.as_ref().into_iter().map(Some);
    let p_opt = (0, Some(1), max_scan, deadline, read_ts);
    finish_table_rows(ts, it, (0, 0), p_opt, &mut mem)
}

/// 0/1-hop linearizable leader-lease single-partition PK range LIMIT scan bypassing Meta TSO
/// when `FastReadTemplate` already has a cached `ResolvedPlan::TableScan` for `PkRangeLimit`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_fast_lease_range_read(
    tpl: &FastReadTemplate,
    engine: &Arc<dyn StorageEngine>,
    catalog: &Arc<CatalogManager>,
    tenant_mem_reg: &TenantMemRegistry,
    tenant: &TenantContext,
    database: &str,
    min_lsn: Option<Lsn>,
    params: &[Datum],
    deadline: Instant,
) -> DbResult<Option<ExecutionOutput>> {
    let TemplateSpec(exp_db, t_nm, kind, off, lim, min_p, _) = &tpl.spec;
    let FastKind::PkRangeLimit(_, _, lo, hi, hi_inc, rev) = kind else {
        return Ok(None);
    };
    let Some(limit) = (*lim).filter(|&l| (1..=1024).contains(&l)) else {
        return Ok(None);
    };
    if params.len() != *min_p || *off > 0 || crate::expr::pad_char_to_full_length() {
        return Ok(None);
    }
    let (eff_db, tid) = (exp_db.as_deref().unwrap_or(database), tenant.tenant_id);
    if eff_db.eq_ignore_ascii_case("information_schema")
        || crate::session::has_temp_table(eff_db, t_nm)
    {
        return Ok(None);
    }
    let max_scan = tenant.quota.max_scan_rows as usize;
    if max_scan == 0 || limit > max_scan {
        return Ok(None);
    }
    let (ep, _) = engine.tenant_catalog_meta(tid);
    if ep == 0 {
        return Ok(None);
    }
    let Some(entry) = tpl.cached(tid, ep, eff_db) else {
        return Ok(None);
    };
    let ResolvedPlan::TableScan(ts) = &entry.3 else {
        return Ok(None);
    };
    catalog.table_locks.check(tid, eff_db, t_nm, false)?;
    tenant.check_privilege(eff_db, Some(&ts.0), Privilege::Select)?;
    let Some(lv) = eval_typed(lo, params, &ts.2) else {
        return Ok(None);
    };
    let Some(hv) = eval_typed(hi, params, &ts.2) else {
        return Ok(None);
    };
    let sk = cd::encode_row_key(tid, ts.1, std::slice::from_ref(&lv));
    let hk = cd::encode_row_key(tid, ts.1, std::slice::from_ref(&hv));
    let ek = if *hi_inc {
        let Some(pe) = cd::prefix_end(&hk) else {
            return Ok(None);
        };
        pe
    } else {
        hk
    };
    if sk >= ek {
        return Ok(None);
    }
    let mask_opt = ts.5.iter().any(|&b| !b).then_some(ts.5.as_slice());
    let Some((read_ts, kvs)) = engine
        .try_fast_lease_range_limit(&sk, &ek, limit, *rev, mask_opt, ep, min_lsn)
        .await?
    else {
        return Ok(None);
    };
    let mut mem = FastMemGuard::new(tenant, tenant_mem_reg);
    let mut rows = Vec::with_capacity(kvs.len());
    for (i, (_, v)) in kvs.iter().enumerate() {
        if i & 63 == 0 && Instant::now() >= deadline {
            return Err(to_err());
        }
        let Some(row) = cd::decode_projected_row(v, ts.3, &ts.4, &ts.5, ts.6)? else {
            return Ok(None);
        };
        mem.charge(approx_row_bytes(&row))?;
        rows.push(row);
    }
    Ok(Some(rows_out(&ts.7, rows, read_ts)))
}
