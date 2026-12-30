//! Network-free Distributed SQL & 2PC Planner + Shared Compiled Point-SQL Cache (P2 + P3).
use crate::executor::resolve_db_and_table;
use crate::expr::{self as ex, RowScope, ident_name, object_name_last};
use crate::parser::{self as ps, ExtendedCommand as Ec, ParsedPartitionClause, format_mysql_node as fmt_sql};
use crate::partial_agg::{PartialAggItem, PartialAggOp as Ao, PartialAggPlan};
use crate::planner::{self as pln, AccessPath, LogicalScan, comparison_key};
use crate::row_io::{self as rio, cast_column, parse_single_expr};
use bytes::Bytes;
use moka::sync::Cache;
use simpledb_catalog::{ColumnDef, GlobalCatalogCache, GlobalTableMeta, IndexDef, PartitionPlacement, PartitionSpec, TableSchema};
use simpledb_common::{Collation, Datum, DbError, DbResult, Row, codec};
use sqlparser::ast::{
    self as a, BinaryOperator as Op, Expr as E, FunctionArg::Unnamed as Un, FunctionArgExpr as Fa,
    JoinConstraint::On, JoinOperator as Jo, SelectItem as Si, SetExpr as Se, Statement as St,
    TableFactor as Tf, Value as V, Visit, visit_expressions, visit_relations,
};
use std::collections::BTreeSet;
use std::ops::Bound::{self, Excluded as Exc, Included as Inc, Unbounded as Unb};
use std::ops::ControlFlow::{self, Break, Continue};
use std::sync::{Arc, OnceLock};
type Meta = Arc<GlobalTableMeta>;
type CacheMap = Cache<String, (Arc<St>, Option<Arc<CompiledPointSql>>)>;
type Ctx<'a> = (&'a str, &'a str, &'a GlobalCatalogCache);
const MAX_CACHED_SQL_BYTES: usize = 16_384;
macro_rules! g {
    (r $c:expr => $v:expr) => { if $c { return $v; } }; (e $c:expr => $v:expr) => { if $c { return Err($v); } };
    (s $e:expr => $v:expr) => { match $e { Some(x) => x, None => return $v } };
    (p $e:expr, $p:pat => $r:expr; $d:expr) => { match $e { $p => $r, _ => return $d } };
    (b $c:expr => $t:expr; $f:expr) => { if $c { $t } else { $f } };
    (m $($t:ident)::+ => $($f:ident $(: $v:expr)?),* $(,)?) => { $($t)::+ { $($f $(: $v)?),* } };
    (md $($t:ident)::+ => $($f:ident $(: $v:expr)?),+ ; $r:expr) => { $($t)::+ { $($f $(: $v)?,)+ ..$r } };
}
macro_rules! fns {
    ($($(#[$m:meta])* $v:vis fn $n:ident ($($p:tt)*) $(-> $r:ty)? => $b:expr;)*) => {
        $($(#[$m])* $v fn $n($($p)*) $(-> $r)? { $b })*
    };
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShuffleJoinType { Inner, Left, Right, Cross }
#[derive(Debug, Clone, Default)]
pub struct SortLimit {
    pub access: Option<AccessPath>, pub collations: Vec<Collation>, pub distinct: bool, pub hidden: usize,
    pub hidden_pk: usize, pub lock_for_update: bool, pub lock_for_share: bool, pub order_by: Vec<(String, bool)>,
    pub nulls_first: Vec<Option<bool>>, pub limit: Option<usize>, pub offset: usize,
    /// Verified by planner (post-alias-rewrite, left-table qualifier check, ASC, NULLS FIRST/default):
    /// true iff leading ORDER BY strictly equals the single RANGE partition column.
    pub order_by_safe_part: bool,
    /// Verified by planner: true iff leading ORDER BY strictly equals `left.primary_key[0]` with
    /// binary/numeric storage order (no CI/PAD collation inversion) and no alias shadowing.
    pub order_by_safe_pk: bool,
}
impl SortLimit {
    pub fn index_read(&self) -> Option<(&IndexDef, &[Datum])> {
        let (i, p) = g!(p self.access.as_ref()?, AccessPath::IndexScan { index: i, eq_prefix: p,.. } => (i, p); None);
        (!p.is_empty() && p.len() == i.columns.len() && !p.iter().any(Datum::is_null)).then_some((i, p.as_slice()))
    }
}
#[derive(Debug, Clone)]
pub enum DistributedPlan {
    CreatePartitionedTable { db: String, table_name: String, base_create_sql: String, parsed_partition: ParsedPartitionClause, if_not_exists: bool },
    DropPartitionedTable { meta: Meta, if_exists: bool }, CreateGlobalIndex { meta: Meta, unique: bool, index_name: String, columns: Vec<String> },
    SplitPartition { meta: Meta, target_partition: String, split_at: Datum, left_name: String, right_name: String, target_cell: Option<String> },
    ShowPartitions { meta: Meta }, ExplainDistributed { plan_summary: Vec<(String, String)>, referenced_tables: Vec<(String, String)> },
    DistributedSelect { meta: Meta, targets: Vec<PartitionPlacement>, sql: String, params: Vec<Datum>, sl: SortLimit },
    DistributedWindow { meta: Meta, targets: Vec<PartitionPlacement>, sql: String, params: Vec<Datum>, sl: SortLimit },
    TwoStageAgg { meta: Meta, targets: Vec<PartitionPlacement>, partial_plan: PartialAggPlan }, DistributedJoin {
        left_meta: Meta, right_meta: Option<Meta>, right_unpart: Option<(String, String)>, targets: Vec<PartitionPlacement>,
        left_alias: String, right_alias: String, left_join_col: String, right_join_col: String,
        join_type: ShuffleJoinType, sql: String, params: Vec<Datum>, sl: SortLimit, colocated: bool,
    }, DistributedInsert { meta: Meta, per_partition_rows: Vec<(u32, Row)>, ignore: bool },
    DistributedUpsert {
        meta: Meta, per_partition_rows: Vec<(u32, Row)>, replace_into: bool,
        on_dup_sql: Option<String>, row_alias: Option<String>, col_aliases: Option<Vec<String>>,
    },
    DistributedInsertSelect {
        meta: Meta, target_cols: Vec<usize>, source_plan: Box<DistributedPlan>,
        ignore: bool, replace_into: bool, on_dup_sql: Option<String>,
        row_alias: Option<String>, col_aliases: Option<Vec<String>>,
    },
    DistributedDml { meta: Meta, targets: Vec<PartitionPlacement>, pk_logical_key: Option<Bytes>, sql: String, params: Vec<Datum>, is_delete: bool },
    DistributedLimitedDml {
        meta: Meta, targets: Vec<PartitionPlacement>, is_delete: bool, where_sql: Option<String>,
        order_by_sql: Vec<(String, bool, Option<bool>)>, limit: Option<usize>, assignments_sql: Option<String>,
    },
    TruncatePartitionedTable { meta: Meta },
    AlterPartitionedTable { meta: Meta, sql: String },
    Relational { root: Box<crate::rel_plan::RelPlan>, referenced_tables: Vec<(String, String)>, has_unpart_table: bool },
}
impl DistributedPlan {
    pub fn describe(&self) -> Vec<(String, String)> { describe_plan(self) }
    /// R2-SEC-1: Tables referenced by this plan, used for `EXPLAIN DISTRIBUTED` RBAC checks.
    pub fn referenced_tables(&self) -> Vec<(String, String)> { ref_tables(self) }
}
pub(crate) enum FastSetVal { Param(usize), Const(Datum) }
pub(crate) enum PointOp {
    Select { proj: Option<Vec<Option<String>>>, limit: Option<usize>, offset: usize }, Update { fast_set: Option<(String, FastSetVal, i8)> }, Delete,
}
pub(crate) struct CompiledPointSql { pub db: Option<String>, pub table: String, pub col: String, pub param_idx: usize, pub op: PointOp }
fns! {
fn ieq(a: &str, b: &str) -> bool => a.eq_ignore_ascii_case(b);
fn unsup(m: impl Into<String>) -> DbError => DbError::Unsupported(m.into());
fn expr_col_name(e: &E) -> String => col_id_bare(e).unwrap_or_else(|| e.to_string());
fn all_pl(s: &PartitionSpec) -> Vec<PartitionPlacement> => s.all_active_placements().into_iter().cloned().collect();
fn need_spec(s: &TableSchema) -> DbResult<&PartitionSpec> => s.partition.as_ref().ok_or_else(|| DbError::Internal("missing partition spec".into()));
fn fwd_sql(raw: &str, ps: &[Datum], bound: &St) -> (String, Vec<Datum>) =>
    g!(b ps.is_empty() => (fmt_sql(bound), Vec::new()); (raw.into(), ps.to_vec()));
fn c_chk(c: Ctx<'_>, db: &str, tbl: &str) -> DbResult<Option<Meta>> => (check_not_internal_gidx(tbl)?, Ok(c.2.get_cached(c.0, db, tbl))).1;
fn c_req(c: Ctx<'_>, db: Option<&str>, tbl: &str) -> DbResult<Meta> =>
    c_chk(c, db.unwrap_or(c.1), tbl)?.ok_or_else(|| DbError::TableNotFound(tbl.into()));
fn c_res(c: Ctx<'_>, name: &a::ObjectName) -> DbResult<(String, String, Option<Meta>)> => {
    let (db, tbl) = resolve_db_and_table(c.1, name)?; Ok((db.to_string(), tbl.clone(), c_chk(c, &db, &tbl)?))
};
fn proj_expr(it: &Si) -> Option<&E> => match it {
    Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e, .. }
    | Si::ExprWithAliases { expr: e, .. } => Some(e), _ => None,
};
pub(crate) fn delete_from(d: &a::Delete) -> &[a::TableWithJoins] => match &d.from { a::FromTable::WithFromKeyword(v) | a::FromTable::WithoutKeyword(v) => v };
fn tbl_ref(tf: &Tf) -> Option<(&a::ObjectName, Option<&str>)> => match tf {
    Tf::Table { name: n, alias: a, .. } => Some((n, a.as_ref().map(|x| x.name.value.as_str()))), _ => None,
};
fn eq_bin(e: &E) -> Option<(&E, &E)> => g!(p strip_nested(e), E::BinaryOp { left, op: Op::Eq, right } => Some((left.as_ref(), right.as_ref())); None);
fn col_match_rel(e: &E, rel: &str) -> Option<String> => match strip_nested(e) {
    E::Identifier(id) => Some(ident_name(id)), E::CompoundIdentifier(v) if v.len() == 2 && (rel.is_empty() || ieq(&ident_name(&v[0]), rel)) =>
        Some(ident_name(&v[1])),
    _ => None,
};
pub(crate) fn eval_const(e: &E) -> DbResult<Datum> => ex::eval_expr(e, &[], &RowScope::default());
pub(crate) fn strip_nested(e: &E) -> &E => match e { E::Nested(i) => strip_nested(i), _ => e };
pub(crate) fn col_id_bare(e: &E) -> Option<String> => match strip_nested(e) {
    E::Identifier(i) => Some(ident_name(i)), E::CompoundIdentifier(v) => v.last().map(ident_name), _ => None,
};
pub(crate) fn shared_sql_cache() -> &'static CacheMap => {
    static C: OnceLock<CacheMap> = OnceLock::new();
    C.get_or_init(|| Cache::new(4096))
};
fn has_unsup_sel_clause(q: &a::Query, sel: &a::Select) -> bool => q.fetch.is_some() || sel.qualify.is_some() || sel.top.is_some()
    || !matches!(&sel.group_by, a::GroupByExpr::Expressions(_, m) if m.is_empty());
pub(crate) fn query_has_agg(sel: &a::Select) -> bool => sel.projection.iter().filter_map(proj_expr).any(ex::expr_contains_agg)
    || sel.having.as_ref().is_some_and(ex::expr_contains_agg) || !matches!(sel.group_by, a::GroupByExpr::Expressions(ref v, _) if v.is_empty());
/// Guard for the single-key `CompiledPointSql` fast path (called by `compile_point` and `dist_cell.rs`).
/// General multi-partition DML (`ORDER BY`/`LIMIT`/`ON DUPLICATE KEY UPDATE`/`REPLACE`) is handled by
/// `plan_inner` -> `DistributedUpsert` / `DistributedLimitedDml` / `DistributedInsertSelect`.
pub(crate) fn check_write_shape(stmt: &St) -> DbResult<()> => {
    g!(e match stmt {
        St::Update(u) => u.limit.is_some() || !u.order_by.is_empty() || !u.table.joins.is_empty() || u.from.is_some() || u.returning.is_some(),
        St::Delete(d) => d.limit.is_some() || !d.order_by.is_empty() || d.using.is_some()
            || d.returning.is_some() || !d.tables.is_empty() || delete_from(d).len() != 1 || !delete_from(d)[0].joins.is_empty(),
        St::Insert(i) => i.replace_into || i.on.is_some() || i.returning.is_some() || i.or.is_some(), _ => false,
    } => unsup(concat!("unsupported distributed write clause ", "(ORDER BY, LIMIT, JOIN, RETURNING, REPLACE or upsert)"))); Ok(())
};
pub(crate) fn get_or_cache_stmt(sql: &str, cacheable: bool) -> DbResult<(Arc<St>, Option<Arc<CompiledPointSql>>)> => {
    let can = cacheable && sql.len() <= MAX_CACHED_SQL_BYTES;
    if can && let Some(h) = shared_sql_cache().get(sql) { return Ok(h); }
    let parsed = ps::parse_mysql_sql(sql)?;
    let allow_ins = can && parsed.extended.is_none() && parsed.partition_clause.is_none() && parsed.extended_partition.is_none() && parsed.statements.len() == 1;
    let arc = Arc::new(parsed.statements.into_iter().next().ok_or_else(|| DbError::SyntaxError("empty SQL".into()))?);
    Ok((arc.clone(), allow_ins.then(|| cache_insert(sql, arc)).flatten()))
};
pub(crate) fn check_parsed_not_internal_gidx(parsed: &ps::ParsedSql) -> DbResult<()> => {
    if let Some(Ec::ShowIndexes { table, .. } | Ec::RenameIndex { table, .. } | Ec::ShowPartitions { table, .. }
        | Ec::SplitPartition { table, .. } | Ec::CreateGlobalIndex { table, .. }) = &parsed.extended
    { check_not_internal_gidx(table)?; }
    match &parsed.extra_command {
        Some(
            ps::ExtraCommand::AlterTableKeys { table, .. }
            | ps::ExtraCommand::AlterTableConvertCharset { table, .. }
            | ps::ExtraCommand::AlterTableIndexVisibility { table, .. }
            | ps::ExtraCommand::AlterTableTruncatePartition { table, .. }
            | ps::ExtraCommand::AlterTableDropPartition { table, .. }
            | ps::ExtraCommand::AlterTableAddPartition { table, .. }
        ) => check_not_internal_gidx(table)?,
        Some(ps::ExtraCommand::AnalyzeTables { tables }) => {
            tables.iter().try_for_each(|(_, t)| check_not_internal_gidx(t))?;
        }
        _ => {}
    }
    parsed.statements.iter().try_for_each(|stmt| {
        let chk = |n: &a::ObjectName| check_not_internal_gidx(&object_name_last(n)); match stmt {
            St::RenameTable(rs) => rs.iter().try_for_each(|r| { chk(&r.old_name)?; chk(&r.new_name) })?,
            St::Drop { names, table, .. } => { names.iter().try_for_each(chk)?; table.as_ref().map_or(Ok(()), chk)?; }
            St::CreateTrigger(ct) => chk(&ct.table_name)?, St::ShowCreate { obj_name, .. } => chk(obj_name)?,
            St::CreateIndex(ci) => chk(&ci.table_name)?, St::Truncate(tr) => tr.table_names.iter().try_for_each(|t| chk(&t.name))?,
            St::Analyze(an) => an.table_name.as_ref().map_or(Ok(()), chk)?,
            St::LockTables { tables } => tables.iter().try_for_each(|tb| check_not_internal_gidx(&tb.table.value))?,
            St::CreateTable(ct) => {
                chk(&ct.name)?;
                if let Some(like_kind) = &ct.like {
                    let src = match like_kind {
                        a::CreateTableLikeKind::Plain(l) | a::CreateTableLikeKind::Parenthesized(l) => &l.name,
                    };
                    chk(src)?;
                }
                for col in &ct.columns {
                    for opt in &col.options {
                        if let a::ColumnOption::ForeignKey(fk) = &opt.option { chk(&fk.foreign_table)?; }
                    }
                }
                for con in &ct.constraints {
                    if let a::TableConstraint::ForeignKey(fk) = con { chk(&fk.foreign_table)?; }
                }
            }
            St::AlterTable(at) => {
                chk(&at.name)?; for op in &at.operations {
                    match op {
                        a::AlterTableOperation::RenameTable {
                            table_name: a::RenameTableNameKind::As(n) | a::RenameTableNameKind::To(n),
                        } => chk(n)?,
                        a::AlterTableOperation::AddColumn { column_def, .. } => {
                            for opt in &column_def.options {
                                if let a::ColumnOption::ForeignKey(fk) = &opt.option { chk(&fk.foreign_table)?; }
                            }
                        }
                        a::AlterTableOperation::AddConstraint { constraint: a::TableConstraint::ForeignKey(fk), .. } => {
                            chk(&fk.foreign_table)?;
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        let f = |n: &a::ObjectName| match chk(n) { Err(e) => Break(e), Ok(()) => Continue(()) };
        if let Break(e) = visit_relations(stmt, f) { Err(e) } else { Ok(()) }
    })
};
pub(crate) fn extract_equi_join_cols(e: &E, la: &str, ra: &str) -> Option<(String, String)> => {
    let (l, r) = eq_bin(e)?;
    let sc = |x: &E| match x { E::CompoundIdentifier(v) if v.len() == 2 => Some((ident_name(&v[0]), ident_name(&v[1]))), _ => None };
    let ((a1, c1), (a2, c2)) = (sc(l)?, sc(r)?);
    g!(b ieq(&a1, la) && ieq(&a2, ra) => Some((c1, c2)); g!(b ieq(&a1, ra) && ieq(&a2, la) => Some((c2, c1)); None))
};
pub(crate) fn extract_limit_offset(q: &a::Query) -> DbResult<(Option<usize>, usize)> => {
    let ev = crate::executor::eval_strict_limit; let (mut lim, off) = match q.limit_clause.as_ref() {
        Some(a::LimitClause::LimitOffset { limit, offset, .. }) => (
            limit.as_ref().map(|l| ev(l, "LIMIT")).transpose()?, offset.as_ref().map(|o| ev(&o.value, "OFFSET")).transpose()?.unwrap_or(0),
        ), Some(a::LimitClause::OffsetCommaLimit { offset, limit }) => { (Some(ev(limit, "LIMIT")?), ev(offset, "OFFSET")?) }
        None => (None, 0),
    }; if let Some(fetch) = &q.fetch {
        g!(e fetch.with_ties || fetch.percent => unsup("FETCH ... WITH TIES / PERCENT is not supported"));
        let n = fetch.quantity.as_ref().map_or(Ok(1), |e| ev(e, "FETCH"))?; lim = Some(lim.map_or(n, |l| l.min(n)));
    }
    Ok((lim, off))
};
pub(crate) fn parse_agg_op(f: &a::Function) -> Option<Ao> => {
    let l = g!(p &f.args, a::FunctionArguments::List(l) => l; None); g!(r f.over.is_some() || f.filter.is_some() || l.args.len() != 1 => None);
    let d = matches!(l.duplicate_treatment, Some(a::DuplicateTreatment::Distinct));
    match (object_name_last(&f.name).to_ascii_uppercase().as_str(), &l.args[0]) {
        ("COUNT", Un(Fa::Wildcard | Fa::QualifiedWildcard(_))) if !d => Some(Ao::CountStar), (op, Un(Fa::Expr(e))) => match (op, fmt_sql(e)) {
            ("COUNT", expr_sql) => Some(g!(m Ao::CountExpr => expr_sql, distinct: d)),
            ("SUM", expr_sql) => Some(g!(m Ao::Sum => expr_sql, distinct: d)), ("AVG", expr_sql) => Some(g!(m Ao::Avg => expr_sql, distinct: d)),
            ("MIN", expr_sql) if !d => Some(Ao::Min { expr_sql }), ("MAX", expr_sql) if !d => Some(Ao::Max { expr_sql }),
            ("BIT_AND", expr_sql) if !d => Some(Ao::BitAnd { expr_sql }),
            ("BIT_OR", expr_sql) if !d => Some(Ao::BitOr { expr_sql }),
            ("BIT_XOR", expr_sql) if !d => Some(Ao::BitXor { expr_sql }),
            ("GROUP_CONCAT", expr_sql) => {
                let mut sep = ",".to_string();
                for cl in &l.clauses {
                    match cl {
                        a::FunctionArgumentClause::Separator(vw) => {
                            sep = match &vw.value {
                                V::SingleQuotedString(s) | V::DoubleQuotedString(s) => s.clone(),
                                _ => vw.value.to_string(),
                            };
                        }
                        a::FunctionArgumentClause::OrderBy(_) => return None,
                        _ => return None,
                    }
                }
                Some(Ao::GroupConcat { expr_sql, distinct: d, separator: sep })
            }
            _ => None,
        }, _ => None,
    }
};
fn describe_plan(p: &DistributedPlan) -> Vec<(String, String)> => {
    use DistributedPlan as P;
    fn tn(m: &GlobalTableMeta) -> &str { m.schema.name.as_str() }
    let sh = |m: &GlobalTableMeta, n: usize| format!("{} ({n} shards)", tn(m)); let (pt, detail) = match p {
        P::CreatePartitionedTable { table_name: t, parsed_partition: p, .. } => ("CreatePartitionedTable", format!("{t} ({:?})", p.kind)),
        P::DropPartitionedTable { meta, .. } => ("DropPartitionedTable", tn(meta).into()),
        P::CreateGlobalIndex { meta, index_name: i, columns: c, unique: u } =>
            ("CreateGlobalIndex", format!("{}.{i} unique={u} ({})", tn(meta), c.join(","))),
        P::SplitPartition { meta, target_partition: p, split_at: s, left_name: l, right_name: r,
            .. } => ("GenerationSplit", format!("{}.{p} at {s:?} -> {l},{r}", tn(meta))),
        P::ShowPartitions { meta } => ("ShowPartitions", tn(meta).into()), P::ExplainDistributed { plan_summary, .. } => return plan_summary.clone(),
        P::DistributedSelect { meta, targets: t, sl, .. } => match sl.index_read() {
            Some((i, k)) => (g!(b i.is_global => "GlobalIndexLookup"; "LocalIndexLookup"),
                format!("{}.{} equality columns={}", tn(meta), i.name, k.len())),
            None if t.len() == 1 => ("SinglePartitionRead (Pruned)", format!("{} -> {} ({})", tn(meta), t[0].name, t[0].cell_id)),
            None => ("ScatterGatherSelect", format!("{} ({} shards, limit={:?})", tn(meta), t.len(), sl.limit)),
        }, P::DistributedWindow { meta, targets: t, sl, .. } => ("DistributedWindowSelect",
            format!("{} ({} shards, limit={:?})", tn(meta), t.len(), sl.limit)),
        P::TwoStageAgg { meta, targets: t, partial_plan: p } => ("TwoStagePartialFinalAgg",
            format!("{} ({} shards, {} aggs)", tn(meta), t.len(), p.agg_items.len())),
        P::DistributedJoin { left_meta: l, right_meta: r, targets: t, left_join_col: lc, right_join_col: rc, colocated, sql, .. } => g!(b *colocated =>
            ("ColocatedPartitionWiseJoin", format!("{} JOIN {} ({} shards)", tn(l), r.as_deref().map_or("", tn), t.len()));
            (g!(b sql.to_ascii_uppercase().contains("GROUP BY") => "RouterGroupedHashJoin"; "RouterHashShuffleJoin"),
                format!("{} JOIN {} ON {lc}={rc}", tn(l), r.as_deref().map_or("unpartitioned", tn)))),
        P::DistributedInsert { meta, per_partition_rows: rs, .. }
        | P::DistributedUpsert { meta, per_partition_rows: rs, .. } => {
            let n = rs.iter().map(|x| x.0).collect::<BTreeSet<_>>().len();
            let lbl = if matches!(p, P::DistributedUpsert { .. }) { "DistributedUpsert" } else { "DistributedInsert" };
            (g!(b n <= 1 => lbl; lbl), sh(meta, n))
        }
        P::DistributedInsertSelect { meta, .. } => ("DistributedInsertSelect", tn(meta).into()),
        P::DistributedDml { meta, targets: t, pk_logical_key: pk, .. } => (g!(b pk.is_some() =>
            "DistributedPointDml (1PC / Fused 2PC)"; "DistributedScanDml (Percolator 2PC)"), sh(meta, t.len())),
        P::DistributedLimitedDml { meta, targets: t, .. } => ("DistributedLimitedDml", sh(meta, t.len())),
        P::TruncatePartitionedTable { meta } => ("TruncatePartitionedTable", tn(meta).into()),
        P::AlterPartitionedTable { meta, .. } => ("AlterPartitionedTable", tn(meta).into()),
        P::Relational { root, .. } => ("DistributedRelationalPlan", root.describe()),
    }; vec![("plan_type".into(), pt.into()), ("detail".into(), detail)]
};
fn ref_tables(p: &DistributedPlan) -> Vec<(String, String)> => {
    use DistributedPlan as P;
    let pair = |m: &GlobalTableMeta| (m.db_name.clone(), m.schema.name.clone()); match p {
        P::CreatePartitionedTable { db, table_name, .. } => vec![(db.clone(), table_name.clone())],
        P::DropPartitionedTable { meta, .. } | P::CreateGlobalIndex { meta, .. }
        | P::SplitPartition { meta, .. } | P::ShowPartitions { meta }
        | P::DistributedSelect { meta, .. } | P::DistributedWindow { meta, .. } | P::TwoStageAgg { meta, .. }
        | P::DistributedInsert { meta, .. } | P::DistributedUpsert { meta, .. } | P::DistributedDml { meta, .. }
        | P::DistributedLimitedDml { meta, .. } | P::TruncatePartitionedTable { meta } | P::AlterPartitionedTable { meta, .. } => vec![pair(meta)],
        P::DistributedInsertSelect { meta, source_plan, .. } => {
            let mut v = vec![pair(meta)];
            for t in source_plan.referenced_tables() { if !v.iter().any(|x| ieq(&x.0, &t.0) && ieq(&x.1, &t.1)) { v.push(t); } }
            v
        }
        P::DistributedJoin { left_meta, right_meta, right_unpart, .. } =>
            std::iter::once(pair(left_meta)).chain(right_meta.as_deref().map(pair).or_else(|| right_unpart.clone())).collect(),
        P::ExplainDistributed { referenced_tables, .. } | P::Relational { referenced_tables, .. } => referenced_tables.clone(),
    }
};
fn parse_ph(raw: &str) -> Option<Option<usize>> => (raw == "?").then_some(None).or_else(|| {
    raw.strip_prefix('$')?.parse::<usize>().ok().filter(|&n| n >= 1).map(|n| Some(n - 1))
});
fn ph_idx(e: &E, cur: &mut usize) -> Option<usize> => {
    let raw = g!(p e, E::Value(v) => g!(p &v.value, V::Placeholder(r) => r; None); None); Some(parse_ph(raw)?.unwrap_or_else(|| (*cur, *cur += 1).0))
};
fn count_valid_phs(node: &impl Visit) -> Option<(usize, usize)> => {
    let (mut q, mut d) = (0usize, 0usize); visit_expressions(node, |sub| {
        if let E::Value(v) = sub && let V::Placeholder(raw) = &v.value {
            match parse_ph(raw) { None => return Break(()), Some(None) => q += 1, Some(Some(_)) => d += 1 }
        }
        Continue(())
    }).is_continue().then_some((q, d))
};
fn cache_insert(sql: &str, arc: Arc<St>) -> Option<Arc<CompiledPointSql>> => {
    let tpl = compile_point(&arc).map(Arc::new);
    shared_sql_cache().insert(sql.into(), (arc, tpl.clone()));
    tpl
};
// R2-SEC-2: Reserve internal global index table prefix `__gidx_` against user SQL access.
pub fn is_internal_gidx_table(table: &str) -> bool => table.len() >= 7 && table.as_bytes()[..7].eq_ignore_ascii_case(b"__gidx_");
pub(crate) fn check_not_internal_gidx(table: &str) -> DbResult<()> => g!(b
    is_internal_gidx_table(table) =>
    Err(DbError::Forbidden(format!("direct SQL access to internal global index table '{table}' is forbidden"))); Ok(()));
fn compile_point(stmt: &Arc<St>) -> Option<CompiledPointSql> => {
    check_write_shape(stmt).ok()?;
    // BUG-T5: Never route queries with subqueries (including scalar subqueries in SELECT/UPDATE/DELETE)
    // or window functions through the single-partition CompiledPointSql fast-path.
    g!(r crate::rel_plan::expr_contains_any_subquery_pub(stmt.as_ref()) => None);
    count_valid_phs(stmt.as_ref())?; let mut cur = 0usize; let (name, alias, we, op) = match stmt.as_ref() {
        St::Update(u) => {
            let (name, alias) = tbl_ref(&u.table.relation)?; let tname = ex::object_name_part(name.0.last()?);
            let rel = alias.unwrap_or(&tname); let fs = match u.assignments.as_slice() {
                [asg] => {
                    let obj = g!(p &asg.target, a::AssignmentTarget::ColumnName(o) => o; None); let sc = match obj.0.as_slice() {
                        [c] => ex::object_name_part(c), [q, c] if ieq(&ex::object_name_part(q), rel) =>
                            ex::object_name_part(c),
                        _ => return None,
                    };
                    // SQL-P0-2: exact `?`/`$N` indexing + `is_deterministic_expr` guard on Const.
                    let mut val = |e: &E| ph_idx(e, &mut cur).map(FastSetVal::Param).or_else(|| {
                        (count_valid_phs(e) == Some((0, 0)) && ex::is_deterministic_expr(e)).then(|| eval_const(e).ok().map(FastSetVal::Const))?
                    }); match &asg.value {
                        E::BinaryOp { left, op: op @ (Op::Plus | Op::Minus), right }
                            if col_match_rel(left, rel).is_some_and(|c| ieq(&c, &sc)) =>
                            val(right).map(|fv| (sc, fv, g!(b matches!(op, Op::Plus) => 1; -1))),
                        e => val(e).map(|fv| (sc, fv, 0)),
                    }
                }
                _ => None,
            }; let _ = fs.is_none().then(|| cur = u.assignments.iter().filter_map(|a| count_valid_phs(&a.value).map(|x| x.0)).sum());
            (name, alias, u.selection.as_ref(), PointOp::Update { fast_set: fs })
        }
        St::Delete(d) => tbl_ref(&delete_from(d).first()?.relation).map(|(n, a)| (n, a, d.selection.as_ref(), PointOp::Delete))?, St::Query(q) => {
            let sel = g!(p q.body.as_ref(), Se::Select(s) => s; None); let first = sel.from.first()?;
            g!(r q.with.is_some() || !q.locks.is_empty() || sel.distinct.is_some() || q.order_by.is_some()
                || !first.joins.is_empty() || sel.from.len() != 1 || query_has_agg(sel)
                || crate::window::projection_has_window(&sel.projection)
                || sel.having.is_some() || has_unsup_sel_clause(q, sel) => None);
            let (name, alias) = tbl_ref(&first.relation)?; let tname = ex::object_name_part(name.0.last()?);
            let rel = alias.unwrap_or(&tname); cur = sel.projection.iter().filter_map(proj_expr).filter_map(count_valid_phs).map(|x| x.0).sum();
            let (limit, offset) = extract_limit_offset(q).ok()?; let proj = (cur == 0).then(|| sel.projection.iter().map(|it| match it {
                Si::Wildcard(_) => Some(None), Si::UnnamedExpr(e) => Some(Some(col_match_rel(e, rel)?)), _ => None,
            }).collect::<Option<Vec<_>>>()).flatten(); (name, alias, sel.selection.as_ref(), g!(m PointOp::Select => proj, limit, offset))
        }
        _ => return None,
    }; let p = |i: usize| ex::object_name_part(&name.0[i]);
    let (db, table) = match name.0.len() { 1 => (None, p(0)), 2 => (Some(p(0)), p(1)), _ => return None }; let (l, r) = eq_bin(we?)?;
    Some(g!(m CompiledPointSql => db, col: col_match_rel(l, alias.unwrap_or(&table))?, table, param_idx: ph_idx(r, &mut cur)?, op))
};
fn eval_fast(c: Ctx<'_>, t: &CompiledPointSql, sql: &str, params: &[Datum]) -> DbResult<Option<Option<DistributedPlan>>> => {
    let meta = g!(s c_chk(c, t.db.as_deref().unwrap_or(c.1), &t.table)? => Ok(Some(None)));
    let (spec, ci) = (g!(s meta.schema.partition.as_ref() => Ok(None)), g!(s meta.schema.column_index(&t.col) => Ok(None)));
    g!(r !matches!(spec.partition_columns().as_slice(), [p] if ieq(p, &t.col)) => Ok(None));
    let val = g!(s params.get(t.param_idx).filter(|v| !v.is_null()) => Ok(None));
    let cv = g!(s part_cmp_key(&meta.schema.columns[ci], val) => Ok(None));
    let pl = g!(s spec.route_values(std::slice::from_ref(&cv)).ok().and_then(|pid| spec.placement_for(pid)) => Ok(None)).clone();
    let (sql, params) = (sql.into(), params.to_vec()); Ok(Some(Some(match &t.op {
        PointOp::Select { limit, offset, .. } => g!(m DistributedPlan::DistributedSelect => meta, targets: vec![pl], sql, params,
            sl: g!(md SortLimit => limit: *limit, offset: *offset; Default::default())),
        PointOp::Update { .. } | PointOp::Delete => {
            g!(r meta.schema.pk_col_indices().as_slice() != [ci] => Ok(None));
            let pk = g!(s comparison_key(&meta.schema.columns[ci], val) => Ok(None));
            let lk = codec::encode_mvcc_row_logical_key(&codec::encode_pk_suffix(&[pk]));
            g!(m DistributedPlan::DistributedDml => meta, targets: vec![pl],
                pk_logical_key: Some(lk), sql, params, is_delete: matches!(t.op, PointOp::Delete))
        }
    })))
};
// SQL-P1-3 / RTR-P0-1: Multi-stmt USE tracking + optional __gidx_ check.
fn scan_multi(c: Ctx<'_>, parts: Vec<&str>, check_gidx: bool) -> DbResult<bool> => {
    let mut cur = c.1.to_owned(); for part in parts {
        let Ok(parsed) = ps::parse_mysql_sql(part) else { continue }; if check_gidx { check_parsed_not_internal_gidx(&parsed)?; }
        g!(r refs_global((c.0, &cur, c.2), &parsed) => Ok(true)); if let [St::Use(a::Use::Object(n) | a::Use::Database(n) | a::Use::Schema(n))] =
            parsed.statements.as_slice() { cur = object_name_last(n); }
    }
    Ok(false)
};
fn stmt_refs_global(c: Ctx<'_>, stmt: &St) -> bool => {
    let hit = |n: &a::ObjectName| { resolve_db_and_table(c.1, n).is_ok_and(|(d, t)| c.2.get_cached(c.0, &d, &t).is_some()) }; match stmt {
        St::Prepare { statement, .. } => stmt_refs_global(c, statement),
        St::Drop { object_type: a::ObjectType::Database | a::ObjectType::Schema, names, .. } =>
            names.iter().any(|n| c.2.has_tables_in_db(c.0, &object_name_last(n))),
        St::Drop { object_type: a::ObjectType::Table, names, .. } => names.iter().any(hit),
        St::Drop { object_type: a::ObjectType::Index, table, names, .. } => table.as_ref().is_some_and(hit) || names.iter().any(|n| {
                let iname = object_name_last(n);
                c.2.cached_tables().iter().any(|m| m.tenant_slug.eq_ignore_ascii_case(c.0) && m.schema.indexes.iter().any(|i| ieq(&i.name, &iname)))
            }),
        St::CreateIndex(ci) => hit(&ci.table_name), St::AlterTable(at) => hit(&at.name),
        St::Truncate(tr) => tr.table_names.iter().any(|t| hit(&t.name)),
        St::RenameTable(rt) => rt.iter().any(|r| hit(&r.old_name) || hit(&r.new_name)), St::Analyze(an) => an.table_name.as_ref().is_some_and(hit),
        St::CreateTrigger(ct) => hit(&ct.table_name), _ => visit_relations(stmt, |name| g!(b hit(name) => Break(()); Continue(()))).is_break(),
    }
};
fn refs_global(c: Ctx<'_>, parsed: &ps::ParsedSql) -> bool => {
    g!(r parsed.partition_clause.is_some() || parsed.extended_partition.is_some() => true); match &parsed.extended {
        Some(Ec::RenameIndex { database, table, .. } | Ec::ShowIndexes { database, table }) =>
            c.2.get_cached(c.0, database.as_deref().unwrap_or(c.1), table).is_some(),
        Some(Ec::ShowPartitions {.. } | Ec::CreateGlobalIndex {.. } | Ec::SplitPartition {.. } | Ec::ExplainDistributed {.. }) => true,
        _ => parsed.statements.iter().any(|stmt| stmt_refs_global(c, stmt)),
    }
};
/// Zero-parser fast template extraction for literal single-key equality queries:
/// matches `SELECT/UPDATE/DELETE ... WHERE <col> = <non-negative i64 literal> [LIMIT <n>] [;]`
/// with no placeholders, no compound boolean/sort/lock clauses, and replaces only the trailing
/// integer literal with `?` so both Router and Cell reuse the cached `CompiledPointSql` plan.
fn extract_literal_point_template(sql: &str) -> Option<(String, Datum)> => {
    let b = sql.as_bytes();
    if b.len() > MAX_CACHED_SQL_BYTES || b.len() < 16 { return None; }
    let (mut i, mut depth, mut where_end) = (0usize, 0usize, None::<usize>);
    let mut in_sq = false; let mut in_dq = false; let mut in_bt = false;
    while i < b.len() {
        let c = b[i];
        if in_sq {
            if c == b'\\' { i += 2; continue; }
            if c == b'\'' { if b.get(i + 1) == Some(&b'\'') { i += 2; continue; } in_sq = false; }
            i += 1; continue;
        }
        if in_dq {
            if c == b'\\' { i += 2; continue; }
            if c == b'"' { in_dq = false; }
            i += 1; continue;
        }
        if in_bt {
            if c == b'`' { in_bt = false; }
            i += 1; continue;
        }
        if c == b'\'' { in_sq = true; i += 1; continue; }
        if c == b'"' { in_dq = true; i += 1; continue; }
        if c == b'`' { in_bt = true; i += 1; continue; }
        if c == b'-' && b.get(i + 1) == Some(&b'-') { return None; }
        if c == b'/' && b.get(i + 1) == Some(&b'*') { return None; }
        if c == b'?' || c == b'$' { return None; }
        if c == b'(' { depth += 1; i += 1; continue; }
        if c == b')' { depth = depth.checked_sub(1)?; i += 1; continue; }
        if depth == 0 && i + 5 <= b.len() && b[i..i + 5].eq_ignore_ascii_case(b"WHERE") {
            let prev_ok = i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_' || b[i - 1] == b'`');
            let next_ok = b.get(i + 5).is_some_and(|x| x.is_ascii_whitespace());
            if prev_ok && next_ok {
                if where_end.is_some() { return None; }
                where_end = Some(i + 5);
                i += 5;
                continue;
            }
        }
        i += 1;
    }
    if in_sq || in_dq || in_bt || depth != 0 { return None; }
    let mut p = where_end?;
    while p < b.len() && b[p].is_ascii_whitespace() { p += 1; }
    // Parse `<ident>` or `<ident>.<ident>` (optionally backtick-quoted).
    let skip_ident = |mut k: usize| -> Option<usize> {
        if k >= b.len() { return None; }
        if b[k] == b'`' {
            k += 1;
            let start = k;
            while k < b.len() && b[k] != b'`' { k += 1; }
            (k > start && k < b.len()).then_some(k + 1)
        } else if b[k].is_ascii_alphabetic() || b[k] == b'_' {
            k += 1;
            while k < b.len() && (b[k].is_ascii_alphanumeric() || b[k] == b'_') { k += 1; }
            Some(k)
        } else { None }
    };
    p = skip_ident(p)?;
    if b.get(p) == Some(&b'.') { p = skip_ident(p + 1)?; }
    while p < b.len() && b[p].is_ascii_whitespace() { p += 1; }
    if b.get(p) != Some(&b'=') || b.get(p + 1) == Some(&b'=') { return None; }
    p += 1;
    while p < b.len() && b[p].is_ascii_whitespace() { p += 1; }
    let lit_start = p;
    if lit_start >= b.len() || !b[lit_start].is_ascii_digit() { return None; }
    while p < b.len() && b[p].is_ascii_digit() { p += 1; }
    let lit_end = p;
    // Reject float/hex/scientific/identifier suffix attached to digits.
    if b.get(lit_end).is_some_and(|&c| c == b'.' || c.is_ascii_alphanumeric() || c == b'_') { return None; }
    // Reject leading zero multi-digit strings like `0123` (ambiguous on string/octal casts).
    if lit_end - lit_start > 1 && b[lit_start] == b'0' { return None; }
    let val: i64 = sql[lit_start..lit_end].parse().ok()?;
    while p < b.len() && b[p].is_ascii_whitespace() { p += 1; }
    if p + 5 <= b.len() && b[p..p + 5].eq_ignore_ascii_case(b"LIMIT")
        && b.get(p + 5).is_some_and(|x| x.is_ascii_whitespace())
    {
        p += 5;
        while p < b.len() && b[p].is_ascii_whitespace() { p += 1; }
        let ls = p;
        while p < b.len() && b[p].is_ascii_digit() { p += 1; }
        if p == ls || b.get(p).is_some_and(|&c| c == b',' || c == b'.' || c.is_ascii_alphanumeric() || c == b'_') { return None; }
        while p < b.len() && b[p].is_ascii_whitespace() { p += 1; }
    }
    if b.get(p) == Some(&b';') {
        p += 1;
        while p < b.len() && b[p].is_ascii_whitespace() { p += 1; }
    }
    if p != b.len() { return None; }
    let mut tpl = String::with_capacity(sql.len() - (lit_end - lit_start) + 1);
    tpl.push_str(&sql[..lit_start]);
    tpl.push('?');
    tpl.push_str(&sql[lit_end..]);
    Some((tpl, Datum::Int64(val)))
};
fn plan_inner(c: Ctx<'_>, sql: &str, params: &[Datum], depth: u8) -> DbResult<Option<DistributedPlan>> => {
    use DistributedPlan as P;
    if !params.is_empty() && let Some(h) = shared_sql_cache().get(sql) && let Some(ref t) = h.1 && let Some(p) = eval_fast(c, t, sql, params)?
    { return Ok(p); }
    if params.is_empty() && !c.2.is_empty_fast() && let Some((tpl_sql, lit_val)) = extract_literal_point_template(sql) {
        let tpl = if let Some(h) = shared_sql_cache().get(&tpl_sql) {
            h.1
        } else if let Ok(parsed_tpl) = ps::parse_mysql_sql(&tpl_sql)
            && parsed_tpl.extended.is_none()
            && parsed_tpl.partition_clause.is_none()
            && parsed_tpl.extended_partition.is_none()
            && parsed_tpl.statements.len() == 1
        {
            cache_insert(&tpl_sql, Arc::new(parsed_tpl.statements.into_iter().next().unwrap()))
        } else { None };
        if let Some(ref t) = tpl && let Some(p) = eval_fast(c, t, &tpl_sql, &[lit_val])? { return Ok(p); }
    }
    // PERF-2a: Reuse cached parsed AST for repeated `params.is_empty()` single statements.
    let mut stmt = if params.is_empty() && sql.len() <= MAX_CACHED_SQL_BYTES && !c.2.is_empty_fast()
        && let Some(h) = shared_sql_cache().get(sql)
    {
        (*h.0).clone()
    } else {
        let parsed = ps::parse_mysql_sql(sql)?; if let Some(ext) = parsed.extended {
            return match ext {
                Ec::ShowPartitions { database, table } => Ok(c_chk(c, database.as_deref()
                    .unwrap_or(c.1), &table)?.map(|meta| P::ShowPartitions { meta })),
                Ec::ExplainDistributed { inner_sql } => {
                    // R2-SEC-3: Prevent recursive `EXPLAIN DISTRIBUTED` stack overflow.
                    g!(e depth >= 1 => DbError::SyntaxError("nested EXPLAIN DISTRIBUTED is not supported".into()));
                    let (plan_summary, referenced_tables) = plan_inner(c, &inner_sql, params, depth + 1)?.map_or_else(|| (vec![("plan_type".into(), "SingleCellPassthrough (non-partitioned fast-path)".into())], vec![]),
                        |p| (p.describe(), p.referenced_tables()));
                    Ok(Some(g!(m P::ExplainDistributed => plan_summary, referenced_tables)))
                }
                Ec::SplitPartition { database, table, target_partition, split_at_sql, left_name,
                    right_name, target_cell } => Ok(Some(g!(m P::SplitPartition => meta: c_req(c, database.as_deref(), &table)?, target_partition,
                    split_at: eval_const(&*parse_single_expr(&split_at_sql)?)?, left_name, right_name, target_cell))),
                Ec::CreateGlobalIndex { unique, index_name, database, table, columns } =>
                    Ok(Some(g!(m P::CreateGlobalIndex => meta: c_req(c, database.as_deref(), &table)?, unique, index_name, columns))),
                _ => Ok(None),
            };
        }
        g!(e parsed.statements.len() > 1 => unsup("use one SQL statement per request")); check_parsed_not_internal_gidx(&parsed)?;
        let stmt = g!(s parsed.statements.into_iter().next() => Ok(None));
        if let St::CreateTable(ref ct) = stmt && let Some(pp) = parsed.partition_clause {
            let ((db, table_name), (base_create_sql, _)) = (resolve_db_and_table(c.1, &ct.name)?, ps::extract_partition_clause(sql)?);
            check_not_internal_gidx(&table_name)?; return Ok(Some(g!(m P::CreatePartitionedTable => db: db.into_owned(), table_name,
                base_create_sql, parsed_partition: pp, if_not_exists: ct.if_not_exists)));
        }
        g!(r c.2.is_empty_fast() => Ok(None));
        if sql.len() <= MAX_CACHED_SQL_BYTES && !shared_sql_cache().contains_key(sql) {
            let tpl = cache_insert(sql, Arc::new(stmt.clone()));
            if !params.is_empty() && let Some(ref t) = tpl && let Some(p) = eval_fast(c, t, sql, params)? { return Ok(p); }
        }
        stmt
    };
    if !params.is_empty() { ex::bind_params(&mut stmt, params, &mut 0)?; }
    match &stmt {
        St::Drop { object_type: a::ObjectType::Table, names, if_exists, .. } if names.len() == 1 =>
            Ok(c_res(c, &names[0])?.2.map(|meta| g!(m P::DropPartitionedTable => meta, if_exists: *if_exists))),
        St::Truncate(tr) => {
            let tn = crate::executor::truncate_target(tr)?;
            Ok(c_res(c, tn)?.2.map(|meta| P::TruncatePartitionedTable { meta }))
        }
        St::AlterTable(at) => {
            Ok(c_res(c, &at.name)?.2.map(|meta| P::AlterPartitionedTable { meta, sql: fmt_sql(&stmt) }))
        }
        St::Insert(ins) => {
            let name = g!(p &ins.table, a::TableObject::TableName(n) => n; Ok(None)); let meta = g!(s c_res(c, name)?.2 => Ok(None));
            let spec = need_spec(&meta.schema)?;
            g!(e ins.returning.is_some() || ins.or.is_some() => unsup("unsupported distributed INSERT clause (RETURNING / OR)"));
            let on_dup_sql = match &ins.on {
                None => None,
                Some(a::OnInsert::DuplicateKeyUpdate(asgs)) => Some(asgs.iter().map(fmt_sql).collect::<Vec<_>>().join(", ")),
                Some(_) => return Err(unsup("unsupported ON INSERT clause in distributed SQL")),
            };
            let row_alias = ins.insert_alias.as_ref().map(|ia| object_name_last(&ia.row_alias));
            let col_aliases = ins.insert_alias.as_ref().and_then(|ia| ia.col_aliases.as_ref()).filter(|c| !c.is_empty()).map(|cs| cs.iter().map(ident_name).collect());
            if ins.source.as_ref().is_some_and(|s| !matches!(s.body.as_ref(), Se::Values(_))) {
                let target_cols = resolve_insert_target_cols(&meta.schema, &ins.columns)?;
                let src_q = ins.source.as_ref().unwrap();
                let source_plan = crate::rel_plan::plan_relational_query(c, src_q)?;
                return Ok(Some(P::DistributedInsertSelect {
                    meta, target_cols, source_plan: Box::new(source_plan),
                    ignore: ins.ignore, replace_into: ins.replace_into, on_dup_sql, row_alias, col_aliases,
                }));
            }
            let per_partition_rows = route_insert_values(&meta.schema, spec, ins)?;
            if ins.replace_into || on_dup_sql.is_some() {
                Ok(Some(P::DistributedUpsert {
                    meta, per_partition_rows, replace_into: ins.replace_into, on_dup_sql, row_alias, col_aliases,
                }))
            } else {
                Ok(Some(g!(m P::DistributedInsert => meta, per_partition_rows, ignore: ins.ignore)))
            }
        }
        St::Update(_) | St::Delete(_) => {
            let (is_delete, tf, sel, order_by, limit_expr, assignments_sql, bad_shape) = match &stmt {
                St::Update(u) => (
                    false, Some(&u.table.relation), u.selection.as_ref(), &u.order_by[..], u.limit.as_ref(),
                    Some(u.assignments.iter().map(fmt_sql).collect::<Vec<_>>().join(", ")),
                    !u.table.joins.is_empty() || u.from.is_some() || u.returning.is_some(),
                ),
                St::Delete(d) => (
                    true, delete_from(d).first().map(|t| &t.relation), d.selection.as_ref(), &d.order_by[..], d.limit.as_ref(),
                    None,
                    d.using.is_some() || d.returning.is_some() || !d.tables.is_empty() || delete_from(d).len() != 1 || !delete_from(d)[0].joins.is_empty(),
                ),
                _ => unreachable!(),
            };
            let (name, alias) = g!(s tf.and_then(tbl_ref) => Ok(None)); let (_, tbl, meta) = c_res(c, name)?; let meta = g!(s meta => Ok(None));
            g!(e bad_shape => unsup("unsupported distributed write clause (JOIN / FROM / RETURNING)"));
            let (spec, scan) = (need_spec(&meta.schema)?, LogicalScan::bind(&meta.schema, Some(alias.unwrap_or(&tbl)), sel));
            if limit_expr.is_some() || !order_by.is_empty() {
                let limit = limit_expr.map(|e| crate::executor::eval_strict_limit(e, "LIMIT")).transpose()?;
                let order_by_sql = order_by.iter().map(|o| (fmt_sql(&o.expr), matches!(o.options.sort, Some(a::OrderBySort::Desc)), o.options.nulls_first)).collect();
                let targets = prune_targets(&scan, spec)?;
                return Ok(Some(P::DistributedLimitedDml {
                    meta, targets, is_delete, where_sql: sel.map(fmt_sql), order_by_sql, limit, assignments_sql,
                }));
            }
            let pk = scan.primary_key().map(|pk| -> DbResult<_> {
                let sfx = codec::encode_pk_suffix(&pk); Ok(spec.placement_for(partition_for_pk(&meta.schema, &sfx)?)
                    .map(|p| (vec![p.clone()], Some(codec::encode_mvcc_row_logical_key(&sfx)))))
            }).transpose()?.flatten(); let (targets, pk_logical_key) = pk.map_or_else(|| Ok((prune_targets(&scan, spec)?, None)), Ok::<_, DbError>)?;
            let (sql, params) = fwd_sql(sql, params, &stmt);
            Ok(Some(g!(m P::DistributedDml => meta, targets, pk_logical_key, sql, params, is_delete)))
        }
        St::Query(q) => plan_query(c, q, sql, params, &stmt), _ => Ok(None),
    }
};
pub(crate) fn check_not_internal_gidx_pub(table: &str) -> DbResult<()> => check_not_internal_gidx(table);
pub(crate) fn prune_targets_pub(scan: &LogicalScan<'_>, spec: &PartitionSpec) -> DbResult<Vec<PartitionPlacement>> => prune_targets(scan, spec);
pub(crate) fn plan_simple_query_leaf(c: Ctx<'_>, q: &a::Query) -> DbResult<Option<DistributedPlan>> => {
    let st = St::Query(Box::new(q.clone()));
    let raw = fmt_sql(&st);
    plan_query_inner(c, q, &raw, &[], &st, false)
};
fn query_needs_rel_plan(q: &a::Query) -> bool => {
    if q.with.is_some() { return true; }
    let Se::Select(sel) = q.body.as_ref() else { return true; };
    if sel.from.len() != 1 { return sel.from.len() > 1; }
    let first = &sel.from[0];
    if !matches!(&first.relation, Tf::Table { .. })
        || first.joins.len() > 1
        || first.joins.iter().any(|j| {
            !matches!(&j.relation, Tf::Table { .. })
                || matches!(&j.join_operator, Jo::Right(_) | Jo::RightOuter(_) | Jo::CrossJoin(_) | Jo::Inner(a::JoinConstraint::None) | Jo::Join(a::JoinConstraint::None))
        })
    {
        return true;
    }
    if crate::window::projection_has_window(&sel.projection) && !first.joins.is_empty() {
        return true;
    }
    visit_expressions(q, |e| {
        if matches!(e, E::Subquery(_) | E::Exists { .. } | E::In { target: a::InTarget::Subquery(_), .. }) {
            Break(())
        } else {
            Continue(())
        }
    }).is_break()
};
fn plan_query(c: Ctx<'_>, q: &a::Query, raw: &str, params: &[Datum], bound: &St) -> DbResult<Option<DistributedPlan>> => {
    plan_query_inner(c, q, raw, params, bound, true)
};
fn plan_query_inner(c: Ctx<'_>, q: &a::Query, raw: &str, params: &[Datum], bound: &St, allow_rel: bool) -> DbResult<Option<DistributedPlan>> => {
    use DistributedPlan as P;
    if allow_rel && query_needs_rel_plan(q) {
        if !stmt_refs_global(c, bound) {
            return Ok(None);
        }
        return crate::rel_plan::plan_relational_query(c, q).map(Some);
    }
    let sel = g!(p q.body.as_ref(), Se::Select(s) => s; Ok(None)); let first = g!(s sel.from.first() => Ok(None));
    let (name, alias) = g!(s tbl_ref(&first.relation) => Ok(None)); let ((db, tbl, l_meta), (limit, offset), has_agg) =
        (c_res(c, name)?, extract_limit_offset(q)?, query_has_agg(sel));
    let rel = alias.unwrap_or(&tbl); let (order_by, nulls_first) = extract_order_by_names(q);
    let lock_for_update = q.locks.iter().any(|l| matches!(l.lock_type, a::LockType::Update));
    let lock_for_share = !lock_for_update && q.locks.iter().any(|l| matches!(l.lock_type, a::LockType::Share));
    let mut sl = g!(md SortLimit => distinct: sel.distinct.is_some(), lock_for_update, lock_for_share, order_by, nulls_first, limit, offset; Default::default());
    let has_window = crate::window::projection_has_window(&sel.projection);
    let ob_has_agg = q.order_by.as_ref().is_some_and(|ob| {
        matches!(&ob.kind, a::OrderByKind::Expressions(es) if es.iter().any(|o| ex::expr_contains_agg(&o.expr)))
    }); g!(e l_meta.is_some() && (sel.from.len() != 1 || q.with.is_some() || first.joins.len() > 1
        || (has_agg && sl.distinct) || (!has_agg && (sel.having.is_some() || ob_has_agg))
        || (has_window && (has_agg || !first.joins.is_empty() || lock_for_update || lock_for_share))
        || ((lock_for_update || lock_for_share) && (has_agg || !first.joins.is_empty() || sl.distinct))
        || has_unsup_sel_clause(q, sel)) => unsup("unsupported distributed SELECT shape"));
    let join_info = (first.joins.len() == 1).then(|| tbl_ref(&first.joins[0].relation)).flatten()
        .map(|(rn, ra)| c_res(c, rn).map(|(d, t, m)| (&first.joins[0], d, t, ra, m))).transpose()?;
    let (mut scope, mut expanded, mut exp_ok) = (RowScope::default(), Vec::<(E, Collation)>::new(), true); if let Some(l) = &l_meta {
        scope = rio::table_scope(&l.schema, alias); if let Some((_, _, _, ra, Some(r))) = &join_info {
            let base = scope.bindings.len();
            scope.bindings.extend(rio::table_scope(&r.schema, *ra).bindings.into_iter().enumerate().map(|(k, mut b)| (b.index = base + k, b).1));
        }
        for it in &sel.projection {
            if let Some(e) = proj_expr(it) {
                let col = ex::expr_collation(e, &scope); sl.collations.push(col); if exp_ok { expanded.push((e.clone(), col)); }
            } else {
                let qs = match it {
                    Si::QualifiedWildcard(a::SelectItemQualifiedWildcardKind::ObjectName(o), _) => Some(object_name_last(o)),
                    Si::QualifiedWildcard(q, _) => Some(q.to_string().trim_end_matches(".*").trim_matches(['`', '"']).into()), _ => None,
                }; let before = expanded.len(); for b in scope.bindings.iter().filter(|b| b.col_name != "_rowid"
                    && qs.as_ref().is_none_or(|s| b.table_alias.as_deref().is_some_and(|a| ieq(a, s))))
                {
                    sl.collations.push(b.collation); if exp_ok {
                        let e = match &b.table_alias {
                            Some(ta) => E::CompoundIdentifier(vec![a::Ident::with_quote('`', ta), a::Ident::with_quote('`', &b.col_name)]),
                            None => E::Identifier(a::Ident::with_quote('`', &b.col_name)),
                        }; expanded.push((e, b.collation));
                    }
                }
                if (qs.is_none() && join_info.as_ref().is_some_and(|j| j.4.is_none())) || expanded.len() == before { exp_ok = false; }
            }
        }
    }
    // BUG-T6: Compute verified early-stop flags from the exact post-alias-rewrite leading ORDER BY AST.
    if let Some(ref lm) = l_meta && !has_agg && !has_window && !sl.distinct && sl.limit.is_some()
        && let Some(a::OrderByKind::Expressions(oes)) = q.order_by.as_ref().map(|o| &o.kind)
        && let Some(first_o) = oes.first()
        && !matches!(first_o.options.sort, Some(a::OrderBySort::Desc))
        && first_o.options.nulls_first != Some(false)
    {
        let resolved_col = match strip_nested(&first_o.expr) {
            E::CompoundIdentifier(ids) if ids.len() == 2 && ieq(&ident_name(&ids[0]), rel) => Some(ident_name(&ids[1])),
            E::Identifier(id) => {
                let nm = ident_name(id);
                let shadowed = sel.projection.iter().any(|p| matches!(
                    p, Si::ExprWithAlias { expr, alias } if ieq(&alias.value, &nm)
                        && !col_match_rel(expr, rel).is_some_and(|c| ieq(&c, &nm))
                ));
                let ambig_right = join_info.as_ref().is_some_and(|j| {
                    j.4.as_ref().is_none_or(|rm| rm.schema.column_index(&nm).is_some())
                });
                (!shadowed && !ambig_right).then_some(nm)
            }
            _ => None,
        };
        if let Some(cn) = resolved_col && let Some(ci) = lm.schema.column_index(&cn) {
            let col = &lm.schema.columns[ci];
            if let Some(spec) = lm.schema.partition.as_ref()
                && let simpledb_catalog::PartitionStrategy::Range { column, .. } = &spec.strategy
                && ieq(column, &col.name)
            {
                sl.order_by_safe_part = true;
            }
            if lm.schema.primary_key.first().is_some_and(|pk| ieq(pk, &col.name))
                && !col.collation.normalizes_keys()
            {
                sl.order_by_safe_pk = true;
            }
        }
    }
    let has_unpart_right = join_info.as_ref().is_some_and(|j| j.4.is_none());
    let need_lock_rewrite = l_meta.is_some() && (sl.lock_for_update || sl.lock_for_share);
    let projected = if l_meta.is_some() && !has_agg && !has_window && (!sl.order_by.is_empty() || need_lock_rewrite) && !has_unpart_right {
        let mut rw = q.clone(); rw.locks.clear(); let Se::Select(out) = rw.body.as_mut() else { unreachable!() };
        if let Some(a::OrderByKind::Expressions(keys)) = rw.order_by.as_mut().map(|o| &mut o.kind) {
            for k in keys {
                let mut col = None; if let E::Value(v) = &k.expr && let V::Number(n, _) = &v.value && let Ok(pos) = n.parse::<usize>() {
                    let (e, c) = expanded.get(pos.wrapping_sub(1)).ok_or_else(|| unsup("unresolved ORDER BY ordinal"))?;
                    (k.expr, col) = (e.clone(), Some(*c));
                } else {
                    k.expr = crate::collated_ops::expand_select_aliases(&k.expr, &sel.projection, &scope)?.0;
                }
                out.projection.push(Si::UnnamedExpr(k.expr.clone())); sl.collations.push(col.unwrap_or_else(|| ex::expr_collation(&k.expr, &scope)));
                sl.hidden += 1;
            }
        }
        if need_lock_rewrite && let Some(ref lm) = l_meta {
            for pk_ci in lm.schema.pk_col_indices() {
                let cdef = &lm.schema.columns[pk_ci]; out.projection.push(Si::UnnamedExpr(E::Identifier(a::Ident::with_quote('`', &cdef.name))));
                sl.collations.push(cdef.collation); sl.hidden += 1; sl.hidden_pk += 1;
            }
        }
        Some(fmt_sql(&rw))
    } else { None }; if let Some((j, rdb, rtbl, ra_o, r_meta)) = join_info {
        g!(r l_meta.is_none() && r_meta.is_none() => Ok(None)); let (la, ra) = (rel.to_owned(), ra_o.unwrap_or(&rtbl).to_owned());
        let (join_type, on) = match &j.join_operator {
            Jo::Inner(On(e)) | Jo::Join(On(e)) => (ShuffleJoinType::Inner, Some(e)),
            Jo::Left(On(e)) | Jo::LeftOuter(On(e)) => (ShuffleJoinType::Left, Some(e)), _ => (ShuffleJoinType::Inner, None),
        }; if let Some((lc, rc)) = on.and_then(|e| extract_equi_join_cols(e, &la, &ra)) && let Some(left_meta) = l_meta
        {
            if has_agg {
                // Unified planner + executor capability validation before returning a plan.
                crate::dist_cell::join::Join::validate_agg_query(
                    sel, q.order_by.as_ref(), &left_meta.schema, r_meta.as_ref().map(|m| &m.schema), &la, &ra,
                )?;
                if let Some(a::OrderByKind::Expressions(ks)) = q.order_by.as_ref().map(|o| &o.kind) {
                    for (o, k) in sl.order_by.iter_mut().zip(ks) {
                        if let E::Value(v) = &k.expr && let V::Number(n, _) = &v.value && let Ok(p) = n.parse::<usize>() {
                            o.0 = sel.projection.get(p.wrapping_sub(1)).and_then(|it| match it {
                                Si::ExprWithAlias { alias, .. } => Some(ident_name(alias)), Si::UnnamedExpr(e) => Some(e.to_string()), _ => None,
                            }).ok_or_else(|| DbError::SemanticError(format!("ORDER BY ordinal {p} out of range")))?;
                        }
                    }
                }
            }
            let colocated = !has_agg && r_meta.as_ref().is_some_and(|rm| is_colocated_join(&left_meta, rm, &lc, &rc));
            let targets = g!(b colocated => all_pl(need_spec(&left_meta.schema)?); Vec::new()); return Ok(Some(g!(m P::DistributedJoin =>
                right_unpart: r_meta.is_none().then_some((rdb, rtbl)), left_meta, right_meta: r_meta,
                targets, left_alias: la, right_alias: ra, left_join_col: lc, right_join_col: rc,
                join_type, sql: projected.unwrap_or_else(|| fmt_sql(bound)), params: Vec::new(), sl, colocated)));
        }
    }
    let meta = match l_meta {
        Some(m) => m,
        None => {
            if allow_rel && !first.joins.is_empty() && stmt_refs_global(c, bound) {
                return crate::rel_plan::plan_relational_query(c, q).map(Some);
            }
            return Ok(None);
        }
    };
    if !first.joins.is_empty() {
        if allow_rel {
            return crate::rel_plan::plan_relational_query(c, q).map(Some);
        }
        return Err(unsup("unsupported distributed JOIN"));
    }
    let scan = LogicalScan::bind(&meta.schema, Some(rel), sel.selection.as_ref()); let targets = prune_targets(&scan, need_spec(&meta.schema)?)?;
    if has_window {
        crate::window::validate_window_projection(&sel.projection)?;
        sl.access = Some(scan.access_path());
        let (sql, params) = fwd_sql(raw, params, bound);
        return Ok(Some(g!(m P::DistributedWindow => meta, targets, sql, params, sl)));
    }
    if has_agg {
        let mut bound_sel = (**sel).clone();
        if let a::GroupByExpr::Expressions(groups, _) = &mut bound_sel.group_by {
            for group in groups {
                if let E::Identifier(id) = group && meta.schema.column_index(&id.value).is_none() {
                    let mut matches = sel.projection.iter().filter_map(|item| match item {
                        Si::ExprWithAlias { expr, alias } if ieq(&alias.value,&id.value) => Some(expr),
                        _ => None,
                    });
                    if let Some(expr) = matches.next() {
                        if matches.next().is_some() { return Err(DbError::SemanticError(format!("ambiguous GROUP BY alias {}", id.value))); }
                        if !ex::expr_contains_agg(expr) { *group = expr.clone(); }
                    }
                }
            }
        }
        let partial_plan = build_partial_agg_plan(&db, &tbl, alias.map(str::to_owned), q, &bound_sel)?
            .ok_or_else(|| unsup("unsupported distributed aggregate"))?;
        return Ok(Some(g!(m P::TwoStageAgg => meta, targets, partial_plan)));
    }
    sl.access = Some(scan.access_path()); let (sql, params) = projected.map_or_else(|| fwd_sql(raw, params, bound), |s| (s, vec![]));
    Ok(Some(g!(m P::DistributedSelect => meta, targets, sql, params, sl)))
};
fn extract_order_by_names(q: &a::Query) -> (Vec<(String, bool)>, Vec<Option<bool>>) => match q.order_by.as_ref().map(|o| &o.kind) {
        Some(a::OrderByKind::Expressions(es)) => es.iter().map(|o| ((expr_col_name(&o.expr),
            matches!(o.options.sort, Some(a::OrderBySort::Desc))), o.options.nulls_first)).unzip(),
        _ => Default::default(),
    };
fn build_partial_agg_plan(db: &str, table: &str, table_alias: Option<String>, q: &a::Query, sel: &a::Select) -> DbResult<Option<PartialAggPlan>> => {
    let (limit, offset) = extract_limit_offset(q)?;
    build_partial_agg_plan_inner(db, table, table_alias, sel, q.order_by.as_ref(), offset, limit, true)
};
pub(crate) fn build_partial_agg_plan_for_select(
    db: &str, table: &str, table_alias: Option<String>, sel: &a::Select,
    order_by: Option<&a::OrderBy>, offset: usize, limit: Option<usize>,
) -> DbResult<Option<PartialAggPlan>> => {
    build_partial_agg_plan_inner(db, table, table_alias, sel, order_by, offset, limit, false)
};
#[allow(clippy::too_many_arguments)]
fn build_partial_agg_plan_inner(
    db: &str, table: &str, table_alias: Option<String>, sel: &a::Select,
    order_by_ast: Option<&a::OrderBy>, offset: usize, limit: Option<usize>, strict_err: bool,
) -> DbResult<Option<PartialAggPlan>> => {
    let a::GroupByExpr::Expressions(ges, mods) = &sel.group_by else { return Ok(None); }; if !mods.is_empty() { return Ok(None); }
    let (gb_sql, gb_names): (Vec<_>, Vec<_>) = (ges.iter().map(fmt_sql).collect(), ges.iter().map(expr_col_name).collect());
    let (mut items, mut proj) = (Vec::new(), Vec::new()); for it in &sel.projection {
        let (e, out) = match it {
            Si::UnnamedExpr(e) => (e, fmt_sql(e)), Si::ExprWithAlias { expr, alias } => (expr, ident_name(alias)), _ => return Ok(None),
        }; if let E::Function(f) = e {
            let op = g!(s parse_agg_op(f) => Ok(None)); proj.push((false, items.len(), out.clone()));
            items.push(PartialAggItem { out_name: out, op });
        } else {
            let (es, en) = (fmt_sql(e), expr_col_name(e)); let p = gb_sql.iter().zip(&gb_names).position(|(s, n)| ieq(s, &es) || ieq(n, &en));
            proj.push((true, g!(s p => Ok(None)), out));
        }
    }
    // SQL-P0-3: Walk full HAVING AST via `visit_expressions` to collect nested aggregates.
    if let Some(ref h) = sel.having {
        let mut unsupported_agg = false; let _ = visit_expressions(h, |sub| {
            if let E::Function(f) = sub {
                let u = object_name_last(&f.name).to_ascii_uppercase(); let is_agg = ex::is_agg_fn_name(&u) || matches!(
                        u.as_str(), "GROUP_CONCAT"
                            | "JSON_OBJECTAGG"
                            | "STD"
                            | "STDDEV"
                            | "STDDEV_POP"
                            | "STDDEV_SAMP"
                            | "VARIANCE"
                            | "VAR_POP"
                            | "VAR_SAMP"
                            | "BIT_AND"
                            | "BIT_OR"
                            | "BIT_XOR"
                            | "ANY_VALUE"
                    );
                if let Some(op) = parse_agg_op(f) {
                    if !items.iter().any(|i| i.op == op) { items.push(PartialAggItem { out_name: format!("__agg_{}", items.len()), op }); }
                } else if is_agg || f.over.is_some() || f.filter.is_some() { unsupported_agg = true; return ControlFlow::Break(()); }
            }
            ControlFlow::<()>::Continue(())
        }); if unsupported_agg { return Ok(None); }
    }
    let (mut order_by, mut nulls_first) = (Vec::new(), Vec::new());
    if let Some(ob) = order_by_ast {
        let a::OrderByKind::Expressions(es) = &ob.kind else {
            return if strict_err { Err(unsup("unsupported distributed aggregate ORDER BY")) } else { Ok(None) };
        };
        for o in es {
            let d = matches!(o.options.sort, Some(a::OrderBySort::Desc)); let pos = if let E::Value(v) = &o.expr
                && let V::Number(s, _) = &v.value && let Ok(k) = s.parse::<usize>()
            { g!(e k == 0 || k > proj.len() => DbError::SemanticError(format!("ORDER BY ordinal {k} out of range"))); k - 1 } else {
                let explicit_alias_hit = if let E::Identifier(id) = strip_nested(&o.expr) {
                    sel.projection.iter().position(|it| matches!(it, Si::ExprWithAlias { alias, .. } if ieq(&ident_name(alias), &id.value)))
                } else { None };
                let agg_hit = if explicit_alias_hit.is_none() && let E::Function(f) = strip_nested(&o.expr) && let Some(op) = parse_agg_op(f)
                { proj.iter().position(|(is_g, idx, _)| !*is_g && items[*idx].op == op) } else { None };
                let resolved = explicit_alias_hit.or(agg_hit).or_else(|| {
                    let (n, fs) = (expr_col_name(&o.expr), fmt_sql(&o.expr)); proj.iter().position(|(is_g, idx, pn)| {
                        ieq(pn, &n) || ieq(pn, &fs)
                            || (*is_g && (gb_names.get(*idx).is_some_and(|g| ieq(g, &n)) || gb_sql.get(*idx).is_some_and(|g| ieq(g, &fs))))
                    })
                });
                match resolved {
                    Some(p) => p,
                    None if !strict_err => return Ok(None),
                    None => return Err(unsup(format!("unresolved distributed aggregate ORDER BY {}", fmt_sql(&o.expr)))),
                }
            }; order_by.push((pos, d)); nulls_first.push(o.options.nulls_first);
        }
    }
    Ok(Some(g!(m PartialAggPlan => database: db.into(), table: table.into(), table_alias,
        where_sql: sel.selection.as_ref().map(fmt_sql), group_by_sql: gb_sql, group_out_names: gb_names, projection_order: proj, agg_items: items,
        having_sql: sel.having.as_ref().map(fmt_sql), order_by, nulls_first, limit, offset)))
};
fn resolve_insert_target_cols(schema: &TableSchema, cols: &[a::ObjectName]) -> DbResult<Vec<usize>> => {
    if cols.is_empty() {
        Ok(schema.visible_columns().into_iter().filter(|(_, c)| c.generated.is_none()).map(|(i, _)| i).collect())
    } else {
        let mut seen_cols = std::collections::HashSet::with_capacity(cols.len());
        cols.iter().map(|c| {
            let n = object_name_last(c); let ci = schema.column_index(&n).ok_or_else(|| DbError::ColumnNotFound(n.clone()))?;
            g!(e !seen_cols.insert(ci) => DbError::SemanticError(format!("column '{n}' specified twice"))); Ok(ci)
        }).collect()
    }
};
fn route_rows_core(
    schema: &TableSchema, spec: &PartitionSpec, target_cols: &[usize], row_count: usize,
    mut fill_row: impl FnMut(usize, &[usize], &mut Row, &mut [bool]) -> DbResult<()>,
) -> DbResult<Vec<(u32, Row)>> => {
    const MAX_ROUTED_INSERT_BYTES: u64 = 64 << 20;
    const MAX_ROUTED_INSERT_ROWS: usize = 1_000_000;
    g!(e row_count > MAX_ROUTED_INSERT_ROWS => DbError::QueryLimitExceeded(format!(
        "INSERT row count ({row_count}) exceeds limit ({MAX_ROUTED_INSERT_ROWS})"
    )));
    enum CompiledDefault { Const(Datum), Dynamic(Arc<E>) }
    let mut defaults: Vec<Option<CompiledDefault>> = Vec::with_capacity(schema.columns.len());
    let mut has_defaults = false;
    for col in &schema.columns {
        if col.generated.is_none() && let Some(ref d) = col.default_expr_sql {
            let de = parse_single_expr(d)?;
            let cd = if ex::is_deterministic_expr(&de) { CompiledDefault::Const(cast_column(&eval_const(&de)?, col)?) }
                else { CompiledDefault::Dynamic(de) };
            defaults.push(Some(cd)); has_defaults = true;
        } else { defaults.push(None); }
    }
    let (has_gen, mut total_bytes) = (schema.has_generated_columns(), 0u64);
    let (mut out, mut provided) = (Vec::with_capacity(row_count.min(4096)), vec![false; schema.columns.len()]);
    for ri in 0..row_count {
        let mut row = vec![Datum::Null; schema.columns.len()];
        provided.fill(false);
        fill_row(ri, target_cols, &mut row, &mut provided)?;
        if has_defaults {
            for (ci, def) in defaults.iter().enumerate() {
                if !provided[ci] && let Some(cd) = def {
                    row[ci] = match cd {
                        CompiledDefault::Const(v) => v.clone(),
                        CompiledDefault::Dynamic(de) => cast_column(&eval_const(de)?, &schema.columns[ci])?,
                    };
                }
            }
        }
        if has_gen { rio::populate_generated_columns(schema, &mut row)?; }
        total_bytes = total_bytes.saturating_add(crate::qos::approx_row_bytes(&row));
        g!(e total_bytes > MAX_ROUTED_INSERT_BYTES => DbError::QueryLimitExceeded(format!(
            "INSERT materialized size exceeds limit ({MAX_ROUTED_INSERT_BYTES} bytes)"
        )));
        out.push((route_row(schema, spec, &row)?, row));
    }
    Ok(out)
};
pub fn route_rows_from_values(schema: &TableSchema, spec: &PartitionSpec, target_cols: &[usize], mut raw_rows: Vec<Row>) -> DbResult<Vec<(u32, Row)>> => {
    let n = raw_rows.len();
    route_rows_core(schema, spec, target_cols, n, |ri, tcols, row, provided| {
        let in_row = std::mem::take(&mut raw_rows[ri]);
        g!(e in_row.len() != tcols.len() => DbError::SemanticError("INSERT column/value count mismatch".into()));
        for (val, &ci) in in_row.into_iter().zip(tcols) {
            let col = &schema.columns[ci];
            g!(e col.generated.is_some() => DbError::SemanticError(format!("The value specified for generated column '{}' in table '{}' is not allowed", col.name, schema.name)));
            row[ci] = cast_column(&val, col)?;
            provided[ci] = true;
        }
        Ok(())
    })
};
fn route_insert_values(schema: &TableSchema, spec: &PartitionSpec, ins: &a::Insert) -> DbResult<Vec<(u32, Row)>> => {
    if !ins.assignments.is_empty() && ins.source.is_none() {
        g!(e !ins.columns.is_empty() => DbError::SyntaxError("INSERT ... SET cannot specify column list".into()));
        let (mut tcols, mut vals, mut seen) = (Vec::with_capacity(ins.assignments.len()), Vec::with_capacity(ins.assignments.len()), std::collections::HashSet::with_capacity(ins.assignments.len()));
        for asg in &ins.assignments {
            let a::AssignmentTarget::ColumnName(obj) = &asg.target else { return Err(unsup("tuple assignment in INSERT SET")); };
            let n = object_name_last(obj);
            let ci = schema.column_index(&n).ok_or_else(|| DbError::ColumnNotFound(n.clone()))?;
            g!(e !seen.insert(ci) => DbError::SemanticError(format!("column '{n}' specified twice")));
            tcols.push(ci); vals.push(eval_const(&asg.value)?);
        }
        return route_rows_from_values(schema, spec, &tcols, vec![vals]);
    }
    let vals = g!(p ins.source.as_ref().map(|s| s.body.as_ref()), Some(Se::Values(v)) => v; Err(unsup("INSERT without VALUES")));
    let cmap: Vec<usize> = if ins.columns.is_empty() { schema.visible_columns().into_iter().map(|(i, _)| i).collect() } else {
        resolve_insert_target_cols(schema, &ins.columns)?
    };
    route_rows_core(schema, spec, &cmap, vals.rows.len(), |ri, tcols, row, provided| {
        let vrow = &vals.rows[ri];
        g!(e vrow.len() != tcols.len() => DbError::SemanticError("INSERT column/value count mismatch".into()));
        for (e, &ci) in vrow.iter().zip(tcols) {
            let col = &schema.columns[ci];
            let is_def = matches!(e, E::Identifier(i) if i.quote_style.is_none() && ieq(&i.value, "default"));
            if col.generated.is_some() {
                g!(e !is_def => DbError::SemanticError(format!("The value specified for generated column '{}' in table '{}' is not allowed", col.name, schema.name)));
                continue;
            }
            if is_def { continue; }
            row[ci] = cast_column(&eval_const(e)?, col)?;
            provided[ci] = true;
        }
        Ok(())
    })
};
fn tighten(cur: &mut Bound<Datum>, cand: Bound<Datum>, lo: bool) => {
    let c = simpledb_catalog::partition::cmp_partition_datum; let take = match (&*cur, &cand) {
        (Unb, _) => true, (_, Unb) => false, (Inc(a), Exc(b)) => g!(b lo => c(b, a).is_ge(); c(b, a).is_le()),
        (Inc(a) | Exc(a), Inc(b) | Exc(b)) => g!(b lo => c(b, a).is_gt(); c(b, a).is_lt()),
    }; let _ = take.then(|| *cur = cand);
};
fn prune_targets(scan: &LogicalScan<'_>, spec: &PartitionSpec) -> DbResult<Vec<PartitionPlacement>> => {
    g!(r scan.filter.is_none() => Ok(all_pl(spec))); let pcols = spec.partition_columns(); if pcols.len() != 1 {
        let rel = scan.relation.unwrap_or_default(); let mut vals = Vec::with_capacity(pcols.len()); for pc in pcols {
            let Some(ci) = scan.schema.column_index(pc) else { return Ok(all_pl(spec)); }; let col = &scan.schema.columns[ci];
            let mut found = None; for cur in &scan.conjuncts {
                if let E::BinaryOp { left, op: Op::Eq, right } = strip_nested(cur) {
                    let ve = if col_match_rel(left, rel).is_some_and(|n| ieq(&n, pc)) {
                        right.as_ref()
                    } else if col_match_rel(right, rel).is_some_and(|n| ieq(&n, pc)) { left.as_ref() } else { continue; };
                    if !pln::explicit_collation_conflicts(ve, col.collation) && let Some(cv) = pln::eval_const(ve).and_then(|v| part_cmp_key(col, &v))
                    { found = Some(cv); break; }
                }
            }
            let Some(v) = found else { return Ok(all_pl(spec)); }; vals.push(v);
        }
        return Ok(spec.route_values(&vals).ok().and_then(|pid| spec.placement_for(pid).cloned()).map_or_else(|| all_pl(spec), |pl| vec![pl]));
    }
    let col = &scan.schema.columns[g!(s scan.schema.column_index(pcols[0]) => Ok(all_pl(spec)))]; let rel = scan.relation.unwrap_or_default();
    let is_p = |e: &E| col_match_rel(e, rel).is_some_and(|n| ieq(&n, pcols[0]));
    let cast_eq = |e: &E| (!pln::explicit_collation_conflicts(e, col.collation)).then(|| part_cmp_key(col, &pln::eval_const(e)?))?;
    let cast_range = |e: &E| (!pln::explicit_collation_conflicts(e, col.collation)).then(|| {
            let v = pln::eval_const(e)?; (!(matches!(v, Datum::Bytes(_)) && col.collation.normalizes_keys())).then(|| part_cmp_key(col, &v))?
        })?;
    let (mut lo, mut hi, mut in_s) = (Unb, Unb, None::<BTreeSet<u32>>); let is_enum = matches!(col.data_type, simpledb_common::DataType::Enum(_));
    for cur in &scan.conjuncts {
        match strip_nested(cur) {
            E::BinaryOp { left, op, right } => {
                let (ve, is_l) = if is_p(left) { (right.as_ref(), true) } else if is_p(right) { (left.as_ref(), false) } else { continue };
                match (op, is_l) {
                    (Op::Eq, _) => if let Some(cv) = cast_eq(ve) { tighten(&mut lo, Inc(cv.clone()), true); tighten(&mut hi, Inc(cv), false); },
                    _ if is_enum => {}
                    (Op::Gt, true) | (Op::Lt, false) => if let Some(cv) = cast_range(ve) { tighten(&mut lo, Exc(cv), true); },
                    (Op::GtEq, true) | (Op::LtEq, false) => if let Some(cv) = cast_range(ve) { tighten(&mut lo, Inc(cv), true); },
                    (Op::Lt, true) | (Op::Gt, false) => if let Some(cv) = cast_range(ve) { tighten(&mut hi, Exc(cv), false); },
                    (Op::LtEq, true) | (Op::GtEq, false) => if let Some(cv) = cast_range(ve) { tighten(&mut hi, Inc(cv), false); }, _ => {}
                }
            }
            E::Between { expr, negated: false, low, high } if is_p(expr) && !is_enum =>
                if let (Some(l), Some(h)) = (cast_range(low), cast_range(high)) {
                    (tighten(&mut lo, Inc(l), true), tighten(&mut hi, Inc(h), false)).1
                },
            E::In { expr, negated: false, target: a::InTarget::List(ls), .. } if is_p(expr) =>
                if let Some(ps) = ls.iter().map(|i| cast_eq(i).map(|v| vec![v]))
                    .collect::<Option<Vec<_>>>().and_then(|ts| spec.prune_in_set(&ts).ok())
                {
                    let s: BTreeSet<u32> = ps.into_iter().collect();
                    in_s = Some(match in_s { Some(p) => p.intersection(&s).copied().collect(), None => s });
                },
            _ => {}
        }
    }
    Ok(spec.prune_range(lo.as_ref(), hi.as_ref()).into_iter().filter(|p| in_s.as_ref().is_none_or(|s| s.contains(p)))
        .filter_map(|p| spec.placement_for(p).cloned()).collect())
};
pub fn prune_placements_for_filters(schema: &TableSchema, alias: &str, filter_sqls: &[String]) -> DbResult<Vec<PartitionPlacement>> => {
    let spec = need_spec(schema)?;
    if filter_sqls.is_empty() { return Ok(all_pl(spec)); }
    let combined = filter_sqls.iter().map(|s| parse_single_expr(s).map(|e| (*e).clone()))
        .collect::<DbResult<Vec<_>>>()?
        .into_iter()
        .reduce(|acc, e| E::BinaryOp { left: Box::new(acc), op: Op::And, right: Box::new(e) });
    let scan = LogicalScan::bind(schema, Some(alias), combined.as_ref());
    prune_targets(&scan, spec)
};
pub fn references_partitioned(slug: &str, db: &str, sql: &str, cat: &GlobalCatalogCache) -> DbResult<bool> => match ps::split_sql_statements(sql)? {
    Some(parts) => scan_multi((slug, db, cat), parts, false), None => Ok(refs_global((slug, db, cat), &ps::parse_mysql_sql(sql)?)),
};
pub fn plan_distributed_sql(slug: &str, ddb: &str, sql: &str, params: &[Datum], cat: &GlobalCatalogCache) -> DbResult<Option<DistributedPlan>> => {
    let c = (slug, ddb, cat); if let Some(parts) = ps::split_sql_statements(sql)? {
        g!(e scan_multi(c, parts, true)? => unsup("send partitioned statements separately or use /v1/tx/batch for DML")); return Ok(None);
    }
    let plan = plan_inner(c, sql, params, 0)?;
    g!(e plan.is_none() && !cat.is_empty_fast() && references_partitioned(slug, ddb, sql, cat)? => unsup("unsupported distributed SQL plan"));
    Ok(plan)
};
pub fn is_colocated_join(l: &GlobalTableMeta, r: &GlobalTableMeta, lc: &str, rc: &str) -> bool => {
    let (lp, rp) = (g!(s &l.schema.partition => false), g!(s &r.schema.partition => false));
    matches!(lp.partition_columns().as_slice(), [p] if ieq(p, lc)) && matches!(rp.partition_columns().as_slice(), [p] if ieq(p, rc))
        && lp.is_colocated_with(rp) && l.schema.column_index(lc).zip(r.schema.column_index(rc)).is_some_and(|(i, j)| {
            let (a, b) = (&l.schema.columns[i], &r.schema.columns[j]); a.data_type == b.data_type && a.collation == b.collation
        })
};
fn part_cmp_key(col: &simpledb_catalog::ColumnDef, v: &Datum) -> Option<Datum> => if matches!(col.data_type, simpledb_common::DataType::Enum(_)) {
        pln::exact_eq_cast_for_collation(v, &col.data_type, col.collation)
    } else { comparison_key(col, v) };
pub fn route_row(schema: &TableSchema, spec: &PartitionSpec, row: &Row) -> DbResult<u32> => {
    let vals = spec.partition_columns().into_iter().map(|n| {
        let i = schema.column_index(n).ok_or_else(|| DbError::ColumnNotFound(n.into()))?; let c = &schema.columns[i];
        Ok(if matches!(c.data_type, simpledb_common::DataType::Enum(_)) {
            row[i].clone()
        } else { ex::normalize_datum_for_collation(&row[i], c.collation) })
    }).collect::<DbResult<Vec<_>>>()?; spec.route_values(&vals)
};
pub fn partition_for_pk(schema: &TableSchema, mut key: &[u8]) -> DbResult<u32> => {
    let (spec, mut row) = (need_spec(schema)?, vec![Datum::Null; schema.columns.len()]); for i in schema.pk_col_indices() {
        let (d, r) = codec::decode_datum_memcomparable(key)?; let c = &schema.columns[i];
        let v = if let simpledb_common::DataType::Enum(ls) = &c.data_type {
            match ls.iter().enumerate().find(|(_, l)| ex::normalize_datum_for_collation(&Datum::String((*l).clone()), c.collation) == d) {
                Some((idx, l)) => Datum::Enum((idx + 1) as u16, l.clone()), None => cast_column(&d, c)?,
            }
        } else { d }; (row[i], key) = (v, r);
    }
    g!(e !key.is_empty() => DbError::Corruption("invalid primary key suffix".into())); route_row(schema, spec, &row)
};
pub fn eval_range_bound_sql(expr_sql: &str, col: &ColumnDef) -> DbResult<Datum> => {
    let casted = cast_column(&eval_const(&*parse_single_expr(expr_sql)?)?, col)?;
    Ok(if matches!(col.data_type, simpledb_common::DataType::Enum(_)) { casted } else { ex::normalize_datum_for_collation(&casted, col.collation) })
};
}
