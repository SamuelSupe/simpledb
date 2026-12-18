//! Unified Recursive Distributed Relational Subplan (`RelPlan`) & Evaluator.
//!
//! Handles Derived Tables, Non-Recursive CTEs, `UNION`/`INTERSECT`/`EXCEPT`, Uncorrelated
//! `IN`/`NOT IN` (exact 3VL), Decorrelated `EXISTS`/`NOT EXISTS`, Multi-Way N-Table Hash JOINs,
//! and Cross-Shard Window Functions under a single snapshot `read_ts`, recursive RBAC, and `QueryQos`.
mod optimize;
pub mod batch;
pub mod compound;
pub mod physical;
use crate::collated_ops::{
    EvalStep, InMemoryGroupAgg, PredStep, datums_eq_collated, dedup_rows_collated,
    expand_select_aliases, sort_dedup_slice_collated,
};
use crate::dist_cell::{CellBudget, sort_and_slice_collated_nf};
use crate::dist_plan::{self as dp, DistributedPlan, ShuffleJoinType, SortLimit};
use crate::executor::resolve_db_and_table;
use crate::expr::{
    self as ex, ColumnBinding, EqKey, RowScope, cmp_datum_collation, combine_collation,
    expr_collation, ident_name, object_name_last,
};
use crate::parser::{self as ps, format_mysql_node as fmt_sql};
use crate::planner::LogicalScan;
use crate::qos::{QueryQos, approx_row_bytes};
use crate::row_io::parse_single_expr;
use serde::{Deserialize, Serialize};
use simpledb_catalog::{GlobalCatalogCache, GlobalTableMeta};
use simpledb_common::{Collation, ColumnMeta, DataType, Datum, DbError, DbResult, Row};
use sqlparser::ast::{
    self as a, BinaryOperator as Op, Expr as E, JoinConstraint::On, JoinOperator as Jo,
    SelectItem as Si, SetExpr as Se, SetOperator, SetQuantifier, Statement as St, TableFactor as Tf,
    UnaryOperator, Value as V, Visit, visit_expressions,
};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow::{Break, Continue};
use std::sync::Arc;

type Meta = Arc<GlobalTableMeta>;
pub(crate) type PlanCtx<'a> = (&'a str, &'a str, &'a GlobalCatalogCache);
/// CTE scope: `cte_low -> (known_col_names_low, has_unknown_cols)`.
type CteScope = HashMap<String, (HashSet<String>, bool)>;

const MAX_REL_ROWS: usize = 1_000_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelCol {
    pub alias: Option<String>,
    pub name: String,
    pub data_type: DataType,
    pub collation: Collation,
}

#[derive(Debug, Clone)]
pub struct RelTable {
    pub cols: Vec<RelCol>,
    pub rows: Vec<Row>,
}

impl RelTable {
    pub fn build_scope(&self) -> RowScope {
        RowScope {
            bindings: self.cols.iter().enumerate().map(|(index, c)| ColumnBinding {
                table_alias: c.alias.clone(), col_name: c.name.clone(), index, collation: c.collation,
            }).collect(),
        }
    }

    pub fn col_metas(&self) -> Vec<ColumnMeta> {
        self.cols.iter().map(|c| ColumnMeta { name: c.name.clone(), data_type: c.data_type.to_string() }).collect()
    }

    pub fn re_alias(mut self, alias: &str, col_aliases: &[String]) -> DbResult<Self> {
        if !col_aliases.is_empty() && col_aliases.len() != self.cols.len() {
            return Err(sem(format!(
                "column alias count ({}) does not match relation column count ({})",
                col_aliases.len(), self.cols.len()
            )));
        }
        for (i, c) in self.cols.iter_mut().enumerate() {
            c.alias = Some(alias.to_owned());
            if let Some(ca) = col_aliases.get(i) { c.name = ca.clone(); }
        }
        Ok(self)
    }

    pub fn from_exec_output(
        out_cols: Vec<ColumnMeta>,
        rows: Vec<Row>,
        meta: Option<&GlobalTableMeta>,
        override_cols: Option<&[RelCol]>,
    ) -> Self {
        if let Some(oc) = override_cols && oc.len() == out_cols.len() {
            let cols = oc.iter().zip(out_cols).map(|(o, cm)| RelCol {
                alias: o.alias.clone(),
                name: if o.name.is_empty() { cm.name } else { o.name.clone() },
                data_type: if o.data_type == DataType::Text
                    && !cm.data_type.eq_ignore_ascii_case("TEXT")
                    && !cm.data_type.eq_ignore_ascii_case("ANY")
                {
                    parse_col_type_hint(&cm.data_type)
                } else {
                    o.data_type.clone()
                },
                collation: o.collation,
            }).collect();
            return Self { cols, rows };
        }
        let cols = out_cols.into_iter().map(|cm| {
            if let Some(m) = meta && let Some(ci) = m.schema.column_index(&cm.name) {
                let c = &m.schema.columns[ci];
                RelCol { alias: Some(m.schema.name.clone()), name: cm.name, data_type: c.data_type.clone(), collation: c.collation }
            } else {
                RelCol { alias: None, name: cm.name, data_type: parse_col_type_hint(&cm.data_type), collation: Collation::Utf8mb4Bin }
            }
        }).collect();
        Self { cols, rows }
    }
}

fn parse_col_type_hint(s: &str) -> DataType {
    let u = s.to_ascii_uppercase();
    if u.starts_with("BIGINT") || u == "INT" || u == "INTEGER" { DataType::BigInt }
    else if u.starts_with("DOUBLE") || u.starts_with("FLOAT") { DataType::Double }
    else if u.starts_with("BOOL") { DataType::Boolean }
    else if u.starts_with("DECIMAL") || u.starts_with("NUMERIC") { DataType::Decimal { precision: 38, scale: 10 } }
    else if u.starts_with("DATE") && !u.starts_with("DATETIME") { DataType::Date }
    else if u.starts_with("TIMESTAMP") || u.starts_with("DATETIME") { DataType::Timestamp }
    else if u.starts_with("BLOB") || u.starts_with("VARBINARY") || u.starts_with("BINARY") { DataType::Blob }
    else if u.starts_with("JSON") { DataType::Json }
    else { DataType::Text }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelSetOpKind { UnionAll, UnionDistinct, Intersect, Except }

#[derive(Debug, Clone)]
pub enum SemiAntiKind {
    InSubquery { outer_expr_sql: String, negated: bool },
    CorrelatedExists { inequalities: Vec<(String,String)>, corr_eqs_sql: Vec<(String, String)>, negated: bool },
    UncorrelatedExists { negated: bool },
}

#[derive(Debug, Clone)]
pub enum RelPlan {
    Leaf { plan: Box<DistributedPlan>, scan: Option<crate::dist_cell::join::JoinScan>, out_cols: Option<Vec<RelCol>> },
    UnpartTable { db: String, table: String, alias: String },
    ValuesSelect { sql: String },
    CteRef { cte_name: String, alias: String },
    ReAlias {
        input: Box<RelPlan>, alias: String, col_aliases: Vec<String>,
        /// First qualified output key of a decorrelated scalar aggregate.
        /// User-authored derived tables can have LIMIT or other cross-group dependencies.
        scalar_group_key: Option<String>,
    },
    WithCte { ctes: Vec<(String, Vec<String>, RelPlan)>, body: Box<RelPlan> },
    SetOp {
        op: RelSetOpKind,
        left: Box<RelPlan>,
        right: Box<RelPlan>,
        order_by_sql: Vec<(String, bool, Option<bool>)>,
        limit: Option<usize>,
        offset: usize,
    },
    HashJoin {
        left: Box<RelPlan>,
        right: Box<RelPlan>,
        join_type: ShuffleJoinType,
        equi_pairs_sql: Vec<(String, String)>,
        residual_on_sql: Option<String>,
    },
    SemiAntiJoin { outer: Box<RelPlan>, inner: Box<RelPlan>, kind: SemiAntiKind },
    ProjectFilterAggWindow { input: Box<RelPlan>, query_sql: String, scalar_subs: Vec<(String, RelPlan)> },
}

fn push_cell(out: &mut Vec<String>, cid: &str) {
    if !out.iter().any(|c| c == cid) { out.push(cid.to_owned()); }
}

impl RelPlan {
    pub fn collect_refs(&self, out: &mut Vec<(String, String)>, has_unpart: &mut bool) {
        let mut push_uniq = |pair: (String, String)| {
            if !out.iter().any(|(d, t)| ieq(d, &pair.0) && ieq(t, &pair.1)) { out.push(pair); }
        };
        match self {
            Self::Leaf { plan, .. } => {
                for pair in plan.referenced_tables() { push_uniq(pair); }
                if matches!(
                    plan.as_ref(),
                    DistributedPlan::DistributedJoin { right_unpart: Some(_), .. }
                        | DistributedPlan::Relational { has_unpart_table: true, .. }
                ) {
                    *has_unpart = true;
                }
            }
            Self::UnpartTable { db, table, .. } => { *has_unpart = true; push_uniq((db.clone(), table.clone())); }
            Self::ValuesSelect { .. } | Self::CteRef { .. } => {}
            Self::ReAlias { input, .. } => input.collect_refs(out, has_unpart),
            Self::ProjectFilterAggWindow { input, scalar_subs, .. } => {
                input.collect_refs(out, has_unpart);
                for (_, sp) in scalar_subs { sp.collect_refs(out, has_unpart); }
            }
            Self::WithCte { ctes, body } => {
                for (_, _, p) in ctes { p.collect_refs(out, has_unpart); }
                body.collect_refs(out, has_unpart);
            }
            Self::SetOp { left, right, .. } | Self::HashJoin { left, right, .. } => {
                left.collect_refs(out, has_unpart); right.collect_refs(out, has_unpart);
            }
            Self::SemiAntiJoin { outer, inner, .. } => {
                outer.collect_refs(out, has_unpart); inner.collect_refs(out, has_unpart);
            }
        }
    }

    pub fn collect_leaf_cell_ids(&self, out: &mut Vec<String>) -> bool {
        self.collect_leaf_cell_ids_in(None, out)
    }

    /// Collect all leaf cell IDs, including global secondary-index cells when `catalog` is provided.
    pub fn collect_leaf_cell_ids_in(&self, catalog: Option<&GlobalCatalogCache>, out: &mut Vec<String>) -> bool {
        match self {
            Self::Leaf { plan, .. } => match plan.as_ref() {
                DistributedPlan::DistributedSelect { meta, targets, sl, .. } => {
                    for pl in targets { push_cell(out, &pl.cell_id); }
                    if let Some((idx, _)) = sl.index_read() && idx.is_global {
                        let gname = format!("__gidx_{}_{}", meta.schema.table_id, idx.name.to_ascii_lowercase());
                        let Some(gp) = catalog
                            .and_then(|c| c.get_cached(&meta.tenant_slug, &meta.db_name, &gname))
                            .and_then(|g| g.schema.partition.clone())
                        else { return false; };
                        for cid in gp.distinct_cell_ids() { push_cell(out, &cid); }
                    }
                    true
                }
                DistributedPlan::DistributedWindow { targets, .. } | DistributedPlan::TwoStageAgg { targets, .. } => {
                    for pl in targets { push_cell(out, &pl.cell_id); }
                    true
                }
                DistributedPlan::DistributedJoin { left_meta, right_meta, right_unpart, targets, colocated, .. } => {
                    if right_unpart.is_some() { return false; }
                    if *colocated {
                        for pl in targets { push_cell(out, &pl.cell_id); }
                    } else {
                        for m in std::iter::once(left_meta).chain(right_meta.iter()) {
                            if let Some(p) = &m.schema.partition {
                                for cid in p.distinct_cell_ids() { push_cell(out, &cid); }
                            }
                        }
                    }
                    true
                }
                DistributedPlan::Relational { root, has_unpart_table, .. } => {
                    !*has_unpart_table && root.collect_leaf_cell_ids_in(catalog, out)
                }
                _ => false,
            },
            Self::UnpartTable { .. } => false,
            Self::ValuesSelect { .. } | Self::CteRef { .. } => true,
            Self::ReAlias { input, .. } => input.collect_leaf_cell_ids_in(catalog, out),
            Self::ProjectFilterAggWindow { input, scalar_subs, .. } => {
                input.collect_leaf_cell_ids_in(catalog, out)
                    && scalar_subs.iter().all(|(_, sp)| sp.collect_leaf_cell_ids_in(catalog, out))
            }
            Self::WithCte { ctes, body } => {
                ctes.iter().all(|(_, _, p)| p.collect_leaf_cell_ids_in(catalog, out))
                    && body.collect_leaf_cell_ids_in(catalog, out)
            }
            Self::SetOp { left, right, .. } | Self::HashJoin { left, right, .. } => {
                left.collect_leaf_cell_ids_in(catalog, out) && right.collect_leaf_cell_ids_in(catalog, out)
            }
            Self::SemiAntiJoin { outer, inner, .. } => {
                outer.collect_leaf_cell_ids_in(catalog, out) && inner.collect_leaf_cell_ids_in(catalog, out)
            }
        }
    }

    pub fn describe(&self) -> String {
        match self {
            Self::Leaf { plan, .. } => {
                let d = plan.describe();
                let pt = d.first().map(|(_, v)| v.as_str()).unwrap_or("Leaf");
                let dt = d.get(1).map(|(_, v)| v.as_str()).unwrap_or("");
                if dt.is_empty() { pt.to_owned() } else { format!("{pt}[{dt}]") }
            }
            Self::UnpartTable { table, alias, .. } => format!("UnpartTable({table} AS {alias})"),
            Self::ValuesSelect { .. } => "ValuesSelect".into(),
            Self::CteRef { cte_name, alias } => format!("CteRef({cte_name} AS {alias})"),
            Self::ReAlias { input, alias, .. } => format!("DerivedTable({alias} <- {})", input.describe()),
            Self::WithCte { ctes, body } => {
                let names: Vec<&str> = ctes.iter().map(|(n, _, _)| n.as_str()).collect();
                format!("WithCte([{}] -> {})", names.join(", "), body.describe())
            }
            Self::SetOp { op, left, right, .. } => {
                let tag = match op {
                    RelSetOpKind::UnionAll => "UnionAll",
                    RelSetOpKind::UnionDistinct => "UnionDistinct",
                    RelSetOpKind::Intersect => "Intersect",
                    RelSetOpKind::Except => "Except",
                };
                format!("{tag}({}, {})", left.describe(), right.describe())
            }
            Self::HashJoin { left, right, join_type, equi_pairs_sql, residual_on_sql } => {
                let jt = match join_type {
                    ShuffleJoinType::Left => "LeftHashJoin",
                    ShuffleJoinType::Right => "RightHashJoin",
                    ShuffleJoinType::Cross => "CrossJoin",
                    ShuffleJoinType::Inner => "HashJoin",
                };
                let candidate = if matches!(join_type, ShuffleJoinType::Inner) && residual_on_sql.is_none() {
                    physical::leaf::describe_inner(left, right, equi_pairs_sql).unwrap_or_default()
                } else { String::new() };
                format!("{jt}{candidate}({}, {})", left.describe(), right.describe())
            }
            Self::SemiAntiJoin { outer, inner, kind } => {
                let tag = match kind {
                    SemiAntiKind::InSubquery { negated: false, .. } => "SemiJoinIn",
                    SemiAntiKind::InSubquery { negated: true, .. } => "AntiJoinNotIn",
                    SemiAntiKind::CorrelatedExists { negated: false, .. } => "SemiJoinExists",
                    SemiAntiKind::CorrelatedExists { negated: true, .. } => "AntiJoinNotExists",
                    SemiAntiKind::UncorrelatedExists { negated: false } => "UncorrExists",
                    SemiAntiKind::UncorrelatedExists { negated: true } => "UncorrNotExists",
                };
                format!("{tag}({}, {})", outer.describe(), inner.describe())
            }
            Self::ProjectFilterAggWindow { input, query_sql, scalar_subs } => {
                let tag = if query_sql.to_ascii_uppercase().contains(" OVER") { "RelationalWindow" } else { "ProjectFilter" };
                let physical = physical::describe_project(input, query_sql, !scalar_subs.is_empty());
                format!("{tag}{physical}({})", input.describe())
            }
        }
    }

    /// Count how many times each CTE name (lowercased) is referenced inside this subtree.
    pub fn count_cte_refs(&self, counts: &mut HashMap<String, usize>) {
        match self {
            Self::CteRef { cte_name, .. } => { *counts.entry(cte_name.clone()).or_default() += 1; }
            Self::Leaf { .. } | Self::UnpartTable { .. } | Self::ValuesSelect { .. } => {}
            Self::ReAlias { input, .. } => input.count_cte_refs(counts),
            Self::ProjectFilterAggWindow { input, scalar_subs, .. } => {
                input.count_cte_refs(counts);
                for (_, sp) in scalar_subs { sp.count_cte_refs(counts); }
            }
            Self::WithCte { ctes, body } => {
                for (_, _, p) in ctes { p.count_cte_refs(counts); }
                body.count_cte_refs(counts);
            }
            Self::SetOp { left, right, .. } | Self::HashJoin { left, right, .. } => {
                left.count_cte_refs(counts); right.count_cte_refs(counts);
            }
            Self::SemiAntiJoin { outer, inner, .. } => {
                outer.count_cte_refs(counts); inner.count_cte_refs(counts);
            }
        }
    }
}

fn unsup(m: impl Into<String>) -> DbError { DbError::Unsupported(m.into()) }
fn sem(m: impl Into<String>) -> DbError { DbError::SemanticError(m.into()) }
fn ieq(a: &str, b: &str) -> bool { a.eq_ignore_ascii_case(b) }
fn esc_id(s: &str) -> String { format!("`{}`", s.replace('`', "``")) }

pub(crate) fn expr_contains_any_subquery_pub(node: &impl Visit) -> bool {
    visit_expressions(node, |e| {
        if matches!(e, E::Subquery(_) | E::Exists { .. } | E::In { target: a::InTarget::Subquery(_), .. }) {
            Break(())
        } else { Continue(()) }
    }).is_break()
}

fn collect_and_conjuncts_norm(e: &E, out: &mut Vec<E>) {
    match e {
        E::Nested(inner) => collect_and_conjuncts_norm(inner, out),
        E::BinaryOp { left, op: Op::And, right } => {
            collect_and_conjuncts_norm(left, out);
            collect_and_conjuncts_norm(right, out);
        }
        E::UnaryOp { op: UnaryOperator::Not, expr } => match dp::strip_nested(expr) {
            E::In { expr: lhs, target: a::InTarget::Subquery(sq), negated, global } => out.push(E::In {
                expr: lhs.clone(), target: a::InTarget::Subquery(sq.clone()), negated: !negated, global: *global,
            }),
            E::Exists { subquery, negated } => out.push(E::Exists { subquery: subquery.clone(), negated: !negated }),
            _ => out.push(e.clone()),
        },
        _ => out.push(e.clone()),
    }
}

fn combine_and(conjs: Vec<E>) -> Option<E> {
    // The plan is formatted and parsed again on a different execution boundary.
    // Preserve precedence when normalization stripped the outer parentheses.
    conjs.into_iter().map(|e| match e {
        E::BinaryOp { op: Op::Or | Op::Xor, .. } => E::Nested(Box::new(e)),
        _ => e,
    }).reduce(|acc, e| E::BinaryOp { left: Box::new(acc), op: Op::And, right: Box::new(e) })
}

fn extract_order_by_sql(q: &a::Query) -> DbResult<Vec<(String, bool, Option<bool>)>> {
    let Some(ob) = &q.order_by else { return Ok(Vec::new()) };
    let a::OrderByKind::Expressions(es) = &ob.kind else {
        return Err(unsup("unsupported ORDER BY form in distributed query"));
    };
    Ok(es.iter().map(|o| (fmt_sql(&o.expr), matches!(o.options.sort, Some(a::OrderBySort::Desc)), o.options.nulls_first)).collect())
}

/// Entry point called by `dist_plan::plan_query` for complex queries touching partitioned tables.
pub fn plan_relational_query(c: (&str, &str, &GlobalCatalogCache), q: &a::Query) -> DbResult<DistributedPlan> {
    if !q.locks.is_empty() {
        return Err(unsup("FOR UPDATE / FOR SHARE is not supported in complex distributed queries"));
    }
    let root = plan_rel_query(c, q, &HashMap::new())?;
    let (mut referenced_tables, mut has_unpart_table) = (Vec::new(), false);
    root.collect_refs(&mut referenced_tables, &mut has_unpart_table);
    Ok(DistributedPlan::Relational { root: Box::new(root), referenced_tables, has_unpart_table })
}

fn plan_rel_query(c: PlanCtx<'_>, q: &a::Query, cte_scope: &CteScope) -> DbResult<RelPlan> {
    if !q.locks.is_empty() {
        return Err(unsup("locking reads are not supported inside distributed relational subplans"));
    }
    if q.fetch.as_ref().is_some_and(|f| f.with_ties || f.percent) {
        return Err(unsup("FETCH ... WITH TIES / PERCENT is not supported"));
    }
    if let Some(ref with) = q.with {
        if with.recursive {
            return Err(unsup("recursive CTE (WITH RECURSIVE) is not supported in distributed SQL"));
        }
        let mut child_scope = cte_scope.clone();
        let mut seen_names = HashSet::new();
        let mut ctes = Vec::with_capacity(with.cte_tables.len());
        for cte in &with.cte_tables {
            let name = ident_name(&cte.alias.name);
            let low = name.to_ascii_lowercase();
            if !seen_names.insert(low.clone()) { return Err(sem(format!("duplicate CTE name '{name}'"))); }
            let col_aliases: Vec<String> = cte.alias.columns.iter().map(|c| ident_name(&c.name)).collect();
            let cte_plan = plan_rel_query(c, &cte.query, &child_scope)?;
            let cols = infer_cte_col_names(c, &cte.query, &col_aliases, &child_scope);
            child_scope.insert(low, cols);
            ctes.push((name, col_aliases, cte_plan));
        }
        let mut body_q = q.clone();
        body_q.with = None;
        let body = plan_rel_query(c, &body_q, &child_scope)?;
        return Ok(RelPlan::WithCte { ctes, body: Box::new(body) });
    }
    match q.body.as_ref() {
        Se::Query(inner_q) => {
            let (lim, off) = dp::extract_limit_offset(q)?;
            let inner = plan_rel_query(c, inner_q, cte_scope)?;
            if q.order_by.is_none() && lim.is_none() && off == 0 {
                Ok(inner)
            } else {
                let mut wrap = build_passthrough_wrapper_query()?;
                wrap.order_by = q.order_by.clone();
                wrap.limit_clause = q.limit_clause.clone();
                wrap.fetch = q.fetch.clone();
                Ok(RelPlan::ProjectFilterAggWindow {
                    input: Box::new(inner),
                    query_sql: fmt_sql(&St::Query(Box::new(wrap))),
                    scalar_subs: Vec::new(),
                })
            }
        }
        Se::SetOperation { op, set_quantifier, left, right } => {
            let kind = match (op, set_quantifier) {
                (SetOperator::Union, SetQuantifier::All) => RelSetOpKind::UnionAll,
                (SetOperator::Union, SetQuantifier::None | SetQuantifier::Distinct) => RelSetOpKind::UnionDistinct,
                (SetOperator::Intersect, SetQuantifier::None | SetQuantifier::Distinct) => RelSetOpKind::Intersect,
                (SetOperator::Except, SetQuantifier::None | SetQuantifier::Distinct) => RelSetOpKind::Except,
                _ => return Err(unsup(format!("unsupported set operation {op:?} {set_quantifier:?} in distributed SQL"))),
            };
            let left_p = plan_set_expr(c, left, cte_scope)?;
            let right_p = plan_set_expr(c, right, cte_scope)?;
            let order_by_sql = extract_order_by_sql(q)?;
            let (limit, offset) = dp::extract_limit_offset(q)?;
            Ok(RelPlan::SetOp { op: kind, left: Box::new(left_p), right: Box::new(right_p), order_by_sql, limit, offset })
        }
        Se::Select(sel) => plan_rel_select(c, q, sel, cte_scope),
        _ => Err(unsup("unsupported query body in distributed SQL")),
    }
}

fn plan_set_expr(c: PlanCtx<'_>, se: &Se, cte_scope: &CteScope) -> DbResult<RelPlan> {
    match se {
        Se::Query(q) => plan_rel_query(c, q, cte_scope),
        Se::Select(_) | Se::SetOperation { .. } => plan_rel_query(c, &make_query_from_body(se.clone()), cte_scope),
        _ => Err(unsup("unsupported set operation branch in distributed SQL")),
    }
}

fn make_query_from_body(body: Se) -> a::Query {
    a::Query {
        with: None, body: Box::new(body), order_by: None, limit_clause: None, fetch: None,
        locks: Vec::new(), for_clause: None, settings: None, format_clause: None, pipe_operators: Vec::new(),
    }
}

fn build_passthrough_wrapper_query() -> DbResult<a::Query> {
    let parsed = ps::parse_mysql_sql("SELECT * FROM __rel")?;
    let Some(St::Query(wq)) = parsed.statements.into_iter().next() else {
        return Err(DbError::Internal("failed to build wrapper query".into()));
    };
    Ok(*wq)
}

/// Infer output column names of a CTE or derived subquery, resolving `SELECT *` / `t.*` against
/// known catalog tables & CTEs. Returns `(known_cols_low, has_unknown_cols)` (BUG-T7).
fn infer_cte_col_names(c: PlanCtx<'_>, q: &a::Query, col_aliases: &[String], cte_scope: &CteScope) -> (HashSet<String>, bool) {
    if !col_aliases.is_empty() {
        return (col_aliases.iter().map(|s| s.to_ascii_lowercase()).collect(), false);
    }
    let mut cur = q.body.as_ref();
    loop {
        match cur {
            Se::Select(sel) => {
                let mut out = HashSet::new();
                let mut unknown = false;
                for it in &sel.projection {
                    match it {
                        Si::ExprWithAlias { alias, .. } => { out.insert(ident_name(alias).to_ascii_lowercase()); }
                        Si::UnnamedExpr(e) => {
                            if let Some(n) = dp::col_id_bare(e) { out.insert(n.to_ascii_lowercase()); }
                        }
                        Si::Wildcard(_) | Si::QualifiedWildcard(..) => {
                            if let Ok((_, cols, unk)) = collect_inner_aliases_and_cols(c, sel, cte_scope) {
                                out.extend(cols);
                                if unk { unknown = true; }
                            } else {
                                unknown = true;
                            }
                        }
                        _ => { unknown = true; }
                    }
                }
                return (out, unknown);
            }
            Se::SetOperation { left, .. } => cur = left.as_ref(),
            Se::Query(iq) => cur = iq.body.as_ref(),
            _ => return (HashSet::new(), true),
        }
    }
}

fn is_cte_table(name: &a::ObjectName, cte_scope: &CteScope) -> Option<String> {
    if name.0.len() == 1 {
        let low = object_name_last(name).to_ascii_lowercase();
        if cte_scope.contains_key(&low) { return Some(low); }
    }
    None
}

fn fast_path_out_cols(meta: &Meta, rel_alias: &str, sel: &a::Select) -> Option<Vec<RelCol>> {
    let vis = meta.schema.visible_columns();
    let table_scope = RowScope {
        bindings: vis.iter().enumerate().map(|(index, (_, col))| ColumnBinding {
            table_alias: Some(rel_alias.to_owned()),
            col_name: col.name.clone(),
            index,
            collation: col.collation,
        }).collect(),
    };
    let mut out = Vec::with_capacity(sel.projection.len());
    for it in &sel.projection {
        match it {
            Si::Wildcard(_) | Si::QualifiedWildcard(..) => {
                for (_, col) in &vis {
                    out.push(RelCol {
                        alias: Some(rel_alias.to_owned()),
                        name: col.name.clone(),
                        data_type: col.data_type.clone(),
                        collation: col.collation,
                    });
                }
            }
            Si::ExprWithAlias { expr, alias } => {
                let coll = expr_collation(expr, &table_scope);
                let dt = ex::try_resolve_col(expr, &table_scope)
                    .map(|i| vis[i].1.data_type.clone())
                    .unwrap_or(DataType::Text);
                out.push(RelCol { alias: Some(rel_alias.to_owned()), name: ident_name(alias), data_type: dt, collation: coll });
            }
            Si::UnnamedExpr(expr) => {
                let coll = expr_collation(expr, &table_scope);
                let (name, dt) = if let Some(i) = ex::try_resolve_col(expr, &table_scope) {
                    (vis[i].1.name.clone(), vis[i].1.data_type.clone())
                } else {
                    (String::new(), DataType::Text)
                };
                out.push(RelCol { alias: Some(rel_alias.to_owned()), name, data_type: dt, collation: coll });
            }
            _ => return None,
        }
    }
    Some(out)
}

enum FactorSource {
    Partitioned { meta: Meta, alias: String },
    Unpart { db: String, table: String, alias: String },
    Cte { cte_name: String, alias: String },
    Derived { plan: RelPlan, alias: String, col_aliases: Vec<String> },
}

impl FactorSource {
    fn alias(&self) -> &str {
        match self {
            Self::Partitioned { alias, .. } | Self::Unpart { alias, .. }
            | Self::Cte { alias, .. } | Self::Derived { alias, .. } => alias,
        }
    }
}

enum PlannedSubquery {
    In { lhs_expr: Box<E>, inner: RelPlan, negated: bool },
    CorrExists { inequalities: Vec<(E,String)>, corr_eqs: Vec<(E, String)>, inner: RelPlan, negated: bool },
    UncorrExists { inner: RelPlan, negated: bool },
}

fn collect_refs_in_expr(
    e: &E,
    qual_refs: &mut HashMap<String, HashSet<String>>,
    bare_refs: &mut HashSet<String>,
    wildcard_all: &mut bool,
    wildcard_aliases: &mut HashSet<String>,
) {
    let _: std::ops::ControlFlow<()> = visit_expressions(e, |sub| {
        match sub {
            E::Identifier(id) => { bare_refs.insert(ident_name(id).to_ascii_lowercase()); }
            E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                let q = ident_name(&ids[ids.len() - 2]).to_ascii_lowercase();
                let col = ident_name(&ids[ids.len() - 1]).to_ascii_lowercase();
                qual_refs.entry(q).or_default().insert(col);
            }
            E::Wildcard(_) => *wildcard_all = true,
            E::QualifiedWildcard(on, _) => { wildcard_aliases.insert(object_name_last(on).to_ascii_lowercase()); }
            _ => {}
        }
        Continue(())
    });
}

fn expr_referenced_aliases(
    e: &E,
    known_aliases: &HashSet<String>,
    col_owners: &HashMap<String, Vec<String>>,
    has_unknown_factor: bool,
) -> (HashSet<String>, bool) {
    let mut touched = HashSet::new();
    let mut ambig = false;
    let _: std::ops::ControlFlow<()> = visit_expressions(e, |sub| {
        match sub {
            E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                let q = ident_name(&ids[ids.len() - 2]).to_ascii_lowercase();
                if known_aliases.contains(&q) { touched.insert(q); } else { ambig = true; }
            }
            E::Identifier(id) => {
                if has_unknown_factor {
                    ambig = true;
                } else if let Some(owners) = col_owners.get(&ident_name(id).to_ascii_lowercase()) && owners.len() == 1 {
                    touched.insert(owners[0].clone());
                } else {
                    ambig = true;
                }
            }
            _ => {}
        }
        Continue(())
    });
    (touched, ambig)
}

fn plan_single_table_leaf(
    c: PlanCtx<'_>,
    meta: &Meta,
    alias: &str,
    col_indices: &[usize],
    pushed_filters: Vec<E>,
) -> DbResult<RelPlan> {
    let spec = meta.schema.partition.as_ref().ok_or_else(|| DbError::Internal("missing partition spec".into()))?;
    let where_expr = combine_and(pushed_filters);
    let scan = LogicalScan::bind(&meta.schema, Some(alias), where_expr.as_ref());
    let targets = dp::prune_targets_pub(&scan, spec)?;
    let (mut out_cols, mut col_sqls) = (Vec::with_capacity(col_indices.len()), Vec::with_capacity(col_indices.len()));
    for &ci in col_indices {
        let cd = &meta.schema.columns[ci];
        out_cols.push(RelCol { alias: Some(alias.to_owned()), name: cd.name.clone(), data_type: cd.data_type.clone(), collation: cd.collation });
        col_sqls.push(format!("{}.{}", esc_id(alias), esc_id(&cd.name)));
    }
    let from_tbl = if ieq(&meta.db_name, c.1) {
        format!("{} AS {}", esc_id(&meta.schema.name), esc_id(alias))
    } else {
        format!("{}.{} AS {}", esc_id(&meta.db_name), esc_id(&meta.schema.name), esc_id(alias))
    };
    let sql = match &where_expr {
        Some(w) => format!("SELECT {} FROM {from_tbl} WHERE {}", col_sqls.join(", "), fmt_sql(w)),
        None => format!("SELECT {} FROM {from_tbl}", col_sqls.join(", ")),
    };
    let sl = SortLimit { access: Some(scan.access_path()), collations: out_cols.iter().map(|c| c.collation).collect(), ..Default::default() };
    let scan = crate::dist_cell::join::JoinScan::projected(alias, col_indices, where_expr.as_ref().map(fmt_sql));
    Ok(RelPlan::Leaf {
        scan: Some(scan),
        plan: Box::new(DistributedPlan::DistributedSelect { meta: meta.clone(), targets, sql, params: Vec::new(), sl }),
        out_cols: Some(out_cols),
    })
}

fn plan_rel_select(c: PlanCtx<'_>, q: &a::Query, sel: &a::Select, cte_scope: &CteScope) -> DbResult<RelPlan> {
    if sel.qualify.is_some() || sel.top.is_some() || !matches!(&sel.group_by, a::GroupByExpr::Expressions(_, m) if m.is_empty()) {
        return Err(unsup("unsupported SELECT clause (QUALIFY / TOP / GROUP BY modifiers) in distributed SQL"));
    }
    if sel.from.is_empty() {
        let mut scalar_subs = Vec::new();
        let mut q_mut = q.clone();
        if expr_contains_any_subquery_pub(&q_mut) {
            extract_uncorr_scalars_in_node(c, &mut q_mut, &HashSet::new(), &HashSet::new(), cte_scope, &mut scalar_subs)?;
            if expr_contains_any_subquery_pub(&q_mut) {
                return Err(unsup("unsupported subquery in table-less SELECT in distributed SQL"));
            }
            return Ok(RelPlan::ProjectFilterAggWindow {
                input: Box::new(RelPlan::ValuesSelect { sql: "SELECT 1".into() }),
                query_sql: fmt_sql(&St::Query(Box::new(q_mut))),
                scalar_subs,
            });
        }
        return Ok(RelPlan::ValuesSelect { sql: fmt_sql(&St::Query(Box::new(q.clone()))) });
    }
    let first = &sel.from[0];

    // Fast path: clean single partitioned table -> preserve pruning, TwoStageAgg, DistributedWindow & CellCoprCache,
    // while computing exact `out_cols` so collations on aliases & `__corr_N` survive into parent operators (BUG-T8).
    if sel.from.len() == 1
        && first.joins.is_empty()
        && (crate::window::projection_has_window(&sel.projection)
            || (!dp::query_has_agg(sel) && (q.order_by.is_some() || q.limit_clause.is_some() || sel.distinct.is_some()))
            || (dp::query_has_agg(sel) && matches!(&sel.group_by, a::GroupByExpr::Expressions(g,_) if g.is_empty())))
        && !expr_contains_any_subquery_pub(q)
        && let Tf::Table { name, alias, .. } = &first.relation
        && is_cte_table(name, cte_scope).is_none()
    {
        let (db, tbl) = resolve_db_and_table(c.1, name)?;
        dp::check_not_internal_gidx_pub(&tbl)?;
        if let Some(meta) = c.2.get_cached(c.0, &db, &tbl)
            && let Some(leaf) = dp::plan_simple_query_leaf(c, q)?
        {
            let rel_alias = alias.as_ref().map(|a| ident_name(&a.name)).unwrap_or_else(|| meta.schema.name.clone());
            let out_cols = fast_path_out_cols(&meta, &rel_alias, sel);
            return Ok(RelPlan::Leaf { plan: Box::new(leaf), scan: None, out_cols });
        }
    }

    let mut factors: Vec<FactorSource> = Vec::with_capacity(sel.from.len() + first.joins.len());
    let mut join_ops: Vec<Jo> = Vec::with_capacity(sel.from.len() + first.joins.len());
    let mut alias_set: HashSet<String> = HashSet::new();
    let mut col_owners: HashMap<String, Vec<String>> = HashMap::new();
    let mut has_unknown_factor = false;

    let mut add_factor = |tf: &Tf| -> DbResult<()> {
        let src = match tf {
            Tf::Table { name, alias, .. } => {
                let raw_name = object_name_last(name);
                let rel_alias = alias.as_ref().map(|a| ident_name(&a.name)).unwrap_or(raw_name);
                let al_low = rel_alias.to_ascii_lowercase();
                if let Some(cte_low) = is_cte_table(name, cte_scope) {
                    if let Some((cols, unk)) = cte_scope.get(&cte_low) {
                        if *unk { has_unknown_factor = true; }
                        for col in cols { col_owners.entry(col.clone()).or_default().push(al_low.clone()); }
                    } else {
                        has_unknown_factor = true;
                    }
                    FactorSource::Cte { cte_name: cte_low, alias: rel_alias }
                } else {
                    let (db, tbl) = resolve_db_and_table(c.1, name)?;
                    dp::check_not_internal_gidx_pub(&tbl)?;
                    if let Some(meta) = c.2.get_cached(c.0, &db, &tbl) {
                        for (_, col) in meta.schema.visible_columns() {
                            col_owners.entry(col.name.to_ascii_lowercase()).or_default().push(al_low.clone());
                        }
                        FactorSource::Partitioned { meta, alias: rel_alias }
                    } else {
                        has_unknown_factor = true;
                        FactorSource::Unpart { db: db.into_owned(), table: tbl, alias: rel_alias }
                    }
                }
            }
            Tf::Derived { lateral, subquery, alias, .. } => {
                if *lateral { return Err(unsup("LATERAL derived table is not supported in distributed SQL")); }
                let Some(a) = alias else { return Err(sem("Every derived table must have its own alias")); };
                let rel_alias = ident_name(&a.name);
                let col_aliases: Vec<String> = a.columns.iter().map(|c| ident_name(&c.name)).collect();
                let plan = plan_rel_query(c, subquery, cte_scope)?;
                let (cols, unk) = infer_cte_col_names(c, subquery, &col_aliases, cte_scope);
                if unk { has_unknown_factor = true; }
                let al_low = rel_alias.to_ascii_lowercase();
                for col in cols { col_owners.entry(col).or_default().push(al_low.clone()); }
                FactorSource::Derived { plan, alias: rel_alias, col_aliases }
            }
            _ => return Err(unsup("unsupported table factor in distributed SQL")),
        };
        if !alias_set.insert(src.alias().to_ascii_lowercase()) {
            return Err(sem(format!("Not unique table/alias: '{}'", src.alias())));
        }
        factors.push(src);
        Ok(())
    };

    add_factor(&first.relation)?;
    for j in &first.joins { add_factor(&j.relation)?; join_ops.push(j.join_operator.clone()); }
    for extra in sel.from.iter().skip(1) {
        add_factor(&extra.relation)?;
        join_ops.push(Jo::CrossJoin(a::JoinConstraint::None));
        for j in &extra.joins { add_factor(&j.relation)?; join_ops.push(j.join_operator.clone()); }
    }

    let outer_col_names: HashSet<String> = col_owners.keys().cloned().collect();
    let mut scalar_subs: Vec<(String, RelPlan)> = Vec::new();
    let mut out_q = q.clone();
    out_q.with = None;
    let Se::Select(out_sel_pre) = out_q.body.as_mut() else { unreachable!() };
    for it in &mut out_sel_pre.projection {
        if let Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e, .. } | Si::ExprWithAliases { expr: e, .. } = it {
            extract_uncorr_scalars_in_node(c, e, &alias_set, &outer_col_names, cte_scope, &mut scalar_subs)?;
            if expr_contains_any_subquery_pub(e) {
                return Err(unsup("correlated or unsupported subquery in SELECT projection in distributed SQL"));
            }
        }
    }
    if let a::GroupByExpr::Expressions(ges, _) = &out_sel_pre.group_by && ges.iter().any(expr_contains_any_subquery_pub) {
        return Err(unsup("subquery in GROUP BY is not supported in distributed SQL"));
    }
    if let Some(ref mut h) = out_sel_pre.having {
        extract_uncorr_scalars_in_node(c, h, &alias_set, &outer_col_names, cte_scope, &mut scalar_subs)?;
        if expr_contains_any_subquery_pub(h) {
            return Err(unsup("correlated or unsupported subquery in HAVING in distributed SQL"));
        }
    }
    if let Some(ref mut ob) = out_q.order_by {
        extract_uncorr_scalars_in_node(c, ob, &alias_set, &outer_col_names, cte_scope, &mut scalar_subs)?;
        if expr_contains_any_subquery_pub(ob) {
            return Err(unsup("correlated or unsupported subquery in ORDER BY in distributed SQL"));
        }
    }
    for jop in &join_ops {
        if let Jo::Inner(On(e)) | Jo::Join(On(e)) | Jo::Left(On(e)) | Jo::LeftOuter(On(e)) | Jo::Right(On(e)) | Jo::RightOuter(On(e)) = jop
            && expr_contains_any_subquery_pub(e)
        {
            return Err(unsup("subquery in JOIN ON is not supported in distributed SQL"));
        }
    }

    let mut where_conjs = Vec::new();
    if let Some(ref w) = sel.selection { collect_and_conjuncts_norm(w, &mut where_conjs); }
    let mut grouped = Vec::new();
    let (mut normal_conjs, mut subqueries) = (Vec::new(), Vec::new());

    for cj in where_conjs {
        match cj {
            E::In { expr: lhs, target: a::InTarget::Subquery(sq), negated, .. } => {
                if expr_contains_any_subquery_pub(lhs.as_ref()) || matches!(lhs.as_ref(), E::Tuple(_)) {
                    return Err(unsup("unsupported IN subquery LHS in distributed SQL"));
                }
                if query_references_outer(c, &sq, &alias_set, &outer_col_names, cte_scope)? {
                    return Err(unsup("correlated IN subquery is not supported in distributed SQL"));
                }
                subqueries.push(PlannedSubquery::In { lhs_expr: lhs, inner: plan_rel_query(c, &sq, cte_scope)?, negated });
            }
            E::Exists { subquery: sq, negated } => {
                if !query_references_outer(c, &sq, &alias_set, &outer_col_names, cte_scope)? {
                    subqueries.push(PlannedSubquery::UncorrExists { inner: plan_rel_query(c, &sq, cte_scope)?, negated });
                } else {
                    let (corr_eqs, inequalities, inner) = decorrelate_exists(c, &sq, &alias_set, &outer_col_names, cte_scope)?;
                    subqueries.push(PlannedSubquery::CorrExists { corr_eqs, inequalities, inner, negated });
                }
            }
            mut other => {
                if expr_contains_any_subquery_pub(&other) {
                    let result = sqlparser::ast::visit_expressions_mut(&mut other, |e| {
                        if let E::Subquery(sq) = e {
                            match optimize::scalar_join(c, sq, &alias_set, &outer_col_names, cte_scope, grouped.len()) {
                                Ok(Some((join, value))) => { grouped.push(join); *e = value; }
                                Ok(None) => {}
                                Err(err) => return Break(err),
                            }
                        }
                        Continue(())
                    });
                    if let Break(err) = result { return Err(err); }
                    extract_uncorr_scalars_in_node(c, &mut other, &alias_set, &outer_col_names, cte_scope, &mut scalar_subs)?;
                }
                if expr_contains_any_subquery_pub(&other) {
                    return Err(unsup("unsupported subquery predicate (e.g. correlated scalar / IN inside OR) in distributed SQL"));
                }
                if ex::is_deterministic_expr(&other) {
                    normal_conjs.extend(optimize::common_terms(&other));
                    let (refs,ambiguous)=expr_referenced_aliases(&other,&alias_set,&col_owners,has_unknown_factor);
                    if !ambiguous && refs.len()>1 && matches!(dp::strip_nested(&other), E::BinaryOp {op: Op::Or,..}) {
                        for a in &refs {
                            if let Some(filter)=optimize::local_or(&other,a,&alias_set,&col_owners) {
                                normal_conjs.push(filter);
                            }
                        }
                    }
                }
                normal_conjs.push(other);
            }
        }
    }

    // Safe single-table WHERE pushdown (BUG-T7: skip bare-ident pushdown if any factor has unknown cols).
    let mut pushable = vec![true; factors.len()];
    let mut all_inner = true;
    for (idx, jop) in join_ops.iter().enumerate() {
        let right = matches!(jop, Jo::Right(_) | Jo::RightOuter(_));
        if right {
            for p in &mut pushable[..=idx] { *p = false; }
        }
        all_inner &= matches!(jop, Jo::Inner(_) | Jo::Join(_) | Jo::CrossJoin(_));
        if !all_inner && !right { pushable[idx + 1] = false; }
    }
    let (mut pushed_per_factor, mut residual_where) = (vec![Vec::new(); factors.len()], Vec::new());
    for cj in normal_conjs {
        // Don't push expressions referencing scalar subquery placeholders down to a Cell!
        let has_scalar_ph = visit_expressions(&cj, |sub| {
            if let E::Identifier(id) = sub && id.value.starts_with("__smdb_scalar_") { Break(()) } else { Continue(()) }
        }).is_break();
        let (touched, ambig) = expr_referenced_aliases(&cj, &alias_set, &col_owners, has_unknown_factor);
        if !has_scalar_ph && !ambig && touched.len() == 1
            && let Some(only) = touched.iter().next()
            && let Some(fi) = factors.iter().position(|f| ieq(f.alias(), only))
            && pushable[fi] && matches!(factors[fi], FactorSource::Partitioned { .. })
        {
            pushed_per_factor[fi].push(cj);
            continue;
        }
        residual_where.push(cj);
    }

    // Column pruning across every clause (BUG-T8: visible_columns() only!).
    let (mut qual_refs, mut bare_refs, mut wildcard_all, mut wildcard_aliases) =
        (HashMap::<String, HashSet<String>>::new(), HashSet::<String>::new(), false, HashSet::<String>::new());
    for it in &sel.projection {
        match it {
            Si::Wildcard(_) => wildcard_all = true,
            Si::QualifiedWildcard(a::SelectItemQualifiedWildcardKind::ObjectName(o), _) => {
                wildcard_aliases.insert(object_name_last(o).to_ascii_lowercase());
            }
            Si::QualifiedWildcard(q, _) => {
                wildcard_aliases.insert(q.to_string().trim_end_matches(".*").trim_matches(['`', '"']).to_ascii_lowercase());
            }
            Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e, .. } | Si::ExprWithAliases { expr: e, .. } => {
                collect_refs_in_expr(e, &mut qual_refs, &mut bare_refs, &mut wildcard_all, &mut wildcard_aliases);
            }
        }
    }
    let mut ref_expr = |e: &E| collect_refs_in_expr(e, &mut qual_refs, &mut bare_refs, &mut wildcard_all, &mut wildcard_aliases);
    for cj in &residual_where { ref_expr(cj); }
    for g in &grouped { for (oe, _) in &g.keys { ref_expr(oe); } }
    if let a::GroupByExpr::Expressions(ges, _) = &sel.group_by { for g in ges { ref_expr(g); } }
    if let Some(ref h) = sel.having { ref_expr(h); }
    if let Some(a::OrderByKind::Expressions(oes)) = q.order_by.as_ref().map(|o| &o.kind) { for o in oes { ref_expr(&o.expr); } }
    for jop in &join_ops {
        if let Jo::Inner(On(e)) | Jo::Join(On(e)) | Jo::Left(On(e)) | Jo::LeftOuter(On(e)) | Jo::Right(On(e)) | Jo::RightOuter(On(e)) = jop { ref_expr(e); }
    }
    for sq in &subqueries {
        match sq {
            PlannedSubquery::In { lhs_expr, .. } => ref_expr(lhs_expr),
            PlannedSubquery::CorrExists { corr_eqs, inequalities, .. } => for (oe, _) in corr_eqs.iter().chain(inequalities) { ref_expr(oe); },
            PlannedSubquery::UncorrExists { .. } => {}
        }
    }

    if !grouped.is_empty() && wildcard_all {
        return Err(unsup("unqualified wildcard with a correlated scalar aggregate"));
    }
    let mut scores: Vec<_> = pushed_per_factor.iter().map(|p| p.iter().map(|e| match dp::strip_nested(e) {
        E::BinaryOp { op: Op::Eq, right, .. } if matches!(right.as_ref(), E::Value(_)) => 4,
        E::BinaryOp { op: Op::Eq, left, .. } if matches!(left.as_ref(), E::Value(_)) => 4,
        E::Like { .. } | E::BinaryOp { op: Op::Or, .. } => 3,
        _ => 1,
    }).sum::<usize>()).collect();
    let mut factor_plans: Vec<(String, RelPlan)> = Vec::with_capacity(factors.len());
    for (fi, src) in factors.into_iter().enumerate() {
        let al_low = src.alias().to_ascii_lowercase();
        let p = match src {
            FactorSource::Partitioned { meta, alias } => {
                let want_all = wildcard_all || wildcard_aliases.contains(&al_low);
                let vis = meta.schema.visible_columns();
                let mut indices: Vec<usize> = if want_all {
                    vis.iter().map(|(i, _)| *i).collect()
                } else {
                    let qset = qual_refs.get(&al_low);
                    vis.iter().filter_map(|&(i, col)| {
                        let cl = col.name.to_ascii_lowercase();
                        (qset.is_some_and(|s| s.contains(&cl)) || bare_refs.contains(&cl)).then_some(i)
                    }).collect()
                };
                if indices.is_empty() && let Some(&(i, _)) = vis.first() { indices.push(i); }
                plan_single_table_leaf(c, &meta, &alias, &indices, std::mem::take(&mut pushed_per_factor[fi]))?
            }
            FactorSource::Unpart { db, table, alias } => RelPlan::UnpartTable { db, table, alias },
            FactorSource::Cte { cte_name, alias } => RelPlan::CteRef { cte_name, alias },
            FactorSource::Derived { plan, alias, col_aliases } => RelPlan::ReAlias { input: Box::new(plan), alias, col_aliases, scalar_group_key: None },
        };
        factor_plans.push((al_low, p));
    }

    // An IN predicate depending only on a single input can eliminate rows before
    // they enter the inner join. Never move it through an outer join.
    if all_inner && factor_plans.len() > 1 {
        let mut rest = Vec::new();
        for sq in subqueries {
            if let PlannedSubquery::In { lhs_expr, inner, negated } = sq {
                let (refs, ambiguous) = expr_referenced_aliases(&lhs_expr, &alias_set, &col_owners, has_unknown_factor);
                if !ambiguous && refs.len()==1 && ex::is_deterministic_expr(&lhs_expr)
                    && let Some(idx) = factor_plans.iter().position(|(al,_)| refs.contains(al)) {
                    let outer = factor_plans[idx].1.clone();
                    factor_plans[idx].1 = RelPlan::SemiAntiJoin {
                        outer: Box::new(outer), inner: Box::new(inner),
                        kind: SemiAntiKind::InSubquery { outer_expr_sql: fmt_sql(&lhs_expr), negated },
                    };
                    if !negated { scores[idx] += 4; }
                } else { rest.push(PlannedSubquery::In { lhs_expr, inner, negated }); }
            } else { rest.push(sq); }
        }
        subqueries = rest;
    }
    optimize::join_graph(&mut factor_plans, &mut join_ops, &mut residual_where, &col_owners,
        &alias_set, has_unknown_factor, &scores, !wildcard_all);

    // Fold left-deep HashJoin chain.
    let mut it = factor_plans.into_iter();
    let (first_al, mut cur_plan) = it.next().unwrap();
    let mut left_aliases: HashSet<String> = HashSet::from([first_al]);
    for ((right_al, right_plan), jop) in it.zip(join_ops) {
        let (join_type, on_opt) = match &jop {
            Jo::Inner(On(e)) | Jo::Join(On(e)) | Jo::CrossJoin(On(e)) => (ShuffleJoinType::Inner, Some(e)),
            Jo::Left(On(e)) | Jo::LeftOuter(On(e)) => (ShuffleJoinType::Left, Some(e)),
            Jo::Right(On(e)) | Jo::RightOuter(On(e)) => (ShuffleJoinType::Right, Some(e)),
            Jo::CrossJoin(a::JoinConstraint::None) | Jo::Inner(a::JoinConstraint::None) | Jo::Join(a::JoinConstraint::None) => (ShuffleJoinType::Cross, None),
            _ => return Err(unsup("only INNER/LEFT/RIGHT/CROSS JOINs are supported in distributed JOINs")),
        };
        let (mut equi_pairs_sql, mut residual_on) = (Vec::new(), Vec::new());
        if let Some(on_e) = on_opt {
            let mut on_conjs = Vec::new();
            collect_and_conjuncts_norm(on_e, &mut on_conjs);
            let right_only = HashSet::from([right_al.clone()]);
            for cj in on_conjs {
                if let E::BinaryOp { left: el, op: Op::Eq, right: er } = dp::strip_nested(&cj) {
                    let (tl, al) = expr_referenced_aliases(el, &alias_set, &col_owners, has_unknown_factor);
                    let (tr, ar) = expr_referenced_aliases(er, &alias_set, &col_owners, has_unknown_factor);
                    let l_l = !al && !tl.is_empty() && tl.is_subset(&left_aliases);
                    let r_r = !ar && !tr.is_empty() && tr.is_subset(&right_only);
                    let r_l = !ar && !tr.is_empty() && tr.is_subset(&left_aliases);
                    let l_r = !al && !tl.is_empty() && tl.is_subset(&right_only);
                    if l_l && r_r { equi_pairs_sql.push((fmt_sql(el), fmt_sql(er))); continue; }
                    if l_r && r_l { equi_pairs_sql.push((fmt_sql(er), fmt_sql(el))); continue; }
                }
                residual_on.push(cj);
            }
            if equi_pairs_sql.is_empty() && join_type != ShuffleJoinType::Cross {
                if join_type == ShuffleJoinType::Inner {
                    // Fallback non-equi INNER JOIN to Cross + residual_on!
                    cur_plan = RelPlan::HashJoin {
                        left: Box::new(cur_plan), right: Box::new(right_plan), join_type: ShuffleJoinType::Cross,
                        equi_pairs_sql, residual_on_sql: combine_and(residual_on).map(|e| fmt_sql(&e)),
                    };
                    left_aliases.insert(right_al);
                    continue;
                }
                return Err(unsup("distributed OUTER JOIN requires at least one equi-join ON predicate"));
            }
        }
        cur_plan = RelPlan::HashJoin {
            left: Box::new(cur_plan),
            right: Box::new(right_plan),
            join_type,
            equi_pairs_sql,
            residual_on_sql: combine_and(residual_on).map(|e| fmt_sql(&e)),
        };
        left_aliases.insert(right_al);
    }

    for g in grouped {
        cur_plan = RelPlan::HashJoin {
            left: Box::new(cur_plan), right: Box::new(g.plan), join_type: ShuffleJoinType::Left,
            equi_pairs_sql: g.keys.into_iter().map(|(e, name)| (fmt_sql(&e),name)).collect(),
            residual_on_sql: None,
        };
    }
    for sq in subqueries {
        let (inner, kind) = match sq {
            PlannedSubquery::In { lhs_expr, inner, negated } => (inner, SemiAntiKind::InSubquery { outer_expr_sql: fmt_sql(&lhs_expr), negated }),
            PlannedSubquery::CorrExists { corr_eqs, inequalities, inner, negated } => (
                inner,
                SemiAntiKind::CorrelatedExists { inequalities: inequalities.into_iter().map(|(e,n)| (fmt_sql(&e),n)).collect(), corr_eqs_sql: corr_eqs.into_iter().map(|(oe, ie)| (fmt_sql(&oe), ie)).collect(), negated },
            ),
            PlannedSubquery::UncorrExists { inner, negated } => (inner, SemiAntiKind::UncorrelatedExists { negated }),
        };
        cur_plan = RelPlan::SemiAntiJoin { outer: Box::new(cur_plan), inner: Box::new(inner), kind };
    }

    if crate::window::projection_has_window(&sel.projection) {
        crate::window::validate_window_projection(&sel.projection)?;
    }
    let Se::Select(out_sel) = out_q.body.as_mut() else { unreachable!() };
    out_sel.selection = combine_and(residual_where);
    let Se::Select(ph_sel) = *build_passthrough_wrapper_query()?.body else { unreachable!() };
    out_sel.from = ph_sel.from;
    Ok(RelPlan::ProjectFilterAggWindow { input: Box::new(cur_plan), query_sql: fmt_sql(&St::Query(Box::new(out_q))), scalar_subs })
}

fn extract_uncorr_scalars_in_node<N: sqlparser::ast::VisitMut>(
    c: PlanCtx<'_>,
    node: &mut N,
    outer_aliases: &HashSet<String>,
    outer_cols: &HashSet<String>,
    cte_scope: &CteScope,
    scalar_subs: &mut Vec<(String, RelPlan)>,
) -> DbResult<()> {
    let mut err: Option<DbError> = None;
    let _ = sqlparser::ast::visit_expressions_mut(node, |e| {
        if err.is_some() { return Break(()); }
        if let E::Subquery(sq) = e {
            match query_references_outer(c, sq, outer_aliases, outer_cols, cte_scope) {
                Ok(false) => match plan_rel_query(c, sq, cte_scope) {
                    Ok(plan) => {
                        let tag = format!("__smdb_scalar_{}", scalar_subs.len());
                        scalar_subs.push((tag.clone(), plan));
                        *e = E::Identifier(a::Ident::new(tag));
                    }
                    Err(e2) => { err = Some(e2); return Break(()); }
                },
                Ok(true) => {}
                Err(e2) => { err = Some(e2); return Break(()); }
            }
        }
        Continue(())
    });
    if let Some(e) = err { return Err(e); }
    Ok(())
}

fn collect_inner_aliases_and_cols(c: PlanCtx<'_>, sel: &a::Select, cte_scope: &CteScope) -> DbResult<(HashSet<String>, HashSet<String>, bool)> {
    let (mut aliases, mut cols, mut unknown) = (HashSet::new(), HashSet::new(), false);
    let mut visit_tf = |tf: &Tf| -> DbResult<()> {
        match tf {
            Tf::Table { name, alias, .. } => {
                let al = alias.as_ref().map(|a| ident_name(&a.name)).unwrap_or_else(|| object_name_last(name));
                aliases.insert(al.to_ascii_lowercase());
                if let Some(cte_low) = is_cte_table(name, cte_scope) {
                    if let Some((cs, unk)) = cte_scope.get(&cte_low) {
                        cols.extend(cs.iter().cloned());
                        if *unk { unknown = true; }
                    } else { unknown = true; }
                } else {
                    let (db, tbl) = resolve_db_and_table(c.1, name)?;
                    if let Some(meta) = c.2.get_cached(c.0, &db, &tbl) {
                        for (_, col) in meta.schema.visible_columns() { cols.insert(col.name.to_ascii_lowercase()); }
                    } else {
                        unknown = true;
                    }
                }
            }
            Tf::Derived { subquery, alias: Some(a), .. } => {
                aliases.insert(ident_name(&a.name).to_ascii_lowercase());
                let cal: Vec<String> = a.columns.iter().map(|c| ident_name(&c.name)).collect();
                let (cs, unk) = infer_cte_col_names(c, subquery, &cal, cte_scope);
                cols.extend(cs);
                if unk { unknown = true; }
            }
            _ => { unknown = true; }
        }
        Ok(())
    };
    for twj in &sel.from {
        visit_tf(&twj.relation)?;
        for j in &twj.joins { visit_tf(&j.relation)?; }
    }
    Ok((aliases, cols, unknown))
}

fn expr_refs_outer(
    e: &E,
    outer_aliases: &HashSet<String>,
    outer_cols: &HashSet<String>,
    inner_aliases: &HashSet<String>,
    inner_cols: &HashSet<String>,
    inner_has_unknown: bool,
) -> bool {
    visit_expressions(e, |sub| {
        let hit = match sub {
            E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                let q = ident_name(&ids[ids.len() - 2]).to_ascii_lowercase();
                !inner_aliases.contains(&q) && outer_aliases.contains(&q)
            }
            // BUG-T7: When inner has unknown columns (unpart or unresolved wildcard), bare identifiers
            // must NOT be guessed as outer references (inner scope shadows outer scope in SQL).
            E::Identifier(id) if !inner_has_unknown => {
                let low = ident_name(id).to_ascii_lowercase();
                !inner_cols.contains(&low) && outer_cols.contains(&low)
            }
            _ => false,
        };
        if hit { Break(()) } else { Continue(()) }
    }).is_break()
}

fn expr_refs_inner(e: &E, inner_aliases: &HashSet<String>, inner_cols: &HashSet<String>, inner_has_unknown: bool) -> bool {
    visit_expressions(e, |sub| {
        let hit = match sub {
            E::CompoundIdentifier(ids) if ids.len() >= 2 => inner_aliases.contains(&ident_name(&ids[ids.len() - 2]).to_ascii_lowercase()),
            E::Identifier(id) => inner_has_unknown || inner_cols.contains(&ident_name(id).to_ascii_lowercase()),
            _ => false,
        };
        if hit { Break(()) } else { Continue(()) }
    }).is_break()
}

fn query_references_outer(c: PlanCtx<'_>, q: &a::Query, outer_aliases: &HashSet<String>, outer_cols: &HashSet<String>, cte_scope: &CteScope) -> DbResult<bool> {
    match q.body.as_ref() {
        Se::Select(sel) => {
            let (ia, ic, unk) = collect_inner_aliases_and_cols(c, sel, cte_scope)?;
            let mut found = false;
            let _ = visit_expressions(q, |e| {
                if expr_refs_outer(e, outer_aliases, outer_cols, &ia, &ic, unk) { found = true; Break(()) } else { Continue(()) }
            });
            Ok(found)
        }
        Se::Query(iq) => query_references_outer(c, iq, outer_aliases, outer_cols, cte_scope),
        Se::SetOperation { left, right, .. } => Ok(
            query_references_outer(c, &make_query_from_body((**left).clone()), outer_aliases, outer_cols, cte_scope)?
                || query_references_outer(c, &make_query_from_body((**right).clone()), outer_aliases, outer_cols, cte_scope)?,
        ),
        _ => Ok(false),
    }
}

/// Decorrelate `EXISTS (SELECT ... FROM inner WHERE d.id = a.grp AND <inner_only>)` into
/// `(corr_eqs: Vec<(outer_expr, inner_col_name)>, inner_plan)`.
fn decorrelate_exists(
    c: PlanCtx<'_>,
    sq: &a::Query,
    outer_aliases: &HashSet<String>,
    outer_cols: &HashSet<String>,
    cte_scope: &CteScope,
) -> DbResult<(Vec<(E, String)>, Vec<(E, String)>, RelPlan)> {
    let Se::Select(sel) = sq.body.as_ref() else {
        return Err(unsup("correlated EXISTS with set operation is not supported in distributed SQL"));
    };
    if sq.with.is_some() || sq.limit_clause.is_some() || sq.fetch.is_some()
        || sel.having.is_some() || dp::query_has_agg(sel) || crate::window::projection_has_window(&sel.projection)
    {
        return Err(unsup("correlated EXISTS with GROUP BY / HAVING / LIMIT / WINDOW is not supported in distributed SQL"));
    }
    let (ia, ic, unk) = collect_inner_aliases_and_cols(c, sel, cte_scope)?;
    // BUG-T7: Reject outer references inside inner JOIN ON (or inner FROM derived tables).
    for twj in &sel.from {
        for j in &twj.joins {
            if let Jo::Inner(On(e)) | Jo::Join(On(e)) | Jo::Left(On(e)) | Jo::LeftOuter(On(e))
                | Jo::Right(On(e)) | Jo::RightOuter(On(e)) | Jo::FullOuter(On(e)) = &j.join_operator
                && expr_refs_outer(e, outer_aliases, outer_cols, &ia, &ic, unk)
            {
                return Err(unsup("correlated EXISTS with outer reference in JOIN ON is not supported in distributed SQL"));
            }
        }
    }
    let Some(ref w) = sel.selection else {
        return Err(unsup("correlated EXISTS requires a WHERE correlation predicate"));
    };
    let mut conjs = Vec::new();
    collect_and_conjuncts_norm(w, &mut conjs);

    let mut neq = Vec::new();
    let (mut corr_eqs, mut local_inner_conjs) = (Vec::new(), Vec::new());
    for cj in conjs {
        if !expr_refs_outer(&cj, outer_aliases, outer_cols, &ia, &ic, unk) {
            local_inner_conjs.push(cj);
            continue;
        }
        if let E::BinaryOp { left: el, op: op @ (Op::Eq | Op::NotEq), right: er } = dp::strip_nested(&cj) {
            let pairs = if *op == Op::Eq { &mut corr_eqs } else { &mut neq };
            let lo = expr_refs_outer(el, outer_aliases, outer_cols, &ia, &ic, unk);
            let li = expr_refs_inner(el, &ia, &ic, unk);
            let ro = expr_refs_outer(er, outer_aliases, outer_cols, &ia, &ic, unk);
            let ri = expr_refs_inner(er, &ia, &ic, unk);
            if lo && !li && ri && !ro { pairs.push((el.as_ref().clone(), er.as_ref().clone())); continue; }
            if ro && !ri && li && !lo { pairs.push((er.as_ref().clone(), el.as_ref().clone())); continue; }
        }
        return Err(unsup("non-equi or disjunctive correlated EXISTS predicate is not supported in distributed SQL"));
    }
    if corr_eqs.is_empty() {
        return Err(unsup("correlated EXISTS requires at least one conjunctive equi-join predicate"));
    }

    let mut inner_sel = (**sel).clone();
    inner_sel.distinct = None;
    inner_sel.selection = combine_and(local_inner_conjs);
    inner_sel.projection = corr_eqs.iter().chain(&neq).enumerate().map(|(i, (_, ie))| Si::ExprWithAlias {
        expr: ie.clone(), alias: a::Ident::new(format!("__corr_{i}")),
    }).collect();
    let inner_plan = plan_rel_query(c, &make_query_from_body(Se::Select(Box::new(inner_sel))), cte_scope)?;
    let inequalities = neq.into_iter().enumerate().map(|(i,(oe,_))| (oe,format!("__corr_{}", corr_eqs.len()+i))).collect();
    let out_pairs = corr_eqs.into_iter().enumerate().map(|(i, (oe, _))| (oe, format!("__corr_{i}"))).collect();
    Ok((out_pairs, inequalities, inner_plan))
}

// ---------------------------------------------------------------------------
// Compiled in-memory relational evaluators executed by Router under shared QueryQos
// ---------------------------------------------------------------------------

fn check_row_cap(n: usize) -> DbResult<()> {
    if n > MAX_REL_ROWS {
        return Err(DbError::QueryLimitExceeded(format!("distributed relational query exceeded row limit ({MAX_REL_ROWS})")));
    }
    Ok(())
}

pub fn eval_rel_set_op(
    op: RelSetOpKind,
    mut left: RelTable,
    right: RelTable,
    order_by_sql: &[(String, bool, Option<bool>)],
    limit: Option<usize>,
    offset: usize,
    qos: &QueryQos,
) -> DbResult<RelTable> {
    if left.cols.len() != right.cols.len() {
        return Err(sem(format!("The used SELECT statements have a different number of columns ({} vs {})", left.cols.len(), right.cols.len())));
    }
    let cols: Vec<RelCol> = left.cols.iter().zip(&right.cols).map(|(lc, rc)| RelCol {
        alias: None,
        name: lc.name.clone(),
        data_type: if lc.data_type == rc.data_type { lc.data_type.clone() } else { DataType::Text },
        collation: combine_collation(lc.collation, rc.collation),
    }).collect();
    let colls: Vec<Collation> = cols.iter().map(|c| c.collation).collect();
    let vis = colls.len();

    let mut rows = match op {
        RelSetOpKind::UnionAll | RelSetOpKind::UnionDistinct => {
            check_row_cap(left.rows.len().saturating_add(right.rows.len()))?;
            for r in &right.rows { qos.try_alloc(approx_row_bytes(r))?; }
            left.rows.extend(right.rows);
            if op == RelSetOpKind::UnionDistinct { dedup_rows_collated(left.rows, vis, &colls, Some(qos))? } else { left.rows }
        }
        RelSetOpKind::Intersect | RelSetOpKind::Except => {
            let right_dedup = dedup_rows_collated(right.rows, vis, &colls, Some(qos))?;
            let mut rset: HashMap<Vec<EqKey>, Vec<Row>> = HashMap::with_capacity(right_dedup.len());
            for r in right_dedup {
                let k: Vec<EqKey> = r.iter().zip(&colls).map(|(v, &c)| EqKey::from_datum(v, c)).collect();
                rset.entry(k).or_default().push(r);
            }
            let left_dedup = dedup_rows_collated(left.rows, vis, &colls, Some(qos))?;
            let want_match = op == RelSetOpKind::Intersect;
            let mut out = Vec::new();
            let mut kbuf = Vec::with_capacity(vis);
            for (idx, r) in left_dedup.into_iter().enumerate() {
                if (idx & 255) == 0 { qos.check_deadline()?; }
                kbuf.clear();
                kbuf.extend(r.iter().zip(&colls).map(|(v, &c)| EqKey::from_datum(v, c)));
                let found = rset.get(&kbuf).is_some_and(|b| b.iter().any(|er| datums_eq_collated(er, &r, &colls)));
                if found == want_match { out.push(r); }
            }
            out
        }
    };

    if !order_by_sql.is_empty() || offset > 0 || limit.is_some() {
        let sc = RelTable { cols: cols.clone(), rows: Vec::new() }.build_scope();
        let (mut ord_spec, mut extra_steps, mut eff_colls) = (Vec::with_capacity(order_by_sql.len()), Vec::new(), colls);
        for (expr_sql, desc, nf) in order_by_sql {
            let parsed = parse_single_expr(expr_sql)?;
            if let E::Value(v) = parsed.as_ref() && let V::Number(n, _) = &v.value && let Ok(pos) = n.parse::<usize>() {
                let ci = pos.checked_sub(1).filter(|&i| i < vis).ok_or_else(|| sem(format!("ORDER BY ordinal {pos} out of range")))?;
                ord_spec.push((ci, *desc, *nf));
            } else if let Some(ci) = ex::try_resolve_col(&parsed, &sc) {
                ord_spec.push((ci, *desc, *nf));
            } else {
                let slot = vis + extra_steps.len();
                eff_colls.push(expr_collation(&parsed, &sc));
                extra_steps.push(EvalStep::compile(&parsed, &sc));
                ord_spec.push((slot, *desc, *nf));
            }
        }
        if !extra_steps.is_empty() {
            for r in &mut rows {
                for st in &extra_steps { let v = st.eval(r, &sc)?; r.push(v); }
            }
        }
        sort_and_slice_collated_nf(&mut rows, &ord_spec, offset, limit, &eff_colls);
        if !extra_steps.is_empty() { for r in &mut rows { r.truncate(vis); } }
    }
    Ok(RelTable { cols, rows })
}

pub fn eval_rel_hash_join(
    left: RelTable,
    right: RelTable,
    join_type: ShuffleJoinType,
    equi_pairs_sql: &[(String, String)],
    residual_on_sql: Option<&str>,
    qos: &QueryQos,
) -> DbResult<RelTable> {
    let left_scope = left.build_scope();
    let right_scope = right.build_scope();
    let mut out_cols = left.cols;
    out_cols.extend(right.cols);
    let combined_scope = RelTable { cols: out_cols.clone(), rows: Vec::new() }.build_scope();

    let (mut l_steps, mut r_steps, mut join_colls) = (
        Vec::with_capacity(equi_pairs_sql.len()),
        Vec::with_capacity(equi_pairs_sql.len()),
        Vec::with_capacity(equi_pairs_sql.len()),
    );
    for (ls, rs) in equi_pairs_sql {
        let (le, re) = (parse_single_expr(ls)?, parse_single_expr(rs)?);
        join_colls.push(combine_collation(expr_collation(&le, &left_scope), expr_collation(&re, &right_scope)));
        l_steps.push(EvalStep::compile(&le, &left_scope));
        r_steps.push(EvalStep::compile(&re, &right_scope));
    }
    let residual_pred = residual_on_sql
        .map(|s| Ok::<_, DbError>(PredStep::compile(parse_single_expr(s)?.as_ref(), &combined_scope)))
        .transpose()?;

    if join_type == ShuffleJoinType::Cross {
        let mut out_rows = Vec::new();
        let mut scratch = Vec::with_capacity(out_cols.len());
        for (li, lrow) in left.rows.iter().enumerate() {
            if (li & 63) == 0 { qos.check_deadline()?; }
            for (ri, rrow) in right.rows.iter().enumerate() {
                if (ri & 255) == 0 { qos.check_deadline()?; }
                scratch.clear();
                scratch.extend_from_slice(lrow);
                scratch.extend_from_slice(rrow);
                if let Some(ref pred) = residual_pred && !pred.eval(&scratch, &combined_scope)? { continue; }
                check_row_cap(out_rows.len() + 1)?;
                qos.try_alloc(approx_row_bytes(&scratch))?;
                out_rows.push(scratch.clone());
            }
        }
        return Ok(RelTable { cols: out_cols, rows: out_rows });
    }

    let mut exact_flags = vec![0u8; join_colls.len()];
    let mut need_exact = false;
    let mut buckets: HashMap<Vec<EqKey>, Vec<(usize, Vec<Datum>)>> = HashMap::with_capacity(right.rows.len());
    for (ri, rrow) in right.rows.iter().enumerate() {
        if (ri & 255) == 0 { qos.check_deadline()?; }
        let (mut raw_key, mut eq_key, mut has_null) = (Vec::with_capacity(r_steps.len()), Vec::with_capacity(r_steps.len()), false);
        for (st, &c) in r_steps.iter().zip(&join_colls) {
            let v = st.eval(rrow, &right_scope)?;
            if v.is_null() { has_null = true; break; }
            eq_key.push(EqKey::from_datum(&v, c));
            raw_key.push(v);
        }
        if has_null { continue; }
        if !need_exact && ex::update_exact_col_flags(&raw_key, &join_colls, &mut exact_flags) { need_exact = true; }
        qos.try_alloc(approx_row_bytes(&raw_key) + 32)?;
        buckets.entry(eq_key).or_default().push((ri, raw_key));
    }

    let llen = left_scope.bindings.len();
    let rlen = out_cols.len() - llen;
    let null_left = vec![Datum::Null; llen];
    let null_right = vec![Datum::Null; rlen];
    let mut right_matched = if join_type == ShuffleJoinType::Right { vec![false; right.rows.len()] } else { Vec::new() };
    let mut out_rows = Vec::new();
    let (mut l_raw, mut l_eq, mut scratch) = (Vec::with_capacity(l_steps.len()), Vec::with_capacity(l_steps.len()), Vec::with_capacity(out_cols.len()));
    for (li, lrow) in left.rows.into_iter().enumerate() {
        if (li & 255) == 0 { qos.check_deadline()?; }
        l_raw.clear();
        l_eq.clear();
        let mut has_null = false;
        for (st, &c) in l_steps.iter().zip(&join_colls) {
            let v = st.eval(&lrow, &left_scope)?;
            if v.is_null() { has_null = true; break; }
            l_eq.push(EqKey::from_datum(&v, c));
            l_raw.push(v);
        }
        if !has_null && !need_exact && ex::update_exact_col_flags(&l_raw, &join_colls, &mut exact_flags) { need_exact = true; }
        let mut matched = false;
        if !has_null && let Some(cands) = buckets.get(&l_eq) {
            for (ri, r_raw) in cands {
                if need_exact && !datums_eq_collated(&l_raw, r_raw, &join_colls) { continue; }
                scratch.clear();
                scratch.extend_from_slice(&lrow);
                scratch.extend_from_slice(&right.rows[*ri]);
                if let Some(ref pred) = residual_pred && !pred.eval(&scratch, &combined_scope)? { continue; }
                check_row_cap(out_rows.len() + 1)?;
                qos.try_alloc(approx_row_bytes(&scratch))?;
                out_rows.push(scratch.clone());
                matched = true;
                if join_type == ShuffleJoinType::Right { right_matched[*ri] = true; }
            }
        }
        if !matched && join_type == ShuffleJoinType::Left {
            let mut combined = Vec::with_capacity(lrow.len() + rlen);
            combined.extend(lrow);
            combined.extend_from_slice(&null_right);
            check_row_cap(out_rows.len() + 1)?;
            qos.try_alloc(approx_row_bytes(&combined))?;
            out_rows.push(combined);
        }
    }
    if join_type == ShuffleJoinType::Right {
        for (ri, rrow) in right.rows.into_iter().enumerate() {
            if (ri & 255) == 0 { qos.check_deadline()?; }
            if !right_matched[ri] {
                let mut combined = Vec::with_capacity(llen + rrow.len());
                combined.extend_from_slice(&null_left);
                combined.extend(rrow);
                check_row_cap(out_rows.len() + 1)?;
                qos.try_alloc(approx_row_bytes(&combined))?;
                out_rows.push(combined);
            }
        }
    }
    Ok(RelTable { cols: out_cols, rows: out_rows })
}

pub fn eval_rel_semi_anti(outer: RelTable, inner: RelTable, kind: &SemiAntiKind, qos: &QueryQos) -> DbResult<RelTable> {
    match kind {
        SemiAntiKind::UncorrelatedExists { negated } => {
            let keep = if *negated { inner.rows.is_empty() } else { !inner.rows.is_empty() };
            Ok(RelTable { cols: outer.cols, rows: if keep { outer.rows } else { Vec::new() } })
        }
        SemiAntiKind::InSubquery { outer_expr_sql, negated } => {
            if inner.cols.len() != 1 {
                return Err(sem(format!("Operand should contain 1 column(s), got {}", inner.cols.len())));
            }
            if inner.rows.is_empty() {
                return Ok(RelTable { cols: outer.cols, rows: if *negated { outer.rows } else { Vec::new() } });
            }
            let outer_scope = outer.build_scope();
            let lhs_expr = parse_single_expr(outer_expr_sql)?;
            let eff_coll = combine_collation(expr_collation(&lhs_expr, &outer_scope), inner.cols[0].collation);
            let lhs_step = EvalStep::compile(&lhs_expr, &outer_scope);

            let (mut has_null, mut set) = (false, HashMap::<EqKey, Vec<Datum>>::with_capacity(inner.rows.len()));
            for (i, r) in inner.rows.iter().enumerate() {
                if (i & 255) == 0 { qos.check_deadline()?; }
                let v = r.first().cloned().unwrap_or(Datum::Null);
                if v.is_null() { has_null = true; continue; }
                let bucket = set.entry(EqKey::from_datum(&v, eff_coll)).or_default();
                if !bucket.iter().any(|ex| cmp_datum_collation(ex, &v, eff_coll) == Ordering::Equal) {
                    qos.try_alloc(approx_row_bytes(std::slice::from_ref(&v)) + 24)?;
                    bucket.push(v);
                }
            }
            let mut kept = Vec::new();
            for (i, row) in outer.rows.into_iter().enumerate() {
                if (i & 255) == 0 { qos.check_deadline()?; }
                let lv = lhs_step.eval(&row, &outer_scope)?;
                if lv.is_null() { continue; }
                let matched = set.get(&EqKey::from_datum(&lv, eff_coll))
                    .is_some_and(|b| b.iter().any(|v| cmp_datum_collation(&lv, v, eff_coll) == Ordering::Equal));
                if if *negated { !matched && !has_null } else { matched } { kept.push(row); }
            }
            Ok(RelTable { cols: outer.cols, rows: kept })
        }
        SemiAntiKind::CorrelatedExists { corr_eqs_sql, inequalities, negated } => {
            if !inequalities.is_empty() {
                return Err(unsup("correlated comparisons require the partitioned join executor"));
            }
            let outer_scope = outer.build_scope();
            let (mut o_steps, mut eff_colls) = (Vec::with_capacity(corr_eqs_sql.len()), Vec::with_capacity(corr_eqs_sql.len()));
            for (i, (oe_sql, _)) in corr_eqs_sql.iter().enumerate() {
                let oe = parse_single_expr(oe_sql)?;
                let ic = inner.cols.get(i).map_or(Collation::Utf8mb4Bin, |c| c.collation);
                eff_colls.push(combine_collation(expr_collation(&oe, &outer_scope), ic));
                o_steps.push(EvalStep::compile(&oe, &outer_scope));
            }
            let klen = o_steps.len();
            let mut set: HashMap<Vec<EqKey>, Vec<Vec<Datum>>> = HashMap::with_capacity(inner.rows.len());
            for (ri, r) in inner.rows.iter().enumerate() {
                if (ri & 255) == 0 { qos.check_deadline()?; }
                if r.len() < klen || r[..klen].iter().any(Datum::is_null) { continue; }
                let raw: Vec<Datum> = r[..klen].to_vec();
                let key: Vec<EqKey> = raw.iter().zip(&eff_colls).map(|(v, &c)| EqKey::from_datum(v, c)).collect();
                let bucket = set.entry(key).or_default();
                if !bucket.iter().any(|ex| datums_eq_collated(ex, &raw, &eff_colls)) {
                    qos.try_alloc(approx_row_bytes(&raw) + 32)?;
                    bucket.push(raw);
                }
            }
            let (mut kept, mut raw, mut key) = (Vec::new(), Vec::with_capacity(klen), Vec::with_capacity(klen));
            for (oi, row) in outer.rows.into_iter().enumerate() {
                if (oi & 255) == 0 { qos.check_deadline()?; }
                raw.clear(); key.clear();
                let mut has_null = false;
                for (st, &c) in o_steps.iter().zip(&eff_colls) {
                    let v = st.eval(&row, &outer_scope)?;
                    if v.is_null() { has_null = true; break; }
                    key.push(EqKey::from_datum(&v, c));
                    raw.push(v);
                }
                let matched = !has_null && set.get(&key).is_some_and(|b| b.iter().any(|ex| datums_eq_collated(ex, &raw, &eff_colls)));
                if if *negated { !matched } else { matched } { kept.push(row); }
            }
            Ok(RelTable { cols: outer.cols, rows: kept })
        }
    }
}

pub fn eval_rel_values_select(sql: &str, qos: &QueryQos) -> DbResult<RelTable> {
    eval_rel_select(RelTable { cols: Vec::new(), rows: vec![Vec::new()] }, sql, &HashMap::new(), qos)
}

pub fn eval_rel_select(input: RelTable, query_sql: &str, scalar_vals: &HashMap<String, Datum>, qos: &QueryQos) -> DbResult<RelTable> {
    let (stmt_arc, _) = dp::get_or_cache_stmt(query_sql, true)?;
    let owned_stmt;
    let stmt: &St = if !scalar_vals.is_empty() {
        let mut s = (*stmt_arc).clone();
        batch::substitute_scalars(&mut s, scalar_vals);
        owned_stmt = s;
        &owned_stmt
    } else {
        stmt_arc.as_ref()
    };
    let St::Query(q) = stmt else { return Err(sem("expected SELECT")); };
    let (limit, offset) = dp::extract_limit_offset(q)?;
    let Se::Select(sel) = q.body.as_ref() else { return Err(unsup("expected SELECT body")); };

    let sc = input.build_scope();
    let mut rows = input.rows;

    // 1. Compiled residual WHERE filter.
    if let Some(ref pred) = sel.selection {
        let pstep = PredStep::compile(pred, &sc);
        let mut filtered = Vec::with_capacity(rows.len());
        for (i, r) in rows.into_iter().enumerate() {
            if (i & 255) == 0 { qos.check_deadline()?; }
            if pstep.eval(&r, &sc)? { filtered.push(r); }
        }
        rows = filtered;
    }

    // 2. Grouped/ungrouped aggregation via unified `InMemoryGroupAgg` (BUG-T8 + BUG-T11).
    if dp::query_has_agg(sel) {
        let mut budget = CellBudget::from_qos(qos);
        let has_win = crate::window::projection_has_window(&sel.projection);
        let (mut grp, cols, colls, hidden_order) =
            InMemoryGroupAgg::compile(sel, q.order_by.as_ref(), &sc, !has_win, false)?;
        for (ri, r) in rows.iter().enumerate() {
            budget.tick(ri)?;
            grp.feed_row(r, &sc, &mut budget)?;
        }
        if has_win {
            let (post_sc, post_rows, new_proj, new_order) =
                grp.finish_for_window(&sel.projection, q.order_by.as_ref(), &mut budget)?;
            let base_cols: Vec<RelCol> = post_sc.bindings.iter().map(|b| RelCol {
                alias: None, name: b.col_name.clone(), data_type: DataType::Text, collation: b.collation,
            }).collect();
            let col_types = vec![DataType::Text; base_cols.len()];
            return finish_rel_project_order(
                base_cols, post_rows, post_sc, col_types, new_proj, sel.distinct.is_some(),
                new_order.as_ref(), limit, offset, qos,
            );
        }
        let mut out_rows = Vec::new();
        grp.finish_into(&mut budget, &mut out_rows)?;
        let vis = cols.len() - hidden_order;
        let ord_spec: Vec<(usize, bool, Option<bool>)> = match q.order_by.as_ref().map(|o| &o.kind) {
            Some(a::OrderByKind::Expressions(oes)) => oes.iter().enumerate()
                .map(|(ki, o)| (vis + ki, matches!(o.options.sort, Some(a::OrderBySort::Desc)), o.options.nulls_first))
                .collect(),
            _ => Vec::new(),
        };
        sort_dedup_slice_collated(&mut out_rows, vis, sel.distinct.is_some(), &ord_spec, offset, limit, &colls, Some(qos))?;
        if hidden_order > 0 { for r in &mut out_rows { r.truncate(vis); } }
        let out_cols = cols.into_iter().take(vis).zip(colls).map(|(cm, coll)| RelCol {
            alias: None, name: cm.name, data_type: parse_col_type_hint(&cm.data_type), collation: coll,
        }).collect();
        return Ok(RelTable { cols: out_cols, rows: out_rows });
    }

    // 2b. Non-aggregate HAVING (BUG-T8): expand SELECT aliases and filter rows before projection/windows.
    if let Some(ref h) = sel.having {
        let (he, _) = expand_select_aliases(h, &sel.projection, &sc)?;
        let hstep = PredStep::compile(&he, &sc);
        let mut filtered = Vec::with_capacity(rows.len());
        for (i, r) in rows.into_iter().enumerate() {
            if (i & 255) == 0 { qos.check_deadline()?; }
            if hstep.eval(&r, &sc)? { filtered.push(r); }
        }
        rows = filtered;
    }

    let col_types: Vec<DataType> = input.cols.iter().map(|c| c.data_type.clone()).collect();
    finish_rel_project_order(
        input.cols, rows, sc, col_types, sel.projection.clone(), sel.distinct.is_some(),
        q.order_by.as_ref(), limit, offset, qos,
    )
}

#[allow(clippy::too_many_arguments)]
fn finish_rel_project_order(
    base_cols: Vec<RelCol>,
    mut rows: Vec<Row>,
    mut sc: RowScope,
    mut col_types: Vec<DataType>,
    mut projection: Vec<Si>,
    distinct: bool,
    order_by: Option<&a::OrderBy>,
    limit: Option<usize>,
    offset: usize,
    qos: &QueryQos,
) -> DbResult<RelTable> {
    let orig_proj_names: Vec<Option<String>> = projection.iter().map(|it| match it {
        Si::ExprWithAlias { alias, .. } => Some(ident_name(alias)),
        Si::UnnamedExpr(e) => Some(dp::col_id_bare(e).unwrap_or_else(|| fmt_sql(e))),
        _ => None,
    }).collect();

    if crate::window::projection_has_window(&projection) {
        crate::window::validate_window_projection(&projection)?;
        crate::window::evaluate_windows(&mut projection, &mut rows, &mut sc, &mut col_types, qos)?;
    }

    let (mut out_cols, mut proj_steps) = (Vec::new(), Vec::new());
    for (pi, it) in projection.iter().enumerate() {
        match it {
            Si::Wildcard(_) => {
                for (i, c) in base_cols.iter().enumerate() {
                    out_cols.push(RelCol { alias: None, name: c.name.clone(), data_type: c.data_type.clone(), collation: c.collation });
                    proj_steps.push(EvalStep::Col(i));
                }
            }
            Si::QualifiedWildcard(kind, _) => {
                let qn = match kind {
                    a::SelectItemQualifiedWildcardKind::ObjectName(o) => object_name_last(o),
                    other => other.to_string().trim_end_matches(".*").trim_matches(['`', '"']).into(),
                };
                let before = out_cols.len();
                for (i, c) in base_cols.iter().enumerate() {
                    if c.alias.as_deref().is_some_and(|a| ieq(a, &qn)) {
                        out_cols.push(RelCol { alias: None, name: c.name.clone(), data_type: c.data_type.clone(), collation: c.collation });
                        proj_steps.push(EvalStep::Col(i));
                    }
                }
                if out_cols.len() == before { return Err(sem(format!("unknown table qualifier '{qn}.*'"))); }
            }
            Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e, .. } => {
                let name = orig_proj_names.get(pi).and_then(|o| o.clone())
                    .unwrap_or_else(|| dp::col_id_bare(e).unwrap_or_else(|| fmt_sql(e)));
                let coll = expr_collation(e, &sc);
                let dt = ex::try_resolve_col(e, &sc).and_then(|ci| col_types.get(ci).cloned()).unwrap_or(DataType::Text);
                out_cols.push(RelCol { alias: None, name, data_type: dt, collation: coll });
                proj_steps.push(EvalStep::compile(e, &sc));
            }
            _ => return Err(unsup("unsupported projection item in distributed SQL")),
        }
    }

    let vis = out_cols.len();
    let (mut ord_spec, mut extra_ord_steps, mut eff_colls) = (
        Vec::new(), Vec::new(), out_cols.iter().map(|c| c.collation).collect::<Vec<_>>(),
    );
    if let Some(a::OrderByKind::Expressions(oes)) = order_by.map(|o| &o.kind) {
        for o in oes {
            let (desc, nf) = (matches!(o.options.sort, Some(a::OrderBySort::Desc)), o.options.nulls_first);
            if let E::Value(v) = &o.expr && let V::Number(n, _) = &v.value && let Ok(pos) = n.parse::<usize>() {
                let ci = pos.checked_sub(1).filter(|&i| i < vis).ok_or_else(|| sem(format!("ORDER BY ordinal {pos} out of range")))?;
                ord_spec.push((ci, desc, nf));
            } else {
                let (ke, _) = expand_select_aliases(&o.expr, &projection, &sc)?;
                let slot = vis + extra_ord_steps.len();
                eff_colls.push(expr_collation(&ke, &sc));
                extra_ord_steps.push(EvalStep::compile(&ke, &sc));
                ord_spec.push((slot, desc, nf));
            }
        }
    }

    let mut out_rows = Vec::with_capacity(rows.len());
    for (i, r) in rows.into_iter().enumerate() {
        if (i & 255) == 0 { qos.check_deadline()?; }
        let mut pr = Vec::with_capacity(vis + extra_ord_steps.len());
        for st in &proj_steps { pr.push(st.eval(&r, &sc)?); }
        for st in &extra_ord_steps { pr.push(st.eval(&r, &sc)?); }
        qos.try_alloc(approx_row_bytes(&pr))?;
        out_rows.push(pr);
    }

    sort_dedup_slice_collated(&mut out_rows, vis, distinct, &ord_spec, offset, limit, &eff_colls, Some(qos))?;
    if !extra_ord_steps.is_empty() { for r in &mut out_rows { r.truncate(vis); } }
    Ok(RelTable { cols: out_cols, rows: out_rows })
}
