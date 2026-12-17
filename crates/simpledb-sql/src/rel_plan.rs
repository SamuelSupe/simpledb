//! Unified Recursive Distributed Relational Subplan (`RelPlan`) & Evaluator.
//!
//! Handles complex distributed SQL shapes (Derived Tables, Non-Recursive CTEs,
//! `UNION ALL`/`UNION`/`INTERSECT`/`EXCEPT`, Uncorrelated `IN`/`NOT IN` with exact 3VL,
//! Decorrelated Correlated `EXISTS`/`NOT EXISTS`, Multi-Way N-Table Hash JOINs, and
//! Cross-Shard Window Functions over JOINs / CTEs / Derived Tables) under a single shared
//! snapshot `read_ts`, unified recursive RBAC, and bounded `QueryQos` memory/timeout budgets.
use crate::dist_cell::sort_and_slice_collated_nf;
use crate::dist_plan::{
    self as dp, DistributedPlan, ShuffleJoinType, SortLimit,
};
use crate::executor::resolve_db_and_table;
use crate::expr::{
    self as ex, ColumnBinding, EqKey, RowScope, cmp_datum_collation, combine_collation,
    eval_expr, eval_predicate, expr_collation, ident_name, object_name_last,
};
use crate::parser::{self as ps, format_mysql_node as fmt_sql};
use crate::partial_agg::{AccState, PartialAggOp};
use crate::planner::LogicalScan;
use crate::qos::{QueryQos, approx_row_bytes};
use crate::row_io::parse_single_expr;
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

const MAX_REL_ROWS: usize = 1_000_000;
const MAX_EXACT_DEDUP_CMPS: usize = 5_000_000;

#[derive(Debug, Clone)]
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
            bindings: self
                .cols
                .iter()
                .enumerate()
                .map(|(index, c)| ColumnBinding {
                    table_alias: c.alias.clone(),
                    col_name: c.name.clone(),
                    index,
                    collation: c.collation,
                })
                .collect(),
        }
    }

    pub fn col_metas(&self) -> Vec<ColumnMeta> {
        self.cols
            .iter()
            .map(|c| ColumnMeta { name: c.name.clone(), data_type: c.data_type.to_string() })
            .collect()
    }

    pub fn re_alias(mut self, alias: &str, col_aliases: &[String]) -> DbResult<Self> {
        if !col_aliases.is_empty() && col_aliases.len() != self.cols.len() {
            return Err(DbError::SemanticError(format!(
                "column alias count ({}) does not match relation column count ({})",
                col_aliases.len(),
                self.cols.len()
            )));
        }
        for (i, c) in self.cols.iter_mut().enumerate() {
            c.alias = Some(alias.to_owned());
            if let Some(ca) = col_aliases.get(i) {
                c.name = ca.clone();
            }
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
            return Self { cols: oc.to_vec(), rows };
        }
        let cols = out_cols
            .into_iter()
            .map(|cm| {
                if let Some(m) = meta
                    && let Some(ci) = m.schema.column_index(&cm.name)
                {
                    let c = &m.schema.columns[ci];
                    RelCol {
                        alias: Some(m.schema.name.clone()),
                        name: cm.name,
                        data_type: c.data_type.clone(),
                        collation: c.collation,
                    }
                } else {
                    RelCol {
                        alias: None,
                        name: cm.name,
                        data_type: parse_col_type_hint(&cm.data_type),
                        collation: Collation::Utf8mb4Bin,
                    }
                }
            })
            .collect();
        Self { cols, rows }
    }
}

fn parse_col_type_hint(s: &str) -> DataType {
    let u = s.to_ascii_uppercase();
    if u.starts_with("BIGINT") || u == "INT" || u == "INTEGER" {
        DataType::BigInt
    } else if u.starts_with("DOUBLE") || u.starts_with("FLOAT") {
        DataType::Double
    } else if u.starts_with("BOOL") {
        DataType::Boolean
    } else if u.starts_with("DECIMAL") || u.starts_with("NUMERIC") {
        DataType::Decimal { precision: 38, scale: 10 }
    } else if u.starts_with("DATE") && !u.starts_with("DATETIME") {
        DataType::Date
    } else if u.starts_with("TIMESTAMP") || u.starts_with("DATETIME") {
        DataType::Timestamp
    } else if u.starts_with("BLOB") || u.starts_with("VARBINARY") || u.starts_with("BINARY") {
        DataType::Blob
    } else if u.starts_with("JSON") {
        DataType::Json
    } else {
        DataType::Text
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelSetOpKind {
    UnionAll,
    UnionDistinct,
    Intersect,
    Except,
}

#[derive(Debug, Clone)]
pub enum SemiAntiKind {
    InSubquery { outer_expr_sql: String, negated: bool },
    CorrelatedExists { corr_eqs_sql: Vec<(String, String)>, negated: bool },
    UncorrelatedExists { negated: bool },
}

#[derive(Debug, Clone)]
pub enum RelPlan {
    Leaf {
        plan: Box<DistributedPlan>,
        out_cols: Option<Vec<RelCol>>,
    },
    UnpartTable {
        db: String,
        table: String,
        alias: String,
    },
    ValuesSelect {
        sql: String,
    },
    CteRef {
        cte_name: String,
        alias: String,
    },
    ReAlias {
        input: Box<RelPlan>,
        alias: String,
        col_aliases: Vec<String>,
    },
    WithCte {
        ctes: Vec<(String, Vec<String>, RelPlan)>,
        body: Box<RelPlan>,
    },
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
    SemiAntiJoin {
        outer: Box<RelPlan>,
        inner: Box<RelPlan>,
        kind: SemiAntiKind,
    },
    ProjectFilterAggWindow {
        input: Box<RelPlan>,
        query_sql: String,
    },
}

impl RelPlan {
    pub fn collect_refs(&self, out: &mut Vec<(String, String)>, has_unpart: &mut bool) {
        let mut push_uniq = |pair: (String, String)| {
            if !out.iter().any(|(d, t)| d.eq_ignore_ascii_case(&pair.0) && t.eq_ignore_ascii_case(&pair.1)) {
                out.push(pair);
            }
        };
        match self {
            Self::Leaf { plan, .. } => {
                for pair in plan.referenced_tables() {
                    push_uniq(pair);
                }
                if matches!(plan.as_ref(), DistributedPlan::DistributedJoin { right_unpart: Some(_), .. } | DistributedPlan::Relational { has_unpart_table: true, .. }) {
                    *has_unpart = true;
                }
            }
            Self::UnpartTable { db, table, .. } => {
                *has_unpart = true;
                push_uniq((db.clone(), table.clone()));
            }
            Self::ValuesSelect { .. } | Self::CteRef { .. } => {}
            Self::ReAlias { input, .. } | Self::ProjectFilterAggWindow { input, .. } => {
                input.collect_refs(out, has_unpart);
            }
            Self::WithCte { ctes, body } => {
                for (_, _, p) in ctes {
                    p.collect_refs(out, has_unpart);
                }
                body.collect_refs(out, has_unpart);
            }
            Self::SetOp { left, right, .. } | Self::HashJoin { left, right, .. } => {
                left.collect_refs(out, has_unpart);
                right.collect_refs(out, has_unpart);
            }
            Self::SemiAntiJoin { outer, inner, .. } => {
                outer.collect_refs(out, has_unpart);
                inner.collect_refs(out, has_unpart);
            }
        }
    }

    pub fn collect_leaf_cell_ids(&self, out: &mut Vec<String>) -> bool {
        match self {
            Self::Leaf { plan, .. } => match plan.as_ref() {
                DistributedPlan::DistributedSelect { targets, .. }
                | DistributedPlan::DistributedWindow { targets, .. }
                | DistributedPlan::TwoStageAgg { targets, .. } => {
                    for pl in targets {
                        if !out.contains(&pl.cell_id) {
                            out.push(pl.cell_id.clone());
                        }
                    }
                    true
                }
                DistributedPlan::DistributedJoin { left_meta, right_meta, right_unpart, targets, colocated, .. } => {
                    if right_unpart.is_some() {
                        return false;
                    }
                    if *colocated {
                        for pl in targets {
                            if !out.contains(&pl.cell_id) {
                                out.push(pl.cell_id.clone());
                            }
                        }
                    } else {
                        for m in std::iter::once(left_meta).chain(right_meta.iter()) {
                            if let Some(p) = &m.schema.partition {
                                for cid in p.distinct_cell_ids() {
                                    if !out.contains(&cid) {
                                        out.push(cid);
                                    }
                                }
                            }
                        }
                    }
                    true
                }
                DistributedPlan::Relational { root, has_unpart_table, .. } => {
                    !*has_unpart_table && root.collect_leaf_cell_ids(out)
                }
                _ => false,
            },
            Self::UnpartTable { .. } => false,
            Self::ValuesSelect { .. } | Self::CteRef { .. } => true,
            Self::ReAlias { input, .. } | Self::ProjectFilterAggWindow { input, .. } => {
                input.collect_leaf_cell_ids(out)
            }
            Self::WithCte { ctes, body } => {
                ctes.iter().all(|(_, _, p)| p.collect_leaf_cell_ids(out))
                    && body.collect_leaf_cell_ids(out)
            }
            Self::SetOp { left, right, .. } | Self::HashJoin { left, right, .. } => {
                left.collect_leaf_cell_ids(out) && right.collect_leaf_cell_ids(out)
            }
            Self::SemiAntiJoin { outer, inner, .. } => {
                outer.collect_leaf_cell_ids(out) && inner.collect_leaf_cell_ids(out)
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
            Self::HashJoin { left, right, join_type, .. } => {
                let jt = match join_type {
                    ShuffleJoinType::Inner => "HashJoin",
                    ShuffleJoinType::Left => "LeftHashJoin",
                };
                format!("{jt}({}, {})", left.describe(), right.describe())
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
            Self::ProjectFilterAggWindow { input, query_sql } => {
                let tag = if query_sql.to_ascii_uppercase().contains(" OVER") {
                    "RelationalWindow"
                } else {
                    "ProjectFilter"
                };
                format!("{tag}({})", input.describe())
            }
        }
    }
}

fn unsup(m: impl Into<String>) -> DbError {
    DbError::Unsupported(m.into())
}

fn sem(m: impl Into<String>) -> DbError {
    DbError::SemanticError(m.into())
}

fn ieq(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

fn esc_id(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

fn expr_contains_any_subquery(node: &impl Visit) -> bool {
    visit_expressions(node, |e| {
        if matches!(e, E::Subquery(_) | E::Exists { .. } | E::In { target: a::InTarget::Subquery(_), .. }) {
            Break(())
        } else {
            Continue(())
        }
    })
    .is_break()
}

fn collect_and_conjuncts_norm(e: &E, out: &mut Vec<E>) {
    match e {
        E::Nested(inner) => collect_and_conjuncts_norm(inner, out),
        E::BinaryOp { left, op: Op::And, right } => {
            collect_and_conjuncts_norm(left, out);
            collect_and_conjuncts_norm(right, out);
        }
        E::UnaryOp { op: UnaryOperator::Not, expr } => match dp::strip_nested(expr) {
            E::In { expr: lhs, target: a::InTarget::Subquery(sq), negated, global } => {
                out.push(E::In {
                    expr: lhs.clone(),
                    target: a::InTarget::Subquery(sq.clone()),
                    negated: !negated,
                    global: *global,
                });
            }
            E::Exists { subquery, negated } => {
                out.push(E::Exists { subquery: subquery.clone(), negated: !negated });
            }
            _ => out.push(e.clone()),
        },
        _ => out.push(e.clone()),
    }
}

fn combine_and(conjs: Vec<E>) -> Option<E> {
    conjs.into_iter().reduce(|acc, e| E::BinaryOp {
        left: Box::new(acc),
        op: Op::And,
        right: Box::new(e),
    })
}

fn extract_order_by_sql(q: &a::Query) -> DbResult<Vec<(String, bool, Option<bool>)>> {
    let Some(ob) = &q.order_by else { return Ok(Vec::new()) };
    let a::OrderByKind::Expressions(es) = &ob.kind else {
        return Err(unsup("unsupported ORDER BY form in distributed query"));
    };
    Ok(es
        .iter()
        .map(|o| {
            (
                fmt_sql(&o.expr),
                matches!(o.options.sort, Some(a::OrderBySort::Desc)),
                o.options.nulls_first,
            )
        })
        .collect())
}

/// Entry point called by `dist_plan::plan_query` for complex queries touching partitioned tables.
pub(crate) fn plan_relational_query(c: PlanCtx<'_>, q: &a::Query) -> DbResult<DistributedPlan> {
    if !q.locks.is_empty() {
        return Err(unsup("FOR UPDATE / FOR SHARE is not supported in complex distributed queries"));
    }
    let cte_scope = HashMap::new();
    let root = plan_rel_query(c, q, &cte_scope)?;
    let mut referenced_tables = Vec::new();
    let mut has_unpart_table = false;
    root.collect_refs(&mut referenced_tables, &mut has_unpart_table);
    Ok(DistributedPlan::Relational {
        root: Box::new(root),
        referenced_tables,
        has_unpart_table,
    })
}

fn plan_rel_query(
    c: PlanCtx<'_>,
    q: &a::Query,
    cte_scope: &HashMap<String, HashSet<String>>,
) -> DbResult<RelPlan> {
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
            if !seen_names.insert(low.clone()) {
                return Err(sem(format!("duplicate CTE name '{name}'")));
            }
            let col_aliases: Vec<String> = cte.alias.columns.iter().map(|c| ident_name(&c.name)).collect();
            let cte_plan = plan_rel_query(c, &cte.query, &child_scope)?;
            let cols = infer_cte_col_names(&cte.query, &col_aliases);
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
                let mut wrap = build_passthrough_wrapper_query(q)?;
                wrap.order_by = q.order_by.clone();
                wrap.limit_clause = q.limit_clause.clone();
                wrap.fetch = q.fetch.clone();
                Ok(RelPlan::ProjectFilterAggWindow {
                    input: Box::new(inner),
                    query_sql: fmt_sql(&St::Query(Box::new(wrap))),
                })
            }
        }
        Se::SetOperation { op, set_quantifier, left, right } => {
            let kind = match (op, set_quantifier) {
                (SetOperator::Union, SetQuantifier::All) => RelSetOpKind::UnionAll,
                (SetOperator::Union, SetQuantifier::None | SetQuantifier::Distinct) => {
                    RelSetOpKind::UnionDistinct
                }
                (SetOperator::Intersect, SetQuantifier::None | SetQuantifier::Distinct) => {
                    RelSetOpKind::Intersect
                }
                (SetOperator::Except, SetQuantifier::None | SetQuantifier::Distinct) => {
                    RelSetOpKind::Except
                }
                _ => {
                    return Err(unsup(format!(
                        "unsupported set operation {op:?} {set_quantifier:?} in distributed SQL"
                    )));
                }
            };
            let left_p = plan_set_expr(c, left, cte_scope)?;
            let right_p = plan_set_expr(c, right, cte_scope)?;
            let order_by_sql = extract_order_by_sql(q)?;
            let (limit, offset) = dp::extract_limit_offset(q)?;
            Ok(RelPlan::SetOp {
                op: kind,
                left: Box::new(left_p),
                right: Box::new(right_p),
                order_by_sql,
                limit,
                offset,
            })
        }
        Se::Select(sel) => plan_rel_select(c, q, sel, cte_scope),
        _ => Err(unsup("unsupported query body in distributed SQL")),
    }
}

fn plan_set_expr(
    c: PlanCtx<'_>,
    se: &Se,
    cte_scope: &HashMap<String, HashSet<String>>,
) -> DbResult<RelPlan> {
    match se {
        Se::Query(q) => plan_rel_query(c, q, cte_scope),
        Se::Select(_) | Se::SetOperation { .. } => {
            let q = make_query_from_body(se.clone());
            plan_rel_query(c, &q, cte_scope)
        }
        _ => Err(unsup("unsupported set operation branch in distributed SQL")),
    }
}

fn make_query_from_body(body: Se) -> a::Query {
    a::Query {
        with: None,
        body: Box::new(body),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }
}

fn build_passthrough_wrapper_query(_q: &a::Query) -> DbResult<a::Query> {
    let parsed = ps::parse_mysql_sql("SELECT * FROM __rel")?;
    let Some(St::Query(wq)) = parsed.statements.into_iter().next() else {
        return Err(DbError::Internal("failed to build wrapper query".into()));
    };
    Ok(*wq)
}

fn infer_cte_col_names(q: &a::Query, col_aliases: &[String]) -> HashSet<String> {
    if !col_aliases.is_empty() {
        return col_aliases.iter().map(|s| s.to_ascii_lowercase()).collect();
    }
    let mut out = HashSet::new();
    let mut cur = q.body.as_ref();
    loop {
        match cur {
            Se::Select(sel) => {
                for it in &sel.projection {
                    match it {
                        Si::ExprWithAlias { alias, .. } => {
                            out.insert(ident_name(alias).to_ascii_lowercase());
                        }
                        Si::UnnamedExpr(e) => {
                            if let Some(n) = dp::col_id_bare(e) {
                                out.insert(n.to_ascii_lowercase());
                            }
                        }
                        _ => {}
                    }
                }
                break;
            }
            Se::SetOperation { left, .. } => cur = left.as_ref(),
            Se::Query(iq) => cur = iq.body.as_ref(),
            _ => break,
        }
    }
    out
}

fn is_cte_table(name: &a::ObjectName, cte_scope: &HashMap<String, HashSet<String>>) -> Option<String> {
    if name.0.len() == 1 {
        let low = object_name_last(name).to_ascii_lowercase();
        if cte_scope.contains_key(&low) {
            return Some(low);
        }
    }
    None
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
            Self::Partitioned { alias, .. }
            | Self::Unpart { alias, .. }
            | Self::Cte { alias, .. }
            | Self::Derived { alias, .. } => alias,
        }
    }
}

enum PlannedSubquery {
    In { lhs_expr: Box<E>, inner: RelPlan, negated: bool },
    CorrExists { corr_eqs: Vec<(E, String)>, inner: RelPlan, negated: bool },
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
            E::Identifier(id) => {
                bare_refs.insert(ident_name(id).to_ascii_lowercase());
            }
            E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                let q = ident_name(&ids[ids.len() - 2]).to_ascii_lowercase();
                let col = ident_name(&ids[ids.len() - 1]).to_ascii_lowercase();
                qual_refs.entry(q).or_default().insert(col);
            }
            E::Wildcard(_) => *wildcard_all = true,
            E::QualifiedWildcard(on, _) => {
                wildcard_aliases.insert(object_name_last(on).to_ascii_lowercase());
            }
            _ => {}
        }
        Continue(())
    });
}

fn expr_referenced_aliases(e: &E, known_aliases: &HashSet<String>, col_owners: &HashMap<String, Vec<String>>) -> (HashSet<String>, bool) {
    let mut touched = HashSet::new();
    let mut ambiguous_or_unknown = false;
    let _: std::ops::ControlFlow<()> = visit_expressions(e, |sub| {
        match sub {
            E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                let q = ident_name(&ids[ids.len() - 2]).to_ascii_lowercase();
                if known_aliases.contains(&q) {
                    touched.insert(q);
                } else {
                    ambiguous_or_unknown = true;
                }
            }
            E::Identifier(id) => {
                let low = ident_name(id).to_ascii_lowercase();
                if let Some(owners) = col_owners.get(&low) {
                    if owners.len() == 1 {
                        touched.insert(owners[0].clone());
                    } else {
                        ambiguous_or_unknown = true;
                    }
                } else {
                    ambiguous_or_unknown = true;
                }
            }
            _ => {}
        }
        Continue(())
    });
    (touched, ambiguous_or_unknown)
}

fn plan_single_table_leaf(
    c: PlanCtx<'_>,
    meta: &Meta,
    alias: &str,
    col_indices: &[usize],
    pushed_filters: Vec<E>,
) -> DbResult<RelPlan> {
    let spec = meta
        .schema
        .partition
        .as_ref()
        .ok_or_else(|| DbError::Internal("missing partition spec".into()))?;
    let where_expr = combine_and(pushed_filters);
    let scan = LogicalScan::bind(&meta.schema, Some(alias), where_expr.as_ref());
    let targets = dp::prune_targets_pub(&scan, spec)?;
    let mut out_cols = Vec::with_capacity(col_indices.len());
    let mut col_sqls = Vec::with_capacity(col_indices.len());
    for &ci in col_indices {
        let cd = &meta.schema.columns[ci];
        out_cols.push(RelCol {
            alias: Some(alias.to_owned()),
            name: cd.name.clone(),
            data_type: cd.data_type.clone(),
            collation: cd.collation,
        });
        col_sqls.push(format!("{}.{}", esc_id(alias), esc_id(&cd.name)));
    }
    let from_tbl = if meta.db_name.eq_ignore_ascii_case(c.1) {
        format!("{} AS {}", esc_id(&meta.schema.name), esc_id(alias))
    } else {
        format!("{}.{} AS {}", esc_id(&meta.db_name), esc_id(&meta.schema.name), esc_id(alias))
    };
    let sql = match &where_expr {
        Some(w) => format!("SELECT {} FROM {from_tbl} WHERE {}", col_sqls.join(", "), fmt_sql(w)),
        None => format!("SELECT {} FROM {from_tbl}", col_sqls.join(", ")),
    };
    let sl = SortLimit {
        access: Some(scan.access_path()),
        collations: out_cols.iter().map(|c| c.collation).collect(),
        ..Default::default()
    };
    let plan = DistributedPlan::DistributedSelect {
        meta: meta.clone(),
        targets,
        sql,
        params: Vec::new(),
        sl,
    };
    Ok(RelPlan::Leaf { plan: Box::new(plan), out_cols: Some(out_cols) })
}

fn plan_rel_select(
    c: PlanCtx<'_>,
    q: &a::Query,
    sel: &a::Select,
    cte_scope: &HashMap<String, HashSet<String>>,
) -> DbResult<RelPlan> {
    if sel.qualify.is_some()
        || sel.top.is_some()
        || !matches!(&sel.group_by, a::GroupByExpr::Expressions(_, m) if m.is_empty())
    {
        return Err(unsup("unsupported SELECT clause (QUALIFY / TOP / GROUP BY modifiers) in distributed SQL"));
    }
    if sel.from.is_empty() {
        if expr_contains_any_subquery(q) {
            return Err(unsup("subquery in table-less SELECT is not supported in distributed SQL"));
        }
        return Ok(RelPlan::ValuesSelect { sql: fmt_sql(&St::Query(Box::new(q.clone()))) });
    }
    if sel.from.len() != 1 {
        return Err(unsup("comma-separated FROM tables are not supported; use explicit JOIN ... ON"));
    }
    let first = &sel.from[0];

    // Fast path: if this SELECT is a clean single partitioned table (not shadowed by a CTE) with
    // no joins and no subqueries, delegate directly to the battle-tested fast planner so single-Cell
    // pruning, TwoStageAgg, DistributedWindow, and CellCoprCache stay 100% intact!
    if first.joins.is_empty()
        && !expr_contains_any_subquery(q)
        && let Tf::Table { name, .. } = &first.relation
        && is_cte_table(name, cte_scope).is_none()
    {
        let (db, tbl) = resolve_db_and_table(c.1, name)?;
        dp::check_not_internal_gidx_pub(&tbl)?;
        if c.2.get_cached(c.0, &db, &tbl).is_some()
            && let Some(leaf) = dp::plan_simple_query_leaf(c, q)?
        {
            return Ok(RelPlan::Leaf { plan: Box::new(leaf), out_cols: None });
        }
    }

    // Parse all FROM / JOIN table factors.
    let mut factors: Vec<FactorSource> = Vec::with_capacity(1 + first.joins.len());
    let mut join_ops: Vec<&Jo> = Vec::with_capacity(first.joins.len());
    let mut alias_set: HashSet<String> = HashSet::new();
    let mut col_owners: HashMap<String, Vec<String>> = HashMap::new();

    let mut add_factor = |tf: &Tf| -> DbResult<()> {
        let src = match tf {
            Tf::Table { name, alias, .. } => {
                let raw_name = object_name_last(name);
                let rel_alias = alias.as_ref().map(|a| ident_name(&a.name)).unwrap_or_else(|| raw_name.clone());
                if let Some(cte_low) = is_cte_table(name, cte_scope) {
                    if let Some(cols) = cte_scope.get(&cte_low) {
                        for col in cols {
                            col_owners.entry(col.clone()).or_default().push(rel_alias.to_ascii_lowercase());
                        }
                    }
                    FactorSource::Cte { cte_name: cte_low, alias: rel_alias }
                } else {
                    let (db, tbl) = resolve_db_and_table(c.1, name)?;
                    dp::check_not_internal_gidx_pub(&tbl)?;
                    if let Some(meta) = c.2.get_cached(c.0, &db, &tbl) {
                        for col in &meta.schema.columns {
                            col_owners
                                .entry(col.name.to_ascii_lowercase())
                                .or_default()
                                .push(rel_alias.to_ascii_lowercase());
                        }
                        FactorSource::Partitioned { meta, alias: rel_alias }
                    } else {
                        FactorSource::Unpart { db: db.into_owned(), table: tbl, alias: rel_alias }
                    }
                }
            }
            Tf::Derived { lateral, subquery, alias, .. } => {
                if *lateral {
                    return Err(unsup("LATERAL derived table is not supported in distributed SQL"));
                }
                let (rel_alias, col_aliases) = match alias {
                    Some(a) => (
                        ident_name(&a.name),
                        a.columns.iter().map(|c| ident_name(&c.name)).collect::<Vec<_>>(),
                    ),
                    None => return Err(sem("Every derived table must have its own alias")),
                };
                let plan = plan_rel_query(c, subquery, cte_scope)?;
                let cols = infer_cte_col_names(subquery, &col_aliases);
                for col in cols {
                    col_owners.entry(col).or_default().push(rel_alias.to_ascii_lowercase());
                }
                FactorSource::Derived { plan, alias: rel_alias, col_aliases }
            }
            _ => return Err(unsup("unsupported table factor in distributed SQL")),
        };
        let low = src.alias().to_ascii_lowercase();
        if !alias_set.insert(low) {
            return Err(sem(format!("Not unique table/alias: '{}'", src.alias())));
        }
        factors.push(src);
        Ok(())
    };

    add_factor(&first.relation)?;
    for j in &first.joins {
        add_factor(&j.relation)?;
        join_ops.push(&j.join_operator);
    }

    // Verify no unsupported subquery inside SELECT / GROUP BY / HAVING / ORDER BY / JOIN ON.
    for it in &sel.projection {
        if expr_contains_any_subquery(it) {
            return Err(unsup("subquery in SELECT projection is not supported in distributed SQL"));
        }
    }
    if let a::GroupByExpr::Expressions(ges, _) = &sel.group_by
        && ges.iter().any(expr_contains_any_subquery)
    {
        return Err(unsup("subquery in GROUP BY is not supported in distributed SQL"));
    }
    if sel.having.as_ref().is_some_and(expr_contains_any_subquery) {
        return Err(unsup("subquery in HAVING is not supported in distributed SQL"));
    }
    if q.order_by.as_ref().is_some_and(expr_contains_any_subquery) {
        return Err(unsup("subquery in ORDER BY is not supported in distributed SQL"));
    }
    for j in &first.joins {
        if let Jo::Inner(On(e)) | Jo::Join(On(e)) | Jo::Left(On(e)) | Jo::LeftOuter(On(e)) = &j.join_operator
            && expr_contains_any_subquery(e)
        {
            return Err(unsup("subquery in JOIN ON is not supported in distributed SQL"));
        }
    }

    // Separate top-level WHERE conjuncts into normal predicates vs IN / EXISTS subqueries.
    let mut where_conjs = Vec::new();
    if let Some(ref w) = sel.selection {
        collect_and_conjuncts_norm(w, &mut where_conjs);
    }
    let mut normal_conjs: Vec<E> = Vec::new();
    let mut subqueries: Vec<PlannedSubquery> = Vec::new();
    let outer_col_names: HashSet<String> = col_owners.keys().cloned().collect();

    for cj in where_conjs {
        match cj {
            E::In { expr: lhs, target: a::InTarget::Subquery(sq), negated, .. } => {
                if expr_contains_any_subquery(lhs.as_ref()) || matches!(lhs.as_ref(), E::Tuple(_)) {
                    return Err(unsup("unsupported IN subquery LHS in distributed SQL"));
                }
                if query_references_outer(c, &sq, &alias_set, &outer_col_names, cte_scope)? {
                    return Err(unsup("correlated IN subquery is not supported in distributed SQL"));
                }
                let inner = plan_rel_query(c, &sq, cte_scope)?;
                subqueries.push(PlannedSubquery::In { lhs_expr: lhs, inner, negated });
            }
            E::Exists { subquery: sq, negated } => {
                if !query_references_outer(c, &sq, &alias_set, &outer_col_names, cte_scope)? {
                    let inner = plan_rel_query(c, &sq, cte_scope)?;
                    subqueries.push(PlannedSubquery::UncorrExists { inner, negated });
                } else {
                    let (corr_eqs, inner) = decorrelate_exists(c, &sq, &alias_set, &outer_col_names, cte_scope)?;
                    subqueries.push(PlannedSubquery::CorrExists { corr_eqs, inner, negated });
                }
            }
            other => {
                if expr_contains_any_subquery(&other) {
                    return Err(unsup("unsupported subquery predicate (e.g. inside OR / scalar comparison) in distributed SQL"));
                }
                normal_conjs.push(other);
            }
        }
    }

    // Determine which factors can receive single-table WHERE pushdown safely:
    // factor 0 always can; factor k >= 1 can iff every join 0..k is INNER JOIN.
    let mut pushable_factor = vec![false; factors.len()];
    pushable_factor[0] = true;
    let mut all_inner_so_far = true;
    for (idx, jop) in join_ops.iter().enumerate() {
        let is_inner = matches!(jop, Jo::Inner(_) | Jo::Join(_) | Jo::CrossJoin(_));
        all_inner_so_far &= is_inner;
        pushable_factor[idx + 1] = all_inner_so_far;
    }

    let mut pushed_per_factor: Vec<Vec<E>> = vec![Vec::new(); factors.len()];
    let mut residual_where: Vec<E> = Vec::new();
    for cj in normal_conjs {
        let (touched, ambig) = expr_referenced_aliases(&cj, &alias_set, &col_owners);
        if !ambig && touched.len() == 1 {
            let only = touched.iter().next().unwrap();
            if let Some(fi) = factors.iter().position(|f| ieq(f.alias(), only))
                && pushable_factor[fi]
                && matches!(factors[fi], FactorSource::Partitioned { .. })
            {
                pushed_per_factor[fi].push(cj);
                continue;
            }
        }
        residual_where.push(cj);
    }

    // Collect all referenced columns so every partitioned leaf projects ONLY required columns!
    let (mut qual_refs, mut bare_refs, mut wildcard_all, mut wildcard_aliases) =
        (HashMap::<String, HashSet<String>>::new(), HashSet::<String>::new(), false, HashSet::<String>::new());
    for it in &sel.projection {
        match it {
            Si::Wildcard(_) => wildcard_all = true,
            Si::QualifiedWildcard(a::SelectItemQualifiedWildcardKind::ObjectName(o), _) => {
                wildcard_aliases.insert(object_name_last(o).to_ascii_lowercase());
            }
            Si::QualifiedWildcard(q, _) => {
                wildcard_aliases.insert(
                    q.to_string().trim_end_matches(".*").trim_matches(['`', '"']).to_ascii_lowercase(),
                );
            }
            Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e, .. } | Si::ExprWithAliases { expr: e, .. } => {
                collect_refs_in_expr(e, &mut qual_refs, &mut bare_refs, &mut wildcard_all, &mut wildcard_aliases);
            }
        }
    }
    for cj in &residual_where {
        collect_refs_in_expr(cj, &mut qual_refs, &mut bare_refs, &mut wildcard_all, &mut wildcard_aliases);
    }
    if let a::GroupByExpr::Expressions(ges, _) = &sel.group_by {
        for g in ges {
            collect_refs_in_expr(g, &mut qual_refs, &mut bare_refs, &mut wildcard_all, &mut wildcard_aliases);
        }
    }
    if let Some(ref h) = sel.having {
        collect_refs_in_expr(h, &mut qual_refs, &mut bare_refs, &mut wildcard_all, &mut wildcard_aliases);
    }
    if let Some(a::OrderByKind::Expressions(oes)) = q.order_by.as_ref().map(|o| &o.kind) {
        for o in oes {
            collect_refs_in_expr(&o.expr, &mut qual_refs, &mut bare_refs, &mut wildcard_all, &mut wildcard_aliases);
        }
    }
    for jop in &join_ops {
        if let Jo::Inner(On(e)) | Jo::Join(On(e)) | Jo::Left(On(e)) | Jo::LeftOuter(On(e)) = jop {
            collect_refs_in_expr(e, &mut qual_refs, &mut bare_refs, &mut wildcard_all, &mut wildcard_aliases);
        }
    }
    for sq in &subqueries {
        match sq {
            PlannedSubquery::In { lhs_expr, .. } => {
                collect_refs_in_expr(lhs_expr, &mut qual_refs, &mut bare_refs, &mut wildcard_all, &mut wildcard_aliases);
            }
            PlannedSubquery::CorrExists { corr_eqs, .. } => {
                for (oe, _) in corr_eqs {
                    collect_refs_in_expr(oe, &mut qual_refs, &mut bare_refs, &mut wildcard_all, &mut wildcard_aliases);
                }
            }
            PlannedSubquery::UncorrExists { .. } => {}
        }
    }

    // Build RelPlan for each factor.
    let mut factor_plans: Vec<(String, RelPlan)> = Vec::with_capacity(factors.len());
    for (fi, src) in factors.into_iter().enumerate() {
        let al_low = src.alias().to_ascii_lowercase();
        let p = match src {
            FactorSource::Partitioned { meta, alias } => {
                let want_all = wildcard_all || wildcard_aliases.contains(&al_low);
                let mut indices: Vec<usize> = if want_all {
                    meta.schema.visible_columns().into_iter().map(|(i, _)| i).collect()
                } else {
                    let qset = qual_refs.get(&al_low);
                    meta.schema
                        .columns
                        .iter()
                        .enumerate()
                        .filter_map(|(i, col)| {
                            let cl = col.name.to_ascii_lowercase();
                            let hit = qset.is_some_and(|s| s.contains(&cl)) || bare_refs.contains(&cl);
                            hit.then_some(i)
                        })
                        .collect()
                };
                if indices.is_empty()
                    && let Some((i, _)) = meta.schema.visible_columns().into_iter().next()
                {
                    indices.push(i);
                }
                plan_single_table_leaf(c, &meta, &alias, &indices, std::mem::take(&mut pushed_per_factor[fi]))?
            }
            FactorSource::Unpart { db, table, alias } => RelPlan::UnpartTable { db, table, alias },
            FactorSource::Cte { cte_name, alias } => RelPlan::CteRef { cte_name, alias },
            FactorSource::Derived { plan, alias, col_aliases } => RelPlan::ReAlias {
                input: Box::new(plan),
                alias,
                col_aliases,
            },
        };
        factor_plans.push((al_low, p));
    }

    // Fold left-deep HashJoin chain.
    let mut it = factor_plans.into_iter();
    let (first_al, mut cur_plan) = it.next().unwrap();
    let mut left_aliases: HashSet<String> = HashSet::from([first_al]);

    for ((right_al, right_plan), jop) in it.zip(join_ops) {
        let (join_type, on_expr) = match jop {
            Jo::Inner(On(e)) | Jo::Join(On(e)) => (ShuffleJoinType::Inner, Some(e)),
            Jo::Left(On(e)) | Jo::LeftOuter(On(e)) => (ShuffleJoinType::Left, Some(e)),
            _ => return Err(unsup("only INNER JOIN ... ON and LEFT JOIN ... ON are supported in multi-way distributed JOINs")),
        };
        let on_e = on_expr.ok_or_else(|| unsup("JOIN without ON clause is not supported"))?;
        let mut on_conjs = Vec::new();
        collect_and_conjuncts_norm(on_e, &mut on_conjs);
        let right_only = HashSet::from([right_al.clone()]);
        let mut equi_pairs_sql: Vec<(String, String)> = Vec::new();
        let mut residual_on: Vec<E> = Vec::new();
        for cj in on_conjs {
            if let E::BinaryOp { left: el, op: Op::Eq, right: er } = dp::strip_nested(&cj) {
                let (tl, al) = expr_referenced_aliases(el, &alias_set, &col_owners);
                let (tr, ar) = expr_referenced_aliases(er, &alias_set, &col_owners);
                let l_in_left = !al && !tl.is_empty() && tl.is_subset(&left_aliases);
                let r_in_right = !ar && !tr.is_empty() && tr.is_subset(&right_only);
                let r_in_left = !ar && !tr.is_empty() && tr.is_subset(&left_aliases);
                let l_in_right = !al && !tl.is_empty() && tl.is_subset(&right_only);
                if l_in_left && r_in_right {
                    equi_pairs_sql.push((fmt_sql(el), fmt_sql(er)));
                    continue;
                }
                if l_in_right && r_in_left {
                    equi_pairs_sql.push((fmt_sql(er), fmt_sql(el)));
                    continue;
                }
            }
            residual_on.push(cj);
        }
        if equi_pairs_sql.is_empty() {
            return Err(unsup("distributed multi-way JOIN requires at least one equi-join ON predicate"));
        }
        let residual_on_sql = combine_and(residual_on).map(|e| fmt_sql(&e));
        cur_plan = RelPlan::HashJoin {
            left: Box::new(cur_plan),
            right: Box::new(right_plan),
            join_type,
            equi_pairs_sql,
            residual_on_sql,
        };
        left_aliases.insert(right_al);
    }

    // Stack Semi / Anti-Semi Joins for IN / NOT IN / EXISTS / NOT EXISTS.
    for sq in subqueries {
        let (inner, kind) = match sq {
            PlannedSubquery::In { lhs_expr, inner, negated } => (
                inner,
                SemiAntiKind::InSubquery { outer_expr_sql: fmt_sql(&lhs_expr), negated },
            ),
            PlannedSubquery::CorrExists { corr_eqs, inner, negated } => (
                inner,
                SemiAntiKind::CorrelatedExists {
                    corr_eqs_sql: corr_eqs.into_iter().map(|(oe, ie)| (fmt_sql(&oe), ie)).collect(),
                    negated,
                },
            ),
            PlannedSubquery::UncorrExists { inner, negated } => {
                (inner, SemiAntiKind::UncorrelatedExists { negated })
            }
        };
        cur_plan = RelPlan::SemiAntiJoin {
            outer: Box::new(cur_plan),
            inner: Box::new(inner),
            kind,
        };
    }

    // Rewrite outer SELECT with residual WHERE and placeholder `FROM __rel`.
    if crate::window::projection_has_window(&sel.projection) {
        crate::window::validate_window_projection(&sel.projection)?;
    }
    let mut out_q = q.clone();
    out_q.with = None;
    let Se::Select(out_sel) = out_q.body.as_mut() else { unreachable!() };
    out_sel.selection = combine_and(residual_where);
    let placeholder_q = build_passthrough_wrapper_query(q)?;
    let Se::Select(ph_sel) = *placeholder_q.body else { unreachable!() };
    out_sel.from = ph_sel.from;

    Ok(RelPlan::ProjectFilterAggWindow {
        input: Box::new(cur_plan),
        query_sql: fmt_sql(&St::Query(Box::new(out_q))),
    })
}

fn collect_inner_aliases_and_cols(
    c: PlanCtx<'_>,
    sel: &a::Select,
    cte_scope: &HashMap<String, HashSet<String>>,
) -> DbResult<(HashSet<String>, HashSet<String>)> {
    let mut aliases = HashSet::new();
    let mut cols = HashSet::new();
    let mut visit_tf = |tf: &Tf| -> DbResult<()> {
        match tf {
            Tf::Table { name, alias, .. } => {
                let raw = object_name_last(name);
                let al = alias.as_ref().map(|a| ident_name(&a.name)).unwrap_or_else(|| raw.clone());
                aliases.insert(al.to_ascii_lowercase());
                if let Some(cte_low) = is_cte_table(name, cte_scope) {
                    if let Some(cs) = cte_scope.get(&cte_low) {
                        cols.extend(cs.iter().cloned());
                    }
                } else {
                    let (db, tbl) = resolve_db_and_table(c.1, name)?;
                    if let Some(meta) = c.2.get_cached(c.0, &db, &tbl) {
                        for col in &meta.schema.columns {
                            cols.insert(col.name.to_ascii_lowercase());
                        }
                    }
                }
            }
            Tf::Derived { subquery, alias: Some(a), .. } => {
                aliases.insert(ident_name(&a.name).to_ascii_lowercase());
                let cal: Vec<String> = a.columns.iter().map(|c| ident_name(&c.name)).collect();
                cols.extend(infer_cte_col_names(subquery, &cal));
            }
            _ => {}
        }
        Ok(())
    };
    for twj in &sel.from {
        visit_tf(&twj.relation)?;
        for j in &twj.joins {
            visit_tf(&j.relation)?;
        }
    }
    Ok((aliases, cols))
}

fn expr_refs_outer(
    e: &E,
    outer_aliases: &HashSet<String>,
    outer_cols: &HashSet<String>,
    inner_aliases: &HashSet<String>,
    inner_cols: &HashSet<String>,
) -> bool {
    visit_expressions(e, |sub| {
        let hit = match sub {
            E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                let q = ident_name(&ids[ids.len() - 2]).to_ascii_lowercase();
                !inner_aliases.contains(&q) && outer_aliases.contains(&q)
            }
            E::Identifier(id) => {
                let low = ident_name(id).to_ascii_lowercase();
                !inner_cols.contains(&low) && outer_cols.contains(&low)
            }
            _ => false,
        };
        if hit { Break(()) } else { Continue(()) }
    })
    .is_break()
}

fn expr_refs_inner(
    e: &E,
    inner_aliases: &HashSet<String>,
    inner_cols: &HashSet<String>,
) -> bool {
    visit_expressions(e, |sub| {
        let hit = match sub {
            E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                let q = ident_name(&ids[ids.len() - 2]).to_ascii_lowercase();
                inner_aliases.contains(&q)
            }
            E::Identifier(id) => {
                let low = ident_name(id).to_ascii_lowercase();
                inner_cols.contains(&low)
            }
            _ => false,
        };
        if hit { Break(()) } else { Continue(()) }
    })
    .is_break()
}

fn query_references_outer(
    c: PlanCtx<'_>,
    q: &a::Query,
    outer_aliases: &HashSet<String>,
    outer_cols: &HashSet<String>,
    cte_scope: &HashMap<String, HashSet<String>>,
) -> DbResult<bool> {
    match q.body.as_ref() {
        Se::Select(sel) => {
            let (ia, ic) = collect_inner_aliases_and_cols(c, sel, cte_scope)?;
            let mut found = false;
            let _ = visit_expressions(q, |e| {
                if expr_refs_outer(e, outer_aliases, outer_cols, &ia, &ic) {
                    found = true;
                    Break(())
                } else {
                    Continue(())
                }
            });
            Ok(found)
        }
        Se::Query(iq) => query_references_outer(c, iq, outer_aliases, outer_cols, cte_scope),
        Se::SetOperation { left, right, .. } => {
            let lq = make_query_from_body((**left).clone());
            let rq = make_query_from_body((**right).clone());
            Ok(query_references_outer(c, &lq, outer_aliases, outer_cols, cte_scope)?
                || query_references_outer(c, &rq, outer_aliases, outer_cols, cte_scope)?)
        }
        _ => Ok(false),
    }
}

/// Decorrelate `EXISTS (SELECT ... FROM inner WHERE d.id = a.grp AND <inner_only>)` into
/// `(corr_eqs: Vec<(outer_expr, inner_col_name)>, inner_plan)` so `inner_plan` executes ONCE!
fn decorrelate_exists(
    c: PlanCtx<'_>,
    sq: &a::Query,
    outer_aliases: &HashSet<String>,
    outer_cols: &HashSet<String>,
    cte_scope: &HashMap<String, HashSet<String>>,
) -> DbResult<(Vec<(E, String)>, RelPlan)> {
    let Se::Select(sel) = sq.body.as_ref() else {
        return Err(unsup("correlated EXISTS with set operation is not supported in distributed SQL"));
    };
    if sq.with.is_some()
        || sq.limit_clause.is_some()
        || sq.fetch.is_some()
        || sel.having.is_some()
        || dp::query_has_agg(sel)
        || crate::window::projection_has_window(&sel.projection)
    {
        return Err(unsup("correlated EXISTS with GROUP BY / HAVING / LIMIT / WINDOW is not supported in distributed SQL"));
    }
    let (ia, ic) = collect_inner_aliases_and_cols(c, sel, cte_scope)?;
    let Some(ref w) = sel.selection else {
        return Err(unsup("correlated EXISTS requires a WHERE correlation predicate"));
    };
    let mut conjs = Vec::new();
    collect_and_conjuncts_norm(w, &mut conjs);

    let mut corr_eqs: Vec<(E, E)> = Vec::new();
    let mut local_inner_conjs: Vec<E> = Vec::new();
    for cj in conjs {
        if !expr_refs_outer(&cj, outer_aliases, outer_cols, &ia, &ic) {
            local_inner_conjs.push(cj);
            continue;
        }
        if let E::BinaryOp { left: el, op: Op::Eq, right: er } = dp::strip_nested(&cj) {
            let lo = expr_refs_outer(el, outer_aliases, outer_cols, &ia, &ic);
            let li = expr_refs_inner(el, &ia, &ic);
            let ro = expr_refs_outer(er, outer_aliases, outer_cols, &ia, &ic);
            let ri = expr_refs_inner(er, &ia, &ic);
            if lo && !li && ri && !ro {
                corr_eqs.push((el.as_ref().clone(), er.as_ref().clone()));
                continue;
            }
            if ro && !ri && li && !lo {
                corr_eqs.push((er.as_ref().clone(), el.as_ref().clone()));
                continue;
            }
        }
        return Err(unsup(
            "non-equi or disjunctive correlated EXISTS predicate is not supported in distributed SQL",
        ));
    }
    if corr_eqs.is_empty() {
        return Err(unsup("correlated EXISTS requires at least one conjunctive equi-join predicate"));
    }

    let mut inner_sel = (**sel).clone();
    inner_sel.distinct = None;
    inner_sel.selection = combine_and(local_inner_conjs);
    inner_sel.projection = corr_eqs
        .iter()
        .enumerate()
        .map(|(i, (_, ie))| Si::ExprWithAlias {
            expr: ie.clone(),
            alias: a::Ident::new(format!("__corr_{i}")),
        })
        .collect();
    let inner_q = make_query_from_body(Se::Select(Box::new(inner_sel)));
    let inner_plan = plan_rel_query(c, &inner_q, cte_scope)?;
    let out_pairs = corr_eqs
        .into_iter()
        .enumerate()
        .map(|(i, (oe, _))| (oe, format!("__corr_{i}")))
        .collect();
    Ok((out_pairs, inner_plan))
}

// ---------------------------------------------------------------------------
// Pure in-memory relational evaluators executed by Router under shared QueryQos
// ---------------------------------------------------------------------------

fn check_row_cap(n: usize) -> DbResult<()> {
    if n > MAX_REL_ROWS {
        return Err(DbError::QueryLimitExceeded(format!(
            "distributed relational query exceeded row limit ({MAX_REL_ROWS})"
        )));
    }
    Ok(())
}

fn dedup_rows_collated(rows: Vec<Row>, colls: &[Collation], qos: &QueryQos) -> DbResult<Vec<Row>> {
    let vis = colls.len();
    let mut col_flags = vec![0u8; vis];
    let mut exact = false;
    for r in &rows {
        if ex::update_exact_col_flags(&r[..vis], colls, &mut col_flags) {
            exact = true;
            break;
        }
    }
    if exact {
        let mut kept: Vec<Row> = Vec::with_capacity(rows.len());
        let mut cmps = 0usize;
        for (idx, row) in rows.into_iter().enumerate() {
            if (idx & 255) == 0 {
                qos.check_deadline()?;
            }
            let mut dup = false;
            for k in &kept {
                cmps = cmps.saturating_add(1);
                if cmps > MAX_EXACT_DEDUP_CMPS {
                    return Err(DbError::QueryLimitExceeded(
                        "distributed DISTINCT exact comparison limit exceeded".into(),
                    ));
                }
                if k[..vis]
                    .iter()
                    .zip(&row[..vis])
                    .enumerate()
                    .all(|(i, (a, b))| {
                        (a.is_null() && b.is_null())
                            || (!a.is_null()
                                && !b.is_null()
                                && cmp_datum_collation(a, b, colls[i]) == Ordering::Equal)
                    })
                {
                    dup = true;
                    break;
                }
            }
            if !dup {
                kept.push(row);
            }
        }
        Ok(kept)
    } else {
        let mut seen: HashSet<Vec<EqKey>> = HashSet::with_capacity(rows.len());
        let mut out = Vec::with_capacity(rows.len());
        for (idx, row) in rows.into_iter().enumerate() {
            if (idx & 255) == 0 {
                qos.check_deadline()?;
            }
            let key: Vec<EqKey> = row[..vis]
                .iter()
                .zip(colls)
                .map(|(v, &c)| EqKey::from_datum(v, c))
                .collect();
            if seen.insert(key) {
                out.push(row);
            }
        }
        Ok(out)
    }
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
        return Err(sem(format!(
            "The used SELECT statements have a different number of columns ({} vs {})",
            left.cols.len(),
            right.cols.len()
        )));
    }
    let cols: Vec<RelCol> = left
        .cols
        .iter()
        .zip(&right.cols)
        .map(|(lc, rc)| RelCol {
            alias: None,
            name: lc.name.clone(),
            data_type: if lc.data_type == rc.data_type {
                lc.data_type.clone()
            } else {
                DataType::Text
            },
            collation: combine_collation(lc.collation, rc.collation),
        })
        .collect();
    let colls: Vec<Collation> = cols.iter().map(|c| c.collation).collect();

    let mut rows = match op {
        RelSetOpKind::UnionAll => {
            check_row_cap(left.rows.len().saturating_add(right.rows.len()))?;
            for r in &right.rows {
                qos.try_alloc(approx_row_bytes(r))?;
            }
            left.rows.extend(right.rows);
            left.rows
        }
        RelSetOpKind::UnionDistinct => {
            check_row_cap(left.rows.len().saturating_add(right.rows.len()))?;
            for r in &right.rows {
                qos.try_alloc(approx_row_bytes(r))?;
            }
            left.rows.extend(right.rows);
            dedup_rows_collated(left.rows, &colls, qos)?
        }
        RelSetOpKind::Intersect | RelSetOpKind::Except => {
            let right_dedup = dedup_rows_collated(right.rows, &colls, qos)?;
            let mut rset: HashMap<Vec<EqKey>, Vec<Row>> = HashMap::with_capacity(right_dedup.len());
            for r in right_dedup {
                let k: Vec<EqKey> = r.iter().zip(&colls).map(|(v, &c)| EqKey::from_datum(v, c)).collect();
                rset.entry(k).or_default().push(r);
            }
            let left_dedup = dedup_rows_collated(left.rows, &colls, qos)?;
            let want_match = matches!(op, RelSetOpKind::Intersect);
            let mut out = Vec::new();
            for (idx, r) in left_dedup.into_iter().enumerate() {
                if (idx & 255) == 0 {
                    qos.check_deadline()?;
                }
                let k: Vec<EqKey> = r.iter().zip(&colls).map(|(v, &c)| EqKey::from_datum(v, c)).collect();
                let found = rset.get(&k).is_some_and(|bucket| {
                    bucket.iter().any(|er| {
                        er.iter().zip(&r).zip(&colls).all(|((a, b), &c)| {
                            (a.is_null() && b.is_null())
                                || (!a.is_null()
                                    && !b.is_null()
                                    && cmp_datum_collation(a, b, c) == Ordering::Equal)
                        })
                    })
                });
                if found == want_match {
                    out.push(r);
                }
            }
            out
        }
    };

    if !order_by_sql.is_empty() || offset > 0 || limit.is_some() {
        let tmp_tbl = RelTable { cols: cols.clone(), rows: Vec::new() };
        let sc = tmp_tbl.build_scope();
        let mut ord_spec: Vec<(usize, bool, Option<bool>)> = Vec::with_capacity(order_by_sql.len());
        let mut extra_exprs: Vec<E> = Vec::new();
        let mut eff_colls = colls.clone();
        for (expr_sql, desc, nf) in order_by_sql {
            let parsed = parse_single_expr(expr_sql)?;
            if let E::Value(v) = parsed.as_ref()
                && let V::Number(n, _) = &v.value
                && let Ok(pos) = n.parse::<usize>()
            {
                let ci = pos
                    .checked_sub(1)
                    .filter(|&i| i < cols.len())
                    .ok_or_else(|| sem(format!("ORDER BY ordinal {pos} out of range")))?;
                ord_spec.push((ci, *desc, *nf));
            } else if let Some(ci) = ex::try_resolve_col(&parsed, &sc) {
                ord_spec.push((ci, *desc, *nf));
            } else {
                let slot = cols.len() + extra_exprs.len();
                eff_colls.push(expr_collation(&parsed, &sc));
                extra_exprs.push((*parsed).clone());
                ord_spec.push((slot, *desc, *nf));
            }
        }
        if !extra_exprs.is_empty() {
            for r in &mut rows {
                for e in &extra_exprs {
                    let v = eval_expr(e, r, &sc)?;
                    r.push(v);
                }
            }
        }
        sort_and_slice_collated_nf(&mut rows, &ord_spec, offset, limit, &eff_colls);
        if !extra_exprs.is_empty() {
            let vis = cols.len();
            for r in &mut rows {
                r.truncate(vis);
            }
        }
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
    let mut out_cols = left.cols.clone();
    out_cols.extend(right.cols.clone());
    let combined_scope = RelTable { cols: out_cols.clone(), rows: Vec::new() }.build_scope();

    let mut l_exprs = Vec::with_capacity(equi_pairs_sql.len());
    let mut r_exprs = Vec::with_capacity(equi_pairs_sql.len());
    let mut join_colls = Vec::with_capacity(equi_pairs_sql.len());
    for (ls, rs) in equi_pairs_sql {
        let le = parse_single_expr(ls)?;
        let re = parse_single_expr(rs)?;
        let lc = expr_collation(&le, &left_scope);
        let rc = expr_collation(&re, &right_scope);
        join_colls.push(combine_collation(lc, rc));
        l_exprs.push(le);
        r_exprs.push(re);
    }
    let residual_pred = residual_on_sql.map(parse_single_expr).transpose()?;

    // Build hash table over right side (preserving exact duplicate multiplicities!).
    let mut buckets: HashMap<Vec<EqKey>, Vec<(usize, Vec<Datum>)>> = HashMap::with_capacity(right.rows.len());
    for (ri, rrow) in right.rows.iter().enumerate() {
        if (ri & 255) == 0 {
            qos.check_deadline()?;
        }
        let mut raw_key = Vec::with_capacity(r_exprs.len());
        let mut eq_key = Vec::with_capacity(r_exprs.len());
        let mut has_null = false;
        for (e, &c) in r_exprs.iter().zip(&join_colls) {
            let v = eval_expr(e, rrow, &right_scope)?;
            if v.is_null() {
                has_null = true;
                break;
            }
            eq_key.push(EqKey::from_datum(&v, c));
            raw_key.push(v);
        }
        if has_null {
            continue;
        }
        qos.try_alloc(approx_row_bytes(&raw_key) + 32)?;
        buckets.entry(eq_key).or_default().push((ri, raw_key));
    }

    let null_right = vec![Datum::Null; right.cols.len()];
    let mut out_rows = Vec::new();
    for (li, lrow) in left.rows.into_iter().enumerate() {
        if (li & 255) == 0 {
            qos.check_deadline()?;
        }
        let mut l_raw = Vec::with_capacity(l_exprs.len());
        let mut l_eq = Vec::with_capacity(l_exprs.len());
        let mut has_null = false;
        for (e, &c) in l_exprs.iter().zip(&join_colls) {
            let v = eval_expr(e, &lrow, &left_scope)?;
            if v.is_null() {
                has_null = true;
                break;
            }
            l_eq.push(EqKey::from_datum(&v, c));
            l_raw.push(v);
        }
        let mut matched = false;
        if !has_null
            && let Some(cands) = buckets.get(&l_eq)
        {
            for (ri, r_raw) in cands {
                let exact_ok = l_raw
                    .iter()
                    .zip(r_raw)
                    .zip(&join_colls)
                    .all(|((a, b), &c)| cmp_datum_collation(a, b, c) == Ordering::Equal);
                if !exact_ok {
                    continue;
                }
                let mut combined = Vec::with_capacity(lrow.len() + right.cols.len());
                combined.extend_from_slice(&lrow);
                combined.extend_from_slice(&right.rows[*ri]);
                if let Some(ref pred) = residual_pred
                    && !eval_predicate(pred, &combined, &combined_scope)?
                {
                    continue;
                }
                check_row_cap(out_rows.len() + 1)?;
                qos.try_alloc(approx_row_bytes(&combined))?;
                out_rows.push(combined);
                matched = true;
            }
        }
        if !matched && join_type == ShuffleJoinType::Left {
            let mut combined = Vec::with_capacity(lrow.len() + right.cols.len());
            combined.extend(lrow);
            combined.extend_from_slice(&null_right);
            check_row_cap(out_rows.len() + 1)?;
            qos.try_alloc(approx_row_bytes(&combined))?;
            out_rows.push(combined);
        }
    }

    Ok(RelTable { cols: out_cols, rows: out_rows })
}

pub fn eval_rel_semi_anti(
    outer: RelTable,
    inner: RelTable,
    kind: &SemiAntiKind,
    qos: &QueryQos,
) -> DbResult<RelTable> {
    match kind {
        SemiAntiKind::UncorrelatedExists { negated } => {
            let keep = if *negated { inner.rows.is_empty() } else { !inner.rows.is_empty() };
            Ok(RelTable {
                cols: outer.cols,
                rows: if keep { outer.rows } else { Vec::new() },
            })
        }
        SemiAntiKind::InSubquery { outer_expr_sql, negated } => {
            if inner.cols.len() != 1 {
                return Err(sem(format!(
                    "Operand should contain 1 column(s), got {}",
                    inner.cols.len()
                )));
            }
            // Exact SQL 3VL semantics:
            // - empty inner set: `x IN ()` is always FALSE; `x NOT IN ()` is always TRUE (even for x IS NULL!).
            if inner.rows.is_empty() {
                return Ok(RelTable {
                    cols: outer.cols,
                    rows: if *negated { outer.rows } else { Vec::new() },
                });
            }
            let outer_scope = outer.build_scope();
            let lhs_expr = parse_single_expr(outer_expr_sql)?;
            let eff_coll = combine_collation(expr_collation(&lhs_expr, &outer_scope), inner.cols[0].collation);

            let mut has_null = false;
            let mut set: HashMap<EqKey, Vec<Datum>> = HashMap::with_capacity(inner.rows.len());
            for (i, r) in inner.rows.iter().enumerate() {
                if (i & 255) == 0 {
                    qos.check_deadline()?;
                }
                let v = r.first().cloned().unwrap_or(Datum::Null);
                if v.is_null() {
                    has_null = true;
                    continue;
                }
                let k = EqKey::from_datum(&v, eff_coll);
                let bucket = set.entry(k).or_default();
                if !bucket.iter().any(|ex| cmp_datum_collation(ex, &v, eff_coll) == Ordering::Equal) {
                    qos.try_alloc(approx_row_bytes(std::slice::from_ref(&v)) + 24)?;
                    bucket.push(v);
                }
            }

            let mut kept = Vec::new();
            for (i, row) in outer.rows.into_iter().enumerate() {
                if (i & 255) == 0 {
                    qos.check_deadline()?;
                }
                let lv = eval_expr(&lhs_expr, &row, &outer_scope)?;
                // With non-empty inner set, NULL IN (...) and NULL NOT IN (...) are BOTH UNKNOWN (filtered out).
                if lv.is_null() {
                    continue;
                }
                let lk = EqKey::from_datum(&lv, eff_coll);
                let matched = set.get(&lk).is_some_and(|bucket| {
                    bucket.iter().any(|v| cmp_datum_collation(&lv, v, eff_coll) == Ordering::Equal)
                });
                let pass = if *negated {
                    // `2 NOT IN (1, NULL)` -> `!matched && has_null` => UNKNOWN (filtered out!).
                    !matched && !has_null
                } else {
                    matched
                };
                if pass {
                    kept.push(row);
                }
            }
            Ok(RelTable { cols: outer.cols, rows: kept })
        }
        SemiAntiKind::CorrelatedExists { corr_eqs_sql, negated } => {
            let outer_scope = outer.build_scope();
            let mut o_exprs = Vec::with_capacity(corr_eqs_sql.len());
            let mut eff_colls = Vec::with_capacity(corr_eqs_sql.len());
            for (i, (oe_sql, _)) in corr_eqs_sql.iter().enumerate() {
                let oe = parse_single_expr(oe_sql)?;
                let ic = inner.cols.get(i).map_or(Collation::Utf8mb4Bin, |c| c.collation);
                eff_colls.push(combine_collation(expr_collation(&oe, &outer_scope), ic));
                o_exprs.push(oe);
            }
            let klen = o_exprs.len();
            let mut set: HashMap<Vec<EqKey>, Vec<Vec<Datum>>> = HashMap::with_capacity(inner.rows.len());
            for (ri, r) in inner.rows.iter().enumerate() {
                if (ri & 255) == 0 {
                    qos.check_deadline()?;
                }
                if r.len() < klen || r[..klen].iter().any(Datum::is_null) {
                    continue;
                }
                let raw: Vec<Datum> = r[..klen].to_vec();
                let key: Vec<EqKey> = raw.iter().zip(&eff_colls).map(|(v, &c)| EqKey::from_datum(v, c)).collect();
                let bucket = set.entry(key).or_default();
                if !bucket.iter().any(|ex| {
                    ex.iter()
                        .zip(&raw)
                        .zip(&eff_colls)
                        .all(|((a, b), &c)| cmp_datum_collation(a, b, c) == Ordering::Equal)
                }) {
                    qos.try_alloc(approx_row_bytes(&raw) + 32)?;
                    bucket.push(raw);
                }
            }

            let mut kept = Vec::new();
            for (oi, row) in outer.rows.into_iter().enumerate() {
                if (oi & 255) == 0 {
                    qos.check_deadline()?;
                }
                let mut raw = Vec::with_capacity(klen);
                let mut key = Vec::with_capacity(klen);
                let mut has_null = false;
                for (e, &c) in o_exprs.iter().zip(&eff_colls) {
                    let v = eval_expr(e, &row, &outer_scope)?;
                    if v.is_null() {
                        has_null = true;
                        break;
                    }
                    key.push(EqKey::from_datum(&v, c));
                    raw.push(v);
                }
                let matched = !has_null
                    && set.get(&key).is_some_and(|bucket| {
                        bucket.iter().any(|ex| {
                            ex.iter()
                                .zip(&raw)
                                .zip(&eff_colls)
                                .all(|((a, b), &c)| cmp_datum_collation(a, b, c) == Ordering::Equal)
                        })
                    });
                if if *negated { !matched } else { matched } {
                    kept.push(row);
                }
            }
            Ok(RelTable { cols: outer.cols, rows: kept })
        }
    }
}

pub fn eval_rel_values_select(sql: &str, qos: &QueryQos) -> DbResult<RelTable> {
    let empty = RelTable { cols: Vec::new(), rows: vec![Vec::new()] };
    eval_rel_select(empty, sql, qos)
}

pub fn eval_rel_select(input: RelTable, query_sql: &str, qos: &QueryQos) -> DbResult<RelTable> {
    let parsed = ps::parse_mysql_sql(query_sql)?;
    let Some(St::Query(q)) = parsed.statements.into_iter().next() else {
        return Err(sem("expected SELECT"));
    };
    let (limit, offset) = dp::extract_limit_offset(&q)?;
    let order_by = q.order_by;
    let Se::Select(mut sel) = *q.body else {
        return Err(unsup("expected SELECT body"));
    };

    let mut sc = input.build_scope();
    let mut col_types: Vec<DataType> = input.cols.iter().map(|c| c.data_type.clone()).collect();
    let mut rows = input.rows;

    // 1. Residual WHERE filter.
    if let Some(ref pred) = sel.selection {
        let mut filtered = Vec::with_capacity(rows.len());
        for (i, r) in rows.into_iter().enumerate() {
            if (i & 255) == 0 {
                qos.check_deadline()?;
            }
            if eval_predicate(pred, &r, &sc)? {
                filtered.push(r);
            }
        }
        rows = filtered;
    }

    // 2. Optional GROUP BY + Aggregates + HAVING.
    let mut base_cols = input.cols;
    if dp::query_has_agg(&sel) {
        let (agg_tbl, new_proj, new_order) = eval_rel_group_agg(&sel, order_by.as_ref(), &sc, rows, qos)?;
        base_cols = agg_tbl.cols;
        rows = agg_tbl.rows;
        sc = RelTable { cols: base_cols.clone(), rows: Vec::new() }.build_scope();
        col_types = base_cols.iter().map(|c| c.data_type.clone()).collect();
        sel.projection = new_proj;
        return finish_rel_project_order(
            base_cols,
            rows,
            sc,
            col_types,
            *sel,
            new_order,
            limit,
            offset,
            qos,
        );
    }

    finish_rel_project_order(base_cols, rows, sc, col_types, *sel, order_by, limit, offset, qos)
}

#[allow(clippy::too_many_arguments)]
fn finish_rel_project_order(
    base_cols: Vec<RelCol>,
    mut rows: Vec<Row>,
    mut sc: RowScope,
    mut col_types: Vec<DataType>,
    mut sel: a::Select,
    order_by: Option<a::OrderBy>,
    limit: Option<usize>,
    offset: usize,
    qos: &QueryQos,
) -> DbResult<RelTable> {
    // Capture original unnamed display names BEFORE `evaluate_windows` rewrites window AST nodes into `__win_N`.
    let orig_proj_names: Vec<Option<String>> = sel
        .projection
        .iter()
        .map(|it| match it {
            Si::ExprWithAlias { alias, .. } => Some(ident_name(alias)),
            Si::UnnamedExpr(e) => Some(dp::col_id_bare(e).unwrap_or_else(|| fmt_sql(e))),
            _ => None,
        })
        .collect();

    // 3. Optional Window Functions (reusing exact `crate::window::evaluate_windows`).
    if crate::window::projection_has_window(&sel.projection) {
        crate::window::validate_window_projection(&sel.projection)?;
        crate::window::evaluate_windows(&mut sel.projection, &mut rows, &mut sc, &mut col_types, qos)?;
    }

    // 4. Expand SELECT projection & build output columns + expressions.
    let mut out_cols: Vec<RelCol> = Vec::new();
    let mut proj_exprs: Vec<E> = Vec::new();
    for (pi, it) in sel.projection.iter().enumerate() {
        match it {
            Si::Wildcard(_) => {
                for (i, c) in base_cols.iter().enumerate() {
                    out_cols.push(RelCol {
                        alias: None,
                        name: c.name.clone(),
                        data_type: c.data_type.clone(),
                        collation: c.collation,
                    });
                    proj_exprs.push(E::Identifier(a::Ident::with_quote('`', format!("__col_{i}"))));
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
                        out_cols.push(RelCol {
                            alias: None,
                            name: c.name.clone(),
                            data_type: c.data_type.clone(),
                            collation: c.collation,
                        });
                        proj_exprs.push(E::Identifier(a::Ident::with_quote('`', format!("__col_{i}"))));
                    }
                }
                if out_cols.len() == before {
                    return Err(sem(format!("unknown table qualifier '{qn}.*'")));
                }
            }
            Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e, .. } => {
                let name = orig_proj_names
                    .get(pi)
                    .and_then(|o| o.clone())
                    .unwrap_or_else(|| dp::col_id_bare(e).unwrap_or_else(|| fmt_sql(e)));
                let coll = expr_collation(e, &sc);
                let dt = ex::try_resolve_col(e, &sc)
                    .and_then(|ci| col_types.get(ci).cloned())
                    .unwrap_or(DataType::Text);
                out_cols.push(RelCol { alias: None, name, data_type: dt, collation: coll });
                proj_exprs.push(e.clone());
            }
            _ => return Err(unsup("unsupported projection item in distributed SQL")),
        }
    }

    // Bind synthetic `__col_i` indices for wildcard expansion so duplicate column names never collide!
    let mut eval_sc = sc.clone();
    for (i, c) in base_cols.iter().enumerate() {
        eval_sc.bindings.push(ColumnBinding {
            table_alias: None,
            col_name: format!("__col_{i}"),
            index: i,
            collation: c.collation,
        });
    }

    // 5. Compile ORDER BY (supporting ordinals 1..=N, SELECT aliases, and arbitrary expressions).
    let vis_len = out_cols.len();
    let mut ord_spec: Vec<(usize, bool, Option<bool>)> = Vec::new();
    let mut extra_ord_exprs: Vec<E> = Vec::new();
    let mut eff_colls: Vec<Collation> = out_cols.iter().map(|c| c.collation).collect();
    if let Some(a::OrderByKind::Expressions(oes)) = order_by.as_ref().map(|o| &o.kind) {
        for o in oes {
            let desc = matches!(o.options.sort, Some(a::OrderBySort::Desc));
            let nf = o.options.nulls_first;
            if let E::Value(v) = &o.expr
                && let V::Number(n, _) = &v.value
                && let Ok(pos) = n.parse::<usize>()
            {
                let ci = pos
                    .checked_sub(1)
                    .filter(|&i| i < vis_len)
                    .ok_or_else(|| sem(format!("ORDER BY ordinal {pos} out of range")))?;
                ord_spec.push((ci, desc, nf));
            } else {
                let mut ke = o.expr.clone();
                let is_bare = matches!(&ke, E::Identifier(_));
                ex::expr_visit_no_subquery_mut(&mut ke, &mut |sub| {
                    if let E::Identifier(id) = sub
                        && (is_bare || matches!(sc.resolve(None, &id.value), Err(DbError::ColumnNotFound(_))))
                    {
                        let mut matched = None;
                        for p in &sel.projection {
                            if let Si::ExprWithAlias { expr, alias: a } = p
                                && ieq(&a.value, &id.value)
                            {
                                if matched.is_some() {
                                    return Err(sem(format!("column '{}' in ORDER BY is ambiguous", id.value)));
                                }
                                matched = Some(expr);
                            }
                        }
                        if let Some(expr) = matched {
                            *sub = expr.clone();
                            return Ok(false);
                        }
                    }
                    Ok(true)
                })?;
                let slot = vis_len + extra_ord_exprs.len();
                eff_colls.push(expr_collation(&ke, &eval_sc));
                extra_ord_exprs.push(ke);
                ord_spec.push((slot, desc, nf));
            }
        }
    }

    // 6. Project every row (+ hidden ORDER BY columns).
    let mut out_rows = Vec::with_capacity(rows.len());
    for (i, r) in rows.into_iter().enumerate() {
        if (i & 255) == 0 {
            qos.check_deadline()?;
        }
        let mut pr = Vec::with_capacity(vis_len + extra_ord_exprs.len());
        for pe in &proj_exprs {
            pr.push(eval_expr(pe, &r, &eval_sc)?);
        }
        for oe in &extra_ord_exprs {
            pr.push(eval_expr(oe, &r, &eval_sc)?);
        }
        qos.try_alloc(approx_row_bytes(&pr))?;
        out_rows.push(pr);
    }

    // 7. Sort / DISTINCT / OFFSET / LIMIT.
    if sel.distinct.is_some() {
        sort_and_slice_collated_nf(&mut out_rows, &ord_spec, 0, None, &eff_colls);
        out_rows = dedup_rows_collated(out_rows, &eff_colls[..vis_len], qos)?;
        if offset > 0 {
            if offset >= out_rows.len() {
                out_rows.clear();
            } else {
                out_rows.drain(..offset);
            }
        }
        if let Some(lim) = limit {
            out_rows.truncate(lim);
        }
    } else {
        sort_and_slice_collated_nf(&mut out_rows, &ord_spec, offset, limit, &eff_colls);
    }

    if !extra_ord_exprs.is_empty() {
        for r in &mut out_rows {
            r.truncate(vis_len);
        }
    }

    Ok(RelTable { cols: out_cols, rows: out_rows })
}

/// In-memory grouped/ungrouped aggregation over an arbitrary `RelTable` input (for CTE / Derived / Multi-Way JOIN).
fn eval_rel_group_agg(
    sel: &a::Select,
    order_by: Option<&a::OrderBy>,
    sc: &RowScope,
    rows: Vec<Row>,
    qos: &QueryQos,
) -> DbResult<(RelTable, Vec<Si>, Option<a::OrderBy>)> {
    let a::GroupByExpr::Expressions(group_exprs, mods) = &sel.group_by else {
        return Err(unsup("unsupported GROUP BY clause"));
    };
    if !mods.is_empty() {
        return Err(unsup("GROUP BY modifiers are not supported in distributed SQL"));
    }
    let group_colls: Vec<Collation> = group_exprs.iter().map(|e| expr_collation(e, sc)).collect();
    let group_sqls: Vec<String> = group_exprs.iter().map(fmt_sql).collect();
    let mut agg_specs: Vec<(PartialAggOp, Option<Arc<E>>, Collation)> = Vec::new();
    let mut rewrite_expr = |e: &E| -> DbResult<E> {
        let mut cloned = e.clone();
        ex::expr_visit_no_subquery_mut(&mut cloned, &mut |sub| {
            if let E::Function(f) = sub && f.over.is_none() {
                let u = object_name_last(&f.name).to_ascii_uppercase();
                if ex::is_agg_fn_name(&u) {
                    let op = dp::parse_agg_op(f)
                        .ok_or_else(|| unsup(format!("unsupported aggregate function {u}")))?;
                    let idx = if let Some(p) = agg_specs.iter().position(|(o, _, _)| *o == op) {
                        p
                    } else {
                        let arg = match &op {
                            PartialAggOp::CountStar => None,
                            PartialAggOp::CountExpr { expr_sql, .. }
                            | PartialAggOp::Sum { expr_sql, .. }
                            | PartialAggOp::Avg { expr_sql, .. }
                            | PartialAggOp::Min { expr_sql }
                            | PartialAggOp::Max { expr_sql } => Some(parse_single_expr(expr_sql)?),
                        };
                        let coll = arg.as_ref().map_or(Collation::Utf8mb4Bin, |a| expr_collation(a, sc));
                        let p = agg_specs.len();
                        agg_specs.push((op, arg, coll));
                        p
                    };
                    *sub = E::Identifier(a::Ident::with_quote('`', format!("__agg_{idx}")));
                    return Ok(false);
                }
            }
            let s = fmt_sql(sub);
            if let Some(gi) = group_sqls.iter().position(|gs| ieq(gs, &s)) {
                *sub = E::Identifier(a::Ident::with_quote('`', format!("__grp_{gi}")));
                return Ok(false);
            }
            Ok(true)
        })?;
        Ok(cloned)
    };

    let mut new_proj = Vec::with_capacity(sel.projection.len());
    for it in &sel.projection {
        match it {
            Si::UnnamedExpr(e) => new_proj.push(Si::ExprWithAlias {
                expr: rewrite_expr(e)?,
                alias: a::Ident::new(dp::col_id_bare(e).unwrap_or_else(|| fmt_sql(e))),
            }),
            Si::ExprWithAlias { expr, alias } => new_proj.push(Si::ExprWithAlias {
                expr: rewrite_expr(expr)?,
                alias: alias.clone(),
            }),
            _ => return Err(unsup("wildcard is not supported with GROUP BY in distributed SQL")),
        }
    }
    let having_rw = sel.having.as_ref().map(&mut rewrite_expr).transpose()?;
    let order_rw = if let Some(ob) = order_by {
        let mut cloned = ob.clone();
        if let a::OrderByKind::Expressions(ref mut oes) = cloned.kind {
            for o in oes {
                if !matches!(&o.expr, E::Value(v) if matches!(&v.value, V::Number(_, _))) {
                    o.expr = rewrite_expr(&o.expr)?;
                }
            }
        }
        Some(cloned)
    } else {
        None
    };

    // Accumulate groups.
    type RelAggGroups = HashMap<Vec<EqKey>, Vec<(Vec<Datum>, Vec<AccState>)>>;
    let mut agg_budget = crate::dist_cell::CellBudget::new();
    let mut groups: RelAggGroups = HashMap::new();
    let empty_states = || {
        agg_specs
            .iter()
            .map(|(op, _, _)| AccState::empty_for(op))
            .collect::<Vec<_>>()
    };

    if rows.is_empty() && group_exprs.is_empty() {
        groups.insert(Vec::new(), vec![(Vec::new(), empty_states())]);
    } else {
        for (ri, r) in rows.iter().enumerate() {
            if (ri & 255) == 0 {
                qos.check_deadline()?;
            }
            let mut gv = Vec::with_capacity(group_exprs.len());
            let mut gk = Vec::with_capacity(group_exprs.len());
            for (ge, &gc) in group_exprs.iter().zip(&group_colls) {
                let d = eval_expr(ge, r, sc)?;
                gk.push(EqKey::from_datum(&d, gc));
                gv.push(d);
            }
            let bucket = groups.entry(gk).or_default();
            let states = if let Some((_, st)) = bucket.iter_mut().find(|(eg, _)| {
                eg.iter().zip(&gv).zip(&group_colls).all(|((a, b), &c)| {
                    (a.is_null() && b.is_null())
                        || (!a.is_null() && !b.is_null() && cmp_datum_collation(a, b, c) == Ordering::Equal)
                })
            }) {
                st
            } else {
                qos.try_alloc(approx_row_bytes(&gv) + 96 + agg_specs.len() as u64 * 48)?;
                bucket.push((gv, empty_states()));
                &mut bucket.last_mut().unwrap().1
            };
            for ((_, arg, coll), st) in agg_specs.iter().zip(states.iter_mut()) {
                let v = match arg {
                    Some(e) => eval_expr(e, r, sc)?,
                    None => Datum::Int64(1),
                };
                st.feed(&v, *coll, &mut agg_budget)?;
            }
        }
    }

    let mut post_cols = Vec::with_capacity(group_exprs.len() + agg_specs.len());
    for (gi, &gc) in group_colls.iter().enumerate() {
        post_cols.push(RelCol {
            alias: None,
            name: format!("__grp_{gi}"),
            data_type: DataType::Text,
            collation: gc,
        });
    }
    for (ai, (_, _, ac)) in agg_specs.iter().enumerate() {
        post_cols.push(RelCol {
            alias: None,
            name: format!("__agg_{ai}"),
            data_type: DataType::Text,
            collation: *ac,
        });
    }
    let post_scope = RelTable { cols: post_cols.clone(), rows: Vec::new() }.build_scope();
    let mut out_rows = Vec::new();
    for bucket in groups.into_values() {
        for (gv, states) in bucket {
            let mut row = Vec::with_capacity(post_cols.len());
            row.extend(gv);
            for (st, (op, _, coll)) in states.into_iter().zip(&agg_specs) {
                row.push(st.finalize(op, *coll));
            }
            if let Some(ref h) = having_rw
                && !eval_predicate(h, &row, &post_scope)?
            {
                continue;
            }
            out_rows.push(row);
        }
    }
    Ok((RelTable { cols: post_cols, rows: out_rows }, new_proj, order_rw))
}
