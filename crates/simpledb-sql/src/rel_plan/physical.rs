//! Physical choices that require properties of a whole join subtree. The same
//! rules drive EXPLAIN and execution. A route change, transaction overlay or
//! refused resource reservation can still require the ordinary relational plan.
pub mod leaf;
use super::{batch::GroupStage, compound, *};
use crate::{
    cell_task::FusedAggSpec,
    dist_cell::join::JoinScan,
    partial_agg::{PartialAggItem, PartialAggOp},
};
use leaf::{extract_leaf, is_signed_int};

pub enum PhysicalProject {
    OuterCount(Box<OuterCountPlan>),
    Compound(Box<compound::CompoundPlan>),
}

pub struct OuterCountPlan {
    pub left_key: usize,
    pub right_columns: Vec<usize>,
    pub right_filter: Option<String>,
    pub partial: FusedAggSpec,
    pub output: Vec<RelCol>,
    pub post: Option<GroupStage>,
}

fn projection(item: &Si) -> Option<&E> {
    match item {
        Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e, .. } => Some(dp::strip_nested(e)),
        _ => None,
    }
}

// Only total predicates may be evaluated on right rows with no matching left
// key. Keep casts, functions, arithmetic and ambiguous names at the join.
fn safe_right_filter(expr: &E, scope: &RowScope, left_len: usize, right: &[RelCol]) -> bool {
    let col =
        |e: &E| right.get(ex::try_resolve_col(dp::strip_nested(e), scope)?.checked_sub(left_len)?);
    match dp::strip_nested(expr) {
        E::BinaryOp {
            left,
            op: Op::And | Op::Or,
            right: rhs,
        } => {
            safe_right_filter(left, scope, left_len, right)
                && safe_right_filter(rhs, scope, left_len, right)
        }
        E::IsNull(e) | E::IsNotNull(e) => col(e).is_some(),
        E::Like {
            expr,
            pattern,
            escape_char: None,
            ..
        } => {
            col(expr).is_some_and(|c| matches!(c.data_type, DataType::Text | DataType::Varchar(_)))
                && matches!(pattern.as_ref(), E::Value(v) if matches!(v.value, V::SingleQuotedString(_)))
        }
        E::BinaryOp {
            left,
            op: Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq,
            right: rhs,
        } => {
            let compatible = |e: &E, lit: &E| {
                let (Some(c), E::Value(v)) = (col(e), lit) else {
                    return false;
                };
                match &v.value {
                    V::Number(s, _) => is_signed_int(&c.data_type) && s.parse::<i64>().is_ok(),
                    V::SingleQuotedString(_) => {
                        matches!(c.data_type, DataType::Text | DataType::Varchar(_))
                    }
                    _ => false,
                }
            };
            compatible(left, rhs) || compatible(rhs, left)
        }
        _ => false,
    }
}

fn outer_count(input: &RelPlan, sql: &str) -> Option<OuterCountPlan> {
    let RelPlan::HashJoin {
        left,
        right,
        join_type: ShuffleJoinType::Left,
        equi_pairs_sql,
        residual_on_sql,
    } = input
    else {
        return None;
    };
    let [(lk, rk)] = equi_pairs_sql.as_slice() else {
        return None;
    };
    let (l, r) = (extract_leaf(left)?, extract_leaf(right)?);
    let left_key = ex::try_resolve_col(parse_single_expr(lk).ok()?.as_ref(), &l.scope())?;
    let right_key = ex::try_resolve_col(parse_single_expr(rk).ok()?.as_ref(), &r.scope())?;
    if !l.global_primary_key(left_key)
        || !is_signed_int(&l.cols.get(left_key)?.data_type)
        || !is_signed_int(&r.cols.get(right_key)?.data_type)
    {
        return None;
    }
    let cols = [l.cols, r.cols].concat();
    let scope = RelTable {
        cols: cols.clone(),
        rows: vec![],
    }
    .build_scope();
    if let Some(on) = residual_on_sql
        && !safe_right_filter(
            parse_single_expr(on).ok()?.as_ref(),
            &scope,
            l.cols.len(),
            r.cols,
        )
    {
        return None;
    }
    let (stmt, _) = dp::get_or_cache_stmt(sql, true).ok()?;
    let St::Query(query) = stmt.as_ref() else {
        return None;
    };
    let Se::Select(sel) = query.body.as_ref() else {
        return None;
    };
    if sel.selection.is_some()
        || sel.having.is_some()
        || sel.distinct.is_some()
        || query.order_by.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
    {
        return None;
    }
    let a::GroupByExpr::Expressions(groups, mods) = &sel.group_by else {
        return None;
    };
    let ([group], [], [projected, counted]) = (
        groups.as_slice(),
        mods.as_slice(),
        sel.projection.as_slice(),
    ) else {
        return None;
    };
    if ex::try_resolve_col(dp::strip_nested(group), &scope)? != left_key
        || ex::try_resolve_col(projection(projected)?, &scope)? != left_key
    {
        return None;
    }
    let E::Function(f) = projection(counted)? else {
        return None;
    };
    let op = dp::parse_agg_op(f)?;
    let PartialAggOp::CountExpr {
        expr_sql,
        distinct: false,
    } = &op
    else {
        return None;
    };
    let count_col = parse_single_expr(expr_sql).ok()?;
    let counted = ex::try_resolve_col(&count_col, &scope)?.checked_sub(l.cols.len())?;
    // A column used only by ON need not survive the scan. The filter still
    // binds against the full physical schema before projection.
    // JoinScan requires strictly increasing physical column indices.
    let mut right_columns = Vec::with_capacity(2);
    let mut input_cols = Vec::with_capacity(2);
    for (i, &physical) in r.scan.columns().iter().enumerate() {
        if i == right_key || i == counted {
            right_columns.push(physical);
            input_cols.push(r.cols.get(i)?.clone());
        }
    }
    // Count the original right expression, including NULL handling. COUNT(*)
    // counts the null-extended row and is deliberately ineligible.
    let output = GroupStage::compile(&cols, sql, &HashMap::new())
        .ok()??
        .cols()
        .to_vec();
    Some(OuterCountPlan {
        left_key,
        right_columns,
        right_filter: residual_on_sql.clone(),
        partial: FusedAggSpec {
            input_cols,
            where_sql: None,
            group_by_sql: vec![rk.clone()],
            agg_items: vec![PartialAggItem {
                out_name: output[1].name.clone(),
                op,
            }],
            col_prefix: String::new(),
        },
        output,
        post: None,
    })
}

// A parent grouped by the final count can consume completed groups directly.
// Do not feed partial counts to the parent: a foreign key may span all shards.
fn grouped_counts(input: &RelPlan, sql: &str) -> Option<OuterCountPlan> {
    let RelPlan::ReAlias {
        input,
        alias,
        col_aliases,
        scalar_group_key: None,
    } = input
    else {
        return None;
    };
    let RelPlan::ProjectFilterAggWindow {
        input,
        query_sql,
        scalar_subs,
    } = input.as_ref()
    else {
        return None;
    };
    if !scalar_subs.is_empty() {
        return None;
    }
    let mut plan = outer_count(input, query_sql)?;
    let derived = RelTable {
        cols: plan.output.clone(),
        rows: vec![],
    }
    .re_alias(alias, col_aliases)
    .ok()?;
    let (stmt, _) = dp::get_or_cache_stmt(sql, true).ok()?;
    let St::Query(query) = stmt.as_ref() else {
        return None;
    };
    let Se::Select(sel) = query.body.as_ref() else {
        return None;
    };
    let a::GroupByExpr::Expressions(groups, mods) = &sel.group_by else {
        return None;
    };
    let ([group], []) = (groups.as_slice(), mods.as_slice()) else {
        return None;
    };
    // Only stream a bounded histogram. An arbitrary parent could require a
    // DISTINCT set or GROUP_CONCAT accumulator proportional to the left side.
    let scope = derived.build_scope();
    if ex::try_resolve_col(dp::strip_nested(group), &scope)? != 1
        || sel.selection.is_some()
        || sel.having.is_some()
        || sel.distinct.is_some()
        || sel.projection.iter().any(|item| match projection(item) {
            Some(E::Function(f)) => !matches!(dp::parse_agg_op(f), Some(PartialAggOp::CountStar)),
            Some(e) => ex::try_resolve_col(e, &scope) != Some(1),
            None => true,
        })
        || query.order_by.as_ref().is_some_and(|order| {
            !matches!(&order.kind, a::OrderByKind::Expressions(exprs)
                if exprs.iter().all(|o| matches!(dp::strip_nested(&o.expr), E::Identifier(_) | E::CompoundIdentifier(_))))
        })
    {
        return None;
    }
    plan.post = Some(GroupStage::compile(&derived.cols, sql, &HashMap::new()).ok()??);
    Some(plan)
}

pub fn plan_project(input: &RelPlan, query_sql: &str) -> Option<PhysicalProject> {
    if !matches!(
        input,
        RelPlan::HashJoin {
            join_type: ShuffleJoinType::Left,
            ..
        } | RelPlan::ReAlias { .. }
    ) {
        return None;
    }
    if std::env::var_os("SIMPLEDB_OUTER_COUNT").as_deref() != Some(std::ffi::OsStr::new("off"))
        && let Some(plan) =
            outer_count(input, query_sql).or_else(|| grouped_counts(input, query_sql))
    {
        return Some(PhysicalProject::OuterCount(Box::new(plan)));
    }
    compound::plan(input, query_sql).map(|p| PhysicalProject::Compound(Box::new(p)))
}

pub(super) fn describe_project(input: &RelPlan, sql: &str, scalar_subs: bool) -> &'static str {
    if scalar_subs {
        return "[runtime: scalar dependencies]";
    }
    match plan_project(input, sql) {
        Some(PhysicalProject::OuterCount(p)) if p.post.is_some() => {
            "[LeftCount: unique key, shard counts -> merge -> stream final groups]"
        }
        Some(PhysicalProject::OuterCount(_)) => {
            "[LeftCount: unique key, shard counts -> merge -> zero fill]"
        }
        Some(PhysicalProject::Compound(_)) => {
            "[DualColocatedJoin: composite broadcast -> partial aggregate; check placement and build budget]"
        }
        None if matches!(
            input,
            RelPlan::HashJoin {
                join_type: ShuffleJoinType::Left,
                ..
            }
        ) =>
        {
            "[runtime join: left count disabled or uniqueness, predicates or grouping not proven]"
        }
        None => "",
    }
}
