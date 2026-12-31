//! Physical choices that require properties of a whole join subtree. The same
//! rules drive EXPLAIN and execution. A route change, transaction overlay or
//! refused resource reservation can still require the ordinary relational plan.
pub mod leaf;
use super::{batch::GroupStage, compound, *};
use crate::{
    cell_task::FusedAggSpec,
    partial_agg::{PartialAggItem, PartialAggOp},
};
use leaf::{extract_leaf, is_narrow_unsigned_int, is_signed_int};

pub enum PhysicalProject {
    EagerJoinAgg(Box<EagerJoinAggPlan>),
    Compound(Box<compound::CompoundPlan>),
}

/// Backward-compatible alias for `EagerJoinAggPlan`.
pub type OuterCountPlan = EagerJoinAggPlan;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EagerJoinProjItem {
    /// Project column index from the left leaf row directly.
    LeftCol(usize),
    /// Project finalized aggregate index from `partial.agg_items` directly.
    Agg(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EagerJoinKeyKind {
    /// Fast path: single signed integer equi-join key (`Datum::Int64`).
    SingleI64,
    /// General path: composite or non-i64 equi-join keys with per-key collations.
    Composite(Vec<Collation>),
}

pub struct EagerJoinAggPlan {
    pub join_type: ShuffleJoinType,
    /// Projected column indices in `left` matching `partial.group_by_sql` in order.
    pub left_keys: Vec<usize>,
    pub key_kind: EagerJoinKeyKind,
    /// Physical column indices to scan from `right` (strictly increasing).
    pub right_columns: Vec<usize>,
    /// Safe right-only filters pushed from `ON` (`LEFT`/`INNER`) or `WHERE` (`INNER`).
    pub right_filters: Vec<String>,
    /// Optional residual left-only `WHERE` predicate SQL evaluated on left rows.
    pub left_filter_sql: Option<String>,
    pub left_cols: Vec<RelCol>,
    /// Partial aggregation executed on right shards grouped by right equi-join keys.
    pub partial: FusedAggSpec,
    /// Collations for each item in `partial.agg_items` (for collation-aware `MIN`/`MAX`).
    pub agg_colls: Vec<Collation>,
    /// Empty-match defaults for `LEFT JOIN`: `COUNT(*)` -> `1`, `COUNT(r_col)` -> `0`,
    /// `SUM`/`AVG`/`MIN`/`MAX` -> `NULL`.
    pub left_unmatched_defaults: Vec<Datum>,
    /// Direct projection mapping when no post-agg expressions/HAVING/ORDER BY/LIMIT/DISTINCT exist.
    pub direct_proj: Option<Vec<EagerJoinProjItem>>,
    /// Post-aggregation query SQL over `post_select_cols` when `direct_proj` is `None`.
    pub post_select_sql: Option<String>,
    /// Input columns for `post_select_sql` (`__ej_l_*` ++ `__ej_agg_*`).
    pub post_select_cols: Vec<RelCol>,
    pub output: Vec<RelCol>,
    pub post: Option<GroupStage>,
}

fn projection(item: &Si) -> Option<&E> {
    match item {
        Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e, .. } => Some(dp::strip_nested(e)),
        _ => None,
    }
}

fn eager_key_compatible(
    a_dt: &DataType,
    a_coll: Collation,
    b_dt: &DataType,
    b_coll: Collation,
) -> bool {
    if is_signed_int(a_dt) && is_signed_int(b_dt) {
        return true;
    }
    if is_narrow_unsigned_int(a_dt) && is_narrow_unsigned_int(b_dt) {
        return true;
    }
    if matches!(a_dt, DataType::UnsignedBigInt) && matches!(b_dt, DataType::UnsignedBigInt) {
        return true;
    }
    if matches!(a_dt, DataType::Date) && matches!(b_dt, DataType::Date) {
        return true;
    }
    if matches!(a_dt, DataType::Timestamp) && matches!(b_dt, DataType::Timestamp) {
        return true;
    }
    if matches!(a_dt, DataType::Varchar(_) | DataType::Text)
        && matches!(b_dt, DataType::Varchar(_) | DataType::Text)
    {
        return a_coll == b_coll && a_coll != Collation::GbkChineseCi;
    }
    false
}

fn literal_compatible(c: &RelCol, lit: &E) -> bool {
    match dp::strip_nested(lit) {
        E::Value(v) => match &v.value {
            V::Number(s, _) => is_signed_int(&c.data_type) && s.parse::<i64>().is_ok(),
            V::SingleQuotedString(_) => {
                matches!(c.data_type, DataType::Text | DataType::Varchar(_))
            }
            V::Boolean(_) => matches!(c.data_type, DataType::Boolean),
            _ => false,
        },
        E::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => {
            matches!(dp::strip_nested(expr), E::Value(v) if matches!(&v.value, V::Number(s, _) if is_signed_int(&c.data_type) && s.parse::<i64>().is_ok()))
        }
        E::TypedString(ts) => {
            matches!(
                (&c.data_type, &ts.data_type),
                (DataType::Date, a::DataType::Date)
                    | (DataType::Timestamp, a::DataType::Timestamp(..))
            )
        }
        _ => false,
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
        E::UnaryOp {
            op: UnaryOperator::Not | UnaryOperator::BangNot,
            expr,
        } => safe_right_filter(expr, scope, left_len, right),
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
        E::Between {
            expr, low, high, ..
        } => col(expr)
            .is_some_and(|c| literal_compatible(c, low) && literal_compatible(c, high)),
        E::In {
            expr,
            target: a::InTarget::List(list),
            ..
        } if !list.is_empty() => col(expr).is_some_and(|c| list.iter().all(|v| literal_compatible(c, v))),
        E::BinaryOp {
            left,
            op: Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq,
            right: rhs,
        } => {
            let compatible = |e: &E, lit: &E| col(e).is_some_and(|c| literal_compatible(c, lit));
            compatible(left, rhs) || compatible(rhs, left)
        }
        _ => false,
    }
}

fn expr_only_touches_left(expr: &E, scope: &RowScope, left_len: usize) -> bool {
    let mut ok = true;
    let mut seen_col = false;
    let _ = visit_expressions(expr, |sub| {
        if matches!(sub, E::Identifier(_) | E::CompoundIdentifier(_)) {
            match ex::try_resolve_col(sub, scope) {
                Some(ci) if ci < left_len => {
                    seen_col = true;
                }
                _ => {
                    ok = false;
                    return Break(());
                }
            }
        }
        Continue(())
    });
    ok && seen_col
}

/// Collect every right-side projected column index referenced in `expr`.
/// Returns `None` if ANY column reference fails to resolve strictly into `right` (`>= left_len`).
fn collect_right_expr_cols(
    expr: &E,
    scope: &RowScope,
    left_len: usize,
    out: &mut Vec<usize>,
) -> Option<()> {
    let mut ok = true;
    let _ = visit_expressions(expr, |sub| {
        if matches!(sub, E::Identifier(_) | E::CompoundIdentifier(_)) {
            match ex::try_resolve_col(sub, scope).and_then(|ci| ci.checked_sub(left_len)) {
                Some(ri) => {
                    if !out.contains(&ri) {
                        out.push(ri);
                    }
                }
                None => {
                    ok = false;
                    return Break(());
                }
            }
        }
        Continue(())
    });
    ok.then_some(())
}

/// True iff `expr` MUST evaluate to `NULL` when every column belonging to `right` (`>= left_len`)
/// is `NULL`. Used on `LEFT JOIN` to prove empty-match defaults (`COUNT(e)=0`, `SUM/AVG/MIN/MAX(e)=NULL`).
fn right_expr_is_strictly_null_on_empty(expr: &E, scope: &RowScope, left_len: usize) -> bool {
    match dp::strip_nested(expr) {
        E::Identifier(_) | E::CompoundIdentifier(_) => ex::try_resolve_col(expr, scope)
            .is_some_and(|ci| ci >= left_len),
        E::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus | UnaryOperator::BitwiseNot,
            expr,
        }
        | E::Cast { expr, .. }
        | E::Collate { expr, .. }
        | E::Floor { expr, .. }
        | E::Ceil { expr, .. }
        | E::Trim { expr, .. }
        | E::Substring { expr, .. } => right_expr_is_strictly_null_on_empty(expr, scope, left_len),
        E::BinaryOp {
            left,
            op:
                Op::Plus
                | Op::Minus
                | Op::Multiply
                | Op::Divide
                | Op::Modulo
                | Op::MyIntegerDivide
                | Op::StringConcat,
            right,
        } => {
            right_expr_is_strictly_null_on_empty(left, scope, left_len)
                || right_expr_is_strictly_null_on_empty(right, scope, left_len)
        }
        _ => false,
    }
}

fn is_decomposable_eager_op(op: &PartialAggOp) -> bool {
    matches!(
        op,
        PartialAggOp::CountStar
            | PartialAggOp::CountExpr {
                distinct: false,
                ..
            }
            | PartialAggOp::Sum {
                distinct: false,
                ..
            }
            | PartialAggOp::Avg {
                distinct: false,
                ..
            }
            | PartialAggOp::Min { .. }
            | PartialAggOp::Max { .. }
    )
}

fn unmatched_left_default(op: &PartialAggOp) -> Datum {
    match op {
        PartialAggOp::CountStar => Datum::Int64(1),
        PartialAggOp::CountExpr { .. } => Datum::Int64(0),
        _ => Datum::Null,
    }
}

fn agg_output_type(op: &PartialAggOp, expr_col: Option<&RelCol>) -> DataType {
    match op {
        PartialAggOp::CountStar | PartialAggOp::CountExpr { .. } => DataType::BigInt,
        PartialAggOp::Sum { .. } | PartialAggOp::Avg { .. } => DataType::Decimal {
            precision: 38,
            scale: 10,
        },
        PartialAggOp::Min { .. } | PartialAggOp::Max { .. } => {
            expr_col.map_or(DataType::Text, |c| c.data_type.clone())
        }
        _ => DataType::Text,
    }
}

fn validate_and_register_agg(
    f: &a::Function,
    join_type: ShuffleJoinType,
    scope: &RowScope,
    left_len: usize,
    needed_r_proj: &mut Vec<usize>,
    agg_ops: &mut Vec<PartialAggOp>,
) -> Option<usize> {
    let op = dp::parse_agg_op(f)?;
    if !is_decomposable_eager_op(&op) {
        return None;
    }
    if let Some(expr_sql) = op.expr_sql() {
        let arg_e = parse_single_expr(expr_sql).ok()?;
        if !ex::is_deterministic_expr(&arg_e) || expr_contains_any_subquery_pub(arg_e.as_ref()) {
            return None;
        }
        // Reject nested aggregate functions inside aggregate arguments.
        let mut nested_agg = false;
        let _ = visit_expressions(arg_e.as_ref(), |sub| {
            if let E::Function(inner_f) = sub
                && dp::parse_agg_op(inner_f).is_some()
            {
                nested_agg = true;
                Break(())
            } else {
                Continue(())
            }
        });
        if nested_agg {
            return None;
        }
        collect_right_expr_cols(&arg_e, scope, left_len, needed_r_proj)?;
        if join_type == ShuffleJoinType::Left
            && !right_expr_is_strictly_null_on_empty(&arg_e, scope, left_len)
        {
            return None;
        }
    }
    if let Some(pos) = agg_ops.iter().position(|existing| existing == &op) {
        return Some(pos);
    }
    let idx = agg_ops.len();
    agg_ops.push(op);
    Some(idx)
}

fn fresh_eager_prefix(left_cols: &[RelCol], right_cols: &[RelCol]) -> String {
    let mut pfx = "__ej_".to_owned();
    let mut n = 0usize;
    while left_cols
        .iter()
        .chain(right_cols)
        .any(|c| c.name.to_ascii_lowercase().starts_with(&pfx))
    {
        n += 1;
        pfx = format!("__ej{n}_");
    }
    pfx
}

#[allow(clippy::too_many_arguments)]
fn rewrite_post_expr(
    e: &mut E,
    join_type: ShuffleJoinType,
    scope: &RowScope,
    left_len: usize,
    pfx: &str,
    allow_synth: bool,
    needed_r_proj: &mut Vec<usize>,
    agg_ops: &mut Vec<PartialAggOp>,
) -> Option<()> {
    let mut failed = false;
    // Custom top-down walk so we replace aggregate calls before recursing into their args.
    #[allow(clippy::too_many_arguments)]
    fn walk(
        e: &mut E,
        join_type: ShuffleJoinType,
        scope: &RowScope,
        left_len: usize,
        pfx: &str,
        allow_synth: bool,
        needed_r_proj: &mut Vec<usize>,
        agg_ops: &mut Vec<PartialAggOp>,
        failed: &mut bool,
    ) {
        if *failed {
            return;
        }
        match e {
            E::Identifier(id) if allow_synth && id.value.starts_with(pfx) => {}
            E::Function(f) => {
                if let Some(idx) = validate_and_register_agg(
                    f,
                    join_type,
                    scope,
                    left_len,
                    needed_r_proj,
                    agg_ops,
                ) {
                    *e = E::Identifier(a::Ident::new(format!("{pfx}agg_{idx}")));
                    return;
                }
                if dp::parse_agg_op(f).is_some() || f.over.is_some() || f.filter.is_some() {
                    *failed = true;
                    return;
                }
                let a::FunctionArguments::List(l) = &mut f.args else {
                    *failed = true;
                    return;
                };
                for arg in &mut l.args {
                    if let a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(ae)) = arg {
                        walk(ae, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
                    } else {
                        *failed = true;
                        return;
                    }
                }
            }
            E::Identifier(_) | E::CompoundIdentifier(_) => {
                if let Some(ci) = ex::try_resolve_col(e, scope)
                    && ci < left_len
                {
                    *e = E::Identifier(a::Ident::new(format!("{pfx}l_{ci}")));
                } else {
                    *failed = true;
                }
            }
            E::Nested(i)
            | E::UnaryOp { expr: i, .. }
            | E::Cast { expr: i, .. }
            | E::Collate { expr: i, .. }
            | E::IsNull(i)
            | E::IsNotNull(i)
            | E::IsTrue(i)
            | E::IsFalse(i)
            | E::Floor { expr: i, .. }
            | E::Ceil { expr: i, .. } => {
                walk(i, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
            }
            E::BinaryOp { left, right, .. } => {
                walk(left, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
                walk(right, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
            }
            E::Between {
                expr, low, high, ..
            } => {
                walk(expr, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
                walk(low, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
                walk(high, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
            }
            E::Like { expr, pattern, .. }
            | E::ILike { expr, pattern, .. }
            | E::RLike { expr, pattern, .. } => {
                walk(expr, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
                walk(pattern, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
            }
            E::In {
                expr,
                target: a::InTarget::List(list),
                ..
            } => {
                walk(expr, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
                for item in list {
                    walk(item, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
                }
            }
            E::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(o) = operand.as_deref_mut() {
                    walk(o, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
                }
                for cw in conditions.iter_mut() {
                    walk(&mut cw.condition, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
                    walk(&mut cw.result, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
                }
                if let Some(er) = else_result.as_deref_mut() {
                    walk(er, join_type, scope, left_len, pfx, allow_synth, needed_r_proj, agg_ops, failed);
                }
            }
            E::Value(_) | E::TypedString(_) => {}
            _ => *failed = true,
        }
    }
    walk(
        e,
        join_type,
        scope,
        left_len,
        pfx,
        allow_synth,
        needed_r_proj,
        agg_ops,
        &mut failed,
    );
    (!failed).then_some(())
}

fn eager_join_agg(input: &RelPlan, sql: &str) -> Option<EagerJoinAggPlan> {
    let RelPlan::HashJoin {
        left,
        right,
        join_type: join_type @ (ShuffleJoinType::Left | ShuffleJoinType::Inner),
        equi_pairs_sql,
        residual_on_sql,
    } = input
    else {
        return None;
    };
    if equi_pairs_sql.is_empty() {
        return None;
    }
    let (l, r) = (extract_leaf(left)?, extract_leaf(right)?);
    let (l_scope, r_scope) = (l.scope(), r.scope());
    let mut left_keys = Vec::with_capacity(equi_pairs_sql.len());
    let mut right_key_proj = Vec::with_capacity(equi_pairs_sql.len());
    let mut key_colls = Vec::with_capacity(equi_pairs_sql.len());
    let mut all_signed_int = true;
    for (lk, rk) in equi_pairs_sql {
        let l_expr = parse_single_expr(lk).ok()?;
        let r_expr = parse_single_expr(rk).ok()?;
        let li = ex::try_resolve_col(&l_expr, &l_scope)?;
        let ri = ex::try_resolve_col(&r_expr, &r_scope)?;
        let lc = l.cols.get(li)?;
        let rc = r.cols.get(ri)?;
        let l_coll = ex::expr_collation(&l_expr, &l_scope);
        let r_coll = ex::expr_collation(&r_expr, &r_scope);
        if !eager_key_compatible(&lc.data_type, l_coll, &rc.data_type, r_coll) {
            return None;
        }
        all_signed_int &= is_signed_int(&lc.data_type) && is_signed_int(&rc.data_type);
        left_keys.push(li);
        right_key_proj.push(ri);
        key_colls.push(l_coll);
    }
    let key_kind = if left_keys.len() == 1 && all_signed_int {
        EagerJoinKeyKind::SingleI64
    } else {
        EagerJoinKeyKind::Composite(key_colls)
    };

    let cols = [l.cols, r.cols].concat();
    let scope = RelTable {
        cols: cols.clone(),
        rows: vec![],
    }
    .build_scope();
    let (stmt, _) = dp::get_or_cache_stmt(sql, true).ok()?;
    let St::Query(query) = stmt.as_ref() else {
        return None;
    };
    let Se::Select(sel) = query.body.as_ref() else {
        return None;
    };
    if crate::window::projection_has_window(&sel.projection)
        || expr_contains_any_subquery_pub(query.as_ref())
    {
        return None;
    }
    let a::GroupByExpr::Expressions(groups, mods) = &sel.group_by else {
        return None;
    };
    if groups.is_empty() || !mods.is_empty() {
        return None;
    }
    // Every GROUP BY expression must resolve strictly to a left-side column without
    // collation override, and the grouped left columns must cover a global unique PK of `l`.
    let mut group_left_cols = Vec::with_capacity(groups.len());
    for g in groups {
        let stripped = dp::strip_nested(g);
        let ci = ex::try_resolve_col(stripped, &scope)?;
        if ci >= l.cols.len() || ex::expr_collation(stripped, &scope) != l.cols[ci].collation {
            return None;
        }
        if !group_left_cols.contains(&ci) {
            group_left_cols.push(ci);
        }
    }
    if !l.global_primary_key_covered(&group_left_cols) {
        return None;
    }

    // Partition residual ON / WHERE predicates safely into right-shard filters and left filters.
    let mut right_filters = Vec::new();
    let mut left_filter_terms = Vec::new();
    if let Some(on) = residual_on_sql {
        let on_e = parse_single_expr(on).ok()?;
        if safe_right_filter(&on_e, &scope, l.cols.len(), r.cols) {
            right_filters.push(on.clone());
        } else if *join_type == ShuffleJoinType::Inner
            && expr_only_touches_left(&on_e, &scope, l.cols.len())
            && ex::is_deterministic_expr(&on_e)
        {
            left_filter_terms.push((*on_e).clone());
        } else {
            return None;
        }
    }
    if let Some(w) = &sel.selection {
        let mut where_conjs = Vec::new();
        collect_and_conjuncts_norm(w, &mut where_conjs);
        for cj in where_conjs {
            if expr_only_touches_left(&cj, &scope, l.cols.len()) && ex::is_deterministic_expr(&cj) {
                left_filter_terms.push(cj);
            } else if *join_type == ShuffleJoinType::Inner
                && safe_right_filter(&cj, &scope, l.cols.len(), r.cols)
            {
                right_filters.push(fmt_sql(&cj));
            } else {
                return None;
            }
        }
    }
    let left_filter_sql = combine_and(left_filter_terms).map(|e| fmt_sql(&e));

    // Try fast direct-projection path first (no HAVING/DISTINCT/ORDER BY/LIMIT/post-agg exprs).
    let mut needed_r_proj = right_key_proj.clone();
    let mut agg_ops: Vec<PartialAggOp> = Vec::new();
    let mut direct_proj = None;
    let mut post_select_sql = None;
    let mut post_select_cols = Vec::new();
    let mut post_pfx = None;

    let simple_shape = sel.having.is_none()
        && sel.distinct.is_none()
        && query.order_by.is_none()
        && query.limit_clause.is_none()
        && query.fetch.is_none();
    if simple_shape {
        let mut cand_needed = right_key_proj.clone();
        let mut cand_ops = Vec::new();
        let mut slots = Vec::with_capacity(sel.projection.len());
        let mut all_direct = true;
        for item in &sel.projection {
            let Some(expr) = projection(item) else {
                all_direct = false;
                break;
            };
            if let E::Function(f) = expr {
                if let Some(ai) = validate_and_register_agg(
                    f,
                    *join_type,
                    &scope,
                    l.cols.len(),
                    &mut cand_needed,
                    &mut cand_ops,
                ) {
                    slots.push(EagerJoinProjItem::Agg(ai));
                    continue;
                }
                all_direct = false;
                break;
            }
            if let Some(ci) = ex::try_resolve_col(expr, &scope)
                && ci < l.cols.len()
            {
                slots.push(EagerJoinProjItem::LeftCol(ci));
            } else {
                all_direct = false;
                break;
            }
        }
        if all_direct && !cand_ops.is_empty() {
            needed_r_proj = cand_needed;
            agg_ops = cand_ops;
            direct_proj = Some(slots);
        }
    }

    if direct_proj.is_none() {
        let pfx = fresh_eager_prefix(l.cols, r.cols);
        let mut post_q = query.clone();
        let Se::Select(post_sel) = post_q.body.as_mut() else {
            return None;
        };
        post_sel.selection = None;
        post_sel.group_by = a::GroupByExpr::Expressions(Vec::new(), Vec::new());
        let mut alias_exprs: HashMap<String, Option<E>> = HashMap::new();
        let mut explicit_aliases: HashSet<String> = HashSet::new();
        for item in &mut post_sel.projection {
            match item {
                Si::UnnamedExpr(e) => {
                    if !ex::is_deterministic_expr(e) {
                        return None;
                    }
                    let orig = match &*e {
                        E::Identifier(id) => id.value.clone(),
                        E::CompoundIdentifier(ids) => {
                            ids.last().map_or_else(|| fmt_sql(e), |i| i.value.clone())
                        }
                        _ => fmt_sql(e),
                    };
                    rewrite_post_expr(
                        e,
                        *join_type,
                        &scope,
                        l.cols.len(),
                        &pfx,
                        false,
                        &mut needed_r_proj,
                        &mut agg_ops,
                    )?;
                    let low = orig.to_ascii_lowercase();
                    alias_exprs
                        .entry(low)
                        .and_modify(|v| *v = None)
                        .or_insert_with(|| Some(e.clone()));
                    *item = Si::ExprWithAlias {
                        expr: e.clone(),
                        alias: a::Ident::with_quote('`', orig),
                    };
                }
                Si::ExprWithAlias { expr, alias } => {
                    if !ex::is_deterministic_expr(expr) {
                        return None;
                    }
                    rewrite_post_expr(
                        expr,
                        *join_type,
                        &scope,
                        l.cols.len(),
                        &pfx,
                        false,
                        &mut needed_r_proj,
                        &mut agg_ops,
                    )?;
                    let low = alias.value.to_ascii_lowercase();
                    explicit_aliases.insert(low.clone());
                    alias_exprs
                        .entry(low)
                        .and_modify(|v| *v = None)
                        .or_insert_with(|| Some(expr.clone()));
                }
                _ => return None,
            }
        }
        if let Some(mut h) = post_sel.having.take() {
            if !ex::is_deterministic_expr(&h) {
                return None;
            }
            // Expand unambiguous SELECT aliases in HAVING before rewriting remaining column refs.
            let _: std::ops::ControlFlow<()> = sqlparser::ast::visit_expressions_mut(&mut h, |sub| {
                let low = match &*sub {
                    E::Identifier(id) if ex::try_resolve_col(&*sub, &scope).is_none() => {
                        Some(id.value.to_ascii_lowercase())
                    }
                    _ => None,
                };
                if let Some(low) = low
                    && let Some(Some(repl)) = alias_exprs.get(&low)
                {
                    *sub = match repl {
                        E::Identifier(_) => repl.clone(),
                        _ => E::Nested(Box::new(repl.clone())),
                    };
                }
                Continue(())
            });
            // Remaining unrewritten refs in HAVING (ignoring synthetic `{pfx}*` already expanded):
            rewrite_post_expr(
                &mut h,
                *join_type,
                &scope,
                l.cols.len(),
                &pfx,
                true,
                &mut needed_r_proj,
                &mut agg_ops,
            )?;
            post_sel.selection = Some(h);
        }
        if let Some(ref mut ob) = post_q.order_by {
            let a::OrderByKind::Expressions(es) = &mut ob.kind else {
                return None;
            };
            for o in es {
                if let E::Identifier(id) = dp::strip_nested(&o.expr) {
                    let low = id.value.to_ascii_lowercase();
                    if explicit_aliases.contains(&low)
                        && alias_exprs.get(&low).is_some_and(Option::is_some)
                    {
                        continue;
                    }
                }
                if !ex::is_deterministic_expr(&o.expr) {
                    return None;
                }
                rewrite_post_expr(
                    &mut o.expr,
                    *join_type,
                    &scope,
                    l.cols.len(),
                    &pfx,
                    false,
                    &mut needed_r_proj,
                    &mut agg_ops,
                )?;
            }
        }
        if agg_ops.is_empty() {
            return None;
        }
        for (i, c) in l.cols.iter().enumerate() {
            post_select_cols.push(RelCol {
                alias: None,
                name: format!("{pfx}l_{i}"),
                data_type: c.data_type.clone(),
                collation: c.collation,
            });
        }
        post_pfx = Some(pfx);
        post_select_sql = Some(fmt_sql(&St::Query(post_q)));
    }

    if agg_ops.is_empty() {
        return None;
    }

    // Build minimal strictly-increasing physical column projection for right shard scan.
    let mut right_columns = Vec::with_capacity(needed_r_proj.len());
    let mut input_cols = Vec::with_capacity(needed_r_proj.len());
    for (i, &physical) in r.scan.columns().iter().enumerate() {
        if needed_r_proj.contains(&i) {
            right_columns.push(physical);
            input_cols.push(r.cols.get(i)?.clone());
        }
    }
    let r_partial_scope = RelTable {
        cols: input_cols.clone(),
        rows: vec![],
    }
    .build_scope();
    let group_by_sql: Vec<String> = equi_pairs_sql.iter().map(|(_, rk)| rk.clone()).collect();
    for gsql in &group_by_sql {
        let ge = parse_single_expr(gsql).ok()?;
        ex::try_resolve_col(&ge, &r_partial_scope)?;
    }

    let mut agg_items = Vec::with_capacity(agg_ops.len());
    let mut agg_colls = Vec::with_capacity(agg_ops.len());
    let mut left_unmatched_defaults = Vec::with_capacity(agg_ops.len());
    for (idx, op) in agg_ops.into_iter().enumerate() {
        let (coll, expr_col) = if let Some(expr_sql) = op.expr_sql() {
            let ae = parse_single_expr(expr_sql).ok()?;
            // Confirm every column reference in `expr_sql` resolves inside `r_partial_scope`.
            let mut ok = true;
            let _ = visit_expressions(ae.as_ref(), |sub| {
                if matches!(sub, E::Identifier(_) | E::CompoundIdentifier(_))
                    && ex::try_resolve_col(sub, &r_partial_scope).is_none()
                {
                    ok = false;
                    Break(())
                } else {
                    Continue(())
                }
            });
            if !ok {
                return None;
            }
            let c = ex::expr_collation(&ae, &r_partial_scope);
            let col = ex::try_resolve_col(&ae, &r_partial_scope)
                .and_then(|ci| input_cols.get(ci));
            (c, col)
        } else {
            (Collation::Utf8mb4Bin, None)
        };
        if let Some(ref pfx) = post_pfx {
            post_select_cols.push(RelCol {
                alias: None,
                name: format!("{pfx}agg_{idx}"),
                data_type: agg_output_type(&op, expr_col),
                collation: coll,
            });
        }
        left_unmatched_defaults.push(unmatched_left_default(&op));
        agg_colls.push(coll);
        agg_items.push(PartialAggItem {
            out_name: format!("__agg_{idx}"),
            op,
        });
    }

    let output = GroupStage::compile(&cols, sql, &HashMap::new())
        .ok()??
        .cols()
        .to_vec();
    Some(EagerJoinAggPlan {
        join_type: *join_type,
        left_keys,
        key_kind,
        right_columns,
        right_filters,
        left_filter_sql,
        left_cols: l.cols.to_vec(),
        partial: FusedAggSpec {
            input_cols,
            where_sql: None,
            group_by_sql,
            agg_items,
            col_prefix: String::new(),
        },
        agg_colls,
        left_unmatched_defaults,
        direct_proj,
        post_select_sql,
        post_select_cols,
        output,
        post: None,
    })
}

// A parent grouped by outputs of an eager-join aggregate (such as TPC-H Q13's
// 2-level histogram or multi-column grouped rollups) can consume completed inner
// groups directly without materializing the intermediate table.
fn grouped_eager_join_agg(input: &RelPlan, sql: &str) -> Option<EagerJoinAggPlan> {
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
    let mut plan = eager_join_agg(input, query_sql)?;
    plan.direct_proj.as_ref()?;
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
    if groups.is_empty() || !mods.is_empty() {
        return None;
    }
    // Only stream bounded O(1)-state aggregates (COUNT/SUM/AVG/MIN/MAX without DISTINCT/GROUP_CONCAT).
    let scope = derived.build_scope();
    if sel.having.is_some()
        || sel.distinct.is_some()
        || crate::window::projection_has_window(&sel.projection)
        || expr_contains_any_subquery_pub(query.as_ref())
        || groups
            .iter()
            .any(|g| ex::try_resolve_col(dp::strip_nested(g), &scope).is_none())
        || sel.projection.iter().any(|item| match projection(item) {
            Some(E::Function(f)) => !dp::parse_agg_op(f).is_some_and(|op| is_decomposable_eager_op(&op)),
            Some(e) => ex::try_resolve_col(e, &scope).is_none(),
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

fn eager_join_agg_enabled() -> bool {
    std::env::var_os("SIMPLEDB_OUTER_COUNT").as_deref() != Some(std::ffi::OsStr::new("off"))
        && std::env::var_os("SIMPLEDB_EAGER_JOIN_AGG").as_deref()
            != Some(std::ffi::OsStr::new("off"))
}

pub fn plan_project(input: &RelPlan, query_sql: &str) -> Option<PhysicalProject> {
    if !matches!(
        input,
        RelPlan::HashJoin {
            join_type: ShuffleJoinType::Left | ShuffleJoinType::Inner,
            ..
        } | RelPlan::ReAlias { .. }
    ) {
        return None;
    }
    if eager_join_agg_enabled()
        && let Some(plan) =
            eager_join_agg(input, query_sql).or_else(|| grouped_eager_join_agg(input, query_sql))
    {
        return Some(PhysicalProject::EagerJoinAgg(Box::new(plan)));
    }
    compound::plan(input, query_sql).map(|p| PhysicalProject::Compound(Box::new(p)))
}

pub(super) fn describe_project(input: &RelPlan, sql: &str, scalar_subs: bool) -> &'static str {
    if scalar_subs {
        return "[runtime: scalar dependencies]";
    }
    match plan_project(input, sql) {
        Some(PhysicalProject::EagerJoinAgg(p)) if p.post.is_some() => {
            "[EagerJoinAgg: unique key, shard partial agg -> merge -> stream final groups]"
        }
        Some(PhysicalProject::EagerJoinAgg(p)) if p.join_type == ShuffleJoinType::Left => {
            "[EagerJoinAgg: left unique key, shard partial agg -> merge -> default fill]"
        }
        Some(PhysicalProject::EagerJoinAgg(_)) => {
            "[EagerJoinAgg: inner unique key, shard partial agg -> merge -> probe]"
        }
        Some(PhysicalProject::Compound(p)) if p.header.is_some() && p.agg.is_some() => {
            "[CompoundPushdown: broadcast -> colocated join -> partial aggregate]"
        }
        Some(PhysicalProject::Compound(p)) if p.header.is_some() => {
            "[CompoundPushdown: broadcast -> colocated join]"
        }
        Some(PhysicalProject::Compound(_)) => {
            "[CompoundPushdown: broadcast -> partial aggregate]"
        }
        None if matches!(
            input,
            RelPlan::HashJoin {
                join_type: ShuffleJoinType::Left,
                ..
            }
        ) =>
        {
            "[runtime join: eager join agg disabled or uniqueness, predicates or grouping not proven]"
        }
        None => "",
    }
}
