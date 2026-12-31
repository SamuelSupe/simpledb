use super::*;

// Extract only necessary predicates. Retain the OR for exact rechecking, including NULL.
pub(super) fn common_terms(e: &E) -> Vec<E> {
    let E::BinaryOp { left, op: Op::Or, right } = dp::strip_nested(e) else {
        return vec![];
    };
    fn arm(e: &E) -> Vec<E> {
        if matches!(dp::strip_nested(e), E::BinaryOp { op: Op::Or, .. }) {
            return common_terms(e);
        }
        let mut terms = vec![];
        collect_and_conjuncts_norm(e, &mut terms);
        terms
    }
    let rhs = arm(right);
    arm(left)
        .into_iter()
        .filter(|x| ex::is_deterministic_expr(x) && rhs.contains(x))
        .collect()
}

// A single-table condition implied by *each* arm is safe as an additional
// filter. Keep the original predicate to enforce pairwise dependencies.
pub(super) fn local_or(e: &E, alias: &str, aliases: &HashSet<String>, owners: &HashMap<String, Vec<String>>) -> Option<E> {
    let E::BinaryOp { left, op: Op::Or, right } = dp::strip_nested(e) else {
        return None;
    };
    let arm = |term: &E| {
        let mut terms = Vec::new();
        collect_and_conjuncts_norm(term, &mut terms);
        combine_and(
            terms
                .into_iter()
                .filter_map(|t| {
                    let (refs, ambig) = expr_referenced_aliases(&t, aliases, owners, false);
                    if !ambig && refs.len() == 1 && refs.contains(alias) {
                        Some(t)
                    } else {
                        local_or(&t, alias, aliases, owners)
                    }
                })
                .collect(),
        )
    };
    Some(E::BinaryOp {
        left: Box::new(arm(left)?),
        op: Op::Or,
        right: Box::new(arm(right)?),
    })
}

// Stay within a comma-separated inner block. Keep the original order for unqualified
// wildcards, where the output layout itself is part of the query contract.
#[allow(clippy::too_many_arguments)]
pub(super) fn join_graph(
    factors: &mut Vec<(String, RelPlan)>,
    ops: &mut Vec<Jo>,
    residual: &mut Vec<E>,
    owners: &HashMap<String, Vec<String>>,
    aliases: &HashSet<String>,
    unknown: bool,
    scores: &[usize],
    reorder: bool,
) {
    if ops.is_empty() || !ops.iter().all(|op| matches!(op, Jo::CrossJoin(a::JoinConstraint::None))) {
        return;
    }
    let owner = |e: &E| {
        let (refs, ambig) = expr_referenced_aliases(e, aliases, owners, unknown);
        if ambig || refs.len() != 1 || !matches!(dp::strip_nested(e), E::Identifier(_) | E::CompoundIdentifier(_)) {
            return None;
        }
        factors.iter().position(|(al, _)| refs.contains(al))
    };
    let key = |index: usize, e: &E| {
        let Some(name) = dp::col_id_bare(e) else { return false };
        if let RelPlan::Leaf { plan, .. } = &factors[index].1
            && let DistributedPlan::DistributedSelect { meta, .. } = plan.as_ref()
        {
            return meta.schema.primary_key.len() == 1 && ieq(&meta.schema.primary_key[0], &name);
        }
        false
    };
    let mut edges = vec![];
    residual.retain(|e| {
        if let E::BinaryOp { left, op: Op::Eq, right } = dp::strip_nested(e)
            && let (Some(l), Some(r)) = (owner(left), owner(right))
            && l != r
        {
            edges.push((l, r, key(l, left) || key(r, right), e.clone()));
            false
        } else {
            true
        }
    });
    if edges.is_empty() {
        return;
    }
    let mut done = vec![false; factors.len()];
    let mut remaining: Vec<_> = std::mem::take(factors).into_iter().enumerate().collect();
    ops.clear();
    while !remaining.is_empty() {
        let pos = if reorder {
            remaining
                .iter()
                .enumerate()
                .max_by_key(|(p, (i, _))| {
                    let mut links = 0;
                    let mut unique = false;
                    for (l, r, pk, _) in &edges {
                        if (l == i && done[*r]) || (r == i && done[*l]) {
                            links += 1;
                            unique |= *pk;
                        }
                    }
                    // A PK edge bounds fanout. Joining two foreign keys first can
                    // multiply every supplier by every customer in the same region.
                    (links > 0, unique, scores[*i], links, std::cmp::Reverse(*p))
                })
                .unwrap()
                .0
        } else {
            0
        };
        let (idx, factor) = remaining.remove(pos);
        done[idx] = true;
        if !factors.is_empty() {
            let mut terms = vec![];
            edges.retain(|(l, r, _, e)| {
                if done[*l] && done[*r] {
                    terms.push(e.clone());
                    false
                } else {
                    true
                }
            });
            ops.push(match combine_and(terms) {
                Some(pred) => Jo::Inner(On(pred)),
                None => Jo::CrossJoin(a::JoinConstraint::None),
            });
        }
        factors.push(factor);
    }
}

// A scalar aggregate without GROUP BY has one value per outer key. A missing group
// supplies NULL (or 0 for COUNT, handled via outer COALESCE), so it starts as a LEFT
// join and is promoted to INNER by the universal null-rejection pass whenever safe.
pub(super) struct ScalarJoin {
    pub alias: String,
    /// `(outer_key_expr, qualified_group_out_col, inner_group_expr, exact_domain)`.
    pub keys: Vec<(E, String, E, bool)>,
    pub plan: RelPlan,
    pub join_type: ShuffleJoinType,
}

fn is_any_agg_fn_name(name: &a::ObjectName) -> bool {
    matches!(
        object_name_last(name).to_ascii_uppercase().as_str(),
        "COUNT"
            | "SUM"
            | "AVG"
            | "MIN"
            | "MAX"
            | "GROUP_CONCAT"
            | "BIT_AND"
            | "BIT_OR"
            | "BIT_XOR"
            | "STD"
            | "STDDEV"
            | "STDDEV_POP"
            | "STDDEV_SAMP"
            | "VAR_POP"
            | "VAR_SAMP"
            | "VARIANCE"
            | "JSON_ARRAYAGG"
            | "JSON_OBJECTAGG"
    )
}

fn is_supported_scalar_agg(f: &a::Function) -> Option<bool> {
    use crate::partial_agg::PartialAggOp as Ao;
    match dp::parse_agg_op(f)? {
        Ao::CountStar | Ao::CountExpr { .. } => Some(true),
        Ao::Sum { .. } | Ao::Avg { .. } | Ao::Min { .. } | Ao::Max { .. } => Some(false),
        _ => None,
    }
}

fn contains_any_agg(e: &E) -> bool {
    visit_expressions(e, |sub| {
        if let E::Function(f) = sub
            && is_any_agg_fn_name(&f.name)
        {
            Break(())
        } else {
            Continue(())
        }
    })
    .is_break()
}

fn is_strict_null_scalar_fn(name: &str) -> bool {
    matches!(
        name,
        "ABS"
            | "ROUND"
            | "FLOOR"
            | "CEIL"
            | "CEILING"
            | "TRUNCATE"
            | "SIGN"
            | "SQRT"
            | "LN"
            | "LOG"
            | "LOG10"
            | "LOG2"
            | "EXP"
            | "POWER"
            | "POW"
            | "MOD"
            | "LOWER"
            | "LCASE"
            | "UPPER"
            | "UCASE"
            | "TRIM"
            | "LTRIM"
            | "RTRIM"
            | "LENGTH"
            | "CHAR_LENGTH"
            | "CHARACTER_LENGTH"
            | "OCTET_LENGTH"
            | "BIT_LENGTH"
            | "REVERSE"
            | "SUBSTR"
            | "SUBSTRING"
            | "LEFT"
            | "RIGHT"
            | "LOCATE"
            | "INSTR"
            | "REPLACE"
            | "CONCAT"
            | "LPAD"
            | "RPAD"
            | "REPEAT"
            | "YEAR"
            | "MONTH"
            | "DAY"
            | "DAYOFMONTH"
            | "DAYOFWEEK"
            | "DAYOFYEAR"
            | "HOUR"
            | "MINUTE"
            | "SECOND"
            | "DATE"
            | "TIME"
            | "DATE_ADD"
            | "DATE_SUB"
            | "DATEDIFF"
            | "TIMESTAMPDIFF"
            | "UNIX_TIMESTAMP"
            | "FROM_UNIXTIME"
            | "HEX"
            | "UNHEX"
            | "MD5"
            | "SHA"
            | "SHA1"
            | "SHA2"
            | "TO_BASE64"
            | "FROM_BASE64"
    )
}

/// True iff `expr` MUST evaluate to SQL `NULL` whenever every column belonging
/// to any alias in `null_aliases` is `NULL`.
pub(super) fn is_strictly_null_expr(
    e: &E,
    null_aliases: &HashSet<String>,
    col_owners: &HashMap<String, Vec<String>>,
    has_unknown_factor: bool,
) -> bool {
    match dp::strip_nested(e) {
        E::CompoundIdentifier(parts) if parts.len() >= 2 => {
            let q = ident_name(&parts[parts.len() - 2]).to_ascii_lowercase();
            null_aliases.contains(&q)
        }
        E::Identifier(id) if !has_unknown_factor => col_owners
            .get(&ident_name(id).to_ascii_lowercase())
            .is_some_and(|owners| owners.len() == 1 && null_aliases.contains(&owners[0])),
        E::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus | UnaryOperator::BitwiseNot,
            expr,
        }
        | E::Cast { expr, .. }
        | E::Collate { expr, .. }
        | E::Floor { expr, .. }
        | E::Ceil { expr, .. }
        | E::Trim { expr, .. }
        | E::Substring { expr, .. } => {
            is_strictly_null_expr(expr, null_aliases, col_owners, has_unknown_factor)
        }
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
            is_strictly_null_expr(left, null_aliases, col_owners, has_unknown_factor)
                || is_strictly_null_expr(right, null_aliases, col_owners, has_unknown_factor)
        }
        E::Function(f) => {
            let a::FunctionArguments::List(l) = &f.args else {
                return false;
            };
            let upper = object_name_last(&f.name).to_ascii_uppercase();
            if upper == "NULLIF" {
                return l.args.first().is_some_and(|arg| {
                    matches!(arg, a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(x))
                        if is_strictly_null_expr(x, null_aliases, col_owners, has_unknown_factor))
                });
            }
            if !is_strict_null_scalar_fn(&upper) {
                return false;
            }
            l.args.iter().any(|arg| {
                matches!(arg, a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(x))
                    if is_strictly_null_expr(x, null_aliases, col_owners, has_unknown_factor))
            })
        }
        _ => false,
    }
}

/// True iff boolean expression `e` MUST evaluate to SQL `NULL` (not `TRUE` or `FALSE`)
/// whenever every column belonging to `null_aliases` is `NULL`.
fn expr_must_eval_to_null(
    e: &E,
    null_aliases: &HashSet<String>,
    col_owners: &HashMap<String, Vec<String>>,
    has_unknown_factor: bool,
) -> bool {
    let sn = |x: &E| is_strictly_null_expr(x, null_aliases, col_owners, has_unknown_factor);
    match dp::strip_nested(e) {
        E::BinaryOp {
            left,
            op: Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq,
            right,
        } => sn(left) || sn(right),
        E::Like { expr, pattern, .. }
        | E::ILike { expr, pattern, .. }
        | E::RLike { expr, pattern, .. } => sn(expr) || sn(pattern),
        E::Between { expr, .. } => sn(expr),
        E::In {
            expr,
            target: a::InTarget::List(list),
            ..
        } if !list.is_empty() => sn(expr),
        E::UnaryOp {
            op: UnaryOperator::Not | UnaryOperator::BangNot,
            expr,
        } => expr_must_eval_to_null(expr, null_aliases, col_owners, has_unknown_factor),
        other => sn(other),
    }
}

/// Universal 3VL null-rejection predicate: returns `true` iff `e` can NEVER evaluate to
/// SQL `TRUE` (always `FALSE` or `NULL`) when every column belonging to `null_aliases` is `NULL`.
pub(super) fn expr_rejects_null_on(
    e: &E,
    null_aliases: &HashSet<String>,
    col_owners: &HashMap<String, Vec<String>>,
    has_unknown_factor: bool,
) -> bool {
    let sn = |x: &E| is_strictly_null_expr(x, null_aliases, col_owners, has_unknown_factor);
    match dp::strip_nested(e) {
        E::BinaryOp {
            left,
            op: Op::And,
            right,
        } => {
            expr_rejects_null_on(left, null_aliases, col_owners, has_unknown_factor)
                || expr_rejects_null_on(right, null_aliases, col_owners, has_unknown_factor)
        }
        E::BinaryOp {
            left,
            op: Op::Or,
            right,
        } => {
            expr_rejects_null_on(left, null_aliases, col_owners, has_unknown_factor)
                && expr_rejects_null_on(right, null_aliases, col_owners, has_unknown_factor)
        }
        E::IsNotNull(inner) | E::IsTrue(inner) | E::IsFalse(inner) => sn(inner),
        E::BinaryOp {
            left,
            op: Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq,
            right,
        } => sn(left) || sn(right),
        E::Between {
            expr,
            low,
            high,
            negated,
        } => {
            if *negated {
                sn(expr) || (sn(low) && sn(high))
            } else {
                sn(expr) || sn(low) || sn(high)
            }
        }
        E::Like { expr, pattern, .. }
        | E::ILike { expr, pattern, .. }
        | E::RLike { expr, pattern, .. } => sn(expr) || sn(pattern),
        E::In {
            expr,
            target: a::InTarget::List(list),
            negated,
            ..
        } if !list.is_empty() => sn(expr) || (!*negated && list.iter().all(sn)),
        E::UnaryOp {
            op: UnaryOperator::Not | UnaryOperator::BangNot,
            expr,
        } => match dp::strip_nested(expr) {
            E::IsNull(inner) => sn(inner),
            other => expr_must_eval_to_null(other, null_aliases, col_owners, has_unknown_factor),
        },
        other => sn(other),
    }
}

/// Universal outer-to-inner join simplification over `FROM` join trees.
/// Iterates to a fixed point so multi-hop `LEFT JOIN` chains cascade cleanly whenever
/// outer `WHERE`, non-negated `IN`/`EXISTS`, or downstream `INNER JOIN ON` predicates
/// strictly reject `NULL` on the nullable side of an outer join.
pub(super) fn simplify_from_outer_joins(
    factor_aliases: &[String],
    join_ops: &mut [Jo],
    where_conjs: &[E],
    subqueries: &[PlannedSubquery],
    col_owners: &HashMap<String, Vec<String>>,
    has_unknown_factor: bool,
) {
    if join_ops.is_empty() {
        return;
    }
    let rejects_subquery = |null_set: &HashSet<String>| -> bool {
        subqueries.iter().any(|sq| match sq {
            PlannedSubquery::In {
                lhs_expr,
                negated: false,
                ..
            } => is_strictly_null_expr(lhs_expr, null_set, col_owners, has_unknown_factor),
            PlannedSubquery::CorrExists {
                corr_eqs,
                negated: false,
                ..
            } => corr_eqs
                .iter()
                .any(|(oe, _)| is_strictly_null_expr(oe, null_set, col_owners, has_unknown_factor)),
            _ => false,
        })
    };
    loop {
        let mut changed = false;
        for idx in (0..join_ops.len()).rev() {
            let is_left = matches!(join_ops[idx], Jo::Left(On(_)) | Jo::LeftOuter(On(_)));
            let is_right = matches!(join_ops[idx], Jo::Right(On(_)) | Jo::RightOuter(On(_)));
            if !is_left && !is_right {
                continue;
            }
            let null_set: HashSet<String> = if is_left {
                HashSet::from([factor_aliases[idx + 1].clone()])
            } else {
                factor_aliases[..=idx].iter().cloned().collect()
            };
            let mut rejected = where_conjs
                .iter()
                .any(|c| expr_rejects_null_on(c, &null_set, col_owners, has_unknown_factor))
                || rejects_subquery(&null_set);
            if !rejected {
                for later in &join_ops[(idx + 1)..] {
                    if let Jo::Inner(On(on_e)) | Jo::Join(On(on_e)) = later
                        && expr_rejects_null_on(on_e, &null_set, col_owners, has_unknown_factor)
                    {
                        rejected = true;
                        break;
                    }
                }
            }
            if rejected {
                let on_expr = match &join_ops[idx] {
                    Jo::Left(On(e))
                    | Jo::LeftOuter(On(e))
                    | Jo::Right(On(e))
                    | Jo::RightOuter(On(e)) => e.clone(),
                    _ => unreachable!(),
                };
                join_ops[idx] = Jo::Inner(On(on_expr));
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
}

/// Convert decorrelated scalar aggregate `LEFT JOIN`s to `INNER JOIN` whenever any outer
/// `WHERE` conjunct strictly rejects `NULL` on the decorrelated group alias.
pub(super) fn simplify_scalar_joins(grouped: &mut [ScalarJoin], residual_where: &[E]) {
    let empty_owners = HashMap::new();
    for g in grouped {
        let null_set = HashSet::from([g.alias.to_ascii_lowercase()]);
        if residual_where
            .iter()
            .any(|c| expr_rejects_null_on(c, &null_set, &empty_owners, true))
        {
            g.join_type = ShuffleJoinType::Inner;
        }
    }
}

fn resolve_outer_col_identity(
    e: &E,
    aliases: &HashSet<String>,
    owners: &HashMap<String, Vec<String>>,
    unknown: bool,
) -> Option<(String, String)> {
    match dp::strip_nested(e) {
        E::CompoundIdentifier(parts) if parts.len() >= 2 => {
            let q = ident_name(&parts[parts.len() - 2]).to_ascii_lowercase();
            let col = ident_name(&parts[parts.len() - 1]).to_ascii_lowercase();
            aliases.contains(&q).then_some((q, col))
        }
        E::Identifier(id) if !unknown => {
            let col = ident_name(id).to_ascii_lowercase();
            let os = owners.get(&col)?;
            (os.len() == 1).then(|| (os[0].clone(), col))
        }
        _ => None,
    }
}

fn push_semi_in_below_inner(node: &mut RelPlan, key_expr: &E, key_sql: &str, sq_inner: RelPlan) -> bool {
    match node {
        RelPlan::Leaf {
            out_cols: Some(cols),
            ..
        } => {
            let scope = RelTable {
                cols: cols.clone(),
                rows: vec![],
            }
            .build_scope();
            if ex::try_resolve_col(key_expr, &scope).is_some() {
                let placeholder = RelPlan::ValuesSelect { sql: String::new() };
                let prev = std::mem::replace(node, placeholder);
                *node = RelPlan::SemiAntiJoin {
                    outer: Box::new(prev),
                    inner: Box::new(sq_inner),
                    kind: SemiAntiKind::InSubquery {
                        outer_expr_sql: key_sql.to_owned(),
                        negated: false,
                    },
                };
                return true;
            }
            false
        }
        RelPlan::HashJoin {
            left,
            right,
            join_type: ShuffleJoinType::Inner,
            ..
        } => {
            if push_semi_in_below_inner(left, key_expr, key_sql, sq_inner.clone()) {
                return true;
            }
            if push_semi_in_below_inner(right, key_expr, key_sql, sq_inner.clone()) {
                return true;
            }
            let placeholder = RelPlan::ValuesSelect { sql: String::new() };
            let prev = std::mem::replace(node, placeholder);
            *node = RelPlan::SemiAntiJoin {
                outer: Box::new(prev),
                inner: Box::new(sq_inner),
                kind: SemiAntiKind::InSubquery {
                    outer_expr_sql: key_sql.to_owned(),
                    negated: false,
                },
            };
            true
        }
        _ => {
            let placeholder = RelPlan::ValuesSelect { sql: String::new() };
            let prev = std::mem::replace(node, placeholder);
            *node = RelPlan::SemiAntiJoin {
                outer: Box::new(prev),
                inner: Box::new(sq_inner),
                kind: SemiAntiKind::InSubquery {
                    outer_expr_sql: key_sql.to_owned(),
                    negated: false,
                },
            };
            true
        }
    }
}

/// Push outer non-negated `IN` semi-joins on shared join keys directly into `INNER`-simplified
/// decorrelated scalar aggregate inputs BEFORE their `GROUP BY`.
///
/// Because every row in a group shares the exact same `GROUP BY` key, filtering the grouped
/// input by `group_key IN (S)` drops whole non-matching groups without altering any surviving
/// group's aggregate value. When the shared key has a non-normalizing equality domain, the
/// downstream `INNER JOIN` enforces membership automatically so the redundant outer `IN`
/// semi-join can be eliminated (avoiding evaluating `S` twice).
pub(super) fn push_in_into_scalar_joins(
    grouped: &mut [ScalarJoin],
    subqueries: &mut Vec<PlannedSubquery>,
    aliases: &HashSet<String>,
    owners: &HashMap<String, Vec<String>>,
    unknown: bool,
) {
    if grouped.is_empty() || subqueries.is_empty() {
        return;
    }
    let taken = std::mem::take(subqueries);
    for sq in taken {
        let PlannedSubquery::In {
            lhs_expr,
            inner,
            negated: false,
        } = sq
        else {
            subqueries.push(sq);
            continue;
        };
        let Some(lhs_id) = ex::is_deterministic_expr(&lhs_expr)
            .then(|| resolve_outer_col_identity(&lhs_expr, aliases, owners, unknown))
            .flatten()
        else {
            subqueries.push(PlannedSubquery::In {
                lhs_expr,
                inner,
                negated: false,
            });
            continue;
        };
        // Find all `INNER`-simplified scalar joins with an exact (non-normalizing) equi-join
        // key matching `lhs_expr`. Normalizing collations (e.g. `utf8mb4_general_ci`) MUST NOT
        // push `ik IN (S)` below `GROUP BY`: if `S` carries a stricter collation (e.g. `bin`),
        // pushing `IN` before grouping would drop case-equivalent rows out of a group before
        // aggregation, altering `SUM`/`AVG`/`COUNT`!
        let mut targets: Vec<(usize, E)> = Vec::new();
        for (gi, g) in grouped.iter().enumerate() {
            if g.join_type != ShuffleJoinType::Inner {
                continue;
            }
            if !matches!(
                &g.plan,
                RelPlan::ReAlias { input, .. }
                    if matches!(
                        input.as_ref(),
                        RelPlan::ProjectFilterAggWindow { scalar_subs, .. } if scalar_subs.is_empty()
                    )
            ) {
                continue;
            }
            for (ok, _, ik, exact_domain) in &g.keys {
                if *exact_domain
                    && resolve_outer_col_identity(ok, aliases, owners, unknown).as_ref()
                        == Some(&lhs_id)
                {
                    targets.push((gi, ik.clone()));
                    break;
                }
            }
        }
        if targets.is_empty() {
            subqueries.push(PlannedSubquery::In {
                lhs_expr,
                inner,
                negated: false,
            });
            continue;
        }
        let mut pushed_any = false;
        let last_idx = targets.len() - 1;
        let mut keep_outer = false;
        let mut inner_opt = Some(inner);
        for (ti, (gi, ik)) in targets.into_iter().enumerate() {
            let sq_copy = if !keep_outer && ti == last_idx {
                inner_opt.take().unwrap()
            } else {
                inner_opt.as_ref().unwrap().clone()
            };
            let RelPlan::ReAlias { input, .. } = &mut grouped[gi].plan else {
                unreachable!()
            };
            let RelPlan::ProjectFilterAggWindow { input: base, .. } = input.as_mut() else {
                unreachable!()
            };
            let key_sql = fmt_sql(&ik);
            if push_semi_in_below_inner(base, &ik, &key_sql, sq_copy) {
                pushed_any = true;
            } else {
                keep_outer = true;
            }
        }
        if (!pushed_any || keep_outer)
            && let Some(inner_rem) = inner_opt
        {
            subqueries.push(PlannedSubquery::In {
                lhs_expr,
                inner: inner_rem,
                negated: false,
            });
        }
    }
}

/// Extract all aggregate function calls inside a scalar aggregate projection expression,
/// verifying that every non-aggregate leaf is a constant (no unaggregated columns) and
/// returning the rewritten outer expression where each non-count aggregate references
/// `tag.{tag}_agg{k}` and each `COUNT` aggregate is wrapped in `COALESCE(tag.{tag}_agg{k}, 0)`.
fn rewrite_scalar_agg_expr(
    e: &E,
    tag: &str,
    aggs: &mut Vec<(E, bool, String)>,
) -> Option<E> {
    match e {
        E::Function(f) => {
            if is_any_agg_fn_name(&f.name) {
                let is_count = is_supported_scalar_agg(f)?;
                if let a::FunctionArguments::List(l) = &f.args {
                    for arg in &l.args {
                        if let a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(arg_e)) = arg
                            && contains_any_agg(arg_e)
                        {
                            return None;
                        }
                    }
                }
                let raw_sql = fmt_sql(e);
                let col_name = if let Some((_, _, existing)) =
                    aggs.iter().find(|(prev, _, _)| fmt_sql(prev) == raw_sql)
                {
                    existing.clone()
                } else {
                    let name = format!("{tag}_agg{}", aggs.len());
                    aggs.push((e.clone(), is_count, name.clone()));
                    name
                };
                if is_count {
                    parse_single_expr(&format!("COALESCE(`{tag}`.`{col_name}`, 0)"))
                        .ok()
                        .map(|b| (*b).clone())
                } else {
                    Some(E::CompoundIdentifier(vec![
                        a::Ident::new(tag),
                        a::Ident::new(col_name),
                    ]))
                }
            } else {
                if f.over.is_some() || f.filter.is_some() || !f.within_group.is_empty() {
                    return None;
                }
                let mut f_new = f.clone();
                let a::FunctionArguments::List(ref mut l) = f_new.args else {
                    return None;
                };
                if l.duplicate_treatment.is_some() || !l.clauses.is_empty() {
                    return None;
                }
                for arg in &mut l.args {
                    let a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(arg_e)) = arg else {
                        return None;
                    };
                    *arg_e = rewrite_scalar_agg_expr(arg_e, tag, aggs)?;
                }
                Some(E::Function(f_new))
            }
        }
        E::Nested(inner) => Some(E::Nested(Box::new(rewrite_scalar_agg_expr(
            inner, tag, aggs,
        )?))),
        E::UnaryOp { op, expr } => Some(E::UnaryOp {
            op: *op,
            expr: Box::new(rewrite_scalar_agg_expr(expr, tag, aggs)?),
        }),
        E::BinaryOp { left, op, right } => Some(E::BinaryOp {
            left: Box::new(rewrite_scalar_agg_expr(left, tag, aggs)?),
            op: op.clone(),
            right: Box::new(rewrite_scalar_agg_expr(right, tag, aggs)?),
        }),
        E::Cast { .. } => {
            let mut cloned = e.clone();
            if let E::Cast { ref mut expr, .. } = cloned {
                **expr = rewrite_scalar_agg_expr(expr, tag, aggs)?;
            }
            Some(cloned)
        }
        E::Floor { .. } => {
            let mut cloned = e.clone();
            if let E::Floor { ref mut expr, .. } = cloned {
                **expr = rewrite_scalar_agg_expr(expr, tag, aggs)?;
            }
            Some(cloned)
        }
        E::Ceil { .. } => {
            let mut cloned = e.clone();
            if let E::Ceil { ref mut expr, .. } = cloned {
                **expr = rewrite_scalar_agg_expr(expr, tag, aggs)?;
            }
            Some(cloned)
        }
        E::Case { .. } => {
            let mut cloned = e.clone();
            if let E::Case {
                ref mut operand,
                ref mut conditions,
                ref mut else_result,
                ..
            } = cloned
            {
                if let Some(o) = operand.as_deref_mut() {
                    *o = rewrite_scalar_agg_expr(o, tag, aggs)?;
                }
                for cw in conditions.iter_mut() {
                    cw.condition = rewrite_scalar_agg_expr(&cw.condition, tag, aggs)?;
                    cw.result = rewrite_scalar_agg_expr(&cw.result, tag, aggs)?;
                }
                if let Some(er) = else_result.as_deref_mut() {
                    *er = rewrite_scalar_agg_expr(er, tag, aggs)?;
                }
            }
            Some(cloned)
        }
        E::IsNull(inner) => Some(E::IsNull(Box::new(rewrite_scalar_agg_expr(
            inner, tag, aggs,
        )?))),
        E::IsNotNull(inner) => Some(E::IsNotNull(Box::new(rewrite_scalar_agg_expr(
            inner, tag, aggs,
        )?))),
        E::Value(_) | E::TypedString(_) => Some(e.clone()),
        E::Identifier(_) | E::CompoundIdentifier(_) => None,
        _ => None,
    }
}

fn same_scalar_group_domain(a: &DataType, b: &DataType) -> bool {
    matches!(
        (a, b),
        (
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt,
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt,
        ) | (
            DataType::UnsignedTinyInt
                | DataType::UnsignedSmallInt
                | DataType::UnsignedInt
                | DataType::UnsignedBigInt,
            DataType::UnsignedTinyInt
                | DataType::UnsignedSmallInt
                | DataType::UnsignedInt
                | DataType::UnsignedBigInt,
        ) | (
            DataType::Varchar(_) | DataType::Text,
            DataType::Varchar(_) | DataType::Text
        ) | (DataType::Date, DataType::Date)
            | (DataType::Timestamp, DataType::Timestamp)
            | (DataType::DateTime, DataType::DateTime)
            | (DataType::Boolean, DataType::Boolean)
            | (DataType::Decimal { .. }, DataType::Decimal { .. })
            | (DataType::Blob, DataType::Blob)
    )
}

fn resolve_col_from_tables(
    tables: &[(String, Arc<simpledb_catalog::TableSchema>)],
    expr: &E,
) -> Option<(DataType, Collation)> {
    match dp::strip_nested(expr) {
        E::Identifier(id) => {
            let mut found = None;
            for (_, sch) in tables {
                if let Some(ci) = sch.column_index(&id.value) {
                    if found.is_some() {
                        return None;
                    }
                    let c = &sch.columns[ci];
                    found = Some((c.data_type.clone(), c.collation));
                }
            }
            found
        }
        E::CompoundIdentifier(parts) if parts.len() == 2 => {
            let tbl = &parts[0].value;
            let col = &parts[1].value;
            let (_, sch) = tables.iter().find(|(al, _)| al.eq_ignore_ascii_case(tbl))?;
            let ci = sch.column_index(col)?;
            let c = &sch.columns[ci];
            Some((c.data_type.clone(), c.collation))
        }
        _ => None,
    }
}

fn collect_inner_schemas(
    c: PlanCtx<'_>,
    sel: &a::Select,
    ctes: &CteScope,
) -> Option<Vec<(String, Arc<simpledb_catalog::TableSchema>)>> {
    let mut out = Vec::new();
    let mut push_tf = |tf: &Tf| -> Option<()> {
        let Tf::Table { name, alias, .. } = tf else {
            return None;
        };
        if is_cte_table(name, ctes).is_some() {
            return None;
        }
        let (db, tbl) = resolve_db_and_table(c.1, name).ok()?;
        let meta = c.2.get_cached(c.0, &db, &tbl)?;
        let al = alias
            .as_ref()
            .map(|a| ident_name(&a.name))
            .unwrap_or_else(|| object_name_last(name));
        out.push((al, Arc::new(meta.schema.clone())));
        Some(())
    };
    for twj in &sel.from {
        push_tf(&twj.relation)?;
        for j in &twj.joins {
            push_tf(&j.relation)?;
        }
    }
    Some(out)
}

pub(super) fn scalar_join(
    c: PlanCtx<'_>,
    sq: &a::Query,
    outer: &HashSet<String>,
    names: &HashSet<String>,
    outer_tables: &[(String, Arc<simpledb_catalog::TableSchema>)],
    ctes: &CteScope,
    id: usize,
) -> DbResult<Option<(ScalarJoin, E)>> {
    let Se::Select(sel) = sq.body.as_ref() else { return Ok(None) };
    if sq.with.is_some()
        || sq.limit_clause.is_some()
        || sq.fetch.is_some()
        || sq.order_by.is_some()
        || sel.having.is_some()
        || sel.distinct.is_some()
        || sel.projection.len() != 1
        || !matches!(&sel.group_by,a::GroupByExpr::Expressions(g,m) if g.is_empty()&&m.is_empty())
        || crate::window::projection_has_window(&sel.projection)
    {
        return Ok(None);
    }
    let (ia, ic, unk) = collect_inner_aliases_and_cols(c, sel, ctes)?;
    let Some(inner_tables) = collect_inner_schemas(c, sel, ctes) else {
        return Ok(None);
    };
    let Some(w) = &sel.selection else { return Ok(None) };
    let tag = format!("__smdb_group_{id}");
    if unk || outer.contains(&tag) {
        return Ok(None);
    }
    let (mut keys, mut local, mut conjs) = (vec![], vec![], vec![]);
    collect_and_conjuncts_norm(w, &mut conjs);
    let is_outer = |e: &E| expr_refs_outer(e, outer, names, &ia, &ic, unk);
    let is_inner = |e: &E| expr_refs_inner(e, &ia, &ic, unk);
    for term in conjs {
        if !is_outer(&term) {
            local.push(term);
            continue;
        }
        let E::BinaryOp { left, op: Op::Eq, right } = dp::strip_nested(&term) else {
            return Ok(None);
        };
        let (o, i) = if is_outer(left) { (left, right) } else { (right, left) };
        if is_inner(o)
            || is_outer(i)
            || !is_inner(i)
            || ![o, i]
                .iter()
                .all(|x| matches!(x.as_ref(), E::Identifier(_) | E::CompoundIdentifier(_)))
        {
            return Ok(None);
        }
        // I-SCALAR-GROUP-KEY-INJ: Decorrelating into `LEFT JOIN (... GROUP BY c.k) ON p.k = c.k`
        // preserves 1-to-1 scalar cardinality ONLY when inner `c.k` and outer `p.k` induce the
        // exact same equivalence relation (identical collation and same type domain).
        let (Some((o_dt, o_coll)), Some((i_dt, i_coll))) = (
            resolve_col_from_tables(outer_tables, o),
            resolve_col_from_tables(&inner_tables, i),
        ) else {
            return Ok(None);
        };
        if o_coll != i_coll || !same_scalar_group_domain(&o_dt, &i_dt) {
            return Ok(None);
        }
        keys.push(((**o).clone(), (**i).clone(), !o_coll.normalizes_keys()));
    }
    if keys.is_empty() {
        return Ok(None);
    }
    let mut grouped = (**sel).clone();
    grouped.selection = combine_and(local);
    let (Si::UnnamedExpr(value) | Si::ExprWithAlias { expr: value, .. }) = &sel.projection[0] else {
        return Ok(None);
    };
    if expr_contains_any_subquery_pub(&grouped)
        || !ex::is_deterministic_expr(value)
        || query_references_outer(
            c,
            &make_query_from_body(Se::Select(Box::new(grouped.clone()))),
            outer,
            names,
            ctes,
        )?
    {
        return Ok(None);
    }
    let mut aggs = Vec::new();
    let Some(outer_rewritten) = rewrite_scalar_agg_expr(value, &tag, &mut aggs) else {
        return Ok(None);
    };
    if aggs.is_empty() {
        return Ok(None);
    }
    // Path A: When the entire expression strictly evaluates to NULL on an empty group
    // (e.g., `0.2 * AVG(x)`, `AVG(x) * 0.2`, `10 + 0.5 * SUM(x)`, `SUM(a) / COUNT(b)`),
    // compute it directly inside the grouped subquery as a single `__smdb_group_N_value`
    // column so missing LEFT JOIN rows naturally supply NULL.
    // Path B: When empty groups yield a non-NULL value (e.g., `COALESCE(SUM(x), 0)`,
    // `COUNT(*) + 1`), project each aggregate individually and evaluate the wrapping
    // expression (with `COALESCE(count_col, 0)`) in the outer query to preserve exact SQL semantics.
    let tag_set = HashSet::from([tag.to_ascii_lowercase()]);
    let empty_owners = HashMap::new();
    let null_on_empty = is_strictly_null_expr(&outer_rewritten, &tag_set, &empty_owners, true);
    grouped.group_by = a::GroupByExpr::Expressions(
        keys.iter().map(|(_, i, _)| i.clone()).collect(),
        vec![],
    );
    let val = if null_on_empty {
        let result_name = format!("{tag}_value");
        if names.contains(&result_name) {
            return Ok(None);
        }
        grouped.projection = vec![Si::ExprWithAlias {
            expr: value.clone(),
            alias: a::Ident::new(&result_name),
        }];
        E::CompoundIdentifier(vec![a::Ident::new(&tag), a::Ident::new(result_name)])
    } else {
        grouped.projection = Vec::with_capacity(aggs.len() + keys.len());
        for (agg_e, _, col_name) in aggs {
            if names.contains(&col_name) {
                return Ok(None);
            }
            grouped.projection.push(Si::ExprWithAlias {
                expr: agg_e,
                alias: a::Ident::new(col_name),
            });
        }
        outer_rewritten
    };
    let mut pairs = vec![];
    for (pos, (o, i, exact_domain)) in keys.into_iter().enumerate() {
        let name = format!("{tag}_key{pos}");
        if names.contains(&name) {
            return Ok(None);
        }
        grouped.projection.push(Si::ExprWithAlias {
            expr: i.clone(),
            alias: a::Ident::new(&name),
        });
        pairs.push((o, format!("{tag}.{name}"), i, exact_domain));
    }
    let input = plan_rel_query(c, &make_query_from_body(Se::Select(Box::new(grouped))), ctes)?;
    let plan = RelPlan::ReAlias {
        input: Box::new(input),
        alias: tag.clone(),
        col_aliases: vec![],
        scalar_group_key: pairs.first().map(|p| p.1.clone()),
    };
    Ok(Some((
        ScalarJoin {
            alias: tag,
            keys: pairs,
            plan,
            join_type: ShuffleJoinType::Left,
        },
        val,
    )))
}
