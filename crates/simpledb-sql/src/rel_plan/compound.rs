//! Property-driven composable multi-stage Cell pushdown.
//!
//! Reassociates any 2..=8 inner-joined partitioned leaves into:
//!   1. A buildable dimension subtree (1-key, 2-key, or multi-key equi-join),
//!   2. Broadcast lookup onto a `fact` scan (with optional `RuntimeFilter`),
//!   3. Optional co-located `header` inner join on the same Cells,
//!   4. Optional `FusedPartialAgg` on top (supporting general deterministic derived
//!      projections and all decomposable aggregates).
use super::*;
use crate::cbo::{NEUTRAL_LEAF_ROW_PRIOR, estimate_leaf_rows_online, lookup_online_table_rows};
use crate::cell_task::{FusedAggPlan, MAX_BROADCAST_BUILD_ROWS, try_plan_fused_agg};
use crate::partial_agg::PartialAggOp;

type Pair = (String, String);
type CandidateScore = (i64, bool, bool, bool, bool, usize);

#[derive(Debug, Clone)]
pub struct CompoundPlan {
    pub fact: RelPlan,
    /// Optional co-located secondary leaf joined on Cells after the broadcast lookup.
    pub header: Option<RelPlan>,
    pub dimension: RelPlan,
    pub build_indices: Vec<usize>,
    /// 1-key, 2-key, or multi-key equi-join pairs `(fact_expr, dim_expr)`.
    pub lookup: Vec<Pair>,
    /// Co-located equi-join pairs `(fact_expr, header_expr)` when `header.is_some()`.
    pub local: Vec<Pair>,
    /// Optional fused partial aggregation pushed onto the Cells.
    pub agg: Option<FusedAggPlan>,
    /// Expanded post-join query SQL run on the Router when `agg.is_none()`.
    pub post_query_sql: Option<String>,
    /// Optional router `GroupStage` column metadata when `agg.is_some()`.
    pub output: Option<Vec<RelCol>>,
}

struct Leaf<'a> {
    node: &'a RelPlan,
    meta: &'a GlobalTableMeta,
    filtered: bool,
    base_rows: f64,
    est_rows: f64,
    columns: std::ops::Range<usize>,
}

impl Leaf<'_> {
    fn has_global_key(&self) -> bool {
        let schema = &self.meta.schema;
        !schema.has_implicit_rowid
            && !schema.primary_key.is_empty()
            && schema.partition.as_ref().is_some_and(|spec| {
                spec.partition_columns()
                    .iter()
                    .all(|name| schema.primary_key.iter().any(|pk| ieq(pk, name)))
            })
    }

    fn has_single_global_pk(&self) -> bool {
        self.has_global_key() && self.meta.schema.primary_key.len() == 1
    }
}

fn same_join_domain(a: &RelCol, b: &RelCol) -> bool {
    match (&a.data_type, &b.data_type) {
        (
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt,
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt,
        )
        | (
            DataType::UnsignedTinyInt | DataType::UnsignedSmallInt | DataType::UnsignedInt,
            DataType::UnsignedTinyInt | DataType::UnsignedSmallInt | DataType::UnsignedInt,
        )
        | (DataType::UnsignedBigInt, DataType::UnsignedBigInt)
        | (DataType::Date, DataType::Date)
        | (DataType::Timestamp, DataType::Timestamp)
        | (DataType::Boolean, DataType::Boolean)
        | (DataType::Decimal { .. }, DataType::Decimal { .. }) => true,
        (DataType::Varchar(_) | DataType::Text, DataType::Varchar(_) | DataType::Text) => {
            a.collation == b.collation
                && a.collation != Collation::GbkChineseCi
                && !a.collation.normalizes_keys()
        }
        _ => false,
    }
}

#[derive(Default)]
struct Graph<'a> {
    leaves: Vec<Leaf<'a>>,
    cols: Vec<RelCol>,
    class: Vec<usize>,
}

struct DimSubtree {
    plan: RelPlan,
    order: Vec<usize>,
    columns: Vec<usize>,
    est_rows: f64,
    has_filter: bool,
    root_colocated: bool,
}

struct DerivedSpec {
    cols: Vec<RelCol>,
    exprs: Vec<E>,
    is_plain_col: Vec<bool>,
}

impl<'a> Graph<'a> {
    fn collect(&mut self, p: &'a RelPlan, edges: &mut Vec<&'a Pair>) -> Option<()> {
        match p {
            RelPlan::HashJoin {
                left,
                right,
                join_type: ShuffleJoinType::Inner,
                equi_pairs_sql,
                residual_on_sql: None,
            } if !equi_pairs_sql.is_empty() => {
                self.collect(left, edges)?;
                self.collect(right, edges)?;
                edges.extend(equi_pairs_sql);
            }
            RelPlan::Leaf {
                plan,
                scan: Some(scan),
                out_cols: Some(cols),
            } if self.leaves.len() < 8 => {
                let DistributedPlan::DistributedSelect { meta, .. } = plan.as_ref() else {
                    return None;
                };
                if meta.schema.partition.is_none()
                    || !scan
                        .filters()
                        .iter()
                        .all(|s| parse_single_expr(s).is_ok_and(|e| ex::is_deterministic_expr(&e)))
                {
                    return None;
                }
                let live = lookup_online_table_rows(
                    meta.tenant_id,
                    meta.db_id,
                    meta.schema.table_id,
                    meta.schema_version,
                    meta.partition_epoch,
                );
                let base_rows = live.map_or(NEUTRAL_LEAF_ROW_PRIOR, |n| n.max(1) as f64);
                let est_rows = estimate_leaf_rows_online(
                    &meta.schema,
                    Some(scan.alias()),
                    None,
                    None,
                    live,
                    scan.filters().len(),
                );
                let start = self.cols.len();
                self.cols.extend_from_slice(cols);
                self.leaves.push(Leaf {
                    node: p,
                    meta,
                    filtered: !scan.filters().is_empty(),
                    base_rows,
                    est_rows,
                    columns: start..self.cols.len(),
                });
            }
            _ => return None,
        }
        Some(())
    }

    // Equality is transitive within each compatible domain. Refuse coercions and cycles
    // implying a same-table predicate, which would require an extra filter.
    fn analyze(p: &'a RelPlan) -> Option<Self> {
        let mut g = Self::default();
        let mut edges = vec![];
        g.collect(p, &mut edges)?;
        if !(2..=8).contains(&g.leaves.len()) {
            return None;
        }
        let sc = scope(&g.cols);
        g.class = (0..g.cols.len()).collect();
        for (l, r) in edges {
            let li = ex::try_resolve_col(parse_single_expr(l).ok()?.as_ref(), &sc)?;
            let ri = ex::try_resolve_col(parse_single_expr(r).ok()?.as_ref(), &sc)?;
            if li == ri || !same_join_domain(&g.cols[li], &g.cols[ri]) {
                return None;
            }
            let (a, b) = (g.class[li], g.class[ri]);
            if a != b {
                for x in &mut g.class {
                    if *x == b {
                        *x = a;
                    }
                }
            }
        }
        for leaf in &g.leaves {
            let mut seen = HashSet::new();
            if !leaf.columns.clone().all(|k| seen.insert(g.class[k])) {
                return None;
            }
        }
        Some(g)
    }

    fn key(&self, leaf: usize, name: &str) -> Option<usize> {
        self.leaves[leaf]
            .columns
            .clone()
            .find(|&i| ieq(&self.cols[i].name, name))
    }

    fn equivalent(&self, leaf: usize, col: usize) -> Option<usize> {
        self.leaves[leaf]
            .columns
            .clone()
            .find(|&i| self.class[i] == self.class[col])
    }

    fn qualified_col_expr(&self, idx: usize) -> Option<E> {
        let c = &self.cols[idx];
        Some(E::CompoundIdentifier(vec![
            a::Ident::with_quote('`', c.alias.as_deref()?),
            a::Ident::with_quote('`', &c.name),
        ]))
    }

    fn pair(&self, a: usize, b: usize) -> Option<Pair> {
        let name = |i: usize| {
            let c = &self.cols[i];
            Some(format!(
                "{}.{}",
                esc_id(c.alias.as_deref()?),
                esc_id(&c.name)
            ))
        };
        Some((name(a)?, name(b)?))
    }

    fn colocated(&self, l: usize, r: usize) -> Option<Vec<(usize, usize)>> {
        let a = self.leaves[l].meta.schema.partition.as_ref()?;
        let b = self.leaves[r].meta.schema.partition.as_ref()?;
        if !a.is_colocated_with(b) {
            return None;
        }
        let (lp, rp) = (a.partition_columns(), b.partition_columns());
        if lp.is_empty() || lp.len() != rp.len() {
            return None;
        }
        let mut pairs = Vec::with_capacity(lp.len());
        for (lcol, rcol) in lp.iter().zip(&rp) {
            let (li, ri) = (self.key(l, lcol)?, self.key(r, rcol)?);
            if self.class[li] != self.class[ri] {
                return None;
            }
            pairs.push((li, ri));
        }
        Some(pairs)
    }

    fn leaf_pk_bound_by(&self, leaf: usize, bound: &[usize]) -> bool {
        let l = &self.leaves[leaf];
        if !l.has_global_key() {
            return false;
        }
        l.meta.schema.primary_key.iter().all(|pk_name| {
            self.key(leaf, pk_name)
                .is_some_and(|pk_col| bound.iter().any(|&b| self.equivalent(b, pk_col).is_some()))
        })
    }

    fn pk_bound_by_classes(&self, leaf: usize, classes: &HashSet<usize>) -> bool {
        let l = &self.leaves[leaf];
        if !l.has_global_key() {
            return false;
        }
        l.meta.schema.primary_key.iter().all(|pk_name| {
            self.key(leaf, pk_name)
                .is_some_and(|pk_col| classes.contains(&self.class[pk_col]))
        })
    }

    /// Build a connected inner-join subtree over all leaves outside `{fact, header}`.
    fn build_dimension(&self, fact: usize, header: Option<usize>) -> Option<DimSubtree> {
        let dim_leaves: Vec<usize> = (0..self.leaves.len())
            .filter(|&i| i != fact && header != Some(i))
            .collect();
        if dim_leaves.is_empty() {
            return None;
        }
        if dim_leaves.len() == 1 {
            let d = dim_leaves[0];
            return Some(DimSubtree {
                plan: self.leaves[d].node.clone(),
                order: vec![d],
                columns: self.leaves[d].columns.clone().collect(),
                est_rows: self.leaves[d].est_rows,
                has_filter: self.leaves[d].filtered,
                root_colocated: false,
            });
        }

        // Choose the best starting leaf in `dim_leaves`: prefer a filtered leaf that is
        // co-located with another dimension leaf (e.g. `part` <-> `partsupp`), then filtered
        // smallest leaf, then smallest leaf overall.
        let start = *dim_leaves
            .iter()
            .min_by(|&&a, &&b| {
                let a_coloc = dim_leaves
                    .iter()
                    .any(|&other| other != a && self.colocated(a, other).is_some());
                let b_coloc = dim_leaves
                    .iter()
                    .any(|&other| other != b && self.colocated(b, other).is_some());
                (!(self.leaves[a].filtered && a_coloc), !self.leaves[a].filtered)
                    .cmp(&(!(self.leaves[b].filtered && b_coloc), !self.leaves[b].filtered))
                    .then_with(|| self.leaves[a].est_rows.total_cmp(&self.leaves[b].est_rows))
                    .then_with(|| a.cmp(&b))
            })?;

        let mut plan = self.leaves[start].node.clone();
        let mut order = vec![start];
        let mut columns: Vec<usize> = self.leaves[start].columns.clone().collect();
        let mut est_rows = self.leaves[start].est_rows;
        let mut has_filter = self.leaves[start].filtered;
        let mut root_colocated = false;

        while order.len() < dim_leaves.len() {
            let mut best: Option<(usize, Vec<Pair>, bool, bool, usize, f64)> = None;
            for &idx in &dim_leaves {
                if order.contains(&idx) {
                    continue;
                }
                let coloc_first = order.len() == 1 && self.colocated(order[0], idx).is_some();
                let mut pairs = Vec::new();
                for k in self.leaves[idx].columns.clone() {
                    // Prefer the co-located partner in `order` when selecting the EC anchor.
                    let partner = order
                        .iter()
                        .copied()
                        .filter_map(|j| self.equivalent(j, k).map(|jc| (j, jc)))
                        .min_by_key(|&(j, _)| (self.colocated(j, idx).is_none(), j));
                    if let Some((_, jc)) = partner {
                        pairs.push(self.pair(jc, k)?);
                    }
                }
                if pairs.is_empty() {
                    continue;
                }
                let pk_bound = self.leaf_pk_bound_by(idx, &order);
                let l = &self.leaves[idx];
                let sel = (l.est_rows / l.base_rows.max(1.0)).clamp(1e-4, 1.0);
                let next_rows = if pk_bound {
                    (est_rows * sel).max(1.0)
                } else {
                    let src_pk_base = order
                        .iter()
                        .copied()
                        .filter(|&j| self.leaf_pk_bound_by(j, &[idx]))
                        .map(|j| self.leaves[j].base_rows)
                        .reduce(f64::min);
                    if let Some(sb) = src_pk_base {
                        ((est_rows * l.est_rows) / sb.max(1.0)).max(1.0)
                    } else {
                        ((est_rows * l.est_rows) / l.base_rows.sqrt().max(5.0)).max(1.0)
                    }
                };
                let better = match &best {
                    None => true,
                    Some((_, _, b_coloc, b_pk, b_links, b_rows)) => {
                        (!coloc_first, !pk_bound, std::cmp::Reverse(pairs.len()))
                            .cmp(&(!*b_coloc, !*b_pk, std::cmp::Reverse(*b_links)))
                            .then_with(|| next_rows.total_cmp(b_rows))
                            .is_lt()
                    }
                };
                if better {
                    let num_pairs = pairs.len();
                    best = Some((idx, pairs, coloc_first, pk_bound, num_pairs, next_rows));
                }
            }
            let (idx, pairs, coloc_first, _, _, next_rows) = best?;
            if coloc_first {
                root_colocated = true;
            }
            has_filter |= self.leaves[idx].filtered;
            est_rows = next_rows;
            order.push(idx);
            columns.extend(self.leaves[idx].columns.clone());
            plan = RelPlan::HashJoin {
                left: Box::new(plan),
                right: Box::new(self.leaves[idx].node.clone()),
                join_type: ShuffleJoinType::Inner,
                equi_pairs_sql: pairs,
                residual_on_sql: None,
            };
        }

        Some(DimSubtree {
            plan,
            order,
            columns,
            est_rows,
            has_filter,
            root_colocated,
        })
    }

    fn dim_lookup_is_unique(&self, dim_order: &[usize], lookup_classes: &HashSet<usize>) -> bool {
        let Some(&anchor) = dim_order
            .iter()
            .find(|&&i| self.pk_bound_by_classes(i, lookup_classes))
        else {
            return false;
        };
        let mut unique_set = vec![anchor];
        while unique_set.len() < dim_order.len() {
            let Some(&next) = dim_order
                .iter()
                .find(|&&i| !unique_set.contains(&i) && self.leaf_pk_bound_by(i, &unique_set))
            else {
                return false;
            };
            unique_set.push(next);
        }
        true
    }

    fn parse_derived(
        &self,
        proj: &a::Select,
        alias: &str,
        col_aliases: &[String],
    ) -> Option<DerivedSpec> {
        if !col_aliases.is_empty() && col_aliases.len() != proj.projection.len() {
            return None;
        }
        let raw = scope(&self.cols);
        let mut cols = Vec::with_capacity(proj.projection.len());
        let mut exprs = Vec::with_capacity(proj.projection.len());
        let mut is_plain_col = Vec::with_capacity(proj.projection.len());
        for (pos, it) in proj.projection.iter().enumerate() {
            let (e, default_name) = match it {
                Si::ExprWithAlias { expr, alias } => (expr, alias.value.clone()),
                Si::UnnamedExpr(e) => (e, dp::col_id_bare(e)?),
                _ => return None,
            };
            if !ex::is_deterministic_expr(e)
                || ex::expr_contains_agg(e)
                || expr_contains_any_subquery_pub(e)
            {
                return None;
            }
            let mut qualified = e.clone();
            let mut bad = false;
            let _ = sqlparser::ast::visit_expressions_mut(&mut qualified, |sub| {
                match sub {
                    E::Identifier(_) | E::CompoundIdentifier(_) => {
                        let Some(ci) = ex::try_resolve_col(&*sub, &raw) else {
                            bad = true;
                            return Break(());
                        };
                        let Some(qexpr) = self.qualified_col_expr(ci) else {
                            bad = true;
                            return Break(());
                        };
                        *sub = qexpr;
                    }
                    E::Wildcard(_) | E::QualifiedWildcard(_, _) => {
                        bad = true;
                        return Break(());
                    }
                    _ => {}
                }
                Continue(())
            });
            if bad {
                return None;
            }
            let name = col_aliases
                .get(pos)
                .cloned()
                .unwrap_or(default_name);
            let plain = ex::try_resolve_col(dp::strip_nested(e), &raw);
            cols.push(RelCol {
                alias: Some(alias.into()),
                name,
                collation: expr_collation(e, &raw),
                data_type: plain
                    .map_or(DataType::Text, |k| self.cols[k].data_type.clone()),
            });
            exprs.push(qualified);
            is_plain_col.push(plain.is_some());
        }
        Some(DerivedSpec {
            cols,
            exprs,
            is_plain_col,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn candidate(
        &self,
        fact: usize,
        header: Option<usize>,
        derived: Option<&DerivedSpec>,
        query_sql: &str,
    ) -> Option<(CompoundPlan, CandidateScore)> {
        let local_pairs: Vec<Pair> = if let Some(h) = header {
            let _ = self.colocated(fact, h)?;
            let mut lp = Vec::new();
            for fc in self.leaves[fact].columns.clone() {
                if let Some(hc) = self.equivalent(h, fc) {
                    lp.push(self.pair(fc, hc)?);
                }
            }
            if lp.is_empty() {
                return None;
            }
            lp
        } else {
            // For 2-leaf direct queries (no derived subquery, no co-located header),
            // ordinary ColocatedJoin / CompactIntBroadcastJoin is already optimal.
            if derived.is_none() && self.leaves.len() <= 2 {
                return None;
            }
            Vec::new()
        };

        let dim = self.build_dimension(fact, header)?;
        // Never shuffle a leaf that is co-located with `fact` through the Router as a broadcast
        // dimension when it can be joined locally via `ColocatedJoin` / `filtered_local`.
        if header.is_none() && dim.order.iter().any(|&d| self.colocated(fact, d).is_some()) {
            return None;
        }
        // Never invert a filtered header into an unfiltered dimension!
        if !dim.has_filter && header.is_some_and(|h| self.leaves[h].filtered) {
            return None;
        }
        if dim.est_rows > (MAX_BROADCAST_BUILD_ROWS as f64) * 2.0 {
            return None;
        }
        let fact_est = self.leaves[fact].est_rows;
        if dim.est_rows > fact_est * 1.5 && !(header.is_some() && dim.has_filter && !self.leaves[fact].filtered) {
            return None;
        }

        // Collect all crossing equivalence classes between `fact` and `dimension`.
        let mut crossing_classes = HashSet::new();
        for fc in self.leaves[fact].columns.clone() {
            if dim.columns.iter().any(|&dc| self.class[dc] == self.class[fc]) {
                crossing_classes.insert(self.class[fc]);
            }
        }
        if crossing_classes.is_empty() {
            return None;
        }
        // Refuse if `header` has a crossing equality to `dimension` NOT already implied by `fact`.
        if let Some(h) = header
            && dim
                .columns
                .iter()
                .any(|&dc| self.equivalent(h, dc).is_some() && self.equivalent(fact, dc).is_none())
        {
            return None;
        }

        // Prefer picking lookup dim columns from a leaf whose global PK is covered by crossing_classes
        // (e.g. `partsupp.ps_partkey` and `partsupp.ps_suppkey` in TPC-H Q9).
        let pk_anchor = dim
            .order
            .iter()
            .copied()
            .find(|&l| self.pk_bound_by_classes(l, &crossing_classes));
        let mut lookup_cols: Vec<(usize, usize)> = Vec::new();
        for fc in self.leaves[fact].columns.clone() {
            let cls = self.class[fc];
            if !crossing_classes.contains(&cls) {
                continue;
            }
            let dc = pk_anchor
                .and_then(|l| self.equivalent(l, fc))
                .or_else(|| dim.columns.iter().copied().find(|&c| self.class[c] == cls))?;
            lookup_cols.push((fc, dc));
        }
        if lookup_cols.is_empty() {
            return None;
        }
        let dim_unique_lookup = self.dim_lookup_is_unique(&dim.order, &crossing_classes);
        // Never broadcast a non-unique multi-row subtree onto a PK-keyed dimension leaf!
        if header.is_none()
            && !dim_unique_lookup
            && self.pk_bound_by_classes(fact, &crossing_classes)
        {
            return None;
        }

        let raw = scope(&self.cols);
        let input_cols_for_query: &[RelCol] = match derived {
            Some(d) => &d.cols,
            None => &self.cols,
        };
        let mut needed: HashSet<usize> = HashSet::new();
        let mut referenced_derived: HashSet<usize> = HashSet::new();

        // Helper: expand derived refs inside an AST `Expr` (or collect raw col refs when direct).
        let expand_ast = |e: &mut E,
                          needed: &mut HashSet<usize>,
                          ref_der: &mut HashSet<usize>|
         -> Option<()> {
            if let Some(d) = derived {
                let d_scope = scope(&d.cols);
                let mut ok = true;
                let _ = sqlparser::ast::visit_expressions_mut(e, |sub| {
                    if matches!(sub, E::Identifier(_) | E::CompoundIdentifier(_)) {
                        let Some(di) = ex::try_resolve_col(&*sub, &d_scope) else {
                            ok = false;
                            return Break(());
                        };
                        ref_der.insert(di);
                        let repl = &d.exprs[di];
                        let _: std::ops::ControlFlow<()> = visit_expressions(repl, |inner| {
                            if matches!(inner, E::Identifier(_) | E::CompoundIdentifier(_))
                                && let Some(ri) = ex::try_resolve_col(inner, &raw)
                            {
                                needed.insert(ri);
                            }
                            Continue(())
                        });
                        *sub = if d.is_plain_col[di] {
                            repl.clone()
                        } else {
                            E::Nested(Box::new(repl.clone()))
                        };
                    }
                    Continue(())
                });
                ok.then_some(())
            } else {
                let mut ok = true;
                let _ = visit_expressions(e, |sub| {
                    if matches!(sub, E::Identifier(_) | E::CompoundIdentifier(_)) {
                        if let Some(ri) = ex::try_resolve_col(sub, &raw) {
                            needed.insert(ri);
                        } else {
                            ok = false;
                            return Break(());
                        }
                    }
                    Continue(())
                });
                ok.then_some(())
            }
        };

        let expand_sql = |s: &str,
                          needed: &mut HashSet<usize>,
                          ref_der: &mut HashSet<usize>|
         -> Option<String> {
            let mut expr = (*parse_single_expr(s).ok()?).clone();
            if !ex::is_deterministic_expr(&expr) || expr_contains_any_subquery_pub(&expr) {
                return None;
            }
            expand_ast(&mut expr, needed, ref_der)?;
            Some(fmt_sql(&expr))
        };

        // Branch 1: Aggregate query -> push `FusedPartialAgg` onto the Cells!
        let mut agg_opt = try_plan_fused_agg(input_cols_for_query, query_sql, &HashMap::new()).ok()?;
        let post_query_sql;
        let output;

        if let Some(ref mut agg) = agg_opt {
            let spec = &mut agg.cell_spec;
            if let Some(ref mut w) = spec.where_sql {
                *w = expand_sql(w, &mut needed, &mut referenced_derived)?;
            }
            for g in &mut spec.group_by_sql {
                *g = expand_sql(g, &mut needed, &mut referenced_derived)?;
            }
            for item in &mut spec.agg_items {
                match &mut item.op {
                    PartialAggOp::CountStar => {}
                    PartialAggOp::Sum {
                        expr_sql,
                        distinct: false,
                    }
                    | PartialAggOp::CountExpr {
                        expr_sql,
                        distinct: false,
                    }
                    | PartialAggOp::Avg {
                        expr_sql,
                        distinct: false,
                    }
                    | PartialAggOp::Min { expr_sql }
                    | PartialAggOp::Max { expr_sql } => {
                        *expr_sql = expand_sql(expr_sql, &mut needed, &mut referenced_derived)?;
                    }
                    _ => return None,
                }
            }
            // Do not elide an unreferenced *computed* derived column which could raise an error.
            if let Some(d) = derived {
                for (i, &plain) in d.is_plain_col.iter().enumerate() {
                    if !plain && !referenced_derived.contains(&i) {
                        return None;
                    }
                }
            }
            // Let `filtered_local` handle 1-leaf unused-column filtered PK dimensions on co-located
            // chains with a zero-hash-table ExactI64 RuntimeFilter (e.g. TPC-H Q3)!
            if derived.is_none()
                && header.is_some()
                && dim.order.len() == 1
                && lookup_cols.len() == 1
                && !dim.columns.iter().any(|c| needed.contains(c))
                && self.leaves[dim.order[0]].has_single_global_pk()
                && self.leaves[dim.order[0]].filtered
            {
                return None;
            }
            post_query_sql = None;
            output = batch::GroupStage::compile(input_cols_for_query, query_sql, &HashMap::new())
                .ok()
                .flatten()
                .map(|g| g.cols().to_vec());
        } else {
            // Branch 2: Non-aggregate query -> push `[BroadcastHashJoin, ColocatedJoin]` when
            // there is a co-located header AND a filtered dimension that prunes the fact scan.
            if header.is_none() || !dim.has_filter {
                return None;
            }
            let (stmt_arc, _) = dp::get_or_cache_stmt(query_sql, true).ok()?;
            let St::Query(q_ref) = stmt_arc.as_ref() else {
                return None;
            };
            let mut q = q_ref.clone();
            if expr_contains_any_subquery_pub(q.as_ref()) {
                return None;
            }
            let Se::Select(sel) = q.body.as_mut() else {
                return None;
            };
            if dp::query_has_agg(sel)
                || sel.having.is_some()
                || crate::window::projection_has_window(&sel.projection)
            {
                return None;
            }
            let mut explicit_aliases: HashSet<String> = HashSet::new();
            for item in &mut sel.projection {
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
                        expand_ast(e, &mut needed, &mut referenced_derived)?;
                        if derived.is_some() {
                            *item = Si::ExprWithAlias {
                                expr: e.clone(),
                                alias: a::Ident::with_quote('`', orig),
                            };
                        }
                    }
                    Si::ExprWithAlias { expr, alias } => {
                        if !ex::is_deterministic_expr(expr) {
                            return None;
                        }
                        explicit_aliases.insert(alias.value.to_ascii_lowercase());
                        expand_ast(expr, &mut needed, &mut referenced_derived)?;
                    }
                    _ => return None,
                }
            }
            if let Some(ref mut w) = sel.selection {
                if !ex::is_deterministic_expr(w) {
                    return None;
                }
                expand_ast(w, &mut needed, &mut referenced_derived)?;
            }
            if let Some(ref mut ob) = q.order_by {
                let a::OrderByKind::Expressions(es) = &mut ob.kind else {
                    return None;
                };
                for o in es {
                    if let E::Identifier(id) = dp::strip_nested(&o.expr)
                        && explicit_aliases.contains(&id.value.to_ascii_lowercase())
                    {
                        continue;
                    }
                    if !ex::is_deterministic_expr(&o.expr) {
                        return None;
                    }
                    expand_ast(&mut o.expr, &mut needed, &mut referenced_derived)?;
                }
            }
            if let Some(d) = derived {
                for (i, &plain) in d.is_plain_col.iter().enumerate() {
                    if !plain && !referenced_derived.contains(&i) {
                        return None;
                    }
                }
            }
            post_query_sql = Some(fmt_sql(&St::Query(q)));
            output = None;
        }

        // Order build columns with lookup keys FIRST (so 2-key integer lookups automatically hit
        // the flat `PairI64Unique` fast path in `cell_task/compound.rs`), followed by payload cols.
        let mut build: Vec<usize> = Vec::new();
        for &(_, dc) in &lookup_cols {
            if !build.contains(&dc) {
                build.push(dc);
            }
        }
        for &dc in &dim.columns {
            if needed.contains(&dc) && !build.contains(&dc) {
                build.push(dc);
            }
        }
        let build_indices: Vec<usize> = build
            .iter()
            .map(|k| dim.columns.iter().position(|i| i == k))
            .collect::<Option<_>>()?;

        let mut stage_input_cols: Vec<RelCol> = self.leaves[fact]
            .columns
            .clone()
            .map(|i| self.cols[i].clone())
            .collect();
        if let Some(h) = header {
            stage_input_cols.extend(self.leaves[h].columns.clone().map(|i| self.cols[i].clone()));
        }
        stage_input_cols.extend(build.iter().map(|&i| self.cols[i].clone()));

        if let Some(ref mut agg) = agg_opt {
            agg.cell_spec.input_cols = stage_input_cols;
            // Verify every expanded expression resolves against `agg.cell_spec.input_cols`.
            let final_scope = scope(&agg.cell_spec.input_cols);
            let check_sql = |s: &str| -> Option<()> {
                let expr = parse_single_expr(s).ok()?;
                let mut ok = true;
                let _ = visit_expressions(expr.as_ref(), |sub| {
                    if matches!(sub, E::Identifier(_) | E::CompoundIdentifier(_))
                        && ex::try_resolve_col(sub, &final_scope).is_none()
                    {
                        ok = false;
                        Break(())
                    } else {
                        Continue(())
                    }
                });
                ok.then_some(())
            };
            if let Some(ref w) = agg.cell_spec.where_sql {
                check_sql(w)?;
            }
            for g in &agg.cell_spec.group_by_sql {
                check_sql(g)?;
            }
            for it in &agg.cell_spec.agg_items {
                if let Some(s) = it.op.expr_sql() {
                    check_sql(s)?;
                }
            }
        }

        let lookup = lookup_cols
            .iter()
            .map(|&(fc, dc)| self.pair(fc, dc))
            .collect::<Option<Vec<_>>>()?;

        let ratio_milli = ((dim.est_rows / fact_est.max(1.0)) * 1000.0).round() as i64;
        let score = (
            ratio_milli,
            !dim.has_filter,
            !dim.root_colocated,
            header.is_none(),
            !dim_unique_lookup,
            dim.order.len(),
        );
        let plan = CompoundPlan {
            fact: self.leaves[fact].node.clone(),
            header: header.map(|h| self.leaves[h].node.clone()),
            dimension: dim.plan,
            build_indices,
            lookup,
            local: local_pairs,
            agg: agg_opt,
            post_query_sql,
            output,
        };
        Some((plan, score))
    }
}

fn scope(cols: &[RelCol]) -> RowScope {
    RelTable {
        cols: cols.to_vec(),
        rows: vec![],
    }
    .build_scope()
}

pub fn plan(input: &RelPlan, query_sql: &str) -> Option<CompoundPlan> {
    if std::env::var_os("SIMPLEDB_COMPOUND_JOIN").as_deref() == Some(std::ffi::OsStr::new("off")) {
        return None;
    }

    // Support both derived-subquery wrappers (e.g. TPC-H Q9) and direct inner-join trees.
    let (join_root, derived_info) = match input {
        RelPlan::ReAlias {
            input: inner,
            alias,
            col_aliases,
            scalar_group_key: None,
        } => {
            let RelPlan::ProjectFilterAggWindow {
                input: join_node,
                query_sql: project_sql,
                scalar_subs,
            } = inner.as_ref()
            else {
                return None;
            };
            if !scalar_subs.is_empty() || !matches!(join_node.as_ref(), RelPlan::HashJoin { .. }) {
                return None;
            }
            let (stmt, _) = dp::get_or_cache_stmt(project_sql, true).ok()?;
            let St::Query(q) = stmt.as_ref() else {
                return None;
            };
            let Se::Select(s) = q.body.as_ref() else {
                return None;
            };
            if q.order_by.is_some()
                || q.limit_clause.is_some()
                || q.fetch.is_some()
                || s.selection.is_some()
                || s.having.is_some()
                || s.distinct.is_some()
                || !matches!(&s.group_by, a::GroupByExpr::Expressions(xs, m) if xs.is_empty() && m.is_empty())
            {
                return None;
            }
            (join_node.as_ref(), Some((s.clone(), alias.as_str(), col_aliases.as_slice())))
        }
        RelPlan::HashJoin {
            join_type: ShuffleJoinType::Inner,
            ..
        } => (input, None),
        _ => return None,
    };

    let g = Graph::analyze(join_root)?;
    let derived = match &derived_info {
        Some((s, alias, col_aliases)) => Some(g.parse_derived(s, alias, col_aliases)?),
        None => None,
    };

    let mut best: Option<(CompoundPlan, CandidateScore)> = None;
    for f in 0..g.leaves.len() {
        // 1. Try co-located `(fact, header)` candidates when `leaves.len() >= 3`.
        if g.leaves.len() >= 3 {
            for h in 0..g.leaves.len() {
                if h == f {
                    continue;
                }
                if let Some((cand, score)) = g.candidate(f, Some(h), derived.as_ref(), query_sql)
                    && best.as_ref().is_none_or(|(_, bs)| score < *bs)
                {
                    best = Some((cand, score));
                }
            }
        }
        // 2. Try single-`fact` (no co-located `header`) candidates.
        if let Some((cand, score)) = g.candidate(f, None, derived.as_ref(), query_sql)
            && best.as_ref().is_none_or(|(_, bs)| score < *bs)
        {
            best = Some((cand, score));
        }
    }
    best.map(|(p, _)| p)
}
