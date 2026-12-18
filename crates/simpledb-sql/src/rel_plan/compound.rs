//! Reassociate a bounded inner-join block around two colocated pairs.
//! A two-column key on the bridge lets us filter the fact scan, then do an
//! exact lookup while retaining payloads needed by the final aggregate.
use super::*;
use crate::cell_task::{FusedAggPlan, try_plan_fused_agg};
use crate::partial_agg::PartialAggOp;

type Pair = (String, String);

#[derive(Debug, Clone)]
pub struct CompoundPlan {
    pub fact: RelPlan,
    pub header: RelPlan,
    pub dimension: RelPlan,
    pub build_indices: Vec<usize>,
    pub lookup: [Pair; 2],
    pub local: Pair,
    pub agg: FusedAggPlan,
    pub output: Vec<RelCol>,
}

struct Leaf<'a> {
    node: &'a RelPlan,
    meta: &'a GlobalTableMeta,
    filtered: bool,
    columns: std::ops::Range<usize>,
}

impl Leaf<'_> {
    fn has_global_key(&self) -> bool {
        let schema = &self.meta.schema;
        !schema.has_implicit_rowid
            && schema.partition.as_ref().is_some_and(|spec| {
                spec.partition_columns()
                    .iter()
                    .all(|name| schema.primary_key.iter().any(|pk| ieq(pk, name)))
            })
    }
}

#[derive(Default)]
struct Graph<'a> {
    leaves: Vec<Leaf<'a>>,
    cols: Vec<RelCol>,
    class: Vec<usize>,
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
                let start = self.cols.len();
                self.cols.extend_from_slice(cols);
                self.leaves.push(Leaf {
                    node: p,
                    meta,
                    filtered: !scan.filters().is_empty(),
                    columns: start..self.cols.len(),
                });
            }
            _ => return None,
        }
        Some(())
    }

    // Equality is transitive in this domain. Refuse coercions and cycles
    // implying a same-table predicate, which would require an extra filter.
    fn analyze(p: &'a RelPlan) -> Option<Self> {
        let mut g = Self::default();
        let mut edges = vec![];
        g.collect(p, &mut edges)?;
        if g.leaves.len() < 4 {
            return None;
        }
        let scope = scope(&g.cols);
        let resolve = |s: &str| {
            let i = ex::try_resolve_col(parse_single_expr(s).ok()?.as_ref(), &scope)?;
            matches!(
                g.cols[i].data_type,
                DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
            )
            .then_some(i)
        };
        g.class = (0..g.cols.len()).collect();
        for (l, r) in edges {
            let (li, ri) = (resolve(l)?, resolve(r)?);
            if li == ri {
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

    fn colocated(&self, l: usize, r: usize) -> Option<(usize, usize)> {
        let a = self.leaves[l].meta.schema.partition.as_ref()?;
        let b = self.leaves[r].meta.schema.partition.as_ref()?;
        if !a.is_colocated_with(b) {
            return None;
        }
        let (lp, rp) = (a.partition_columns(), b.partition_columns());
        let ([left], [right]) = (lp.as_slice(), rp.as_slice()) else {
            return None;
        };
        let (li, ri) = (self.key(l, left)?, self.key(r, right)?);
        (self.class[li] == self.class[ri]).then_some((li, ri))
    }

    // Each extra input must be attached by its full PK, so the dimension
    // joins cannot multiply the rows of the bridge. Include every other
    // equality to already bound leaves, not just the PK edge.
    fn dimension(
        &self,
        fact: usize,
        header: usize,
        bridge: usize,
    ) -> Option<(RelPlan, Vec<usize>)> {
        let mut plan = self.leaves[bridge].node.clone();
        let mut order = vec![bridge];
        let mut columns: Vec<_> = self.leaves[bridge].columns.clone().collect();
        while order.len() + 2 < self.leaves.len() {
            let (idx, pairs) = self.leaves.iter().enumerate().find_map(|(i, l)| {
                if i == fact || i == header || order.contains(&i) || !l.has_global_key() {
                    return None;
                }
                if order.len() == 1 && (!l.filtered || self.colocated(bridge, i).is_none()) {
                    return None;
                }
                let [name] = l.meta.schema.primary_key.as_slice() else {
                    return None;
                };
                let pk = self.key(i, name)?;
                let linked = |c: usize| order.iter().find_map(|&j| self.equivalent(j, c));
                linked(pk)?;
                let pairs = l
                    .columns
                    .clone()
                    .filter_map(|k| linked(k).map(|j| self.pair(j, k)))
                    .collect::<Option<Vec<_>>>()?;
                Some((i, pairs))
            })?;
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
        Some((plan, columns))
    }

    fn candidate(
        &self,
        fact: usize,
        header: usize,
        bridge: usize,
        proj: &a::Select,
        alias: &str,
        stmt: &str,
    ) -> Option<CompoundPlan> {
        let [id] = self.leaves[header].meta.schema.primary_key.as_slice() else {
            return None;
        };
        let (fk, pk) = self.colocated(fact, header)?;
        if self.key(header, id)? != pk {
            return None;
        }
        let [k1, k2] = self.leaves[bridge].meta.schema.primary_key.as_slice() else {
            return None;
        };
        if !self.leaves[bridge].has_global_key() || !self.leaves[header].has_global_key() {
            return None;
        }
        let (b1, b2) = (self.key(bridge, k1)?, self.key(bridge, k2)?);
        let (f1, f2) = (self.equivalent(fact, b1)?, self.equivalent(fact, b2)?);
        if f1 == fk || f2 == fk {
            return None;
        }
        let (dimension, dim_cols) = self.dimension(fact, header, bridge)?;
        // Do not lose a fourth crossing equality during reassociation.
        if dim_cols.iter().any(|&i| {
            self.equivalent(header, i).is_some()
                || self.equivalent(fact, i).is_some_and(|k| k != f1 && k != f2)
        }) {
            return None;
        }
        if self.leaves[header]
            .columns
            .clone()
            .any(|i| i != pk && self.equivalent(fact, i).is_some())
        {
            return None;
        }
        let mut needed = HashSet::new();
        let raw = scope(&self.cols);
        let mut derived = vec![];
        let mut expressions = vec![];
        for it in &proj.projection {
            let (e, name) = match it {
                Si::ExprWithAlias { expr, alias } => (expr, alias.value.clone()),
                Si::UnnamedExpr(e) => (e, dp::col_id_bare(e)?),
                _ => return None,
            };
            if !ex::is_deterministic_expr(e) || ex::expr_contains_agg(e) {
                return None;
            }
            if visit_expressions(e, |sub| {
                match sub {
                    E::Identifier(_) | E::CompoundIdentifier(_) => {
                        let Some(i) = ex::try_resolve_col(sub, &raw) else {
                            return Break(());
                        };
                        if matches!(self.cols[i].data_type, DataType::Float | DataType::Double) {
                            return Break(());
                        }
                        needed.insert(i);
                    }
                    E::Extract { .. }
                    | E::Nested(_)
                    | E::Value(_)
                    | E::BinaryOp {
                        op: Op::Plus | Op::Minus | Op::Multiply,
                        ..
                    } => {}
                    _ => return Break(()),
                }
                Continue(())
            })
            .is_break()
            {
                return None;
            }
            derived.push(RelCol {
                alias: Some(alias.into()),
                name,
                collation: expr_collation(e, &raw),
                data_type: ex::try_resolve_col(e, &raw)
                    .map_or(DataType::Text, |k| self.cols[k].data_type.clone()),
            });
            expressions.push(fmt_sql(e));
        }
        let projected = scope(&derived);
        let mut referenced = HashSet::new();
        let mut expand = |s: &str| {
            let i = ex::try_resolve_col(parse_single_expr(s).ok()?.as_ref(), &projected)?;
            referenced.insert(i);
            expressions.get(i).cloned()
        };
        let mut agg = try_plan_fused_agg(&derived, stmt, &HashMap::new()).ok()??;
        let spec = &mut agg.cell_spec;
        if spec.where_sql.is_some() || spec.group_by_sql.is_empty() {
            return None;
        }
        for s in &mut spec.group_by_sql {
            *s = expand(s)?;
        }
        for item in &mut spec.agg_items {
            match &mut item.op {
                PartialAggOp::Sum {
                    expr_sql,
                    distinct: false,
                }
                | PartialAggOp::CountExpr {
                    expr_sql,
                    distinct: false,
                } => *expr_sql = expand(expr_sql)?,
                _ => return None,
            }
        }
        // Do not elide an unused computed column which could raise an error.
        if referenced.len() != expressions.len() {
            return None;
        }
        let build = [b1, b2]
            .into_iter()
            .chain(
                dim_cols
                    .iter()
                    .copied()
                    .filter(|k| *k != b1 && *k != b2 && needed.contains(k)),
            )
            .collect::<Vec<_>>();
        let build_indices = build
            .iter()
            .map(|k| dim_cols.iter().position(|i| i == k))
            .collect::<Option<_>>()?;
        spec.input_cols = self.leaves[fact]
            .columns
            .clone()
            .chain(self.leaves[header].columns.clone())
            .chain(build)
            .map(|i| self.cols[i].clone())
            .collect();
        Some(CompoundPlan {
            fact: self.leaves[fact].node.clone(),
            header: self.leaves[header].node.clone(),
            dimension,
            build_indices,
            lookup: [self.pair(f1, b1)?, self.pair(f2, b2)?],
            local: self.pair(fk, pk)?,
            agg,
            output: batch::GroupStage::compile(&derived, stmt, &HashMap::new())
                .ok()??
                .cols()
                .to_vec(),
        })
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
        query_sql: project_sql,
        scalar_subs,
    } = input.as_ref()
    else {
        return None;
    };
    if !scalar_subs.is_empty()
        || !col_aliases.is_empty()
        || !matches!(input.as_ref(), RelPlan::HashJoin { .. })
    {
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
        || !matches!(&s.group_by,a::GroupByExpr::Expressions(xs,m) if xs.is_empty()&&m.is_empty())
    {
        return None;
    }
    let g = Graph::analyze(input)?;
    for (f, _) in g.leaves.iter().enumerate() {
        for (h, _) in g.leaves.iter().enumerate().filter(|(h, _)| *h != f) {
            for (b, _) in g
                .leaves
                .iter()
                .enumerate()
                .filter(|(b, _)| *b != f && *b != h)
            {
                if let Some(p) = g.candidate(f, h, b, s, alias, query_sql) {
                    return Some(p);
                }
            }
        }
    }
    None
}
