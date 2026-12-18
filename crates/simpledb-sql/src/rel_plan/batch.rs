//! Compiled operators for the router's partition-at-a-time relational executor.
//! Hashes select candidate buckets only. Equality is rechecked with the SQL collation.
use super::*;
use std::hash::{DefaultHasher, Hash, Hasher};

struct Pair {
    left: EvalStep,
    right: EvalStep,
    coll: Collation,
}

pub struct MatchKeys {
    scopes: [RowScope; 2],
    equal: Vec<Pair>,
    unequal: Vec<Pair>,
    residual: Option<(RowScope, PredStep)>,
}

impl MatchKeys {
    pub fn compile(
        left: &[RelCol],
        right: &[RelCol],
        keys: &[(String, String)],
        neq: &[(String, String)],
        on: Option<&str>,
        membership: bool,
    ) -> DbResult<Self> {
        let scope = |cols: &[RelCol]| {
            RelTable {
                cols: cols.to_vec(),
                rows: vec![],
            }
            .build_scope()
        };
        let scopes = [scope(left), scope(right)];
        let pair = |(l, r): &(String, String)| -> DbResult<Pair> {
            let l = parse_single_expr(l)?;
            let (right_step, coll) = if membership {
                if right.len() != 1 {
                    return Err(sem(format!("Operand should contain 1 column(s), got {}", right.len())));
                }
                (EvalStep::Col(0), right[0].collation)
            } else {
                let r = parse_single_expr(r)?;
                (EvalStep::compile(&r, &scopes[1]), expr_collation(&r, &scopes[1]))
            };
            Ok(Pair {
                left: EvalStep::compile(&l, &scopes[0]),
                right: right_step,
                coll: combine_collation(expr_collation(&l, &scopes[0]), coll),
            })
        };
        let equal = keys.iter().map(pair).collect::<DbResult<_>>()?;
        let unequal = neq.iter().map(pair).collect::<DbResult<_>>()?;
        let residual = if let Some(sql) = on {
            let s = scope(&[left, right].concat());
            let p = PredStep::compile(parse_single_expr(sql)?.as_ref(), &s);
            Some((s, p))
        } else {
            None
        };
        Ok(Self {
            scopes,
            equal,
            unequal,
            residual,
        })
    }

    pub fn hash(&self, row: &[Datum], side: usize) -> DbResult<Option<u64>> {
        let mut h = DefaultHasher::new();
        for pair in &self.equal {
            let v = if side == 0 { &pair.left } else { &pair.right }.eval(row, &self.scopes[side])?;
            if v.is_null() {
                return Ok(None);
            }
            EqKey::from_datum(&v, pair.coll).hash(&mut h);
        }
        Ok(Some(h.finish()))
    }

    pub fn matches(&self, left: &[Datum], right: &[Datum]) -> DbResult<bool> {
        for (pairs, equal) in [(&self.equal, true), (&self.unequal, false)] {
            for pair in pairs {
                let l = pair.left.eval(left, &self.scopes[0])?;
                let r = pair.right.eval(right, &self.scopes[1])?;
                if l.is_null() || r.is_null() || (cmp_datum_collation(&l, &r, pair.coll) == Ordering::Equal) != equal {
                    return Ok(false);
                }
            }
        }
        if let Some((sc, p)) = &self.residual {
            return p.eval(&[left, right].concat(), sc);
        }
        Ok(true)
    }
}

pub struct GroupStage {
    query: Box<a::Query>,
    scope: RowScope,
    pred: Option<PredStep>,
    agg: InMemoryGroupAgg,
    cols: Vec<RelCol>,
    colls: Vec<Collation>,
    order: Vec<(usize, bool, Option<bool>)>,
    limit: Option<usize>,
    offset: usize,
    distinct: bool,
}
impl GroupStage {
    pub fn compile(input: &[RelCol], sql: &str, scalars: &HashMap<String, Datum>) -> DbResult<Option<Self>> {
        let (stmt, _) = dp::get_or_cache_stmt(sql, true)?;
        let St::Query(q) = stmt.as_ref() else { return Ok(None) };
        let mut query = q.clone();
        substitute_scalars(&mut query, scalars);
        let Se::Select(sel) = query.body.as_ref() else {
            return Ok(None);
        };
        if !dp::query_has_agg(sel) || crate::window::projection_has_window(&sel.projection) {
            return Ok(None);
        }
        let scope = RelTable {
            cols: input.to_vec(),
            rows: vec![],
        }
        .build_scope();
        let pred = sel.selection.as_ref().map(|e| PredStep::compile(e, &scope));
        let (agg, meta, colls, hidden) = InMemoryGroupAgg::compile(sel, query.order_by.as_ref(), &scope, true, false)?;
        let vis = meta.len() - hidden;
        let cols = meta
            .into_iter()
            .take(vis)
            .zip(&colls)
            .map(|(c, &collation)| RelCol {
                alias: None,
                name: c.name,
                data_type: parse_col_type_hint(&c.data_type),
                collation,
            })
            .collect();
        let order = match query.order_by.as_ref().map(|o| &o.kind) {
            Some(a::OrderByKind::Expressions(es)) => es
                .iter()
                .enumerate()
                .map(|(i, e)| {
                    (
                        vis + i,
                        matches!(e.options.sort, Some(a::OrderBySort::Desc)),
                        e.options.nulls_first,
                    )
                })
                .collect(),
            _ => vec![],
        };
        let (limit, offset) = dp::extract_limit_offset(&query)?;
        let distinct = sel.distinct.is_some();
        Ok(Some(Self {
            query,
            scope,
            pred,
            agg,
            cols,
            colls,
            order,
            limit,
            offset,
            distinct,
        }))
    }
    pub fn cols(&self) -> &[RelCol] {
        &self.cols
    }
    pub fn grouped(&self) -> bool {
        !self.agg.group_steps.is_empty()
    }
    pub fn needs_final_sort(&self) -> bool {
        self.distinct || !self.order.is_empty() || self.limit.is_some() || self.offset > 0
    }
    /// A bucket emits final, disjoint groups after HAVING. DISTINCT can still
    /// collapse rows from different buckets, so it must see the full result.
    pub fn ordered_prefix(&self) -> Option<usize> {
        if self.distinct || self.order.is_empty() || !crate::qos::batch_pipeline_enabled() {
            return None;
        }
        self.offset.checked_add(self.limit?).filter(|&n| n <= 4096)
    }
    pub fn keep_prefix(&self, rows: &mut Vec<Row>, n: usize) {
        if rows.len() > n {
            crate::dist_cell::sort_and_slice_collated_nf(rows, &self.order, 0, Some(n), &self.colls);
        }
    }
    pub fn accept(&self, row: &[Datum]) -> DbResult<bool> {
        match &self.pred {
            Some(p) => p.eval(row, &self.scope),
            None => Ok(true),
        }
    }
    pub fn partition(&self, row: &[Datum]) -> DbResult<u64> {
        let mut h = DefaultHasher::new();
        for (s, &c) in self.agg.group_steps.iter().zip(&self.agg.group_colls) {
            EqKey::from_datum(&s.eval(row, &self.scope)?, c).hash(&mut h);
        }
        Ok(h.finish())
    }
    pub fn feed(&mut self, row: &[Datum], budget: &mut CellBudget) -> DbResult<()> {
        self.agg.feed_row(row, &self.scope, budget)
    }
    pub fn flush(&mut self, budget: &mut CellBudget) -> DbResult<Vec<Row>> {
        let Se::Select(sel) = self.query.body.as_ref() else {
            unreachable!()
        };
        let fresh = InMemoryGroupAgg::compile(sel, self.query.order_by.as_ref(), &self.scope, true, false)?.0;
        let mut rows = vec![];
        std::mem::replace(&mut self.agg, fresh).finish_into(budget, &mut rows)?;
        Ok(rows)
    }
    pub fn finish(&self, rows: &mut Vec<Row>, qos: &QueryQos) -> DbResult<()> {
        let vis = self.cols.len();
        sort_dedup_slice_collated(
            rows,
            vis,
            self.distinct,
            &self.order,
            self.offset,
            self.limit,
            &self.colls,
            Some(qos),
        )?;
        for row in rows {
            row.truncate(vis);
        }
        Ok(())
    }
}
pub fn substitute_scalars<N: a::VisitMut>(node: &mut N, values: &HashMap<String, Datum>) {
    if values.is_empty() {
        return;
    }
    let _: std::ops::ControlFlow<()> = sqlparser::ast::visit_expressions_mut(node, |e| {
        if let E::Identifier(id) = e
            && let Some(val) = values.get(&id.value)
        {
            *e = ex::datum_to_ast_expr(val);
        }
        Continue(())
    });
}

/// LIMIT, windows, ordering and deduplication require a global finishing step.
pub fn page_local(sql: &str) -> DbResult<bool> {
    let (stmt, _) = dp::get_or_cache_stmt(sql, true)?;
    let St::Query(q) = stmt.as_ref() else { return Ok(false) };
    let Se::Select(s) = q.body.as_ref() else { return Ok(false) };
    Ok(q.order_by.is_none()
        && q.limit_clause.is_none()
        && q.fetch.is_none()
        && s.distinct.is_none()
        && !dp::query_has_agg(s)
        && !crate::window::projection_has_window(&s.projection))
}
