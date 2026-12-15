//! Hash join over a sequence of pages, with one aggregate/output budget for all partitions.
use super::*;
use crate::partial_agg::{AccState, PartialAggOp};
use serde::{Deserialize, Serialize};
use sqlparser::ast::{BinaryOperator, visit_expressions};
use std::{
    hash::{DefaultHasher, Hash, Hasher},
    ops::ControlFlow,
};

/// Per-input projection and predicates evaluated against the original schema
/// on the Cell, or after applying staged writes on the Router.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinScan {
    alias: String,
    columns: Vec<usize>,
    filters: Vec<String>,
}

impl JoinScan {
    pub fn plan(
        schema: &Schema,
        alias: &str,
        key: &str,
        push_where: bool,
        sql: &str,
        params: &[D],
    ) -> DbResult<Self> {
        let (sel, _, _) = parse_select(sql, params)?;
        let mut required = HashSet::from([key.to_ascii_lowercase()]);
        let mut wildcard = sel.projection.iter().any(|item| match item {
            SelectItem::Wildcard(_) => true,
            SelectItem::QualifiedWildcard(
                ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                _,
            ) => object_name_last(name).eq_ignore_ascii_case(alias),
            SelectItem::QualifiedWildcard(_, _) => true,
            _ => false,
        });
        // Keep both copies of any ambiguous name, so the original expression
        // resolver still reports ambiguities. ORDER BY keys are projected by the planner.
        let _ = visit_expressions(sel.as_ref(), |e| {
            match e {
                E::Identifier(id) => {
                    required.insert(id.value.to_ascii_lowercase());
                }
                E::CompoundIdentifier(ids) => {
                    if let [.., table, id] = ids.as_slice()
                        && table.value.eq_ignore_ascii_case(alias)
                    {
                        required.insert(id.value.to_ascii_lowercase());
                    }
                }
                E::Wildcard(_) | E::QualifiedWildcard(_, _) => wildcard = true,
                _ => {}
            }
            ControlFlow::<()>::Continue(())
        });
        let columns = schema
            .columns
            .iter()
            .enumerate()
            .filter_map(|(i, c)| {
                (wildcard || required.contains(&c.name.to_ascii_lowercase())).then_some(i)
            })
            .collect();
        let mut filters = Vec::new();
        if push_where && let Some(expr) = &sel.selection {
            push_filters(expr, alias, &mut filters);
        }
        Ok(Self {
            alias: alias.into(),
            columns,
            filters,
        })
    }

    pub fn metadata(&self, schema: &Schema) -> Vec<CM> {
        self.columns
            .iter()
            .map(|&i| {
                let col = &schema.columns[i];
                meta(col.name.clone(), col.data_type.to_string())
            })
            .collect()
    }

    pub fn apply(&self, schema: &Schema, mut rows: Vec<Row>) -> DbResult<Vec<Row>> {
        if self.columns.windows(2).any(|w| w[0] >= w[1])
            || self
                .columns
                .last()
                .is_some_and(|i| *i >= schema.columns.len())
        {
            return Err(sem("invalid JOIN projection"));
        }
        let scope = table_scope(schema, Some(&self.alias));
        let filters = self
            .filters
            .iter()
            .map(|s| parse_single_expr(s))
            .collect::<DbResult<Vec<_>>>()?;
        let mut n = 0;
        'row: for i in 0..rows.len() {
            let row = &mut rows[i];
            for pred in &filters {
                if !eval_predicate(pred, row, &scope)? {
                    continue 'row;
                }
            }
            for (out, &src) in self.columns.iter().enumerate() {
                if src >= row.len() {
                    return Err(DbError::Corruption("short JOIN row".into()));
                }
                row.swap(out, src);
            }
            row.truncate(self.columns.len());
            rows.swap(i, n);
            n += 1;
        }
        rows.truncate(n);
        Ok(rows)
    }
}

// Push only deterministic single-side comparisons. A left join's nullable side
// must stay intact until after null extension, even for e.g. WHERE r.id IS NULL.
fn push_filters(e: &E, alias: &str, filters: &mut Vec<String>) {
    use BinaryOperator::*;
    let local = |x: &E| matches!(x, E::CompoundIdentifier(ids) if ids.len()==2 && ids[0].value.eq_ignore_ascii_case(alias));
    let safe = match e {
        E::Nested(expr) => return push_filters(expr, alias, filters),
        E::BinaryOp {
            left,
            op: And,
            right,
        } => {
            push_filters(left, alias, filters);
            return push_filters(right, alias, filters);
        }
        E::BinaryOp {
            left,
            op: Eq | NotEq | Gt | Lt | GtEq | LtEq,
            right,
        } => {
            (local(left) && matches!(right.as_ref(), E::Value(_)))
                || (local(right) && matches!(left.as_ref(), E::Value(_)))
        }
        E::IsNull(x) | E::IsNotNull(x) => local(x),
        _ => false,
    };
    if safe {
        filters.push(crate::parser::format_mysql_node(e));
    }
}

struct JoinAgg {
    op: PartialAggOp,
    state: AccState,
    arg: Option<Arc<E>>,
    coll: C,
}

/// One query's output and aggregate state, shared by all hash partitions.
/// Apply the final global sort, DISTINCT and slice only after `finish`.
pub struct Join {
    keys: [usize; 2],
    collation: C,
    outer: bool,
    slow: bool,
    scope: RowScope,
    filter: Option<E>,
    null_right: Row,
    projection: Projection,
    aggs: Vec<JoinAgg>,
    out: Vec<Row>,
    cap: Option<usize>,
    lsn: Lsn,
    pub(super) budget: CellBudget,
}

pub struct JoinIndex<'a> {
    rows: &'a [Row],
    index: HashMap<EqKey, Vec<usize>>,
    slow: bool,
    index_bytes: u64,
}

impl Join {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        left: &Schema,
        right: Option<&Schema>,
        la: &str,
        lc: &[CM],
        l_ki: usize,
        ra: &str,
        rc: &[CM],
        r_ki: usize,
        is_left: bool,
        sql: &str,
        params: &[D],
        lsn: Lsn,
    ) -> DbResult<Self> {
        let mut scope = RowScope::default();
        let mut slow = false;
        let mut bytes = false;
        let mut collation = C::Utf8mb4Bin;
        for (side, (s, alias, cols, idx)) in [(Some(left), la, lc, l_ki), (right, ra, rc, r_ki)]
            .into_iter()
            .enumerate()
        {
            if idx >= cols.len() {
                return Err(sem("invalid JOIN key"));
            }
            for (i, c) in cols.iter().enumerate() {
                let col = s.and_then(|s| s.column_index(&c.name).and_then(|k| s.columns.get(k)));
                let cc = col.map_or(C::Utf8mb4Bin, |c| c.collation);
                if i == idx
                    && let Some(col) = col
                {
                    collation = if side == 0 {
                        cc
                    } else {
                        combine_collation(collation, cc)
                    };
                    slow |= matches!(col.data_type, DT::Json);
                    bytes |= matches!(col.data_type, DT::Blob);
                }
                scope.bindings.push(ColumnBinding {
                    table_alias: Some(alias.into()),
                    col_name: c.name.clone(),
                    index: scope.bindings.len(),
                    collation: cc,
                });
            }
        }
        let (sel, order, (limit, offset)) = parse_select(sql, params)?;
        let li: Vec<_> = (0..lc.len()).collect();
        let ri: Vec<_> = (lc.len()..lc.len() + rc.len()).collect();
        let mut projection = Projection::compile(&[(la, lc, &li), (ra, rc, &ri)], &sel, &scope)?;
        let mut aggs = Vec::new();
        if dp::query_has_agg(&sel) {
            if sel.having.is_some()
                || !matches!(sel.group_by, ast::GroupByExpr::Expressions(ref v, _) if v.is_empty())
            {
                return Err(unsup("grouped distributed JOIN"));
            }
            for (it, col) in sel.projection.iter().zip(&mut projection.cols) {
                let e = match it {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
                    _ => return Err(unsup("invalid JOIN aggregate")),
                };
                let E::Function(f) = e else {
                    return Err(unsup("JOIN aggregate expression"));
                };
                if matches!(it, SelectItem::UnnamedExpr(_)) {
                    col.name = e.to_string();
                }
                let op = dp::parse_agg_op(f).ok_or_else(|| unsup("JOIN aggregate function"))?;
                let arg = op
                    .parts()
                    .map(|(_, e, _)| parse_single_expr(e))
                    .transpose()?;
                let coll = arg
                    .as_ref()
                    .map_or(C::Utf8mb4Bin, |e| expr_collation(e, &scope));
                aggs.push(JoinAgg {
                    state: AccState::empty_for(&op),
                    op,
                    arg,
                    coll,
                });
            }
        }
        let cap = if order.is_none() && sel.distinct.is_none() && aggs.is_empty() {
            limit.map(|k| k.saturating_add(offset))
        } else {
            None
        };
        Ok(Self {
            keys: [l_ki, r_ki],
            collation,
            outer: is_left,
            slow: slow || (bytes && collation.normalizes_keys()),
            scope,
            filter: sel.selection,
            null_right: vec![D::Null; rc.len()],
            projection,
            aggs,
            out: Vec::new(),
            cap,
            lsn,
            budget: CellBudget::new(),
        })
    }

    pub fn check_deadline(&self) -> DbResult<()> {
        self.budget.check_deadline()
    }

    pub fn done(&self) -> bool {
        self.cap.is_some_and(|k| self.out.len() >= k)
    }

    /// Co-partition both inputs using exactly the same equality as the index.
    /// Keys requiring pairwise comparison must stay together.
    pub fn partition_hash(&self, row: &Row, right: bool) -> DbResult<u64> {
        let key = row
            .get(self.keys[right as usize])
            .ok_or_else(|| DbError::Corruption("short JOIN row".into()))?;
        if self.slow {
            return Ok(0);
        }
        let mut h = DefaultHasher::new();
        EqKey::from_datum(key, self.collation).hash(&mut h);
        Ok(h.finish())
    }

    pub fn build<'a>(&self, rows: &'a [Row]) -> DbResult<JoinIndex<'a>> {
        let mut index: HashMap<EqKey, Vec<usize>> = HashMap::new();
        let mut temp = CellBudget::new();
        let slow = self.slow
            || rows.iter().any(|r| {
                r.get(self.keys[1]).is_some_and(|k| {
                    matches!(k, D::Jsonb(_))
                        || (self.collation.normalizes_keys() && matches!(k, D::Bytes(_)))
                })
            });
        if !slow {
            for (i, row) in rows.iter().enumerate() {
                self.budget.tick(i)?;
                if let Some(k) = row.get(self.keys[1]).filter(|d| !d.is_null()) {
                    let ek = EqKey::from_datum(k, self.collation);
                    temp.charge_mem(if index.contains_key(&ek) {
                        8
                    } else {
                        approx_row_bytes(std::slice::from_ref(k)) + 48
                    })?;
                    index.entry(ek).or_default().push(i);
                }
            }
        }
        Ok(JoinIndex {
            rows,
            index,
            slow,
            index_bytes: temp.mem,
        })
    }

    pub fn probe(&mut self, build: &JoinIndex<'_>, rows: &[Row]) -> DbResult<()> {
        // Account for the live index during the probe, then release its charge.
        // Different spill partitions never keep their indexes live together.
        self.budget.charge_mem(build.index_bytes)?;
        for (i, left) in rows.iter().enumerate() {
            if self.done() {
                break;
            }
            self.budget.tick(i)?;
            let mut any = false;
            if let Some(k) = left.get(self.keys[0]).filter(|v| !v.is_null()) {
                if build.slow
                    || matches!(k, D::Jsonb(_))
                    || (self.collation.normalizes_keys() && matches!(k, D::Bytes(_)))
                {
                    for (j, right) in build.rows.iter().enumerate() {
                        self.budget.tick(j)?;
                        if right.get(self.keys[1]).is_some_and(|r| {
                            !r.is_null()
                                && cmp_datum_collation(k, r, self.collation) == Ordering::Equal
                        }) {
                            any = true;
                            self.emit(left, Some(right))?;
                            if self.done() {
                                break;
                            }
                        }
                    }
                } else if let Some(ids) = build.index.get(&EqKey::from_datum(k, self.collation)) {
                    any = true;
                    for (j, &id) in ids.iter().enumerate() {
                        self.budget.tick(j)?;
                        self.emit(left, Some(&build.rows[id]))?;
                        if self.done() {
                            break;
                        }
                    }
                }
            }
            if !any && self.outer {
                self.emit(left, None)?;
            }
        }
        self.budget.mem -= build.index_bytes;
        Ok(())
    }

    fn emit(&mut self, left: &Row, right: Option<&Row>) -> DbResult<()> {
        let row = [
            left.as_slice(),
            right.unwrap_or(&self.null_right).as_slice(),
        ]
        .concat();
        if let Some(pred) = &self.filter
            && !eval_predicate(pred, &row, &self.scope)?
        {
            return Ok(());
        }
        if self.aggs.is_empty() {
            let projected = self.projection.eval(&row, &self.scope)?;
            self.budget.charge_row(&projected)?;
            self.out.push(projected);
        } else {
            for agg in &mut self.aggs {
                let v = match &agg.arg {
                    Some(expr) => eval_expr(expr, &row, &self.scope)?,
                    None => D::Int64(1),
                };
                agg.state.feed(&v, agg.coll, &mut self.budget)?;
            }
        }
        Ok(())
    }

    pub fn finish(self) -> DbResult<(ExecOut, Vec<C>)> {
        let mut out = self.out;
        if !self.aggs.is_empty() {
            out.push(
                self.aggs
                    .into_iter()
                    .map(|agg| agg.state.finalize(&agg.op, agg.coll))
                    .collect(),
            );
        }
        Ok((
            rows_out(self.projection.cols, out, self.lsn),
            self.projection.colls,
        ))
    }
}
