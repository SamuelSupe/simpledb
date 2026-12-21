//! Hash join over a sequence of pages, with one aggregate/output budget for all partitions.
use super::*;
mod direct;
use crate::collated_ops::{InMemoryGroupAgg, PredStep, expand_select_aliases};
use serde::{Deserialize, Serialize};
use sqlparser::ast::{BinaryOperator, visit_expressions};
use std::{hash::{DefaultHasher, Hash, Hasher}, ops::ControlFlow};
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JoinScan { alias: String, columns: Vec<usize>, filters: Vec<String> }

/// Pre-compiled `JoinScan` avoiding per-page SQL filter reparsing and `RowScope` rebuilds,
/// while deriving column-pruning mask and physical PK key range for zero-wire-change pushdown.
pub struct CompiledJoinScan {
    columns: Vec<usize>,
    scope: RowScope,
    filters: Vec<(Option<CompiledPred>, Arc<E>)>,
    raw_preds: crate::vec_batch::ExtractedRawPreds,
    needed_mask: Option<Vec<bool>>,
    pk_range: Option<(Bytes, Bytes)>,
}
impl CompiledJoinScan {
    pub fn needed_mask(&self) -> Option<&[bool]> { self.needed_mask.as_deref() }
    pub fn pk_range(&self) -> Option<(&Bytes, &Bytes)> { self.pk_range.as_ref().map(|(lo, hi)| (lo, hi)) }
    pub fn raw_preds(&self) -> &[simpledb_common::codec::RawColPred] { &self.raw_preds.preds }
    pub fn filters_fully_covered(&self) -> bool { self.filters.is_empty() || self.raw_preds.fully_covered }
    #[inline]
    pub fn eval_filters(&self, row: &[Datum]) -> DbResult<bool> {
        for (cp, pred) in &self.filters {
            let ok = match cp {
                Some(c) => c.eval(row)?,
                None => eval_predicate(pred, row, &self.scope)?,
            };
            if !ok {
                return Ok(false);
            }
        }
        Ok(true)
    }
    #[inline]
    pub fn eval_raw(&self, raw: &[u8]) -> DbResult<bool> {
        if self.raw_preds.is_empty() {
            return Ok(true);
        }
        simpledb_common::codec::eval_raw_row_preds(raw, &self.raw_preds.preds, self.raw_preds.max_col)
    }
    pub fn project(&self, row: &mut Row) -> DbResult<bool> {
        for (cp, pred) in &self.filters {
            let ok = match cp {
                Some(c) => c.eval(row)?,
                None => eval_predicate(pred, row, &self.scope)?,
            };
            if !ok { return Ok(false); }
        }
        for (out, &src) in self.columns.iter().enumerate() {
            if src >= row.len() { return Err(DbError::Corruption("short JOIN row".into())); }
            row.swap(out, src);
        }
        row.truncate(self.columns.len());
        Ok(true)
    }
    /// Evaluate residual filters on a reusable scratch `row` and extract ONLY the
    /// projected columns into a right-sized `Vec<Datum>` (avoiding full-schema-width
    /// capacity retention and per-row scratch allocations).
    pub fn project_out(&self, row: &mut Row) -> DbResult<Option<Row>> {
        for (cp, pred) in &self.filters {
            let ok = match cp {
                Some(c) => c.eval(row)?,
                None => eval_predicate(pred, row, &self.scope)?,
            };
            if !ok { return Ok(None); }
        }
        let mut out = Vec::with_capacity(self.columns.len());
        for &src in &self.columns {
            let cell = row.get_mut(src).ok_or_else(|| DbError::Corruption("short JOIN row".into()))?;
            out.push(std::mem::replace(cell, D::Null));
        }
        Ok(Some(out))
    }
    pub fn apply(&self, mut rows: Vec<Row>) -> DbResult<Vec<Row>> {
        let mut n = 0;
        for i in 0..rows.len() {
            if self.project(&mut rows[i])? { rows.swap(i, n); n += 1; }
        }
        rows.truncate(n);
        Ok(rows)
    }
}
impl JoinScan {
    pub fn from_parts(alias: String, columns: Vec<usize>, filters: Vec<String>) -> Self {
        Self { alias, columns, filters }
    }
    pub(crate) fn projected(alias: &str, columns: &[usize], filter: Option<String>) -> Self {
        Self { alias: alias.to_owned(), columns: columns.to_vec(), filters: filter.into_iter().collect() }
    }
    pub fn plan(schema: &Schema, alias: &str, key: &str, push_where: bool, sql: &str, params: &[D]) -> DbResult<Self> {
        let (sel, order, _) = parse_select(sql, params)?; let mut required = HashSet::from([key.to_ascii_lowercase()]);
        let mut wildcard = sel.projection.iter().any(|item| match item {
            SelectItem::Wildcard(_) => true,
            SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(n), _) => object_name_last(n).eq_ignore_ascii_case(alias),
            SelectItem::QualifiedWildcard(_, _) => true, _ => false,
        }); let mut collect_refs = |e: &E| {
            match e {
                E::Identifier(id) => { required.insert(id.value.to_ascii_lowercase()); }
                E::CompoundIdentifier(ids) => if let [.., table, id] = ids.as_slice() && table.value.eq_ignore_ascii_case(alias) { required.insert(id.value.to_ascii_lowercase()); }
                E::Wildcard(_) | E::QualifiedWildcard(_, _) => wildcard = true, _ => {}
            }
            ControlFlow::<()>::Continue(())
        }; let _ = visit_expressions(sel.as_ref(), &mut collect_refs); if let Some(ob) = &order { let _ = visit_expressions(ob, &mut collect_refs); }
        let columns = schema.columns.iter().enumerate().filter_map(|(i, c)| (wildcard || required.contains(&c.name.to_ascii_lowercase())).then_some(i)).collect();
        let mut filters = Vec::new(); if push_where && let Some(expr) = &sel.selection { push_filters(expr, alias, &mut filters); }
        Ok(Self { alias: alias.into(), columns, filters })
    }
    pub fn alias(&self) -> &str { &self.alias }
    pub fn columns(&self) -> &[usize] { &self.columns }
    pub fn filters(&self) -> &[String] { &self.filters }
    pub fn metadata(&self, schema: &Schema) -> Vec<CM> {
        self.columns.iter().map(|&i| { let c = &schema.columns[i]; meta(c.name.clone(), c.data_type.to_string()) }).collect()
    }
    pub fn compile(&self, schema: &Schema) -> DbResult<CompiledJoinScan> {
        if self.columns.windows(2).any(|w| w[0] >= w[1]) || self.columns.last().is_some_and(|i| *i >= schema.columns.len()) { return Err(sem("invalid JOIN projection")); }
        let scope = table_scope(schema, Some(&self.alias));
        let filters = self.filters.iter().map(|s| {
            let e = parse_single_expr(s)?;
            let cp = CompiledPred::try_compile(&e, &scope);
            Ok((cp, e))
        }).collect::<DbResult<Vec<_>>>()?;
        // Derive physical column-pruning mask covering projected columns + pushed filter columns.
        let mut mask = vec![false; schema.columns.len()];
        for &ci in &self.columns { mask[ci] = true; }
        for (_, e) in &filters {
            let _ = visit_expressions(e.as_ref(), |sub| {
                if let Some(ci) = try_resolve_col(sub, &scope) && ci < mask.len() { mask[ci] = true; }
                ControlFlow::<()>::Continue(())
            });
        }
        let needed_mask = (!schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored))
            && mask.iter().any(|&v| !v))
            .then_some(mask);
        // Derive physical MVCC PK range from pushed filters so storage scans only the matching key slice.
        let combined = filters.iter().map(|(_, e)| (**e).clone()).reduce(|acc, e| E::BinaryOp {
            left: Box::new(acc), op: BinaryOperator::And, right: Box::new(e),
        });
        let pk_range = if let Some(ref pred) = combined {
            match choose_access_path_for(schema, Some(&self.alias), Some(pred)) {
                AccessPath::PkPointGet { pk_vals } => {
                    let lo = encode_mvcc_row_logical_key(&encode_pk_suffix(&pk_vals));
                    prefix_end(&lo).map(|hi| (lo, hi))
                }
                AccessPath::PkRangeScan { eq_prefix, low, high } => {
                    let base = encode_mvcc_row_logical_key(&encode_pk_suffix(&eq_prefix));
                    mvcc_range_bounds(&base, &low, &high, |buf, d| encode_datum_memcomparable(d, buf)).ok()
                }
                AccessPath::PkMultiPointGet { pk_vals_list } if !pk_vals_list.is_empty() => {
                    let mut lks: Vec<Bytes> = pk_vals_list.iter().map(|v| encode_mvcc_row_logical_key(&encode_pk_suffix(v))).collect();
                    lks.sort();
                    let lo = lks.first().cloned().unwrap();
                    lks.last().and_then(|hi_k| prefix_end(hi_k)).map(|hi| (lo, hi))
                }
                _ => None,
            }
        } else { None };
        let filter_exprs: Vec<Arc<E>> = filters.iter().map(|(_, e)| e.clone()).collect();
        let raw_preds = if schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored)) {
            crate::vec_batch::ExtractedRawPreds::empty()
        } else {
            crate::vec_batch::extract_raw_preds_many(&filter_exprs, schema, &scope)
        };
        Ok(CompiledJoinScan { columns: self.columns.clone(), scope, filters, raw_preds, needed_mask, pk_range })
    }
    pub fn apply(&self, schema: &Schema, rows: Vec<Row>) -> DbResult<Vec<Row>> {
        self.compile(schema)?.apply(rows)
    }
}

fn is_safe_push_lit(e: &E) -> bool {
    match e {
        E::Nested(inner) => is_safe_push_lit(inner),
        E::Value(_) => true,
        E::UnaryOp { op: ast::UnaryOperator::Plus | ast::UnaryOperator::Minus, expr } => is_safe_push_lit(expr),
        _ => false,
    }
}

fn push_filters(e: &E, alias: &str, filters: &mut Vec<String>) {
    use BinaryOperator::*;
    let local = |x: &E| matches!(x, E::CompoundIdentifier(ids) if ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(alias));
    let safe = match e {
        E::Nested(expr) => return push_filters(expr, alias, filters),
        E::BinaryOp { left, op: And, right } => { push_filters(left, alias, filters); return push_filters(right, alias, filters); }
        E::BinaryOp { left, op: Eq | NotEq | Gt | Lt | GtEq | LtEq, right } => {
            (local(left) && is_safe_push_lit(right)) || (local(right) && is_safe_push_lit(left))
        }
        E::Between { expr, negated: false, low, high } => local(expr) && is_safe_push_lit(low) && is_safe_push_lit(high),
        E::In { expr, negated: false, target: ast::InTarget::List(list), .. } => {
            local(expr) && !list.is_empty() && list.len() <= 256 && list.iter().all(is_safe_push_lit)
        }
        E::IsNull(x) | E::IsNotNull(x) => local(x),
        _ => false,
    };
    if safe { filters.push(crate::parser::format_mysql_node(e)); }
}

pub struct Join {
    keys: [usize; 2], collation: C, outer: bool, slow: bool, scope: RowScope, filter: Option<PredStep>,
    null_right: Row, scratch_row: Row, projection: Projection, grouped: Option<InMemoryGroupAgg>, out: Vec<Row>, cap: Option<usize>,
    /// When probing left rows in strictly ascending unique PK order matching leading ORDER BY,
    /// stop after finishing the left row that reaches `ordered_cap` emitted output rows.
    ordered_cap: Option<usize>,
    lsn: Lsn, hidden_order: usize, pub(super) budget: CellBudget,
}

pub struct JoinIndex<'a> { rows: &'a [Row], index: HashMap<EqKey, Vec<usize>>, slow: bool, has_enum: bool, has_bytes: bool, has_temporal: bool, has_str: bool, index_bytes: u64 }

impl Join {
    /// Validate grouped/aggregated JOIN query semantics at plan time so `EXPLAIN DISTRIBUTED`
    /// and execution never disagree on supported operators.
    pub fn validate_agg_query(
        sel: &Select, order: Option<&OrderBy>, left: &Schema, right: Option<&Schema>, la: &str, ra: &str,
    ) -> DbResult<()> {
        let mut scope = table_scope(left, Some(la));
        if let Some(rs) = right {
            let base = scope.bindings.len();
            scope.bindings.extend(table_scope(rs, Some(ra)).bindings.into_iter().enumerate().map(|(k, mut b)| { b.index = base + k; b }));
        } else {
            if !matches!(&sel.group_by, ast::GroupByExpr::Expressions(_, m) if m.is_empty()) {
                return Err(unsup("grouped distributed JOIN with GROUP BY modifiers"));
            }
            let mut bad: Option<DbError> = None;
            let _ = visit_expressions(sel, |sub| {
                if let E::Function(f) = sub && f.over.is_none()
                    && crate::expr::is_agg_fn_name(&object_name_last(&f.name).to_ascii_uppercase())
                    && dp::parse_agg_op(f).is_none()
                {
                    bad = Some(unsup("unsupported JOIN aggregate function"));
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            });
            return bad.map_or(Ok(()), Err);
        }
        let _ = InMemoryGroupAgg::compile(sel, order, &scope, false, true)?;
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        left: &Schema, right: Option<&Schema>, la: &str, lc: &[CM], l_ki: usize,
        ra: &str, rc: &[CM], r_ki: usize, is_left: bool, sql: &str, params: &[D], lsn: Lsn, project_order: bool,
    ) -> DbResult<Self> {
        let (mut scope, mut slow, mut bytes, mut has_enum, mut has_temporal, mut has_str, mut collation) =
            (RowScope::default(), false, false, false, false, false, C::Utf8mb4Bin);
        for (side, (s, alias, cols, idx)) in [(Some(left), la, lc, l_ki), (right, ra, rc, r_ki)].into_iter().enumerate() {
            if idx >= cols.len() { return Err(sem("invalid JOIN key")); }
            for (i, c) in cols.iter().enumerate() {
                let col = s.and_then(|s| s.column_index(&c.name).and_then(|k| s.columns.get(k))); let cc = col.map_or(C::Utf8mb4Bin, |c| c.collation);
                if i == idx {
                    if let Some(col) = col {
                        collation = if side == 0 { cc } else { combine_collation(collation, cc) }; slow |= matches!(col.data_type, DT::Json);
                        bytes |= matches!(col.data_type, DT::Blob); has_enum |= matches!(col.data_type, DT::Enum(_));
                        has_temporal |= matches!(col.data_type, DT::Date | DT::DateTime | DT::Timestamp | DT::DateTimeFsp(_) | DT::TimestampFsp(_));
                        has_str |= matches!(col.data_type, DT::Varchar(_) | DT::Text);
                    } else {
                        let dt_u = c.data_type.to_ascii_uppercase();
                        if dt_u.starts_with("DATE") || dt_u.starts_with("TIMESTAMP") { has_temporal = true; }
                        else if dt_u == "ANY" { has_temporal = true; has_str = true; }
                        else if dt_u.starts_with("VARCHAR") || dt_u == "TEXT" { has_str = true; }
                        else if dt_u == "JSON" { slow = true; }
                    }
                }
                scope.bindings.push(ColumnBinding { table_alias: Some(alias.into()), col_name: c.name.clone(), index: scope.bindings.len(), collation: cc });
            }
        }
        let (sel, order, (limit, offset)) = parse_select(sql, params)?;
        let (li, ri): (Vec<_>, Vec<_>) = ((0..lc.len()).collect(), (lc.len()..lc.len() + rc.len()).collect());
        let (mut projection, grouped, mut hidden_order) = if dp::query_has_agg(&sel) {
            let (grp, cols, colls, h_ord) = InMemoryGroupAgg::compile(&sel, order.as_ref(), &scope, project_order, true)?;
            (Projection { cols, colls, steps: Vec::new() }, Some(grp), h_ord)
        } else {
            (Projection::compile(&[(la, lc, &li), (ra, rc, &ri)], &sel, &scope)?, None, 0usize)
        };
        if project_order && grouped.is_none() && let Some(ast::OrderByKind::Expressions(keys)) = order.as_ref().map(|o| &o.kind) {
            let orig_vis = projection.steps.len(); for (ki, k) in keys.iter().enumerate() {
                let (step, coll) = if let E::Value(v) = &k.expr && let ast::Value::Number(n, _) = &v.value && let Ok(pos) = n.parse::<usize>() {
                    let Some(pi) = pos.checked_sub(1).filter(|&i| i < orig_vis) else { return Err(sem(format!("ORDER BY ordinal {pos} out of range"))); };
                    (projection.steps[pi].clone(), projection.colls[pi])
                } else {
                    let (ke, _) = expand_select_aliases(&k.expr, &sel.projection, &scope)?;
                    let c = expr_collation(&ke, &scope);
                    (crate::collated_ops::EvalStep::compile(&ke, &scope), c)
                }; projection.cols.push(meta(format!("__ord_{ki}"), "ANY")); projection.colls.push(coll); projection.steps.push(step);
            }
            hidden_order = keys.len();
        }
        let filter = sel.selection.as_ref().map(|e| PredStep::compile(e, &scope));
        let cap = (order.is_none() && sel.distinct.is_none() && grouped.is_none()).then(|| limit.map(|k| k.saturating_add(offset))).flatten(); Ok(Self {
            keys: [l_ki, r_ki], collation, outer: is_left,
            slow: slow || (has_temporal && has_str) || (bytes && (collation.normalizes_keys() || has_enum || right.is_none())) || (has_enum && right.is_none()),
            scope, filter, null_right: vec![D::Null; rc.len()], scratch_row: Vec::with_capacity(lc.len() + rc.len()), projection, grouped, out: Vec::new(), cap, ordered_cap: None, lsn, hidden_order, budget: CellBudget::new(),
        })
    }
    pub fn with_qos(mut self, qos: &crate::qos::QueryQos) -> Self {
        self.budget = CellBudget::from_qos(qos);
        self
    }
    pub fn hidden_order_cols(&self) -> usize { self.hidden_order }
    pub fn check_deadline(&self) -> DbResult<()> { self.budget.check_deadline() }
    pub fn set_ordered_cap(&mut self, cap: usize) {
        if self.grouped.is_none() { self.ordered_cap = Some(cap); }
    }
    pub fn done(&self) -> bool {
        self.cap.is_some_and(|k| self.out.len() >= k)
            || self.ordered_cap.is_some_and(|k| self.out.len() >= k)
    }
    pub fn partition_hash(&self, row: &Row, right: bool) -> DbResult<u64> {
        let key = row.get(self.keys[right as usize]).ok_or_else(|| DbError::Corruption("short JOIN row".into()))?; if self.slow { return Ok(0); }
        let mut h = DefaultHasher::new(); EqKey::from_datum(key, self.collation).hash(&mut h); Ok(h.finish())
    }
    pub fn build<'a>(&self, rows: &'a [Row]) -> DbResult<JoinIndex<'a>> {
        let (mut index, mut temp, mut has_enum, mut has_bytes, mut has_json, mut has_temporal, mut has_str) =
            (HashMap::<EqKey, Vec<usize>>::new(), self.budget.fork_worker(1), false, false, false, false, false);
        for r in rows {
            match r.get(self.keys[1]) {
                Some(D::Enum(..)) => has_enum = true,
                Some(D::Bytes(_)) => has_bytes = true,
                Some(D::Jsonb(_)) => has_json = true,
                Some(D::Date(_) | D::Timestamp(_)) => has_temporal = true,
                Some(D::String(_)) => has_str = true,
                _ => {}
            }
        }
        let slow = self.slow || has_json || (has_temporal && has_str) || (self.collation.normalizes_keys() && has_bytes) || (has_bytes && has_enum); if !slow {
            for (i, row) in rows.iter().enumerate() {
                self.budget.tick(i)?; if let Some(k) = row.get(self.keys[1]).filter(|d| !d.is_null()) {
                    let ek = EqKey::from_datum(k, self.collation);
                    temp.charge_mem(if index.contains_key(&ek) { 8 } else { approx_row_bytes(std::slice::from_ref(k)) + 48 })?;
                    index.entry(ek).or_default().push(i);
                }
            }
        }
        Ok(JoinIndex { rows, index, slow, has_enum, has_bytes, has_temporal, has_str, index_bytes: temp.mem })
    }
    pub fn probe(&mut self, build: &JoinIndex<'_>, rows: &[Row]) -> DbResult<()> {
        self.budget.charge_mem(build.index_bytes)?;
        let res = (|| -> DbResult<()> {
            for (i, left) in rows.iter().enumerate() {
                if self.done() { break; }
                self.budget.tick(i)?; let mut any = false; if let Some(k) = left.get(self.keys[0]).filter(|v| !v.is_null()) {
                    if build.slow || matches!(k, D::Jsonb(_)) || (self.collation.normalizes_keys() && matches!(k, D::Bytes(_))) || (build.has_enum && matches!(k, D::Bytes(_))) || (build.has_bytes && matches!(k, D::Enum(..))) || (build.has_temporal && matches!(k, D::String(_))) || (build.has_str && matches!(k, D::Date(_) | D::Timestamp(_))) {
                        for (j, right) in build.rows.iter().enumerate() {
                            self.budget.tick(j)?;
                            if right.get(self.keys[1]).is_some_and(|r| !r.is_null() && cmp_datum_collation(k, r, self.collation) == Ordering::Equal) {
                                any = true; self.emit(left, Some(right))?;
                                if self.cap.is_some_and(|k| self.out.len() >= k) { break; }
                            }
                        }
                    } else if let Some(ids) = build.index.get(&EqKey::from_datum(k, self.collation)) {
                        any = true; for (j, &id) in ids.iter().enumerate() {
                            self.budget.tick(j)?; self.emit(left, Some(&build.rows[id]))?;
                            if self.cap.is_some_and(|k| self.out.len() >= k) { break; }
                        }
                    }
                }
                if !any && self.outer { self.emit(left, None)?; }
            }
            Ok(())
        })();
        self.budget.release_mem(build.index_bytes);
        res
    }
    fn emit(&mut self, left: &Row, right: Option<&Row>) -> DbResult<()> {
        self.scratch_row.clear();
        self.scratch_row.extend_from_slice(left);
        self.scratch_row.extend_from_slice(right.unwrap_or(&self.null_right));
        if let Some(pred) = &self.filter && !pred.eval(&self.scratch_row, &self.scope)? { return Ok(()); }
        if let Some(grp) = &mut self.grouped {
            grp.feed_row(&self.scratch_row, &self.scope, &mut self.budget)?;
        } else {
            let projected = self.projection.eval(&self.scratch_row, &self.scope)?;
            self.budget.charge_row(&projected)?;
            self.out.push(projected);
        }
        Ok(())
    }
    pub fn finish(mut self) -> DbResult<(ExecOut, Vec<C>)> {
        let mut out = self.out;
        if let Some(grp) = self.grouped {
            grp.finish_into(&mut self.budget, &mut out)?;
        }
        Ok((rows_out(self.projection.cols, out, self.lsn), self.projection.colls))
    }
}
