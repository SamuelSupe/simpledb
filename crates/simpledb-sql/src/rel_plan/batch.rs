//! Compiled operators for the router's partition-at-a-time relational executor.
//! Hashes select candidate buckets only. Equality is rechecked with the SQL collation.
use super::*;
use std::hash::{Hash, Hasher};

struct Pair {
    left: EvalStep,
    right: EvalStep,
    coll: Collation,
    hash_safe: bool,
}

#[inline]
fn dt_hash_domain(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Boolean
        | DataType::TinyInt
        | DataType::SmallInt
        | DataType::Int
        | DataType::BigInt
        | DataType::UnsignedTinyInt
        | DataType::UnsignedSmallInt
        | DataType::UnsignedInt
        | DataType::UnsignedBigInt
        | DataType::Float
        | DataType::Double
        | DataType::Decimal { .. }
        | DataType::Year
        | DataType::Bit(_) => Some(0),
        DataType::Date
        | DataType::DateTime
        | DataType::Timestamp
        | DataType::DateTimeFsp(_)
        | DataType::TimestampFsp(_) => Some(1),
        // I-REL-COLTYPE-SOUND: `DataType::Text` is overloaded in `rel_plan.rs` as the fallback
        // for unknown/computed/aggregate expressions (e.g. `MIN(date_col)`), so only concrete
        // `Varchar`/`Enum`/`Time` columns (all stored as `Datum::String`) guarantee String domain `Some(2)`.
        DataType::Varchar(_) | DataType::Enum(_) | DataType::Time | DataType::TimeFsp(_) => Some(2),
        DataType::Text => None,
        DataType::Blob => Some(3),
        DataType::Json => Some(4),
    }
}

fn expr_hash_domain(e: &E, step: &EvalStep, cols: &[RelCol]) -> Option<u8> {
    if let EvalStep::Col(ci) = step {
        return cols.get(*ci).and_then(|c| dt_hash_domain(&c.data_type));
    }
    match e {
        E::Value(v) => match &v.value {
            V::Number(..) | V::Boolean(_) => Some(0),
            V::SingleQuotedString(_) | V::DoubleQuotedString(_) => Some(2),
            _ => None,
        },
        E::Function(f) => {
            let name = ex::object_name_last(&f.name).to_ascii_uppercase();
            match name.as_str() {
                "LOWER" | "UPPER" | "LCASE" | "UCASE" | "TRIM" | "LTRIM" | "RTRIM"
                | "SUBSTR" | "SUBSTRING" | "LEFT" | "RIGHT" | "CONCAT" | "CONCAT_WS"
                | "REPLACE" | "REVERSE" | "LPAD" | "RPAD" | "REPEAT" | "MD5" | "SHA"
                | "SHA1" | "SHA2" | "HEX" | "TO_BASE64" => Some(2),
                "DATE" | "DATE_ADD" | "DATE_SUB" | "ADDDATE" | "SUBDATE" | "STR_TO_DATE"
                | "FROM_UNIXTIME" | "TIMESTAMP" | "NOW" | "CURRENT_DATE" | "CURDATE"
                | "CURRENT_TIMESTAMP" | "UTC_DATE" | "UTC_TIMESTAMP" => Some(1),
                _ => None,
            }
        }
        E::Cast { data_type, .. } => ex::sql_type_to_data_type(data_type).ok().and_then(|dt| dt_hash_domain(&dt)),
        _ => None,
    }
}

#[inline]
fn domains_hash_safe(ld: Option<u8>, rd: Option<u8>, coll: Collation) -> bool {
    match (ld, rd) {
        (Some(0), _) | (_, Some(0)) => true,
        (Some(1), Some(1)) | (Some(2), Some(2)) | (Some(3), Some(3)) | (Some(4), Some(4)) => true,
        (Some(1), Some(2)) | (Some(2), Some(1)) | (Some(3), Some(4)) | (Some(4), Some(3)) => false,
        (Some(2), Some(3)) | (Some(3), Some(2)) | (Some(2), Some(4)) | (Some(4), Some(2)) => !coll.normalizes_keys(),
        (Some(1), Some(3 | 4)) | (Some(3 | 4), Some(1)) => true,
        _ => false,
    }
}

pub struct MatchKeys {
    scopes: [RowScope; 2],
    equal: Vec<Pair>,
    unequal: Vec<Pair>,
    residual: Option<(RowScope, PredStep)>,
}

/// Ultra-fast per-process randomly-seeded FNV-1a/FxHash hasher replacing 24-round SipHash
/// on internal join & group-by keys while defeating offline hash-flooding DoS.
#[inline]
fn fast_key_seed() -> u64 {
    static SEED: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *SEED.get_or_init(|| rand::random::<u64>() ^ 0xcbf29ce484222325)
}
#[derive(Default)]
pub struct FastKeyHasher(u64);
impl std::hash::Hasher for FastKeyHasher {
    #[inline]
    fn finish(&self) -> u64 {
        // SplitMix64 finalizer so upper & lower bits are uniformly mixed for power-of-2 tables.
        let mut z = self.0.wrapping_add(0x9e3779b97f4a7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = if self.0 == 0 { fast_key_seed() } else { self.0 };
        for &b in bytes {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        self.0 = h;
    }
    #[inline]
    fn write_u64(&mut self, i: u64) {
        let base = if self.0 == 0 { fast_key_seed() } else { self.0 };
        self.0 = base.rotate_left(5).wrapping_add(i).wrapping_mul(0x517cc1b727220a95);
    }
    #[inline]
    fn write_i64(&mut self, i: i64) {
        self.write_u64(i as u64);
    }
}

/// 1-cycle identity hasher for `HashMap<u64, _>` whose keys are already well-mixed `u64` hashes.
#[derive(Default)]
pub struct IdU64Hasher(u64);
impl std::hash::Hasher for IdU64Hasher {
    #[inline]
    fn finish(&self) -> u64 { self.0 }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = 0xcbf29ce484222325u64;
        for &b in bytes { h = (h ^ b as u64).wrapping_mul(0x100000001b3); }
        self.0 = h;
    }
    #[inline]
    fn write_u64(&mut self, i: u64) { self.0 = i; }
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
            let left_step = EvalStep::compile(&l, &scopes[0]);
            let left_dom = expr_hash_domain(&l, &left_step, left);
            let (right_step, coll, right_dom) = if membership {
                if right.len() != 1 {
                    return Err(sem(format!("Operand should contain 1 column(s), got {}", right.len())));
                }
                (EvalStep::Col(0), right[0].collation, dt_hash_domain(&right[0].data_type))
            } else {
                let r = parse_single_expr(r)?;
                let rs = EvalStep::compile(&r, &scopes[1]);
                let rd = expr_hash_domain(&r, &rs, right);
                (rs, expr_collation(&r, &scopes[1]), rd)
            };
            let coll = combine_collation(expr_collation(&l, &scopes[0]), coll);
            let hash_safe = domains_hash_safe(left_dom, right_dom, coll);
            Ok(Pair {
                left: left_step,
                right: right_step,
                coll,
                hash_safe,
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
        let mut h = FastKeyHasher::default();
        for pair in &self.equal {
            let v = if side == 0 { &pair.left } else { &pair.right }.eval(row, &self.scopes[side])?;
            if v.is_null() {
                return Ok(None);
            }
            if pair.hash_safe {
                EqKey::from_datum(&v, pair.coll).hash(&mut h);
            } else {
                0u64.hash(&mut h);
            }
        }
        Ok(Some(h.finish()))
    }

    pub fn matches(&self, left: &[Datum], right: &[Datum]) -> DbResult<bool> {
        let mut scratch = Row::new();
        self.matches_with_scratch(left, right, &mut scratch)
    }

    #[inline]
    pub fn matches_with_scratch(&self, left: &[Datum], right: &[Datum], scratch: &mut Row) -> DbResult<bool> {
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
            scratch.clear();
            scratch.reserve(left.len() + right.len());
            scratch.extend_from_slice(left);
            scratch.extend_from_slice(right);
            return p.eval(scratch, sc);
        }
        Ok(true)
    }
}

pub struct GroupStage {
    scope: RowScope,
    pred: Option<PredStep>,
    agg: InMemoryGroupAgg,
    cols: Vec<RelCol>,
    colls: Vec<Collation>,
    order: Vec<(usize, bool, Option<bool>)>,
    limit: Option<usize>,
    offset: usize,
    distinct: bool,
    partition_safe: bool,
}
impl GroupStage {
    pub fn compile(input: &[RelCol], sql: &str, scalars: &HashMap<String, Datum>) -> DbResult<Option<Self>> {
        Self::compile_with_colls(input, sql, scalars, &HashMap::new())
    }
    pub fn compile_with_colls(
        input: &[RelCol],
        sql: &str,
        scalars: &HashMap<String, Datum>,
        scalar_colls: &HashMap<String, Collation>,
    ) -> DbResult<Option<Self>> {
        let (stmt, _) = dp::get_or_cache_stmt(sql, true)?;
        let St::Query(q) = stmt.as_ref() else { return Ok(None) };
        let mut query = q.clone();
        substitute_scalars_with_colls(&mut query, scalars, scalar_colls);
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
        let partition_safe = agg.group_steps.iter().all(|step| {
            matches!(step, EvalStep::Col(ci) if input.get(*ci).and_then(|c| dt_hash_domain(&c.data_type)).is_some())
        });
        Ok(Some(Self {
            scope,
            pred,
            agg,
            cols,
            colls,
            order,
            limit,
            offset,
            distinct,
            partition_safe,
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
        if !self.partition_safe {
            return Ok(0);
        }
        let mut h = FastKeyHasher::default();
        for (s, &c) in self.agg.group_steps.iter().zip(&self.agg.group_colls) {
            EqKey::from_datum(&s.eval(row, &self.scope)?, c).hash(&mut h);
        }
        Ok(h.finish())
    }
    pub fn feed(&mut self, row: &[Datum], budget: &mut CellBudget) -> DbResult<()> {
        self.agg.feed_row(row, &self.scope, budget)
    }
    pub fn flush(&mut self, budget: &mut CellBudget) -> DbResult<Vec<Row>> {
        let mut rows = vec![];
        self.agg.finish_and_reset_into(budget, &mut rows)?;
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
    substitute_scalars_with_colls(node, values, &HashMap::new());
}
pub fn substitute_scalars_with_colls<N: a::VisitMut>(
    node: &mut N,
    values: &HashMap<String, Datum>,
    colls: &HashMap<String, Collation>,
) {
    if values.is_empty() {
        return;
    }
    let _: std::ops::ControlFlow<()> = sqlparser::ast::visit_expressions_mut(node, |e| {
        if let E::Identifier(id) = e
            && let Some(val) = values.get(&id.value)
        {
            let lit = ex::datum_to_ast_expr(val);
            *e = match (val, colls.get(&id.value).copied()) {
                (Datum::String(_) | Datum::Enum(..), Some(coll)) => ex::wrap_column_collation(lit, coll),
                _ => lit,
            };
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
