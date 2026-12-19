//! Narrow Cell scans. Evaluate column comparisons over dense vectors, then
//! materialize only selected rows, in storage order. Non-exact encodings and
//! legacy rows are handed back to the scalar path at their original position.
use super::*;
use crate::vec_batch::extract_raw_preds;
use simpledb_common::codec::{RawMatch, cell_tags as tags, filter_and_visit_raw_row};
use sqlparser::ast::BinaryOperator as Op;
const N: usize = 512;
const MAX_LANE_STR_BYTES: usize = 1024;
#[derive(Clone, Copy, PartialEq, Eq)]
enum NumKind {
    Int64,
    Date,
    Timestamp,
}
struct Numbers {
    values: Vec<i64>,
    valid: Vec<u8>,
    kind: NumKind,
}
struct StrLane {
    arena: Vec<u8>,
    spans: Vec<(u32, u32)>,
    valid: Vec<u8>,
}
enum Lane {
    Number(Numbers),
    Decimal(Vec<Option<rust_decimal::Decimal>>),
    Bool(Vec<Option<bool>>),
    Text(StrLane),
}
impl Lane {
    fn new(t: &DataType) -> Option<Self> {
        match t {
            DataType::BigInt
            | DataType::Int
            | DataType::SmallInt
            | DataType::TinyInt => Some(Self::Number(Numbers {
                values: Vec::with_capacity(N),
                valid: Vec::with_capacity(N),
                kind: NumKind::Int64,
            })),
            DataType::Date => Some(Self::Number(Numbers {
                values: Vec::with_capacity(N),
                valid: Vec::with_capacity(N),
                kind: NumKind::Date,
            })),
            DataType::Timestamp
            | DataType::DateTime
            | DataType::TimestampFsp(_)
            | DataType::DateTimeFsp(_) => Some(Self::Number(Numbers {
                values: Vec::with_capacity(N),
                valid: Vec::with_capacity(N),
                kind: NumKind::Timestamp,
            })),
            DataType::Decimal { .. } => Some(Self::Decimal(Vec::with_capacity(N))),
            DataType::Boolean => Some(Self::Bool(Vec::with_capacity(N))),
            DataType::Varchar(_) | DataType::Text => Some(Self::Text(StrLane {
                arena: Vec::with_capacity(N * 16),
                spans: Vec::with_capacity(N),
                valid: Vec::with_capacity(N),
            })),
            _ => None,
        }
    }
    fn push(&mut self, tag: u8, b: &[u8]) -> bool {
        match self {
            Self::Number(c) => {
                let n = match (tag, c.kind) {
                    (tags::INT64, NumKind::Int64) => i64::from_le_bytes(b.try_into().unwrap()),
                    (tags::DATE, NumKind::Date) => i32::from_le_bytes(b.try_into().unwrap()) as i64,
                    (tags::TIMESTAMP, NumKind::Timestamp) => i64::from_le_bytes(b.try_into().unwrap()),
                    (tags::NULL, _) => 0,
                    _ => return false,
                };
                c.values.push(n);
                c.valid.push(u8::from(tag != tags::NULL));
            }
            Self::Decimal(v) => match tag {
                tags::NULL => v.push(None),
                tags::DECIMAL if b.len() == 16 => {
                    v.push(Some(rust_decimal::Decimal::deserialize(b.try_into().unwrap())));
                }
                tags::INT64 if b.len() == 8 => {
                    v.push(Some(rust_decimal::Decimal::from(i64::from_le_bytes(b.try_into().unwrap()))));
                }
                _ => return false,
            },
            Self::Bool(v) => match tag {
                tags::NULL => v.push(None),
                tags::BOOL if b.len() == 1 => v.push(Some(b[0] != 0)),
                _ => return false,
            },
            Self::Text(s) => match tag {
                tags::NULL => {
                    s.spans.push((s.arena.len() as u32, 0));
                    s.valid.push(0);
                }
                tags::STRING if b.len() <= MAX_LANE_STR_BYTES && std::str::from_utf8(b).is_ok() => {
                    let start = s.arena.len() as u32;
                    s.arena.extend_from_slice(b);
                    s.spans.push((start, b.len() as u32));
                    s.valid.push(1);
                }
                _ => return false,
            },
        }
        true
    }
    fn truncate(&mut self, n: usize) {
        match self {
            Self::Number(c) => {
                c.values.truncate(n);
                c.valid.truncate(n)
            }
            Self::Decimal(v) => v.truncate(n),
            Self::Bool(v) => v.truncate(n),
            Self::Text(s) => {
                if n < s.spans.len() {
                    let end = if n == 0 {
                        0
                    } else {
                        let (off, len) = s.spans[n - 1];
                        (off + len) as usize
                    };
                    s.arena.truncate(end);
                    s.spans.truncate(n);
                    s.valid.truncate(n);
                }
            }
        }
    }
    fn get(&self, i: usize) -> Datum {
        match self {
            Self::Number(c) if c.valid[i] == 0 => Datum::Null,
            Self::Number(c) => match c.kind {
                NumKind::Int64 => Datum::Int64(c.values[i]),
                NumKind::Date => Datum::Date(c.values[i] as i32),
                NumKind::Timestamp => Datum::Timestamp(c.values[i]),
            },
            Self::Decimal(v) => v[i].map_or(Datum::Null, Datum::Decimal),
            Self::Bool(v) => v[i].map_or(Datum::Null, Datum::Bool),
            Self::Text(s) => {
                if s.valid[i] == 0 {
                    Datum::Null
                } else {
                    let (off, len) = s.spans[i];
                    let sl = &s.arena[off as usize..(off + len) as usize];
                    Datum::String(std::str::from_utf8(sl).unwrap().to_owned())
                }
            }
        }
    }
}

fn conjuncts(
    e: &Expr,
    schema: &TableSchema,
    scope: &RowScope,
    out: &mut Vec<(usize, usize, Op)>,
) -> Option<()> {
    match e {
        Expr::Nested(x) => return conjuncts(x, schema, scope, out),
        Expr::BinaryOp {
            left,
            op: Op::And,
            right,
        } => {
            conjuncts(left, schema, scope, out)?;
            return conjuncts(right, schema, scope, out);
        }
        Expr::BinaryOp { left, op, right }
            if matches!(
                op,
                Op::Lt | Op::LtEq | Op::Gt | Op::GtEq | Op::Eq | Op::NotEq
            ) =>
        {
            if let (Some(l), Some(r)) = (
                ex::try_resolve_col(left, scope),
                ex::try_resolve_col(right, scope),
            ) {
                let dt = &schema.columns.get(l)?.data_type;
                if dt != &schema.columns.get(r)?.data_type
                    || !matches!(
                        dt,
                        DataType::Date
                            | DataType::Timestamp
                            | DataType::DateTime
                            | DataType::TimestampFsp(_)
                            | DataType::DateTimeFsp(_)
                            | DataType::Int
                            | DataType::SmallInt
                            | DataType::TinyInt
                            | DataType::BigInt
                    )
                {
                    return None;
                }
                out.push((l, r, op.clone()));
                return Some(());
            }
        }
        _ => {}
    }
    extract_raw_preds(e, schema, scope)
        .fully_covered
        .then_some(())
}

pub(super) struct Selection {
    lanes: Vec<Lane>,
    needed: Vec<bool>,
    slots: Vec<usize>,
    projected: Vec<usize>,
    tests: Vec<(usize, usize, Op)>,
    top: usize,
    len: usize,
    selected: [u8; N],
}
impl Selection {
    pub(super) fn plan(
        schema: &TableSchema,
        spec: &CellScanSpec,
        compiled: &CompiledCellScan,
        budget: &mut CellBudget,
    ) -> Option<(Self, u64)> {
        if !crate::qos::batch_pipeline_enabled()
            || compiled.has_virt
            || !spec.runtime_filters.is_empty()
            || spec.columns.len() > 12
        {
            return None;
        }
        let mut tests = Vec::new();
        let scope = crate::row_io::table_scope(schema, Some(&spec.alias));
        for filter in &spec.filters {
            conjuncts(
                parse_single_expr(filter).ok()?.as_ref(),
                schema,
                &scope,
                &mut tests,
            )?;
        }
        if tests.is_empty() && compiled.compiled.raw_preds().is_empty() {
            return None;
        }
        let mut needed = vec![false; schema.columns.len()];
        for &(a, b, _) in &tests {
            needed[a] = true;
            needed[b] = true;
        }
        for &col in &spec.columns {
            needed[col] = true;
        }
        let cols = needed.iter().filter(|x| **x).count();
        if cols == 0 || cols > 16 {
            return None;
        }
        let bytes = (cols * (N * 24 + 128) + N + schema.columns.len() * 16) as u64;
        if bytes > budget.remaining_bytes() / 8 {
            return None;
        }
        let top = needed.iter().rposition(|v| *v)?.max(
            compiled
                .compiled
                .raw_preds()
                .last()
                .map_or(0, |p| p.col_idx),
        );
        budget.charge_mem(bytes).ok()?;
        let mut slots = vec![usize::MAX; needed.len()];
        let mut lanes = Vec::with_capacity(cols);
        for (col, &need) in needed.iter().enumerate() {
            if need {
                slots[col] = lanes.len();
                let Some(lane) = Lane::new(&schema.columns[col].data_type) else {
                    budget.release_mem(bytes);
                    return None;
                };
                lanes.push(lane);
            }
        }
        let projected = spec.columns.iter().map(|&i| slots[i]).collect();
        for (a, b, _) in &mut tests {
            *a = slots[*a];
            *b = slots[*b];
        }
        Some((
            Self {
                lanes,
                slots,
                needed,
                projected,
                tests,
                top,
                len: 0,
                selected: [0; N],
            },
            bytes,
        ))
    }
    pub(super) fn add(&mut self, raw: &[u8], preds: &[RawColPred]) -> DbResult<RawMatch> {
        let outcome =
            filter_and_visit_raw_row(raw, preds, &self.needed, self.top, |col, tag, b| {
                Ok(self.lanes[self.slots[col]].push(tag, b))
            })?;
        if matches!(outcome, RawMatch::ExactMatch) {
            self.len += 1;
        } else {
            for c in &mut self.lanes {
                c.truncate(self.len);
            }
        }
        Ok(outcome)
    }

    /// Directly gather needed columns for a pre-filtered row index `ri` from a `PaxBlock`
    /// into `self.lanes`, avoiding PAX -> Row -> Column double-transposition!
    /// Returns `true` if gathered cleanly, or `false` if this row requires scalar fallback.
    pub(super) fn push_pax_row(&mut self, pax: &simpledb_storage::PaxBlock, ri: usize) -> bool {
        use simpledb_storage::PaxColKind;
        let prev = self.len;
        for (col, &need) in self.needed.iter().enumerate() {
            if !need {
                continue;
            }
            let Some(m) = pax.col_meta(col) else {
                for c in &mut self.lanes {
                    c.truncate(prev);
                }
                return false;
            };
            let lane = &mut self.lanes[self.slots[col]];
            let ok = match (lane, m.kind) {
                (Lane::Number(c), PaxColKind::AllNull) => {
                    c.values.push(0);
                    c.valid.push(0);
                    true
                }
                (Lane::Number(c), PaxColKind::I64) if c.kind == NumKind::Int64 => {
                    let (_, bm, data) = pax.fixed_col_raw(col).unwrap();
                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                        c.values.push(0);
                        c.valid.push(0);
                    } else {
                        c.values.push(i64::from_le_bytes(data[ri * 8..ri * 8 + 8].try_into().unwrap()));
                        c.valid.push(1);
                    }
                    true
                }
                (Lane::Number(c), PaxColKind::Date) if c.kind == NumKind::Date => {
                    let (_, bm, data) = pax.fixed_col_raw(col).unwrap();
                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                        c.values.push(0);
                        c.valid.push(0);
                    } else {
                        c.values.push(i32::from_le_bytes(data[ri * 4..ri * 4 + 4].try_into().unwrap()) as i64);
                        c.valid.push(1);
                    }
                    true
                }
                (Lane::Number(c), PaxColKind::Timestamp) if c.kind == NumKind::Timestamp => {
                    let (_, bm, data) = pax.fixed_col_raw(col).unwrap();
                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                        c.values.push(0);
                        c.valid.push(0);
                    } else {
                        c.values.push(i64::from_le_bytes(data[ri * 8..ri * 8 + 8].try_into().unwrap()));
                        c.valid.push(1);
                    }
                    true
                }
                (Lane::Decimal(v), PaxColKind::AllNull) => {
                    v.push(None);
                    true
                }
                (Lane::Decimal(v), PaxColKind::Decimal16) => {
                    let (_, bm, data) = pax.fixed_col_raw(col).unwrap();
                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                        v.push(None);
                    } else {
                        v.push(Some(rust_decimal::Decimal::deserialize(
                            data[ri * 16..ri * 16 + 16].try_into().unwrap(),
                        )));
                    }
                    true
                }
                (Lane::Decimal(v), PaxColKind::I64) => {
                    let (_, bm, data) = pax.fixed_col_raw(col).unwrap();
                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                        v.push(None);
                    } else {
                        v.push(Some(rust_decimal::Decimal::from(i64::from_le_bytes(
                            data[ri * 8..ri * 8 + 8].try_into().unwrap(),
                        ))));
                    }
                    true
                }
                (Lane::Bool(v), PaxColKind::AllNull) => {
                    v.push(None);
                    true
                }
                (Lane::Bool(v), PaxColKind::Bool) => {
                    let (_, bm, data) = pax.fixed_col_raw(col).unwrap();
                    if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) {
                        v.push(None);
                    } else {
                        v.push(Some(data[ri] != 0));
                    }
                    true
                }
                (Lane::Text(s), PaxColKind::AllNull) => {
                    s.spans.push((s.arena.len() as u32, 0));
                    s.valid.push(0);
                    true
                }
                (Lane::Text(s), PaxColKind::Str) => match pax.var_cell_at(col, ri) {
                    None => {
                        s.spans.push((s.arena.len() as u32, 0));
                        s.valid.push(0);
                        true
                    }
                    Some(b) => {
                        if b.len() <= MAX_LANE_STR_BYTES && std::str::from_utf8(b).is_ok() {
                            let start = s.arena.len() as u32;
                            s.arena.extend_from_slice(b);
                            s.spans.push((start, b.len() as u32));
                            s.valid.push(1);
                            true
                        } else {
                            false
                        }
                    }
                },
                _ => false,
            };
            if !ok {
                for c in &mut self.lanes {
                    c.truncate(prev);
                }
                return false;
            }
        }
        self.len = prev + 1;
        true
    }
    pub(super) fn full(&self) -> bool {
        self.len == N
    }
    pub(super) fn drain(
        &mut self,
        prof: &QueryProfileCounters,
        budget: &mut CellBudget,
        on_row: &mut impl FnMut(Row, &mut CellBudget) -> DbResult<bool>,
    ) -> DbResult<bool> {
        if self.len == 0 {
            return Ok(true);
        }
        let sel = &mut self.selected[..self.len];
        sel.fill(1);
        for (a, b, op) in &self.tests {
            let (Lane::Number(l), Lane::Number(r)) = (&self.lanes[*a], &self.lanes[*b]) else {
                unreachable!()
            };
            macro_rules! select {
                ($op:tt)=>{for (i,keep) in sel.iter_mut().enumerate(){
                    *keep &= l.valid[i] & r.valid[i] & u8::from(l.values[i] $op r.values[i]);
                }};
            }
            match op {
                Op::Lt => select!(<),
                Op::LtEq => select!(<=),
                Op::Gt => select!(>),
                Op::GtEq => select!(>=),
                Op::Eq => select!(==),
                Op::NotEq => select!(!=),
                _ => unreachable!(),
            }
        }
        let mut accepted = 0;
        for (i, keep) in sel.iter().enumerate() {
            if *keep == 0 {
                continue;
            }
            accepted += 1;
            let row = self
                .projected
                .iter()
                .map(|&slot| self.lanes[slot].get(i))
                .collect();
            if !on_row(row, budget)? {
                return Ok(false);
            }
        }
        prof.scan_decoded_rows
            .fetch_add(accepted, Ordering::Relaxed);
        prof.scan_prefilter_rejected
            .fetch_add(self.len as u64 - accepted, Ordering::Relaxed);
        for c in &mut self.lanes {
            c.truncate(0);
        }
        self.len = 0;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::codec::encode_row_inline_datums;
    #[test]
    fn selection_preserves_nulls_and_row_order_across_fallback() {
        let mut s = Selection {
            lanes: [DataType::Date, DataType::Date, DataType::Text]
                .iter()
                .map(|t| Lane::new(t).unwrap())
                .collect(),
            needed: vec![true; 3],
            slots: vec![0, 1, 2],
            projected: vec![2, 0],
            tests: vec![(0, 1, Op::Lt)],
            top: 2,
            len: 0,
            selected: [0; N],
        };
        let mut budget = CellBudget::default();
        let profile = QueryProfileCounters::default();
        let mut output = vec![];
        let mut emit = |row, _: &mut CellBudget| {
            output.push(row);
            Ok(true)
        };
        for i in 0..N {
            let a = if i == 0 {
                Datum::Null
            } else {
                Datum::Date(i as i32)
            };
            let raw = encode_row_inline_datums(&[a, Datum::Date(3), Datum::Null]);
            assert!(matches!(s.add(&raw, &[]).unwrap(), RawMatch::ExactMatch));
        }
        assert!(s.full());
        assert!(s.drain(&profile, &mut budget, &mut emit).unwrap());
        let long = "a".repeat(MAX_LANE_STR_BYTES + 1);
        for name in ["a", long.as_str(), "b"] {
            let raw = encode_row_inline_datums(&[
                Datum::Date(-1),
                Datum::Date(0),
                Datum::String(name.into()),
            ]);
            let result = s.add(&raw, &[]).unwrap();
            if name.len() > MAX_LANE_STR_BYTES {
                assert!(matches!(result, RawMatch::NeedsFallback));
                assert!(s.drain(&profile, &mut budget, &mut emit).unwrap());
            } else {
                assert!(matches!(result, RawMatch::ExactMatch));
            }
        }
        s.drain(&profile, &mut budget, &mut emit).unwrap();
        assert_eq!(
            output,
            vec![
                vec![Datum::Null, Datum::Date(1)],
                vec![Datum::Null, Datum::Date(2)],
                vec![Datum::String("a".into()), Datum::Date(-1)],
                vec![Datum::String("b".into()), Datum::Date(-1)]
            ]
        );
    }
}
