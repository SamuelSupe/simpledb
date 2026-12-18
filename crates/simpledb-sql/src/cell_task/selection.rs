//! Narrow Cell scans. Evaluate column comparisons over dense vectors, then
//! materialize only selected rows, in storage order. Non-exact encodings and
//! legacy rows are handed back to the scalar path at their original position.
use super::*;
use crate::vec_batch::{InlineStr16, extract_raw_preds};
use simpledb_common::codec::{RawMatch, cell_tags as tags, filter_and_visit_raw_row};
use sqlparser::ast::BinaryOperator as Op;
const N: usize = 512;
struct Numbers {
    values: Vec<i64>,
    valid: Vec<u8>,
    date: bool,
}
enum Lane {
    Number(Numbers),
    Text(Vec<Option<InlineStr16>>),
}
impl Lane {
    fn new(t: &DataType) -> Option<Self> {
        match t {
            DataType::BigInt
            | DataType::Int
            | DataType::SmallInt
            | DataType::TinyInt
            | DataType::Date => Some(Self::Number(Numbers {
                values: Vec::with_capacity(N),
                valid: Vec::with_capacity(N),
                date: matches!(t, DataType::Date),
            })),
            DataType::Varchar(_) | DataType::Text => Some(Self::Text(Vec::with_capacity(N))),
            _ => None,
        }
    }
    fn push(&mut self, tag: u8, b: &[u8]) -> bool {
        match self {
            Self::Number(c) => {
                let n = match tag {
                    tags::INT64 if !c.date => i64::from_le_bytes(b.try_into().unwrap()),
                    tags::DATE if c.date => i32::from_le_bytes(b.try_into().unwrap()) as i64,
                    tags::NULL => 0,
                    _ => return false,
                };
                c.values.push(n);
                c.valid.push(u8::from(tag != tags::NULL));
            }
            Self::Text(v) => match tag {
                tags::NULL => v.push(None),
                tags::STRING if std::str::from_utf8(b).is_ok() => {
                    let Some(t) = InlineStr16::from_slice(b) else {
                        return false;
                    };
                    v.push(Some(t));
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
            Self::Text(v) => v.truncate(n),
        }
    }
    fn get(&self, i: usize) -> Datum {
        match self {
            Self::Number(c) if c.valid[i] == 0 => Datum::Null,
            Self::Number(c) if c.date => Datum::Date(c.values[i] as i32),
            Self::Number(c) => Datum::Int64(c.values[i]),
            Self::Text(v) => v[i].map_or(Datum::Null, |s| {
                Datum::String(std::str::from_utf8(s.as_bytes()).unwrap().to_owned())
            }),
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
        if tests.is_empty() {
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
        if cols > 16 {
            return None;
        }
        let bytes = (cols * (N * std::mem::size_of::<Option<InlineStr16>>() + 128)
            + N
            + schema.columns.len() * 16) as u64;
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
        for name in ["a", "a".repeat(17).as_str(), "b"] {
            let raw = encode_row_inline_datums(&[
                Datum::Date(-1),
                Datum::Date(0),
                Datum::String(name.into()),
            ]);
            let result = s.add(&raw, &[]).unwrap();
            if name.len() > 16 {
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
