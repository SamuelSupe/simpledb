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
const MAX_SELECTION_PROJ_COLS: usize = 64;
const MAX_SELECTION_NEEDED_COLS: usize = 128;

enum Lane {
    Number(Numbers),
    Float64 { values: Vec<f64>, valid: Vec<u8> },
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
            DataType::Float | DataType::Double => Some(Self::Float64 {
                values: Vec::with_capacity(N),
                valid: Vec::with_capacity(N),
            }),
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
            Self::Float64 { values, valid } => match tag {
                tags::NULL => {
                    values.push(0.0);
                    valid.push(0);
                }
                tags::FLOAT64 if b.len() == 8 => {
                    values.push(f64::from_le_bytes(b.try_into().unwrap()));
                    valid.push(1);
                }
                _ => return false,
            },
            Self::Decimal(v) => match tag {
                tags::NULL => v.push(None),
                tags::DECIMAL if b.len() == 16 && b[0] == 0 && b[1] == 0 && b[2] <= 28 && (b[3] & 0x7f) == 0 => {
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
            Self::Float64 { values, valid } => {
                values.truncate(n);
                valid.truncate(n);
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
            Self::Float64 { values, valid } => {
                if valid[i] == 0 {
                    Datum::Null
                } else {
                    Datum::Float64(values[i])
                }
            }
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
            || spec.columns.len() > MAX_SELECTION_PROJ_COLS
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
        if cols == 0 || cols > MAX_SELECTION_NEEDED_COLS {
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
        macro_rules! push_fixed {
            ($col:expr, $w:expr, $on_null:expr, $on_val:expr) => {{
                let Some((_, bm, data)) = pax.fixed_col_raw($col) else { return false };
                if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) { $on_null; }
                else { $on_val(&data[ri * $w..(ri + 1) * $w]); }
                true
            }};
        }
        for (col, &need) in self.needed.iter().enumerate() {
            if !need { continue; }
            let ok = pax.col_meta(col).is_some_and(|m| match (&mut self.lanes[self.slots[col]], m.kind) {
                (Lane::Number(c), PaxColKind::AllNull) => { c.values.push(0); c.valid.push(0); true }
                (Lane::Number(c), PaxColKind::I64) if c.kind == NumKind::Int64 =>
                    push_fixed!(col, 8, { c.values.push(0); c.valid.push(0); }, |s: &[u8]| { c.values.push(i64::from_le_bytes(s.try_into().unwrap())); c.valid.push(1); }),
                (Lane::Number(c), PaxColKind::Date) if c.kind == NumKind::Date =>
                    push_fixed!(col, 4, { c.values.push(0); c.valid.push(0); }, |s: &[u8]| { c.values.push(i32::from_le_bytes(s.try_into().unwrap()) as i64); c.valid.push(1); }),
                (Lane::Number(c), PaxColKind::Timestamp) if c.kind == NumKind::Timestamp =>
                    push_fixed!(col, 8, { c.values.push(0); c.valid.push(0); }, |s: &[u8]| { c.values.push(i64::from_le_bytes(s.try_into().unwrap())); c.valid.push(1); }),
                (Lane::Float64 { values, valid }, PaxColKind::AllNull) => { values.push(0.0); valid.push(0); true }
                (Lane::Float64 { values, valid }, PaxColKind::F64) =>
                    push_fixed!(col, 8, { values.push(0.0); valid.push(0); }, |s: &[u8]| { values.push(f64::from_le_bytes(s.try_into().unwrap())); valid.push(1); }),
                (Lane::Decimal(v), PaxColKind::AllNull) => { v.push(None); true }
                (Lane::Decimal(v), PaxColKind::Decimal16) => match pax.fixed_col_raw(col) {
                    Some((_, bm, _data)) if bm.is_some_and(|b| (b[ri >> 3] & (1u8 << (ri & 7))) == 0) => {
                        v.push(None);
                        true
                    }
                    Some((_, _, data)) => {
                        let s = &data[ri * 16..(ri + 1) * 16];
                        if s[0] == 0 && s[1] == 0 && s[2] <= 28 && (s[3] & 0x7f) == 0 {
                            v.push(Some(rust_decimal::Decimal::deserialize(s.try_into().unwrap())));
                            true
                        } else {
                            false
                        }
                    }
                    None => false,
                },
                (Lane::Decimal(v), PaxColKind::I64) =>
                    push_fixed!(col, 8, v.push(None), |s: &[u8]| v.push(Some(rust_decimal::Decimal::from(i64::from_le_bytes(s.try_into().unwrap()))))),
                (Lane::Bool(v), PaxColKind::AllNull) => { v.push(None); true }
                (Lane::Bool(v), PaxColKind::Bool) =>
                    push_fixed!(col, 1, v.push(None), |s: &[u8]| v.push(Some(s[0] != 0))),
                (Lane::Text(s), PaxColKind::AllNull) => { s.spans.push((s.arena.len() as u32, 0)); s.valid.push(0); true }
                (Lane::Text(s), PaxColKind::Str) => match pax.var_cell_at(col, ri) {
                    None => { s.spans.push((s.arena.len() as u32, 0)); s.valid.push(0); true }
                    Some(b) if b.len() <= MAX_LANE_STR_BYTES && std::str::from_utf8(b).is_ok() => {
                        let start = s.arena.len() as u32;
                        s.arena.extend_from_slice(b); s.spans.push((start, b.len() as u32)); s.valid.push(1);
                        true
                    }
                    Some(_) => false,
                },
                _ => false,
            });
            if !ok {
                for c in &mut self.lanes { c.truncate(prev); }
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

    #[test]
    fn selection_plans_and_executes_wide_80_col_table_with_float64() {
        use simpledb_catalog::{ColumnDef, TableSchema};
        use simpledb_common::Collation;
        let columns: Vec<ColumnDef> = (0..80)
            .map(|i| {
                let dt = match i % 5 {
                    0 => DataType::BigInt,
                    1 => DataType::Double,
                    2 => DataType::Decimal { precision: 10, scale: 2 },
                    3 => DataType::Date,
                    _ => DataType::Varchar(Some(32)),
                };
                ColumnDef {
                    col_id: (i + 1) as u16,
                    name: format!("c{i}"),
                    data_type: dt,
                    declared_type: None,
                    nullable: i != 0,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: Collation::Utf8mb4Bin,
                    comment: None,
                }
            })
            .collect();
        let schema = TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id: 9,
            db_id: 1,
            name: "wide80".into(),
            columns,
            primary_key: vec!["c0".into()],
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: 81,
            next_index_id: 1,
            blob_inline_threshold_bytes: 4096,
            partition: None,
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        };
        // Project 48 columns (previously capped at 12!) across cols 0..80 including Double & BigInt.
        let proj_cols: Vec<usize> = (0..48).map(|i| (i * 80) / 48).collect();
        let spec = CellScanSpec {
            alias: "wide80".into(),
            columns: proj_cols.clone(),
            filters: vec!["c50 >= 100 AND c0 < c50".into()],
            access: CellAccess::Full,
            runtime_filters: vec![],
        };
        let compiled = CompiledCellScan::compile(&schema, &spec).unwrap();
        let mut budget = CellBudget::default();
        let (mut sel, charged) = Selection::plan(&schema, &spec, &compiled, &mut budget)
            .expect("Selection::plan must accept 48 projected cols on 80-col wide table");
        assert!(charged > 0);
        let profile = QueryProfileCounters::default();
        for r in 0..10i64 {
            let row: Vec<Datum> = (0..80)
                .map(|ci| match ci % 5 {
                    0 => Datum::Int64(if ci == 50 { 95 + r * 2 } else { r + ci as i64 }),
                    1 => if r == 5 && ci == 1 { Datum::Null } else { Datum::Float64(r as f64 + ci as f64 * 0.5) },
                    2 => Datum::Decimal(rust_decimal::Decimal::new(r * 100 + ci as i64, 2)),
                    3 => Datum::Date(19_000 + r as i32),
                    _ => Datum::String(format!("v{ci}_{r}")),
                })
                .collect();
            let raw = encode_row_inline_datums(&row);
            let _ = sel.add(&raw, compiled.compiled.raw_preds()).unwrap();
        }
        let mut out = Vec::new();
        sel.drain(&profile, &mut budget, &mut |row, _| {
            out.push(row);
            Ok(true)
        })
        .unwrap();
        // Rows with c50 = 95 + r*2 >= 100 are r = 3..=9 (7 rows).
        assert_eq!(out.len(), 7);
        assert_eq!(out[0].len(), 48);
        // Check r = 5 has NULL in projected col 1 (Float64 lane).
        let pos_c1 = proj_cols.iter().position(|&c| c == 1).unwrap();
        assert_eq!(out[2][pos_c1], Datum::Null);
        assert_eq!(out[0][pos_c1], Datum::Float64(3.5));
        budget.release_mem(charged);
    }
}
