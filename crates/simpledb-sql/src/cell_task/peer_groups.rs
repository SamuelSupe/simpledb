//! Collapse two correlated peer tests in a single PK-ordered scan.
//! Emit the group and peer in their original projection order.
use super::*;

pub(super) struct Groups<'a> {
    group: usize,
    peer: usize,
    scope: RowScope,
    predicate: PredStep,
    allowed: &'a [i64],
    current: Option<(i64, i64)>,
    other_seen: bool,
    qualifying: Option<i64>,
    multiple: bool,
    count: usize,
    pub(super) rows: Vec<Row>,
}

impl<'a> Groups<'a> {
    pub(super) fn new(
        schema: &TableSchema,
        scan: &CellScanSpec,
        cols: &[RelCol],
        group: usize,
        peer: usize,
        predicate_sql: &str,
        allowed: &'a [i64],
    ) -> DbResult<Self> {
        let bad = || DbError::SemanticError("invalid ordered peer group input".into());
        if group >= cols.len()
            || peer >= cols.len()
            || group == peer
            || cols.len() < 2
            || !matches!(scan.access, CellAccess::Full)
            || !scan.filters.is_empty()
            || !scan.runtime_filters.is_empty()
            || allowed.len() > MAX_RUNTIME_FILTER_KEYS
            || !allowed.is_sorted()
            || schema.pk_col_indices().first() != scan.columns.get(group)
            || !schema.partition.as_ref().is_some_and(|p| {
                let keys = p.partition_columns();
                keys.len() == 1 && keys[0].eq_ignore_ascii_case(&cols[group].name)
            })
        {
            return Err(bad());
        }
        for i in [group, peer] {
            let c = &schema.columns[scan.columns[i]];
            if c.nullable
                || !matches!(
                    c.data_type,
                    DataType::Int | DataType::BigInt | DataType::SmallInt | DataType::TinyInt
                )
            {
                return Err(bad());
            }
        }
        let scope = RelTable {
            cols: cols.to_vec(),
            rows: vec![],
        }
        .build_scope();
        let predicate = PredStep::compile(parse_single_expr(predicate_sql)?.as_ref(), &scope);
        Ok(Self {
            group,
            peer,
            scope,
            predicate,
            allowed,
            current: None,
            other_seen: false,
            qualifying: None,
            multiple: false,
            count: 0,
            rows: Vec::new(),
        })
    }

    pub(super) fn push(&mut self, row: &Row, b: &mut CellBudget) -> DbResult<()> {
        let (Datum::Int64(key), Datum::Int64(peer)) = (&row[self.group], &row[self.peer]) else {
            return Err(DbError::Internal("non-integer peer key".into()));
        };
        if self.current.is_some_and(|(k, _)| k != *key) {
            self.flush(b)?
        }
        let (_, first) = self.current.get_or_insert((*key, *peer));
        self.other_seen |= *first != *peer;
        if self.predicate.eval(row, &self.scope)? {
            self.multiple |= *self.qualifying.get_or_insert(*peer) != *peer;
            self.count += 1;
        }
        Ok(())
    }

    pub(super) fn flush(&mut self, b: &mut CellBudget) -> DbResult<()> {
        // Filtering earlier would hide competing peers outside the target set.
        if let (Some((key, _)), Some(peer)) = (self.current.take(), self.qualifying.take())
            && self.other_seen
            && !self.multiple
            && self.allowed.binary_search(&peer).is_ok()
        {
            for _ in 0..self.count {
                let mut row = vec![Datum::Int64(key), Datum::Int64(peer)];
                if self.group > self.peer {
                    row.swap(0, 1)
                }
                charge_join_row(b, &row)?;
                self.rows.push(row);
            }
        }
        self.count = 0;
        self.multiple = false;
        self.other_seen = false;
        Ok(())
    }
}
