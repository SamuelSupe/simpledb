//! Collapse correlated self-semi/anti-join peer tests `(group = g, peer != p)` in a
//! single PK-ordered scan over complete, co-partitioned groups.
//!
//! Supports standalone `EXISTS` other peer (`require_other_peer`), standalone `NOT EXISTS`
//! other qualifying peer (`forbid_other_qualifying_peer`), or both, optional sorted
//! `allowed` peer-key filter, distinct outer/semi/anti predicates, and arbitrary projected
//! output columns.
use super::*;

pub(super) struct Groups<'a> {
    group: usize,
    peer: usize,
    scope: RowScope,
    outer_pred: Option<PredStep>,
    qual_pred: Option<PredStep>,
    req_pred: Option<PredStep>,
    same_qual_pred: bool,
    allowed: Option<&'a [i64]>,
    require_other_peer: bool,
    forbid_other_qualifying_peer: bool,
    output_cols: Vec<usize>,
    /// Fast path: `[min(group, peer), max(group, peer)]` output with `forbid_other_qualifying_peer`
    /// reusing `outer_pred` and unfiltered `require_other_peer` (classic Q21 O(1)-RAM per group).
    fast_pair_mode: bool,
    current_key: Option<i64>,
    // Track distinct peer cardinality for `require_other_peer` (0, 1, or >=2).
    req_first_peer: Option<i64>,
    req_multiple_peers: bool,
    // Track distinct qualifying peer cardinality for `forbid_other_qualifying_peer` (0, 1, or >=2).
    qual_first_peer: Option<i64>,
    qual_multiple_peers: bool,
    // Fast-pair mode counter for the unique qualifying peer in the current group.
    fast_count: usize,
    // General mode per-group candidate buffer: `(peer, projected_row)` with exact memory tracking.
    pending: Vec<(i64, Row)>,
    pending_bytes: u64,
    pub(super) rows: Vec<Row>,
}

impl<'a> Groups<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        schema: &TableSchema,
        scan: &CellScanSpec,
        cols: &[RelCol],
        group: usize,
        peer: usize,
        predicate_sql: &str,
        allowed: Option<&'a [i64]>,
        require_other_peer: bool,
        forbid_other_qualifying_peer: bool,
        qualifying_predicate_sql: Option<&str>,
        require_predicate_sql: Option<&str>,
        output_cols: &[usize],
    ) -> DbResult<Self> {
        let bad = || DbError::SemanticError("invalid ordered peer group input".into());
        if (!require_other_peer && !forbid_other_qualifying_peer)
            || group >= cols.len()
            || peer >= cols.len()
            || group == peer
            || cols.len() < 2
            || output_cols.is_empty()
            || output_cols.iter().any(|&i| i >= cols.len())
            || !matches!(scan.access, CellAccess::Full)
            || !scan.filters.is_empty()
            || !scan.runtime_filters.is_empty()
            || allowed.is_some_and(|a| a.len() > MAX_RUNTIME_FILTER_KEYS || !a.is_sorted())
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
        let compile_opt = |sql_str: &str| -> DbResult<Option<PredStep>> {
            let trimmed = sql_str.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(PredStep::compile(
                    parse_single_expr(trimmed)?.as_ref(),
                    &scope,
                )))
            }
        };
        let outer_pred = compile_opt(predicate_sql)?;
        let (same_qual_pred, qual_pred) = if forbid_other_qualifying_peer {
            match qualifying_predicate_sql {
                None => (true, None),
                Some(qsql) => (false, compile_opt(qsql)?),
            }
        } else {
            (false, None)
        };
        let req_pred = if require_other_peer {
            match require_predicate_sql {
                None => None,
                Some(rsql) => compile_opt(rsql)?,
            }
        } else {
            None
        };
        let fast_pair_mode = forbid_other_qualifying_peer
            && same_qual_pred
            && req_pred.is_none()
            && output_cols == [group.min(peer), group.max(peer)];
        Ok(Self {
            group,
            peer,
            scope,
            outer_pred,
            qual_pred,
            req_pred,
            same_qual_pred,
            allowed,
            require_other_peer,
            forbid_other_qualifying_peer,
            output_cols: output_cols.to_vec(),
            fast_pair_mode,
            current_key: None,
            req_first_peer: None,
            req_multiple_peers: false,
            qual_first_peer: None,
            qual_multiple_peers: false,
            fast_count: 0,
            pending: Vec::new(),
            pending_bytes: 0,
            rows: Vec::new(),
        })
    }

    #[inline]
    fn drop_pending(&mut self, b: &mut CellBudget) {
        if self.pending_bytes > 0 {
            b.release_mem(self.pending_bytes);
            self.pending_bytes = 0;
        }
        self.pending.clear();
    }

    pub(super) fn push(&mut self, row: &Row, b: &mut CellBudget) -> DbResult<()> {
        let (Datum::Int64(key), Datum::Int64(peer)) = (&row[self.group], &row[self.peer]) else {
            return Err(DbError::Internal("non-integer peer key".into()));
        };
        if self.current_key.is_some_and(|k| k != *key) {
            self.flush(b)?;
        }
        self.current_key = Some(*key);

        if self.require_other_peer && !self.req_multiple_peers {
            let req_ok = match &self.req_pred {
                Some(p) => p.eval(row, &self.scope)?,
                None => true,
            };
            if req_ok {
                match self.req_first_peer {
                    None => self.req_first_peer = Some(*peer),
                    Some(first) if first != *peer => self.req_multiple_peers = true,
                    Some(_) => {}
                }
            }
        }

        if self.fast_pair_mode {
            let outer_ok = match &self.outer_pred {
                Some(p) => p.eval(row, &self.scope)?,
                None => true,
            };
            if outer_ok {
                match self.qual_first_peer {
                    None => self.qual_first_peer = Some(*peer),
                    Some(first) if first != *peer => self.qual_multiple_peers = true,
                    Some(_) => {}
                }
                self.fast_count += 1;
            }
            return Ok(());
        }

        let mut outer_eval: Option<bool> = None;
        if self.forbid_other_qualifying_peer && !self.qual_multiple_peers {
            let qual_ok = if self.same_qual_pred {
                let ok = match &self.outer_pred {
                    Some(p) => p.eval(row, &self.scope)?,
                    None => true,
                };
                outer_eval = Some(ok);
                ok
            } else {
                match &self.qual_pred {
                    Some(p) => p.eval(row, &self.scope)?,
                    None => true,
                }
            };
            if qual_ok {
                match self.qual_first_peer {
                    None => self.qual_first_peer = Some(*peer),
                    Some(first) if first != *peer => {
                        self.qual_multiple_peers = true;
                        // >= 2 distinct qualifying peers in this group means EVERY row in
                        // the group has another qualifying peer and fails NOT EXISTS.
                        self.drop_pending(b);
                    }
                    Some(_) => {}
                }
            }
        }

        if self.forbid_other_qualifying_peer && self.qual_multiple_peers {
            return Ok(());
        }
        if let Some(allowed) = self.allowed
            && allowed.binary_search(peer).is_err()
        {
            return Ok(());
        }
        let outer_ok = match outer_eval {
            Some(ok) => ok,
            None => match &self.outer_pred {
                Some(p) => p.eval(row, &self.scope)?,
                None => true,
            },
        };
        if outer_ok {
            let proj: Row = self.output_cols.iter().map(|&i| row[i].clone()).collect();
            let rb = approx_row_bytes(&proj);
            if b.remaining_bytes() < rb {
                return Err(paged_join_refusal());
            }
            b.charge_mem(rb)?;
            self.pending_bytes += rb;
            self.pending.push((*peer, proj));
        }
        Ok(())
    }

    pub(super) fn flush(&mut self, b: &mut CellBudget) -> DbResult<()> {
        // Filtering earlier would hide competing peers outside the allowed set.
        if self.fast_pair_mode {
            if let (Some(key), Some(peer)) = (self.current_key.take(), self.qual_first_peer.take())
                && !self.qual_multiple_peers
                && (!self.require_other_peer
                    || self.req_multiple_peers
                    || self.req_first_peer.is_some_and(|p0| p0 != peer))
                && self.allowed.is_none_or(|a| a.binary_search(&peer).is_ok())
            {
                for _ in 0..self.fast_count {
                    let mut row = vec![Datum::Int64(key), Datum::Int64(peer)];
                    if self.group > self.peer {
                        row.swap(0, 1);
                    }
                    charge_join_row(b, &row)?;
                    self.rows.push(row);
                }
            }
        } else if self.current_key.take().is_some() {
            let req_first = self.req_first_peer;
            let req_multi = self.req_multiple_peers;
            let qual_first = self.qual_first_peer;
            let qual_multi = self.qual_multiple_peers;
            let require = self.require_other_peer;
            let forbid = self.forbid_other_qualifying_peer;
            let pending = std::mem::take(&mut self.pending);
            let pending_bytes = std::mem::take(&mut self.pending_bytes);
            if pending_bytes > 0 {
                b.release_mem(pending_bytes);
            }
            for (peer, proj) in pending {
                let has_other_req =
                    !require || req_multi || req_first.is_some_and(|p0| p0 != peer);
                let has_other_qual =
                    forbid && (qual_multi || qual_first.is_some_and(|p0| p0 != peer));
                if has_other_req && !has_other_qual {
                    charge_join_row(b, &proj)?;
                    self.rows.push(proj);
                }
            }
        }
        self.req_first_peer = None;
        self.req_multiple_peers = false;
        self.qual_first_peer = None;
        self.qual_multiple_peers = false;
        self.fast_count = 0;
        Ok(())
    }
}
