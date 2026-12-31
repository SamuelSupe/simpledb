//! Composable multi-stage Cell pipeline: broadcast dimension lookup (1-key, 2-key, or
//! multi-key) + co-located header inner join + optional fused partial aggregation.
//!
//! Both scans use the original snapshot. No intermediate row escapes this task, so a
//! late quota refusal can discard the entire attempt cleanly via `paged_join_refusal`.
use super::paged_join_refusal as refuse;
use super::*;
use crate::expr::combine_collation;

fn resolve_col_idx(cols: &[RelCol], sql: &str) -> DbResult<usize> {
    let scope = RelTable {
        cols: cols.to_vec(),
        rows: Vec::new(),
    }
    .build_scope();
    ex::try_resolve_col(parse_single_expr(sql)?.as_ref(), &scope).ok_or_else(refuse)
}

fn is_signed_int_dt(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
    )
}

fn integer(row: &[Datum], col: usize) -> DbResult<Option<i64>> {
    match row.get(col) {
        Some(Datum::Int64(x)) => Ok(Some(*x)),
        Some(Datum::Null) => Ok(None),
        _ => Err(refuse()),
    }
}

/// Conservative memory bound for a broadcast dimension table (1+ columns, any key arity).
/// Accounts for hash buckets at <= 7/8 load including power-of-two rounding.
pub fn build_bytes(rows: &[Row]) -> Option<u64> {
    if rows.is_empty() || rows.len() > MAX_BROADCAST_BUILD_ROWS {
        return None;
    }
    let width = rows[0].len();
    if width == 0 {
        return None;
    }
    let buckets = (rows.len() * 8).div_ceil(7).next_power_of_two().max(8);
    let mut bytes = (buckets * (std::mem::size_of::<([i64; 2], usize)>() + 1) + 16) as u64;
    for row in rows {
        if row.len() != width {
            return None;
        }
        bytes = bytes.saturating_add(approx_row_bytes(row));
        if bytes > MAX_BROADCAST_BUILD_BYTES {
            return None;
        }
    }
    Some(bytes)
}

enum DimIndex {
    /// Fast path: 1 signed-int key (`i64`) with linked-list chaining for duplicate keys.
    SingleI64 {
        fact_col: usize,
        index: crate::vec_batch::FastMap<i64, usize>,
        next: Vec<usize>,
        rows: Vec<Row>,
    },
    /// Fast path: 2 unique signed-int keys at build columns `[0, 1]` with flat payload storage.
    PairI64Unique {
        fact_x: usize,
        fact_y: usize,
        index: crate::vec_batch::FastMap<[i64; 2], usize>,
        payload: Vec<Datum>,
        width: usize,
    },
    /// General path: arbitrary K >= 1 keys of any hashable/collated type with duplicate support.
    General {
        fact_cols: Vec<usize>,
        colls: Vec<Collation>,
        index: crate::vec_batch::FastMap<Vec<EqKey>, usize>,
        next: Vec<usize>,
        rows: Vec<Row>,
    },
}

#[derive(Clone, Copy)]
enum DimHit {
    PairOffset(usize),
    ChainHead(usize),
}

impl DimIndex {
    fn build(
        fact_cols: &[RelCol],
        build_cols: &[RelCol],
        lookup: &[(String, String)],
        rows: Vec<Row>,
        budget: &mut CellBudget,
    ) -> DbResult<Self> {
        if lookup.is_empty() {
            return Err(refuse());
        }
        let bytes = build_bytes(&rows).ok_or_else(refuse)?;
        let incoming = rows.iter().map(|row| approx_row_bytes(row)).sum::<u64>();
        if bytes + incoming > budget.remaining_bytes() {
            return Err(refuse());
        }
        budget.charge_mem(bytes + incoming)?;

        let mut f_idx = Vec::with_capacity(lookup.len());
        let mut b_idx = Vec::with_capacity(lookup.len());
        let mut colls = Vec::with_capacity(lookup.len());
        let mut all_signed_i64 = true;
        for (fsql, bsql) in lookup {
            let fi = resolve_col_idx(fact_cols, fsql)?;
            let bi = resolve_col_idx(build_cols, bsql)?;
            let (fdt, bdt) = (&fact_cols[fi].data_type, &build_cols[bi].data_type);
            all_signed_i64 &= is_signed_int_dt(fdt) && is_signed_int_dt(bdt);
            let coll = combine_collation(fact_cols[fi].collation, build_cols[bi].collation);
            if coll == Collation::GbkChineseCi {
                budget.release_mem(bytes + incoming);
                return Err(refuse());
            }
            f_idx.push(fi);
            b_idx.push(bi);
            colls.push(coll);
        }

        // Fast path 1: single signed-int key.
        if f_idx.len() == 1 && all_signed_i64 {
            let (fc, bc) = (f_idx[0], b_idx[0]);
            let mut index =
                crate::vec_batch::FastMap::with_capacity_and_hasher(rows.len(), Default::default());
            let mut next = Vec::with_capacity(rows.len());
            let mut stored = Vec::with_capacity(rows.len());
            for (n, row) in rows.into_iter().enumerate() {
                budget.tick(n)?;
                let Some(k) = integer(&row, bc)? else {
                    continue;
                };
                let prev = index.insert(k, stored.len()).unwrap_or(END);
                next.push(prev);
                stored.push(row);
            }
            budget.release_mem(incoming);
            return Ok(Self::SingleI64 {
                fact_col: fc,
                index,
                next,
                rows: stored,
            });
        }

        // Fast path 2: two unique signed-int keys at build slots [0, 1].
        if f_idx.len() == 2 && all_signed_i64 && b_idx == [0, 1] {
            let width = rows[0].len() - 2;
            let mut index =
                crate::vec_batch::FastMap::with_capacity_and_hasher(rows.len(), Default::default());
            let mut payload = Vec::with_capacity(width * rows.len());
            let mut has_dup = false;
            for (n, row) in rows.iter().enumerate() {
                budget.tick(n)?;
                let (Some(x), Some(y)) = (integer(row, 0)?, integer(row, 1)?) else {
                    continue;
                };
                if index.insert([x, y], payload.len()).is_some() {
                    has_dup = true;
                    break;
                }
                payload.extend(row.iter().skip(2).cloned());
            }
            if !has_dup {
                budget.release_mem(incoming);
                return Ok(Self::PairI64Unique {
                    fact_x: f_idx[0],
                    fact_y: f_idx[1],
                    index,
                    payload,
                    width,
                });
            }
            // Fall through to General path on duplicate 2-key build rows!
        }

        // General path: arbitrary K >= 1 keys with exact EqKey collation handling.
        let mut index =
            crate::vec_batch::FastMap::with_capacity_and_hasher(rows.len(), Default::default());
        let mut next = Vec::with_capacity(rows.len());
        let mut stored = Vec::with_capacity(rows.len());
        for (n, row) in rows.into_iter().enumerate() {
            budget.tick(n)?;
            let mut key = Vec::with_capacity(b_idx.len());
            let mut has_null = false;
            for (&bi, &coll) in b_idx.iter().zip(&colls) {
                let d = row.get(bi).ok_or_else(refuse)?;
                if d.is_null() {
                    has_null = true;
                    break;
                }
                key.push(EqKey::from_datum(d, coll));
            }
            if has_null {
                continue;
            }
            let prev = index.insert(key, stored.len()).unwrap_or(END);
            next.push(prev);
            stored.push(row);
        }
        budget.release_mem(incoming);
        Ok(Self::General {
            fact_cols: f_idx,
            colls,
            index,
            next,
            rows: stored,
        })
    }

    #[inline]
    fn probe(&self, fact_row: &[Datum], key_buf: &mut Vec<EqKey>) -> DbResult<Option<DimHit>> {
        match self {
            Self::SingleI64 {
                fact_col, index, ..
            } => {
                let Some(k) = integer(fact_row, *fact_col)? else {
                    return Ok(None);
                };
                Ok(index.get(&k).copied().map(DimHit::ChainHead))
            }
            Self::PairI64Unique {
                fact_x,
                fact_y,
                index,
                ..
            } => {
                let (Some(u), Some(v)) = (integer(fact_row, *fact_x)?, integer(fact_row, *fact_y)?)
                else {
                    return Ok(None);
                };
                Ok(index.get(&[u, v]).copied().map(DimHit::PairOffset))
            }
            Self::General {
                fact_cols,
                colls,
                index,
                ..
            } => {
                key_buf.clear();
                for (&fi, &coll) in fact_cols.iter().zip(colls) {
                    let d = fact_row.get(fi).ok_or_else(refuse)?;
                    if d.is_null() {
                        return Ok(None);
                    }
                    key_buf.push(EqKey::from_datum(d, coll));
                }
                Ok(index.get(key_buf).copied().map(DimHit::ChainHead))
            }
        }
    }

    fn emit_joined(
        &self,
        hit_row: &[Datum],
        header: &[Datum],
        dim_hit: DimHit,
        joined: &mut Row,
        mut emit: impl FnMut(&[Datum]) -> DbResult<()>,
    ) -> DbResult<()> {
        match (self, dim_hit) {
            (
                Self::PairI64Unique {
                    fact_x,
                    fact_y,
                    payload,
                    width,
                    ..
                },
                DimHit::PairOffset(off),
            ) => {
                joined.clear();
                joined.extend_from_slice(hit_row);
                joined.extend_from_slice(header);
                joined.push(hit_row[*fact_x].clone());
                joined.push(hit_row[*fact_y].clone());
                joined.extend_from_slice(&payload[off..off + *width]);
                emit(joined)
            }
            (Self::SingleI64 { next, rows, .. }, DimHit::ChainHead(mut idx))
            | (Self::General { next, rows, .. }, DimHit::ChainHead(mut idx)) => {
                while idx != END {
                    joined.clear();
                    joined.extend_from_slice(hit_row);
                    joined.extend_from_slice(header);
                    joined.extend_from_slice(&rows[idx]);
                    emit(joined)?;
                    idx = next[idx];
                }
                Ok(())
            }
            _ => Err(refuse()),
        }
    }
}

struct Match {
    row: Row,
    dim_hit: DimHit,
    next: usize,
}

enum LocalIndex {
    SingleI64 {
        fact_col: usize,
        header_col: usize,
        heads: crate::vec_batch::FastMap<i64, usize>,
    },
    General {
        fact_cols: Vec<usize>,
        header_cols: Vec<usize>,
        colls: Vec<Collation>,
        heads: crate::vec_batch::FastMap<Vec<EqKey>, usize>,
    },
}

impl LocalIndex {
    fn new(
        fact_cols: &[RelCol],
        header_cols: &[RelCol],
        local: &[(String, String)],
    ) -> DbResult<Self> {
        if local.is_empty() {
            return Err(refuse());
        }
        let mut f_idx = Vec::with_capacity(local.len());
        let mut h_idx = Vec::with_capacity(local.len());
        let mut colls = Vec::with_capacity(local.len());
        let mut all_signed = true;
        for (fsql, hsql) in local {
            let fi = resolve_col_idx(fact_cols, fsql)?;
            let hi = resolve_col_idx(header_cols, hsql)?;
            all_signed &=
                is_signed_int_dt(&fact_cols[fi].data_type) && is_signed_int_dt(&header_cols[hi].data_type);
            let coll = combine_collation(fact_cols[fi].collation, header_cols[hi].collation);
            if coll == Collation::GbkChineseCi {
                return Err(refuse());
            }
            f_idx.push(fi);
            h_idx.push(hi);
            colls.push(coll);
        }
        if f_idx.len() == 1 && all_signed {
            Ok(Self::SingleI64 {
                fact_col: f_idx[0],
                header_col: h_idx[0],
                heads: Default::default(),
            })
        } else {
            Ok(Self::General {
                fact_cols: f_idx,
                header_cols: h_idx,
                colls,
                heads: Default::default(),
            })
        }
    }

    fn insert_fact(&mut self, row: &[Datum], pos: usize) -> DbResult<Option<usize>> {
        match self {
            Self::SingleI64 {
                fact_col, heads, ..
            } => {
                let Some(k) = integer(row, *fact_col)? else {
                    return Ok(None);
                };
                Ok(Some(heads.insert(k, pos).unwrap_or(END)))
            }
            Self::General {
                fact_cols,
                colls,
                heads,
                ..
            } => {
                let mut key = Vec::with_capacity(fact_cols.len());
                for (&fi, &coll) in fact_cols.iter().zip(colls.iter()) {
                    let d = row.get(fi).ok_or_else(refuse)?;
                    if d.is_null() {
                        return Ok(None);
                    }
                    key.push(EqKey::from_datum(d, coll));
                }
                Ok(Some(heads.insert(key, pos).unwrap_or(END)))
            }
        }
    }

    fn probe_header(&self, header: &[Datum], key_buf: &mut Vec<EqKey>) -> DbResult<usize> {
        match self {
            Self::SingleI64 {
                header_col, heads, ..
            } => {
                let Some(id) = integer(header, *header_col)? else {
                    return Ok(END);
                };
                Ok(heads.get(&id).copied().unwrap_or(END))
            }
            Self::General {
                header_cols,
                colls,
                heads,
                ..
            } => {
                key_buf.clear();
                for (&hi, &coll) in header_cols.iter().zip(colls) {
                    let d = header.get(hi).ok_or_else(refuse)?;
                    if d.is_null() {
                        return Ok(END);
                    }
                    key_buf.push(EqKey::from_datum(d, coll));
                }
                Ok(heads.get(key_buf).copied().unwrap_or(END))
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute(
    engine: &Arc<dyn StorageEngine>,
    fact: &TableSchema,
    header: &TableSchema,
    tid: TenantId,
    read_ts: u64,
    scan: &CellScanSpec,
    compiled: &CompiledCellScan,
    stages: &mut [CellStage],
    budget: &mut CellBudget,
    prof: &QueryProfileCounters,
) -> Result<CellTaskOutput, InputError> {
    let (bcast, coloc, agg_opt) = match stages {
        [b @ CellStage::BroadcastHashJoin { .. }, c @ CellStage::ColocatedJoin { .. }] => {
            (b, c, None)
        }
        [
            b @ CellStage::BroadcastHashJoin { .. },
            c @ CellStage::ColocatedJoin { .. },
            CellStage::FusedPartialAgg(agg),
        ] => (b, c, Some(agg as &FusedAggSpec)),
        _ => return Err(refuse().into()),
    };
    let CellStage::BroadcastHashJoin {
        kind: CellJoinKind::Inner,
        local_is_left: true,
        build_cols,
        build_rows,
        equi_pairs_sql: lookup,
        inequalities_sql: inequalities,
        residual_on_sql: None,
        membership: false,
        ..
    } = bcast
    else {
        return Err(refuse().into());
    };
    let CellStage::ColocatedJoin {
        kind: CellJoinKind::Inner,
        right_scan,
        equi_pairs_sql: local,
        inequalities_sql: other,
        residual_on_sql: None,
        membership: false,
    } = coloc
    else {
        return Err(refuse().into());
    };
    if !inequalities.is_empty()
        || !other.is_empty()
        || lookup.is_empty()
        || local.is_empty()
        || build_rows.first().map(Vec::len) != Some(build_cols.len())
    {
        return Err(refuse().into());
    }
    let right = CompiledCellScan::compile(header, right_scan)?;
    let dimension = DimIndex::build(
        &compiled.out_cols,
        build_cols,
        lookup,
        std::mem::take(build_rows),
        budget,
    )?;
    let mut local_index = LocalIndex::new(&compiled.out_cols, &right.out_cols, local)?;
    let mut matches = Vec::<Match>::new();
    let mut dim_key_buf = Vec::new();
    prof.broadcast_joins.fetch_add(1, Ordering::Relaxed);
    prof.colocated_joins.fetch_add(1, Ordering::Relaxed);
    stream_scan_range_opts(
        engine,
        fact,
        tid,
        read_ts,
        scan,
        compiled,
        None,
        true,
        true,
        0,
        budget,
        prof,
        |mut row, b| {
            let Some(dim_hit) = dimension.probe(&row, &mut dim_key_buf)? else {
                return Ok(true);
            };
            // Reserve the chain link, index and spare vector capacity separately
            // from the decoded row. Only a query-local refusal permits fallback.
            if b.remaining_bytes() < approx_row_bytes(&row) + 96 {
                return Err(refuse());
            }
            let Some(next) = local_index.insert_fact(&row, matches.len())? else {
                return Ok(true);
            };
            charge_join_row(b, &row)?;
            b.charge_mem(96)?;
            row.shrink_to_fit();
            matches.push(Match { row, dim_hit, next });
            Ok(true)
        },
    )
    .await?;

    let joined_width = compiled.out_cols.len() + right.out_cols.len() + build_cols.len();
    if let Some(agg) = agg_opt {
        let group = CompiledFusedAgg::compile(agg)?;
        let mut sink = FusedAggSink::new(&group);
        if !matches.is_empty() {
            let mut joined = Vec::with_capacity(joined_width);
            let mut loc_key_buf = Vec::new();
            stream_scan_range(
                engine,
                header,
                tid,
                read_ts,
                right_scan,
                &right,
                None,
                true,
                1,
                budget,
                prof,
                |header_row, b| {
                    let mut pos = local_index.probe_header(&header_row, &mut loc_key_buf)?;
                    while pos != END {
                        let hit = &matches[pos];
                        dimension.emit_joined(
                            &hit.row,
                            &header_row,
                            hit.dim_hit,
                            &mut joined,
                            |row_slice| sink.feed(row_slice, b),
                        )?;
                        pos = hit.next;
                    }
                    Ok(true)
                },
            )
            .await?;
        }
        Ok(CellTaskOutput::PartialAgg {
            batch: sink.into_batch(),
            profile: prof.snapshot(),
        })
    } else {
        let mut out_cols = Vec::with_capacity(joined_width);
        out_cols.extend_from_slice(&compiled.out_cols);
        out_cols.extend_from_slice(&right.out_cols);
        out_cols.extend_from_slice(build_cols);
        let mut out_rows = Vec::new();
        if !matches.is_empty() {
            let mut joined = Vec::with_capacity(joined_width);
            let mut loc_key_buf = Vec::new();
            stream_scan_range(
                engine,
                header,
                tid,
                read_ts,
                right_scan,
                &right,
                None,
                true,
                1,
                budget,
                prof,
                |header_row, b| {
                    let mut pos = local_index.probe_header(&header_row, &mut loc_key_buf)?;
                    while pos != END {
                        let hit = &matches[pos];
                        dimension.emit_joined(
                            &hit.row,
                            &header_row,
                            hit.dim_hit,
                            &mut joined,
                            |row_slice| {
                                charge_join_row(b, row_slice)?;
                                out_rows.push(row_slice.to_vec());
                                Ok(())
                            },
                        )?;
                        pos = hit.next;
                    }
                    Ok(true)
                },
            )
            .await?;
        }
        Ok(CellTaskOutput::Rows {
            cols: out_cols,
            rows: out_rows,
            profile: prof.snapshot(),
        })
    }
}
