//! An exact two-key dimension lookup, a local inner join and an aggregate.
//! Both scans use the original snapshot. No intermediate row escapes this
//! task, so a late quota refusal can discard the entire attempt.
use super::paged_join_refusal as refuse;
use super::*;

fn column(cols: &[RelCol], sql: &str) -> DbResult<usize> {
    let scope = RelTable {
        cols: cols.to_vec(),
        rows: Vec::new(),
    }
    .build_scope();
    let i = ex::try_resolve_col(parse_single_expr(sql)?.as_ref(), &scope).ok_or_else(refuse)?;
    if !matches!(
        cols[i].data_type,
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
    ) {
        return Err(refuse());
    }
    Ok(i)
}

fn integer(row: &[Datum], col: usize) -> DbResult<Option<i64>> {
    match row.get(col) {
        Some(Datum::Int64(x)) => Ok(Some(*x)),
        Some(Datum::Null) => Ok(None),
        _ => Err(refuse()),
    }
}

// The two key slots are stored in the hash map itself. Keep the rest in a
// single flat vector and reconstruct key slots from the matched fact row.
// Account for hash buckets at <= 7/8 load including the power-of-two rounding.
pub fn build_bytes(rows: &[Row]) -> Option<u64> {
    if rows.len() > MAX_BROADCAST_BUILD_ROWS {
        return None;
    }
    let width = rows.first()?.len().checked_sub(2)?;
    let buckets = (rows.len() * 8).div_ceil(7).next_power_of_two().max(8);
    let mut bytes = (buckets * (std::mem::size_of::<([i64; 2], usize)>() + 1) + 16) as u64;
    for row in rows {
        if row.len() != width + 2 {
            return None;
        }
        bytes += approx_row_bytes(&row[2..]) - approx_row_bytes(&[]);
        if bytes > MAX_BROADCAST_BUILD_BYTES {
            return None;
        }
    }
    Some(bytes)
}

struct Dimension {
    index: crate::vec_batch::FastMap<[i64; 2], usize>,
    payload: Vec<Datum>,
    width: usize,
}

impl Dimension {
    fn build(rows: Vec<Row>, budget: &mut CellBudget) -> DbResult<Self> {
        let bytes = build_bytes(&rows).ok_or_else(refuse)?;
        let incoming = rows.iter().map(|row| approx_row_bytes(row)).sum::<u64>();
        if bytes + incoming > budget.remaining_bytes() {
            return Err(refuse());
        }
        budget.charge_mem(bytes + incoming)?;
        let width = rows[0].len() - 2;
        let mut index = crate::vec_batch::FastMap::with_capacity_and_hasher(rows.len(), Default::default());
        let mut payload = Vec::with_capacity(width * rows.len());
        for (n, row) in rows.into_iter().enumerate() {
            budget.tick(n)?;
            let (Some(x), Some(y)) = (integer(&row, 0)?, integer(&row, 1)?) else {
                continue;
            };
            // The planner proves uniqueness through PK joins. Refuse rather
            // than silently suppress a duplicate if that proof is unavailable.
            if index.insert([x, y], payload.len()).is_some() {
                return Err(refuse());
            }
            payload.extend(row.into_iter().skip(2));
        }
        budget.release_mem(incoming);
        Ok(Self {
            index,
            payload,
            width,
        })
    }
}

struct Match {
    row: Row,
    payload: usize,
    next: usize,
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
    let [
        CellStage::BroadcastHashJoin {
            kind: CellJoinKind::Inner,
            local_is_left: true,
            build_cols,
            build_rows,
            equi_pairs_sql: lookup,
            inequalities_sql: inequalities,
            residual_on_sql: None,
            membership: false,
            ..
        },
        CellStage::ColocatedJoin {
            kind: CellJoinKind::Inner,
            right_scan,
            equi_pairs_sql: local,
            inequalities_sql: other,
            residual_on_sql: None,
            membership: false,
        },
        CellStage::FusedPartialAgg(agg),
    ] = stages
    else {
        return Err(refuse().into());
    };
    let ([(ax, bx), (ay, by)], [(fk, pk)]) = (lookup.as_slice(), local.as_slice()) else {
        return Err(refuse().into());
    };
    if !inequalities.is_empty()
        || !other.is_empty()
        || build_rows.first().map(Vec::len) != Some(build_cols.len())
        || column(build_cols, bx)? != 0
        || column(build_cols, by)? != 1
    {
        return Err(refuse().into());
    }
    let x = column(&compiled.out_cols, ax)?;
    let y = column(&compiled.out_cols, ay)?;
    let fk = column(&compiled.out_cols, fk)?;
    let right = CompiledCellScan::compile(header, right_scan)?;
    let pk = column(&right.out_cols, pk)?;
    let dimension = Dimension::build(std::mem::take(build_rows), budget)?;
    let group = CompiledFusedAgg::compile(agg)?;
    let mut sink = FusedAggSink::new(&group);
    let mut matches = Vec::<Match>::new();
    let mut heads = crate::vec_batch::FastMap::<i64, usize>::default();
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
            let (Some(u), Some(v), Some(k)) =
                (integer(&row, x)?, integer(&row, y)?, integer(&row, fk)?)
            else {
                return Ok(true);
            };
            let Some(&payload) = dimension.index.get(&[u, v]) else {
                return Ok(true);
            };
            // Reserve the chain link, index and spare vector capacity separately
            // from the decoded row. Only a query-local refusal permits fallback.
            if b.remaining_bytes() < approx_row_bytes(&row) + 96 {
                return Err(refuse());
            }
            charge_join_row(b, &row)?;
            b.charge_mem(96)?;
            // The scan may return a projection in a full-schema allocation.
            row.shrink_to_fit();
            let next = heads.insert(k, matches.len()).unwrap_or(END);
            matches.push(Match { row, payload, next });
            Ok(true)
        },
    )
    .await?;

    if !matches.is_empty() {
        let mut joined = Vec::with_capacity(agg.input_cols.len());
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
            |header, b| {
                let Some(id) = integer(&header, pk)? else {
                    return Ok(true);
                };
                let mut pos = heads.get(&id).copied().unwrap_or(END);
                while pos != END {
                    let hit = &matches[pos];
                    joined.clear();
                    joined.extend_from_slice(&hit.row);
                    joined.extend_from_slice(&header);
                    joined.push(hit.row[x].clone());
                    joined.push(hit.row[y].clone());
                    joined.extend_from_slice(
                        &dimension.payload[hit.payload..hit.payload + dimension.width],
                    );
                    sink.feed(&joined, b)?;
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
}
