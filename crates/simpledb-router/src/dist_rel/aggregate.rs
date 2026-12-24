use super::{
    Batch,
    spool::{Budget, Run},
};
use simpledb_common::{Collation, Datum, DbResult, Row};
use simpledb_sql::{
    dist_cell::CellBudget,
    qos::approx_row_bytes,
    rel_plan::{
        RelTable,
        batch::{GroupStage, page_local},
        eval_rel_select_with_colls,
    },
};
use std::collections::HashMap;

pub(super) fn project(
    input: Batch,
    sql: String,
    scalars: HashMap<String, Datum>,
    scalar_colls: HashMap<String, Collation>,
    b: &Budget,
) -> DbResult<Batch> {
    let Some(mut group) = GroupStage::compile_with_colls(&input.cols, &sql, &scalars, &scalar_colls)? else {
        if !page_local(&sql)? {
            let tbl = eval_rel_select_with_colls(input.collect(b)?, &sql, &scalars, &scalar_colls, &b.qos)?;
            return Batch::from_table(tbl, b);
        }
        let mut result = Batch::empty(vec![], b)?;
        let mut page = vec![];
        let mut bytes = 0;
        let mut flush = |rows: Vec<Row>| -> DbResult<()> {
            let tbl = eval_rel_select_with_colls(
                RelTable {
                    cols: input.cols.clone(),
                    rows,
                },
                &sql,
                &scalars,
                &scalar_colls,
                &b.qos,
            )?;
            result.cols = tbl.cols;
            for r in tbl.rows {
                let rb = approx_row_bytes(&r);
                result.run.push_owned(r)?;
                b.qos.release_mem(rb);
            }
            Ok(())
        };
        input.run.visit(|row| {
            bytes += approx_row_bytes(&row);
            page.push(row);
            if bytes >= 256 * 1024 {
                flush(std::mem::take(&mut page))?;
                bytes = 0;
            }
            Ok(())
        })?;
        flush(page)?;
        return Ok(result);
    };

    // All contributions to a SQL group land in the same bucket. No partial
    // HAVING, DISTINCT, AVG, or ORDER BY/LIMIT is evaluated across bucket boundaries.
    let mut result = Batch::empty(group.cols().to_vec(), b)?;
    let part_target = if input.run.is_in_memory() && b.qos.max_query_memory_bytes() >= 96 << 20 {
        24 << 20
    } else {
        10 << 20
    };
    let n = if group.grouped() {
        (input.run.bytes + input.run.count as u64 * 128)
            .div_ceil(part_target)
            .clamp(1, 128) as usize
    } else {
        1
    };
    let total_rows = input.run.count;
    let parts = if n == 1 {
        vec![input.run]
    } else {
        let mut parts = Run::buckets(b, n)?;
        input.run.visit(|row| {
            if group.accept(&row)? {
                parts[group.partition(&row)? as usize % n].push_owned(row)?;
            }
            Ok(())
        })?;
        parts
    };
    let mut sorted = vec![];
    let mut mem = b.reserve(0)?;
    let prefix = group.ordered_prefix();
    let needs_sort = group.needs_final_sort();
    let mut emit_rows = |g: &GroupStage, mut rows: Vec<Row>| -> DbResult<()> {
        if needs_sort {
            if let Some(k) = prefix { g.keep_prefix(&mut rows, k); }
            let bytes = rows.iter().map(|r| approx_row_bytes(r)).sum();
            mem.grow(bytes)?;
            sorted.extend(rows);
            if let Some(k) = prefix {
                g.keep_prefix(&mut sorted, k);
                mem.shrink_to(sorted.iter().map(|r| approx_row_bytes(r)).sum());
            }
        } else {
            for row in rows { result.run.push_owned(row)?; }
        }
        Ok(())
    };
    // Wave 5B.2: Aggregate independent hash partitions in parallel across up to 4 scoped threads.
    if n >= 2 && total_rows >= 4096 {
        let queue = parking_lot::Mutex::new(parts.into_iter().collect::<std::collections::VecDeque<_>>());
        let threads = n.min(
            std::thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(2)
                .clamp(2, 4),
        );
        let input_cols_ref = &input.cols;
        let sql_ref = &sql;
        let scalars_ref = &scalars;
        let scalar_colls_ref = &scalar_colls;
        let part_outputs: Vec<DbResult<(Vec<Row>, super::spool::Reservation)>> = std::thread::scope(|s| {
            let mut handles = Vec::with_capacity(threads);
            for _ in 0..threads {
                let queue_ref = &queue;
                handles.push(s.spawn(move || -> DbResult<(Vec<Row>, super::spool::Reservation)> {
                    let mut local_group = GroupStage::compile_with_colls(input_cols_ref, sql_ref, scalars_ref, scalar_colls_ref)?
                        .ok_or_else(|| crate::int_err("parallel GroupStage recompile failed"))?;
                    let mut local_rows = Vec::new();
                    let mut local_mem = b.reserve(0)?;
                    while let Some(part) = queue_ref.lock().pop_front() {
                        let mut budget = CellBudget::from_qos(&b.qos);
                        part.visit(|row| {
                            local_group.feed(&row, &mut budget)?;
                            Ok(())
                        })?;
                        let mut rows = local_group.flush(&mut budget)?;
                        if needs_sort {
                            if let Some(k) = prefix {
                                local_group.keep_prefix(&mut rows, k);
                            }
                            let kept_bytes: u64 = rows.iter().map(|r| approx_row_bytes(r)).sum();
                            local_mem.grow(kept_bytes)?;
                            local_rows.extend(rows);
                            if let Some(k) = prefix {
                                local_group.keep_prefix(&mut local_rows, k);
                                local_mem.shrink_to(local_rows.iter().map(|r| approx_row_bytes(r)).sum());
                            }
                        } else {
                            let kept_bytes: u64 = rows.iter().map(|r| approx_row_bytes(r)).sum();
                            local_mem.grow(kept_bytes)?;
                            local_rows.extend(rows);
                        }
                        budget.release_partition();
                    }
                    Ok((local_rows, local_mem))
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().map_err(|_| crate::int_err("parallel hash agg thread panicked"))?)
                .collect()
        });
        for rows_res in part_outputs {
            let (rows, local_mem) = rows_res?;
            drop(local_mem);
            emit_rows(&group, rows)?;
        }
    } else {
        for part in parts {
            let mut budget = CellBudget::from_qos(&b.qos);
            part.visit(|row| {
                if n != 1 || group.accept(&row)? {
                    group.feed(&row, &mut budget)?;
                }
                Ok(())
            })?;
            let rows = group.flush(&mut budget)?;
            budget.release_partition();
            emit_rows(&group, rows)?;
        }
    }
    if group.needs_final_sort() {
        group.finish(&mut sorted, &b.qos)?;
        mem.shrink_to(sorted.iter().map(|r| approx_row_bytes(r)).sum());
        for row in sorted {
            mem.shrink_to(mem.held().saturating_sub(approx_row_bytes(&row)));
            result.run.push_owned(row)?;
        }
    }
    Ok(result)
}
