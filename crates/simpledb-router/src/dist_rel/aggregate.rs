use super::{
    Batch,
    spool::{Budget, Run},
};
use simpledb_common::{Datum, DbResult, Row};
use simpledb_sql::{
    dist_cell::CellBudget,
    qos::approx_row_bytes,
    rel_plan::{
        RelTable,
        batch::{GroupStage, page_local},
        eval_rel_select,
    },
};
use std::collections::HashMap;

pub(super) fn project(input: Batch, sql: String, scalars: HashMap<String, Datum>, b: &Budget) -> DbResult<Batch> {
    let Some(mut group) = GroupStage::compile(&input.cols, &sql, &scalars)? else {
        if !page_local(&sql)? {
            let tbl = eval_rel_select(input.collect(b)?, &sql, &scalars, &b.qos)?;
            return Batch::from_table(tbl, b);
        }
        let mut result = Batch::empty(vec![], b)?;
        let mut page = vec![];
        let mut bytes = 0;
        let mut flush = |rows: Vec<Row>| -> DbResult<()> {
            let tbl = eval_rel_select(
                RelTable {
                    cols: input.cols.clone(),
                    rows,
                },
                &sql,
                &scalars,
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
    let n = if group.grouped() {
        (input.run.bytes + input.run.count as u64 * 128)
            .div_ceil(10 << 20)
            .clamp(1, 128) as usize
    } else {
        1
    };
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
    for part in parts {
        let mut budget = CellBudget::from_qos(&b.qos);
        part.visit(|row| {
            if n != 1 || group.accept(&row)? {
                group.feed(&row, &mut budget)?;
            }
            Ok(())
        })?;
        let mut rows = group.flush(&mut budget)?;
        if group.needs_final_sort() {
            if let Some(k) = prefix {
                group.keep_prefix(&mut rows, k);
            }
            let bytes = rows.iter().map(|r| approx_row_bytes(r)).sum();
            budget.release_partition();
            mem.grow(bytes)?;
            sorted.extend(rows);
            if let Some(k) = prefix {
                group.keep_prefix(&mut sorted, k);
                mem.shrink_to(sorted.iter().map(|r| approx_row_bytes(r)).sum());
            }
        } else {
            for row in rows {
                result.run.push_owned(row)?;
            }
            budget.release_partition();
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
