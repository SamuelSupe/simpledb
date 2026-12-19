//! Project and filter one page on a D replica after the caller has obtained
//! the native read barrier. The continuation is a physical row key, never a
//! commit timestamp. Validate its tenant/table and make it exclusive.
use super::*;
use simpledb_storage::{ScanOpts, VisitAction};

const MAX_SCANNED: usize = 131_072;
const PROJECTED_BYTES: u64 = 512 << 10;

struct Charge(CellBudget);
impl Drop for Charge {
    fn drop(&mut self) {
        self.0.release_mem(self.0.mem);
    }
}

fn physical_bound(tid: TenantId, table: TableId, end: &Bytes, logical: &[u8]) -> DbResult<Bytes> {
    if logical == [MVCC_SUBTAG_ROW + 1] {
        return Ok(end.clone());
    }
    let pk = logical
        .strip_prefix(&[MVCC_SUBTAG_ROW])
        .ok_or(DbError::WriterFenced)?;
    Ok(encode_row_key_from_pk_bytes(tid, table, pk))
}

impl CompiledJoinScan {
    pub async fn direct_page(
        &self,
        engine: &dyn Engine,
        schema: &Schema,
        tid: TenantId,
        ts: u64,
        after: Option<&Bytes>,
        budget: CellBudget,
    ) -> DbResult<(Vec<Row>, Option<Bytes>)> {
        if !engine.direct_cell_rows() {
            return Err(DbError::WriterFenced);
        }
        let table = schema.table_id;
        let prefix = encode_table_row_prefix(tid, table);
        let upper = prefix_end(&prefix).ok_or(DbError::WriterFenced)?;
        let (mut start, end) = match self.pk_range() {
            Some((lo, hi)) => (
                physical_bound(tid, table, &upper, lo)?,
                physical_bound(tid, table, &upper, hi)?,
            ),
            None => (prefix.clone(), upper),
        };
        if let Some(last) = after {
            if !last.starts_with(&prefix) || last < &start || last >= &end {
                return Err(DbError::WriterFenced);
            }
            let mut next = last.to_vec();
            next.push(0);
            start = next.into();
        }
        let mut charge = Charge(budget);
        charge.0.check_deadline()?;
        if start >= end {
            return Ok((Vec::new(), None));
        }
        let opts = ScanOpts {
            bypass_cache: engine.approx_range_entries(&start, &end) >= 32_768,
            ..Default::default()
        };
        let mut rows = Vec::with_capacity(256);
        let mut scanned = 0usize;
        let mut next = None;
        engine
            .visit_raw_puts_seek_opts(&start, &end, ts, &opts, &mut |key, raw, _| {
                scanned += 1;
                charge.0.tick(scanned)?;
                if self.eval_raw(raw)? {
                    let mut row = decode_row_inline_pruned(schema, raw, self.needed_mask())?;
                    if self.project(&mut row)? {
                        charge.0.charge_row(&row)?;
                        rows.push(row);
                    }
                }
                // A fully rejected page must still advance its cursor.
                if scanned >= MAX_SCANNED || charge.0.mem >= PROJECTED_BYTES {
                    next = Some(Bytes::copy_from_slice(key));
                    Ok(VisitAction::Stop)
                } else {
                    Ok(VisitAction::Continue)
                }
            })
            .await?;
        Ok((rows, next))
    }
}
