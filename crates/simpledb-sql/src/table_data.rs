//! Bounded scans of all physical key families belonging to a table.
use crate::executor::ExecCtx;
use bytes::{Bytes, BytesMut};
use simpledb_common::codec::{
    DATA_TAG_BLOB, DATA_TAG_INDEX, DATA_TAG_INVERTED, DATA_TAG_ROW, encode_table_all_data_prefix,
    prefix_end,
};
use simpledb_common::{DbError, DbResult, Lsn, TableId};
use simpledb_txn::Transaction;

struct TableScan {
    cursor: Bytes,
    end: Bytes,
    tag_pos: usize,
    lsn: Lsn,
}
impl TableScan {
    fn new(ctx: &ExecCtx<'_>, id: TableId, lsn: Lsn) -> Self {
        let cursor = encode_table_all_data_prefix(ctx.tenant.tenant_id, id);
        Self {
            end: prefix_end(&cursor).unwrap(),
            tag_pos: cursor.len(),
            cursor,
            lsn,
        }
    }

    async fn next(
        &mut self,
        ctx: &ExecCtx<'_>,
        tx: Option<&Transaction>,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        if self.cursor == self.end {
            return Ok(Vec::new());
        }
        ctx.check_timeout()?;
        let max_bytes = ctx
            .tenant
            .quota
            .max_query_memory_bytes
            .clamp(64 << 10, 1 << 20) as usize;
        let page = match tx {
            Some(tx) => {
                tx.scan_at_budgeted(
                    ctx.scoped,
                    &self.cursor,
                    &self.end,
                    self.lsn,
                    512,
                    max_bytes,
                )
                .await?
            }
            None => {
                ctx.scoped
                    .scan_budgeted(&self.cursor, &self.end, self.lsn, 512, max_bytes)
                    .await?
            }
        };
        self.cursor = match page.entries.last() {
            Some((k, _)) if page.has_more => {
                let mut next = BytesMut::with_capacity(k.len() + 1);
                next.extend_from_slice(k);
                next.extend_from_slice(&[0]);
                next.freeze()
            }
            _ => self.end.clone(),
        };
        Ok(page.entries)
    }
}

pub(crate) async fn clear(ctx: &ExecCtx<'_>, tx: &mut Transaction, id: TableId) -> DbResult<()> {
    let mut scan = TableScan::new(ctx, id, ctx.engine.visible_lsn());
    loop {
        let page = scan.next(ctx, Some(tx)).await?;
        if page.is_empty() {
            return Ok(());
        }
        for (key, _) in page {
            tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, key).await?;
        }
    }
}

#[derive(Default)]
pub(crate) struct TableUsage {
    pub rows: i64,
    pub data: i64,
    pub indexes: i64,
}

pub(crate) async fn usage(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    id: TableId,
) -> DbResult<Option<TableUsage>> {
    let mut scan = TableScan::new(ctx, id, ctx.snapshot_lsn);
    let mut usage = TableUsage::default();
    loop {
        let page = scan.next(ctx, tx).await?;
        if page.is_empty() {
            return Ok(Some(usage));
        }
        for (k, v) in page {
            let len = (k.len() + v.len()) as i64;
            match k.get(scan.tag_pos).copied() {
                Some(DATA_TAG_ROW) => {
                    usage.rows += 1;
                    if usage.rows as u64 > ctx.tenant.quota.max_scan_rows {
                        return Ok(None);
                    }
                    usage.data += len;
                }
                Some(DATA_TAG_BLOB) => usage.data += len,
                Some(DATA_TAG_INDEX | DATA_TAG_INVERTED) => usage.indexes += len,
                _ => return Err(DbError::Corruption("unknown table data key".into())),
            }
        }
    }
}
