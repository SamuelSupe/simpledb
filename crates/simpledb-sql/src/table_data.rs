use crate::executor::ExecCtx;
use bytes::Bytes;
use simpledb_common::{DbError, DbResult, Lsn, TableId, codec};
use simpledb_txn::Transaction;
type Page = Vec<(Bytes, Bytes)>;
struct Scan(Bytes, Bytes, Lsn);
#[derive(Default)]
pub(crate) struct TableUsage {
    pub rows: i64,
    pub data: i64,
    pub indexes: i64,
}
fn scan(c: &ExecCtx<'_>, id: TableId, lsn: Lsn) -> Scan {
    let p = codec::encode_table_all_data_prefix(c.tenant.tenant_id, id);
    Scan(p.clone(), codec::prefix_end(&p).unwrap(), lsn)
}
async fn next(c: &ExecCtx<'_>, t: Option<&Transaction>, s: &mut Scan) -> DbResult<Option<Page>> {
    if s.0 == s.1 {
        return Ok(None);
    }
    let (_, m) = (c.check_timeout()?, c.tenant.quota.max_query_memory_bytes);
    let (sc, cap) = (c.scoped, m.clamp(64 << 10, 1 << 20) as usize);
    let p = match t {
        Some(tx) => tx.scan_at_budgeted(sc, &s.0, &s.1, s.2, 512, cap).await?,
        None => sc.scan_budgeted(&s.0, &s.1, s.2, 512, cap).await?,
    };
    s.0 = match p.entries.last() {
        Some((k, _)) if p.has_more => [&k[..], &[0u8]].concat().into(),
        _ => s.1.clone(),
    };
    Ok((!p.entries.is_empty()).then_some(p.entries))
}
pub(crate) async fn clear(ctx: &ExecCtx<'_>, tx: &mut Transaction, id: TableId) -> DbResult<()> {
    let mut s = scan(ctx, id, ctx.engine.visible_lsn());
    while let Some(page) = next(ctx, Some(tx), &mut s).await? {
        for (k, _) in page {
            tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, k).await?;
        }
    }
    Ok(())
}
pub(crate) async fn usage(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    id: TableId,
) -> DbResult<Option<TableUsage>> {
    let (mut s, mut u) = (scan(ctx, id, ctx.snapshot_lsn), TableUsage::default());
    let (pos, max) = (s.0.len(), ctx.tenant.quota.max_scan_rows);
    while let Some(page) = next(ctx, tx, &mut s).await? {
        for (k, v) in page {
            let n = (k.len() + v.len()) as i64;
            match k.get(pos).copied() {
                Some(codec::DATA_TAG_ROW) if u.rows as u64 >= max => return Ok(None),
                Some(codec::DATA_TAG_ROW) => (u.rows, u.data) = (u.rows + 1, u.data + n),
                Some(
                    codec::DATA_TAG_BLOB | codec::DATA_TAG_MVCC_WRITE | codec::DATA_TAG_MVCC_DATA,
                ) => u.data += n,
                Some(codec::DATA_TAG_INDEX | codec::DATA_TAG_INVERTED) => u.indexes += n,
                Some(codec::DATA_TAG_MVCC_LOCK) => {}
                _ => return Err(DbError::Corruption("unknown table data key".into())),
            }
        }
    }
    Ok(Some(u))
}
