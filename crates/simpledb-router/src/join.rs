//! Page both partitioned inputs at one read timestamp. Keep small builds in
//! memory and switch to a partitioned hash join before a large build accumulates.
use crate::dist_txn::{DistributedRuntime, StagedMap, meta_target};
use crate::{cor_err, int_err, sto_err};
use bytes::Bytes;
use simpledb_catalog::GlobalTableMeta;
use simpledb_common::{
    Collation, ColumnMeta, Datum, DbError, DbResult, ReadPreference, Row, codec,
};
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcReq, DistRpcResp};
use simpledb_sql::dist_cell::{
    decode_row_inline,
    join::{Join, JoinScan},
};
use simpledb_sql::{ExecutionOutput, qos::approx_row_bytes, row_io};
use simpledb_storage::MutationKind;
use std::collections::{HashSet, VecDeque};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

const IN_MEMORY_BUILD: u64 = 8 << 20;
const MAX_BUCKET: u64 = 64 << 20;
const MAX_SPILL: u64 = 1 << 30;
const BUCKETS: usize = 16;

struct Cell {
    id: String,
    after: Option<Bytes>,
    exhausted: bool,
    changed: HashSet<Bytes>,
    puts: Vec<Bytes>,
}

struct Input<'a> {
    meta: &'a GlobalTableMeta,
    scan: JoinScan,
    cells: VecDeque<Cell>,
    ts: u64,
    pref: ReadPreference,
}

impl<'a> Input<'a> {
    fn new(
        meta: &'a GlobalTableMeta,
        scan: JoinScan,
        ts: u64,
        pref: ReadPreference,
        staged: Option<&StagedMap>,
    ) -> DbResult<Self> {
        let spec = meta
            .schema
            .partition
            .as_ref()
            .ok_or_else(|| int_err("missing partition spec"))?;
        let mut cells = VecDeque::new();
        for id in spec.distinct_cell_ids() {
            let mut changed = HashSet::new();
            let mut puts = Vec::new();
            if let Some(staged) = staged {
                for m in DistributedRuntime::collect_overlay(
                    staged,
                    &meta.db_name,
                    &meta.schema.name,
                    &id,
                ) {
                    if m.logical_key.first() != Some(&codec::MVCC_SUBTAG_ROW) {
                        continue;
                    }
                    match m.kind {
                        MutationKind::Put(v) => puts.push(v),
                        MutationKind::Delete => {}
                        MutationKind::LockOnly => continue,
                    }
                    changed.insert(m.logical_key);
                }
            }
            cells.push_back(Cell {
                id,
                after: None,
                exhausted: false,
                changed,
                puts,
            });
        }
        Ok(Self {
            meta,
            scan,
            cells,
            ts,
            pref,
        })
    }

    async fn next(&mut self, rt: &DistributedRuntime) -> DbResult<Option<Vec<Row>>> {
        let schema = &self.meta.schema;
        while let Some(cell) = self.cells.front_mut() {
            if cell.exhausted {
                if cell.puts.is_empty() {
                    self.cells.pop_front();
                    continue;
                }
                let mut rows = Vec::new();
                let mut size = 0;
                while let Some(raw) = cell.puts.pop() {
                    size += raw.len();
                    rows.push(decode_row_inline(schema, &raw)?);
                    if rows.len() == 512 || size >= 2 << 20 {
                        break;
                    }
                }
                return self.scan.apply(schema, rows).map(Some);
            }
            let after = cell.after.take();
            let (rows, next) = if cell.changed.is_empty() {
                let op =
                    DistReadOp::JoinPage(meta_target(self.meta), after.clone(), self.scan.clone());
                let DistRpcResp::RowPage(rows, next) = rt
                    .partial_read_retry(self.meta, None, &cell.id, self.ts, self.pref, op)
                    .await?
                else {
                    return Err(int_err("expected JOIN page"));
                };
                // An entire page can be filtered out. Only the cursor signals exhaustion.
                if next.is_some() && next <= after {
                    return Err(cor_err("non-advancing JOIN cursor"));
                }
                (rows, next)
            } else {
                // Staged updates/deletes shadow the snapshot *before* WHERE. Append
                // the final staged puts once, including inserted keys absent on disk.
                let (mut rows, next) = rt
                    .scan_page(self.meta, &cell.id, self.ts, self.pref, after)
                    .await?;
                rows.retain(|r| {
                    !cell.changed.contains(&codec::encode_mvcc_row_logical_key(
                        &row_io::encode_table_pk_suffix(schema, r),
                    ))
                });
                (self.scan.apply(schema, rows)?, next)
            };
            cell.exhausted = next.is_none();
            cell.after = next;
            return Ok(Some(rows));
        }
        Ok(None)
    }
}

#[derive(Default)]
struct Bucket {
    file: Option<File>,
    pages: VecDeque<usize>,
    bytes: u64,
}

impl Bucket {
    async fn append(&mut self, rows: &[Row], total: &mut u64, build: bool) -> DbResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        self.bytes += rows.iter().map(|r| approx_row_bytes(r)).sum::<u64>();
        if build && self.bytes > MAX_BUCKET {
            return Err(DbError::QueryLimitExceeded(
                "JOIN build partition exceeded memory limit".into(),
            ));
        }
        let buf = bincode::serialize(rows).map_err(cor_err)?;
        *total += buf.len() as u64;
        if *total > MAX_SPILL {
            return Err(DbError::QueryLimitExceeded(
                "JOIN temporary file limit exceeded".into(),
            ));
        }
        if self.file.is_none() {
            self.file = Some(File::from_std(tempfile::tempfile().map_err(sto_err)?));
        }
        self.file
            .as_mut()
            .unwrap()
            .write_all(&buf)
            .await
            .map_err(sto_err)?;
        self.pages.push_back(buf.len());
        Ok(())
    }

    async fn rewind(&mut self) -> DbResult<()> {
        if let Some(f) = &mut self.file {
            f.rewind().await.map_err(sto_err)?;
        }
        Ok(())
    }

    async fn next(&mut self) -> DbResult<Option<Vec<Row>>> {
        let Some(len) = self.pages.pop_front() else {
            return Ok(None);
        };
        let mut buf = vec![0; len];
        self.file
            .as_mut()
            .unwrap()
            .read_exact(&mut buf)
            .await
            .map_err(sto_err)?;
        bincode::deserialize(&buf).map(Some).map_err(cor_err)
    }
}

#[derive(Default)]
struct Spill {
    left: [Bucket; BUCKETS],
    right: [Bucket; BUCKETS],
    total: u64,
}

impl Spill {
    async fn partition(&mut self, op: &Join, rows: Vec<Row>, build: bool) -> DbResult<()> {
        op.check_deadline()?;
        let mut groups: [Vec<Row>; BUCKETS] = Default::default();
        for row in rows {
            groups[op.partition_hash(&row, build)? as usize % BUCKETS].push(row);
        }
        let buckets = if build {
            &mut self.right
        } else {
            &mut self.left
        };
        for (bucket, group) in buckets.iter_mut().zip(groups) {
            bucket.append(&group, &mut self.total, build).await?;
        }
        Ok(())
    }

    async fn run(self, op: &mut Join) -> DbResult<()> {
        for (mut left, mut right) in self.left.into_iter().zip(self.right) {
            if op.done() {
                break;
            }
            if left.pages.is_empty() {
                continue;
            }
            op.check_deadline()?;
            right.rewind().await?;
            let mut rows = Vec::new();
            while let Some(page) = right.next().await? {
                rows.extend(page);
            }
            let build = op.build(&rows)?;
            left.rewind().await?;
            while !op.done()
                && let Some(page) = left.next().await?
            {
                op.probe(&build, &page)?;
            }
        }
        Ok(())
    }
}

impl DistributedRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn paged_join(
        &self,
        slug: &str,
        left: &GlobalTableMeta,
        right: Option<&GlobalTableMeta>,
        unpart: Option<(String, String)>,
        la: &str,
        lk: &str,
        ra: &str,
        rk: &str,
        outer: bool,
        sql: &str,
        params: &[Datum],
        ts: u64,
        pref: ReadPreference,
        staged: Option<&StagedMap>,
        project_order: bool,
    ) -> DbResult<(ExecutionOutput, Vec<Collation>, usize)> {
        let scan = JoinScan::plan(&left.schema, la, lk, true, sql, params)?;
        let lc = scan.metadata(&left.schema);
        let mut probe = Input::new(left, scan, ts, pref, staged)?;
        let mut build = None;
        let (ordinary, rc, mut rows) = if let Some(m) = right {
            let scan = JoinScan::plan(&m.schema, ra, rk, !outer, sql, params)?;
            let cols = scan.metadata(&m.schema);
            build = Some(Input::new(m, scan, ts, pref, staged)?);
            (None, cols, Vec::new())
        } else if let Some((db, tbl)) = unpart {
            let base = self.directory.resolve_cell(slug).primary().url.clone();
            let req =
                DistRpcReq::PartialRead(slug.into(), db, 0, 0, DistReadOp::ScanUnpartTable(tbl));
            match self.rpc_url(&base, &req).await? {
                DistRpcResp::UnpartTable(sch, c, r) => (Some(sch), c, r),
                DistRpcResp::Rows(c, r) => (None, c, r),
                _ => return Err(int_err("expected UnpartTable from ScanUnpartTable")),
            }
        } else {
            return Err(int_err("missing JOIN build side"));
        };
        let col_idx = |cs: &[ColumnMeta], name: &str| {
            cs.iter()
                .position(|c| c.name.eq_ignore_ascii_case(name))
                .ok_or_else(|| DbError::ColumnNotFound(name.into()))
        };
        let mut op = Join::new(
            &left.schema,
            right.map(|r| &r.schema).or(ordinary.as_ref()),
            la,
            &lc,
            col_idx(&lc, lk)?,
            ra,
            &rc,
            col_idx(&rc, rk)?,
            outer,
            sql,
            params,
            ts,
            project_order,
        )?;
        let hidden_order = op.hidden_order_cols();
        if op.done() {
            let (out, colls) = op.finish()?;
            return Ok((out, colls, hidden_order));
        }
        let mut spill = None;
        if let Some(mut build) = build {
            let mut size = 0;
            while let Some(page) = build.next(self).await? {
                op.check_deadline()?;
                size += page.iter().map(|r| approx_row_bytes(r)).sum::<u64>();
                if size > IN_MEMORY_BUILD && spill.is_none() {
                    let mut files = Box::<Spill>::default();
                    files
                        .partition(&op, std::mem::take(&mut rows), true)
                        .await?;
                    spill = Some(files);
                }
                if let Some(files) = &mut spill {
                    files.partition(&op, page, true).await?;
                } else {
                    rows.extend(page);
                }
            }
        }
        if let Some(mut files) = spill {
            while let Some(page) = probe.next(self).await? {
                files.partition(&op, page, false).await?;
            }
            files.run(&mut op).await?;
        } else if !rows.is_empty() || outer {
            let index = op.build(&rows)?;
            while !op.done()
                && let Some(page) = probe.next(self).await?
            {
                op.check_deadline()?;
                op.probe(&index, &page)?;
            }
        }
        let (out, colls) = op.finish()?;
        Ok((out, colls, hidden_order))
    }
}
