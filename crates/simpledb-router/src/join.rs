//! Page both partitioned inputs at one read timestamp. Keep small builds in memory and spill when large.
use crate::dist_txn::{DistributedRuntime, StagedMap, meta_target};
use crate::{cor_err, int_err, sto_err};
use bytes::Bytes;
use futures::stream::{self, StreamExt};
use simpledb_catalog::{GlobalTableMeta, PartitionStrategy};
use simpledb_common::{Collation, ColumnMeta, Datum, DbError, DbResult, ReadPreference, Row, codec};
use simpledb_proto::ScanStreamReq;
use simpledb_server::internal_dist::bincode_decode_rpc;
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcReq, DistRpcResp};
use simpledb_sql::dist_cell::{decode_row_inline, join::{Join, JoinScan}};
use simpledb_sql::dist_plan::{SortLimit, prune_placements_for_filters};
use simpledb_sql::{ExecutionOutput, qos::approx_row_bytes, row_io};
use simpledb_storage::MutationKind;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::{fs::File, io::AsyncWriteExt, sync::mpsc};
const IN_MEMORY_BUILD: u64 = 8 << 20;
const MAX_BUCKET: u64 = 64 << 20;
const MAX_SPILL: u64 = 1 << 30;
const BUCKETS: usize = 16;
const MAX_JOIN_SCAN_CONCURRENCY: usize = 8;
const SCAN_STREAM_CHUNK_BYTES: u32 = 512 * 1024;

struct Cell { id: String, changed: HashSet<Bytes>, puts: Vec<Bytes> }
struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop { fn drop(&mut self) { self.0.abort(); } }
mod exchange;
use exchange::{Page, Producer};
pub(crate) struct Input { rx: mpsc::Receiver<DbResult<Page>>, _driver: AbortOnDrop }

impl Input {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_qos(
        rt: &Arc<DistributedRuntime>, meta: &GlobalTableMeta, scan: JoinScan, ts: u64,
        pref: ReadPreference, staged: Option<&StagedMap>, sequential: bool, qos: &simpledb_sql::QueryQos,
    ) -> DbResult<(Self, bool)> {
        let pruned = prune_placements_for_filters(&meta.schema, scan.alias(), scan.filters())?;
        let mut seen_cids = HashSet::new();
        let mut cells: Vec<Cell> = Vec::new();
        let mut has_staged_puts = false;
        let mut non_interleaved = true;
        for pl in pruned {
            if cells.last().is_some_and(|c| c.id == pl.cell_id) { continue; }
            if !seen_cids.insert(pl.cell_id.clone()) {
                non_interleaved = false;
                continue;
            }
            let id = pl.cell_id;
            let (mut changed, mut puts) = (HashSet::new(), Vec::new()); if let Some(staged) = staged {
                for m in DistributedRuntime::collect_overlay(staged, &meta.db_name, &meta.schema.name, &id) {
                    if m.logical_key.first() != Some(&codec::MVCC_SUBTAG_ROW) { continue; }
                    match m.kind { MutationKind::Put(v) => { has_staged_puts = true; puts.push(v); } MutationKind::Delete => {} MutationKind::LockOnly => continue }
                    changed.insert(m.logical_key);
                }
            }
            cells.push(Cell { id, changed, puts });
        }
        let can_early_stop = !has_staged_puts && non_interleaved;
        let (tx, rx) = Producer::channel(qos); let (rt, meta, scan) = (rt.clone(), Arc::new(meta.clone()), Arc::new(scan));
        let driver = tokio::spawn(async move {
            if sequential && can_early_stop {
                for cell in cells {
                    if tx.is_closed() { break; }
                    if let Err(e) = stream_cell_input(&rt, &meta, &scan, ts, pref, cell, &tx).await {
                        let _ = tx.errors.send(Err(e)).await;
                        break;
                    }
                }
            } else {
                let conc = cells.len().clamp(1, MAX_JOIN_SCAN_CONCURRENCY); let mut futs = stream::iter(cells.into_iter().map(|cell| {
                    let (rt, meta, scan, tx) = (rt.clone(), meta.clone(), scan.clone(), tx.clone());
                    async move { if let Err(e) = stream_cell_input(&rt, &meta, &scan, ts, pref, cell, &tx).await { let _ = tx.errors.send(Err(e)).await; } }
                })).buffer_unordered(conc); while futs.next().await.is_some() { if tx.is_closed() { break; } }
            }
        }); Ok((Self { rx, _driver: AbortOnDrop(driver) }, can_early_stop))
    }
    pub(crate) async fn next(&mut self) -> DbResult<Option<Vec<Row>>> {
        match self.rx.recv().await { Some(Ok(r)) => Ok(Some(r.rows)), Some(Err(e)) => Err(e), None => Ok(None) }
    }
}

async fn stream_cell_input(
    rt: &Arc<DistributedRuntime>, meta: &GlobalTableMeta, scan: &JoinScan, ts: u64, pref: ReadPreference,
    mut cell: Cell, tx: &Producer,
) -> DbResult<()> {
    const MAX_RETRIES_PER_LOCK: usize = 16;
    const MAX_LOCK_RESOLUTIONS: usize = 1024;
    const READ_LOCK_BUDGET: Duration = Duration::from_secs(15);
    let schema = &meta.schema;
    let compiled_scan = scan.compile(schema)?;
    let apply_overlay = |mut rows: Vec<Row>, changed: &HashSet<Bytes>| -> DbResult<Vec<Row>> {
        rows.retain(|r| !changed.contains(&codec::encode_mvcc_row_logical_key(&row_io::encode_table_pk_suffix(schema, r))));
        compiled_scan.apply(rows)
    }; let target_bincode = Bytes::from(bincode::serialize(&meta_target(meta)).map_err(int_err)?);
    let join_scan_bincode = if cell.changed.is_empty() { Bytes::from(bincode::serialize(scan).map_err(int_err)?) } else { Bytes::new() };
    let (mut after, mut force_p, mut busy, mut attempts, mut res_start, mut resolutions, mut use_grpc) =
        (None::<Bytes>, pref == ReadPreference::Primary, 0u64, BTreeMap::<u64, usize>::new(), None::<Instant>, 0usize, true);
    // Use the existing bounded JoinPage transport only when the selected target
    // is proven local. Each page is re-admitted and fenced by read_target.
    if cell.changed.is_empty() && simpledb_sql::qos::batch_pipeline_enabled()
        && rt.directory.fused.get().is_some_and(|l| l.read.load(Ordering::Acquire))
        && let Ok((target, replica)) = rt.pick_read_target(&cell.id, ts, pref, force_p)
        && matches!(rt.cell_pool(&cell.id)?.local_route(&target, replica), Ok(Some(_)))
    {
        use_grpc = false;
    }
    loop {
        tx.qos.check_deadline()?;
        if tx.is_closed() { return Ok(()); }
        if use_grpc {
            let (target, rep) = rt.pick_read_target(&cell.id, ts, pref, force_p)?; let req = ScanStreamReq {
                tenant_slug: meta.tenant_slug.clone(), db_name: meta.db_name.clone(), read_ts: ts,
                wait_ms: if rep { 10 } else { 0 }, target_bincode: target_bincode.clone(),
                join_scan_bincode: join_scan_bincode.clone(), after_key: after.clone().unwrap_or_default(), chunk_bytes: SCAN_STREAM_CHUNK_BYTES,
            }; let _timer = rt.directory.dispatch.start("scan", "grpc", &target.url);
            match rt.grpc.open_scan_stream(&target.url, rt.internal_token.as_deref(), req, Duration::from_secs(30)).await {
                Ok(Some(mut stream)) => {
                    let (mut stream_err, mut finished) = (None::<DbError>, false); while let Some(item) = stream.next().await {
                        let frame = match item { Ok(f) => f, Err(st) => { stream_err = Some(crate::busy_err(format!("scan_stream: {st}"))); break; } };
                        if !frame.error_bincode.is_empty() {
                            stream_err = Some(bincode_decode_rpc(&frame.error_bincode).map_err(|e| cor_err(format!("scan_stream err dec: {e}")))?);
                            break;
                        }
                        if !frame.rows_bincode.is_empty() {
                            tx.qos.profile().exchange.scan_payload_bytes.fetch_add(frame.rows_bincode.len() as u64, Ordering::Relaxed);
                            let mut rows: Vec<Row> = bincode_decode_rpc(&frame.rows_bincode).map_err(|e| cor_err(format!("scan_stream rows dec: {e}")))?;
                            if !cell.changed.is_empty() { rows = apply_overlay(rows, &cell.changed)?; }
                            if !rows.is_empty() && !tx.push(rows).await? { return Ok(()); }
                        }
                        if !frame.done && !frame.last_key.is_empty() {
                            if after.as_ref().is_some_and(|prev| frame.last_key <= *prev) { return Err(cor_err("non-advancing ScanStream cursor")); }
                            after = Some(frame.last_key);
                        }
                        if frame.done { finished = true; break; }
                    }
                    if finished { break; }
                    let err = stream_err.unwrap_or_else(|| crate::busy_err("ScanStream closed unexpectedly")); match err {
                        e @ (DbError::ServerBusy(_) | DbError::TransactionAborted(_) | DbError::ReplicaStale { .. } | DbError::WriteConflict(_) | DbError::StalePartitionEpoch { .. } | DbError::TableNotFound(_))
                            if rep && pref != ReadPreference::Replica =>
                        { if matches!(e, DbError::ServerBusy(_)) { target.healthy.store(false, Ordering::Release); } force_p = true; continue; }
                        DbError::KeyLocked { primary_key_hex, primary_partition, start_ts, ttl_ms } => {
                            let since = res_start.get_or_insert_with(Instant::now); let n = attempts.entry(start_ts).or_default();
                            if *n >= MAX_RETRIES_PER_LOCK || resolutions >= MAX_LOCK_RESOLUTIONS || since.elapsed() >= READ_LOCK_BUDGET { return Err(DbError::LockWaitTimeout); }
                            (*n, resolutions) = (*n + 1, resolutions + 1);
                            match rt.resolve_encountered_lock_ttl(meta, &primary_key_hex, primary_partition, start_ts, ts, ttl_ms, Some(&cell.id)).await {
                                Ok(()) | Err(DbError::TransactionAborted(_) | DbError::WriteConflict(_)) => {}
                                Err(DbError::ServerBusy(_)) if busy < 2 => { busy += 1; tokio::time::sleep(Duration::from_millis(50 * busy)).await; }
                                Err(e) => return Err(e),
                            }
                            continue;
                        }
                        e => { if rep && matches!(e, DbError::ServerBusy(_)) { target.healthy.store(false, Ordering::Release); } return Err(e); }
                    }
                }
                Ok(None) => use_grpc = false,
                Err(_) if rep && pref != ReadPreference::Replica => { target.healthy.store(false, Ordering::Release); force_p = true; continue; }
                Err(e) => return Err(e),
            }
        }
        let cur = after.take(); let (rows, next) = if cell.changed.is_empty() {
            let DistRpcResp::RowPage(rows, next) = rt.partial_read_retry(meta, None, &cell.id, ts, pref, DistReadOp::JoinPage(meta_target(meta), cur.clone(), scan.clone())).await?
                else { return Err(int_err("expected JOIN page")); };
            if next.is_some() && next <= cur { return Err(cor_err("non-advancing JOIN cursor")); }
            (rows, next)
        } else { let (rows, next) = rt.scan_page(meta, &cell.id, ts, pref, cur).await?; (apply_overlay(rows, &cell.changed)?, next) };
        if !rows.is_empty() && !tx.push(rows).await? { return Ok(()); }
        if next.is_none() { break; }
        after = next;
    }
    while !cell.puts.is_empty() {
        let (mut rows, mut size) = (Vec::new(), 0usize); while let Some(raw) = cell.puts.pop() {
            size += raw.len(); rows.push(decode_row_inline(schema, &raw)?); if rows.len() == 512 || size >= 2 << 20 { break; }
        }
        let filtered = compiled_scan.apply(rows)?; if !filtered.is_empty() && !tx.push(filtered).await? { return Ok(()); }
    }
    Ok(())
}
#[derive(Default)]
struct Bucket { file: Option<File>, pages: VecDeque<usize>, bytes: u64 }
impl Bucket {
    async fn append(&mut self, rows: &[Row], total: &mut u64, build: bool) -> DbResult<()> {
        if rows.is_empty() { return Ok(()); }
        self.bytes += rows.iter().map(|r| approx_row_bytes(r)).sum::<u64>();
        if build && self.bytes > MAX_BUCKET { return Err(DbError::QueryLimitExceeded("JOIN build partition exceeded memory limit".into())); }
        let buf = bincode::serialize(rows).map_err(cor_err)?; *total += buf.len() as u64;
        if *total > MAX_SPILL { return Err(DbError::QueryLimitExceeded("JOIN temporary file limit exceeded".into())); }
        if self.file.is_none() { self.file = Some(File::from_std(tempfile::tempfile().map_err(sto_err)?)); }
        self.file.as_mut().unwrap().write_all(&buf).await.map_err(sto_err)?; self.pages.push_back(buf.len()); Ok(())
    }
    async fn into_std(self) -> Option<(std::fs::File, VecDeque<usize>)> {
        let f = self.file?;
        Some((f.into_std().await, self.pages))
    }
}
fn read_std_page(file: &mut std::fs::File, pages: &mut VecDeque<usize>) -> DbResult<Option<Vec<Row>>> {
    use std::io::Read;
    let Some(len) = pages.pop_front() else { return Ok(None); };
    let mut buf = vec![0; len];
    file.read_exact(&mut buf).map_err(sto_err)?;
    bincode::deserialize(&buf).map(Some).map_err(cor_err)
}
#[derive(Default)]
struct Spill { left: [Bucket; BUCKETS], right: [Bucket; BUCKETS], total: u64 }
impl Spill {
    async fn partition(&mut self, op: &Join, rows: Vec<Row>, build: bool) -> DbResult<()> {
        op.check_deadline()?; let mut groups: [Vec<Row>; BUCKETS] = Default::default();
        for row in rows { groups[op.partition_hash(&row, build)? as usize % BUCKETS].push(row); }
        let buckets = if build { &mut self.right } else { &mut self.left };
        for (bucket, group) in buckets.iter_mut().zip(groups) { bucket.append(&group, &mut self.total, build).await?; }
        Ok(())
    }
    /// Phase E3: Offload spilled bucket deserialization, hash build, and hash probe onto Tokio's
    /// blocking thread pool so async worker threads are never starved by CPU-heavy hash joins.
    async fn run(self, op: Join) -> DbResult<Join> {
        use std::io::Seek;
        let mut std_pairs = Vec::with_capacity(BUCKETS);
        for (left, right) in self.left.into_iter().zip(self.right) {
            if left.pages.is_empty() { continue; }
            std_pairs.push((left.into_std().await, right.into_std().await));
        }
        tokio::task::spawn_blocking(move || -> DbResult<Join> {
            let mut op = op;
            for (left_opt, right_opt) in std_pairs {
                if op.done() { break; }
                let Some((mut lf, mut lpages)) = left_opt else { continue; };
                op.check_deadline()?;
                let mut rows = Vec::new();
                if let Some((mut rf, mut rpages)) = right_opt {
                    rf.rewind().map_err(sto_err)?;
                    while let Some(page) = read_std_page(&mut rf, &mut rpages)? {
                        rows.extend(page);
                    }
                }
                let build = op.build(&rows)?;
                lf.rewind().map_err(sto_err)?;
                while !op.done() && let Some(page) = read_std_page(&mut lf, &mut lpages)? {
                    op.probe(&build, &page)?;
                }
            }
            Ok(op)
        })
        .await
        .map_err(|e| int_err(format!("JOIN spill worker panicked: {e}")))?
    }
}

impl DistributedRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn paged_join(
        self: &Arc<Self>, slug: &str, left: &GlobalTableMeta, right: Option<&GlobalTableMeta>,
        unpart: Option<(String, String)>, la: &str, lk: &str, ra: &str, rk: &str, outer: bool,
        sql: &str, params: &[Datum], ts: u64, pref: ReadPreference, staged: Option<&StagedMap>,
        project_order: bool, sl: &SortLimit, qos: &simpledb_sql::QueryQos,
    ) -> DbResult<(ExecutionOutput, Vec<Collation>, usize)> {
        let left_scan = JoinScan::plan(&left.schema, la, lk, true, sql, params)?;
        let lc = left_scan.metadata(&left.schema);
        // Validate right scan + Join operator BEFORE spawning any network streams so unsupported
        // shapes fail cleanly without leaking background scan tasks.
        let (right_scan_opt, ordinary, rc, mut rows) = if let Some(m) = right {
            let rscan = JoinScan::plan(&m.schema, ra, rk, !outer, sql, params)?;
            let cols = rscan.metadata(&m.schema);
            (Some((m, rscan)), None, cols, Vec::new())
        } else if let Some((db, tbl)) = unpart {
            let base = self.directory.resolve_cell(slug).require_primary()?.url.clone();
            match self.rpc_url(&base, &DistRpcReq::PartialRead(slug.into(), db, 0, 0, DistReadOp::ScanUnpartTable(tbl))).await? {
                DistRpcResp::UnpartTable(sch, c, r) => (None, Some(sch), c, r),
                DistRpcResp::Rows(c, r) => (None, None, c, r),
                _ => return Err(int_err("expected UnpartTable from ScanUnpartTable")),
            }
        } else { return Err(int_err("missing JOIN build side")); };
        let col_idx = |cs: &[ColumnMeta], name: &str| cs.iter().position(|c| c.name.eq_ignore_ascii_case(name)).ok_or_else(|| DbError::ColumnNotFound(name.into()));
        let mut op = Join::new(&left.schema, right.map(|r| &r.schema).or(ordinary.as_ref()), la, &lc, col_idx(&lc, lk)?, ra, &rc, col_idx(&rc, rk)?, outer, sql, params, ts, project_order)?;
        let hidden_order = op.hidden_order_cols();
        if op.done() { let (out, colls) = op.finish()?; return Ok((out, colls, hidden_order)); }
        // Drain build side COMPLETELY before opening probe streams to eliminate shared HTTP/2
        // bulk-channel flow-control deadlocks between concurrent unconsumed probe & build streams.
        let mut spill = None;
        if let Some((m, rscan)) = right_scan_opt {
            let (mut build, _) = Input::with_qos(self, m, rscan, ts, pref, staged, false, qos)?;
            let mut size = 0; while let Some(page) = build.next().await? {
                op.check_deadline()?; size += page.iter().map(|r| approx_row_bytes(r)).sum::<u64>(); if size > IN_MEMORY_BUILD && spill.is_none() {
                    let mut files = Box::<Spill>::default(); files.partition(&op, std::mem::take(&mut rows), true).await?; spill = Some(files);
                }
                if let Some(files) = &mut spill { files.partition(&op, page, true).await?; } else { rows.extend(page); }
            }
        }
        // Short-circuit INNER JOIN with empty build side without touching probe cells.
        if spill.is_none() && rows.is_empty() && !outer {
            let (out, colls) = op.finish()?;
            return Ok((out, colls, hidden_order));
        }
        // BUG-T6: Only enable ordered early-stop when the planner verified the leading ORDER BY
        // matches the left RANGE-partitioned single-col binary/numeric PK ASC without alias
        // shadowing or right-table ambiguity, AND left's pruned Cells are non-interleaved.
        let ordered_early_stop = spill.is_none()
            && !sl.distinct
            && sl.limit.is_some()
            && sl.order_by_safe_part
            && sl.order_by_safe_pk
            && left.schema.primary_key.len() == 1
            && left.schema.partition.as_ref().is_some_and(|spec| {
                matches!(&spec.strategy, PartitionStrategy::Range { column, .. }
                    if column.eq_ignore_ascii_case(&left.schema.primary_key[0]))
            });
        let (mut probe, can_early_stop) = Input::with_qos(self, left, left_scan, ts, pref, staged, ordered_early_stop, qos)?;
        if ordered_early_stop && can_early_stop && let Some(lim) = sl.limit {
            op.set_ordered_cap(lim.saturating_add(sl.offset));
        }
        if let Some(mut files) = spill {
            while let Some(page) = probe.next().await? { files.partition(&op, page, false).await?; }
            op = files.run(op).await?;
        } else {
            if rows.len() > 2048 {
                // Phase E3: Offload large in-memory hash build & probe to the blocking thread pool.
                let Input { mut rx, _driver } = probe;
                let res = tokio::task::spawn_blocking(move || -> DbResult<Join> {
                    let index = op.build(&rows)?;
                    while !op.done() {
                        op.check_deadline()?;
                        match rx.blocking_recv() {
                            Some(Ok(page)) => op.probe(&index, &page.rows)?,
                            Some(Err(e)) => return Err(e),
                            None => break,
                        }
                    }
                    Ok(op)
                })
                .await
                .map_err(|e| int_err(format!("JOIN worker panicked: {e}")))?;
                drop(_driver);
                op = res?;
            } else {
                let index = op.build(&rows)?;
                while !op.done() && let Some(page) = probe.next().await? {
                    op.check_deadline()?;
                    op.probe(&index, &page)?;
                }
            }
        }
        let (out, colls) = op.finish()?; Ok((out, colls, hidden_order))
    }
}
