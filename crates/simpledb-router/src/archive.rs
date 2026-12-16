//! One point-in-time domain per distributed catalog. Keep SDB2PIT1's
//! fixed-width bincode layout so archives from older Routers remain readable.
use crate::control::Access;
use crate::dist_txn::meta_target;
use crate::{DistributedRuntime, conflict_err, int_err, sem_err, sto_err};
use axum::body::Body;
use bincode::Options;
use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use sha2::{Digest, Sha256};
use simpledb_catalog::GlobalTableMeta;
use simpledb_common::{DbError, DbResult};
use simpledb_server::dist_control::Control;
use simpledb_server::internal_dist::MAX_DIST_RPC_BYTES;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
use simpledb_storage::RowVersion;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashSet};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

const MAGIC: &[u8] = b"SDB2PIT1";
const HEADER: usize = 40;
const BUFFER: usize = 256 << 10;
const INDEX_KEY_MEM_CAP: usize = 16 << 20;
const MAX_OPEN_SPILL_RUNS: usize = 32;
const RESTORE_CHUNK_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_MAX_RESTORE_BYTES: u64 = 16 << 30;

fn max_restore_bytes() -> u64 {
    std::env::var("SIMPLEDB_MAX_RESTORE_BYTES")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_MAX_RESTORE_BYTES)
}

fn merge_runs_into_file(runs: Vec<std::fs::File>) -> DbResult<std::fs::File> {
    let mut readers: Vec<BufReader<std::fs::File>> = runs
        .into_iter()
        .map(|f| BufReader::with_capacity(64 << 10, f))
        .collect();
    let mut heap: BinaryHeap<Reverse<(Vec<u8>, usize)>> = BinaryHeap::with_capacity(readers.len());
    for (idx, r) in readers.iter_mut().enumerate() {
        if let Some(k) = read_run_key(r)? {
            heap.push(Reverse((k, idx)));
        }
    }
    let out = tempfile::tempfile().map_err(sto_err)?;
    let mut w = BufWriter::with_capacity(64 << 10, out);
    let mut prev: Option<Vec<u8>> = None;
    while let Some(Reverse((k, idx))) = heap.pop() {
        if prev.as_deref() == Some(k.as_slice()) {
            return Err(sem_err("bad archived row or version order"));
        }
        let len = u32::try_from(k.len()).map_err(|_| sem_err("archived key too large"))?;
        w.write_all(&len.to_le_bytes()).map_err(sto_err)?;
        w.write_all(&k).map_err(sto_err)?;
        prev = Some(k);
        if let Some(next_k) = read_run_key(&mut readers[idx])? {
            heap.push(Reverse((next_k, idx)));
        }
    }
    let mut f = w.into_inner().map_err(|e| sto_err(e.into_error()))?;
    f.seek(SeekFrom::Start(0)).map_err(sto_err)?;
    Ok(f)
}

fn flush_sorted_key_run(keys: &mut HashSet<Bytes>) -> DbResult<std::fs::File> {
    let mut sorted: Vec<Bytes> = keys.drain().collect();
    sorted.sort();
    let f = tempfile::tempfile().map_err(sto_err)?;
    let mut w = BufWriter::with_capacity(64 << 10, f);
    for k in sorted {
        let len = u32::try_from(k.len()).map_err(|_| sem_err("archived key too large"))?;
        w.write_all(&len.to_le_bytes()).map_err(sto_err)?;
        w.write_all(&k).map_err(sto_err)?;
    }
    let mut f = w.into_inner().map_err(|e| sto_err(e.into_error()))?;
    f.seek(SeekFrom::Start(0)).map_err(sto_err)?;
    Ok(f)
}

fn read_run_key(r: &mut BufReader<std::fs::File>) -> DbResult<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    match r.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(sto_err(e)),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).map_err(sto_err)?;
    Ok(Some(buf))
}

fn check_no_dup_across_runs(runs: Vec<std::fs::File>) -> DbResult<()> {
    let mut readers: Vec<BufReader<std::fs::File>> = runs
        .into_iter()
        .map(|f| BufReader::with_capacity(64 << 10, f))
        .collect();
    let mut heap: BinaryHeap<Reverse<(Vec<u8>, usize)>> = BinaryHeap::with_capacity(readers.len());
    for (idx, r) in readers.iter_mut().enumerate() {
        if let Some(k) = read_run_key(r)? {
            heap.push(Reverse((k, idx)));
        }
    }
    let mut prev: Option<Vec<u8>> = None;
    while let Some(Reverse((k, idx))) = heap.pop() {
        if prev.as_deref() == Some(k.as_slice()) {
            return Err(sem_err("bad archived row or version order"));
        }
        prev = Some(k);
        if let Some(next_k) = read_run_key(&mut readers[idx])? {
            heap.push(Reverse((next_k, idx)));
        }
    }
    Ok(())
}

struct Snapshot {
    version: u64,
    first: u64,
    last: u64,
    tables: Vec<Arc<GlobalTableMeta>>,
}

struct Archive {
    tenant: String,
    ts: u64,
    tables: Vec<GlobalTableMeta>,
    // Offset of the first RowVersion and count, in table order.
    spans: Vec<(u64, u64)>,
    reader: BufReader<std::fs::File>,
}

async fn temp() -> DbResult<File> {
    let file = tokio::task::spawn_blocking(tempfile::tempfile)
        .await
        .map_err(int_err)?
        .map_err(sto_err)?;
    Ok(File::from_std(file))
}

async fn checksum(file: &mut File) -> DbResult<[u8; 32]> {
    file.seek(SeekFrom::Start(HEADER as u64))
        .await
        .map_err(sto_err)?;
    let mut digest = Sha256::new();
    let mut buf = vec![0; BUFFER];
    loop {
        let n = file.read(&mut buf).await.map_err(sto_err)?;
        if n == 0 {
            break;
        }
        digest.update(&buf[..n]);
    }
    Ok(digest.finalize().into())
}

fn read_record<T: serde::de::DeserializeOwned>(r: &mut BufReader<std::fs::File>) -> DbResult<T> {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(MAX_DIST_RPC_BYTES)
        .deserialize_from(r)
        .map_err(|e| sem_err(format!("invalid archive record: {e}")))
}

impl Archive {
    async fn read(body: Body, at: Option<u64>) -> DbResult<Self> {
        Self::read_with_limits(body, at, RESTORE_CHUNK_TIMEOUT, max_restore_bytes()).await
    }

    async fn read_with_limits(
        body: Body,
        at: Option<u64>,
        chunk_timeout: Duration,
        max_bytes: u64,
    ) -> DbResult<Self> {
        let mut file = temp().await?;
        let mut chunks = body.into_data_stream();
        let mut written = 0u64;
        loop {
            let next = tokio::time::timeout(chunk_timeout, chunks.next())
                .await
                .map_err(|_| DbError::QueryLimitExceeded("restore archive upload timed out".into()))?;
            let Some(chunk) = next else { break };
            let chunk = chunk.map_err(sem_err)?;
            written = written.saturating_add(chunk.len() as u64);
            if written > max_bytes {
                return Err(DbError::QueryLimitExceeded(format!(
                    "restore archive exceeds max size ({max_bytes} bytes)"
                )));
            }
            file.write_all(&chunk).await.map_err(sto_err)?;
        }
        file.rewind().await.map_err(sto_err)?;
        let mut header = [0; HEADER];
        file.read_exact(&mut header).await.map_err(sem_err)?;
        if !header.starts_with(MAGIC) || checksum(&mut file).await? != header[8..] {
            return Err(sem_err("invalid archive format or checksum"));
        }
        let file = file.into_std().await;
        tokio::task::spawn_blocking(move || Self::index(file, at))
            .await
            .map_err(int_err)?
    }

    // Validate before taking the exclusive lease. Only metadata and file
    // positions are retained, regardless of the number of row versions.
    fn index(file: std::fs::File, at: Option<u64>) -> DbResult<Self> {
        Self::index_with_mem_cap(file, at, INDEX_KEY_MEM_CAP)
    }

    fn index_with_mem_cap(
        mut file: std::fs::File,
        at: Option<u64>,
        key_mem_cap: usize,
    ) -> DbResult<Self> {
        let end = file.stream_position().map_err(sto_err)?;
        file.seek(SeekFrom::Start(HEADER as u64)).map_err(sto_err)?;
        let mut reader = BufReader::with_capacity(BUFFER, file);
        let (tenant, first, last, n): (String, u64, u64, u64) = read_record(&mut reader)?;
        let ts = at.unwrap_or(last);
        if first == 0 || !(first..=last).contains(&ts) || n == 0 {
            return Err(sem_err(
                "invalid archive or restore timestamp outside window",
            ));
        }
        let (mut tables, mut spans) = (Vec::new(), Vec::new());
        for _ in 0..n {
            let (meta, count): (GlobalTableMeta, u64) = read_record(&mut reader)?;
            spans.push((reader.stream_position().map_err(sto_err)?, count));
            tables.push(meta);
            let mut prior: Option<(Bytes, u64)> = None;
            let mut mem_keys: HashSet<Bytes> = HashSet::new();
            let mut mem_bytes: usize = 0;
            let mut spill_runs: Vec<std::fs::File> = Vec::new();
            for _ in 0..count {
                let row: RowVersion = read_record(&mut reader)?;
                let key_changed = match &prior {
                    None => true,
                    Some((pk, _)) => *pk != row.key,
                };
                if row.key.first() != Some(&simpledb_common::codec::MVCC_SUBTAG_ROW)
                    || row.commit_ts == 0
                    || row.commit_ts > last
                    || prior
                        .as_ref()
                        .is_some_and(|(k, t)| *k == row.key && *t <= row.commit_ts)
                {
                    return Err(sem_err("bad archived row or version order"));
                }
                if key_changed {
                    if mem_keys.contains(&row.key) {
                        return Err(sem_err("bad archived row or version order"));
                    }
                    let add_bytes = row.key.len().saturating_add(32);
                    if mem_bytes.saturating_add(add_bytes) > key_mem_cap && !mem_keys.is_empty() {
                        spill_runs.push(flush_sorted_key_run(&mut mem_keys)?);
                        mem_bytes = 0;
                        // R6-D2: Bounded-fan-in merge caps simultaneous open temp FDs <= 33
                        // and BufReader RAM <= 2 MiB regardless of archive key count.
                        if spill_runs.len() >= MAX_OPEN_SPILL_RUNS {
                            let merged = merge_runs_into_file(std::mem::take(&mut spill_runs))?;
                            spill_runs.push(merged);
                        }
                    }
                    mem_keys.insert(row.key.clone());
                    mem_bytes = mem_bytes.saturating_add(add_bytes);
                }
                prior = Some((row.key, row.commit_ts));
            }
            if !spill_runs.is_empty() {
                if !mem_keys.is_empty() {
                    spill_runs.push(flush_sorted_key_run(&mut mem_keys)?);
                }
                check_no_dup_across_runs(spill_runs)?;
            }
        }
        if reader.stream_position().map_err(sto_err)? != end {
            return Err(sem_err("trailing archive bytes"));
        }
        Ok(Self {
            tenant,
            ts,
            tables,
            spans,
            reader,
        })
    }
}

struct RowReader {
    file: BufReader<std::fs::File>,
    remaining: u64,
    // A page may end in the middle of a single key's descending history.
    selected: Option<Bytes>,
}

impl RowReader {
    fn next(mut self, ts: u64) -> DbResult<(Self, Vec<Bytes>)> {
        let (mut values, mut size) = (Vec::new(), 0);
        while self.remaining > 0 && values.len() < 512 && size < (4 << 20) {
            let version: RowVersion = read_record(&mut self.file)?;
            self.remaining -= 1;
            if version.commit_ts > ts || self.selected.as_ref() == Some(&version.key) {
                continue;
            }
            self.selected = Some(version.key);
            if let Some(value) = version.value {
                size += value.len();
                values.push(value);
            }
        }
        Ok((self, values))
    }
}

impl DistributedRuntime {
    // Only seal the upper timestamp under exclusive access. The read barrier
    // also covers interactive writes which began before the archive snapshot.
    async fn snapshot(&self, tenant: &str) -> DbResult<Snapshot> {
        let version = self.catalog.refresh().await?;
        let mut tables = self.catalog.cached_tables();
        tables.retain(|m| m.tenant_slug.eq_ignore_ascii_case(tenant));
        tables.sort_by_key(|m| m.schema.table_id);
        if tables.is_empty() {
            return Err(sem_err("no distributed tables to archive"));
        }
        self.drain_prewrites(&tables).await?;
        let last = self.alloc_u64().await?;
        let fence = self
            .tso
            .bootstrap
            .number(Control::HistoryFence(version, 0))
            .await?;
        let gc = self.tso.bootstrap.number(Control::Gc(0)).await?;
        let mut first = if fence == 0 {
            last
        } else {
            fence.max(gc.saturating_add(1))
        };
        let mut cells = HashSet::new();
        for m in &tables {
            let p = m
                .schema
                .partition
                .as_ref()
                .ok_or_else(|| sem_err("missing placement"))?;
            first = first.max(p.readable_since);
            cells.extend(p.distinct_cell_ids());
        }
        if first > last {
            return Err(sem_err("no retained snapshot"));
        }
        self.broadcast_rpc(
            &cells.into_iter().collect::<Vec<_>>(),
            &DistRpcReq::SafeTs(last, 0, 0),
        )
        .await?;
        Ok(Snapshot {
            version,
            first,
            last,
            tables,
        })
    }

    async fn archive_access(&self, snap: &Snapshot) -> DbResult<Access> {
        let guard = self.acquire(Some(snap.first), false).await?;
        if guard.version != snap.version {
            return Err(conflict_err(
                "catalog changed while taking archive snapshot",
            ));
        }
        Ok(guard)
    }

    pub(crate) async fn backup(&self, tenant: &str) -> DbResult<(Body, u64, u64)> {
        let mut file = temp().await?;
        let (snap, pin) =
            with_guard!(g = self.acquire(None, true).await?; Duration::from_secs(90) => {
                let snap = self.snapshot(tenant).await?;
                // Keep GC pinned while switching from exclusive to shared access.
                let pin = self.tso.bootstrap.pin_snapshot(snap.first).await?;
                Ok::<_, DbError>((snap, pin))
            })
            .map_err(|_| DbError::LockWaitTimeout)??;
        let mut guard = self.archive_access(&snap).await?;
        pin.release().await;
        let mut since = Instant::now();
        file.write_all(&[0; HEADER]).await.map_err(sto_err)?;
        let head = (tenant, snap.first, snap.last, snap.tables.len() as u64);
        file.write_all(&bincode::serialize(&head).map_err(sto_err)?)
            .await
            .map_err(sto_err)?;
        for meta in &snap.tables {
            file.write_all(&bincode::serialize(meta.as_ref()).map_err(sto_err)?)
                .await
                .map_err(sto_err)?;
            let offset = file.stream_position().await.map_err(sto_err)?;
            file.write_u64_le(0).await.map_err(sto_err)?;
            let mut count = 0_u64;
            for cid in meta.schema.partition.as_ref().unwrap().distinct_cell_ids() {
                let mut cursor = None;
                loop {
                    if since.elapsed() > Duration::from_secs(45) {
                        // INV-ARCH-1: Pin GC before releasing old shared Access so a waiting DDL
                        // cannot self-deadlock the lease refresh, while GC stays pinned at snap.first.
                        let pin = self.tso.bootstrap.pin_snapshot(snap.first).await?;
                        guard.release().await;
                        let res = self.archive_access(&snap).await;
                        pin.release().await;
                        guard = res?;
                        since = Instant::now();
                    }
                    let req = DistRpcReq::HistoryPage(
                        meta_target(meta),
                        snap.first,
                        snap.last,
                        cursor.clone(),
                    );
                    let mut attempt = 0u32;
                    let (rows, next) = loop {
                        match self.rpc_cell(&cid, &req).await {
                            Ok(DistRpcResp::HistoryPage(rows, next)) => break (rows, next),
                            Ok(_) => return Err(int_err("missing table history")),
                            Err(DbError::KeyLocked {
                                primary_key_hex,
                                primary_partition,
                                start_ts,
                                ttl_ms,
                            }) if attempt < 24 => {
                                self.resolve_encountered_lock_ttl(
                                    meta,
                                    &primary_key_hex,
                                    primary_partition,
                                    start_ts,
                                    snap.last,
                                    ttl_ms,
                                    Some(&cid),
                                )
                                .await?;
                                attempt += 1;
                                tokio::time::sleep(Duration::from_millis(2 << attempt.min(5))).await;
                            }
                            Err(e) => return Err(e),
                        }
                    };
                    if next.is_some() && (rows.is_empty() || next <= cursor) {
                        return Err(int_err("non-advancing archive cursor"));
                    }
                    count += rows.len() as u64;
                    let mut encoded = Vec::new();
                    for row in rows {
                        bincode::serialize_into(&mut encoded, &row).map_err(sto_err)?;
                    }
                    file.write_all(&encoded).await.map_err(sto_err)?;
                    if next.is_none() {
                        break;
                    }
                    cursor = next;
                }
            }
            // Backfill the Vec length without retaining its contents.
            file.seek(SeekFrom::Start(offset)).await.map_err(sto_err)?;
            file.write_u64_le(count).await.map_err(sto_err)?;
            file.seek(SeekFrom::End(0)).await.map_err(sto_err)?;
        }
        guard.release().await;
        let digest = checksum(&mut file).await?;
        file.rewind().await.map_err(sto_err)?;
        file.write_all(MAGIC).await.map_err(sto_err)?;
        file.write_all(&digest).await.map_err(sto_err)?;
        file.rewind().await.map_err(sto_err)?;
        let body = Body::from_stream(futures::stream::try_unfold(file, |mut file| async move {
            let mut chunk = BytesMut::with_capacity(BUFFER);
            let n = file.read_buf(&mut chunk).await?;
            Ok::<_, std::io::Error>((n != 0).then(|| (chunk.freeze(), file)))
        }));
        Ok((body, snap.first, snap.last))
    }

    pub(crate) async fn restore(&self, body: Body, at: Option<u64>) -> DbResult<serde_json::Value> {
        let archive = Archive::read(body, at).await?;
        let guard = self.acquire(None, true).await?;
        let result = self.install_archive(&guard, archive).await;
        guard.release().await;
        result
    }

    async fn install_archive(
        &self,
        guard: &Access,
        mut arch: Archive,
    ) -> DbResult<serde_json::Value> {
        self.catalog.refresh().await?;
        let (slug, ts) = (&arch.tenant, arch.ts);
        if self
            .catalog
            .cached_tables()
            .iter()
            .any(|m| m.tenant_slug.eq_ignore_ascii_case(slug))
        {
            return Err(conflict_err("restore requires an empty distributed tenant"));
        }
        let (cells, mut names, mut ids) = (self.cell_ids(), HashSet::new(), HashSet::new());
        for m in &arch.tables {
            let p = m
                .schema
                .partition
                .as_ref()
                .ok_or_else(|| sem_err("not partitioned"))?;
            p.validate_against_schema(&m.schema)?;
            if !m.tenant_slug.eq_ignore_ascii_case(slug)
                || m.schema.primary_key.is_empty()
                || m.db_name.is_empty()
                || m.schema.name.is_empty()
                || p.readable_since > ts
                || !ids.insert(m.schema.table_id)
                || !names.insert((m.db_name.to_lowercase(), m.schema.name.to_lowercase()))
            {
                return Err(sem_err("invalid archive table identity"));
            }
            for c in p.distinct_cell_ids() {
                self.cell_pool(&c)?;
            }
        }
        let is_gidx = |s: &str| s.len() >= 7 && s.as_bytes()[..7].eq_ignore_ascii_case(b"__gidx_");
        let mut renames = BTreeMap::new();
        for m in &mut arch.tables {
            let gid = self.catalog.store().alloc_global_table_id().await?;
            for idx in m.schema.indexes.iter().filter(|i| i.is_global) {
                let old = Self::global_index_table_name(m.schema.table_id, &idx.name);
                let old_lc = old.to_ascii_lowercase();
                if !names.contains(&(m.db_name.to_lowercase(), old_lc.clone())) {
                    return Err(sem_err("missing global index"));
                }
                renames.insert(old_lc, Self::global_index_table_name(gid, &idx.name));
            }
            m.tenant_slug = slug.clone();
            m.schema.table_id = gid;
            let p = m.schema.partition.as_mut().unwrap();
            (p.storage_id, p.previous_storage_id) = (0, 0);
            m.partition_epoch = p.epoch;
        }
        for m in &mut arch.tables {
            if is_gidx(&m.schema.name) {
                let key = m.schema.name.to_ascii_lowercase();
                m.schema.name = renames
                    .remove(&key)
                    .ok_or_else(|| sem_err("unowned index table"))?;
            }
        }
        if !renames.is_empty() {
            return Err(sem_err("missing global index"));
        }
        // prepare_ddl performs RestoreCheck on every Cell. Obtain the local
        // tenant identifier from the first Cell before staging the new tables.
        let cid = cells.first().ok_or_else(|| sem_err("no destination"))?;
        let DistRpcResp::Ok(tenant_id, _) = self
            .rpc_cell(cid, &DistRpcReq::RestoreCheck(slug.clone(), vec![]))
            .await?
        else {
            return Err(sem_err("restore preflight failed"));
        };
        let job = self
            .prepare_ddl(guard, arch.tables.iter().map(|m| (m, false)))
            .await?;
        let mut count = 0;
        let mut input = RowReader {
            file: arch.reader,
            remaining: 0,
            selected: None,
        };
        for (m, (offset, n)) in arch.tables.iter_mut().zip(arch.spans) {
            m.tenant_id = tenant_id;
            input = tokio::task::spawn_blocking(move || {
                input.file.seek(SeekFrom::Start(offset)).map_err(sto_err)?;
                input.remaining = n;
                input.selected = None;
                Ok::<_, DbError>(input)
            })
            .await
            .map_err(int_err)??;
            while input.remaining > 0 {
                let (reader, values) = tokio::task::spawn_blocking(move || input.next(ts))
                    .await
                    .map_err(int_err)??;
                input = reader;
                if values.is_empty() {
                    continue;
                }
                let rows = values
                    .into_iter()
                    .map(|v| simpledb_sql::dist_cell::decode_row_inline(&m.schema, &v))
                    .collect::<DbResult<Vec<_>>>()?;
                if !is_gidx(&m.schema.name) {
                    count += rows.len();
                }
                self.load_generation(job.id, slug, &mut m.schema, rows)
                    .await?;
            }
        }
        let cut = self.alloc_u64().await?;
        for m in &mut arch.tables {
            m.schema.partition.as_mut().unwrap().readable_since = cut;
        }
        self.publish_ddl(guard, &job, arch.tables).await?;
        Ok(
            serde_json::json!({ "tenant": slug, "restored_ts": ts, "rows": count, "readable_since": cut }),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_catalog::{ColumnDef, TableSchema};
    use simpledb_common::DataType;
    use std::io::Write;

    #[test]
    fn inv_arch2_archive_index_rejects_non_adjacent_duplicate_keys() {
        let mut f = tempfile::tempfile().unwrap();
        let meta = GlobalTableMeta {
            tenant_slug: "default".into(),
            tenant_id: 1,
            db_name: "default".into(),
            db_id: 1,
            schema: TableSchema {
                default_collation: simpledb_common::Collation::Utf8mb4Bin,
                table_id: 1 << 31 | 1,
                db_id: 1,
                name: "t".into(),
                columns: vec![ColumnDef {
                    col_id: 1,
                    name: "id".into(),
                    data_type: DataType::Int,
                    declared_type: None,
                    nullable: false,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: simpledb_common::Collation::Utf8mb4Bin,
                }],
                primary_key: vec!["id".into()],
                has_implicit_rowid: false,
                indexes: vec![],
                foreign_keys: vec![],
                check_constraints: vec![],
                has_inbound_fks: false,
                has_triggers: false,
                next_col_id: 2,
                next_index_id: 1,
                blob_inline_threshold_bytes: 4096,
                partition: None,
                schema_version: 1,
                partition_group: None,
            },
            schema_version: 1,
            partition_epoch: 1,
            updated_at_ms: 0,
        };
        let k1 = Bytes::from_static(&[simpledb_common::codec::MVCC_SUBTAG_ROW, 1]);
        let k2 = Bytes::from_static(&[simpledb_common::codec::MVCC_SUBTAG_ROW, 2]);
        let rows = [
            RowVersion { key: k1.clone(), commit_ts: 20, value: Some(Bytes::from_static(b"a")) },
            RowVersion { key: k2, commit_ts: 20, value: Some(Bytes::from_static(b"b")) },
            RowVersion { key: k1, commit_ts: 10, value: Some(Bytes::from_static(b"old")) },
        ];
        let mut payload = Vec::new();
        bincode::serialize_into(&mut payload, &("default", 1u64, 30u64, 1u64)).unwrap();
        bincode::serialize_into(&mut payload, &(&meta, rows.len() as u64)).unwrap();
        for r in &rows {
            bincode::serialize_into(&mut payload, r).unwrap();
        }
        let mut h = Sha256::new();
        h.update(&payload);
        let sum: [u8; 32] = h.finalize().into();
        f.write_all(MAGIC).unwrap();
        f.write_all(&sum).unwrap();
        f.write_all(&payload).unwrap();
        f.flush().unwrap();
        let err = Archive::index(f, Some(15))
            .err()
            .expect("interleaved duplicate key must be rejected");
        assert!(err.to_string().contains("bad archived row or version order"), "{err}");
    }

    #[test]
    fn r4_d6_archive_index_spills_bounded_memory_and_rejects_cross_run_dups() {
        let meta = GlobalTableMeta {
            tenant_slug: "default".into(),
            tenant_id: 1,
            db_name: "default".into(),
            db_id: 1,
            schema: simpledb_catalog::TableSchema {
                default_collation: simpledb_common::Collation::Utf8mb4Bin,
                table_id: (1 << 31) | 2,
                db_id: 1,
                name: "t_spill".into(),
                columns: vec![simpledb_catalog::ColumnDef {
                    col_id: 1,
                    name: "id".into(),
                    data_type: simpledb_common::DataType::Int,
                    declared_type: None,
                    nullable: false,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: simpledb_common::Collation::Utf8mb4Bin,
                }],
                primary_key: vec!["id".into()],
                has_implicit_rowid: false,
                indexes: vec![],
                foreign_keys: vec![],
                check_constraints: vec![],
                has_inbound_fks: false,
                has_triggers: false,
                next_col_id: 2,
                next_index_id: 1,
                blob_inline_threshold_bytes: 4096,
                partition: None,
                schema_version: 1,
                partition_group: None,
            },
            schema_version: 1,
            partition_epoch: 1,
            updated_at_ms: 0,
        };
        let build = |rows: &[RowVersion]| {
            let mut f = tempfile::tempfile().unwrap();
            let mut payload = Vec::new();
            bincode::serialize_into(&mut payload, &("default", 1u64, 30u64, 1u64)).unwrap();
            bincode::serialize_into(&mut payload, &(&meta, rows.len() as u64)).unwrap();
            for r in rows {
                bincode::serialize_into(&mut payload, r).unwrap();
            }
            let mut h = Sha256::new();
            h.update(&payload);
            let sum: [u8; 32] = h.finalize().into();
            f.write_all(MAGIC).unwrap();
            f.write_all(&sum).unwrap();
            f.write_all(&payload).unwrap();
            f.flush().unwrap();
            f
        };
        let mk_key = |i: u32| {
            let mut v = vec![simpledb_common::codec::MVCC_SUBTAG_ROW];
            v.extend_from_slice(&i.to_be_bytes());
            v.extend_from_slice(&[b'k'; 24]);
            Bytes::from(v)
        };
        // 1. Valid archive with 20 distinct keys (each ~93B tracked) under 128B cap forces multiple spills -> Ok!
        let valid_rows: Vec<RowVersion> = (0..20u32)
            .map(|i| RowVersion { key: mk_key(i), commit_ts: 20, value: Some(Bytes::from_static(b"v")) })
            .collect();
        let arch = Archive::index_with_mem_cap(build(&valid_rows), Some(15), 128).unwrap();
        assert_eq!(arch.spans[0].1, 20);

        // 2. Non-adjacent duplicate key separated across spilled runs -> rejected!
        let mut dup_rows = valid_rows;
        dup_rows.push(RowVersion { key: mk_key(0), commit_ts: 10, value: Some(Bytes::from_static(b"dup")) });
        let err = Archive::index_with_mem_cap(build(&dup_rows), Some(15), 128)
            .err()
            .expect("cross-run non-adjacent duplicate key must be rejected");
        assert!(err.to_string().contains("bad archived row or version order"), "{err}");

        // 3. R6-D2: > MAX_OPEN_SPILL_RUNS (e.g., 90 runs under 64B cap) merges in bounded passes
        //    without unbounded open FDs and still catches duplicates across merged runs.
        let many_rows: Vec<RowVersion> = (0..90u32)
            .map(|i| RowVersion { key: mk_key(i), commit_ts: 20, value: Some(Bytes::from_static(b"v")) })
            .collect();
        let arch_many = Archive::index_with_mem_cap(build(&many_rows), Some(15), 64).unwrap();
        assert_eq!(arch_many.spans[0].1, 90);
        let mut many_dup = many_rows;
        many_dup.push(RowVersion { key: mk_key(5), commit_ts: 10, value: Some(Bytes::from_static(b"dup")) });
        let err2 = Archive::index_with_mem_cap(build(&many_dup), Some(15), 64)
            .err()
            .expect("duplicate across multi-pass merged spill runs must be rejected");
        assert!(err2.to_string().contains("bad archived row or version order"), "{err2}");
    }

    /// R6-D8: `Archive::read_with_limits` enforces both max spool size and per-chunk idle timeout.
    #[tokio::test]
    async fn r6_d8_archive_read_enforces_size_and_chunk_timeout() {
        let oversized = Body::from(vec![b'A'; 2048]);
        let err = Archive::read_with_limits(oversized, None, Duration::from_secs(5), 512)
            .await
            .err()
            .expect("oversized restore stream must be rejected");
        assert!(matches!(err, DbError::QueryLimitExceeded(_)), "{err}");

        let stalled = Body::from_stream(futures::stream::pending::<Result<Bytes, std::io::Error>>());
        let err = Archive::read_with_limits(stalled, None, Duration::from_millis(50), 1024)
            .await
            .err()
            .expect("stalled restore stream must time out");
        assert!(matches!(err, DbError::QueryLimitExceeded(_)), "{err}");
    }
}
