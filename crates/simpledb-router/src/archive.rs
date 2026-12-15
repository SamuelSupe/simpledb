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
use std::collections::{BTreeMap, HashSet};
use std::io::{BufReader, Seek, SeekFrom};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

const MAGIC: &[u8] = b"SDB2PIT1";
const HEADER: usize = 40;
const BUFFER: usize = 256 << 10;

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
        let mut file = temp().await?;
        let mut chunks = body.into_data_stream();
        while let Some(chunk) = chunks.next().await {
            file.write_all(&chunk.map_err(sem_err)?)
                .await
                .map_err(sto_err)?;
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
    fn index(mut file: std::fs::File, at: Option<u64>) -> DbResult<Self> {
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
            for _ in 0..count {
                let row: RowVersion = read_record(&mut reader)?;
                if row.key.first() != Some(&simpledb_common::codec::MVCC_SUBTAG_ROW)
                    || row.commit_ts == 0
                    || row.commit_ts > last
                    || prior
                        .as_ref()
                        .is_some_and(|(k, t)| *k == row.key && *t <= row.commit_ts)
                {
                    return Err(sem_err("bad archived row or version order"));
                }
                prior = Some((row.key, row.commit_ts));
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
                        let next = self.archive_access(&snap).await?;
                        guard.release().await;
                        guard = next;
                        since = Instant::now();
                    }
                    let req = DistRpcReq::HistoryPage(
                        meta_target(meta),
                        snap.first,
                        snap.last,
                        cursor.clone(),
                    );
                    let DistRpcResp::HistoryPage(rows, next) = self.rpc_cell(&cid, &req).await?
                    else {
                        return Err(int_err("missing table history"));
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
        let mut renames = BTreeMap::new();
        for m in &mut arch.tables {
            let gid = self.catalog.store().alloc_global_table_id().await?;
            for idx in m.schema.indexes.iter().filter(|i| i.is_global) {
                let old = Self::global_index_table_name(m.schema.table_id, &idx.name);
                if !names.contains(&(m.db_name.to_lowercase(), old.clone())) {
                    return Err(sem_err("missing global index"));
                }
                renames.insert(old, Self::global_index_table_name(gid, &idx.name));
            }
            m.schema.table_id = gid;
            let p = m.schema.partition.as_mut().unwrap();
            (p.storage_id, p.previous_storage_id) = (0, 0);
        }
        for m in &mut arch.tables {
            if m.schema.name.starts_with("__gidx_") {
                m.schema.name = renames
                    .remove(&m.schema.name)
                    .ok_or_else(|| sem_err("unowned index table"))?;
            }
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
                if !m.schema.name.starts_with("__gidx_") {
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
