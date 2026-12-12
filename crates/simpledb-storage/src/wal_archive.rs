use crate::coord::{MetadataCommitBackend, WalEntryRef, read_wal};
use crate::store::ObjectStoreClient;
use crate::wal::{WalSegment, parse_epoch_wal_path};
use bytes::Bytes;
use futures::{Stream, StreamExt, TryStreamExt, stream};
use simpledb_common::{DbError, DbResult};

pub(crate) const PENDING_SUFFIX: &str = "_pending.wal";
pub(crate) const MAX_ENTRY_BYTES: usize = 64 * 1024;
// Each segment needs two revision checks. Leave room for the epoch check
// in 128 comparisons and protobuf framing in a 4 MiB range response.
pub(crate) const PAGE: usize = 60;
#[cfg(feature = "etcd")]
pub(crate) const PACK_ENTRIES: usize = 4 * PAGE;
#[cfg(feature = "etcd")]
const PACK_BYTES: usize = 4 * 1024 * 1024;
const MAGIC: &[u8; 8] = b"SMDBPAK1";

#[cfg(feature = "etcd")]
#[derive(Default)]
pub(crate) struct Archive {
    body: Vec<u8>,
    refs: Vec<WalEntryRef>,
}

#[cfg(feature = "etcd")]
impl Archive {
    pub(crate) fn accepts(&self, seg: &WalSegment, size: usize) -> bool {
        if self.refs.len() >= PACK_ENTRIES
            || size > MAX_ENTRY_BYTES
            || self.body.len() + 4 + size > PACK_BYTES
        {
            return false;
        }
        self.refs.last().is_none_or(|r| {
            r.writer_epoch == seg.writer_epoch && r.wal_seq.checked_add(1) == Some(seg.wal_seq)
        })
    }

    pub(crate) fn push(&mut self, seg: &WalSegment, raw: &[u8]) {
        if self.body.is_empty() {
            self.body.extend_from_slice(MAGIC);
        }
        self.body
            .extend_from_slice(&(raw.len() as u32).to_be_bytes());
        let offset = self.body.len();
        self.body.extend_from_slice(raw);
        self.refs.push(WalEntryRef {
            wal_seq: seg.wal_seq,
            writer_epoch: seg.writer_epoch,
            max_ts: seg.max_ts,
            commit_unix_ms: seg.commit_unix_ms,
            is_fence_marker: seg.is_fence_marker,
            content_digest: Some(crate::coord::blob_digest(raw)),
            object_path: format!("#{offset}:{}", self.body.len()),
        });
    }

    pub(crate) fn finish(self) -> DbResult<(String, Bytes, Vec<WalEntryRef>)> {
        let mut refs = self.refs;
        let last = refs
            .last()
            .ok_or_else(|| DbError::Corruption("empty WAL archive".into()))?;
        let path = format!(
            "wal/e{:010}_s{:020}_{}.wpack",
            last.writer_epoch,
            last.wal_seq,
            ulid::Ulid::new()
        );
        for r in &mut refs {
            r.object_path.insert_str(0, &path);
        }
        Ok((path, self.body.into(), refs))
    }
}

// Retire an entire pack only after its last sequence is safe to prune.
pub(crate) fn pack_end(path: &str) -> Option<(u64, u64)> {
    parse_epoch_wal_path(&format!("{}.wal", path.strip_suffix(".wpack")?))
}

fn frame_bounds(object: &str, range: &str) -> DbResult<(u64, u64)> {
    let invalid = || DbError::Corruption(format!("invalid WAL archive range {object}#{range}"));
    let (start, end) = range.split_once(':').ok_or_else(invalid)?;
    let start = start.parse::<u64>().map_err(|_| invalid())?;
    let end = end.parse::<u64>().map_err(|_| invalid())?;
    if pack_end(object).is_none()
        || start < 12
        || end <= start
        || end - start > MAX_ENTRY_BYTES as u64
    {
        return Err(invalid());
    }
    Ok((start, end))
}

impl ObjectStoreClient {
    pub(crate) async fn get_wal(&self, path: &str) -> DbResult<Option<Bytes>> {
        let Some((object, range)) = path.split_once('#') else {
            return self.get(path).await;
        };
        let (start, end) = frame_bounds(object, range)?;
        let raw = self.get_range(object, start, end).await?;
        if raw.len() as u64 != end - start {
            return Err(DbError::Corruption(format!(
                "short WAL archive range {path}"
            )));
        }
        Ok(Some(raw))
    }
}

// A checkpoint may split a pack. Only fetch the requested contiguous suffix,
// and keep the same sequence and digest checks as an individual range read.
async fn read_run<'a>(
    store: &ObjectStoreClient,
    meta: &dyn MetadataCommitBackend,
    refs: &'a [WalEntryRef],
) -> DbResult<Vec<(&'a WalEntryRef, Option<Bytes>)>> {
    if let [w] = refs {
        let raw = read_wal(store, Some(meta), w.wal_seq, &w.object_path).await?;
        return Ok(vec![(w, raw)]);
    }
    let mut ranges = Vec::with_capacity(refs.len());
    let mut base = 0;
    let mut end = 0u64;
    let mut object = "";
    for w in refs {
        let (key, range) = w.object_path.split_once('#').expect("grouped archive path");
        let (start, stop) = frame_bounds(key, range)?;
        if ranges.is_empty() {
            object = key;
            base = start - 4;
        } else if end.checked_add(4) != Some(start) {
            return Err(DbError::Corruption(format!(
                "non-contiguous WAL frames in {object}"
            )));
        }
        ranges.push((start - base) as usize..(stop - base) as usize);
        end = stop;
    }
    let raw = store.get_range(object, base, end).await?;
    if raw.len() as u64 != end - base {
        return Err(DbError::Corruption(format!(
            "short WAL archive read {object}"
        )));
    }
    refs.iter()
        .zip(ranges)
        .map(|(w, range)| {
            if raw[range.start - 4..range.start] != (range.len() as u32).to_be_bytes() {
                return Err(DbError::Corruption(format!(
                    "WAL archive length mismatch at {}",
                    w.wal_seq
                )));
            }
            Ok((w, Some(raw.slice(range))))
        })
        .collect()
}

pub(crate) fn ordered_reads<'a>(
    store: &'a ObjectStoreClient,
    meta: &'a dyn MetadataCommitBackend,
    refs: &'a [WalEntryRef],
) -> impl Stream<Item = DbResult<(&'a WalEntryRef, Option<Bytes>)>> + 'a {
    let runs = refs.chunk_by(|a, b| {
        matches!((a.object_path.split_once('#'), b.object_path.split_once('#')),
            (Some((left, _)), Some((right, _))) if left == right)
    });
    stream::iter(runs.flat_map(|run| run.chunks(PAGE)))
        .map(move |run| read_run(store, meta, run))
        .buffered(16)
        .map_ok(|items| stream::iter(items.into_iter().map(Ok)))
        .try_flatten()
}

// Offline recovery has no etcd references. Rebuild offsets from complete,
// checksummed WAL frames and cross-check their epoch and sequence against the key.
pub(crate) fn pack_entries(path: &str, raw: &[u8]) -> DbResult<Vec<(u64, String)>> {
    let invalid = || DbError::Corruption(format!("invalid WAL archive {path}"));
    let (epoch, end) = pack_end(path).ok_or_else(invalid)?;
    let mut remaining = raw.strip_prefix(MAGIC).ok_or_else(invalid)?;
    let mut entries: Vec<(u64, String)> = Vec::new();
    while !remaining.is_empty() {
        let len = u32::from_be_bytes(remaining.get(..4).ok_or_else(invalid)?.try_into().unwrap())
            as usize;
        remaining = &remaining[4..];
        let start = raw.len() - remaining.len();
        let seg = WalSegment::decode(remaining.get(..len).ok_or_else(invalid)?)?;
        if seg.writer_epoch != epoch
            || seg.wal_seq > end
            || entries
                .last()
                .is_some_and(|(s, _)| s.checked_add(1) != Some(seg.wal_seq))
        {
            return Err(invalid());
        }
        entries.push((seg.wal_seq, format!("{path}#{start}:{}", start + len)));
        remaining = &remaining[len..];
    }
    if entries.last().map(|(s, _)| *s) != Some(end) {
        return Err(invalid());
    }
    Ok(entries)
}
