use bytes::Bytes;
use parking_lot::Mutex;
use simpledb_common::codec::{NS_TENANT, TENANT_NS_CATALOG};
use simpledb_common::{DbError, DbResult, TxId, short_id};
use simpledb_storage::{WriteOp, WriteOpStream};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::ops::Bound;
#[cfg(unix)]
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
const SPILL_CAP: usize = 64 * 1024;
#[inline]
fn is_cat_key(k: &[u8]) -> bool {
    k.len() > 9 && k[0] == NS_TENANT && k[9] == TENANT_NS_CATALOG
}
#[derive(Debug, Clone)]
pub(crate) enum WriteSlot {
    Inline(Option<Bytes>),
    Spilled { offset: u64, len: u32 },
}
#[derive(Debug)]
struct SpillBuf {
    flushed_pos: u64,
    write_pos: u64,
    pending: Vec<u8>,
}
#[derive(Debug)]
struct SpillHandle {
    path: PathBuf,
    file: File,
    buf: Mutex<SpillBuf>,
}
impl Drop for SpillHandle {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}
impl SpillHandle {
    fn write_at(&self, data: &[u8], off: u64) -> DbResult<()> {
        #[cfg(unix)]
        self.file
            .write_all_at(data, off)
            .map_err(|e| DbError::Storage(format!("write txn spill file: {e}")))?;
        #[cfg(not(unix))]
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut f = &self.file;
            f.seek(SeekFrom::Start(off))
                .and_then(|_| f.write_all(data))
                .map_err(|e| DbError::Storage(format!("write txn spill file: {e}")))?;
        }
        Ok(())
    }
    fn flush_locked(&self, st: &mut SpillBuf) -> DbResult<()> {
        if !st.pending.is_empty() {
            self.write_at(&st.pending, st.flushed_pos)?;
            st.flushed_pos += st.pending.len() as u64;
            st.pending.clear();
        }
        Ok(())
    }
    fn append(&self, data: &[u8]) -> DbResult<(u64, u32)> {
        let len = u32::try_from(data.len()).map_err(|_| {
            DbError::Storage("single staged value exceeds 4 GiB spill limit".into())
        })?;
        let mut st = self.buf.lock();
        let off = st.write_pos;
        if data.len() >= SPILL_CAP {
            self.flush_locked(&mut st)?;
            self.write_at(data, st.flushed_pos)?;
            st.flushed_pos += data.len() as u64;
        } else {
            if st.pending.len() + data.len() > SPILL_CAP {
                self.flush_locked(&mut st)?;
            }
            st.pending.extend_from_slice(data);
        }
        st.write_pos += data.len() as u64;
        Ok((off, len))
    }
    fn read_at(&self, off: u64, len: u32) -> DbResult<Bytes> {
        let (ulen, end) = (len as usize, off + len as u64);
        {
            let mut st = self.buf.lock();
            if off >= st.flushed_pos && end <= st.flushed_pos + st.pending.len() as u64 {
                let rel = (off - st.flushed_pos) as usize;
                return Ok(Bytes::copy_from_slice(&st.pending[rel..rel + ulen]));
            }
            if end > st.flushed_pos {
                self.flush_locked(&mut st)?;
            }
        }
        let mut out = vec![0u8; ulen];
        #[cfg(unix)]
        self.file
            .read_exact_at(&mut out, off)
            .map_err(|e| DbError::Storage(format!("read txn spill file at offset {off}: {e}")))?;
        #[cfg(not(unix))]
        {
            use std::io::{Read, Seek, SeekFrom};
            let _g = self.buf.lock();
            let mut f = &self.file;
            f.seek(SeekFrom::Start(off))
                .and_then(|_| f.read_exact(&mut out))
                .map_err(|e| DbError::Storage(format!("read txn spill file: {e}")))?;
        }
        Ok(Bytes::from(out))
    }
}
fn resolve_slot_with(spill: Option<&Arc<SpillHandle>>, s: &WriteSlot) -> DbResult<Option<Bytes>> {
    match s {
        WriteSlot::Inline(o) => Ok(o.clone()),
        WriteSlot::Spilled { offset, len } => Ok(Some(
            spill
                .ok_or_else(|| DbError::Storage("missing spill file handle".into()))?
                .read_at(*offset, *len)?,
        )),
    }
}
#[derive(Debug)]
pub struct TxnWriteBuffer {
    tx_id: TxId,
    entries: Arc<BTreeMap<Bytes, WriteSlot>>,
    undo_log: Vec<(Bytes, Option<WriteSlot>)>,
    inline_bytes: usize,
    undo_inline_bytes: usize,
    catalog_write_count: usize,
    spill_threshold_bytes: usize,
    spill_dir: Option<PathBuf>,
    spill: Option<Arc<SpillHandle>>,
}
impl TxnWriteBuffer {
    pub fn new(tx_id: TxId, spill_threshold_bytes: usize, spill_dir: Option<PathBuf>) -> Self {
        Self {
            tx_id,
            entries: Arc::new(BTreeMap::new()),
            undo_log: Vec::new(),
            inline_bytes: 0,
            undo_inline_bytes: 0,
            catalog_write_count: 0,
            spill_threshold_bytes: spill_threshold_bytes.max(1024),
            spill_dir,
            spill: None,
        }
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn catalog_write_count(&self) -> usize {
        self.catalog_write_count
    }
    pub fn inline_bytes(&self) -> usize {
        self.inline_bytes + self.undo_inline_bytes
    }
    pub fn is_spilled(&self) -> bool {
        self.spill.is_some()
    }
    pub fn spill_file_path(&self) -> Option<&Path> {
        self.spill.as_ref().map(|h| h.path.as_path())
    }
    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.entries.contains_key(key)
    }
    pub fn savepoint(&self) -> usize {
        self.undo_log.len()
    }
    pub fn clear(&mut self) {
        Arc::make_mut(&mut self.entries).clear();
        self.undo_log.clear();
        self.inline_bytes = 0;
        self.undo_inline_bytes = 0;
        self.catalog_write_count = 0;
        self.spill = None;
    }
    pub fn rollback_to(&mut self, sp: usize) {
        let entries = Arc::make_mut(&mut self.entries);
        while self.undo_log.len() > sp {
            let Some((key, prev_slot)) = self.undo_log.pop() else {
                break;
            };
            let cat = is_cat_key(&key);
            if let Some(removed) = entries.remove(&key) {
                if let WriteSlot::Inline(Some(ref b)) = removed {
                    self.inline_bytes = self.inline_bytes.saturating_sub(b.len());
                }
                if cat {
                    self.catalog_write_count = self.catalog_write_count.saturating_sub(1);
                }
            }
            if let Some(prev) = prev_slot {
                if let WriteSlot::Inline(Some(ref b)) = prev {
                    self.undo_inline_bytes = self.undo_inline_bytes.saturating_sub(b.len());
                    self.inline_bytes += b.len();
                }
                if cat {
                    self.catalog_write_count += 1;
                }
                entries.insert(key, prev);
            }
        }
        if entries.is_empty() && self.undo_log.is_empty() {
            self.spill = None;
        }
    }
    fn ensure_spill(&mut self) -> DbResult<&Arc<SpillHandle>> {
        if self.spill.is_none() {
            let dir = self.spill_dir.clone().unwrap_or_else(std::env::temp_dir);
            std::fs::create_dir_all(&dir).map_err(|e| {
                DbError::Storage(format!("create txn spill dir '{}': {e}", dir.display()))
            })?;
            let stem = format!("simpledb-tx-{}-{}", self.tx_id.simple(), short_id("", 8));
            let (tmp, path) = (
                dir.join(format!("{stem}.tmp")),
                dir.join(format!("{stem}.spill")),
            );
            let mut opts = OpenOptions::new();
            opts.create_new(true).read(true).write(true);
            #[cfg(unix)]
            opts.mode(0o600);
            let file = opts.open(&tmp).map_err(|e| {
                DbError::Storage(format!("open txn spill file '{}': {e}", tmp.display()))
            })?;
            file.try_lock().map_err(|e| {
                let _ = std::fs::remove_file(&tmp);
                DbError::Storage(format!("lock txn spill file: {e}"))
            })?;
            std::fs::rename(&tmp, &path).map_err(|e| {
                let _ = std::fs::remove_file(&tmp);
                DbError::Storage(format!("publish txn spill file: {e}"))
            })?;
            self.spill = Some(Arc::new(SpillHandle {
                path,
                file,
                buf: Mutex::new(SpillBuf {
                    flushed_pos: 0,
                    write_pos: 0,
                    pending: Vec::with_capacity(SPILL_CAP),
                }),
            }));
        }
        Ok(self.spill.as_ref().unwrap())
    }
    // BUG-60a: decrement inline_bytes/undo_inline_bytes incrementally so mid-spill I/O errors never desync accounting.
    fn spill_inline(&mut self) -> DbResult<()> {
        if self.inline_bytes() == 0 {
            return Ok(());
        }
        let h = self.ensure_spill()?.clone();
        for s in Arc::make_mut(&mut self.entries).values_mut() {
            if let WriteSlot::Inline(Some(ref b)) = *s {
                let sz = b.len();
                let (offset, len) = h.append(b)?;
                *s = WriteSlot::Spilled { offset, len };
                self.inline_bytes = self.inline_bytes.saturating_sub(sz);
            }
        }
        for (_, prev) in &mut self.undo_log {
            if let Some(s) = prev.as_mut()
                && let WriteSlot::Inline(Some(ref b)) = *s
            {
                let sz = b.len();
                let (offset, len) = h.append(b)?;
                *s = WriteSlot::Spilled { offset, len };
                self.undo_inline_bytes = self.undo_inline_bytes.saturating_sub(sz);
            }
        }
        Ok(())
    }
    pub fn approx_memory_bytes(&self) -> usize {
        self.inline_bytes()
            + self.entries.len().saturating_mul(64)
            + self.undo_log.len().saturating_mul(48)
    }
    pub fn insert(&mut self, key: Bytes, val: Option<Bytes>) -> DbResult<()> {
        let slot = match val {
            None => WriteSlot::Inline(None),
            Some(b)
                if self.spill.is_some()
                    || self.inline_bytes() + b.len() > self.spill_threshold_bytes =>
            {
                self.spill_inline()?;
                let (offset, len) = self.ensure_spill()?.append(&b)?;
                WriteSlot::Spilled { offset, len }
            }
            Some(b) => {
                self.inline_bytes += b.len();
                WriteSlot::Inline(Some(b))
            }
        };
        let cat = is_cat_key(&key);
        let prev = Arc::make_mut(&mut self.entries).insert(key.clone(), slot);
        if prev.is_none() && cat {
            self.catalog_write_count += 1;
        }
        if let Some(WriteSlot::Inline(Some(ref ob))) = prev {
            self.inline_bytes = self.inline_bytes.saturating_sub(ob.len());
            self.undo_inline_bytes += ob.len();
        }
        self.undo_log.push((key, prev));
        Ok(())
    }
    pub(crate) fn read_slot(&self, s: &WriteSlot) -> DbResult<Option<Bytes>> {
        resolve_slot_with(self.spill.as_ref(), s)
    }
    pub(crate) fn range_raw(
        &self,
        s: &[u8],
        e: &[u8],
    ) -> std::collections::btree_map::Range<'_, Bytes, WriteSlot> {
        self.entries
            .range::<[u8], _>((Bound::Included(s), Bound::Excluded(e)))
    }
    pub fn get(&self, key: &[u8]) -> DbResult<Option<Option<Bytes>>> {
        self.entries.get(key).map(|s| self.read_slot(s)).transpose()
    }
    pub fn range_resolved(&self, s: &[u8], e: &[u8]) -> DbResult<Vec<(Bytes, Option<Bytes>)>> {
        if s >= e || self.entries.is_empty() {
            return Ok(Vec::new());
        }
        self.range_raw(s, e)
            .map(|(k, v)| Ok((k.clone(), self.read_slot(v)?)))
            .collect()
    }
    pub fn into_write_ops(&self) -> DbResult<Vec<WriteOp>> {
        self.entries
            .iter()
            .map(|(k, s)| {
                Ok(match self.read_slot(s)? {
                    Some(value) => WriteOp::Put {
                        key: k.clone(),
                        value,
                    },
                    None => WriteOp::Delete { key: k.clone() },
                })
            })
            .collect()
    }
    pub fn into_write_op_stream(self) -> WriteOpStream {
        let entries = Arc::try_unwrap(self.entries).unwrap_or_else(|a| (*a).clone());
        Box::new(SpilledWriteOpIter {
            entries: entries.into_iter(),
            spill: self.spill,
        })
    }
    pub fn clone_snapshot(&self) -> Self {
        Self {
            tx_id: self.tx_id,
            entries: Arc::clone(&self.entries),
            undo_log: Vec::new(),
            inline_bytes: self.inline_bytes,
            undo_inline_bytes: 0,
            catalog_write_count: self.catalog_write_count,
            spill_threshold_bytes: usize::MAX / 2,
            spill_dir: None,
            spill: self.spill.clone(),
        }
    }
}
struct SpilledWriteOpIter {
    entries: std::collections::btree_map::IntoIter<Bytes, WriteSlot>,
    spill: Option<Arc<SpillHandle>>,
}
impl Iterator for SpilledWriteOpIter {
    type Item = DbResult<WriteOp>;
    fn next(&mut self) -> Option<Self::Item> {
        let (key, slot) = self.entries.next()?;
        Some(
            resolve_slot_with(self.spill.as_ref(), &slot).map(|v| match v {
                Some(value) => WriteOp::Put { key, value },
                None => WriteOp::Delete { key },
            }),
        )
    }
}
pub fn cleanup_orphan_spill_files(spill_dir: Option<&Path>) -> usize {
    let dir = spill_dir
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let Ok(rd) = std::fs::read_dir(&dir) else {
        return 0;
    };
    let mut removed = 0usize;
    for entry in rd.flatten() {
        let name = entry.file_name();
        let Some(ns) = name.to_str() else {
            continue;
        };
        // BUG-60c: clean both orphaned .spill files and crash-orphaned .tmp staging files.
        if !ns.starts_with("simpledb-tx-") || !(ns.ends_with(".spill") || ns.ends_with(".tmp")) {
            continue;
        }
        let path = entry.path();
        if let Ok(file) = OpenOptions::new().read(true).write(true).open(&path)
            && file.try_lock().is_ok()
        {
            #[cfg(unix)]
            {
                if std::fs::remove_file(&path).is_ok() {
                    removed += 1;
                }
                drop(file);
            }
            #[cfg(not(unix))]
            {
                drop(file);
                if std::fs::remove_file(&path).is_ok() {
                    removed += 1;
                }
            }
        }
    }
    removed
}
