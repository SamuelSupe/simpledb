use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::Mutex;
use simpledb_common::{DbError, DbResult, TxId, short_id};
use simpledb_storage::WriteOp;

#[cfg(unix)]
use std::os::unix::fs::{FileExt, OpenOptionsExt};

const SPILL_WRITE_BUF_CAP: usize = 64 * 1024;

#[derive(Debug, Clone)]
enum WriteSlot { Inline(Option<Bytes>), Spilled { offset: u64, len: u32 } }

#[derive(Debug)]
struct SpillBuf { flushed_pos: u64, write_pos: u64, pending: Vec<u8> }

#[derive(Debug)]
struct SpillHandle { path: PathBuf, file: File, buf: Mutex<SpillBuf> }
impl Drop for SpillHandle { fn drop(&mut self) { let _ = std::fs::remove_file(&self.path); } }

impl SpillHandle {
    fn write_raw_at(&self, data: &[u8], offset: u64) -> DbResult<()> {
        #[cfg(unix)]
        self.file.write_all_at(data, offset).map_err(|e| DbError::Storage(format!("write txn spill file: {e}")))?;
        #[cfg(not(unix))]
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut f = &self.file;
            f.seek(SeekFrom::Start(offset)).and_then(|_| f.write_all(data)).map_err(|e| DbError::Storage(format!("write txn spill file: {e}")))?;
        }
        Ok(())
    }

    fn flush_locked(&self, st: &mut SpillBuf) -> DbResult<()> {
        if st.pending.is_empty() { return Ok(()); }
        self.write_raw_at(&st.pending, st.flushed_pos)?;
        st.flushed_pos += st.pending.len() as u64;
        st.pending.clear();
        Ok(())
    }

    fn append(&self, data: &[u8]) -> DbResult<(u64, u32)> {
        let len = u32::try_from(data.len()).map_err(|_| DbError::Storage("single staged value exceeds 4 GiB spill limit".into()))?;
        let mut st = self.buf.lock();
        let offset = st.write_pos;
        if data.len() >= SPILL_WRITE_BUF_CAP {
            self.flush_locked(&mut st)?;
            self.write_raw_at(data, st.flushed_pos)?;
            st.flushed_pos += data.len() as u64;
        } else {
            if st.pending.len() + data.len() > SPILL_WRITE_BUF_CAP { self.flush_locked(&mut st)?; }
            st.pending.extend_from_slice(data);
        }
        st.write_pos += data.len() as u64;
        Ok((offset, len))
    }

    fn read_at(&self, offset: u64, len: u32) -> DbResult<Bytes> {
        let (ulen, end) = (len as usize, offset + len as u64);
        {
            let mut st = self.buf.lock();
            if offset >= st.flushed_pos && end <= st.flushed_pos + st.pending.len() as u64 {
                let rel = (offset - st.flushed_pos) as usize;
                return Ok(Bytes::copy_from_slice(&st.pending[rel..rel + ulen]));
            }
            if end > st.flushed_pos { self.flush_locked(&mut st)?; }
        }
        let mut out = vec![0u8; ulen];
        #[cfg(unix)]
        self.file.read_exact_at(&mut out, offset).map_err(|e| DbError::Storage(format!("read txn spill file at offset {offset}: {e}")))?;
        #[cfg(not(unix))]
        {
            use std::io::{Read, Seek, SeekFrom};
            let _g = self.buf.lock();
            let mut f = &self.file;
            f.seek(SeekFrom::Start(offset)).and_then(|_| f.read_exact(&mut out)).map_err(|e| DbError::Storage(format!("read txn spill file: {e}")))?;
        }
        Ok(Bytes::from(out))
    }
}

/// MVCC write buffer with O(1) savepoint / O(delta) rollback and O(1)-amortized 64 KiB buffered Spill-to-Disk.
#[derive(Debug)]
pub struct TxnWriteBuffer {
    tx_id: TxId,
    entries: BTreeMap<Bytes, WriteSlot>,
    undo_log: Vec<(Bytes, Option<WriteSlot>)>,
    inline_bytes: usize,
    undo_inline_bytes: usize,
    spill_threshold_bytes: usize,
    spill_dir: Option<PathBuf>,
    spill: Option<Arc<SpillHandle>>,
}

impl TxnWriteBuffer {
    pub fn new(tx_id: TxId, spill_threshold_bytes: usize, spill_dir: Option<PathBuf>) -> Self {
        Self { tx_id, entries: BTreeMap::new(), undo_log: Vec::new(), inline_bytes: 0, undo_inline_bytes: 0, spill_threshold_bytes: spill_threshold_bytes.max(1024), spill_dir, spill: None }
    }

    pub fn len(&self) -> usize { self.entries.len() }
    pub fn is_empty(&self) -> bool { self.entries.is_empty() }
    pub fn inline_bytes(&self) -> usize { self.inline_bytes + self.undo_inline_bytes }
    pub fn is_spilled(&self) -> bool { self.spill.is_some() }
    pub fn spill_file_path(&self) -> Option<&Path> { self.spill.as_ref().map(|h| h.path.as_path()) }
    pub fn contains_key(&self, key: &[u8]) -> bool { self.entries.contains_key(key) }
    pub fn savepoint(&self) -> usize { self.undo_log.len() }

    pub fn rollback_to(&mut self, sp: usize) {
        while self.undo_log.len() > sp {
            let Some((key, prev_slot)) = self.undo_log.pop() else { break; };
            if let Some(WriteSlot::Inline(Some(ref b))) = self.entries.remove(&key) { self.inline_bytes = self.inline_bytes.saturating_sub(b.len()); }
            if let Some(prev) = prev_slot {
                if let WriteSlot::Inline(Some(ref b)) = prev {
                    self.undo_inline_bytes = self.undo_inline_bytes.saturating_sub(b.len());
                    self.inline_bytes += b.len();
                }
                self.entries.insert(key, prev);
            }
        }
    }

    pub fn clear(&mut self) { self.entries.clear(); self.undo_log.clear(); self.inline_bytes = 0; self.undo_inline_bytes = 0; self.spill = None; }

    fn ensure_spill_handle(&mut self) -> DbResult<&Arc<SpillHandle>> {
        if self.spill.is_none() {
            let dir = self.spill_dir.clone().unwrap_or_else(std::env::temp_dir);
            std::fs::create_dir_all(&dir).map_err(|e| DbError::Storage(format!("create txn spill dir '{}': {e}", dir.display())))?;
            let path = dir.join(format!("simpledb-tx-{}-{}.spill", self.tx_id.simple(), short_id("", 8)));
            let mut opts = OpenOptions::new();
            opts.create_new(true).read(true).write(true);
            #[cfg(unix)]
            opts.mode(0o600);
            let file = opts.open(&path).map_err(|e| DbError::Storage(format!("open txn spill file '{}': {e}", path.display())))?;
            self.spill = Some(Arc::new(SpillHandle { path, file, buf: Mutex::new(SpillBuf { flushed_pos: 0, write_pos: 0, pending: Vec::with_capacity(SPILL_WRITE_BUF_CAP) }) }));
        }
        Ok(self.spill.as_ref().unwrap())
    }

    fn spill_existing_inline(&mut self) -> DbResult<()> {
        if self.inline_bytes + self.undo_inline_bytes == 0 { return Ok(()); }
        let h = self.ensure_spill_handle()?.clone();
        for slot in self.entries.values_mut() {
            if let WriteSlot::Inline(Some(ref b)) = *slot { let (offset, len) = h.append(b)?; *slot = WriteSlot::Spilled { offset, len }; }
        }
        for (_, prev) in &mut self.undo_log {
            if let Some(WriteSlot::Inline(Some(ref b))) = *prev { let (offset, len) = h.append(b)?; *prev = Some(WriteSlot::Spilled { offset, len }); }
        }
        self.inline_bytes = 0;
        self.undo_inline_bytes = 0;
        Ok(())
    }

    pub fn insert(&mut self, key: Bytes, val: Option<Bytes>) -> DbResult<()> {
        let new_slot = match val {
            None => WriteSlot::Inline(None),
            Some(b) => if self.spill.is_some() || self.inline_bytes + self.undo_inline_bytes + b.len() > self.spill_threshold_bytes {
                if self.inline_bytes + self.undo_inline_bytes > 0 { self.spill_existing_inline()?; }
                let (offset, len) = self.ensure_spill_handle()?.append(&b)?;
                WriteSlot::Spilled { offset, len }
            } else {
                self.inline_bytes += b.len();
                WriteSlot::Inline(Some(b))
            },
        };
        let prev = self.entries.insert(key.clone(), new_slot);
        if let Some(WriteSlot::Inline(Some(ref old_b))) = prev {
            self.inline_bytes = self.inline_bytes.saturating_sub(old_b.len());
            self.undo_inline_bytes += old_b.len();
        }
        self.undo_log.push((key, prev));
        Ok(())
    }

    fn read_slot(&self, slot: &WriteSlot) -> DbResult<Option<Bytes>> {
        match slot {
            WriteSlot::Inline(opt) => Ok(opt.clone()),
            WriteSlot::Spilled { offset, len } => Ok(Some(self.spill.as_ref().ok_or_else(|| DbError::Storage("missing spill file handle".into()))?.read_at(*offset, *len)?)),
        }
    }

    pub fn get(&self, key: &[u8]) -> DbResult<Option<Option<Bytes>>> {
        match self.entries.get(key) { Some(slot) => Ok(Some(self.read_slot(slot)?)), None => Ok(None) }
    }

    pub fn range_resolved(&self, start: &[u8], end: &[u8]) -> DbResult<Vec<(Bytes, Option<Bytes>)>> {
        if start >= end || self.entries.is_empty() { return Ok(Vec::new()); }
        self.entries.range::<[u8], _>((Bound::Included(start), Bound::Excluded(end))).map(|(k, s)| Ok((k.clone(), self.read_slot(s)?))).collect()
    }

    pub fn into_write_ops(&self) -> DbResult<Vec<WriteOp>> {
        self.entries.iter().map(|(k, s)| Ok(match self.read_slot(s)? {
            Some(value) => WriteOp::Put { key: k.clone(), value },
            None => WriteOp::Delete { key: k.clone() },
        })).collect()
    }

    pub fn clone_snapshot(&self) -> Self {
        Self { tx_id: self.tx_id, entries: self.entries.clone(), undo_log: Vec::new(), inline_bytes: self.inline_bytes, undo_inline_bytes: 0, spill_threshold_bytes: usize::MAX / 2, spill_dir: None, spill: self.spill.clone() }
    }
}
