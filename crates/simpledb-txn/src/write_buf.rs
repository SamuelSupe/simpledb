use bytes::Bytes;
use parking_lot::Mutex;
use simpledb_common::codec::{NS_TENANT, TENANT_NS_CATALOG};
use simpledb_common::{DbError, DbResult, TxId, short_id};
use simpledb_storage::{WriteOp, WriteOpStream};
use std::collections::{BTreeMap, btree_map};
use std::fs::{File, OpenOptions};
use std::ops::Bound;
#[cfg(unix)]
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[inline]
fn is_cat(k: &[u8]) -> usize {
    usize::from(k.len() > 9 && k[0] == NS_TENANT && k[9] == TENANT_NS_CATALOG)
}
#[inline]
fn ilen(s: &WriteSlot) -> usize {
    match s {
        WriteSlot::Inline(Some(b)) => b.len(),
        _ => 0,
    }
}
fn serr(op: &str, e: impl std::fmt::Display) -> DbError {
    DbError::Storage(format!("{op}: {e}"))
}
#[cfg(not(unix))]
fn seek_io<T>(
    f: &File,
    off: u64,
    op: &str,
    act: impl FnOnce(&mut &File) -> std::io::Result<T>,
) -> DbResult<T> {
    use std::io::{Seek, SeekFrom};
    let mut rf = f;
    rf.seek(SeekFrom::Start(off))
        .and_then(|_| act(&mut rf))
        .map_err(|e| serr(op, e))
}

#[derive(Debug, Clone)]
pub(crate) enum WriteSlot {
    Inline(Option<Bytes>),
    Spilled { offset: u64, len: u32 },
}

#[derive(Debug)]
struct SpillHandle {
    path: PathBuf,
    file: File,
    pos: Mutex<u64>,
}
impl Drop for SpillHandle {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}
impl SpillHandle {
    fn append(&self, data: &[u8]) -> DbResult<(u64, u32)> {
        let len = u32::try_from(data.len()).map_err(|_| {
            DbError::Storage("single staged value exceeds 4 GiB spill limit".into())
        })?;
        let mut pos = self.pos.lock();
        let off = *pos;
        #[cfg(unix)]
        self.file
            .write_all_at(data, off)
            .map_err(|e| serr("write txn spill file", e))?;
        #[cfg(not(unix))]
        {
            use std::io::Write;
            seek_io(&self.file, off, "write txn spill file", |f| {
                f.write_all(data)
            })?;
        }
        *pos += data.len() as u64;
        Ok((off, len))
    }
    fn read_at(&self, off: u64, len: u32) -> DbResult<Bytes> {
        let mut out = vec![0u8; len as usize];
        #[cfg(unix)]
        self.file
            .read_exact_at(&mut out, off)
            .map_err(|e| serr("read txn spill file", e))?;
        #[cfg(not(unix))]
        {
            use std::io::Read;
            let _g = self.pos.lock();
            seek_io(&self.file, off, "read txn spill file", |f| {
                f.read_exact(&mut out)
            })?;
        }
        Ok(Bytes::from(out))
    }
}

fn resolve_slot(spill: Option<&SpillHandle>, s: &WriteSlot) -> DbResult<Option<Bytes>> {
    match s {
        WriteSlot::Inline(o) => Ok(o.clone()),
        WriteSlot::Spilled { offset, len } => Ok(Some(
            spill
                .ok_or_else(|| DbError::Storage("missing spill file handle".into()))?
                .read_at(*offset, *len)?,
        )),
    }
}
fn resolve_op(spill: Option<&SpillHandle>, key: Bytes, s: &WriteSlot) -> DbResult<WriteOp> {
    Ok(match resolve_slot(spill, s)? {
        Some(value) => WriteOp::Put { key, value },
        None => WriteOp::Delete { key },
    })
}

macro_rules! wb_fns {
    ($s:ident;) => {};
    ($s:ident; static $v:vis fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        $v fn $n($($a: $t),*) -> $r { $b }
        wb_fns!($s; $($rest)*);
    };
    ($s:ident; mut $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        #[allow(clippy::possible_missing_else)] $v fn $n(&mut $s $(, $a: $t)*) $(-> $r)? { $b }
        wb_fns!($s; $($rest)*);
    };
    ($s:ident; own $v:vis fn $n:ident() -> $r:ty => $b:expr; $($rest:tt)*) => {
        $v fn $n($s) -> $r { $b }
        wb_fns!($s; $($rest)*);
    };
    ($s:ident; $v:vis fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        $v fn $n(&$s $(, $a: $t)*) -> $r { $b }
        wb_fns!($s; $($rest)*);
    };
}

#[derive(Debug, Default)]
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
    wb_fns! { self;
        static pub fn new(tx_id: TxId, spill_threshold_bytes: usize, spill_dir: Option<PathBuf>) -> Self => Self { tx_id, spill_threshold_bytes: spill_threshold_bytes.max(1024), spill_dir, ..Default::default() };
        pub fn len() -> usize => self.entries.len();
        pub fn is_empty() -> bool => self.entries.is_empty();
        pub fn catalog_write_count() -> usize => self.catalog_write_count;
        pub fn inline_bytes() -> usize => self.inline_bytes + self.undo_inline_bytes;
        pub fn is_spilled() -> bool => self.spill.is_some();
        pub fn spill_file_path() -> Option<&Path> => self.spill.as_ref().map(|h| h.path.as_path());
        pub fn contains_key(key: &[u8]) -> bool => self.entries.contains_key(key);
        pub fn savepoint() -> usize => self.undo_log.len();
        pub fn approx_memory_bytes() -> usize => self.inline_bytes() + self.entries.len().saturating_mul(64) + self.undo_log.len().saturating_mul(48);
        pub(crate) fn read_slot(s: &WriteSlot) -> DbResult<Option<Bytes>> => resolve_slot(self.spill.as_deref(), s);
        pub(crate) fn range_raw(s: &[u8], e: &[u8]) -> btree_map::Range<'_, Bytes, WriteSlot> => self.entries.range::<[u8], _>((Bound::Included(s), Bound::Excluded(e)));
        pub fn get(key: &[u8]) -> DbResult<Option<Option<Bytes>>> => self.entries.get(key).map(|s| self.read_slot(s)).transpose();
        pub fn range_resolved(s: &[u8], e: &[u8]) -> DbResult<Vec<(Bytes, Option<Bytes>)>> => if s >= e || self.entries.is_empty() { Ok(Vec::new()) } else { self.range_raw(s, e).map(|(k, v)| Ok((k.clone(), self.read_slot(v)?))).collect() };
        pub fn into_write_ops() -> DbResult<Vec<WriteOp>> => self.entries.iter().map(|(k, s)| resolve_op(self.spill.as_deref(), k.clone(), s)).collect();
        own pub fn into_write_op_stream() -> WriteOpStream => { let e = Arc::try_unwrap(self.entries).unwrap_or_else(|a| (*a).clone()); let sp = self.spill; Box::new(e.into_iter().map(move |(k, s)| resolve_op(sp.as_deref(), k, &s))) };
        pub fn clone_snapshot() -> Self => Self { tx_id: self.tx_id, entries: Arc::clone(&self.entries), inline_bytes: self.inline_bytes, catalog_write_count: self.catalog_write_count, spill_threshold_bytes: usize::MAX / 2, spill: self.spill.clone(), ..Default::default() };
        mut pub fn clear() => { let dir = self.spill_dir.take(); *self = Self::new(self.tx_id, self.spill_threshold_bytes, dir); };
        mut pub fn rollback_to(sp: usize) => { let entries = Arc::make_mut(&mut self.entries); while self.undo_log.len() > sp { let (k, prev) = self.undo_log.pop().unwrap(); let cat = is_cat(&k); if let Some(rem) = entries.remove(&k) { self.inline_bytes = self.inline_bytes.saturating_sub(ilen(&rem)); self.catalog_write_count = self.catalog_write_count.saturating_sub(cat); } if let Some(p) = prev { let n = ilen(&p); self.undo_inline_bytes = self.undo_inline_bytes.saturating_sub(n); self.inline_bytes += n; self.catalog_write_count += cat; entries.insert(k, p); } } if entries.is_empty() && self.undo_log.is_empty() { self.spill = None; } };
        // BUG-60a: decrement inline_bytes/undo_inline_bytes incrementally per spilled slot.
        mut fn spill_inline() -> DbResult<()> => { if self.inline_bytes() == 0 { return Ok(()); } let h = self.ensure_spill()?.clone(); let one = |s: &mut WriteSlot, c: &mut usize| -> DbResult<()> { if let WriteSlot::Inline(Some(ref b)) = *s { let (sz, (offset, len)) = (b.len(), h.append(b)?); *s = WriteSlot::Spilled { offset, len }; *c = c.saturating_sub(sz); } Ok(()) }; for s in Arc::make_mut(&mut self.entries).values_mut() { one(s, &mut self.inline_bytes)?; } for s in self.undo_log.iter_mut().filter_map(|(_, p)| p.as_mut()) { one(s, &mut self.undo_inline_bytes)?; } Ok(()) };
    }
    fn ensure_spill(&mut self) -> DbResult<&Arc<SpillHandle>> {
        if self.spill.is_none() {
            let dir = self.spill_dir.clone().unwrap_or_else(std::env::temp_dir);
            std::fs::create_dir_all(&dir).map_err(|e| serr("create txn spill dir", e))?;
            let stem = format!("simpledb-tx-{}-{}", self.tx_id.simple(), short_id("", 8));
            let (tmp, path) = (
                dir.join(format!("{stem}.tmp")),
                dir.join(format!("{stem}.spill")),
            );
            let mut opts = OpenOptions::new();
            opts.create_new(true).read(true).write(true);
            #[cfg(unix)]
            opts.mode(0o600);
            let file = opts
                .open(&tmp)
                .map_err(|e| serr("open txn spill file", e))?;
            let rm_err = |op, e: String| {
                let _ = std::fs::remove_file(&tmp);
                serr(op, e)
            };
            file.try_lock()
                .map_err(|e| rm_err("lock txn spill file", e.to_string()))?;
            std::fs::rename(&tmp, &path)
                .map_err(|e| rm_err("publish txn spill file", e.to_string()))?;
            self.spill = Some(Arc::new(SpillHandle {
                path,
                file,
                pos: Mutex::new(0),
            }));
        }
        Ok(self.spill.as_ref().unwrap())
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
        let cat = is_cat(&key);
        let prev = Arc::make_mut(&mut self.entries).insert(key.clone(), slot);
        if prev.is_none() {
            self.catalog_write_count += cat;
        } else if let Some(ref p) = prev {
            let n = ilen(p);
            self.inline_bytes = self.inline_bytes.saturating_sub(n);
            self.undo_inline_bytes += n;
        }
        self.undo_log.push((key, prev));
        Ok(())
    }
}

pub fn cleanup_orphan_spill_files(spill_dir: Option<&Path>) -> usize {
    let dir = spill_dir
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let Ok(rd) = std::fs::read_dir(&dir) else {
        return 0;
    };
    let mut removed = 0;
    for entry in rd.flatten() {
        // BUG-60c: clean both orphaned .spill and crash-orphaned .tmp staging files.
        let (path, name) = (entry.path(), entry.file_name());
        if let Some(ns) = name.to_str()
            && ns.starts_with("simpledb-tx-")
            && (ns.ends_with(".spill") || ns.ends_with(".tmp"))
            && let Ok(file) = OpenOptions::new().read(true).write(true).open(&path)
            && file.try_lock().is_ok()
        {
            #[cfg(not(unix))]
            drop(file);
            removed += usize::from(std::fs::remove_file(&path).is_ok());
        }
    }
    removed
}
