//! Bounded append journal for an exclusively mounted, single-primary local volume.
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, IoSlice, Seek, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use crate::wal::wal_path;
use bytes::Bytes;

const OBJECTS: &str = ".simpledb-wal-objects-v2";
const PREVIEW_OBJECTS: &str = ".simpledb-wal-objects-v1";
const TRANSITION: &str = ".simpledb-wal-transition-v1";
mod frame;
use frame::{FOOTER, FrameRef, HEADER, footer, header, invalid};
const WINDOW: u64 = 8 << 20;
const MAX_FRAMES: usize = 2048;
const PACK_PREFIX: &str = ".smdb_pack_";
struct Pack {
    path: PathBuf,
    first: u64,
    frames: Vec<FrameRef>,
    modified: Option<u64>,
}
impl Pack {
    fn last(&self) -> u64 {
        self.first + (self.frames.len() as u64 - 1)
    }
    fn read(&self, seq: u64) -> io::Result<Bytes> {
        self.frames[(seq - self.first) as usize].read(&mut File::open(&self.path)?)
    }
}
fn modified(file: &File) -> io::Result<Option<u64>> {
    Ok(file
        .metadata()?
        .modified()?
        .duration_since(SystemTime::UNIX_EPOCH)
        .ok()
        .map(|d| d.as_secs()))
}

pub(crate) struct LocalWal {
    root: PathBuf,
    volume_lock: File,
    log: File,
    entries: BTreeMap<u64, Bytes>,
    packs: BTreeMap<u64, Pack>,
    length: u64,
    failed: bool,
}

fn active_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(rustix::fs::OFlags::DSYNC.bits() as i32);
    }
    options
}

impl LocalWal {
    // The active journal occupies the old wal/ directory name. An old writer cannot
    // publish a WAL object here before the offline conversion completes.
    pub(crate) fn marked(root: &Path) -> io::Result<bool> {
        Ok(root.join(OBJECTS).try_exists()? || root.join(PREVIEW_OBJECTS).try_exists()?)
    }

    pub(crate) fn open(root: &Path) -> io::Result<Self> {
        if !root.is_dir() {
            let absolute = std::path::absolute(root)?;
            let missing: Vec<_> = absolute.ancestors().take_while(|p| !p.is_dir()).collect();
            fs::create_dir_all(&absolute)?;
            for path in missing.into_iter().rev() {
                if let Some(parent) = path.parent() {
                    File::open(parent)?.sync_all()?;
                }
            }
        }
        let lock = File::open(root)?;
        lock.try_lock().map_err(|e| {
            io::Error::other(format!("append WAL requires an exclusive volume: {e}"))
        })?;
        Self::open_locked(root, lock)
    }

    fn open_locked(root: &Path, lock: File) -> io::Result<Self> {
        let objects = root.join(OBJECTS);
        let path = root.join("wal");
        let transition = root.join(TRANSITION);
        if root.join(PREVIEW_OBJECTS).try_exists()? {
            if objects.try_exists()? {
                return Err(invalid("conflicting append WAL volume formats"));
            }
            fs::rename(root.join(PREVIEW_OBJECTS), &objects)?;
            lock.sync_all()?;
        }
        if !objects.try_exists()? {
            if path.try_exists()? && !path.is_dir() {
                return Err(invalid("unexpected wal file without object directory"));
            }
            // Epoch-named histories use etcd as the authority for choosing WAL objects.
            // Opening them with the private object coordinator could select another history.
            for dir in [root.join("manifest"), path.clone()] {
                if dir.is_dir() {
                    for entry in fs::read_dir(&dir)? {
                        let entry = entry?;
                        let name = entry.file_name();
                        let name = name.to_string_lossy();
                        if crate::manifest::parse_epoch_manifest_path(&name).is_some()
                            || crate::wal::parse_epoch_wal_path(&name).is_some()
                        {
                            return Err(invalid(
                                "append WAL cannot import an epoch-indexed volume",
                            ));
                        }
                    }
                }
            }
            let pending = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&transition)?;
            if pending.metadata()?.len() != 0 {
                return Err(invalid("nonempty WAL transition file"));
            }
            pending.sync_all()?;
            lock.sync_all()?;
            if path.is_dir() {
                fs::rename(&path, &objects)?;
            } else {
                fs::create_dir(&objects)?;
            }
            lock.sync_all()?;
        }
        if !path.try_exists()? {
            // Only an interrupted format transition may legitimately lack an active file.
            fs::rename(&transition, &path)?;
            lock.sync_all()?;
        }
        let log = active_options().open(path)?;
        log.sync_all()?;
        // A process crash can leave completed renames visible before their directory sync.
        lock.sync_all()?;
        let mut this = Self {
            root: root.to_owned(),
            volume_lock: lock,
            log,
            entries: BTreeMap::new(),
            packs: BTreeMap::new(),
            length: 0,
            failed: false,
        };
        this.recover()?;
        Ok(this)
    }

    fn pack_for(&self, seq: u64) -> Option<&Pack> {
        self.packs
            .range(..=seq)
            .next_back()
            .map(|(_, p)| p)
            .filter(|p| seq <= p.last())
    }

    fn recover(&mut self) -> io::Result<()> {
        let dir = self.root.join(OBJECTS);
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let Some(range) = name.strip_prefix(PACK_PREFIX) else {
                continue;
            };
            let (first, last) = range
                .split_once('_')
                .ok_or_else(|| invalid("sealed WAL filename"))?;
            let first: u64 = first
                .parse()
                .map_err(|_| invalid("sealed WAL first sequence"))?;
            let last: u64 = last
                .parse()
                .map_err(|_| invalid("sealed WAL last sequence"))?;
            if last < first
                || self
                    .packs
                    .range(..=last)
                    .next_back()
                    .is_some_and(|(_, p)| p.last() >= first)
            {
                return Err(invalid("overlapping sealed WAL files"));
            }
            let path = entry.path();
            let mut file = File::open(&path)?;
            let mut frames = Vec::new();
            let (good, _) = frame::scan(&mut file, |seq, index, bytes| {
                if first.checked_add(frames.len() as u64) != Some(seq) {
                    return Err(invalid("sealed WAL sequence"));
                }
                let old = self.object_path(seq);
                if old.try_exists()? && fs::read(old)? != bytes.as_ref() {
                    return Err(invalid("conflicting legacy WAL object"));
                }
                frames.push(index);
                Ok(())
            })?;
            if good != file.metadata()?.len()
                || frames.is_empty()
                || first.checked_add(frames.len() as u64 - 1) != Some(last)
            {
                return Err(invalid("incomplete sealed WAL file"));
            }
            self.packs.insert(
                first,
                Pack {
                    path,
                    first,
                    frames,
                    modified: modified(&file)?,
                },
            );
        }
        let entries = &mut self.entries;
        let (good, tail) = frame::scan(&mut self.log, |seq, _, data| {
            entries.insert(seq, data);
            Ok(())
        })?;
        if good != self.log.metadata()?.len() {
            if let (Some((&first, _)), Some((&last, _))) = (
                self.entries.first_key_value(),
                self.entries.last_key_value(),
            ) && self
                .packs
                .range(..=last)
                .next_back()
                .is_some_and(|(_, p)| p.last() >= first)
            {
                return Err(invalid("torn active WAL overlaps sealed WAL"));
            }
            if let Some(seq) = tail
                && (self.object_path(seq).try_exists()? || self.pack_for(seq).is_some())
            {
                return Err(invalid("torn WAL frame with an already published copy"));
            }
            self.log.set_len(good)?;
            self.log.sync_all()?;
        }
        self.length = good;
        if self.entries.is_empty() {
            self.log.rewind()?;
            return Ok(());
        }
        let first = *self.entries.first_key_value().unwrap().0;
        let last = *self.entries.last_key_value().unwrap().0;
        if let Some((_, pack)) = self
            .packs
            .range(..=last)
            .next_back()
            .filter(|(_, p)| p.last() >= first)
        {
            // A crash after linking the sealed inode but before replacing the active name.
            if pack.first != first || pack.last() != last {
                return Err(invalid("partially overlapping active WAL"));
            }
            for (&seq, data) in &self.entries {
                if pack.read(seq)? != *data {
                    return Err(invalid("conflicting active and sealed WAL"));
                }
            }
            // The interrupted writer may have died immediately after hard_link.
            File::open(&dir)?.sync_all()?;
            return self.replace_active();
        }
        // A pre-release journal may have created temporary compatibility copies. A valid
        // conflicting legacy object is ambiguous; an incomplete copy has its redo here.
        for (&seq, data) in &self.entries {
            let path = self.object_path(seq);
            if path.try_exists()? {
                let old = fs::read(&path)?;
                if old != data.as_ref() {
                    if crate::wal::WalSegment::decode(&old).is_ok() {
                        return Err(invalid("conflicting legacy WAL object"));
                    }
                    fs::remove_file(path)?;
                }
            }
        }
        self.seal()
    }

    fn replace_active(&mut self) -> io::Result<()> {
        let tmp = self.root.join(".smdb_tmp_next_wal");
        let next = active_options().create(true).truncate(true).open(&tmp)?;
        next.sync_all()?;
        fs::rename(tmp, self.root.join("wal"))?;
        self.volume_lock.sync_all()?;
        self.log = next;
        self.entries.clear();
        self.length = 0;
        Ok(())
    }

    fn seal(&mut self) -> io::Result<()> {
        let Some((&first, _)) = self.entries.first_key_value() else {
            return Ok(());
        };
        let last = *self.entries.last_key_value().unwrap().0;
        let dir = self.root.join(OBJECTS);
        let path = dir.join(format!("{PACK_PREFIX}{first:020}_{last:020}"));
        // Keep the durable active inode reachable until the sealed name itself is synced.
        fs::hard_link(self.root.join("wal"), &path)?;
        File::open(&dir)?.sync_all()?;
        let mut offset = 0;
        let frames = self
            .entries
            .values()
            .map(|v| {
                let index = FrameRef {
                    offset: offset + HEADER as u64,
                    size: v.len(),
                    crc: crc32fast::hash(v),
                };
                offset += (HEADER + v.len() + FOOTER) as u64;
                index
            })
            .collect();
        self.packs.insert(
            first,
            Pack {
                path,
                first,
                frames,
                modified: modified(&self.log)?,
            },
        );
        self.replace_active()
    }

    fn object_path(&self, seq: u64) -> PathBuf {
        self.root.join(OBJECTS).join(format!("{seq:020}.wal"))
    }

    pub(crate) fn get(&self, seq: u64) -> io::Result<Option<Bytes>> {
        if let Some(bytes) = self.entries.get(&seq) {
            return Ok(Some(bytes.clone()));
        }
        if let Some(pack) = self.pack_for(seq) {
            return pack.read(seq).map(Some);
        }
        match fs::read(self.object_path(seq)) {
            Ok(bytes) => Ok(Some(Bytes::from(bytes))),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub(crate) fn list(&self) -> io::Result<Vec<(String, Option<u64>)>> {
        let mut out = Vec::new();
        for item in fs::read_dir(self.root.join(OBJECTS))? {
            let item = item?;
            if item.file_type()?.is_file() {
                let name = item.file_name();
                let name = name.to_string_lossy();
                if name.starts_with(".smdb_tmp_") || name.starts_with(PACK_PREFIX) {
                    continue;
                }
                if crate::wal::parse_wal_seq(&name).is_some_and(|seq| {
                    self.entries.contains_key(&seq) || self.pack_for(seq).is_some()
                }) {
                    continue;
                }
                let time = item
                    .metadata()?
                    .modified()?
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .ok()
                    .map(|d| d.as_secs());
                out.push((format!("wal/{name}"), time));
            }
        }
        for p in self.packs.values() {
            out.extend((p.first..=p.last()).map(|s| (wal_path(s), p.modified)));
        }
        // The youngest frame's timestamp conservatively bounds the age of the whole journal.
        let newest = self
            .log
            .metadata()?
            .modified()?
            .duration_since(SystemTime::UNIX_EPOCH)
            .ok()
            .map(|d| d.as_secs());
        out.extend(self.entries.keys().map(|&s| (wal_path(s), newest)));
        out.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    pub(crate) fn append(&mut self, seq: u64, epoch: u64, data: Bytes) -> io::Result<bool> {
        if self.failed {
            return Err(io::Error::other("append WAL requires recovery"));
        }
        if self.entries.contains_key(&seq)
            || self.pack_for(seq).is_some()
            || self.object_path(seq).try_exists()?
        {
            return Ok(false);
        }
        self.failed = true;
        if self
            .entries
            .last_key_value()
            .is_some_and(|(&last, _)| last.checked_add(1) != Some(seq))
        {
            // Startup can backfill a checkpoint marker below a retained WAL suffix.
            // Separate the frames only after checking that the intervening history exists.
            let last = *self.entries.last_key_value().unwrap().0;
            if seq <= last {
                return Err(invalid("append WAL out of order"));
            }
            for missing in last + 1..seq {
                if self.pack_for(missing).is_none() && !self.object_path(missing).try_exists()? {
                    return Err(invalid("append WAL sequence gap"));
                }
            }
            self.seal()?;
        }
        if self.length >= WINDOW || self.entries.len() >= MAX_FRAMES {
            self.seal()?;
        }
        let h = header(seq, epoch, &data);
        let end = footer(&h);
        let mut parts = [IoSlice::new(&h), IoSlice::new(&data), IoSlice::new(&end)];
        let mut remaining = &mut parts[..];
        while !remaining.is_empty() {
            match self.log.write_vectored(remaining) {
                Ok(0) => return Err(io::Error::from(ErrorKind::WriteZero)),
                Ok(n) => IoSlice::advance_slices(&mut remaining, n),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        // On Linux the descriptor's O_DSYNC covers every successful byte count,
        // including the last byte of the completion marker on a short write.
        #[cfg(not(target_os = "linux"))]
        self.log.sync_data()?;
        self.length += (HEADER + data.len() + FOOTER) as u64;
        self.entries.insert(seq, data);
        self.failed = false;
        Ok(true)
    }

    fn unpack(&mut self, first: u64) -> io::Result<()> {
        let dir = self.root.join(OBJECTS);
        let mut staged = Vec::new();
        let pack = &self.packs[&first];
        let mut reader = File::open(&pack.path)?;
        for (i, index) in pack.frames.iter().enumerate() {
            let seq = first + i as u64;
            let bytes = index.read(&mut reader)?;
            let path = self.object_path(seq);
            if path.try_exists()? {
                if fs::read(&path)? != bytes.as_ref() {
                    return Err(invalid("conflicting legacy WAL object"));
                }
            } else {
                let tmp = dir.join(format!(".smdb_tmp_append_{seq}"));
                if tmp.try_exists()? {
                    fs::remove_file(&tmp)?;
                }
                let mut f = File::create_new(&tmp)?;
                f.write_all(&bytes)?;
                #[cfg(not(target_os = "linux"))]
                f.sync_all()?;
                staged.push((tmp, path));
            }
        }
        // Make all body data and directory entries durable before releasing the redo copy.
        let directory = File::open(dir)?;
        #[cfg(target_os = "linux")]
        rustix::fs::syncfs(&directory)?;
        for (tmp, path) in staged {
            fs::rename(tmp, path)?;
        }
        directory.sync_all()?;
        fs::remove_file(&pack.path)?;
        directory.sync_all()?;
        self.packs.remove(&first);
        Ok(())
    }
    pub(crate) fn prune(&mut self, through: u64) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("append WAL requires recovery"));
        }
        self.failed = true;
        let obsolete: Vec<_> = self
            .packs
            .values()
            .filter(|p| p.last() <= through)
            .map(|p| (p.first, p.path.clone()))
            .collect();
        if !obsolete.is_empty() {
            for (first, path) in obsolete {
                fs::remove_file(path)?;
                self.packs.remove(&first);
            }
            File::open(self.root.join(OBJECTS))?.sync_all()?;
        }
        self.failed = false;
        Ok(())
    }
    pub(crate) fn delete(&mut self, seq: u64) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("append WAL requires recovery"));
        }
        if self.entries.contains_key(&seq) {
            self.failed = true;
            self.seal()?;
            self.failed = false;
        }
        if let Some(pack) = self.pack_for(seq) {
            let first = pack.first;
            self.failed = true;
            self.unpack(first)?;
            self.failed = false;
        }
        match fs::remove_file(self.object_path(seq)) {
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }

    pub(crate) fn finish(root: &Path) -> io::Result<()> {
        let lock = File::open(root)?;
        lock.try_lock()
            .map_err(|e| io::Error::other(format!("stop the append primary before export: {e}")))?;
        lock.sync_all()?;
        if !Self::marked(root)? {
            return if root.join("wal").is_dir() {
                if root.join(TRANSITION).try_exists()? {
                    fs::remove_file(root.join(TRANSITION))?;
                }
                lock.sync_all()
            } else {
                Err(invalid("no local WAL volume"))
            };
        }
        let mut this = Self::open_locked(root, lock)?;
        while let Some((&first, _)) = this.packs.first_key_value() {
            this.unpack(first)?;
        }
        fs::rename(root.join("wal"), root.join(TRANSITION))?;
        this.volume_lock.sync_all()?;
        fs::rename(root.join(OBJECTS), root.join("wal"))?;
        this.volume_lock.sync_all()?;
        fs::remove_file(root.join(TRANSITION))?;
        this.volume_lock.sync_all()
    }
}

#[cfg(test)]
mod tests;
