use crate::prelude::*;
use crate::wal::{WalSegment, parse_epoch_wal_path, parse_wal_seq, wal_path};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, IoSlice, Seek, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

const OBJECTS: &str = ".simpledb-wal-objects-v2";
const PREVIEW: &str = ".simpledb-wal-objects-v1";
const TRANS: &str = ".simpledb-wal-transition-v1";
#[cfg(test)]
const TRANSITION: &str = TRANS;
const PACK_PFX: &str = ".smdb_pack_";
#[cfg(test)]
const PACK_PREFIX: &str = PACK_PFX;
const WINDOW: u64 = 8 << 20;
const MAX_FRAMES: usize = 2048;
mod frame;
use frame::{FOOTER, FrameRef, HEADER, footer, header};

def_struct! {
    struct Pack { path: PathBuf, first: u64, frames: Vec<FrameRef>, modified: Option<u64> }
    pub(crate) struct LocalWal {
        root: PathBuf, volume_lock: File, log: File, entries: BTreeMap<u64, B>,
        packs: BTreeMap<u64, Pack>, length: u64, failed: bool,
    }
}
impl Pack {
    def_fns! {
        fn last(&self) -> u64 { self.first + (self.frames.len() as u64 - 1) }
        fn read(&self, seq: u64) -> io::Result<B> { self.frames[(seq - self.first) as usize].read(&mut File::open(&self.path)?) }
    }
}
def_fns! {
    fn mtime(m: &fs::Metadata) -> io::Result<Option<u64>> { Ok(m.modified()?.duration_since(SystemTime::UNIX_EPOCH).ok().map(|d| d.as_secs())) }
    fn rm_opt(p: &Path) -> io::Result<bool> {
        match fs::remove_file(p) { Ok(()) => Ok(true), Err(e) if e.kind() == ErrorKind::NotFound => Ok(false), Err(e) => Err(e) }
    }
}
fn active_opts() -> OpenOptions {
    let mut o = OpenOptions::new();
    o.read(true).write(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        o.custom_flags(rustix::fs::OFlags::DSYNC.bits() as i32);
    }
    o
}
impl LocalWal {
    def_fns! {
        pub(crate) fn marked(root: &Path) -> io::Result<bool> { Ok(root.join(OBJECTS).try_exists()? || root.join(PREVIEW).try_exists()?) }
        fn check_ok(&self) -> io::Result<()> { bail_if!(self.failed, io::Error::other("append WAL requires recovery")); Ok(()) }
        fn pack_overlaps(&self, first: u64, last: u64) -> Option<&Pack> { self.packs.range(..=last).next_back().map(|(_, p)| p).filter(|p| p.last() >= first) }
        fn obj(&self, seq: u64) -> PathBuf { self.root.join(OBJECTS).join(format!("{seq:020}.wal")) }
        #[cfg(test)]
        fn object_path(&self, seq: u64) -> PathBuf { self.obj(seq) }
        pub(crate) fn get(&self, seq: u64) -> io::Result<Option<B>> {
            when!(let Some(b) = self.entries.get(&seq) => return Ok(Some(b.clone())));
            when!(let Some(p) = self.pack_overlaps(seq, seq) => return p.read(seq).map(Some));
            match fs::read(self.obj(seq)) { Ok(b) => Ok(Some(B::from(b))), Err(e) if e.kind() == ErrorKind::NotFound => Ok(None), Err(e) => Err(e) }
        }
        pub(crate) fn delete_pruned(&mut self, seqs: &[u64]) -> io::Result<usize> {
            self.check_ok()?;
            let mut del = 0usize;
            for &q in seqs {
                when!(!self.entries.contains_key(&q) && self.pack_overlaps(q, q).is_none() => del += usize::from(rm_opt(&self.obj(q))?));
            }
            Ok(del)
        }
        pub(crate) fn delete(&mut self, seq: u64) -> io::Result<()> {
            self.check_ok()?;
            when!(self.entries.contains_key(&seq) => self.guarded(Self::seal)?);
            when!(let Some(f) = self.pack_overlaps(seq, seq).map(|p| p.first) => self.guarded(|s| s.unpack(f))?);
            let _ = rm_opt(&self.obj(seq))?;
            Ok(())
        }
        pub(crate) fn prune(&mut self, through: u64) -> io::Result<()> {
            self.guarded(|s| {
                let obs: Vec<_> = s.packs.values().filter(|p| p.last() <= through).map(|p| (p.first, p.path.clone())).collect();
                ret_if!(obs.is_empty(), Ok(()));
                for (f, p) in obs { fs::remove_file(p)?; s.packs.remove(&f); }
                File::open(s.root.join(OBJECTS))?.sync_all()
            })
        }
    }
    fn guarded<T>(&mut self, f: impl FnOnce(&mut Self) -> io::Result<T>) -> io::Result<T> {
        self.check_ok()?;
        self.failed = true;
        let out = f(self)?;
        self.failed = false;
        Ok(out)
    }
    def_fns! {
    pub(crate) fn open(root: &Path) -> io::Result<Self> {
        if !root.is_dir() {
            let abs = std::path::absolute(root)?;
            let missing: Vec<_> = abs.ancestors().take_while(|p| !p.is_dir()).collect();
            fs::create_dir_all(&abs)?;
            for p in missing.into_iter().rev() {
                when!(let Some(par) = p.parent() => File::open(par)?.sync_all()?);
            }
        }
        let lock = File::open(root)?;
        lock.try_lock().map_err(|e| io::Error::other(format!("append WAL lock: {e}")))?;
        Self::open_locked(root, lock)
    }
    fn open_locked(root: &Path, lock: File) -> io::Result<Self> {
        let (objs, path, trans) = (root.join(OBJECTS), root.join("wal"), root.join(TRANS));
        if root.join(PREVIEW).try_exists()? {
            bail_if!(objs.try_exists()?, inv("conflicting append WAL volume formats"));
            fs::rename(root.join(PREVIEW), &objs)?; lock.sync_all()?;
        }
        if !objs.try_exists()? {
            bail_if!(path.try_exists()? && !path.is_dir(), inv("unexpected wal file"));
            for dir in [root.join("manifest"), path.clone()].into_iter().filter(|d| d.is_dir()) {
                for e in fs::read_dir(&dir)? {
                    let s = e?.file_name().to_string_lossy().into_owned();
                    let ep = crate::manifest::parse_epoch_manifest_path(&s).is_some()
                        || parse_epoch_wal_path(&s).is_some();
                    bail_if!(ep, inv("append WAL cannot import an epoch-indexed volume"));
                }
            }
            let p = OpenOptions::new().write(true).create(true).truncate(false).open(&trans)?;
            bail_if!(p.metadata()?.len() != 0, inv("nonempty WAL transition file"));
            p.sync_all()?; lock.sync_all()?;
            pick!(path.is_dir() => fs::rename(&path, &objs)? ; fs::create_dir(&objs)?);
            lock.sync_all()?;
        }
        when!(!path.try_exists()? => fs::rename(&trans, &path)?; lock.sync_all()?);
        let log = active_opts().open(path)?;
        log.sync_all()?; lock.sync_all()?;
        let mut s = Self {
            root: root.to_owned(), volume_lock: lock, log, entries: BTreeMap::new(),
            packs: BTreeMap::new(), length: 0, failed: false,
        };
        s.recover()?;
        Ok(s)
    }
    fn recover(&mut self) -> io::Result<()> {
        let dir = self.root.join(OBJECTS);
        for e in fs::read_dir(&dir)? {
            let e = e?;
            let n = e.file_name();
            let r = some_or!(n.to_string_lossy().strip_prefix(PACK_PFX).map(str::to_owned) => continue);
            let (f, l) = r.split_once('_').ok_or_else(|| inv("sealed WAL filename"))?;
            let first: u64 = f.parse().map_err(|_| inv("sealed WAL first sequence"))?;
            let last: u64 = l.parse().map_err(|_| inv("sealed WAL last sequence"))?;
            bail_if!(last < first || self.pack_overlaps(first, last).is_some(), inv("overlapping sealed WAL"));
            let (path, mut frames, mut file) = (e.path(), Vec::new(), File::open(e.path())?);
            let (good, _) = frame::scan(&mut file, |seq, idx, b| {
                bail_if!(first.checked_add(frames.len() as u64) != Some(seq), inv("sealed WAL seq"));
                let old = self.obj(seq);
                bail_if!(old.try_exists()? && fs::read(old)? != b.as_ref(), inv("conflicting legacy WAL"));
                frames.push(idx);
                Ok(())
            })?;
            let meta = file.metadata()?;
            let bad = good != meta.len() || frames.is_empty()
                || first.checked_add(frames.len() as u64 - 1) != Some(last);
            bail_if!(bad, inv("incomplete sealed WAL file"));
            self.packs.insert(first, Pack { path, first, frames, modified: mtime(&meta)? });
        }
        let entries = &mut self.entries;
        let (good, tail) = frame::scan(&mut self.log, |seq, _, data| { entries.insert(seq, data); Ok(()) })?;
        if good != self.log.metadata()?.len() {
            if let (Some((&f, _)), Some((&l, _))) =
                (self.entries.first_key_value(), self.entries.last_key_value())
            {
                bail_if!(self.pack_overlaps(f, l).is_some(), inv("torn active overlaps sealed"));
            }
            when!(let Some(seq) = tail, self.obj(seq).try_exists()? || self.pack_overlaps(seq, seq).is_some() =>
                return Err(inv("torn WAL frame already published")));
            self.log.set_len(good)?; self.log.sync_all()?;
        }
        self.length = good;
        ret_if!(self.entries.is_empty(), self.log.rewind());
        let (f, l) = (*self.entries.first_key_value().unwrap().0, *self.entries.last_key_value().unwrap().0);
        if let Some(pack) = self.pack_overlaps(f, l) {
            bail_if!(pack.first != f || pack.last() != l, inv("partially overlapping active WAL"));
            for (&seq, data) in &self.entries {
                bail_if!(pack.read(seq)? != *data, inv("conflicting active and sealed WAL"));
            }
            File::open(&dir)?.sync_all()?;
            return self.replace_active();
        }
        for (&seq, data) in &self.entries {
            let p = self.obj(seq);
            if p.try_exists()? {
                let old = fs::read(&p)?;
                if old != data.as_ref() {
                    bail_if!(WalSegment::decode(&old).is_ok(), inv("conflicting legacy WAL object"));
                    fs::remove_file(p)?;
                }
            }
        }
        self.seal()
    }
    fn replace_active(&mut self) -> io::Result<()> {
        let tmp = self.root.join(".smdb_tmp_next_wal");
        let next = active_opts().create(true).truncate(true).open(&tmp)?;
        next.sync_all()?; fs::rename(tmp, self.root.join("wal"))?; self.volume_lock.sync_all()?;
        (self.log, self.length) = (next, 0);
        self.entries.clear();
        Ok(())
    }
    fn seal(&mut self) -> io::Result<()> {
        let &first = some_or!(self.entries.first_key_value() => return Ok(())).0;
        let (last, dir) = (*self.entries.last_key_value().unwrap().0, self.root.join(OBJECTS));
        let path = dir.join(format!("{PACK_PFX}{first:020}_{last:020}"));
        fs::hard_link(self.root.join("wal"), &path)?; File::open(&dir)?.sync_all()?;
        let mut off = 0u64;
        let frames = self.entries.values().map(|v| {
            let r = FrameRef(off + HEADER as u64, v.len(), crc32fast::hash(v));
            off += (HEADER + v.len() + FOOTER) as u64;
            r
        }).collect();
        let modified = mtime(&self.log.metadata()?)?;
        self.packs.insert(first, Pack { path, first, frames, modified });
        self.replace_active()
    }
    pub(crate) fn list(&self) -> io::Result<Vec<(String, Option<u64>)>> {
        let mut out = Vec::new();
        for item in fs::read_dir(self.root.join(OBJECTS))? {
            let item = item?;
            cont_if!(!item.file_type()?.is_file());
            let s = item.file_name().to_string_lossy().into_owned();
            let dup = parse_wal_seq(&s)
                .is_some_and(|q| self.entries.contains_key(&q) || self.pack_overlaps(q, q).is_some());
            cont_if!(s.starts_with(".smdb_tmp_") || s.starts_with(PACK_PFX) || dup);
            out.push((format!("wal/{s}"), mtime(&item.metadata()?)?));
        }
        for p in self.packs.values() {
            out.extend((p.first..=p.last()).map(|s| (wal_path(s), p.modified)));
        }
        let newest = mtime(&self.log.metadata()?)?;
        out.extend(
            self.entries
                .keys()
                .filter(|&&s| self.pack_overlaps(s, s).is_none())
                .map(|&s| (wal_path(s), newest)),
        );
        out.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }
    pub(crate) fn append(&mut self, seq: u64, epoch: u64, data: B) -> io::Result<bool> {
        self.check_ok()?;
        let dup = self.entries.contains_key(&seq)
            || self.pack_overlaps(seq, seq).is_some() || self.obj(seq).try_exists()?;
        ret_if!(dup, Ok(false));
        // BUG-23: validate monotonicity & gaps BEFORE setting `self.failed = true`.
        let mut need_gap = false;
        if let Some((&last, _)) = self.entries.last_key_value() && last.checked_add(1) != Some(seq) {
            bail_if!(seq <= last, inv("append WAL out of order"));
            for m in last + 1..seq {
                let miss = self.pack_overlaps(m, m).is_none() && !self.obj(m).try_exists()?;
                bail_if!(miss, inv("append WAL sequence gap"));
            }
            need_gap = true;
        }
        self.guarded(|s| {
            when!(need_gap || s.length >= WINDOW || s.entries.len() >= MAX_FRAMES => s.seal()?);
            let h = header(seq, epoch, &data);
            let end = footer(&h);
            let mut parts = [IoSlice::new(&h), IoSlice::new(&data), IoSlice::new(&end)];
            let mut rem = &mut parts[..];
            while !rem.is_empty() {
                match s.log.write_vectored(rem) {
                    Ok(0) => return Err(io::Error::from(ErrorKind::WriteZero)),
                    Ok(n) => IoSlice::advance_slices(&mut rem, n),
                    Err(e) if e.kind() == ErrorKind::Interrupted => {}
                    Err(e) => return Err(e),
                }
            }
            #[cfg(not(target_os = "linux"))]
            s.log.sync_data()?;
            s.length += (HEADER + data.len() + FOOTER) as u64;
            s.entries.insert(seq, data);
            Ok(true)
        })
    }
    fn unpack(&mut self, first: u64) -> io::Result<()> {
        let (dir, mut staged, pack) = (self.root.join(OBJECTS), Vec::new(), &self.packs[&first]);
        let mut r = File::open(&pack.path)?;
        for (i, idx) in pack.frames.iter().enumerate() {
            let (seq, bytes) = (first + i as u64, idx.read(&mut r)?);
            let path = self.obj(seq);
            if path.try_exists()? {
                bail_if!(fs::read(&path)? != bytes.as_ref(), inv("conflicting legacy WAL object"));
            } else {
                let tmp = dir.join(format!(".smdb_tmp_append_{seq}"));
                let _ = rm_opt(&tmp)?;
                let mut f = File::create_new(&tmp)?;
                f.write_all(&bytes)?; f.sync_data()?;
                staged.push((tmp, path));
            }
        }
        let d = File::open(dir)?;
        for (tmp, path) in staged { fs::rename(tmp, path)?; }
        d.sync_all()?; fs::remove_file(&pack.path)?; d.sync_all()?;
        self.packs.remove(&first);
        Ok(())
    }
    pub(crate) fn finish(root: &Path) -> io::Result<()> {
        let lock = File::open(root)?;
        lock.try_lock().map_err(|e| io::Error::other(format!("stop primary before export: {e}")))?;
        lock.sync_all()?;
        if !Self::marked(root)? {
            bail_if!(!root.join("wal").is_dir(), inv("no local WAL volume"));
            let _ = rm_opt(&root.join(TRANS))?;
            return lock.sync_all();
        }
        let mut s = Self::open_locked(root, lock)?;
        while let Some((&f, _)) = s.packs.first_key_value() { s.unpack(f)?; }
        for (a, b) in [(root.join("wal"), root.join(TRANS)), (root.join(OBJECTS), root.join("wal"))] {
            fs::rename(a, b)?; s.volume_lock.sync_all()?;
        }
        fs::remove_file(root.join(TRANS))?;
        s.volume_lock.sync_all()
    }
    }
}
#[cfg(test)]
mod tests;
