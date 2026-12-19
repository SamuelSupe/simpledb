use super::{MAX_FRAME, MAX_TAIL, MAX_TAIL_BYTES, Reply, Request, VolumeId, VoterProof};
#[cfg(test)]
use super::VolumeAnchor;
use crate::{prelude::*, rest_all_zero, u32_le, wal::WalSegment, wal_archive::MAX_VOTER_ENTRY_BYTES};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

mod shared;
pub(super) use shared::{Counters, SharedJournal};
const LEGACY_MAGIC: &[u8] = b"SMDBVOT1";
const MAGIC: &[u8] = b"SMDBVOT2";
const END_MARKER: &[u8; 8] = b"SMDBVEND";
const ROTATE_BYTES: u64 = 16 << 20;
const ROTATE_JITTER_BYTES: u64 = 4 << 20;
const RESERVE_BYTES: u64 = ROTATE_BYTES + ROTATE_JITTER_BYTES;
const ZERO_CHUNK: u64 = 256 << 10;

fn reserve_tail(_f: &File, _end: u64) -> Option<u64> {
    #[cfg(target_os = "linux")]
    if _end < RESERVE_BYTES && rustix::fs::fallocate(_f, rustix::fs::FallocateFlags::KEEP_SIZE, 0, RESERVE_BYTES).is_ok() { return Some(_end); }
    None
}
fn digest_u128(buf: &[u8]) -> u128 {
    let lo = crate::coord::blob_digest(buf);
    let mut hi_buf = Vec::with_capacity(buf.len() + 4);
    hi_buf.extend_from_slice(b"hi|:");
    hi_buf.extend_from_slice(buf);
    let hi = crate::coord::blob_digest(&hi_buf);
    (u128::from(lo) | (u128::from(hi) << 64)) | 1
}
fn compute_disk_binding(dir: &Path) -> u128 {
    if let Ok(explicit) = std::env::var("SIMPLEDB_VOTER_DISK_BINDING") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            let mut buf = Vec::with_capacity(12 + trimmed.len());
            buf.extend_from_slice(b"env-binding:");
            buf.extend_from_slice(trimmed.as_bytes());
            return digest_u128(&buf);
        }
    }
    let mut buf = Vec::with_capacity(128);
    buf.extend_from_slice(b"dir-binding:");
    let canon = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    buf.extend_from_slice(canon.to_string_lossy().as_bytes());
    #[cfg(unix)]
    if let Ok(meta) = std::fs::metadata(dir) {
        use std::os::unix::fs::MetadataExt;
        let dev = meta.dev();
        buf.extend_from_slice(&dev.to_le_bytes());
        buf.extend_from_slice(&meta.ino().to_le_bytes());
        // On Linux, also fold block device WWID/serial from sysfs when available so volume
        // hardware identity is bound beyond mount path & inode.
        #[cfg(target_os = "linux")]
        {
            let major = (dev >> 8) & 0xfff | ((dev >> 32) & !0xfff);
            let minor = (dev & 0xff) | ((dev >> 12) & !0xff);
            for attr in ["wwid", "serial"] {
                let p = format!("/sys/dev/block/{major}:{minor}/device/{attr}");
                if let Ok(id) = std::fs::read(&p) {
                    buf.extend_from_slice(b"|blk:");
                    buf.extend_from_slice(&id);
                    break;
                }
            }
        }
    }
    if let Ok(mid) = std::fs::read("/etc/machine-id") {
        buf.extend_from_slice(b"|mid:");
        buf.extend_from_slice(&mid);
    }
    digest_u128(&buf)
}
def_struct! {
    #[derive(Default, Serialize, Deserialize)]
    pub(super) struct State { volume: VolumeId, scope: String, promised: u64, accepted: u64, indexed: u64, tail: BTreeMap<u64, B> }
}
pub(super) struct Journal<S = State> {
    #[cfg(test)] syncs: u64,
    _lock: File, dir: PathBuf, disk_binding: u128, data: File, length: u64, zeroed_through: Option<u64>, rotate_at: u64, state: S,
}
impl State {
    def_fns! {
    fn fresh() -> Self { Self { volume: ulid::Ulid::new().0, ..Default::default() } }
    pub(super) fn max_seq(&self) -> u64 { self.tail.last_key_value().map_or(self.indexed, |(&s, _)| s) }
    pub(super) fn snapshot_proof(&self, disk_binding: u128) -> VoterProof {
        VoterProof { disk_binding, prev_promised: self.promised, accepted: self.accepted, indexed: self.indexed, max_seq: self.max_seq() }
    }
    fn apply_record_verified(&mut self, req: &Request, preverified: bool) -> (Reply, bool) {
        let (prev_p, prev_e) = (self.promised, self.scope.is_empty()); let reply = self.apply(req, &mut 0, preverified);
        let changed = !matches!(reply, Reply::Gap | Reply::Rejected) && (matches!(req, Request::Append { .. }) || self.promised != prev_p || prev_e);
        (reply, changed)
    }
    fn apply(&mut self, req: &Request, txns: &mut u64, preverified: bool) -> Reply {
        match req {
            Request::Prepare { scope, epoch, previous, after, expected } => {
                let bad = *epoch == 0 || *epoch < self.promised || scope.is_empty() || scope.len() > 4096 || (!self.scope.is_empty() && scope != &self.scope) || expected.is_some_and(|v| v != self.volume);
                ret_if!(bad, Reply::Rejected);
                let prev_promised = self.promised;
                let max_seq = self.max_seq();
                self.scope.clone_from(scope); self.promised = *epoch;
                let tail = pick!(self.accepted == *previous => self.tail.range(after.saturating_add(1)..).map(|(&k, v)| (k, v.clone())).collect() ; vec![]);
                let proof = VoterProof { disk_binding: 0, prev_promised, accepted: self.accepted, indexed: self.indexed, max_seq };
                Reply::Promised { volume: self.volume, tail, proof }
            }
            Request::Append { epoch, volume, indexed, first, entries } => {
                let bad = *epoch == 0 || *epoch != self.promised || *volume != self.volume || *first <= *indexed || entries.is_empty() || entries.len() > MAX_TAIL;
                ret_if!(bad, Reply::Rejected); let last = some_or!(first.checked_add(entries.len() as u64 - 1) => return Reply::Rejected);
                let same = self.accepted == *epoch; let loc = pick!(same => self.tail.last_key_value().map_or(self.indexed, |(&s, _)| s) ; 0);
                ret_if!(*first > loc.max(*indexed).saturating_add(1), Reply::Gap);
                ret_if!(last.saturating_sub(*indexed) > MAX_TAIL as u64 || (same && *first <= self.indexed), Reply::Rejected); let mut cnt = 0;
                for (i, b) in entries.iter().enumerate() {
                    let seq = *first + i as u64;
                    ret_if!(b.len() > MAX_VOTER_ENTRY_BYTES || (same && self.tail.get(&seq).is_some_and(|x| x != b)), Reply::Rejected);
                    let hdr = ok_or!(if preverified { WalSegment::peek_header_verified(b) } else { WalSegment::peek_header(b) } => return Reply::Rejected);
                    ret_if!(hdr.writer_epoch != *epoch || hdr.wal_seq != seq || hdr.is_fence_marker, Reply::Rejected); cnt += hdr.record_count as u64;
                }
                let eff_indexed = if same { self.indexed.max(*indexed) } else { *indexed };
                let kept_bytes: usize = if same {
                    self.tail.iter().filter(|&(&k, _)| k > eff_indexed).map(|(_, v)| v.len()).sum()
                } else { 0 };
                let added_bytes: usize = entries.iter().enumerate().filter(|(i, _)| {
                    let seq = *first + *i as u64;
                    !(same && self.tail.contains_key(&seq))
                }).map(|(_, b)| b.len()).sum();
                ret_if!(kept_bytes.saturating_add(added_bytes) > MAX_TAIL_BYTES, Reply::Rejected);
                *txns += cnt; when!(!same => (self.accepted, self.indexed) = (*epoch, *indexed); self.tail.clear());
                self.indexed = self.indexed.max(*indexed);
                while self.tail.first_key_value().is_some_and(|(&k, _)| k <= self.indexed) { self.tail.pop_first(); }
                for (i, b) in entries.iter().enumerate() { self.tail.insert(*first + i as u64, b.clone()); }
                Reply::Synced(last)
            }
        }
    }
    }
}
def_fns! {
    fn record(v: &impl Serialize) -> io::Result<Vec<u8>> { let mut b = Vec::new(); append_record(&mut b, v)?; Ok(b) }
    fn read_exact_or_eof(r: &mut impl Read, buf: &mut [u8]) -> io::Result<bool> {
        match r.read_exact(buf) { Ok(()) => Ok(true), Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(false), Err(e) => Err(e) }
    }
    fn append_record(buf: &mut Vec<u8>, value: &impl Serialize) -> io::Result<()> {
        let st = buf.len(); buf.resize(st + 12, 0); bincode::serialize_into(&mut *buf, value).map_err(inv)?; let frame = &mut buf[st..];
        let n = frame.len() - 12; bail_if!(n == 0 || n > MAX_FRAME, inv("WAL voter record too large"));
        let len = (n as u32).to_le_bytes(); frame[..4].copy_from_slice(&len); frame[4..8].copy_from_slice(&crc32fast::hash(&len).to_le_bytes());
        let crc = crc32fast::hash(&frame[12..]).to_le_bytes(); frame[8..12].copy_from_slice(&crc); buf.extend_from_slice(END_MARKER); Ok(())
    }
    fn read_record(r: &mut impl Read, z_eof: bool, footer: bool) -> io::Result<Option<Vec<u8>>> {
        let mut h = [0u8; 12]; ret_if!(!read_exact_or_eof(r, &mut h)?, Ok(None));
        when!(z_eof && h == [0; 12] => return pick!(rest_all_zero(r)? => Ok(None) ; Err(inv("voter record len")))); let n = u32_le(&h, 0) as usize;
        if crc32fast::hash(&h[..4]).to_le_bytes() != h[4..8] || n == 0 || n > MAX_FRAME {
            ret_if!(z_eof && footer && h[7] == 0 && h[8..12] == [0; 4] && rest_all_zero(r)?, Ok(None)); return Err(inv("WAL voter record length"));
        }
        let mut body = vec![0; n]; ret_if!(!read_exact_or_eof(r, &mut body)?, Ok(None)); if footer {
            let mut f = [0u8; 8]; ret_if!(!read_exact_or_eof(r, &mut f)?, Ok(None)); if f != *END_MARKER {
                ret_if!(z_eof && crate::torn_zero_prefix(&f, END_MARKER, &[], r)?, Ok(None)); return Err(inv("WAL voter record footer"));
            }
        }
        if crc32fast::hash(&body).to_le_bytes() != h[8..12] {
            ret_if!(!footer && z_eof && body.iter().all(|&b| b == 0) && rest_all_zero(r)?, Ok(None)); return Err(inv("WAL voter record checksum"));
        }
        Ok(Some(body))
    }
}
pub(super) trait JournalState {
    const FORMAT: &'static [u8];
    fn write_checkpoint(&self, f: &mut File) -> io::Result<()>;
    fn restore(&mut self, record: impl FnMut() -> io::Result<Vec<u8>>) -> io::Result<()>;
    fn replay(&mut self, raw: &[u8]) -> io::Result<Reply>;
    fn rotation(&self, checkpoint_bytes: u64) -> u64;
}
impl JournalState for State {
    const FORMAT: &'static [u8] = MAGIC;
    fn write_checkpoint(&self, f: &mut File) -> io::Result<()> { f.write_all(&record(self)?) }
    fn restore(&mut self, mut record: impl FnMut() -> io::Result<Vec<u8>>) -> io::Result<()> { *self = bincode::deserialize(&record()?).map_err(inv)?; Ok(()) }
    fn replay(&mut self, raw: &[u8]) -> io::Result<Reply> { Ok(self.apply(&bincode::deserialize(raw).map_err(inv)?, &mut 0, false)) }
    fn rotation(&self, checkpoint_bytes: u64) -> u64 { checkpoint_bytes.saturating_add(ROTATE_BYTES) + (self.volume as u64 % ROTATE_JITTER_BYTES) }
}
impl<S: JournalState> Journal<S> {
    def_fns! {
    fn load(dir: &Path, mut state: S) -> io::Result<Self> {
        let dir_existed = dir.exists();
        std::fs::create_dir_all(dir)?;
        if !dir_existed && let Some(parent) = dir.parent() && let Ok(pf) = File::open(parent) {
            let _ = pf.sync_all();
        }
        let lock = OpenOptions::new().write(true).create(true).truncate(false).open(dir.join("voter.lock"))?;
        lock.try_lock()?; let mut data = match OpenOptions::new().read(true).write(true).open(dir.join("journal")) {
            Ok(f) => f, Err(e) if e.kind() == io::ErrorKind::NotFound => Self::checkpoint(dir, &state)?, Err(e) => return Err(e),
        }; data.seek(SeekFrom::Start(0))?; let (mut rd, mut magic) = (BufReader::new(&data), [0; 8]); rd.read_exact(&mut magic)?;
        let has_footer = match magic.as_slice() {
            m if m == S::FORMAT => true, m if S::FORMAT == MAGIC && m == LEGACY_MAGIC => false,
            _ => return Err(inv("invalid WAL voter file or incompatible shared WAL mode")),
        }; let (ovh, mut end, len) = (pick!(has_footer => 20u64 ; 12u64), 8u64, data.metadata()?.len()); state.restore(|| {
            let raw = read_record(&mut rd, false, has_footer)?.ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
            end += ovh + raw.len() as u64; Ok(raw)
        })?; let rotate_at = state.rotation(end); while end < len {
            let raw = some_or!(read_record(&mut rd, true, has_footer)? => break);
            bail_if!(matches!(state.replay(&raw)?, Reply::Rejected | Reply::Gap), inv("inconsistent WAL voter history"));
            end += ovh + raw.len() as u64;
        }
        drop(rd); if !has_footer { data = Self::checkpoint(dir, &state)?; end = data.metadata()?.len(); }
        else { when!(end != len => data.set_len(end)?); data.sync_all()?; }
        data.seek(SeekFrom::Start(end))?; let zeroed_through = reserve_tail(&data, end);
        let disk_binding = compute_disk_binding(dir);
        Ok(Self { #[cfg(test)] syncs: 0, _lock: lock, dir: dir.to_owned(), disk_binding, data, length: end, zeroed_through, rotate_at, state })
    }
    fn checkpoint(dir: &Path, state: &S) -> io::Result<File> {
        let p = dir.join("journal.next"); let mut f = OpenOptions::new().create(true).write(true).read(true).truncate(true).open(&p)?;
        f.write_all(S::FORMAT)?; state.write_checkpoint(&mut f)?; f.sync_all()?; std::fs::rename(p, dir.join("journal"))?;
        File::open(dir)?.sync_all()?; Ok(f)
    }
    fn rotate_threshold(&self) -> u64 { self.rotate_at }
    fn persist(&mut self, mut data: Vec<u8>) -> io::Result<()> {
        if self.length >= self.rotate_threshold() {
            self.data = Self::checkpoint(&self.dir, &self.state)?; self.length = self.data.metadata()?.len();
            self.rotate_at = self.state.rotation(self.length); self.zeroed_through = reserve_tail(&self.data, self.length);
        } else {
            let end = self.length + data.len() as u64;
            let extend = self.zeroed_through.filter(|&high| end > high && end <= RESERVE_BYTES).map(|_| end.next_multiple_of(ZERO_CHUNK).min(RESERVE_BYTES));
            if let Some(high) = extend { data.resize((high - self.length) as usize, 0); }
            self.data.write_all(&data)?; self.data.sync_data()?;
            if let Some(high) = extend { self.data.seek(SeekFrom::Start(end))?; self.zeroed_through = Some(high); }
            self.length = end;
        }
        Ok(())
    }
    }
}
impl Journal {
    def_fns! {
    pub(super) fn open(dir: &Path) -> io::Result<Self> { Self::load(dir, State::fresh()) }
    pub(super) fn inspect(&self) -> (VolumeId, VoterProof) { (self.state.volume, self.state.snapshot_proof(self.disk_binding)) }
    pub(super) fn can_retire(&self, retired_epoch: u64, min_archived_seq: u64) -> bool {
        self.state.promised <= retired_epoch && self.state.max_seq() <= min_archived_seq
    }
    /// M0.3: Fail-closed startup verification against an externally persisted high-water anchor.
    #[cfg(test)]
    pub(super) fn verify_external_anchor(&self, anc: &VolumeAnchor) -> io::Result<()> {
        if anc.volume_id != 0 && self.state.volume != anc.volume_id {
            return Err(inv(format!("voter volume id mismatch: local {} != anchored {}", self.state.volume, anc.volume_id)));
        }
        if anc.disk_binding != 0 && self.disk_binding != anc.disk_binding {
            return Err(inv(format!("voter disk binding mismatch: local {:x} != anchored {:x} (cloned snapshot volume rejected)", self.disk_binding, anc.disk_binding)));
        }
        if self.state.promised < anc.min_promised_epoch {
            return Err(inv(format!("voter volume rollback detected: local promised epoch {} < anchored {}", self.state.promised, anc.min_promised_epoch)));
        }
        if self.state.max_seq() < anc.min_synced_seq || self.state.indexed < anc.min_indexed_seq {
            return Err(inv(format!("voter volume rollback detected: local max_seq={} indexed={} < anchored synced={} indexed={}", self.state.max_seq(), self.state.indexed, anc.min_synced_seq, anc.min_indexed_seq)));
        }
        Ok(())
    }
    pub(super) fn execute_batch_verified<'a>(&mut self, requests: impl IntoIterator<Item = (&'a Request, bool)>) -> io::Result<Reply> {
        let replies = self.execute_batch_verified_per_req(requests)?;
        Ok(replies.into_iter().last().unwrap_or(Reply::Rejected))
    }
    /// Phase F3: Return per-request replies for a contiguous batch so any valid leading prefix
    /// persisted to disk receives its own `Reply::Synced(...)` while only the failing frame
    /// receives `Reply::Gap | Reply::Rejected`.
    pub(super) fn execute_batch_verified_per_req<'a>(&mut self, requests: impl IntoIterator<Item = (&'a Request, bool)>) -> io::Result<Vec<Reply>> {
        let (mut data, mut replies) = (Vec::new(), Vec::new());
        #[cfg(test)] let mut append = false; for (req, verified) in requests {
            let (mut reply, changed) = self.state.apply_record_verified(req, verified);
            if let Reply::Promised { ref mut proof, .. } = reply { proof.disk_binding = self.disk_binding; }
            let stop = matches!(reply, Reply::Gap | Reply::Rejected);
            replies.push(reply);
            brk_if!(stop);
            when!(changed => append_record(&mut data, req)?);
            #[cfg(test)] when!(matches!(req, Request::Append { .. }) => append = true);
        }
        if !data.is_empty() { self.persist(data)?; #[cfg(test)] when!(append => self.syncs += 1); }
        Ok(replies)
    }
    #[cfg(test)] pub(super) fn execute_batch<'a>(&mut self, requests: impl IntoIterator<Item = &'a Request>) -> io::Result<Reply> { self.execute_batch_verified(requests.into_iter().map(|r| (r, false))) }
    #[cfg(test)] fn execute(&mut self, req: Request) -> io::Result<Reply> { self.execute_batch([&req]) }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn promise(j: &mut Journal, epoch: u64, previous: u64, after: u64) -> Vec<(u64, Bytes)> {
        let Reply::Promised { tail, .. } = j.execute(Request::Prepare { scope: "cluster/cell".into(), epoch, previous, after, expected: None }).unwrap() else { panic!("no promise") };
        tail
    }
    fn wal(epoch: u64, seq: u64, ts: u64) -> Bytes { let mut s = WalSegment::fence_marker_at(epoch, seq, ts, 0); s.is_fence_marker = false; s.encode().unwrap() }
    fn append(j: &mut Journal, epoch: u64, indexed: u64, first: u64, entries: Vec<Bytes>) -> Reply { j.execute(Request::Append { epoch, volume: j.state.volume, indexed, first, entries }).unwrap() }
    fn write_tail(j: &mut Journal, data: &[u8]) { j.data.write_all(data).unwrap(); j.data.sync_data().unwrap(); }
    #[test]
    fn promises_survive_two_interrupted_takeovers_and_preserve_the_intersection() {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let open = |n: usize| Journal::open(dirs[n].path()).unwrap(); let (mut first, mut second, mut third) = (open(0), open(1), open(2));
        let entries = vec![wal(4, 9, 21), wal(4, 10, 22)];
        for j in [&mut first, &mut second] { promise(j, 4, 0, 8); assert_eq!(append(j, 4, 8, 9, entries.clone()), Reply::Synced(10)); }
        drop((first, second)); let mut second = open(1); let vol = second.state.volume; assert!(promise(&mut third, 5, 4, 8).is_empty());
        assert_eq!(promise(&mut second, 5, 4, 8).len(), 2); second.length = second.rotate_threshold();
        assert_eq!(promise(&mut second, 6, 4, 9), vec![(10, entries[1].clone())]); drop(second);
        let mut second = open(1); assert_eq!(second.state.volume, vol);
        assert_eq!(append(&mut second, 4, 10, 11, vec![wal(4, 11, 23)]), Reply::Rejected);
        assert_eq!(promise(&mut second, 7, 4, 9), vec![(10, entries[1].clone())]);
        assert_eq!(append(&mut second, 7, 11, 12, vec![wal(7, 12, 24)]), Reply::Synced(12));
        assert_eq!(promise(&mut second, 8, 7, 11), vec![(12, wal(7, 12, 24))]);
        assert_eq!(second.execute(Request::Prepare { scope: "cluster/other".into(), epoch: 9, previous: 7, after: 0, expected: Some(vol) }).unwrap(), Reply::Rejected);
        assert_eq!(second.execute(Request::Prepare { scope: "cluster/cell".into(), epoch: 9, previous: 7, after: 0, expected: Some(vol ^ 1) }).unwrap(), Reply::Rejected);
    }
    #[test]
    fn reconnects_replay_identical_values_without_skipping_or_replacing_slots() {
        let d = tempfile::tempdir().unwrap(); let mut j = Journal::open(d.path()).unwrap();
        promise(&mut j, 3, 0, 0); let (a, b) = (wal(3, 1, 2), wal(3, 2, 3)); assert_eq!(append(&mut j, 3, 0, 2, vec![b.clone()]), Reply::Gap);
        assert_eq!(append(&mut j, 3, 0, 1, vec![a.clone(), b.clone()]), Reply::Synced(2));
        assert_eq!(append(&mut j, 3, 0, 1, vec![a.clone()]), Reply::Synced(1));
        assert_eq!(append(&mut j, 3, 0, 1, vec![wal(3, 1, 44)]), Reply::Rejected);
        assert_eq!(append(&mut j, 3, 0, 3, vec![wal(3, 3, 4), wal(3, 5, 5)]), Reply::Rejected);
        assert_eq!(promise(&mut j, 4, 3, 0), vec![(1, a), (2, b)]);
    }
    #[test]
    fn group_sync_retains_individual_records_and_stops_at_the_first_gap() {
        let dir = tempfile::tempdir().unwrap(); let mut j = Journal::open(dir.path()).unwrap(); promise(&mut j, 3, 0, 0); let vol = j.state.volume;
        let frame = |s| Request::Append { epoch: 3, volume: vol, indexed: 0, first: s, entries: vec![wal(3, s, s)] }; let pos = j.length;
        assert_eq!(j.execute_batch(&[frame(1), frame(2)]).unwrap(), Reply::Synced(2)); assert_eq!(j.syncs, 1);
        let mut bytes = record(&frame(1)).unwrap(); bytes.extend(record(&frame(2)).unwrap());
        let disk = std::fs::read(dir.path().join("journal")).unwrap(); assert_eq!(disk[pos as usize..j.length as usize], bytes);
        assert!(disk[j.length as usize..].iter().all(|&b| b == 0)); assert_eq!(j.execute_batch(&[frame(3), frame(5), frame(4)]).unwrap(), Reply::Gap);
        drop(j); assert_eq!(promise(&mut Journal::open(dir.path()).unwrap(), 4, 3, 0), vec![(1, wal(3, 1, 1)), (2, wal(3, 2, 2)), (3, wal(3, 3, 3))]);
    }
    #[test]
    fn reserved_tail_crosses_chunks_and_reopens_at_the_record_boundary() {
        let d = tempfile::tempdir().unwrap(); let open = || Journal::open(d.path()).unwrap(); let mut j = open(); promise(&mut j, 3, 0, 0);
        let (reserved, mut seq) = (j.zeroed_through.is_some(), 0); while j.length <= ZERO_CHUNK {
            let last = seq + MAX_TAIL as u64;
            assert_eq!(append(&mut j, 3, seq, seq + 1, (seq + 1..=last).map(|s| wal(3, s, s)).collect()), Reply::Synced(last)); seq = last;
            assert_eq!(j.data.metadata().unwrap().len(), if reserved { j.length.next_multiple_of(ZERO_CHUNK) } else { j.length });
            assert_eq!(j.data.stream_position().unwrap(), j.length);
        }
        let end = j.length; drop(j); let mut j = open();
        assert_eq!(j.length, end); assert_eq!(promise(&mut j, 4, 3, seq - 1), vec![(seq, wal(3, seq, seq))]);
        j.length = j.rotate_threshold(); let next = wal(4, seq + 1, seq + 1);
        assert_eq!(append(&mut j, 4, seq, seq + 1, vec![next.clone()]), Reply::Synced(seq + 1));
        assert!(j.length < ZERO_CHUNK && promise(&mut j, 5, 4, seq) == vec![(seq + 1, next.clone())]);
        if j.zeroed_through.is_some() { assert_eq!(j.data.metadata().unwrap().len(), ZERO_CHUNK); }
        drop(j); let mut j = open();
        assert_eq!(promise(&mut j, 6, 4, seq), vec![(seq + 1, next)]); j.data.seek(SeekFrom::Current(32)).unwrap(); write_tail(&mut j, &[1]); drop(j);
        assert!(matches!(Journal::open(d.path()), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    }
    #[test]
    fn unreserved_appends_do_not_pad_the_journal() {
        let d = tempfile::tempdir().unwrap(); let mut j = Journal::open(d.path()).unwrap();
        j.zeroed_through = None; promise(&mut j, 3, 0, 0); let a = wal(3, 1, 1);
        assert_eq!(append(&mut j, 3, 0, 1, vec![a.clone()]), Reply::Synced(1)); assert_eq!(j.data.metadata().unwrap().len(), j.length); drop(j);
        assert_eq!(promise(&mut Journal::open(d.path()).unwrap(), 4, 3, 0), vec![(1, a)]);
    }
    #[test]
    fn failed_group_write_cannot_produce_a_durable_reply() {
        let dir = tempfile::tempdir().unwrap(); let mut j = Journal::open(dir.path()).unwrap(); promise(&mut j, 3, 0, 0); let vol = j.state.volume;
        let frames = [1, 2].map(|s| Request::Append { epoch: 3, volume: vol, indexed: 0, first: s, entries: vec![wal(3, s, s)] });
        j.data = File::open(dir.path().join("journal")).unwrap(); assert!(j.execute_batch(&frames).is_err()); drop(j);
        assert!(promise(&mut Journal::open(dir.path()).unwrap(), 4, 3, 0).is_empty());
    }
    #[test]
    fn cold_open_trims_only_torn_tails_and_refuses_complete_record_damage() {
        let d = tempfile::tempdir().unwrap(); let open = || Journal::open(d.path()); let mut j = open().unwrap(); assert!(open().is_err());
        promise(&mut j, 2, 0, 0); let a = wal(2, 1, 1); assert_eq!(append(&mut j, 2, 0, 1, vec![a.clone()]), Reply::Synced(1)); let end = j.length;
        let mut bytes = record(&Request::Append { epoch: 2, volume: j.state.volume, indexed: 0, first: 2, entries: vec![wal(2, 2, 2)] }).unwrap();
        write_tail(&mut j, &bytes[..bytes.len() - 7]); drop(j); let mut j = open().unwrap();
        assert_eq!(j.length, end); assert_eq!(promise(&mut j, 3, 2, 0), vec![(1, a.clone())]);
        let zend = j.length; write_tail(&mut j, &[0u8; 64]); drop(j); let mut j = open().unwrap(); assert_eq!(j.length, zend);
        bytes[13] ^= 1; write_tail(&mut j, &bytes); drop(j); assert!(matches!(open(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    }
    #[test]
    fn test_bug109_multiblock_torn_zero_tail_and_legacy_v1_upgrade() {
        let d = tempfile::tempdir().unwrap(); let mut j = Journal::open(d.path()).unwrap(); promise(&mut j, 2, 0, 0); let a = wal(2, 1, 1);
        assert_eq!(append(&mut j, 2, 0, 1, vec![a.clone()]), Reply::Synced(1)); let end = j.length;
        let full = record(&Request::Append { epoch: 2, volume: j.state.volume, indexed: 0, first: 2, entries: vec![Bytes::from(vec![0xABu8; 8192])] }).unwrap();
        assert!(full.len() > 8192); let mut torn = full.clone(); torn[4096..].fill(0);
        write_tail(&mut j, &torn); drop(j); let mut j = Journal::open(d.path()).unwrap();
        assert_eq!(j.length, end); assert_eq!(promise(&mut j, 3, 2, 0), vec![(1, a.clone())]);
        let mut bad = full; bad[200] ^= 0x80; write_tail(&mut j, &bad); drop(j);
        assert!(matches!(Journal::open(d.path()), Err(e) if e.kind() == io::ErrorKind::InvalidData)); let d_v1 = tempfile::tempdir().unwrap();
        let payload = bincode::serialize(&State { volume: ulid::Ulid::new().0, scope: "cluster/cell".into(), promised: 4, accepted: 4, indexed: 0, tail: [(1, a.clone())].into_iter().collect() }).unwrap();
        let len_le = (payload.len() as u32).to_le_bytes(); let mut v1 = Vec::new(); v1.extend_from_slice(LEGACY_MAGIC); v1.extend_from_slice(&len_le);
        v1.extend_from_slice(&crc32fast::hash(&len_le).to_le_bytes()); v1.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes()); v1.extend_from_slice(&payload);
        std::fs::write(d_v1.path().join("journal"), &v1).unwrap(); let mut j_v1 = Journal::open(d_v1.path()).unwrap();
        assert_eq!(promise(&mut j_v1, 5, 4, 0), vec![(1, a)]); drop(j_v1);
        assert_eq!(&std::fs::read(d_v1.path().join("journal")).unwrap()[..8], MAGIC);
    }
    #[test]
    fn test_bug129_voter_sector_straddling_footer_and_header_torn_writes() {
        let d = tempfile::tempdir().unwrap(); let mut j = Journal::open(d.path()).unwrap(); promise(&mut j, 2, 0, 0); let a = wal(2, 1, 1);
        assert_eq!(append(&mut j, 2, 0, 1, vec![a.clone()]), Reply::Synced(1)); let end = j.length;
        let full = record(&Request::Append { epoch: 2, volume: j.state.volume, indexed: 0, first: 2, entries: vec![wal(2, 2, 2)] }).unwrap();
        let mut torn_footer = full.clone(); let fs = torn_footer.len() - 8; torn_footer[fs + 4..].fill(0); torn_footer.extend_from_slice(&[0u8; 64]);
        write_tail(&mut j, &torn_footer); drop(j); let mut j = Journal::open(d.path()).unwrap();
        assert_eq!(j.length, end); assert_eq!(promise(&mut j, 3, 2, 0), vec![(1, a)]);
        let end2 = j.length; let mut torn_hdr = full.clone(); torn_hdr[4..].fill(0); write_tail(&mut j, &torn_hdr); drop(j);
        let mut j = Journal::open(d.path()).unwrap(); assert_eq!(j.length, end2);
        let mut bad_footer = full; *bad_footer.last_mut().unwrap() ^= 1; write_tail(&mut j, &bad_footer); drop(j);
        assert!(matches!(Journal::open(d.path()), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    }
    #[test]
    fn bug140_idempotent_same_epoch_prepare_skips_disk_append_and_rotation_is_staggered() {
        let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (mut j1, j2) = (Journal::open(d1.path()).unwrap(), Journal::open(d2.path()).unwrap());
        for j in [&j1, &j2] { assert!((ROTATE_BYTES..ROTATE_BYTES + ROTATE_JITTER_BYTES).contains(&j.rotate_threshold())); }
        let len0 = j1.length; promise(&mut j1, 1, 0, 0); let len1 = j1.length; assert!(len1 > len0);
        promise(&mut j1, 1, 0, 0); assert_eq!(j1.length, len1); promise(&mut j1, 2, 1, 0); assert!(j1.length > len1);
    }
    #[test]
    fn phase_d4_wal_voter_tail_byte_cap_and_rotation_checkpoint_floor() {
        let d = tempfile::tempdir().unwrap();
        let mut j = Journal::open(d.path()).unwrap();
        promise(&mut j, 1, 0, 0);
        // State::rotation(checkpoint_bytes) must scale above large checkpoint_bytes instead of
        // remaining capped at ROTATE_BYTES (prevents O(N^2) checkpoint rewrite on every append).
        let big_ckpt = ROTATE_BYTES * 2;
        let rot = j.state.rotation(big_ckpt);
        assert!(
            rot >= big_ckpt + ROTATE_BYTES,
            "rotation threshold {rot} must exceed checkpoint_bytes ({big_ckpt}) + ROTATE_BYTES ({ROTATE_BYTES})"
        );
        // Append large non-compressible WAL segments (~1 MiB each) until exceeding MAX_TAIL_BYTES (12 MiB) -> must return Reply::Rejected.
        let mut raw = vec![0u8; 1024 * 1024];
        let mut rng = 0x1234_5678_9abc_def0u64;
        for chunk in raw.as_chunks_mut::<8>().0 {
            rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17;
            *chunk = rng.to_le_bytes();
        }
        let payload = Bytes::from(raw);
        let mut rejected_at = None;
        for seq in 1u64..=20 {
            let mut seg = WalSegment::fence_marker_at(1, seq, seq, 0);
            seg.is_fence_marker = false;
            seg.records.push(crate::wal::TxnWalRecord {
                commit_ts: seq,
                tenant_id: 1,
                ops: vec![crate::WriteOp::Put { key: Bytes::from(format!("k{seq}")), value: payload.clone() }],
            });
            let enc = seg.encode().unwrap();
            let rep = append(&mut j, 1, 0, seq, vec![enc]);
            if rep == Reply::Rejected {
                rejected_at = Some(seq);
                break;
            }
            assert_eq!(rep, Reply::Synced(seq));
        }
        assert!(
            rejected_at.is_some_and(|s| (10..=14).contains(&s)),
            "expected MAX_TAIL_BYTES rejection around ~12 MiB, got {rejected_at:?}"
        );
    }
}
