use super::{MAX_FRAME, MAX_TAIL, Reply, Request, VolumeId, invalid};
use crate::wal::WalSegment;
use crate::wal_archive::MAX_ENTRY_BYTES;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
const LEGACY_MAGIC: &[u8] = b"SMDBVOT1";
const MAGIC: &[u8] = b"SMDBVOT2";
const END_MARKER: &[u8; 8] = b"SMDBVEND";
const ROTATE_BYTES: u64 = 16 << 20;
const ROTATE_JITTER_BYTES: u64 = 4 << 20;
#[cfg(target_os = "linux")]
fn preallocate_keep_size(f: &File, len: u64) {
    // Item 1 & BUG-109: use safe rustix fallocate(KEEP_SIZE) (ABI-safe on 32-bit & 64-bit Linux).
    let _ = rustix::fs::fallocate(f, rustix::fs::FallocateFlags::KEEP_SIZE, 0, len);
}
#[cfg(not(target_os = "linux"))]
fn preallocate_keep_size(_f: &File, _len: u64) {}
#[derive(Serialize, Deserialize)]
struct State {
    volume: VolumeId,
    scope: String,
    promised: u64,
    accepted: u64,
    indexed: u64,
    tail: BTreeMap<u64, Bytes>,
}
impl State {
    fn apply(&mut self, request: &Request, txns: &mut u64) -> Reply {
        match request {
            Request::Prepare {
                scope,
                epoch,
                previous,
                after,
                expected,
            } => {
                if *epoch == 0
                    || *epoch < self.promised
                    || scope.is_empty()
                    || scope.len() > 4096
                    || (!self.scope.is_empty() && scope != &self.scope)
                    || expected.is_some_and(|v| v != self.volume)
                {
                    return Reply::Rejected;
                }
                self.scope.clone_from(scope);
                self.promised = *epoch;
                let tail = if self.accepted == *previous {
                    self.tail
                        .range(after.saturating_add(1)..)
                        .map(|(&k, v)| (k, v.clone()))
                        .collect()
                } else {
                    Vec::new()
                };
                Reply::Promised {
                    volume: self.volume,
                    tail,
                }
            }
            Request::Append {
                epoch,
                volume,
                indexed,
                first,
                entries,
            } => {
                if *epoch == 0
                    || *epoch != self.promised
                    || *volume != self.volume
                    || *first <= *indexed
                    || entries.is_empty()
                    || entries.len() > MAX_TAIL
                {
                    return Reply::Rejected;
                }
                let Some(last) = first.checked_add(entries.len() as u64 - 1) else {
                    return Reply::Rejected;
                };
                let same = self.accepted == *epoch;
                let local = if same {
                    self.tail.last_key_value().map_or(self.indexed, |(&s, _)| s)
                } else {
                    0
                };
                if *first > local.max(*indexed).saturating_add(1) {
                    return Reply::Gap;
                }
                if last.saturating_sub(*indexed) > MAX_TAIL as u64
                    || (same && *first <= self.indexed)
                {
                    return Reply::Rejected;
                }
                let mut count = 0;
                for (i, bytes) in entries.iter().enumerate() {
                    let seq = *first + i as u64;
                    if bytes.len() > MAX_ENTRY_BYTES
                        || (same && self.tail.get(&seq).is_some_and(|b| b != bytes))
                    {
                        return Reply::Rejected;
                    }
                    let Ok(seg) = WalSegment::decode(bytes) else {
                        return Reply::Rejected;
                    };
                    if seg.writer_epoch != *epoch || seg.wal_seq != seq || seg.is_fence_marker {
                        return Reply::Rejected;
                    }
                    count += seg.records.len() as u64;
                }
                *txns += count;
                if !same {
                    self.accepted = *epoch;
                    self.tail.clear();
                    self.indexed = *indexed;
                }
                self.indexed = self.indexed.max(*indexed);
                while self
                    .tail
                    .first_key_value()
                    .is_some_and(|(&k, _)| k <= self.indexed)
                {
                    self.tail.pop_first();
                }
                for (i, b) in entries.iter().enumerate() {
                    self.tail.insert(*first + i as u64, b.clone());
                }
                Reply::Synced(last)
            }
        }
    }
}
pub(super) struct Journal {
    #[cfg(test)]
    syncs: u64,
    _lock: File,
    dir: PathBuf,
    data: File,
    length: u64,
    state: State,
}
fn record(v: &impl Serialize) -> io::Result<Vec<u8>> {
    let mut b = Vec::new();
    append_record(&mut b, v)?;
    Ok(b)
}
fn append_record(buf: &mut Vec<u8>, value: &impl Serialize) -> io::Result<()> {
    let start = buf.len();
    buf.resize(start + 12, 0);
    bincode::serialize_into(&mut *buf, value).map_err(invalid)?;
    let frame = &mut buf[start..];
    let n = frame.len() - 12;
    if n == 0 || n > MAX_FRAME {
        return Err(invalid("WAL voter record too large"));
    }
    let (len, bcrc) = (
        (n as u32).to_le_bytes(),
        crc32fast::hash(&frame[12..]).to_le_bytes(),
    );
    frame[..4].copy_from_slice(&len);
    frame[4..8].copy_from_slice(&crc32fast::hash(&len).to_le_bytes());
    frame[8..12].copy_from_slice(&bcrc);
    buf.extend_from_slice(END_MARKER);
    Ok(())
}
fn rest_all_zero(r: &mut impl Read) -> io::Result<bool> {
    let mut buf = [0u8; 4096];
    loop {
        let k = r.read(&mut buf)?;
        if k == 0 {
            return Ok(true);
        }
        if buf[..k].iter().any(|&b| b != 0) {
            return Ok(false);
        }
    }
}
fn read_record(
    r: &mut impl Read,
    allow_zero_eof: bool,
    has_footer: bool,
) -> io::Result<Option<Vec<u8>>> {
    let mut h = [0u8; 12];
    if let Err(e) = r.read_exact(&mut h) {
        return if e.kind() == io::ErrorKind::UnexpectedEof {
            Ok(None)
        } else {
            Err(e)
        };
    }
    // BUG-23: an all-zero EOF tail from power-loss file extension is a torn uncommitted write, not record corruption.
    if allow_zero_eof && h == [0u8; 12] {
        return if rest_all_zero(r)? {
            Ok(None)
        } else {
            Err(invalid("WAL voter record length"))
        };
    }
    let n = u32::from_le_bytes(h[..4].try_into().unwrap()) as usize;
    if crc32fast::hash(&h[..4]).to_le_bytes() != h[4..8] || n == 0 || n > MAX_FRAME {
        // BUG-129: Unaligned v2 header straddling a sector boundary over preallocated zero extents
        // leaves partial header bytes followed solely by zeros to EOF. Committed v2 records always
        // end with non-zero `END_MARKER`, so `rest_all_zero(r)` cannot mask committed record damage.
        if allow_zero_eof && has_footer && h[7] == 0 && h[8..12] == [0; 4] && rest_all_zero(r)? {
            return Ok(None);
        }
        return Err(invalid("WAL voter record length"));
    }
    let mut body = vec![0; n];
    if let Err(e) = r.read_exact(&mut body) {
        return if e.kind() == io::ErrorKind::UnexpectedEof {
            Ok(None)
        } else {
            Err(e)
        };
    }
    if has_footer {
        let mut footer = [0u8; 8];
        if let Err(e) = r.read_exact(&mut footer) {
            return if e.kind() == io::ErrorKind::UnexpectedEof {
                Ok(None)
            } else {
                Err(e)
            };
        }
        if footer != *END_MARKER {
            // BUG-109 + BUG-129: Multi-block torn write over preallocated zero extents leaves
            // either an all-zero footer or a sector-straddling prefix of `END_MARKER` followed
            // solely by zero bytes to EOF.
            let z = footer.iter().position(|&b| b == 0).unwrap_or(8);
            if allow_zero_eof
                && footer[..z] == END_MARKER[..z]
                && footer[z..].iter().all(|&b| b == 0)
                && rest_all_zero(r)?
            {
                return Ok(None);
            }
            return Err(invalid("WAL voter record footer"));
        }
    }
    if crc32fast::hash(&body).to_le_bytes() != h[8..12] {
        // BUG-70: valid header + all-zero body to EOF on legacy v1 files is a torn tail.
        if !has_footer && allow_zero_eof && body.iter().all(|&b| b == 0) && rest_all_zero(r)? {
            return Ok(None);
        }
        return Err(invalid("WAL voter record checksum"));
    }
    Ok(Some(body))
}
impl Journal {
    pub(super) fn open(dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("voter.lock"))?;
        lock.try_lock()?;
        let mut data = match OpenOptions::new()
            .read(true)
            .write(true)
            .open(dir.join("journal"))
        {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Self::checkpoint(
                dir,
                &State {
                    volume: ulid::Ulid::new().0,
                    scope: String::new(),
                    promised: 0,
                    accepted: 0,
                    indexed: 0,
                    tail: BTreeMap::new(),
                },
            )?,
            Err(e) => return Err(e),
        };
        data.seek(SeekFrom::Start(0))?;
        let mut reader = BufReader::new(&data);
        let mut magic = [0; 8];
        reader.read_exact(&mut magic)?;
        let has_footer = if magic == MAGIC {
            true
        } else if magic == LEGACY_MAGIC {
            false
        } else {
            return Err(invalid("invalid WAL voter file"));
        };
        let overhead = if has_footer { 20u64 } else { 12u64 };
        let raw = read_record(&mut reader, false, has_footer)?
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        let (mut state, mut end, len): (State, u64, u64) = (
            bincode::deserialize(&raw).map_err(invalid)?,
            8 + overhead + raw.len() as u64,
            data.metadata()?.len(),
        );
        while end < len {
            let Some(raw) = read_record(&mut reader, true, has_footer)? else {
                break;
            };
            let cmd: Request = bincode::deserialize(&raw).map_err(invalid)?;
            if matches!(state.apply(&cmd, &mut 0), Reply::Rejected | Reply::Gap) {
                return Err(invalid("inconsistent WAL voter history"));
            }
            end += overhead + raw.len() as u64;
        }
        drop(reader);
        // Upgrade legacy v1 journal to v2 on open so future appends always write completion footers.
        if !has_footer {
            data = Self::checkpoint(dir, &state)?;
            end = data.metadata()?.len();
        } else {
            if end != len {
                data.set_len(end)?;
            }
            data.sync_all()?;
            preallocate_keep_size(&data, ROTATE_BYTES + ROTATE_JITTER_BYTES);
        }
        data.seek(SeekFrom::Start(end))?;
        Ok(Self {
            #[cfg(test)]
            syncs: 0,
            _lock: lock,
            dir: dir.to_owned(),
            data,
            length: end,
            state,
        })
    }
    fn checkpoint(dir: &Path, state: &State) -> io::Result<File> {
        let p = dir.join("journal.next");
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .truncate(true)
            .open(&p)?;
        f.write_all(MAGIC)?;
        f.write_all(&record(state)?)?;
        f.sync_all()?;
        preallocate_keep_size(&f, ROTATE_BYTES + ROTATE_JITTER_BYTES);
        std::fs::rename(p, dir.join("journal"))?;
        File::open(dir)?.sync_all()?;
        Ok(f)
    }
    fn rotate_threshold(&self) -> u64 {
        // BUG-140: stagger checkpoint rotation per voter volume across [16 MiB, 20 MiB)
        // so all 3 voters never hit sync_all + fallocate + rename on the exact same wal_seq.
        ROTATE_BYTES + (self.state.volume as u64 % ROTATE_JITTER_BYTES)
    }
    pub(super) fn execute_batch<'a>(
        &mut self,
        requests: impl IntoIterator<Item = &'a Request>,
    ) -> io::Result<Reply> {
        let (rotate, mut data, mut reply, mut txns, mut mutated) = (
            self.length >= self.rotate_threshold(),
            Vec::new(),
            Reply::Rejected,
            0,
            false,
        );
        #[cfg(test)]
        let mut frames = 0usize;
        for req in requests {
            let (prev_promised, prev_scope_empty) =
                (self.state.promised, self.state.scope.is_empty());
            reply = self.state.apply(req, &mut txns);
            if matches!(reply, Reply::Gap | Reply::Rejected) {
                break;
            }
            // BUG-140: an idempotent same-epoch reconnect Prepare changes no durable state
            // (promised & scope are already fsynced on disk), so skip redundant disk append/fsync.
            let changed = match req {
                Request::Prepare { .. } => self.state.promised != prev_promised || prev_scope_empty,
                Request::Append { .. } => true,
            };
            if changed {
                mutated = true;
                if !rotate {
                    append_record(&mut data, req)?;
                }
            }
            #[cfg(test)]
            if matches!(req, Request::Append { .. }) {
                frames += 1;
            }
        }
        if !mutated {
            return Ok(reply);
        }
        if rotate {
            self.data = Self::checkpoint(&self.dir, &self.state)?;
            self.length = self.data.metadata()?.len();
        } else {
            self.data.write_all(&data)?;
            self.data.sync_data()?;
            self.length += data.len() as u64;
        }
        #[cfg(test)]
        if frames != 0 {
            self.syncs += 1;
        }
        Ok(reply)
    }
    #[cfg(test)]
    fn execute(&mut self, req: Request) -> io::Result<Reply> {
        self.execute_batch([&req])
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn promise(j: &mut Journal, epoch: u64, previous: u64, after: u64) -> Vec<(u64, Bytes)> {
        let Reply::Promised { tail, .. } = j
            .execute(Request::Prepare {
                scope: "cluster/cell".into(),
                epoch,
                previous,
                after,
                expected: None,
            })
            .unwrap()
        else {
            panic!("no promise")
        };
        tail
    }
    fn wal(epoch: u64, seq: u64, ts: u64) -> Bytes {
        let mut s = WalSegment::fence_marker_at(epoch, seq, ts, 0);
        s.is_fence_marker = false;
        s.encode().unwrap()
    }
    fn append(j: &mut Journal, epoch: u64, indexed: u64, first: u64, entries: Vec<Bytes>) -> Reply {
        j.execute(Request::Append {
            epoch,
            volume: j.state.volume,
            indexed,
            first,
            entries,
        })
        .unwrap()
    }
    #[test]
    fn promises_survive_two_interrupted_takeovers_and_preserve_the_intersection() {
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let open = |n: usize| Journal::open(dirs[n].path()).unwrap();
        let (mut first, mut second, mut third) = (open(0), open(1), open(2));
        let entries = vec![wal(4, 9, 21), wal(4, 10, 22)];
        for j in [&mut first, &mut second] {
            promise(j, 4, 0, 8);
            assert_eq!(append(j, 4, 8, 9, entries.clone()), Reply::Synced(10));
        }
        drop(first);
        drop(second);
        let mut second = open(1);
        let vol = second.state.volume;
        assert!(promise(&mut third, 5, 4, 8).is_empty());
        assert_eq!(promise(&mut second, 5, 4, 8).len(), 2);
        second.length = second.rotate_threshold();
        assert_eq!(
            promise(&mut second, 6, 4, 9),
            vec![(10, entries[1].clone())]
        );
        drop(second);
        let mut second = open(1);
        assert_eq!(second.state.volume, vol);
        assert_eq!(
            append(&mut second, 4, 10, 11, vec![wal(4, 11, 23)]),
            Reply::Rejected
        );
        assert_eq!(
            promise(&mut second, 7, 4, 9),
            vec![(10, entries[1].clone())]
        );
        assert_eq!(
            append(&mut second, 7, 11, 12, vec![wal(7, 12, 24)]),
            Reply::Synced(12)
        );
        assert_eq!(promise(&mut second, 8, 7, 11), vec![(12, wal(7, 12, 24))]);
        assert_eq!(
            second
                .execute(Request::Prepare {
                    scope: "cluster/other".into(),
                    epoch: 9,
                    previous: 7,
                    after: 0,
                    expected: Some(vol)
                })
                .unwrap(),
            Reply::Rejected
        );
        assert_eq!(
            second
                .execute(Request::Prepare {
                    scope: "cluster/cell".into(),
                    epoch: 9,
                    previous: 7,
                    after: 0,
                    expected: Some(vol ^ 1)
                })
                .unwrap(),
            Reply::Rejected
        );
    }
    #[test]
    fn reconnects_replay_identical_values_without_skipping_or_replacing_slots() {
        let d = tempfile::tempdir().unwrap();
        let mut j = Journal::open(d.path()).unwrap();
        promise(&mut j, 3, 0, 0);
        let (a, b) = (wal(3, 1, 2), wal(3, 2, 3));
        assert_eq!(append(&mut j, 3, 0, 2, vec![b.clone()]), Reply::Gap);
        assert_eq!(
            append(&mut j, 3, 0, 1, vec![a.clone(), b.clone()]),
            Reply::Synced(2)
        );
        assert_eq!(append(&mut j, 3, 0, 1, vec![a.clone()]), Reply::Synced(1));
        assert_eq!(
            append(&mut j, 3, 0, 1, vec![wal(3, 1, 44)]),
            Reply::Rejected
        );
        assert_eq!(
            append(&mut j, 3, 0, 3, vec![wal(3, 3, 4), wal(3, 5, 5)]),
            Reply::Rejected
        );
        assert_eq!(promise(&mut j, 4, 3, 0), vec![(1, a), (2, b)]);
    }
    #[test]
    fn group_sync_retains_individual_records_and_stops_at_the_first_gap() {
        let dir = tempfile::tempdir().unwrap();
        let mut j = Journal::open(dir.path()).unwrap();
        promise(&mut j, 3, 0, 0);
        let vol = j.state.volume;
        let frame = |s| Request::Append {
            epoch: 3,
            volume: vol,
            indexed: 0,
            first: s,
            entries: vec![wal(3, s, s)],
        };
        let pos = j.length;
        assert_eq!(
            j.execute_batch(&[frame(1), frame(2)]).unwrap(),
            Reply::Synced(2)
        );
        assert_eq!(j.syncs, 1);
        let mut bytes = record(&frame(1)).unwrap();
        bytes.extend(record(&frame(2)).unwrap());
        assert_eq!(
            std::fs::read(dir.path().join("journal")).unwrap()[pos as usize..],
            bytes
        );
        assert_eq!(
            j.execute_batch(&[frame(3), frame(5), frame(4)]).unwrap(),
            Reply::Gap
        );
        drop(j);
        let mut j = Journal::open(dir.path()).unwrap();
        assert_eq!(
            promise(&mut j, 4, 3, 0),
            vec![(1, wal(3, 1, 1)), (2, wal(3, 2, 2)), (3, wal(3, 3, 3))]
        );
    }
    #[test]
    fn failed_group_write_cannot_produce_a_durable_reply() {
        let dir = tempfile::tempdir().unwrap();
        let mut j = Journal::open(dir.path()).unwrap();
        promise(&mut j, 3, 0, 0);
        let vol = j.state.volume;
        let frames = [1, 2].map(|s| Request::Append {
            epoch: 3,
            volume: vol,
            indexed: 0,
            first: s,
            entries: vec![wal(3, s, s)],
        });
        j.data = File::open(dir.path().join("journal")).unwrap();
        assert!(j.execute_batch(&frames).is_err());
        drop(j);
        assert!(promise(&mut Journal::open(dir.path()).unwrap(), 4, 3, 0).is_empty());
    }
    #[test]
    fn cold_open_trims_only_torn_tails_and_refuses_complete_record_damage() {
        let d = tempfile::tempdir().unwrap();
        let open = || Journal::open(d.path());
        let mut j = open().unwrap();
        assert!(open().is_err());
        promise(&mut j, 2, 0, 0);
        let a = wal(2, 1, 1);
        assert_eq!(append(&mut j, 2, 0, 1, vec![a.clone()]), Reply::Synced(1));
        let end = j.length;
        let mut bytes = record(&Request::Append {
            epoch: 2,
            volume: j.state.volume,
            indexed: 0,
            first: 2,
            entries: vec![wal(2, 2, 2)],
        })
        .unwrap();
        j.data.write_all(&bytes[..bytes.len() - 7]).unwrap();
        j.data.sync_data().unwrap();
        drop(j);
        let mut j = open().unwrap();
        assert_eq!(j.length, end);
        assert_eq!(promise(&mut j, 3, 2, 0), vec![(1, a.clone())]);
        // BUG-23: zeroed EOF tail from power loss is truncated cleanly.
        let zend = j.length;
        j.data.write_all(&[0u8; 64]).unwrap();
        j.data.sync_data().unwrap();
        drop(j);
        let mut j = open().unwrap();
        assert_eq!(j.length, zend);
        bytes[13] ^= 1;
        j.data.write_all(&bytes).unwrap();
        j.data.sync_data().unwrap();
        drop(j);
        assert!(matches!(open(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    }
    #[test]
    fn test_bug109_multiblock_torn_zero_tail_and_legacy_v1_upgrade() {
        // 1) Multi-block torn write over preallocated zero extents (`SMDBVOT2` + trailing `SMDBVEND`).
        let d = tempfile::tempdir().unwrap();
        let mut j = Journal::open(d.path()).unwrap();
        promise(&mut j, 2, 0, 0);
        let a = wal(2, 1, 1);
        assert_eq!(append(&mut j, 2, 0, 1, vec![a.clone()]), Reply::Synced(1));
        let end = j.length;
        // Build a large record (> 4 KiB) and simulate block 0 hitting disk while block 1+footer remain zeros.
        let large_entry = Bytes::from(vec![0xABu8; 8192]);
        let full = record(&Request::Append {
            epoch: 2,
            volume: j.state.volume,
            indexed: 0,
            first: 2,
            entries: vec![large_entry],
        })
        .unwrap();
        assert!(full.len() > 8192);
        let mut torn = full.clone();
        // Zero everything after the first 4096 bytes (including the 8-byte `SMDBVEND` footer).
        torn[4096..].fill(0);
        j.data.write_all(&torn).unwrap();
        j.data.sync_data().unwrap();
        drop(j);
        let mut j = Journal::open(d.path()).unwrap();
        assert_eq!(
            j.length, end,
            "multi-block torn zero tail must be trimmed cleanly"
        );
        assert_eq!(promise(&mut j, 3, 2, 0), vec![(1, a.clone())]);

        // 2) Complete record with valid `SMDBVEND` footer but flipped payload bit MUST still fail.
        let mut bad = full;
        bad[200] ^= 0x80;
        j.data.write_all(&bad).unwrap();
        j.data.sync_data().unwrap();
        drop(j);
        assert!(
            matches!(Journal::open(d.path()), Err(e) if e.kind() == io::ErrorKind::InvalidData),
            "corrupted complete record with valid footer must return InvalidData"
        );

        // 3) Legacy `SMDBVOT1` file (no 8-byte `END_MARKER` footer) must open cleanly and upgrade to v2.
        let d_v1 = tempfile::tempdir().unwrap();
        let st = State {
            volume: ulid::Ulid::new().0,
            scope: "cluster/cell".to_string(),
            promised: 4,
            accepted: 4,
            indexed: 0,
            tail: vec![(1, a.clone())].into_iter().collect(),
        };
        let payload = bincode::serialize(&st).unwrap();
        let len_le = (payload.len() as u32).to_le_bytes();
        let mut v1 = Vec::new();
        v1.extend_from_slice(LEGACY_MAGIC);
        v1.extend_from_slice(&len_le);
        v1.extend_from_slice(&crc32fast::hash(&len_le).to_le_bytes());
        v1.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
        v1.extend_from_slice(&payload);
        std::fs::write(d_v1.path().join("journal"), &v1).unwrap();
        let mut j_v1 = Journal::open(d_v1.path()).unwrap();
        assert_eq!(promise(&mut j_v1, 5, 4, 0), vec![(1, a)]);
        drop(j_v1);
        let upgraded = std::fs::read(d_v1.path().join("journal")).unwrap();
        assert_eq!(
            &upgraded[..8],
            MAGIC,
            "legacy v1 journal must auto-upgrade to SMDBVOT2"
        );
    }
    #[test]
    fn test_bug129_voter_sector_straddling_footer_and_header_torn_writes() {
        let d = tempfile::tempdir().unwrap();
        let mut j = Journal::open(d.path()).unwrap();
        promise(&mut j, 2, 0, 0);
        let a = wal(2, 1, 1);
        assert_eq!(append(&mut j, 2, 0, 1, vec![a.clone()]), Reply::Synced(1));
        let end = j.length;
        let full = record(&Request::Append {
            epoch: 2,
            volume: j.state.volume,
            indexed: 0,
            first: 2,
            entries: vec![wal(2, 2, 2)],
        })
        .unwrap();

        // 1) Footer straddling sector boundary: `SMDB\0\0\0\0` + zero tail to EOF -> clean trim!
        let mut torn_footer = full.clone();
        let fstart = torn_footer.len() - 8;
        torn_footer[fstart + 4..].fill(0);
        torn_footer.extend_from_slice(&[0u8; 64]);
        j.data.write_all(&torn_footer).unwrap();
        j.data.sync_data().unwrap();
        drop(j);
        let mut j = Journal::open(d.path()).unwrap();
        assert_eq!(j.length, end);
        assert_eq!(promise(&mut j, 3, 2, 0), vec![(1, a.clone())]);

        // 2) Header straddling sector boundary: bytes 0..4 written, bytes 4..12 + rest all zeros -> clean trim!
        let end2 = j.length;
        let mut torn_hdr = full.clone();
        torn_hdr[4..].fill(0);
        j.data.write_all(&torn_hdr).unwrap();
        j.data.sync_data().unwrap();
        drop(j);
        let mut j = Journal::open(d.path()).unwrap();
        assert_eq!(j.length, end2);

        // 3) Corrupted complete record footer (`SMDBVENE`) MUST still fail closed with InvalidData.
        let mut bad_footer = full;
        *bad_footer.last_mut().unwrap() ^= 1;
        j.data.write_all(&bad_footer).unwrap();
        j.data.sync_data().unwrap();
        drop(j);
        assert!(matches!(
            Journal::open(d.path()),
            Err(e) if e.kind() == io::ErrorKind::InvalidData
        ));
    }

    #[test]
    fn bug140_idempotent_same_epoch_prepare_skips_disk_append_and_rotation_is_staggered() {
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let mut j1 = Journal::open(d1.path()).unwrap();
        let j2 = Journal::open(d2.path()).unwrap();

        // Staggered rotation threshold stays within [ROTATE_BYTES, ROTATE_BYTES + ROTATE_JITTER_BYTES)
        assert!(j1.rotate_threshold() >= ROTATE_BYTES);
        assert!(j1.rotate_threshold() < ROTATE_BYTES + ROTATE_JITTER_BYTES);
        assert!(j2.rotate_threshold() >= ROTATE_BYTES);
        assert!(j2.rotate_threshold() < ROTATE_BYTES + ROTATE_JITTER_BYTES);

        // First Prepare for epoch 1 MUST persist to disk.
        let len0 = j1.length;
        promise(&mut j1, 1, 0, 0);
        let len1 = j1.length;
        assert!(len1 > len0, "new epoch promise must be written to journal");

        // Idempotent reconnect Prepare for the SAME epoch/scope MUST NOT grow journal or fsync.
        promise(&mut j1, 1, 0, 0);
        assert_eq!(
            j1.length, len1,
            "idempotent same-epoch Prepare must skip redundant journal write"
        );

        // Higher epoch Prepare MUST persist to disk.
        promise(&mut j1, 2, 1, 0);
        assert!(
            j1.length > len1,
            "higher epoch promise must be written to journal"
        );
    }
}
