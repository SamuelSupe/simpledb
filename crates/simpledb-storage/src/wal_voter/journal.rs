use super::{MAX_FRAME, MAX_TAIL, Reply, Request, VolumeId};
use crate::{prelude::*, rest_all_zero, u32_le, wal::WalSegment, wal_archive::MAX_ENTRY_BYTES};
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
fn preallocate_keep_size(_f: &File, _len: u64) {
    #[cfg(target_os = "linux")]
    let _ = rustix::fs::fallocate(_f, rustix::fs::FallocateFlags::KEEP_SIZE, 0, _len);
}
def_struct! {
    #[derive(Default, Serialize, Deserialize)]
    struct State { volume: VolumeId, scope: String, promised: u64, accepted: u64, indexed: u64, tail: BTreeMap<u64, B> }
    pub(super) struct Journal { #[cfg(test)] syncs: u64, _lock: File, dir: PathBuf, data: File, length: u64, state: State }
}
impl State {
    def_fns! {
    fn apply(&mut self, req: &Request, txns: &mut u64) -> Reply {
        match req {
            Request::Prepare { scope, epoch, previous, after, expected } => {
                let bad = *epoch == 0 || *epoch < self.promised || scope.is_empty()
                    || scope.len() > 4096 || (!self.scope.is_empty() && scope != &self.scope)
                    || expected.is_some_and(|v| v != self.volume);
                ret_if!(bad, Reply::Rejected);
                self.scope.clone_from(scope);
                self.promised = *epoch;
                let tail = pick!(self.accepted == *previous =>
                    self.tail.range(after.saturating_add(1)..).map(|(&k, v)| (k, v.clone())).collect() ; vec![]);
                Reply::Promised { volume: self.volume, tail }
            }
            Request::Append { epoch, volume, indexed, first, entries } => {
                let bad = *epoch == 0 || *epoch != self.promised || *volume != self.volume
                    || *first <= *indexed || entries.is_empty() || entries.len() > MAX_TAIL;
                ret_if!(bad, Reply::Rejected);
                let last = some_or!(first.checked_add(entries.len() as u64 - 1) => return Reply::Rejected);
                let same = self.accepted == *epoch;
                let loc = pick!(same => self.tail.last_key_value().map_or(self.indexed, |(&s, _)| s) ; 0);
                ret_if!(*first > loc.max(*indexed).saturating_add(1), Reply::Gap);
                let ov = last.saturating_sub(*indexed) > MAX_TAIL as u64 || (same && *first <= self.indexed);
                ret_if!(ov, Reply::Rejected);
                let mut cnt = 0;
                for (i, b) in entries.iter().enumerate() {
                    let seq = *first + i as u64;
                    let dup = same && self.tail.get(&seq).is_some_and(|x| x != b);
                    ret_if!(b.len() > MAX_ENTRY_BYTES || dup, Reply::Rejected);
                    let seg = ok_or!(WalSegment::decode(b) => return Reply::Rejected);
                    ret_if!(seg.writer_epoch != *epoch || seg.wal_seq != seq || seg.is_fence_marker, Reply::Rejected);
                    cnt += seg.records.len() as u64;
                }
                *txns += cnt;
                when!(!same => (self.accepted, self.indexed) = (*epoch, *indexed); self.tail.clear());
                self.indexed = self.indexed.max(*indexed);
                while self.tail.first_key_value().is_some_and(|(&k, _)| k <= self.indexed) {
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
}
def_fns! {
    fn record(v: &impl Serialize) -> io::Result<Vec<u8>> { let mut b = Vec::new(); append_record(&mut b, v)?; Ok(b) }
    fn read_exact_or_eof(r: &mut impl Read, buf: &mut [u8]) -> io::Result<bool> {
        match r.read_exact(buf) { Ok(()) => Ok(true), Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(false), Err(e) => Err(e) }
    }
    fn append_record(buf: &mut Vec<u8>, value: &impl Serialize) -> io::Result<()> {
        let st = buf.len();
        buf.resize(st + 12, 0);
        bincode::serialize_into(&mut *buf, value).map_err(inv)?;
        let frame = &mut buf[st..];
        let n = frame.len() - 12;
        bail_if!(n == 0 || n > MAX_FRAME, inv("WAL voter record too large"));
        let len = (n as u32).to_le_bytes();
        (frame[..4].copy_from_slice(&len), frame[4..8].copy_from_slice(&crc32fast::hash(&len).to_le_bytes()));
        let crc = crc32fast::hash(&frame[12..]).to_le_bytes();
        frame[8..12].copy_from_slice(&crc);
        buf.extend_from_slice(END_MARKER);
        Ok(())
    }
    fn read_record(r: &mut impl Read, z_eof: bool, footer: bool) -> io::Result<Option<Vec<u8>>> {
    let mut h = [0u8; 12];
    ret_if!(!read_exact_or_eof(r, &mut h)?, Ok(None));
    when!(z_eof && h == [0; 12] => return pick!(rest_all_zero(r)? => Ok(None) ; Err(inv("voter record len"))));
    let n = u32_le(&h, 0) as usize;
    if crc32fast::hash(&h[..4]).to_le_bytes() != h[4..8] || n == 0 || n > MAX_FRAME {
        ret_if!(z_eof && footer && h[7] == 0 && h[8..12] == [0; 4] && rest_all_zero(r)?, Ok(None));
        return Err(inv("WAL voter record length"));
    }
    let mut body = vec![0; n];
    ret_if!(!read_exact_or_eof(r, &mut body)?, Ok(None));
    if footer {
        let mut f = [0u8; 8];
        ret_if!(!read_exact_or_eof(r, &mut f)?, Ok(None));
        if f != *END_MARKER {
            ret_if!(z_eof && crate::torn_zero_prefix(&f, END_MARKER, &[], r)?, Ok(None));
            return Err(inv("WAL voter record footer"));
        }
    }
    if crc32fast::hash(&body).to_le_bytes() != h[8..12] {
        ret_if!(!footer && z_eof && body.iter().all(|&b| b == 0) && rest_all_zero(r)?, Ok(None));
        return Err(inv("WAL voter record checksum"));
    }
    Ok(Some(body))
}
}
impl Journal {
    def_fns! {
    pub(super) fn open(dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let lock = OpenOptions::new().write(true).create(true).truncate(false)
            .open(dir.join("voter.lock"))?;
        lock.try_lock()?;
        let mut data = match OpenOptions::new().read(true).write(true).open(dir.join("journal")) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                Self::checkpoint(dir, &State { volume: ulid::Ulid::new().0, ..Default::default() })?
            }
            Err(e) => return Err(e),
        };
        data.seek(SeekFrom::Start(0))?;
        let (mut rd, mut magic) = (BufReader::new(&data), [0; 8]);
        rd.read_exact(&mut magic)?;
        let has_footer = match magic.as_slice() {
            m if m == MAGIC => true,
            m if m == LEGACY_MAGIC => false,
            _ => return Err(inv("invalid WAL voter file")),
        };
        let ovh = pick!(has_footer => 20u64 ; 12u64);
        let raw = read_record(&mut rd, false, has_footer)?
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        let mut state: State = bincode::deserialize(&raw).map_err(inv)?;
        let (mut end, len) = (8 + ovh + raw.len() as u64, data.metadata()?.len());
        while end < len {
            let raw = some_or!(read_record(&mut rd, true, has_footer)? => break);
            let cmd: Request = bincode::deserialize(&raw).map_err(inv)?;
            let bad = matches!(state.apply(&cmd, &mut 0), Reply::Rejected | Reply::Gap);
            bail_if!(bad, inv("inconsistent WAL voter history"));
            end += ovh + raw.len() as u64;
        }
        drop(rd);
        if !has_footer {
            data = Self::checkpoint(dir, &state)?;
            end = data.metadata()?.len();
        } else {
            when!(end != len => data.set_len(end)?);
            data.sync_all()?;
            preallocate_keep_size(&data, ROTATE_BYTES + ROTATE_JITTER_BYTES);
        }
        data.seek(SeekFrom::Start(end))?;
        Ok(Self {
            #[cfg(test)]
            syncs: 0,
            _lock: lock, dir: dir.to_owned(), data, length: end, state,
        })
    }
    fn checkpoint(dir: &Path, state: &State) -> io::Result<File> {
        let p = dir.join("journal.next");
        let mut f = OpenOptions::new().create(true).write(true).read(true).truncate(true).open(&p)?;
        (f.write_all(MAGIC)?, f.write_all(&record(state)?)?, f.sync_all()?);
        preallocate_keep_size(&f, ROTATE_BYTES + ROTATE_JITTER_BYTES);
        std::fs::rename(p, dir.join("journal"))?;
        File::open(dir)?.sync_all()?;
        Ok(f)
    }
    fn rotate_threshold(&self) -> u64 {
        ROTATE_BYTES + (self.state.volume as u64 % ROTATE_JITTER_BYTES)
    }
    pub(super) fn execute_batch<'a>(
        &mut self, requests: impl IntoIterator<Item = &'a Request>,
    ) -> io::Result<Reply> {
        let rot = self.length >= self.rotate_threshold();
        let (mut data, mut reply, mut txns, mut mutated) = (Vec::new(), Reply::Rejected, 0, false);
        #[cfg(test)]
        let mut frames = 0usize;
        for req in requests {
            let (prev_p, prev_e) = (self.state.promised, self.state.scope.is_empty());
            reply = self.state.apply(req, &mut txns);
            brk_if!(matches!(reply, Reply::Gap | Reply::Rejected));
            if matches!(req, Request::Append { .. }) || self.state.promised != prev_p || prev_e {
                mutated = true;
                when!(!rot => append_record(&mut data, req)?);
            }
            #[cfg(test)]
            when!(matches!(req, Request::Append { .. }) => frames += 1);
        }
        ret_if!(!mutated, Ok(reply));
        if rot {
            self.data = Self::checkpoint(&self.dir, &self.state)?;
            self.length = self.data.metadata()?.len();
        } else {
            (self.data.write_all(&data)?, self.data.sync_data()?);
            self.length += data.len() as u64;
        }
        #[cfg(test)]
        when!(frames != 0 => self.syncs += 1);
        Ok(reply)
    }
    #[cfg(test)]
    fn execute(&mut self, req: Request) -> io::Result<Reply> {
        self.execute_batch([&req])
    }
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
