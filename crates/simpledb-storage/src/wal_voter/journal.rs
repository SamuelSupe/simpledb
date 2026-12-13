use super::{MAX_FRAME, MAX_TAIL, Reply, Request, VolumeId, invalid};
use crate::wal::WalSegment;
use crate::wal_archive::MAX_ENTRY_BYTES;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const MAGIC: &[u8] = b"SMDBVOT1";
const ROTATE_BYTES: u64 = 16 << 20;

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
                // A new owner can itself fail between promising and publishing
                // recovery. Keep the last activated epoch until an append from
                // a later owner proves that the old tail is safely indexed.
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

#[derive(Default)]
struct SyncStats {
    syncs: u64,
    frames: u64,
    entries: u64,
    txns: u64,
    rotations: u64,
}

pub(super) struct Journal {
    stats: SyncStats,
    _lock: File,
    dir: PathBuf,
    data: File,
    length: u64,
    state: State,
}

fn record(value: &impl Serialize) -> io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    append_record(&mut buf, value)?;
    Ok(buf)
}

fn append_record(buf: &mut Vec<u8>, value: &impl Serialize) -> io::Result<()> {
    let start = buf.len();
    buf.resize(start + 12, 0);
    bincode::serialize_into(&mut *buf, value).map_err(invalid)?;
    let buf = &mut buf[start..];
    let n = buf.len() - 12;
    if n == 0 || n > MAX_FRAME {
        return Err(invalid("WAL voter record too large"));
    }
    let len = (n as u32).to_le_bytes();
    let body_crc = crc32fast::hash(&buf[12..]);
    buf[..4].copy_from_slice(&len);
    buf[4..8].copy_from_slice(&crc32fast::hash(&len).to_le_bytes());
    buf[8..12].copy_from_slice(&body_crc.to_le_bytes());
    Ok(())
}

fn read_record(reader: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut h = [0u8; 12];
    reader.read_exact(&mut h)?;
    let n = u32::from_le_bytes(h[..4].try_into().unwrap()) as usize;
    if crc32fast::hash(&h[..4]).to_le_bytes() != h[4..8] || n == 0 || n > MAX_FRAME {
        return Err(invalid("WAL voter record length"));
    }
    let mut body = vec![0; n];
    reader.read_exact(&mut body)?;
    if crc32fast::hash(&body).to_le_bytes() != h[8..12] {
        return Err(invalid("WAL voter record checksum"));
    }
    Ok(body)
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
        let path = dir.join("journal");
        let mut data = match OpenOptions::new().read(true).write(true).open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let state = State {
                    volume: ulid::Ulid::new().0,
                    scope: String::new(),
                    promised: 0,
                    accepted: 0,
                    indexed: 0,
                    tail: BTreeMap::new(),
                };
                Self::checkpoint(dir, &state)?
            }
            Err(e) => return Err(e),
        };
        data.seek(SeekFrom::Start(0))?;
        let mut reader = BufReader::new(&data);
        let mut magic = [0; 8];
        reader.read_exact(&mut magic)?;
        if magic != MAGIC {
            return Err(invalid("invalid WAL voter file"));
        }
        let raw = read_record(&mut reader)?;
        let mut state: State = bincode::deserialize(&raw).map_err(invalid)?;
        let mut end = 20 + raw.len() as u64;
        let len = data.metadata()?.len();
        while end < len {
            let raw = match read_record(&mut reader) {
                Ok(raw) => raw,
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e),
            };
            let cmd: Request = bincode::deserialize(&raw).map_err(invalid)?;
            if matches!(state.apply(&cmd, &mut 0), Reply::Rejected | Reply::Gap) {
                return Err(invalid("inconsistent WAL voter history"));
            }
            end += 12 + raw.len() as u64;
        }
        drop(reader);
        // Only an incomplete final write may be removed. A complete frame
        // with a bad checksum could contain the sole surviving chosen value.
        if end != len {
            data.set_len(end)?;
        }
        data.sync_all()?;
        data.seek(SeekFrom::Start(end))?;
        Ok(Self {
            stats: SyncStats::default(),
            _lock: lock,
            dir: dir.to_owned(),
            data,
            length: end,
            state,
        })
    }

    fn checkpoint(dir: &Path, state: &State) -> io::Result<File> {
        let path = dir.join("journal.next");
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .truncate(true)
            .open(&path)?;
        file.write_all(MAGIC)?;
        file.write_all(&record(state)?)?;
        file.sync_all()?;
        std::fs::rename(path, dir.join("journal"))?;
        File::open(dir)?.sync_all()?;
        Ok(file)
    }

    // The writer is exclusive. On an I/O error its owner must drop the
    // journal and all outstanding replies, including any valid prefix.
    pub(super) fn execute_batch<'a>(
        &mut self,
        requests: impl IntoIterator<Item = &'a Request>,
    ) -> io::Result<Reply> {
        let rotate = self.length >= ROTATE_BYTES;
        let mut data = Vec::new();
        let mut reply = Reply::Rejected;
        let mut frames = 0;
        let mut entries = 0;
        let mut txns = 0;
        for request in requests {
            reply = self.state.apply(request, &mut txns);
            if matches!(reply, Reply::Gap | Reply::Rejected) {
                // An earlier valid frame can be replayed after reconnect.
                // Never acknowledge the suffix beyond the failed frame.
                break;
            }
            if !rotate {
                append_record(&mut data, request)?;
            }
            if let Request::Append { entries: batch, .. } = request {
                frames += 1;
                entries += batch.len() as u64;
            }
        }
        if frames == 0 && !matches!(reply, Reply::Promised { .. }) {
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
        if frames != 0 {
            let s = &mut self.stats;
            s.syncs += 1;
            s.rotations += u64::from(rotate);
            s.frames += frames;
            s.entries += entries;
            s.txns += txns;
            if s.syncs.is_multiple_of(256) {
                tracing::info!(
                    syncs = s.syncs,
                    rotations = s.rotations,
                    frames = s.frames,
                    entries = s.entries,
                    txns = s.txns,
                    "wal_voter_sync"
                );
            }
        }
        Ok(reply)
    }

    #[cfg(test)]
    fn execute(&mut self, request: Request) -> io::Result<Reply> {
        self.execute_batch([&request])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn promise(j: &mut Journal, epoch: u64, previous: u64, after: u64) -> Vec<(u64, Bytes)> {
        let reply = j
            .execute(Request::Prepare {
                scope: "cluster/cell".into(),
                epoch,
                previous,
                after,
                expected: None,
            })
            .unwrap();
        let Reply::Promised { tail, .. } = reply else {
            panic!("voter did not promise");
        };
        tail
    }

    fn wal(epoch: u64, seq: u64, ts: u64) -> Bytes {
        let mut segment = WalSegment::fence_marker_at(epoch, seq, ts, 0);
        segment.is_fence_marker = false;
        segment.encode().unwrap()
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
        let mut first = open(0);
        let mut second = open(1);
        let mut third = open(2);
        let entries = vec![wal(4, 9, 21), wal(4, 10, 22)];
        for j in [&mut first, &mut second] {
            promise(j, 4, 0, 8);
            assert_eq!(append(j, 4, 8, 9, entries.clone()), Reply::Synced(10));
        }
        drop(first);
        // The new owner has only one of the two records' replicas and
        // crashes before the last entry is published.
        drop(second);
        let mut second = open(1);
        let volume = second.state.volume;
        assert!(promise(&mut third, 5, 4, 8).is_empty());
        assert_eq!(promise(&mut second, 5, 4, 8).len(), 2);
        second.length = ROTATE_BYTES;
        assert_eq!(
            promise(&mut second, 6, 4, 9),
            vec![(10, entries[1].clone())]
        );
        drop(second);
        let mut second = open(1);
        assert_eq!(second.state.volume, volume);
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
                    expected: Some(volume)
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
                    expected: Some(volume ^ 1)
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
        let a = wal(3, 1, 2);
        let b = wal(3, 2, 3);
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
        let volume = j.state.volume;
        let frame = |s| Request::Append {
            epoch: 3,
            volume,
            indexed: 0,
            first: s,
            entries: vec![wal(3, s, s)],
        };
        let pos = j.length;
        assert_eq!(
            j.execute_batch(&[frame(1), frame(2)]).unwrap(),
            Reply::Synced(2)
        );
        assert_eq!(j.stats.syncs, 1);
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
        let volume = j.state.volume;
        let frames = [1, 2].map(|s| Request::Append {
            epoch: 3,
            volume,
            indexed: 0,
            first: s,
            entries: vec![wal(3, s, s)],
        });
        j.data = File::open(dir.path().join("journal")).unwrap();
        assert!(j.execute_batch(&frames).is_err());
        drop(j);
        let mut j = Journal::open(dir.path()).unwrap();
        assert!(promise(&mut j, 4, 3, 0).is_empty());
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
        let bytes = record(&Request::Append {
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
        assert_eq!(promise(&mut j, 3, 2, 0), vec![(1, a)]);
        let mut bytes = bytes;
        bytes[13] ^= 1;
        j.data.write_all(&bytes).unwrap();
        j.data.sync_data().unwrap();
        drop(j);
        assert!(matches!(open(),Err(e) if e.kind()==io::ErrorKind::InvalidData));
    }
}
