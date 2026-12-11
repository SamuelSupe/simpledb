use crate::wal::WalSegment;
use bytes::Bytes;
use std::fs::File;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom};
const MAGIC: &[u8; 8] = b"SDBAPP01";
const DONE: &[u8; 8] = b"SDBEND01";
pub(super) const HEADER: usize = 40;
pub(super) const FOOTER: usize = 20;

pub(super) fn invalid(msg: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, msg)
}
fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}
fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
}
pub(super) fn header(seq: u64, epoch: u64, bytes: &[u8]) -> [u8; HEADER] {
    let mut h = [0; HEADER];
    h[..8].copy_from_slice(MAGIC);
    h[8..16].copy_from_slice(&seq.to_le_bytes());
    h[16..24].copy_from_slice(&epoch.to_le_bytes());
    h[24..32].copy_from_slice(&(bytes.len() as u64).to_le_bytes());
    h[32..36].copy_from_slice(&crc32fast::hash(bytes).to_le_bytes());
    let crc = crc32fast::hash(&h[..36]);
    h[36..].copy_from_slice(&crc.to_le_bytes());
    h
}
pub(super) fn footer(h: &[u8; HEADER]) -> [u8; FOOTER] {
    let mut f = [0; FOOTER];
    f[..8].copy_from_slice(DONE);
    f[8..16].copy_from_slice(&h[8..16]);
    f[16..].copy_from_slice(&h[36..]);
    f
}

#[derive(Clone, Copy)]
pub(super) struct FrameRef {
    pub offset: u64,
    pub size: usize,
    pub crc: u32,
}
impl FrameRef {
    pub fn read(self, file: &mut File) -> io::Result<Bytes> {
        file.seek(SeekFrom::Start(self.offset))?;
        let mut data = vec![0; self.size];
        file.read_exact(&mut data)?;
        if crc32fast::hash(&data) != self.crc {
            return Err(invalid("sealed WAL payload checksum"));
        }
        Ok(Bytes::from(data))
    }
}
pub(super) fn scan(
    file: &mut File,
    mut visit: impl FnMut(u64, FrameRef, Bytes) -> io::Result<()>,
) -> io::Result<(u64, Option<u64>)> {
    file.rewind()?;
    let end = file.metadata()?.len();
    let mut offset = 0;
    let mut previous: Option<u64> = None;
    let mut tail_seq = None;
    while offset < end {
        let mut h = [0; HEADER];
        let available = (end - offset).min(HEADER as u64) as usize;
        file.read_exact(&mut h[..available])?;
        if h[..available.min(8)] != MAGIC[..available.min(8)] {
            return Err(invalid("append WAL frame magic"));
        }
        if available < HEADER {
            tail_seq = if available >= 16 {
                Some(u64_at(&h, 8))
            } else {
                previous.and_then(|s| s.checked_add(1))
            };
            break;
        }
        if u32_at(&h, 36) != crc32fast::hash(&h[..36]) {
            return Err(invalid("append WAL header checksum"));
        }
        let (seq, epoch, size) = (u64_at(&h, 8), u64_at(&h, 16), u64_at(&h, 24));
        if previous.is_some_and(|s| s.checked_add(1) != Some(seq)) {
            return Err(invalid("append WAL sequence gap"));
        }
        let after_header = end - offset - HEADER as u64;
        if size > after_header {
            tail_seq = Some(seq);
            break;
        }
        let mut payload =
            vec![0; usize::try_from(size).map_err(|_| invalid("append WAL frame too large"))?];
        file.read_exact(&mut payload)?;
        if crc32fast::hash(&payload) != u32_at(&h, 32) {
            return Err(invalid("append WAL payload checksum"));
        }
        let n = (after_header - size).min(FOOTER as u64) as usize;
        let mut marker = [0; FOOTER];
        file.read_exact(&mut marker[..n])?;
        if marker[..n] != footer(&h)[..n] {
            return Err(invalid("append WAL completion marker"));
        }
        if n < FOOTER {
            tail_seq = Some(seq);
            break;
        }
        let segment =
            WalSegment::decode(&payload).map_err(|e| io::Error::new(ErrorKind::InvalidData, e))?;
        if segment.wal_seq != seq || segment.writer_epoch != epoch {
            return Err(invalid("append WAL segment identity"));
        }
        visit(
            seq,
            FrameRef {
                offset: offset + HEADER as u64,
                size: payload.len(),
                crc: u32_at(&h, 32),
            },
            Bytes::from(payload),
        )?;
        previous = Some(seq);
        offset += HEADER as u64 + size + FOOTER as u64;
    }
    Ok((offset, tail_seq))
}
