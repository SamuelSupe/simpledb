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
fn u64_at(b: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(b[i..i + 8].try_into().unwrap())
}
fn u32_at(b: &[u8], i: usize) -> u32 {
    u32::from_le_bytes(b[i..i + 4].try_into().unwrap())
}
pub(super) fn header(seq: u64, epoch: u64, bytes: &[u8]) -> [u8; HEADER] {
    let mut h = [0; HEADER];
    h[..8].copy_from_slice(MAGIC);
    h[8..16].copy_from_slice(&seq.to_le_bytes());
    h[16..24].copy_from_slice(&epoch.to_le_bytes());
    h[24..32].copy_from_slice(&(bytes.len() as u64).to_le_bytes());
    h[32..36].copy_from_slice(&crc32fast::hash(bytes).to_le_bytes());
    let hcrc = crc32fast::hash(&h[..36]).to_le_bytes();
    h[36..].copy_from_slice(&hcrc);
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
fn remainder_all_zero(file: &mut File, prefix: &[u8]) -> io::Result<bool> {
    if prefix.iter().any(|&b| b != 0) {
        return Ok(false);
    }
    let mut buf = [0u8; 4096];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            return Ok(true);
        }
        if buf[..n].iter().any(|&b| b != 0) {
            return Ok(false);
        }
    }
}
pub(super) fn scan(
    file: &mut File,
    mut visit: impl FnMut(u64, FrameRef, Bytes) -> io::Result<()>,
) -> io::Result<(u64, Option<u64>)> {
    file.rewind()?;
    let (end, mut offset, mut prev, mut tail_seq) =
        (file.metadata()?.len(), 0u64, None::<u64>, None);
    while offset < end {
        let (mut h, avail) = ([0; HEADER], (end - offset).min(HEADER as u64) as usize);
        file.read_exact(&mut h[..avail])?;
        // BUG-23: an all-zero EOF tail from power-loss file extension is a torn uncommitted write, not header corruption.
        if h[0] == 0 && remainder_all_zero(file, &h[..avail])? {
            tail_seq = prev.and_then(|s| s.checked_add(1));
            break;
        }
        if h[..avail.min(8)] != MAGIC[..avail.min(8)] {
            // BUG-129: Header magic straddling a sector boundary over zero-extended file tail.
            let mlen = avail.min(8);
            let z = h[..mlen].iter().position(|&b| b == 0).unwrap_or(mlen);
            if z < mlen && h[..z] == MAGIC[..z] && remainder_all_zero(file, &h[z..avail])? {
                tail_seq = prev.and_then(|s| s.checked_add(1));
                break;
            }
            return Err(invalid("append WAL frame magic"));
        }
        if avail < HEADER {
            tail_seq = if avail >= 16 {
                Some(u64_at(&h, 8))
            } else {
                prev.and_then(|s| s.checked_add(1))
            };
            break;
        }
        if u32_at(&h, 36) != crc32fast::hash(&h[..36]) {
            // BUG-129: Header straddling a sector boundary (bytes 8..=39) over zero-extended tail.
            // A committed frame always has a non-zero `SDBEND01` footer after the header, so
            // `remainder_all_zero` cannot falsely match a corrupted committed frame.
            if h[39] == 0 && remainder_all_zero(file, &[])? {
                tail_seq = prev.and_then(|s| s.checked_add(1));
                break;
            }
            return Err(invalid("append WAL header checksum"));
        }
        let (seq, epoch, size) = (u64_at(&h, 8), u64_at(&h, 16), u64_at(&h, 24));
        if prev.is_some_and(|s| s.checked_add(1) != Some(seq)) {
            return Err(invalid("append WAL sequence gap"));
        }
        let after = end - offset - HEADER as u64;
        if size > after {
            tail_seq = Some(seq);
            break;
        }
        let mut payload =
            vec![0; usize::try_from(size).map_err(|_| invalid("append WAL frame too large"))?];
        file.read_exact(&mut payload)?;
        let (n, mut marker) = ((after - size).min(FOOTER as u64) as usize, [0; FOOTER]);
        file.read_exact(&mut marker[..n])?;
        let exp = footer(&h);
        let crc_ok = crc32fast::hash(&payload) == u32_at(&h, 32);
        let marker_ok = marker[..n] == exp[..n];
        if !crc_ok || !marker_ok {
            // BUG-70 + BUG-129: power-loss extent extension can leave a written header followed by
            // zeroed payload/footer, or a sector-straddling prefix of `exp` followed by zeros to EOF.
            let m = marker[..n]
                .iter()
                .zip(&exp[..n])
                .position(|(a, b)| a != b)
                .unwrap_or(n);
            let torn_footer_zero_tail = if !crc_ok {
                marker[..n].iter().all(|&b| b == 0)
            } else {
                m < n && marker[m..n].iter().all(|&b| b == 0)
            };
            if torn_footer_zero_tail && remainder_all_zero(file, &[])? {
                tail_seq = Some(seq);
                break;
            }
            return Err(invalid(if !crc_ok {
                "append WAL payload checksum"
            } else {
                "append WAL completion marker"
            }));
        }
        if n < FOOTER {
            tail_seq = Some(seq);
            break;
        }
        let seg =
            WalSegment::decode(&payload).map_err(|e| io::Error::new(ErrorKind::InvalidData, e))?;
        if seg.wal_seq != seq || seg.writer_epoch != epoch {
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
        prev = Some(seq);
        offset += HEADER as u64 + size + FOOTER as u64;
    }
    Ok((offset, tail_seq))
}
