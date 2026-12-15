use crate::prelude::*;
use crate::{rest_all_zero, torn_zero_prefix, u32_le, u64_le, wal::WalSegment};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};

const MAGIC: &[u8; 8] = b"SDBAPP01";
const DONE: &[u8; 8] = b"SDBEND01";
pub(super) const HEADER: usize = 40;
pub(super) const FOOTER: usize = 20;
def_fns! {
    pub(super) fn header(seq: u64, epoch: u64, bytes: &[u8]) -> [u8; HEADER] {
        let mut h = [0; HEADER];
        (h[..8].copy_from_slice(MAGIC), h[8..16].copy_from_slice(&seq.to_le_bytes()), h[16..24].copy_from_slice(&epoch.to_le_bytes()));
        (h[24..32].copy_from_slice(&(bytes.len() as u64).to_le_bytes()), h[32..36].copy_from_slice(&crc32fast::hash(bytes).to_le_bytes()));
        let hc = crc32fast::hash(&h[..36]).to_le_bytes();
        h[36..].copy_from_slice(&hc);
        h
    }
    pub(super) fn footer(h: &[u8; HEADER]) -> [u8; FOOTER] {
        let mut f = [0; FOOTER];
        (f[..8].copy_from_slice(DONE), f[8..16].copy_from_slice(&h[8..16]), f[16..].copy_from_slice(&h[36..]));
        f
    }
}
#[derive(Clone, Copy)]
pub(super) struct FrameRef(pub u64, pub usize, pub u32);
impl FrameRef {
    def_fns! {
        pub fn read(self, file: &mut File) -> io::Result<B> {
            file.seek(SeekFrom::Start(self.0))?;
            let mut data = vec![0; self.1];
            file.read_exact(&mut data)?;
            bail_if!(crc32fast::hash(&data) != self.2, inv("sealed WAL payload checksum"));
            Ok(B::from(data))
        }
    }
}
def_fns! {
pub(super) fn scan(
    file: &mut File, mut visit: impl FnMut(u64, FrameRef, B) -> io::Result<()>,
) -> io::Result<(u64, Option<u64>)> {
    file.rewind()?;
    let (end, mut off, mut prev) = (file.metadata()?.len(), 0u64, None::<u64>);
    let next = |p: Option<u64>| p.and_then(|s| s.checked_add(1));
    while off < end {
        let (mut h, av) = ([0; HEADER], (end - off).min(HEADER as u64) as usize);
        file.read_exact(&mut h[..av])?;
        let ml = av.min(8);
        if h[..ml] != MAGIC[..ml] {
            bail_if!(!torn_zero_prefix(&h[..ml], MAGIC, &h[ml..av], file)?, inv("append WAL magic"));
            return Ok((off, next(prev)));
        }
        ret_if!(av < HEADER, Ok((off, pick!(av >= 16 => Some(u64_le(&h, 8)) ; next(prev)))));
        if u32_le(&h, 36) != crc32fast::hash(&h[..36]) {
            bail_if!(h[39] != 0 || !rest_all_zero(file)?, inv("append WAL header checksum"));
            return Ok((off, next(prev)));
        }
        let (seq, ep, sz) = (u64_le(&h, 8), u64_le(&h, 16), u64_le(&h, 24));
        bail_if!(prev.is_some_and(|s| s.checked_add(1) != Some(seq)), inv("append WAL seq gap"));
        let after = end - off - HEADER as u64;
        ret_if!(sz > after, Ok((off, Some(seq))));
        let len = usize::try_from(sz).map_err(|_| inv("append WAL frame too large"))?;
        let mut buf = vec![0; len];
        file.read_exact(&mut buf)?;
        let (n, mut mk) = ((after - sz).min(FOOTER as u64) as usize, [0; FOOTER]);
        file.read_exact(&mut mk[..n])?;
        let (exp, crc) = (footer(&h), u32_le(&h, 32));
        let ok = crc32fast::hash(&buf) == crc;
        if !ok || mk[..n] != exp[..n] {
            let torn = if !ok {
                mk[..n].iter().all(|&b| b == 0) && rest_all_zero(file)?
            } else {
                torn_zero_prefix(&mk[..n], &exp[..n], &[], file)?
            };
            bail_if!(!torn, inv(pick!(!ok => "append WAL payload crc" ; "append WAL completion")));
            return Ok((off, Some(seq)));
        }
        ret_if!(n < FOOTER, Ok((off, Some(seq))));
        let seg = WalSegment::decode(&buf).map_err(inv)?;
        bail_if!(seg.wal_seq != seq || seg.writer_epoch != ep, inv("append WAL segment identity"));
        visit(seq, FrameRef(off + HEADER as u64, len, crc), B::from(buf))?;
        (prev, off) = (Some(seq), off + HEADER as u64 + sz + FOOTER as u64);
    }
    Ok((off, None))
}
}
