use crate::coord::{MetadataCommitBackend as Mcb, WalEntryRef as Wref, read_wal};
use crate::prelude::*;
use crate::store::ObjectStoreClient as Osc;
use crate::wal::{WalSegment, parse_epoch_wal_path};
use futures::{Stream, StreamExt, TryStreamExt, stream};
pub(crate) const PENDING_SUFFIX: &str = "_pending.wal";
#[cfg(feature = "etcd")]
pub(crate) const MAX_ENTRY_BYTES: usize = 64 * 1024;
pub(crate) const MAX_VOTER_ENTRY_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const PAGE: usize = 60;
// At most 512 KiB of normal etcd_pending payload per range read.
pub(crate) const PENDING_PAGE: usize = 8;
pub(crate) const PACK_ENTRIES: usize = 4 * PAGE;
#[cfg(feature = "etcd")]
const PACK_BYTES: usize = 8 * 1024 * 1024;
const MAGIC: &[u8; 8] = b"SMDBPAK1";
#[cfg(feature = "etcd")]
#[derive(Default)]
pub(crate) struct Archive(Vec<u8>, Vec<Wref>);
#[cfg(feature = "etcd")]
impl Archive {
    def_fns! {
        pub(crate) fn accepts(&self, seg: &WalSegment, size: usize) -> bool {
            self.accepts_header(&crate::wal::WalHeader {
                writer_epoch: seg.writer_epoch, wal_seq: seg.wal_seq, max_ts: seg.max_ts, commit_unix_ms: seg.commit_unix_ms,
                record_count: u32::try_from(seg.records.len()).unwrap_or(u32::MAX), is_fence_marker: seg.is_fence_marker,
            }, size)
        }
        pub(crate) fn accepts_header(&self, h: &crate::wal::WalHeader, size: usize) -> bool {
            let cont = self.1.last().is_none_or(|r| r.writer_epoch == h.writer_epoch && r.wal_seq.checked_add(1) == Some(h.wal_seq));
            self.1.len() < PACK_ENTRIES && size <= MAX_VOTER_ENTRY_BYTES && (self.1.is_empty() || self.0.len() + 4 + size <= PACK_BYTES) && cont
        }
        pub(crate) fn push(&mut self, s: &WalSegment, raw: &[u8]) {
            self.push_header(&crate::wal::WalHeader {
                writer_epoch: s.writer_epoch, wal_seq: s.wal_seq, max_ts: s.max_ts, commit_unix_ms: s.commit_unix_ms,
                record_count: u32::try_from(s.records.len()).unwrap_or(u32::MAX), is_fence_marker: s.is_fence_marker,
            }, raw);
        }
        pub(crate) fn push_header(&mut self, h: &crate::wal::WalHeader, raw: &[u8]) {
            when!(self.0.is_empty() => self.0.extend_from_slice(MAGIC)); self.0.extend_from_slice(&(raw.len() as u32).to_be_bytes());
            let off = self.0.len(); self.0.extend_from_slice(raw); let p = format!("#{off}:{}", self.0.len());
            self.1.push(Wref::new(h.wal_seq, h.writer_epoch, h.max_ts, h.commit_unix_ms, p, h.is_fence_marker, Some(crate::coord::blob_digest(raw))));
        }
        pub(crate) fn finish(mut self) -> R<(String, B, Vec<Wref>)> {
            let first = self.1.first().ok_or_else(|| cor("empty WAL archive"))?.wal_seq; let l = self.1.last().unwrap();
            let path = format!("wal/e{:010}_s{:020}_f{:020}_{}.wpack", l.writer_epoch, l.wal_seq, first, ulid::Ulid::new());
            self.1.iter_mut().for_each(|r| r.object_path.insert_str(0, &path)); Ok((path, self.0.into(), self.1))
        }
    }
}
def_fns! {
    pub(crate) fn pack_end(path: &str) -> Option<(u64, u64)> { parse_epoch_wal_path(&format!("{}.wal", path.strip_suffix(".wpack")?)) }
    pub(crate) fn pack_bounds(path: &str) -> Option<(u64, u64, u64)> {
        let (ep, end) = pack_end(path)?; let f = path.rsplit('/').next()?.split("_f").nth(1).and_then(|s| s.split('_').next()?.parse::<u64>().ok())
            .unwrap_or_else(|| end.saturating_sub(PACK_ENTRIES as u64 - 1).max(1));
        Some((ep, f.min(end), end))
    }
    fn frame_bounds(obj: &str, range: &str) -> R<(u64, u64)> {
        let bad = || cor(format!("invalid WAL archive range {obj}#{range}")); let (s, e) = range.split_once(':').ok_or_else(bad)?;
        let (st, en) = (s.parse::<u64>().map_err(|_| bad())?, e.parse::<u64>().map_err(|_| bad())?);
        bail_if!(pack_end(obj).is_none() || st < 12 || en <= st || en - st > MAX_VOTER_ENTRY_BYTES as u64, bad()); Ok((st, en))
    }
    pub(crate) fn ordered_reads<'a>(st: &'a Osc, m: &'a dyn Mcb, refs: &'a [Wref]) -> impl Stream<Item = R<(&'a Wref, Option<B>)>> + 'a {
        let pending = m.replicated_backend().is_some_and(|b| b.supports_pending_runs());
        let same = move |a: &Wref, b: &Wref| {
            if a.object_path.ends_with(PENDING_SUFFIX) {
                pending && b.object_path.ends_with(PENDING_SUFFIX) && a.writer_epoch == b.writer_epoch && a.wal_seq.checked_add(1) == Some(b.wal_seq)
            } else {
                a.object_path.split_once('#').zip(b.object_path.split_once('#')).is_some_and(|(l, r)| l.0 == r.0)
            }
        };
        let runs = refs.chunk_by(same).flat_map(|r| r.chunks(if r[0].object_path.ends_with(PENDING_SUFFIX) { PENDING_PAGE } else { PAGE }));
        stream::iter(runs).map(move |r| read_run(st, m, r)).buffered(16)
            .map_ok(|v| stream::iter(v.into_iter().map(Ok))).try_flatten()
    }
}
impl Osc {
    def_fns! {
        pub(crate) async fn get_wal(&self, path: &str) -> R<Option<B>> {
            let (obj, range) = some_or!(path.split_once('#') => return self.get(path).await); let (s, e) = frame_bounds(obj, range)?;
            let Some(raw) = self.get_range_opt(obj, s, e).await? else { return Ok(None); };
            bail_if!(raw.len() as u64 != e - s, cor(format!("short WAL archive range {path}"))); Ok(Some(raw))
        }
    }
}
def_fns! {
async fn read_run<'a>(st: &Osc, m: &dyn Mcb, refs: &'a [Wref]) -> R<Vec<(&'a Wref, Option<B>)>> {
    when!(let [w] = refs => return Ok(vec![(w, read_wal(st, Some(m), w.wal_seq, &w.object_path).await?)]));
    if refs[0].object_path.ends_with(PENDING_SUFFIX) {
        if let Some(backend) = m.replicated_backend() && let Some(raw) = backend.read_pending_run(refs).await? {
            bail_if!(raw.len() != refs.len(), cor("incomplete WAL recovery range"));
            return Ok(refs.iter().zip(raw.into_iter().map(Some)).collect());
        }
        let mut resolved = Vec::with_capacity(refs.len());
        for w in refs { resolved.push((w, read_wal(st, Some(m), w.wal_seq, &w.object_path).await?)); }
        return Ok(resolved);
    }
    let (mut ranges, mut base, mut end, mut obj) = (Vec::with_capacity(refs.len()), 0, 0u64, ""); for w in refs {
        let (k, r) = w.object_path.split_once('#').expect("grouped archive path"); let (s, sp) = frame_bounds(k, r)?;
        if ranges.is_empty() { (obj, base) = (k, s - 4); }
        else { bail_if!(end.checked_add(4) != Some(s), cor(format!("non-contiguous frames in {obj}"))); }
        ranges.push((s - base) as usize..(sp - base) as usize); end = sp;
    }
    let Some(raw) = st.get_range_opt(obj, base, end).await? else { return Ok(refs.iter().map(|w| (w, None)).collect()); };
    bail_if!(raw.len() as u64 != end - base, cor(format!("short WAL archive read {obj}"))); refs.iter().zip(ranges).map(|(w, r)| {
        bail_if!(raw[r.start - 4..r.start] != (r.len() as u32).to_be_bytes(), cor(format!("WAL archive length mismatch at {}", w.wal_seq)));
        Ok((w, Some(raw.slice(r))))
    }).collect()
}
pub(crate) fn pack_entries(path: &str, raw: &[u8]) -> R<Vec<(u64, String)>> {
    let bad = || cor(format!("invalid WAL archive {path}")); let (epoch, end) = pack_end(path).ok_or_else(bad)?;
    let (mut rem, mut out) = (raw.strip_prefix(MAGIC).ok_or_else(bad)?, Vec::<(u64, String)>::new()); while !rem.is_empty() {
        let len = u32::from_be_bytes(rem.get(..4).ok_or_else(bad)?.try_into().unwrap()) as usize; rem = &rem[4..];
        let start = raw.len() - rem.len(); let seg = WalSegment::decode(rem.get(..len).ok_or_else(bad)?)?;
        let gap = out.last().is_some_and(|(s, _)| s.checked_add(1) != Some(seg.wal_seq));
        bail_if!(seg.writer_epoch != epoch || seg.wal_seq > end || gap, bad()); out.push((seg.wal_seq, format!("{path}#{start}:{}", start + len)));
        rem = &rem[len..];
    }
    bail_if!(out.last().map(|(s, _)| *s) != Some(end), bad()); Ok(out)
}
}
