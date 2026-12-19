use crate::prelude::*;
use crate::{de_exact, frame_crc, parse_epoch_seq, u32_le};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_common::now_unix_ms;
use std::collections::VecDeque;
const MAGICS: [&[u8; 8]; 5] = [b"SMDBWAL1", b"SMDBWAL2", b"SMDBWAL3", b"SMDBWAL4", b"SMDBWAL5"];
const WAL_V5_HEADER_LEN: usize = 37; // 8(ep)+8(seq)+8(max_ts)+8(ms)+4(recs)+1(flags)
pub(crate) const MAX_LZ4_DECOMPRESS_BYTES: usize = 64 << 20;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalHeader {
    pub writer_epoch: Epoch, pub wal_seq: u64, pub max_ts: Lsn, pub commit_unix_ms: u64, pub record_count: u32, pub is_fence_marker: bool,
}
pub(crate) fn decompress_bounded(src: &[u8], max_bytes: usize, ctx: &str) -> R<Vec<u8>> {
    bail_if!(src.len() < 4, cor(format!("{ctx}: truncated lz4 length"))); let expected = u32_le(src, 0) as usize;
    bail_if!(expected > max_bytes, cor(format!("{ctx}: uncompressed size {expected} exceeds limit {max_bytes}")));
    let out = lz4_flex::decompress(&src[4..], expected).map_err(|e| cor(format!("{ctx}: {e}")))?;
    bail_if!(out.len() != expected, cor(format!("{ctx}: uncompressed size mismatch ({} != {expected})", out.len()))); Ok(out)
}
def_fns! {
    pub fn wal_path(seq: u64) -> String { format!("wal/{seq:020}.wal") }
    pub fn epoch_wal_path(ep: Epoch, seq: u64) -> String { format!("wal/e{ep:010}_s{seq:020}.wal") }
    pub fn epoch_wal_path_unique(ep: Epoch, seq: u64) -> String { format!("wal/e{ep:010}_s{seq:020}_{}.wal", ulid::Ulid::new()) }
    pub fn parse_wal_seq(p: &str) -> Option<u64> { p.rsplit('/').next()?.strip_suffix(".wal")?.parse().ok() }
    pub fn parse_epoch_wal_path(p: &str) -> Option<(Epoch, u64)> { parse_epoch_seq(p, "_s", ".wal") }
    pub fn parse_any_wal_path(p: &str) -> Option<(Option<Epoch>, u64)> { parse_epoch_wal_path(p).map(|(e, s)| (Some(e), s)).or_else(|| parse_wal_seq(p).map(|s| (None, s))) }
}
def_enum! {
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub enum WriteOp { Put { key: B, value: B }, Delete { key: B } }
}
pub type WriteOpStream = Box<dyn Iterator<Item = R<WriteOp>> + Send>;
impl WriteOp {
    def_fns! {
        pub(crate) fn put(key: B, value: B) -> Self { Self::Put { key, value } }
        pub(crate) fn del(key: B) -> Self { Self::Delete { key } }
        pub fn approx_bytes(&self) -> usize { pick!(let Self::Put { key, value } = self => key.len() + value.len() + 16 ; self.key().len() + 8) }
        pub fn key(&self) -> &B { match self { Self::Put { key, .. } | Self::Delete { key } => key } }
    }
}
def_struct! {
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct TxnWalRecord { pub commit_ts: Lsn, pub tenant_id: TenantId, pub ops: Vec<WriteOp> }
    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct WalSegment {
        pub writer_epoch: Epoch, pub wal_seq: u64, pub min_ts: Lsn, pub max_ts: Lsn,
        pub commit_unix_ms: u64, pub is_fence_marker: bool, pub records: Vec<TxnWalRecord>,
        pub dropped_tenants: Vec<(TenantId, Lsn)>, #[serde(default)] pub required_manifest_id: u64,
    }
    #[derive(Debug, Clone)]
    pub struct ReplicationEvent {
        pub wal_seq: u64, pub commit_lsn: Lsn, pub manifest_id: u64, pub writer_epoch: Epoch, pub inline_wal_bytes: Option<B>,
    }
}
#[derive(Serialize, Deserialize)]
struct WalWire<M = u64, Rec = Vec<TxnWalRecord>, D = Vec<(TenantId, Lsn)>>(Epoch, u64, Lsn, Lsn, M, bool, Rec, D);
// BUG-48: reject trailing bytes so magic byte tampering cannot drop fields.
fn de_wal<T: serde::de::DeserializeOwned>(raw: &[u8], v: u8) -> R<T> {
    de_exact(raw).ok_or_else(|| cor(format!("invalid or trailing bytes in wal v{v} segment")))
}
type Wire = (Epoch, u64, Lsn, Lsn, u64, bool, Vec<TxnWalRecord>, Vec<(TenantId, Lsn)>);
impl WalSegment {
    def_fns! {
        pub fn fence_marker(ep: Epoch, seq: u64, ts: Lsn) -> Self { Self::fence_marker_at(ep, seq, ts, now_unix_ms()) }
        pub fn fence_marker_at(ep: Epoch, seq: u64, ts: Lsn, ms: u64) -> Self {
            let mut s = Self::default();
            (s.writer_epoch, s.wal_seq, s.min_ts, s.max_ts, s.commit_unix_ms, s.is_fence_marker) = (ep, seq, ts, ts, ms, true); s
        }
        pub(crate) fn marker(h: (Epoch, u64, Lsn, u64), tid: TenantId, drops: Vec<(TenantId, Lsn)>, req: u64) -> Self {
            let mut s = Self::default(); (s.writer_epoch, s.wal_seq, s.min_ts, s.max_ts, s.commit_unix_ms) = (h.0, h.1, h.2, h.2, h.3);
            s.records.push(TxnWalRecord { commit_ts: h.2, tenant_id: tid, ops: vec![] }); (s.dropped_tenants, s.required_manifest_id) = (drops, req);
            s
        }
        pub fn encode_v5(&self) -> R<B> {
            let raw = bincode::serialize(self).map_err(|e| int_err(format!("wal v5: {e}")))?; bail_if!(
                raw.len() > MAX_LZ4_DECOMPRESS_BYTES,
                E::QueryLimitExceeded(format!("wal segment uncompressed size {} exceeds limit {MAX_LZ4_DECOMPRESS_BYTES}", raw.len()))
            ); let comp = lz4_flex::compress_prepend_size(&raw); let body_len = WAL_V5_HEADER_LEN + comp.len();
            // Single final buffer: [MAGIC:8][crc32:4][v5_hdr:37][comp:N] — saves 2 copies/allocs!
            let mut out = bytes::BytesMut::with_capacity(12 + body_len); out.extend_from_slice(MAGICS[4]);
            out.extend_from_slice(&[0u8; 4]);
            out.extend_from_slice(&self.writer_epoch.to_le_bytes()); out.extend_from_slice(&self.wal_seq.to_le_bytes());
            out.extend_from_slice(&self.max_ts.to_le_bytes()); out.extend_from_slice(&self.commit_unix_ms.to_le_bytes());
            out.extend_from_slice(&(u32::try_from(self.records.len()).unwrap_or(u32::MAX)).to_le_bytes());
            out.extend_from_slice(&[u8::from(self.is_fence_marker)]); out.extend_from_slice(&comp);
            let crc = crc32fast::hash(&out[12..]); out[8..12].copy_from_slice(&crc.to_le_bytes()); Ok(out.freeze())
        }
        pub fn encode(&self) -> R<B> {
            if self.required_manifest_id == 0 { return self.encode_v5(); }
            let (magic, raw) = (MAGICS[3], bincode::serialize(self).map_err(|e| int_err(format!("wal v4: {e}")))?); bail_if!(
                raw.len() > MAX_LZ4_DECOMPRESS_BYTES,
                E::QueryLimitExceeded(format!("wal segment uncompressed size {} exceeds limit {MAX_LZ4_DECOMPRESS_BYTES}", raw.len()))
            ); Ok(frame_crc(magic, &lz4_flex::compress_prepend_size(&raw)))
        }
        fn parse_v5_header(hdr: &[u8]) -> WalHeader {
            let u64_at = |o: usize| u64::from_le_bytes(hdr[o..o + 8].try_into().unwrap()); WalHeader {
                writer_epoch: u64_at(0), wal_seq: u64_at(8), max_ts: u64_at(16), commit_unix_ms: u64_at(24),
                record_count: u32_le(hdr, 32), is_fence_marker: (hdr[36] & 1) != 0,
            }
        }
        /// Zero-decompress header inspection for `SMDBWAL5` (verifies full frame CRC32).
        /// Transparently falls back to `decode` for legacy `SMDBWAL1..4` frames.
        pub fn peek_header(data: &[u8]) -> R<WalHeader> {
            bail_if!(data.len() < 12, cor("truncated wal header")); if &data[0..8] == MAGICS[4] {
                bail_if!(data.len() < 12 + WAL_V5_HEADER_LEN, cor("truncated wal v5 header"));
                bail_if!(u32_le(data, 8) != crc32fast::hash(&data[12..]), cor("wal crc32 mismatch"));
                bail_if!((data[12 + 36] & !1) != 0, cor("invalid wal v5 flags")); return Ok(Self::parse_v5_header(&data[12..12 + WAL_V5_HEADER_LEN]));
            }
            let s = Self::decode(data)?; Ok(WalHeader {
                writer_epoch: s.writer_epoch, wal_seq: s.wal_seq, max_ts: s.max_ts, commit_unix_ms: s.commit_unix_ms,
                record_count: u32::try_from(s.records.len()).unwrap_or(u32::MAX), is_fence_marker: s.is_fence_marker,
            })
        }
        /// Fast header read when the caller already verified CRC32 on an async worker task.
        #[cfg(feature = "etcd")]
        pub(crate) fn peek_header_verified(data: &[u8]) -> R<WalHeader> {
            if data.len() >= 12 + WAL_V5_HEADER_LEN && &data[0..8] == MAGICS[4] && (data[12 + 36] & !1) == 0 {
                return Ok(Self::parse_v5_header(&data[12..12 + WAL_V5_HEADER_LEN]));
            }
            Self::peek_header(data)
        }
        pub fn decode(data: &[u8]) -> R<Self> {
        bail_if!(data.len() < 12, cor("truncated wal header")); let m: &[u8; 8] = data[0..8].try_into().unwrap();
        let ver = MAGICS.iter().position(|x| *x == m).ok_or_else(|| cor("invalid wal header"))?;
        bail_if!(u32_le(data, 8) != crc32fast::hash(&data[12..]), cor("wal crc32 mismatch")); if ver == 4 {
            bail_if!(data.len() < 12 + WAL_V5_HEADER_LEN, cor("truncated wal v5 header"));
            bail_if!((data[12 + 36] & !1) != 0, cor("invalid wal v5 flags")); let h = Self::parse_v5_header(&data[12..12 + WAL_V5_HEADER_LEN]);
            let raw = decompress_bounded(&data[12 + WAL_V5_HEADER_LEN..], MAX_LZ4_DECOMPRESS_BYTES, "wal v5 lz4")?; let s: Self = de_wal(&raw, 5)?;
            let match_h = s.writer_epoch == h.writer_epoch && s.wal_seq == h.wal_seq && s.max_ts == h.max_ts && s.commit_unix_ms == h.commit_unix_ms
                && s.is_fence_marker == h.is_fence_marker && u32::try_from(s.records.len()).unwrap_or(u32::MAX) == h.record_count;
            bail_if!(!match_h, cor("wal v5 header mismatch")); return Ok(s);
        }
        let raw = decompress_bounded(&data[12..], MAX_LZ4_DECOMPRESS_BYTES, "wal lz4")?; let mk = |w: Wire| {
            let mut s = Self::default(); (s.writer_epoch, s.wal_seq, s.min_ts, s.max_ts) = (w.0, w.1, w.2, w.3);
            (s.commit_unix_ms, s.is_fence_marker, s.records, s.dropped_tenants) = (w.4, w.5, w.6, w.7); Ok(s)
        }; match ver {
            3 => de_wal(&raw, 4), 2 => { let w: WalWire = de_wal(&raw, 3)?; mk((w.0, w.1, w.2, w.3, w.4, w.5, w.6, w.7)) }
            1 => { let w: WalWire<u64, _, ()> = de_wal(&raw, 2)?; mk((w.0, w.1, w.2, w.3, w.4, w.5, w.6, vec![])) }
            _ => { let w: WalWire<(), _, ()> = de_wal(&raw, 1)?; mk((w.0, w.1, w.2, w.3, 0, w.5, w.6, vec![])) }
        }
        }
    }
}
pub struct WalRingBuffer(usize, RwLock<(usize, VecDeque<(u64, B)>)>);
impl WalRingBuffer {
    def_fns! {
        pub fn new(max_bytes: usize) -> Self { Self(max_bytes.max(1 << 20), RwLock::new((0, VecDeque::new()))) }
        pub fn push(&self, seq: u64, wal: B) {
            let mut g = self.1.write(); g.0 += wal.len(); g.1.push_back((seq, wal));
            while g.0 > self.0 && g.1.len() > 1 { when!(let Some((_, ev)) = g.1.pop_front() => g.0 = g.0.saturating_sub(ev.len())); }
        }
        pub fn get(&self, seq: u64) -> Option<B> { let g = self.1.read(); Some(g.1[g.1.binary_search_by_key(&seq, |(s, _)| *s).ok()?].1.clone()) }
    }
}
