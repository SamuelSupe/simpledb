use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_common::{DbError, DbResult, Epoch, Lsn, TenantId, now_unix_ms};
use std::collections::VecDeque;
const WAL_MAGIC_V1: &[u8; 8] = b"SMDBWAL1";
const WAL_MAGIC_V2: &[u8; 8] = b"SMDBWAL2";
const WAL_MAGIC_V3: &[u8; 8] = b"SMDBWAL3";
const WAL_MAGIC_V4: &[u8; 8] = b"SMDBWAL4";
pub fn wal_path(seq: u64) -> String {
    format!("wal/{seq:020}.wal")
}
pub fn epoch_wal_path(epoch: Epoch, seq: u64) -> String {
    format!("wal/e{epoch:010}_s{seq:020}.wal")
}
pub fn epoch_wal_path_unique(epoch: Epoch, seq: u64) -> String {
    format!("wal/e{epoch:010}_s{seq:020}_{}.wal", ulid::Ulid::new())
}
pub fn parse_wal_seq(path: &str) -> Option<u64> {
    path.rsplit('/').next()?.strip_suffix(".wal")?.parse().ok()
}
pub fn parse_epoch_wal_path(path: &str) -> Option<(Epoch, u64)> {
    let (e, s) = path
        .rsplit('/')
        .next()?
        .strip_prefix('e')?
        .strip_suffix(".wal")?
        .split_once("_s")?;
    Some((e.parse().ok()?, s.split('_').next()?.parse().ok()?))
}
pub fn parse_any_wal_path(path: &str) -> Option<(Option<Epoch>, u64)> {
    parse_epoch_wal_path(path)
        .map(|(e, s)| (Some(e), s))
        .or_else(|| parse_wal_seq(path).map(|s| (None, s)))
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WriteOp {
    Put { key: Bytes, value: Bytes },
    Delete { key: Bytes },
}
pub type WriteOpStream = Box<dyn Iterator<Item = DbResult<WriteOp>> + Send>;
impl WriteOp {
    pub fn approx_bytes(&self) -> usize {
        match self {
            Self::Put { key, value } => key.len() + value.len() + 16,
            Self::Delete { key } => key.len() + 8,
        }
    }
    pub fn key(&self) -> &Bytes {
        match self {
            Self::Put { key, .. } | Self::Delete { key } => key,
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TxnWalRecord {
    pub commit_ts: Lsn,
    pub tenant_id: TenantId,
    pub ops: Vec<WriteOp>,
}
#[derive(Deserialize)]
struct WalV1 {
    writer_epoch: Epoch,
    wal_seq: u64,
    min_ts: Lsn,
    max_ts: Lsn,
    is_fence_marker: bool,
    records: Vec<TxnWalRecord>,
}
#[derive(Serialize, Deserialize)]
struct WalV3<R = Vec<TxnWalRecord>, D = Vec<(TenantId, Lsn)>> {
    writer_epoch: Epoch,
    wal_seq: u64,
    min_ts: Lsn,
    max_ts: Lsn,
    commit_unix_ms: u64,
    is_fence_marker: bool,
    records: R,
    dropped_tenants: D,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalSegment {
    pub writer_epoch: Epoch,
    pub wal_seq: u64,
    pub min_ts: Lsn,
    pub max_ts: Lsn,
    pub commit_unix_ms: u64,
    pub is_fence_marker: bool,
    pub records: Vec<TxnWalRecord>,
    pub dropped_tenants: Vec<(TenantId, Lsn)>,
    #[serde(default)]
    pub required_manifest_id: u64,
}
fn de_wal<T: serde::de::DeserializeOwned>(raw: &[u8], v: u8) -> DbResult<T> {
    // BUG-48: reject trailing bytes so flipping magic byte 7 cannot silently drop fields.
    let mut c = std::io::Cursor::new(raw);
    let out = bincode::deserialize_from(&mut c)
        .map_err(|e| DbError::Corruption(format!("deserialize wal v{v} segment: {e}")))?;
    if c.position() != raw.len() as u64 {
        return Err(DbError::Corruption(format!(
            "trailing bytes in wal v{v} segment"
        )));
    }
    Ok(out)
}
impl WalSegment {
    pub fn fence_marker(writer_epoch: Epoch, wal_seq: u64, current_ts: Lsn) -> Self {
        Self::fence_marker_at(writer_epoch, wal_seq, current_ts, now_unix_ms())
    }
    pub fn fence_marker_at(
        writer_epoch: Epoch,
        wal_seq: u64,
        current_ts: Lsn,
        commit_unix_ms: u64,
    ) -> Self {
        Self {
            writer_epoch,
            wal_seq,
            min_ts: current_ts,
            max_ts: current_ts,
            commit_unix_ms,
            is_fence_marker: true,
            records: Vec::new(),
            dropped_tenants: Vec::new(),
            required_manifest_id: 0,
        }
    }
    pub fn encode(&self) -> DbResult<Bytes> {
        let (magic, raw) = if self.required_manifest_id > 0 {
            (
                WAL_MAGIC_V4,
                bincode::serialize(self)
                    .map_err(|e| DbError::Internal(format!("serialize wal v4 segment: {e}")))?,
            )
        } else {
            (
                WAL_MAGIC_V3,
                bincode::serialize(&WalV3 {
                    writer_epoch: self.writer_epoch,
                    wal_seq: self.wal_seq,
                    min_ts: self.min_ts,
                    max_ts: self.max_ts,
                    commit_unix_ms: self.commit_unix_ms,
                    is_fence_marker: self.is_fence_marker,
                    records: &self.records,
                    dropped_tenants: &self.dropped_tenants,
                })
                .map_err(|e| DbError::Internal(format!("serialize wal v3 segment: {e}")))?,
            )
        };
        let comp = lz4_flex::compress_prepend_size(&raw);
        let mut out = BytesMut::with_capacity(12 + comp.len());
        out.put_slice(magic);
        out.put_u32_le(crc32fast::hash(&comp));
        out.put_slice(&comp);
        Ok(out.freeze())
    }
    pub fn decode(data: &[u8]) -> DbResult<Self> {
        if data.len() < 12 {
            return Err(DbError::Corruption("truncated wal header".into()));
        }
        let magic: &[u8; 8] = data[0..8].try_into().unwrap();
        if ![WAL_MAGIC_V4, WAL_MAGIC_V3, WAL_MAGIC_V2, WAL_MAGIC_V1].contains(&magic) {
            return Err(DbError::Corruption("invalid wal header".into()));
        }
        if u32::from_le_bytes(data[8..12].try_into().unwrap()) != crc32fast::hash(&data[12..]) {
            return Err(DbError::Corruption("wal segment crc32 mismatch".into()));
        }
        let raw = lz4_flex::decompress_size_prepended(&data[12..])
            .map_err(|e| DbError::Corruption(format!("wal lz4 decompress: {e}")))?;
        macro_rules! from_v {
            ($v:expr, $ms:expr, $drops:expr) => {
                Ok(Self {
                    writer_epoch: $v.writer_epoch,
                    wal_seq: $v.wal_seq,
                    min_ts: $v.min_ts,
                    max_ts: $v.max_ts,
                    commit_unix_ms: $ms,
                    is_fence_marker: $v.is_fence_marker,
                    records: $v.records,
                    dropped_tenants: $drops,
                    required_manifest_id: 0,
                })
            };
        }
        match magic {
            m if m == WAL_MAGIC_V4 => de_wal(&raw, 4),
            m if m == WAL_MAGIC_V3 => {
                let v: WalV3 = de_wal(&raw, 3)?;
                from_v!(v, v.commit_unix_ms, v.dropped_tenants)
            }
            m if m == WAL_MAGIC_V2 => {
                let v: WalV3<Vec<TxnWalRecord>, ()> = de_wal(&raw, 2)?;
                from_v!(v, v.commit_unix_ms, Vec::new())
            }
            _ => {
                let v: WalV1 = de_wal(&raw, 1)?;
                from_v!(v, 0, Vec::new())
            }
        }
    }
}
#[derive(Debug, Clone)]
pub struct ReplicationEvent {
    pub wal_seq: u64,
    pub commit_lsn: Lsn,
    pub manifest_id: u64,
    pub writer_epoch: Epoch,
    pub inline_wal_bytes: Option<Bytes>,
}
pub struct WalRingBuffer {
    max_bytes: usize,
    inner: RwLock<(usize, VecDeque<(u64, Bytes)>)>,
}
impl WalRingBuffer {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes: max_bytes.max(1 << 20),
            inner: RwLock::new((0, VecDeque::new())),
        }
    }
    pub fn push(&self, wal_seq: u64, encoded_wal: Bytes) {
        let mut g = self.inner.write();
        g.0 += encoded_wal.len();
        g.1.push_back((wal_seq, encoded_wal));
        while g.0 > self.max_bytes && g.1.len() > 1 {
            if let Some((_, ev)) = g.1.pop_front() {
                g.0 = g.0.saturating_sub(ev.len());
            }
        }
    }
    pub fn get(&self, wal_seq: u64) -> Option<Bytes> {
        let g = self.inner.read();
        g.1.binary_search_by_key(&wal_seq, |(s, _)| *s)
            .ok()
            .map(|i| g.1[i].1.clone())
    }
}
