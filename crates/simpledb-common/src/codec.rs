use crate::error::{DbError, DbResult};
use crate::jsonb::{
    CanonicalJsonVal, Jsonb, JsonbRef, MAX_JSONB_DEPTH, TAG_ARRAY, TAG_FALSE, TAG_FLOAT64,
    TAG_INT32, TAG_INT64, TAG_NULL, TAG_OBJECT, TAG_STRING, TAG_TRUE,
};
use crate::types::{
    CanonicalNum, DatabaseId, Datum, FinNum, IndexId, Lsn, PathId, TableId, TenantId,
    decode_f64_dyadic,
};
use bytes::{BufMut, Bytes, BytesMut};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::cmp::{Ordering, Reverse};

pub const NS_CLUSTER_META: u8 = 0x00;
pub const NS_TENANT: u8 = 0x01;
pub const TENANT_NS_CATALOG: u8 = 0x00;
pub const TENANT_NS_DATA: u8 = 0x01;
pub const DATA_TAG_ROW: u8 = 0x01;
pub const DATA_TAG_INDEX: u8 = 0x02;
pub const DATA_TAG_INVERTED: u8 = 0x03;
pub const DATA_TAG_BLOB: u8 = 0x04;
pub const DATA_TAG_MVCC_LOCK: u8 = 0x05;
pub const DATA_TAG_MVCC_WRITE: u8 = 0x06;
pub const DATA_TAG_MVCC_DATA: u8 = 0x07;

/// Logical sub-tags inside Percolator MVCC logical keys so row & secondary index entries share
/// the same atomic Lock/Write/Data protocol without prefix collisions.
pub const MVCC_SUBTAG_ROW: u8 = 0x01;
pub const MVCC_SUBTAG_INDEX: u8 = 0x02;

const MC_NULL: u8 = 0;
const MC_BOOL: u8 = 1;
const MC_INT64: u8 = 2;
const MC_FLOAT64: u8 = 3;
const MC_STRING: u8 = 4;
const MC_BYTES: u8 = 5;
const MC_DECIMAL: u8 = 6;
const MC_DATE: u8 = 7;
const MC_TIMESTAMP: u8 = 8;
const MC_JSONB: u8 = 9;
const MC_UINT64: u8 = 10;
const MC_ENUM: u8 = 11;
const MC_JSONB_ORD: u8 = 12;

const CJ_NULL: u8 = 0;
const CJ_BOOL: u8 = 1;
const CJ_NUMBER: u8 = 2;
const CJ_STRING: u8 = 3;
const CJ_CONTAINER: u8 = 4;

const CN_NEG_INF: u8 = 0x00;
const CN_NEG_HUGE: u8 = 0x10;
const CN_NEG_DEC: u8 = 0x20;
const CN_NEG_TINY: u8 = 0x30;
const CN_ZERO: u8 = 0x40;
const CN_POS_TINY: u8 = 0x50;
const CN_POS_DEC: u8 = 0x60;
const CN_POS_HUGE: u8 = 0x70;
const CN_POS_INF: u8 = 0x80;
const CN_NAN: u8 = 0x90;
const IDEM_VAL_MAGIC: [u8; 4] = *b"IDM1";

#[inline]
fn data_pfx(tid: TenantId, tbl: TableId, tag: Option<u8>, cap: usize) -> BytesMut {
    let mut b = BytesMut::with_capacity(15 + cap);
    b.put_u8(NS_TENANT);
    b.put_u64(tid);
    b.put_u8(TENANT_NS_DATA);
    b.put_u32(tbl);
    if let Some(t) = tag {
        b.put_u8(t);
    }
    b
}

fn cat_key(tid: TenantId, head: &[u8], ids: &[u32], tail: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(10 + head.len() + ids.len() * 4 + tail.len());
    b.put_u8(NS_TENANT);
    b.put_u64(tid);
    b.put_u8(TENANT_NS_CATALOG);
    b.put_slice(head);
    for &id in ids {
        b.put_u32(id);
    }
    b.put_slice(tail);
    b.freeze()
}

macro_rules! def_cat_keys {
    ($(pub fn $name:ident(tid: TenantId $(, $id:ident: $idt:ty)* $(; $tail:ident: &str)?) => $head:expr;)*) => {
        $(pub fn $name(tid: TenantId $(, $id: $idt)* $(, $tail: &str)?) -> Bytes {
            let tail_b: &[u8] = { let _t: &[u8] = &[]; $(let _t = $tail.as_bytes();)? _t };
            cat_key(tid, $head, &[$($id),*], tail_b)
        })*
    };
}

def_cat_keys! {
    pub fn encode_db_key(tid: TenantId; db: &str) => b"db/";
    pub fn encode_db_prefix(tid: TenantId) => b"db/";
    pub fn encode_table_key(tid: TenantId, db: DatabaseId; t: &str) => b"tbl/";
    pub fn encode_table_db_prefix(tid: TenantId, db: DatabaseId) => b"tbl/";
    pub fn encode_view_key(tid: TenantId, db: DatabaseId; v: &str) => b"view/";
    pub fn encode_view_db_prefix(tid: TenantId, db: DatabaseId) => b"view/";
    pub fn encode_trigger_db_prefix(tid: TenantId, db: DatabaseId) => b"trig/";
    pub fn encode_seq_key(tid: TenantId, t: TableId) => b"seq/";
    pub fn encode_table_stats_key(tid: TenantId, db: DatabaseId, t: TableId) => b"stats/";
    pub fn encode_catalog_version_key(tid: TenantId) => b"meta/catalog_version";
    pub fn encode_next_object_id_key(tid: TenantId) => b"meta/next_object_id";
    pub fn encode_jpath_key(tid: TenantId, t: TableId, i: IndexId; p: &str) => b"jpath/";
    pub fn encode_jpath_prefix(tid: TenantId, t: TableId, i: IndexId) => b"jpath/";
    pub fn encode_idem_key(tid: TenantId; k: &str) => b"idem/";
}

pub fn encode_tenant_slug_key(slug: &str) -> Bytes {
    let mut b = BytesMut::with_capacity(16 + slug.len());
    b.put_u8(NS_CLUSTER_META);
    b.put_slice(b"tenant/by_slug/");
    b.put_slice(slug.as_bytes());
    b.freeze()
}
pub fn encode_tenant_slug_prefix() -> Bytes {
    encode_tenant_slug_key("")
}
pub fn encode_tenant_next_id_key() -> Bytes {
    Bytes::from_static(b"\x00tenant/next_id")
}
pub fn tenant_key_prefix(tid: TenantId) -> Bytes {
    let mut b = BytesMut::with_capacity(9);
    b.put_u8(NS_TENANT);
    b.put_u64(tid);
    b.freeze()
}
pub fn tenant_key_end(tid: TenantId) -> Bytes {
    tid.checked_add(1)
        .map_or_else(|| Bytes::from_static(&[NS_TENANT + 1]), tenant_key_prefix)
}
#[inline]
pub fn tenant_key_bounds_stack(tid: TenantId) -> ([u8; 9], [u8; 9], usize) {
    let mut p = [0u8; 9];
    p[0] = NS_TENANT;
    p[1..9].copy_from_slice(&tid.to_be_bytes());
    match tid.checked_add(1) {
        Some(n) => {
            let mut e = [0u8; 9];
            e[0] = NS_TENANT;
            e[1..9].copy_from_slice(&n.to_be_bytes());
            (p, e, 9)
        }
        None => (p, [NS_TENANT + 1, 0, 0, 0, 0, 0, 0, 0, 0], 1),
    }
}
#[inline]
pub fn extract_tenant_id(k: &[u8]) -> Option<TenantId> {
    (k.len() >= 9 && k[0] == NS_TENANT).then(|| u64::from_be_bytes(k[1..9].try_into().unwrap()))
}
pub fn prefix_end(prefix: &[u8]) -> Option<Bytes> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xFF {
            end.push(last + 1);
            return Some(Bytes::from(end));
        }
    }
    None
}
pub fn encode_trigger_key(tid: TenantId, db: DatabaseId, tbl: &str, trig: &str) -> Bytes {
    let mut b = BytesMut::with_capacity(28 + tbl.len() + trig.len());
    b.put_u8(NS_TENANT);
    b.put_u64(tid);
    b.put_u8(TENANT_NS_CATALOG);
    b.put_slice(b"trig/");
    b.put_u32(db);
    encode_bytes_ascending(tbl.as_bytes(), &mut b);
    b.put_slice(trig.as_bytes());
    b.freeze()
}
pub fn encode_trigger_table_prefix(tid: TenantId, db: DatabaseId, tbl: &str) -> Bytes {
    encode_trigger_key(tid, db, tbl, "")
}
#[inline]
pub fn is_idem_key(k: &[u8]) -> bool {
    k.len() >= 15 && k[0] == NS_TENANT && k[9] == TENANT_NS_CATALOG && k[10..15] == *b"idem/"
}
pub fn encode_idem_value(exp_ms: u64, payload: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(12 + payload.len());
    b.put_slice(&IDEM_VAL_MAGIC);
    b.put_u64_le(exp_ms);
    b.put_slice(payload);
    b.freeze()
}
#[inline]
fn idem_exp(raw: &[u8]) -> Option<u64> {
    (raw.len() >= 12 && raw[..4] == IDEM_VAL_MAGIC)
        .then(|| u64::from_le_bytes(raw[4..12].try_into().unwrap()))
}
#[inline]
pub fn decode_idem_value(raw: &Bytes) -> (Option<u64>, Bytes) {
    idem_exp(raw).map_or_else(
        || (None, raw.clone()),
        |e| ((e != 0).then_some(e), raw.slice(12..)),
    )
}
#[inline]
pub fn is_idem_value_expired(raw: &[u8], now_ms: u64) -> bool {
    idem_exp(raw).is_some_and(|e| e > 0 && now_ms >= e)
}
pub fn encode_table_row_prefix(tid: TenantId, t: TableId) -> Bytes {
    data_pfx(tid, t, Some(DATA_TAG_ROW), 0).freeze()
}
pub fn encode_table_all_data_prefix(tid: TenantId, t: TableId) -> Bytes {
    data_pfx(tid, t, None, 0).freeze()
}
pub fn encode_row_key(tid: TenantId, t: TableId, pk: &[Datum]) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_ROW), 16);
    for v in pk {
        encode_datum_memcomparable(v, &mut b);
    }
    b.freeze()
}
pub fn encode_pk_suffix(pk: &[Datum]) -> Bytes {
    let mut b = BytesMut::with_capacity(16);
    for v in pk {
        encode_datum_memcomparable(v, &mut b);
    }
    b.freeze()
}
pub fn encode_row_key_from_pk_bytes(tid: TenantId, t: TableId, pk: &[u8]) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_ROW), pk.len());
    b.put_slice(pk);
    b.freeze()
}
pub fn encode_index_prefix(tid: TenantId, t: TableId, idx: IndexId) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_INDEX), 4);
    b.put_u32(idx);
    b.freeze()
}
pub fn encode_index_key(
    tid: TenantId,
    t: TableId,
    idx: IndexId,
    vals: &[Datum],
    pk: Option<&[u8]>,
) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_INDEX), 32);
    b.put_u32(idx);
    for v in vals {
        encode_datum_memcomparable(v, &mut b);
    }
    if let Some(p) = pk {
        b.put_slice(p);
    }
    b.freeze()
}
pub fn encode_inverted_index_prefix(tid: TenantId, t: TableId, idx: IndexId) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_INVERTED), 4);
    b.put_u32(idx);
    b.freeze()
}
pub fn encode_inverted_path_prefix(tid: TenantId, t: TableId, idx: IndexId, pid: PathId) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_INVERTED), 8);
    b.put_u32(idx);
    b.put_u32(pid);
    b.freeze()
}
pub fn encode_inverted_val_prefix(
    tid: TenantId,
    t: TableId,
    idx: IndexId,
    pid: PathId,
    val: &CanonicalJsonVal,
) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_INVERTED), 24);
    b.put_u32(idx);
    b.put_u32(pid);
    encode_canonical_json_val(val, &mut b);
    b.freeze()
}
pub fn encode_inverted_index_key(
    tid: TenantId,
    t: TableId,
    idx: IndexId,
    pid: PathId,
    val: &CanonicalJsonVal,
    pk: &[u8],
) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_INVERTED), 32 + pk.len());
    b.put_u32(idx);
    b.put_u32(pid);
    encode_canonical_json_val(val, &mut b);
    b.put_slice(pk);
    b.freeze()
}
pub fn extract_pk_from_inverted_key(k: &[u8]) -> DbResult<&[u8]> {
    if k.len() < 24 {
        return Err(DbError::Corruption("inverted index key too short".into()));
    }
    skip_canonical_json_val(&k[23..])
}
pub fn encode_blob_key(tid: TenantId, t: TableId, pk: &[u8], col: u16) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_BLOB), pk.len() + 2);
    b.put_slice(pk);
    b.put_u16(col);
    b.freeze()
}

/// Deterministic high-avalanche 64-bit hash (FNV-1a followed by SplitMix64/Murmur3 fmix64 finalizer).
/// Avoids low-bit clustering on sequential integer partition keys.
#[inline]
pub fn partition_hash_fmix64(bytes: &[u8]) -> u64 {
    let mut h = crate::fnv1a_64(bytes);
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ceb9fe1a85ec53);
    h ^ (h >> 33)
}

#[inline]
pub fn encode_mvcc_row_logical_key(pk_bytes: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(1 + pk_bytes.len());
    b.put_u8(MVCC_SUBTAG_ROW);
    b.put_slice(pk_bytes);
    b.freeze()
}

#[inline]
pub fn encode_mvcc_index_logical_key(idx: IndexId, idx_key_suffix: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(5 + idx_key_suffix.len());
    b.put_u8(MVCC_SUBTAG_INDEX);
    b.put_u32(idx);
    b.put_slice(idx_key_suffix);
    b.freeze()
}

/// Encode Percolator Lock key: `[0x01][tid:8][0x01][tbl:4][0x05][logical_key]`.
pub fn encode_mvcc_lock_key(tid: TenantId, t: TableId, logical_key: &[u8]) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_MVCC_LOCK), logical_key.len());
    b.put_slice(logical_key);
    b.freeze()
}

pub fn encode_mvcc_lock_table_prefix(tid: TenantId, t: TableId) -> Bytes {
    data_pfx(tid, t, Some(DATA_TAG_MVCC_LOCK), 0).freeze()
}

#[inline]
pub fn is_mvcc_lock_key(k: &[u8]) -> bool {
    k.len() >= 15 && k[0] == NS_TENANT && k[9] == TENANT_NS_DATA && k[14] == DATA_TAG_MVCC_LOCK
}

#[inline]
pub fn parse_mvcc_lock_key(k: &[u8]) -> Option<(TenantId, TableId, &[u8])> {
    if !is_mvcc_lock_key(k) {
        return None;
    }
    let tid = u64::from_be_bytes(k[1..9].try_into().unwrap());
    let tbl = u32::from_be_bytes(k[10..14].try_into().unwrap());
    Some((tid, tbl, &k[15..]))
}

/// Prefix for all `DATA_TAG_MVCC_WRITE` versions of `logical_key` (escaped with `encode_bytes_ascending`
/// so no shorter logical_key can ever collide with a longer prefix during range scans).
pub fn encode_mvcc_write_key_prefix(tid: TenantId, t: TableId, logical_key: &[u8]) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_MVCC_WRITE), logical_key.len() + 4);
    encode_bytes_ascending(logical_key, &mut b);
    b.freeze()
}

/// Encode Percolator Write key: `[prefix][escaped(logical_key)][!commit_ts:8 BE]`.
/// Descending `commit_ts` order guarantees the latest committed version appears first in LSM scans.
pub fn encode_mvcc_write_key(
    tid: TenantId,
    t: TableId,
    logical_key: &[u8],
    commit_ts: u64,
) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_MVCC_WRITE), logical_key.len() + 12);
    encode_bytes_ascending(logical_key, &mut b);
    b.put_u64(!commit_ts);
    b.freeze()
}

pub fn encode_mvcc_write_table_prefix(tid: TenantId, t: TableId) -> Bytes {
    data_pfx(tid, t, Some(DATA_TAG_MVCC_WRITE), 0).freeze()
}

pub fn encode_mvcc_write_subtag_prefix(tid: TenantId, t: TableId, subtag: u8) -> Bytes {
    // Escaped bytes start with the literal first byte when non-zero; subtag is 0x01/0x02 (never 0x00).
    let mut b = data_pfx(tid, t, Some(DATA_TAG_MVCC_WRITE), 1);
    b.put_u8(subtag);
    b.freeze()
}

#[inline]
pub fn is_mvcc_write_key(k: &[u8]) -> bool {
    k.len() >= 25 && k[0] == NS_TENANT && k[9] == TENANT_NS_DATA && k[14] == DATA_TAG_MVCC_WRITE
}

/// Zero-allocation slice view over an MVCC write key: returns `(raw_logical_prefix, commit_ts)`.
/// Two MVCC write keys share the exact same `(tid, tbl, logical_key)` iff their `raw_logical_prefix` slices are equal.
#[inline]
pub fn mvcc_write_key_prefix_and_ts(k: &[u8]) -> Option<(&[u8], u64)> {
    if !is_mvcc_write_key(k) {
        return None;
    }
    let split = k.len() - 8;
    let commit_ts = !u64::from_be_bytes(k[split..].try_into().unwrap());
    Some((&k[..split], commit_ts))
}

/// Zero-allocation unescape of an MVCC write key's logical key into a caller-owned scratch buffer.
pub fn decode_mvcc_write_logical_into(k: &[u8], out: &mut Vec<u8>) -> DbResult<u64> {
    if !is_mvcc_write_key(k) {
        return Err(DbError::Corruption("invalid mvcc write key".into()));
    }
    out.clear();
    let rest = walk_bytes_ascending(&k[15..], Some(out))?;
    if rest.len() != 8 {
        return Err(DbError::Corruption(
            "mvcc write key missing 8-byte commit_ts tail".into(),
        ));
    }
    Ok(!u64::from_be_bytes(rest.try_into().unwrap()))
}

pub fn decode_mvcc_write_key(k: &[u8]) -> DbResult<(TenantId, TableId, Vec<u8>, u64)> {
    if !is_mvcc_write_key(k) {
        return Err(DbError::Corruption("invalid mvcc write key".into()));
    }
    let tid = u64::from_be_bytes(k[1..9].try_into().unwrap());
    let tbl = u32::from_be_bytes(k[10..14].try_into().unwrap());
    let mut logical_key = Vec::with_capacity(k.len().saturating_sub(24));
    let commit_ts = decode_mvcc_write_logical_into(k, &mut logical_key)?;
    Ok((tid, tbl, logical_key, commit_ts))
}

/// Encode Percolator large-value Data key: `[prefix][escaped(logical_key)][!start_ts:8 BE]`.
pub fn encode_mvcc_data_key(tid: TenantId, t: TableId, logical_key: &[u8], start_ts: u64) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_MVCC_DATA), logical_key.len() + 12);
    encode_bytes_ascending(logical_key, &mut b);
    b.put_u64(!start_ts);
    b.freeze()
}

pub fn encode_mvcc_data_table_prefix(tid: TenantId, t: TableId) -> Bytes {
    data_pfx(tid, t, Some(DATA_TAG_MVCC_DATA), 0).freeze()
}

#[inline]
pub fn is_mvcc_data_prefix(k: &[u8]) -> bool {
    k.len() >= 15 && k[0] == NS_TENANT && k[9] == TENANT_NS_DATA && k[14] == DATA_TAG_MVCC_DATA
}

#[inline]
pub fn is_mvcc_data_key(k: &[u8]) -> bool {
    k.len() >= 25 && k[0] == NS_TENANT && k[9] == TENANT_NS_DATA && k[14] == DATA_TAG_MVCC_DATA
}

pub fn decode_mvcc_data_key(k: &[u8]) -> DbResult<(TenantId, TableId, Vec<u8>, u64)> {
    if !is_mvcc_data_key(k) {
        return Err(DbError::Corruption("invalid mvcc data key".into()));
    }
    let tid = u64::from_be_bytes(k[1..9].try_into().unwrap());
    let tbl = u32::from_be_bytes(k[10..14].try_into().unwrap());
    let (logical_key, rest) = decode_bytes_ascending(&k[15..])?;
    if rest.len() != 8 {
        return Err(DbError::Corruption(
            "mvcc data key missing 8-byte start_ts tail".into(),
        ));
    }
    let start_ts = !u64::from_be_bytes(rest.try_into().unwrap());
    Ok((tid, tbl, logical_key, start_ts))
}
pub fn encode_mvcc_key(uk: &[u8], ts: Lsn) -> Bytes {
    let mut b = BytesMut::with_capacity(uk.len() + 8);
    b.put_slice(uk);
    b.put_u64(!ts);
    b.freeze()
}
#[inline]
pub fn decode_mvcc_key(k: &[u8]) -> DbResult<(&[u8], Lsn)> {
    if k.len() < 8 {
        return Err(DbError::Corruption("mvcc internal key < 8 bytes".into()));
    }
    let s = k.len() - 8;
    Ok((&k[..s], !u64::from_be_bytes(k[s..].try_into().unwrap())))
}
#[inline]
pub fn cmp_internal_key(a: &[u8], b: &[u8]) -> Ordering {
    if a.len() >= 8 && b.len() >= 8 && a.len() == b.len() {
        return a.cmp(b);
    }
    let (au, at) = if a.len() >= 8 {
        a.split_at(a.len() - 8)
    } else {
        (a, &[][..])
    };
    let (bu, bt) = if b.len() >= 8 {
        b.split_at(b.len() - 8)
    } else {
        (b, &[][..])
    };
    au.cmp(bu).then_with(|| at.cmp(bt))
}
#[inline]
pub fn cmp_internal_key_parts(raw: &[u8], uk: &[u8], ts: Lsn) -> Ordering {
    if raw.len() < 8 {
        return raw.cmp(uk).then(Ordering::Less);
    }
    let (ru, rt) = raw.split_at(raw.len() - 8);
    ru.cmp(uk).then_with(|| rt.cmp(&(!ts).to_be_bytes()))
}

#[derive(Debug, Clone)]
pub struct InternalKey(pub Bytes);
impl InternalKey {
    #[inline]
    pub fn new(uk: &[u8], ts: Lsn) -> Self {
        Self(encode_mvcc_key(uk, ts))
    }
    #[inline]
    pub fn from_raw(raw: Bytes) -> Self {
        Self(raw)
    }
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
    #[inline]
    pub fn user_key(&self) -> &[u8] {
        &self.0[..self.0.len().saturating_sub(8)]
    }
    #[inline]
    pub fn ts(&self) -> Lsn {
        if self.0.len() < 8 {
            0
        } else {
            !u64::from_be_bytes(self.0[self.0.len() - 8..].try_into().unwrap())
        }
    }
}
impl PartialEq for InternalKey {
    fn eq(&self, o: &Self) -> bool {
        self.0 == o.0
    }
}
impl Eq for InternalKey {}
impl PartialOrd for InternalKey {
    #[inline]
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for InternalKey {
    #[inline]
    fn cmp(&self, o: &Self) -> Ordering {
        cmp_internal_key(&self.0, &o.0)
    }
}

fn encode_dec_parts(neg: bool, exp: i64, digits: &[u8], out: &mut BytesMut) {
    let start = out.len();
    out.put_u8(0xC0);
    if (-999..=64_534).contains(&exp) {
        out.put_u16((exp + 1000) as u16);
    } else {
        out.put_u16(if exp < -999 { 0x0000 } else { 0xFFFF });
        encode_i64_memcomparable(exp, out);
    }
    out.put_slice(digits);
    out.put_u8(0);
    if neg {
        for b in &mut out[start..] {
            *b = !*b;
        }
    }
}

fn encode_canonical_num(n: CanonicalNum, out: &mut BytesMut) {
    match n {
        CanonicalNum::NegInf => out.put_u8(CN_NEG_INF),
        CanonicalNum::NegHuge(Reverse(b)) => {
            out.put_u8(CN_NEG_HUGE);
            out.put_u64(!b);
        }
        CanonicalNum::NegFin(f) => {
            out.put_u8(CN_NEG_DEC);
            encode_fin_memcomparable(f, out);
        }
        CanonicalNum::NegTiny(Reverse(b)) => {
            out.put_u8(CN_NEG_TINY);
            out.put_u64(!b);
        }
        CanonicalNum::Zero => out.put_u8(CN_ZERO),
        CanonicalNum::PosTiny(b) => {
            out.put_u8(CN_POS_TINY);
            out.put_u64(b);
        }
        CanonicalNum::PosFin(f) => {
            out.put_u8(CN_POS_DEC);
            encode_fin_memcomparable(f, out);
        }
        CanonicalNum::PosHuge(b) => {
            out.put_u8(CN_POS_HUGE);
            out.put_u64(b);
        }
        CanonicalNum::PosInf => out.put_u8(CN_POS_INF),
        CanonicalNum::Nan => out.put_u8(CN_NAN),
    }
}

// BUG-55: order-isomorphic JSONB memcomparable encoding matching JsonbRef::cmp_json.
fn encode_jsonb_ord(r: JsonbRef<'_>, out: &mut BytesMut) {
    match r.tag() {
        TAG_NULL => out.put_u8(0),
        TAG_INT32 | TAG_INT64 | TAG_FLOAT64 => {
            out.put_u8(1);
            encode_canonical_num(r.as_canonical_num().unwrap_or(CanonicalNum::Zero), out);
        }
        TAG_STRING => {
            out.put_u8(2);
            encode_bytes_ascending(r.as_str().unwrap_or("").as_bytes(), out);
        }
        TAG_OBJECT => {
            out.put_u8(3);
            for (k, v) in r.object_iter() {
                out.put_u8(1);
                encode_bytes_ascending(k.as_bytes(), out);
                encode_jsonb_ord(v, out);
            }
            out.put_u8(0);
        }
        TAG_ARRAY => {
            out.put_u8(4);
            for e in r.array_iter() {
                out.put_u8(1);
                encode_jsonb_ord(e, out);
            }
            out.put_u8(0);
        }
        TAG_FALSE | TAG_TRUE => {
            out.put_u8(5);
            out.put_u8(u8::from(r.tag() == TAG_TRUE));
        }
        _ => out.put_u8(0),
    }
}

fn decode_jsonb_ord(input: &[u8], depth: usize) -> DbResult<(serde_json::Value, &[u8])> {
    if depth > MAX_JSONB_DEPTH {
        return Err(DbError::Corruption("jsonb key exceeds max depth".into()));
    }
    let (&tag, r) = input
        .split_first()
        .ok_or_else(|| DbError::Corruption("truncated jsonb key".into()))?;
    match tag {
        0 => Ok((serde_json::Value::Null, r)),
        1 => {
            let (&sub, r) = r
                .split_first()
                .ok_or_else(|| DbError::Corruption("truncated jsonb num".into()))?;
            let (val, rest) = match sub {
                CN_ZERO => (serde_json::Value::from(0i64), r),
                CN_NEG_HUGE | CN_NEG_TINY => {
                    let b: [u8; 8] = r
                        .get(..8)
                        .ok_or_else(|| DbError::Corruption("truncated jsonb num".into()))?
                        .try_into()
                        .unwrap();
                    let f = -f64::from_bits(!u64::from_be_bytes(b));
                    (
                        serde_json::Number::from_f64(f)
                            .map(serde_json::Value::Number)
                            .unwrap_or(serde_json::Value::Null),
                        &r[8..],
                    )
                }
                CN_POS_TINY | CN_POS_HUGE => {
                    let b: [u8; 8] = r
                        .get(..8)
                        .ok_or_else(|| DbError::Corruption("truncated jsonb num".into()))?
                        .try_into()
                        .unwrap();
                    let f = f64::from_bits(u64::from_be_bytes(b));
                    (
                        serde_json::Number::from_f64(f)
                            .map(serde_json::Value::Number)
                            .unwrap_or(serde_json::Value::Null),
                        &r[8..],
                    )
                }
                CN_NEG_DEC | CN_POS_DEC => {
                    let (d, rest) = decode_sql_decimal(r)?;
                    let v = match d {
                        Datum::Decimal(dec) => {
                            let n = dec.normalize();
                            if n.fract().is_zero()
                                && let Some(i) = rust_decimal::prelude::ToPrimitive::to_i64(&n)
                            {
                                serde_json::Value::from(i)
                            } else {
                                rust_decimal::prelude::ToPrimitive::to_f64(&n)
                                    .and_then(serde_json::Number::from_f64)
                                    .map(serde_json::Value::Number)
                                    .unwrap_or(serde_json::Value::Null)
                            }
                        }
                        Datum::WideDecimal(wd) => {
                            use bigdecimal::ToPrimitive;
                            wd.to_f64()
                                .and_then(serde_json::Number::from_f64)
                                .map(serde_json::Value::Number)
                                .unwrap_or(serde_json::Value::Null)
                        }
                        _ => serde_json::Value::Null,
                    };
                    (v, rest)
                }
                _ => return Err(DbError::Corruption("invalid jsonb num subtag".into())),
            };
            Ok((val, rest))
        }
        2 => {
            let (b, rest) = decode_bytes_ascending(r)?;
            let s = String::from_utf8(b)
                .map_err(|_| DbError::Corruption("invalid utf8 in jsonb key".into()))?;
            Ok((serde_json::Value::String(s), rest))
        }
        3 => {
            let (mut map, mut cur) = (serde_json::Map::new(), r);
            loop {
                let (&m, next) = cur
                    .split_first()
                    .ok_or_else(|| DbError::Corruption("unterminated jsonb object key".into()))?;
                if m == 0 {
                    return Ok((serde_json::Value::Object(map), next));
                }
                if m != 1 {
                    return Err(DbError::Corruption("invalid jsonb object entry tag".into()));
                }
                let (kb, next) = decode_bytes_ascending(next)?;
                let k = String::from_utf8(kb)
                    .map_err(|_| DbError::Corruption("invalid utf8 jsonb key".into()))?;
                let (v, next) = decode_jsonb_ord(next, depth + 1)?;
                map.insert(k, v);
                cur = next;
            }
        }
        4 => {
            let (mut arr, mut cur) = (Vec::new(), r);
            loop {
                let (&m, next) = cur
                    .split_first()
                    .ok_or_else(|| DbError::Corruption("unterminated jsonb array key".into()))?;
                if m == 0 {
                    return Ok((serde_json::Value::Array(arr), next));
                }
                if m != 1 {
                    return Err(DbError::Corruption("invalid jsonb array entry tag".into()));
                }
                let (v, next) = decode_jsonb_ord(next, depth + 1)?;
                arr.push(v);
                cur = next;
            }
        }
        5 => {
            let (&b, rest) = r
                .split_first()
                .ok_or_else(|| DbError::Corruption("truncated jsonb bool key".into()))?;
            Ok((serde_json::Value::Bool(b != 0), rest))
        }
        o => Err(DbError::Corruption(format!("invalid jsonb ord tag {o}"))),
    }
}

pub fn encode_datum_memcomparable(d: &Datum, out: &mut BytesMut) {
    match d {
        Datum::Null => out.put_u8(MC_NULL),
        Datum::Bool(b) => {
            out.put_u8(MC_BOOL);
            out.put_u8(u8::from(*b));
        }
        Datum::Int64(v) => {
            out.put_u8(MC_INT64);
            encode_i64_memcomparable(*v, out);
        }
        Datum::Float64(f) => {
            out.put_u8(MC_FLOAT64);
            encode_f64_memcomparable(*f, out);
        }
        Datum::String(s) => {
            out.put_u8(MC_STRING);
            encode_bytes_ascending(s.as_bytes(), out);
        }
        Datum::Bytes(b) => {
            out.put_u8(MC_BYTES);
            encode_bytes_ascending(b, out);
        }
        Datum::UInt64(u) => {
            out.put_u8(MC_UINT64);
            out.put_u64(*u);
        }
        Datum::Enum(rank, label) => {
            out.put_u8(MC_ENUM);
            encode_bytes_ascending(label.as_bytes(), out);
            out.put_u16(*rank);
        }
        Datum::WideDecimal(d) => {
            out.put_u8(MC_DECIMAL);
            let (c, sc) = d.normalized().as_bigint_and_exponent();
            let t = c.to_string();
            let dig = t.trim_start_matches('-');
            if dig == "0" {
                out.put_u8(0x80);
                return;
            }
            encode_dec_parts(
                t.starts_with('-'),
                dig.len() as i64 - sc,
                dig.trim_end_matches('0').as_bytes(),
                out,
            );
        }
        Datum::Decimal(d) => {
            out.put_u8(MC_DECIMAL);
            encode_decimal_memcomparable(*d, out);
        }
        Datum::Date(d) => {
            out.put_u8(MC_DATE);
            encode_i64_memcomparable(*d as i64, out);
        }
        Datum::Timestamp(us) => {
            out.put_u8(MC_TIMESTAMP);
            encode_i64_memcomparable(*us, out);
        }
        Datum::Jsonb(j) => {
            out.put_u8(MC_JSONB_ORD);
            encode_jsonb_ord(j.as_ref(), out);
        }
    }
}

pub fn decode_datum_memcomparable(input: &[u8]) -> DbResult<(Datum, &[u8])> {
    let (&tag, r) = input
        .split_first()
        .ok_or_else(|| DbError::Corruption("empty memcomparable key".into()))?;
    match tag {
        MC_NULL => Ok((Datum::Null, r)),
        MC_BOOL => {
            let (&b, r) = r
                .split_first()
                .ok_or_else(|| DbError::Corruption("truncated bool key".into()))?;
            Ok((Datum::Bool(b != 0), r))
        }
        MC_INT64 => {
            let (v, r) = decode_i64_memcomparable(r)?;
            Ok((Datum::Int64(v), r))
        }
        MC_FLOAT64 => {
            let (v, r) = decode_f64_memcomparable(r)?;
            Ok((Datum::Float64(v), r))
        }
        MC_STRING => {
            let (b, r) = decode_bytes_ascending(r)?;
            Ok((
                Datum::String(
                    String::from_utf8(b)
                        .map_err(|_| DbError::Corruption("non-utf8 string in key".into()))?,
                ),
                r,
            ))
        }
        MC_BYTES => {
            let (b, r) = decode_bytes_ascending(r)?;
            Ok((Datum::Bytes(Bytes::from(b)), r))
        }
        MC_DECIMAL => decode_sql_decimal(r),
        MC_UINT64 => {
            // BUG-54: explicit truncated error instead of falling through to unknown tag.
            let b: [u8; 8] = r
                .get(..8)
                .ok_or_else(|| DbError::Corruption("truncated uint64 key".into()))?
                .try_into()
                .unwrap();
            Ok((Datum::UInt64(u64::from_be_bytes(b)), &r[8..]))
        }
        MC_ENUM => {
            let (b, rest) = decode_bytes_ascending(r)?;
            let rk: [u8; 2] = rest
                .get(..2)
                .ok_or_else(|| DbError::Corruption("truncated ENUM key".into()))?
                .try_into()
                .unwrap();
            Ok((
                Datum::Enum(
                    u16::from_be_bytes(rk),
                    String::from_utf8(b)
                        .map_err(|_| DbError::Corruption("invalid ENUM key".into()))?,
                ),
                &rest[2..],
            ))
        }
        MC_DATE => {
            let (v, r) = decode_i64_memcomparable(r)?;
            // BUG-54: reject out-of-range i32 dates instead of silent truncation.
            let d = i32::try_from(v)
                .map_err(|_| DbError::Corruption("date key outside i32 range".into()))?;
            Ok((Datum::Date(d), r))
        }
        MC_TIMESTAMP => {
            let (v, r) = decode_i64_memcomparable(r)?;
            Ok((Datum::Timestamp(v), r))
        }
        MC_JSONB => {
            let (b, r) = decode_bytes_ascending(r)?;
            Ok((Datum::Jsonb(Jsonb::from_bytes(Bytes::from(b))?), r))
        }
        MC_JSONB_ORD => {
            let (v, r) = decode_jsonb_ord(r, 0)?;
            Ok((Datum::Jsonb(Jsonb::try_from_serde_value(&v)?), r))
        }
        other => Err(DbError::Corruption(format!(
            "unknown memcomparable tag {other}"
        ))),
    }
}

pub fn encode_canonical_json_val(val: &CanonicalJsonVal, out: &mut BytesMut) {
    match val {
        CanonicalJsonVal::Null => out.put_u8(CJ_NULL),
        CanonicalJsonVal::Bool(b) => {
            out.put_u8(CJ_BOOL);
            out.put_u8(u8::from(*b));
        }
        CanonicalJsonVal::Number(n) => {
            out.put_u8(CJ_NUMBER);
            encode_canonical_num(*n, out);
        }
        CanonicalJsonVal::String(s) => {
            out.put_u8(CJ_STRING);
            encode_bytes_ascending(s.as_bytes(), out);
        }
        CanonicalJsonVal::Container => out.put_u8(CJ_CONTAINER),
    }
}

pub fn skip_canonical_json_val(input: &[u8]) -> DbResult<&[u8]> {
    let (&tag, r) = input
        .split_first()
        .ok_or_else(|| DbError::Corruption("empty canonical json value".into()))?;
    match tag {
        CJ_NULL | CJ_CONTAINER => Ok(r),
        CJ_BOOL => r
            .get(1..)
            .ok_or_else(|| DbError::Corruption("truncated canonical bool".into())),
        CJ_NUMBER => match *r
            .first()
            .ok_or_else(|| DbError::Corruption("truncated canonical number".into()))?
        {
            CN_NEG_INF | CN_ZERO | CN_POS_INF | CN_NAN => Ok(&r[1..]),
            CN_NEG_HUGE | CN_NEG_TINY | CN_POS_TINY | CN_POS_HUGE => r
                .get(9..)
                .ok_or_else(|| DbError::Corruption("truncated canonical number".into())),
            CN_NEG_DEC | CN_POS_DEC => skip_decimal_memcomparable(&r[1..]),
            s => Err(DbError::Corruption(format!(
                "unknown canonical num subtag {s}"
            ))),
        },
        CJ_STRING => skip_bytes_ascending(r),
        t => Err(DbError::Corruption(format!(
            "unknown canonical json tag {t}"
        ))),
    }
}

#[inline]
pub fn encode_i64_memcomparable(v: i64, out: &mut BytesMut) {
    out.put_u64((v as u64) ^ (1u64 << 63));
}
#[inline]
pub fn decode_i64_memcomparable(i: &[u8]) -> DbResult<(i64, &[u8])> {
    let b: [u8; 8] = i
        .get(..8)
        .ok_or_else(|| DbError::Corruption("truncated i64 key".into()))?
        .try_into()
        .unwrap();
    Ok(((u64::from_be_bytes(b) ^ (1u64 << 63)) as i64, &i[8..]))
}
#[inline]
pub fn encode_f64_memcomparable(v: f64, out: &mut BytesMut) {
    let b = (if v.is_nan() {
        f64::NAN
    } else if v == 0.0 {
        0.0
    } else {
        v
    })
    .to_bits();
    out.put_u64(if (b >> 63) != 0 { !b } else { b ^ (1u64 << 63) });
}
#[inline]
pub fn decode_f64_memcomparable(i: &[u8]) -> DbResult<(f64, &[u8])> {
    let e = u64::from_be_bytes(
        i.get(..8)
            .ok_or_else(|| DbError::Corruption("truncated f64 key".into()))?
            .try_into()
            .unwrap(),
    );
    Ok((
        f64::from_bits(if (e >> 63) != 0 { e ^ (1u64 << 63) } else { !e }),
        &i[8..],
    ))
}

pub fn encode_bytes_ascending(data: &[u8], out: &mut BytesMut) {
    let (ch, rem) = data.as_chunks::<8>();
    for c in ch {
        out.put_slice(c);
        out.put_u8(0xFF);
    }
    let pad = 8 - rem.len();
    out.put_slice(rem);
    out.put_bytes(0, pad);
    out.put_u8(0xFF - pad as u8);
}

#[inline]
fn walk_bytes_ascending<'a>(mut i: &'a [u8], mut out: Option<&mut Vec<u8>>) -> DbResult<&'a [u8]> {
    loop {
        if i.len() < 9 {
            return Err(DbError::Corruption(
                "truncated ascending bytes group".into(),
            ));
        }
        let (grp, m) = (&i[..8], i[8]);
        i = &i[9..];
        if m == 0xFF {
            if let Some(ref mut v) = out {
                v.extend_from_slice(grp);
            }
        } else {
            let pad = (0xFF - m) as usize;
            if pad == 0 || pad > 8 || !grp[8 - pad..].iter().all(|&b| b == 0) {
                return Err(DbError::Corruption(format!("invalid bytes marker {m}")));
            }
            if let Some(ref mut v) = out {
                v.extend_from_slice(&grp[..8 - pad]);
            }
            return Ok(i);
        }
    }
}
#[inline]
pub fn skip_bytes_ascending(input: &[u8]) -> DbResult<&[u8]> {
    walk_bytes_ascending(input, None)
}
pub fn decode_bytes_ascending(input: &[u8]) -> DbResult<(Vec<u8>, &[u8])> {
    let mut v = Vec::new();
    let r = walk_bytes_ascending(input, Some(&mut v))?;
    Ok((v, r))
}

fn encode_fin_memcomparable(fin: FinNum, out: &mut BytesMut) {
    match fin {
        FinNum::Dec(d) => encode_decimal_memcomparable(d, out),
        FinNum::Dyadic(bits) => {
            let (neg, m, e) = decode_f64_dyadic(f64::from_bits(bits));
            let mut limbs = vec![(m % 1_000_000_000) as u32];
            if m >= 1_000_000_000 {
                limbs.push((m / 1_000_000_000) as u32);
            }
            let mul = |ls: &mut Vec<u32>, k: u64| {
                let mut c = 0u64;
                for l in ls.iter_mut() {
                    let v = (*l as u64) * k + c;
                    *l = (v % 1_000_000_000) as u32;
                    c = v / 1_000_000_000;
                }
                while c > 0 {
                    ls.push((c % 1_000_000_000) as u32);
                    c /= 1_000_000_000;
                }
            };
            if e > 0 {
                let mut r = e as u32;
                while r > 0 {
                    let s = r.min(20);
                    mul(&mut limbs, 1u64 << s);
                    r -= s;
                }
            } else if e < 0 {
                let mut r = (-e) as u32;
                while r > 0 {
                    let s = r.min(12);
                    mul(&mut limbs, 5u64.pow(s));
                    r -= s;
                }
            }
            let mut dig = Vec::with_capacity(limbs.len() * 9);
            dig.extend_from_slice(limbs.last().unwrap().to_string().as_bytes());
            for &l in limbs[..limbs.len() - 1].iter().rev() {
                dig.extend_from_slice(format!("{l:09}").as_bytes());
            }
            let exp = dig.len() as i64 + i64::from(e.min(0));
            while dig.last() == Some(&b'0') {
                dig.pop();
            }
            encode_dec_parts(neg, exp, &dig, out);
        }
    }
}

pub fn encode_decimal_memcomparable(dec: Decimal, out: &mut BytesMut) {
    let d = dec.normalize();
    if d.is_zero() {
        out.put_u8(0x80);
        return;
    }
    let (mut m, mut dig, mut st) = (d.mantissa().unsigned_abs(), [0u8; 32], 32usize);
    while m > 0 {
        st -= 1;
        dig[st] = b'0' + (m % 10) as u8;
        m /= 10;
    }
    let mut end = 32usize;
    while end > st && dig[end - 1] == b'0' {
        end -= 1;
    }
    encode_dec_parts(
        d.is_sign_negative(),
        (32 - st) as i64 - d.scale() as i64,
        &dig[st..end],
        out,
    );
}

#[inline]
fn skip_decimal_memcomparable(i: &[u8]) -> DbResult<&[u8]> {
    match *i
        .first()
        .ok_or_else(|| DbError::Corruption("empty decimal key".into()))?
    {
        0x80 => Ok(&i[1..]),
        tag @ (0xC0 | 0x3F) if i.len() >= 4 => {
            let neg = tag == 0x3F;
            let raw_e = u16::from_be_bytes([
                if neg { !i[1] } else { i[1] },
                if neg { !i[2] } else { i[2] },
            ]);
            let ds = if raw_e == 0 || raw_e == 0xFFFF { 11 } else { 3 };
            if i.len() <= ds {
                return Err(DbError::Corruption("truncated decimal key".into()));
            }
            let tp = i[ds..]
                .iter()
                .position(|&b| b == if neg { 0xFF } else { 0 })
                .ok_or_else(|| DbError::Corruption("unterminated decimal key".into()))?;
            Ok(&i[ds + tp + 1..])
        }
        0xC0 | 0x3F => Err(DbError::Corruption("truncated decimal key".into())),
        t => Err(DbError::Corruption(format!("invalid decimal sign tag {t}"))),
    }
}

pub fn decode_decimal_memcomparable(i: &[u8]) -> DbResult<(Decimal, &[u8])> {
    match decode_sql_decimal(i)? {
        (Datum::Decimal(d), r) => Ok((d, r)),
        _ => Err(DbError::Corruption("decimal exceeds narrow format".into())),
    }
}

fn decode_sql_decimal(input: &[u8]) -> DbResult<(Datum, &[u8])> {
    let rest = skip_decimal_memcomparable(input)?;
    if input[0] == 0x80 {
        return Ok((Datum::Decimal(Decimal::ZERO), rest));
    }
    let neg = input[0] == 0x3F;
    let u = |b: u8| if neg { !b } else { b };
    let raw_e = u16::from_be_bytes([u(input[1]), u(input[2])]);
    let (exp, ds) = if raw_e == 0 || raw_e == 0xFFFF {
        let mut eb = [0u8; 8];
        for (k, d) in eb.iter_mut().enumerate() {
            *d = u(input[3 + k]);
        }
        let exp = (u64::from_be_bytes(eb) ^ (1u64 << 63)) as i64;
        // BUG-54: reject non-canonical extended exponents that violate sort order.
        if (raw_e == 0 && exp >= -999) || (raw_e == 0xFFFF && exp <= 64_534) {
            return Err(DbError::Corruption("non-canonical decimal exponent".into()));
        }
        (exp, 11)
    } else {
        (i64::from(raw_e) - 1000, 3)
    };
    let digits = &input[ds..input.len() - rest.len() - 1];
    if digits.is_empty() || !digits.iter().all(|&b| u(b).is_ascii_digit()) {
        return Err(DbError::Corruption(
            "invalid decimal mantissa in key".into(),
        ));
    }
    // BUG-54: checked subtraction prevents i64::MIN overflow & release-mode 10_i128.pow() panic.
    let scale = (digits.len() as i64)
        .checked_sub(exp)
        .ok_or_else(|| DbError::Corruption("decimal scale overflow in key".into()))?;
    if digits.len() <= 29 && (-28..=28).contains(&scale) && exp <= 29 {
        let v = digits
            .iter()
            .fold(0_i128, |a, &b| a * 10 + i128::from(u(b) - b'0'));
        if let Some(scaled) =
            (if neg { -v } else { v }).checked_mul(10_i128.pow((-scale).max(0) as u32))
            && let Ok(d) = Decimal::try_from_i128_with_scale(scaled, scale.max(0) as u32)
        {
            return Ok((Datum::Decimal(d), rest));
        }
    }
    let bs: Vec<u8> = digits.iter().copied().map(u).collect();
    let m = bigdecimal::num_bigint::BigInt::parse_bytes(&bs, 10)
        .ok_or_else(|| DbError::Corruption("invalid wide decimal in key".into()))?;
    Ok((
        Datum::WideDecimal(bigdecimal::BigDecimal::new(if neg { -m } else { m }, scale)),
        rest,
    ))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef {
    pub col_id: u16,
    pub byte_len: u32,
    pub fingerprint: u64,
}
#[derive(Debug, Clone)]
pub enum StoredCell {
    Inline(Datum),
    BlobRef(BlobRef),
}

const CELL_NULL: u8 = 0;
const CELL_BOOL: u8 = 1;
const CELL_INT64: u8 = 2;
const CELL_FLOAT64: u8 = 3;
const CELL_DECIMAL: u8 = 4;
const CELL_STRING: u8 = 5;
const CELL_BYTES: u8 = 6;
const CELL_DATE: u8 = 7;
const CELL_TIMESTAMP: u8 = 8;
const CELL_JSONB_INLINE: u8 = 9;
const CELL_JSONB_BLOB_REF: u8 = 10;
const CELL_UINT64: u8 = 11;
const CELL_ENUM: u8 = 12;
const CELL_WIDE_DECIMAL: u8 = 13;

pub fn encode_row_cells(cells: &[StoredCell]) -> Bytes {
    let mut o = BytesMut::with_capacity(2 + cells.len() * 12);
    o.put_u16_le(cells.len() as u16);
    let put_lp = |o: &mut BytesMut, tag: u8, s: &[u8]| {
        o.put_u8(tag);
        o.put_u32_le(s.len() as u32);
        o.put_slice(s);
    };
    for c in cells {
        match c {
            StoredCell::Inline(d) => match d {
                Datum::Null => o.put_u8(CELL_NULL),
                Datum::Bool(b) => {
                    o.put_u8(CELL_BOOL);
                    o.put_u8(u8::from(*b));
                }
                Datum::Int64(i) => {
                    o.put_u8(CELL_INT64);
                    o.put_i64_le(*i);
                }
                Datum::Float64(f) => {
                    o.put_u8(CELL_FLOAT64);
                    o.put_f64_le(*f);
                }
                Datum::UInt64(u) => {
                    o.put_u8(CELL_UINT64);
                    o.put_u64_le(*u);
                }
                Datum::Enum(r, l) => {
                    o.put_u8(CELL_ENUM);
                    o.put_u32_le(2 + l.len() as u32);
                    o.put_u16_le(*r);
                    o.put_slice(l.as_bytes());
                }
                Datum::WideDecimal(d) => {
                    put_lp(&mut o, CELL_WIDE_DECIMAL, d.to_plain_string().as_bytes())
                }
                Datum::Decimal(d) => {
                    o.put_u8(CELL_DECIMAL);
                    o.put_slice(&d.serialize());
                }
                Datum::String(s) => put_lp(&mut o, CELL_STRING, s.as_bytes()),
                Datum::Bytes(b) => put_lp(&mut o, CELL_BYTES, b),
                Datum::Date(d) => {
                    o.put_u8(CELL_DATE);
                    o.put_i32_le(*d);
                }
                Datum::Timestamp(t) => {
                    o.put_u8(CELL_TIMESTAMP);
                    o.put_i64_le(*t);
                }
                Datum::Jsonb(j) => put_lp(&mut o, CELL_JSONB_INLINE, j.as_bytes()),
            },
            StoredCell::BlobRef(r) => {
                o.put_u8(CELL_JSONB_BLOB_REF);
                o.put_u16_le(r.col_id);
                o.put_u32_le(r.byte_len);
                o.put_u64_le(r.fingerprint);
            }
        }
    }
    o.freeze()
}

#[inline]
fn take<'a>(raw: &'a [u8], pos: &mut usize, n: usize) -> DbResult<&'a [u8]> {
    let end = pos
        .checked_add(n)
        .ok_or_else(|| DbError::Corruption("row payload overflow".into()))?;
    let s = raw
        .get(*pos..end)
        .ok_or_else(|| DbError::Corruption("truncated row cell".into()))?;
    *pos = end;
    Ok(s)
}

macro_rules! rd_le {
    ($raw:expr, $pos:expr, $ty:ty) => {
        <$ty>::from_le_bytes(
            take($raw, $pos, std::mem::size_of::<$ty>())?
                .try_into()
                .unwrap(),
        )
    };
}

pub type DecodedRowDatums = (Vec<Datum>, Vec<(usize, BlobRef)>);

fn decode_cells_core(
    raw: &[u8],
    owner: Option<&Bytes>,
    needed: Option<&[bool]>,
    mut on_cell: impl FnMut(usize, StoredCell),
) -> DbResult<usize> {
    let mut pos = 0usize;
    let count = rd_le!(raw, &mut pos, u16) as usize;
    let slice_b = |s: usize, l: usize| {
        owner.map_or_else(
            || Bytes::copy_from_slice(&raw[s..s + l]),
            |b| b.slice(s..s + l),
        )
    };
    for idx in 0..count {
        let tag = take(raw, &mut pos, 1)?[0];
        if !needed.is_none_or(|m| m.get(idx).copied().unwrap_or(false)) {
            let skip = match tag {
                CELL_NULL => 0,
                CELL_BOOL => 1,
                CELL_DATE => 4,
                CELL_UINT64 | CELL_INT64 | CELL_FLOAT64 | CELL_TIMESTAMP => 8,
                CELL_JSONB_BLOB_REF => 14,
                CELL_DECIMAL => 16,
                CELL_WIDE_DECIMAL | CELL_ENUM | CELL_STRING | CELL_BYTES | CELL_JSONB_INLINE => {
                    rd_le!(raw, &mut pos, u32) as usize
                }
                o => return Err(DbError::Corruption(format!("unknown row cell tag {o}"))),
            };
            let _ = take(raw, &mut pos, skip)?;
            on_cell(idx, StoredCell::Inline(Datum::Null));
            continue;
        }
        let cell = match tag {
            CELL_NULL => StoredCell::Inline(Datum::Null),
            CELL_BOOL => StoredCell::Inline(Datum::Bool(take(raw, &mut pos, 1)?[0] != 0)),
            CELL_INT64 => StoredCell::Inline(Datum::Int64(rd_le!(raw, &mut pos, i64))),
            CELL_FLOAT64 => StoredCell::Inline(Datum::Float64(rd_le!(raw, &mut pos, f64))),
            CELL_UINT64 => StoredCell::Inline(Datum::UInt64(rd_le!(raw, &mut pos, u64))),
            CELL_DATE => StoredCell::Inline(Datum::Date(rd_le!(raw, &mut pos, i32))),
            CELL_TIMESTAMP => StoredCell::Inline(Datum::Timestamp(rd_le!(raw, &mut pos, i64))),
            CELL_ENUM => {
                let l = rd_le!(raw, &mut pos, u32) as usize;
                let p = take(raw, &mut pos, l)?;
                let lbl = p
                    .get(2..)
                    .and_then(|s| std::str::from_utf8(s).ok())
                    .ok_or_else(|| DbError::Corruption("invalid ENUM payload".into()))?;
                StoredCell::Inline(Datum::Enum(
                    u16::from_le_bytes(p[..2].try_into().unwrap()),
                    lbl.into(),
                ))
            }
            CELL_WIDE_DECIMAL => {
                let l = rd_le!(raw, &mut pos, u32) as usize;
                let d = std::str::from_utf8(take(raw, &mut pos, l)?)
                    .ok()
                    .filter(|s| !s.contains(['e', 'E']))
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| DbError::Corruption("invalid wide decimal".into()))?;
                StoredCell::Inline(Datum::WideDecimal(d))
            }
            CELL_DECIMAL => {
                let b: [u8; 16] = take(raw, &mut pos, 16)?.try_into().unwrap();
                if b[0] != 0 || b[1] != 0 || b[2] > 28 || (b[3] & 0x7f) != 0 {
                    return Err(DbError::Corruption("invalid decimal payload in row".into()));
                }
                StoredCell::Inline(Datum::Decimal(Decimal::deserialize(b)))
            }
            CELL_STRING => {
                let l = rd_le!(raw, &mut pos, u32) as usize;
                StoredCell::Inline(Datum::String(
                    std::str::from_utf8(take(raw, &mut pos, l)?)
                        .map_err(|_| DbError::Corruption("invalid utf8 in row".into()))?
                        .to_owned(),
                ))
            }
            CELL_BYTES => {
                let l = rd_le!(raw, &mut pos, u32) as usize;
                let st = pos;
                let _ = take(raw, &mut pos, l)?;
                StoredCell::Inline(Datum::Bytes(slice_b(st, l)))
            }
            CELL_JSONB_INLINE => {
                let l = rd_le!(raw, &mut pos, u32) as usize;
                let st = pos;
                let _ = take(raw, &mut pos, l)?;
                StoredCell::Inline(Datum::Jsonb(Jsonb::from_bytes(slice_b(st, l))?))
            }
            CELL_JSONB_BLOB_REF => StoredCell::BlobRef(BlobRef {
                col_id: rd_le!(raw, &mut pos, u16),
                byte_len: rd_le!(raw, &mut pos, u32),
                fingerprint: rd_le!(raw, &mut pos, u64),
            }),
            o => return Err(DbError::Corruption(format!("unknown row cell tag {o}"))),
        };
        on_cell(idx, cell);
    }
    // BUG-54: reject trailing garbage bytes in row payloads.
    if pos != raw.len() {
        return Err(DbError::Corruption("trailing bytes in row payload".into()));
    }
    Ok(count)
}

pub fn decode_row_into(
    buf: &Bytes,
    col_len: usize,
    needed: Option<&[bool]>,
    row: &mut Vec<Datum>,
    blobs: &mut Vec<(usize, BlobRef)>,
) -> DbResult<()> {
    row.clear();
    blobs.clear();
    row.reserve(col_len);
    decode_cells_core(buf, Some(buf), needed, |idx, c| match c {
        StoredCell::Inline(d) => row.push(d),
        StoredCell::BlobRef(r) => {
            blobs.push((idx, r));
            row.push(Datum::Null);
        }
    })?;
    if row.len() < col_len {
        row.resize(col_len, Datum::Null);
    }
    Ok(())
}
pub fn decode_row_datums(
    buf: &Bytes,
    col_len: usize,
    needed: Option<&[bool]>,
) -> DbResult<DecodedRowDatums> {
    let (mut r, mut b) = (Vec::new(), Vec::new());
    decode_row_into(buf, col_len, needed, &mut r, &mut b)?;
    Ok((r, b))
}
fn decode_row_inner(raw: &[u8], owner: Option<&Bytes>) -> DbResult<Vec<StoredCell>> {
    let mut c = Vec::new();
    decode_cells_core(raw, owner, None, |_, x| c.push(x))?;
    Ok(c)
}
pub fn decode_row_cells_bytes(buf: &Bytes) -> DbResult<Vec<StoredCell>> {
    decode_row_inner(buf, Some(buf))
}
pub fn decode_row_cells(raw: &[u8]) -> DbResult<Vec<StoredCell>> {
    decode_row_inner(raw, None)
}
/// Fast projected row decoder for pre-compiled OLTP read templates.
/// Returns `Ok(None)` if schema evolution left missing columns (needing defaults) or if a projected
/// cell is an external `BlobRef` requiring async fetch, so callers can cleanly fall back.
#[inline]
pub fn decode_projected_row(
    buf: &Bytes,
    schema_col_count: usize,
    proj_cols: &[usize],
    col_needed: &[bool],
    is_strictly_ascending: bool,
) -> DbResult<Option<Vec<Datum>>> {
    if is_strictly_ascending {
        let mut out = Vec::with_capacity(proj_cols.len());
        let mut hit_blob = false;
        let count = decode_cells_core(buf, Some(buf), Some(col_needed), |idx, c| {
            if col_needed.get(idx).copied().unwrap_or(false) {
                match c {
                    StoredCell::Inline(d) => out.push(d),
                    StoredCell::BlobRef(_) => hit_blob = true,
                }
            }
        })?;
        if hit_blob || count < schema_col_count || out.len() != proj_cols.len() {
            return Ok(None);
        }
        return Ok(Some(out));
    }
    let mut full = Vec::with_capacity(schema_col_count);
    let mut hit_blob = false;
    let count = decode_cells_core(buf, Some(buf), Some(col_needed), |idx, c| match c {
        StoredCell::Inline(d) => full.push(d),
        StoredCell::BlobRef(_) => {
            if col_needed.get(idx).copied().unwrap_or(false) {
                hit_blob = true;
            }
            full.push(Datum::Null);
        }
    })?;
    if hit_blob || count < schema_col_count {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(proj_cols.len());
    for &ci in proj_cols {
        out.push(full[ci].clone());
    }
    Ok(Some(out))
}
/// Item 4: zero-allocation fast extractor for a small set of signed integer (`CELL_INT64`/`CELL_NULL`)
/// column indices directly from encoded row bytes, skipping non-requested columns without decoding
/// strings/JSONB or validating UTF-8. Returns `Ok(false)` if any target cell has an unexpected tag
/// so callers can fall back to the general decoder cleanly.
#[inline]
pub fn extract_int_cols_from_row(
    raw: &[u8],
    targets: &[usize],
    max_target: usize,
    out: &mut [Option<i64>],
) -> DbResult<bool> {
    let mut pos = 0usize;
    let count = rd_le!(raw, &mut pos, u16) as usize;
    out[..targets.len()].fill(None);
    let stop = count.min(max_target.saturating_add(1));
    for idx in 0..stop {
        let tag = take(raw, &mut pos, 1)?[0];
        let mut wanted = false;
        for &t in targets {
            if t == idx {
                wanted = true;
                break;
            }
        }
        if !wanted {
            let skip = match tag {
                CELL_NULL => 0,
                CELL_BOOL => 1,
                CELL_DATE => 4,
                CELL_UINT64 | CELL_INT64 | CELL_FLOAT64 | CELL_TIMESTAMP => 8,
                CELL_JSONB_BLOB_REF => 14,
                CELL_DECIMAL => 16,
                CELL_WIDE_DECIMAL | CELL_ENUM | CELL_STRING | CELL_BYTES | CELL_JSONB_INLINE => {
                    rd_le!(raw, &mut pos, u32) as usize
                }
                o => return Err(DbError::Corruption(format!("unknown row cell tag {o}"))),
            };
            let _ = take(raw, &mut pos, skip)?;
            continue;
        }
        let val = match tag {
            CELL_NULL => None,
            CELL_INT64 => Some(rd_le!(raw, &mut pos, i64)),
            _ => return Ok(false),
        };
        for (slot, &t) in targets.iter().enumerate() {
            if t == idx {
                out[slot] = val;
            }
        }
    }
    Ok(true)
}
