use std::cmp::{Ordering, Reverse};

use bytes::{BufMut, Bytes, BytesMut};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::error::{DbError, DbResult};
use crate::jsonb::{CanonicalJsonVal, Jsonb};
use crate::types::{CanonicalNum, DatabaseId, Datum, FinNum, IndexId, Lsn, PathId, TableId, TenantId};

pub const NS_CLUSTER_META: u8 = 0x00; pub const NS_TENANT: u8 = 0x01;
pub const TENANT_NS_CATALOG: u8 = 0x00; pub const TENANT_NS_DATA: u8 = 0x01;
pub const DATA_TAG_ROW: u8 = 0x01; pub const DATA_TAG_INDEX: u8 = 0x02;
pub const DATA_TAG_INVERTED: u8 = 0x03; pub const DATA_TAG_BLOB: u8 = 0x04;

const MC_NULL: u8 = 0; const MC_BOOL: u8 = 1; const MC_INT64: u8 = 2; const MC_FLOAT64: u8 = 3; const MC_STRING: u8 = 4;
const MC_BYTES: u8 = 5; const MC_DECIMAL: u8 = 6; const MC_DATE: u8 = 7; const MC_TIMESTAMP: u8 = 8; const MC_JSONB: u8 = 9;
const CJ_NULL: u8 = 0; const CJ_BOOL: u8 = 1; const CJ_NUMBER: u8 = 2; const CJ_STRING: u8 = 3;
const CN_NEG_INF: u8 = 0x00; const CN_NEG_HUGE: u8 = 0x10; const CN_NEG_DEC: u8 = 0x20; const CN_NEG_TINY: u8 = 0x30;
const CN_ZERO: u8 = 0x40; const CN_POS_TINY: u8 = 0x50; const CN_POS_DEC: u8 = 0x60; const CN_POS_HUGE: u8 = 0x70;
const CN_POS_INF: u8 = 0x80; const CN_NAN: u8 = 0x90;

#[inline] fn data_pfx(tid: TenantId, tbl: TableId, tag: Option<u8>, cap: usize) -> BytesMut {
    let mut b = BytesMut::with_capacity(15 + cap);
    b.put_u8(NS_TENANT); b.put_u64(tid); b.put_u8(TENANT_NS_DATA); b.put_u32(tbl);
    if let Some(t) = tag { b.put_u8(t); } b
}
fn cat_key(tid: TenantId, head: &[u8], ids: &[u32], tail: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(10 + head.len() + ids.len() * 4 + tail.len());
    b.put_u8(NS_TENANT); b.put_u64(tid); b.put_u8(TENANT_NS_CATALOG); b.put_slice(head);
    for &id in ids { b.put_u32(id); } b.put_slice(tail); b.freeze()
}

pub fn encode_tenant_slug_key(slug: &str) -> Bytes { let mut b = BytesMut::with_capacity(16 + slug.len()); b.put_u8(NS_CLUSTER_META); b.put_slice(b"tenant/by_slug/"); b.put_slice(slug.as_bytes()); b.freeze() }
pub fn encode_tenant_slug_prefix() -> Bytes { encode_tenant_slug_key("") }
pub fn encode_tenant_next_id_key() -> Bytes { Bytes::from_static(b"\x00tenant/next_id") }
pub fn tenant_key_prefix(tid: TenantId) -> Bytes { let mut b = BytesMut::with_capacity(9); b.put_u8(NS_TENANT); b.put_u64(tid); b.freeze() }
pub fn tenant_key_end(tid: TenantId) -> Bytes { tid.checked_add(1).map_or_else(|| Bytes::from_static(&[NS_TENANT + 1]), tenant_key_prefix) }
#[inline] pub fn tenant_key_bounds_stack(tid: TenantId) -> ([u8; 9], [u8; 9], usize) {
    let mut p = [0u8; 9]; p[0] = NS_TENANT; p[1..9].copy_from_slice(&tid.to_be_bytes());
    match tid.checked_add(1) {
        Some(n) => { let mut e = [0u8; 9]; e[0] = NS_TENANT; e[1..9].copy_from_slice(&n.to_be_bytes()); (p, e, 9) }
        None => (p, [NS_TENANT + 1, 0, 0, 0, 0, 0, 0, 0, 0], 1),
    }
}
#[inline] pub fn extract_tenant_id(k: &[u8]) -> Option<TenantId> { (k.len() >= 9 && k[0] == NS_TENANT).then(|| u64::from_be_bytes(k[1..9].try_into().unwrap())) }
pub fn prefix_end(prefix: &[u8]) -> Option<Bytes> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() { if last < 0xFF { end.push(last + 1); return Some(Bytes::from(end)); } } None
}

pub fn encode_tenant_catalog_key(tid: TenantId, s: &[u8]) -> Bytes { cat_key(tid, s, &[], &[]) }
pub fn encode_db_key(tid: TenantId, db: &str) -> Bytes { cat_key(tid, b"db/", &[], db.as_bytes()) }
pub fn encode_db_prefix(tid: TenantId) -> Bytes { cat_key(tid, b"db/", &[], &[]) }
pub fn encode_table_key(tid: TenantId, db: DatabaseId, t: &str) -> Bytes { cat_key(tid, b"tbl/", &[db], t.as_bytes()) }
pub fn encode_table_db_prefix(tid: TenantId, db: DatabaseId) -> Bytes { cat_key(tid, b"tbl/", &[db], &[]) }
pub fn encode_view_key(tid: TenantId, db: DatabaseId, v: &str) -> Bytes { cat_key(tid, b"view/", &[db], v.as_bytes()) }
pub fn encode_view_db_prefix(tid: TenantId, db: DatabaseId) -> Bytes { cat_key(tid, b"view/", &[db], &[]) }
pub fn encode_trigger_key(tid: TenantId, db: DatabaseId, tbl: &str, trig: &str) -> Bytes {
    let mut b = BytesMut::with_capacity(19 + tbl.len() + trig.len());
    b.put_u8(NS_TENANT); b.put_u64(tid); b.put_u8(TENANT_NS_CATALOG); b.put_slice(b"trig/"); b.put_u32(db);
    b.put_slice(tbl.as_bytes()); b.put_u8(0); b.put_slice(trig.as_bytes()); b.freeze()
}
pub fn encode_trigger_table_prefix(tid: TenantId, db: DatabaseId, tbl: &str) -> Bytes { encode_trigger_key(tid, db, tbl, "") }
pub fn encode_trigger_db_prefix(tid: TenantId, db: DatabaseId) -> Bytes { cat_key(tid, b"trig/", &[db], &[]) }
pub fn encode_seq_key(tid: TenantId, t: TableId) -> Bytes { cat_key(tid, b"seq/", &[t], &[]) }
pub fn encode_catalog_version_key(tid: TenantId) -> Bytes { cat_key(tid, b"meta/catalog_version", &[], &[]) }
pub fn encode_next_object_id_key(tid: TenantId) -> Bytes { cat_key(tid, b"meta/next_object_id", &[], &[]) }
pub fn encode_jpath_key(tid: TenantId, t: TableId, i: IndexId, p: &str) -> Bytes { cat_key(tid, b"jpath/", &[t, i], p.as_bytes()) }
pub fn encode_jpath_prefix(tid: TenantId, t: TableId, i: IndexId) -> Bytes { cat_key(tid, b"jpath/", &[t, i], &[]) }
pub fn encode_idem_key(tid: TenantId, k: &str) -> Bytes { cat_key(tid, b"idem/", &[], k.as_bytes()) }
const IDEM_VAL_MAGIC: [u8; 4] = *b"IDM1";
#[inline]
pub fn is_idem_key(k: &[u8]) -> bool {
    k.len() >= 15 && k[0] == NS_TENANT && k[9] == TENANT_NS_CATALOG && k[10..15] == *b"idem/"
}
pub fn encode_idem_value(expires_at_unix_ms: u64, payload: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(12 + payload.len());
    b.put_slice(&IDEM_VAL_MAGIC);
    b.put_u64_le(expires_at_unix_ms);
    b.put_slice(payload);
    b.freeze()
}
#[inline]
pub fn decode_idem_value(raw: &Bytes) -> (Option<u64>, Bytes) {
    if raw.len() >= 12 && raw[..4] == IDEM_VAL_MAGIC {
        (Some(u64::from_le_bytes(raw[4..12].try_into().unwrap())), raw.slice(12..))
    } else {
        (None, raw.clone())
    }
}
#[inline]
pub fn is_idem_value_expired(raw: &[u8], now_unix_ms: u64) -> bool {
    raw.len() >= 12 && raw[..4] == IDEM_VAL_MAGIC && now_unix_ms >= u64::from_le_bytes(raw[4..12].try_into().unwrap())
}

pub fn encode_table_row_prefix(tid: TenantId, t: TableId) -> Bytes { data_pfx(tid, t, Some(DATA_TAG_ROW), 0).freeze() }
pub fn encode_table_all_data_prefix(tid: TenantId, t: TableId) -> Bytes { data_pfx(tid, t, None, 0).freeze() }
pub fn encode_row_key(tid: TenantId, t: TableId, pk: &[Datum]) -> Bytes { let mut b = data_pfx(tid, t, Some(DATA_TAG_ROW), 16); for v in pk { encode_datum_memcomparable(v, &mut b); } b.freeze() }
pub fn encode_pk_suffix(pk: &[Datum]) -> Bytes { let mut b = BytesMut::with_capacity(16); for v in pk { encode_datum_memcomparable(v, &mut b); } b.freeze() }
pub fn encode_row_key_from_pk_bytes(tid: TenantId, t: TableId, pk: &[u8]) -> Bytes { let mut b = data_pfx(tid, t, Some(DATA_TAG_ROW), pk.len()); b.put_slice(pk); b.freeze() }
pub fn encode_index_prefix(tid: TenantId, t: TableId, idx: IndexId) -> Bytes { let mut b = data_pfx(tid, t, Some(DATA_TAG_INDEX), 4); b.put_u32(idx); b.freeze() }
pub fn encode_index_key(tid: TenantId, t: TableId, idx: IndexId, vals: &[Datum], pk: Option<&[u8]>) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_INDEX), 32); b.put_u32(idx);
    for v in vals { encode_datum_memcomparable(v, &mut b); }
    if let Some(p) = pk { b.put_slice(p); } b.freeze()
}
pub fn encode_inverted_index_prefix(tid: TenantId, t: TableId, idx: IndexId) -> Bytes { let mut b = data_pfx(tid, t, Some(DATA_TAG_INVERTED), 4); b.put_u32(idx); b.freeze() }
pub fn encode_inverted_path_prefix(tid: TenantId, t: TableId, idx: IndexId, pid: PathId) -> Bytes { let mut b = data_pfx(tid, t, Some(DATA_TAG_INVERTED), 8); b.put_u32(idx); b.put_u32(pid); b.freeze() }
pub fn encode_inverted_val_prefix(tid: TenantId, t: TableId, idx: IndexId, pid: PathId, val: &CanonicalJsonVal) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_INVERTED), 24); b.put_u32(idx); b.put_u32(pid); encode_canonical_json_val(val, &mut b); b.freeze()
}
pub fn encode_inverted_index_key(tid: TenantId, t: TableId, idx: IndexId, pid: PathId, val: &CanonicalJsonVal, pk: &[u8]) -> Bytes {
    let mut b = data_pfx(tid, t, Some(DATA_TAG_INVERTED), 32 + pk.len()); b.put_u32(idx); b.put_u32(pid); encode_canonical_json_val(val, &mut b); b.put_slice(pk); b.freeze()
}
pub fn extract_pk_from_inverted_key(k: &[u8]) -> DbResult<&[u8]> {
    if k.len() < 24 { return Err(DbError::Corruption("inverted index key too short".into())); }
    skip_canonical_json_val(&k[23..])
}
pub fn encode_blob_key(tid: TenantId, t: TableId, pk: &[u8], col: u16) -> Bytes { let mut b = data_pfx(tid, t, Some(DATA_TAG_BLOB), pk.len() + 2); b.put_slice(pk); b.put_u16(col); b.freeze() }

pub fn encode_mvcc_key(uk: &[u8], ts: Lsn) -> Bytes { let mut b = BytesMut::with_capacity(uk.len() + 8); b.put_slice(uk); b.put_u64(!ts); b.freeze() }
pub fn decode_mvcc_key(k: &[u8]) -> DbResult<(&[u8], Lsn)> {
    if k.len() < 8 { return Err(DbError::Corruption("mvcc internal key < 8 bytes".into())); }
    let s = k.len() - 8; Ok((&k[..s], !u64::from_be_bytes(k[s..].try_into().unwrap())))
}
#[inline] pub fn cmp_internal_key(a: &[u8], b: &[u8]) -> Ordering {
    if a.len() < 8 || b.len() < 8 { return a.cmp(b); }
    let ((au, at), (bu, bt)) = (a.split_at(a.len() - 8), b.split_at(b.len() - 8)); au.cmp(bu).then_with(|| at.cmp(bt))
}
#[inline] pub fn cmp_internal_key_parts(raw: &[u8], uk: &[u8], ts: Lsn) -> Ordering {
    if raw.len() < 8 { return raw.cmp(uk); }
    let (ru, rt) = raw.split_at(raw.len() - 8); ru.cmp(uk).then_with(|| rt.cmp(&(!ts).to_be_bytes()))
}

#[derive(Debug, Clone)] pub struct InternalKey(pub Bytes);
impl InternalKey {
    #[inline] pub fn new(uk: &[u8], ts: Lsn) -> Self { Self(encode_mvcc_key(uk, ts)) }
    #[inline] pub fn from_raw(raw: Bytes) -> Self { Self(raw) }
    #[inline] pub fn as_bytes(&self) -> &[u8] { &self.0 }
    #[inline] pub fn user_key(&self) -> &[u8] { &self.0[..self.0.len().saturating_sub(8)] }
    #[inline] pub fn ts(&self) -> Lsn { if self.0.len() < 8 { 0 } else { !u64::from_be_bytes(self.0[self.0.len() - 8..].try_into().unwrap()) } }
}
impl PartialEq for InternalKey { fn eq(&self, o: &Self) -> bool { self.0 == o.0 } }
impl Eq for InternalKey {}
impl PartialOrd for InternalKey { fn partial_cmp(&self, o: &Self) -> Option<Ordering> { Some(self.cmp(o)) } }
impl Ord for InternalKey { fn cmp(&self, o: &Self) -> Ordering { cmp_internal_key(&self.0, &o.0) } }

pub fn encode_datum_memcomparable(d: &Datum, out: &mut BytesMut) {
    match d {
        Datum::Null => out.put_u8(MC_NULL),
        Datum::Bool(b) => { out.put_u8(MC_BOOL); out.put_u8(u8::from(*b)); }
        Datum::Int64(v) => { out.put_u8(MC_INT64); encode_i64_memcomparable(*v, out); }
        Datum::Float64(f) => { out.put_u8(MC_FLOAT64); encode_f64_memcomparable(*f, out); }
        Datum::String(s) => { out.put_u8(MC_STRING); encode_bytes_ascending(s.as_bytes(), out); }
        Datum::Bytes(b) => { out.put_u8(MC_BYTES); encode_bytes_ascending(b, out); }
        Datum::Decimal(d) => { out.put_u8(MC_DECIMAL); encode_decimal_memcomparable(*d, out); }
        Datum::Date(d) => { out.put_u8(MC_DATE); encode_i64_memcomparable(*d as i64, out); }
        Datum::Timestamp(us) => { out.put_u8(MC_TIMESTAMP); encode_i64_memcomparable(*us, out); }
        Datum::Jsonb(j) => { out.put_u8(MC_JSONB); encode_bytes_ascending(j.as_bytes(), out); }
    }
}
pub fn decode_datum_memcomparable(input: &[u8]) -> DbResult<(Datum, &[u8])> {
    let (&tag, r) = input.split_first().ok_or_else(|| DbError::Corruption("empty memcomparable key".into()))?;
    match tag {
        MC_NULL => Ok((Datum::Null, r)),
        MC_BOOL => { let (&b, r) = r.split_first().ok_or_else(|| DbError::Corruption("truncated bool key".into()))?; Ok((Datum::Bool(b != 0), r)) }
        MC_INT64 => { let (v, r) = decode_i64_memcomparable(r)?; Ok((Datum::Int64(v), r)) }
        MC_FLOAT64 => { let (v, r) = decode_f64_memcomparable(r)?; Ok((Datum::Float64(v), r)) }
        MC_STRING => { let (b, r) = decode_bytes_ascending(r)?; Ok((Datum::String(String::from_utf8(b).map_err(|_| DbError::Corruption("non-utf8 string in key".into()))?), r)) }
        MC_BYTES => { let (b, r) = decode_bytes_ascending(r)?; Ok((Datum::Bytes(Bytes::from(b)), r)) }
        MC_DECIMAL => { let (d, r) = decode_decimal_memcomparable(r)?; Ok((Datum::Decimal(d), r)) }
        MC_DATE => { let (v, r) = decode_i64_memcomparable(r)?; Ok((Datum::Date(v as i32), r)) }
        MC_TIMESTAMP => { let (v, r) = decode_i64_memcomparable(r)?; Ok((Datum::Timestamp(v), r)) }
        MC_JSONB => { let (b, r) = decode_bytes_ascending(r)?; Ok((Datum::Jsonb(Jsonb::from_bytes(Bytes::from(b))?), r)) }
        other => Err(DbError::Corruption(format!("unknown memcomparable tag {other}"))),
    }
}

pub fn encode_canonical_json_val(val: &CanonicalJsonVal, out: &mut BytesMut) {
    match val {
        CanonicalJsonVal::Null => out.put_u8(CJ_NULL),
        CanonicalJsonVal::Bool(b) => { out.put_u8(CJ_BOOL); out.put_u8(u8::from(*b)); }
        CanonicalJsonVal::Number(n) => {
            out.put_u8(CJ_NUMBER);
            match *n {
                CanonicalNum::NegInf => out.put_u8(CN_NEG_INF), CanonicalNum::NegHuge(Reverse(b)) => { out.put_u8(CN_NEG_HUGE); out.put_u64(!b); }
                CanonicalNum::NegFin(f) => { out.put_u8(CN_NEG_DEC); encode_fin_memcomparable(f, out); }
                CanonicalNum::NegTiny(Reverse(b)) => { out.put_u8(CN_NEG_TINY); out.put_u64(!b); }
                CanonicalNum::Zero => out.put_u8(CN_ZERO), CanonicalNum::PosTiny(b) => { out.put_u8(CN_POS_TINY); out.put_u64(b); }
                CanonicalNum::PosFin(f) => { out.put_u8(CN_POS_DEC); encode_fin_memcomparable(f, out); }
                CanonicalNum::PosHuge(b) => { out.put_u8(CN_POS_HUGE); out.put_u64(b); }
                CanonicalNum::PosInf => out.put_u8(CN_POS_INF), CanonicalNum::Nan => out.put_u8(CN_NAN),
            }
        }
        CanonicalJsonVal::String(s) => { out.put_u8(CJ_STRING); encode_bytes_ascending(s.as_bytes(), out); }
    }
}
pub fn skip_canonical_json_val(input: &[u8]) -> DbResult<&[u8]> {
    let (&tag, r) = input.split_first().ok_or_else(|| DbError::Corruption("empty canonical json value".into()))?;
    match tag {
        CJ_NULL => Ok(r),
        CJ_BOOL => r.get(1..).ok_or_else(|| DbError::Corruption("truncated canonical bool".into())),
        CJ_NUMBER => match *r.first().ok_or_else(|| DbError::Corruption("truncated canonical number".into()))? {
            CN_NEG_INF | CN_ZERO | CN_POS_INF | CN_NAN => Ok(&r[1..]),
            CN_NEG_HUGE | CN_NEG_TINY | CN_POS_TINY | CN_POS_HUGE => r.get(9..).ok_or_else(|| DbError::Corruption("truncated canonical number".into())),
            CN_NEG_DEC | CN_POS_DEC => skip_decimal_memcomparable(&r[1..]),
            s => Err(DbError::Corruption(format!("unknown canonical num subtag {s}"))),
        },
        CJ_STRING => skip_bytes_ascending(r),
        t => Err(DbError::Corruption(format!("unknown canonical json tag {t}"))),
    }
}

#[inline] pub fn encode_i64_memcomparable(v: i64, out: &mut BytesMut) { out.put_u64((v as u64) ^ (1u64 << 63)); }
#[inline] pub fn decode_i64_memcomparable(i: &[u8]) -> DbResult<(i64, &[u8])> {
    let b: [u8; 8] = i.get(..8).ok_or_else(|| DbError::Corruption("truncated i64 key".into()))?.try_into().unwrap();
    Ok(((u64::from_be_bytes(b) ^ (1u64 << 63)) as i64, &i[8..]))
}
#[inline] pub fn encode_f64_memcomparable(v: f64, out: &mut BytesMut) {
    let b = (if v.is_nan() { f64::NAN } else if v == 0.0 { 0.0 } else { v }).to_bits();
    out.put_u64(if (b >> 63) != 0 { !b } else { b ^ (1u64 << 63) });
}
#[inline] pub fn decode_f64_memcomparable(i: &[u8]) -> DbResult<(f64, &[u8])> {
    let e = u64::from_be_bytes(i.get(..8).ok_or_else(|| DbError::Corruption("truncated f64 key".into()))?.try_into().unwrap());
    Ok((f64::from_bits(if (e >> 63) != 0 { e ^ (1u64 << 63) } else { !e }), &i[8..]))
}

pub fn encode_bytes_ascending(data: &[u8], out: &mut BytesMut) {
    let mut chunks = data.chunks_exact(8);
    for c in &mut chunks { out.put_slice(c); out.put_u8(0xFF); }
    let (rem, pad) = (chunks.remainder(), 8 - chunks.remainder().len());
    out.put_slice(rem); out.put_bytes(0, pad); out.put_u8(0xFF - pad as u8);
}
#[inline] fn walk_bytes_ascending<'a>(mut i: &'a [u8], mut out: Option<&mut Vec<u8>>) -> DbResult<&'a [u8]> {
    loop {
        if i.len() < 9 { return Err(DbError::Corruption("truncated ascending bytes group".into())); }
        let (grp, m) = (&i[..8], i[8]); i = &i[9..];
        if m == 0xFF { if let Some(ref mut v) = out { v.extend_from_slice(grp); } } else {
            let pad = (0xFF - m) as usize;
            if pad == 0 || pad > 8 { return Err(DbError::Corruption(format!("invalid bytes marker {m}"))); }
            if let Some(ref mut v) = out { v.extend_from_slice(&grp[..8 - pad]); }
            return Ok(i);
        }
    }
}
#[inline] pub fn skip_bytes_ascending(input: &[u8]) -> DbResult<&[u8]> { walk_bytes_ascending(input, None) }
pub fn decode_bytes_ascending(input: &[u8]) -> DbResult<(Vec<u8>, &[u8])> { let mut v = Vec::new(); let r = walk_bytes_ascending(input, Some(&mut v))?; Ok((v, r)) }

fn encode_fin_memcomparable(fin: FinNum, out: &mut BytesMut) {
    match fin {
        FinNum::Dec(d) => encode_decimal_memcomparable(d, out),
        FinNum::Dyadic(bits) => {
            let neg = (bits >> 63) != 0;
            let exp_bits = ((bits >> 52) & 0x7ff) as i32;
            let frac = bits & ((1u64 << 52) - 1);
            let (mut m, mut e) = if exp_bits > 0 { ((1u64 << 52) | frac, exp_bits - 1023 - 52) } else { (frac, 1 - 1023 - 52) };
            let tz = m.trailing_zeros(); m >>= tz; e += tz as i32;
            // Exact decimal digits of m * 2^e (m < 2^53, |f| in [1e-29, 2^96)) via base-1e9 limbs.
            let mut limbs: Vec<u32> = vec![(m % 1_000_000_000) as u32];
            if m >= 1_000_000_000 { limbs.push((m / 1_000_000_000) as u32); }
            let mul_small = |ls: &mut Vec<u32>, k: u64| {
                let mut carry = 0u64;
                for l in ls.iter_mut() { let v = (*l as u64) * k + carry; *l = (v % 1_000_000_000) as u32; carry = v / 1_000_000_000; }
                while carry > 0 { ls.push((carry % 1_000_000_000) as u32); carry /= 1_000_000_000; }
            };
            if e > 0 {
                let mut rem = e as u32;
                while rem > 0 { let step = rem.min(20); mul_small(&mut limbs, 1u64 << step); rem -= step; }
            } else if e < 0 {
                let mut rem = (-e) as u32;
                while rem > 0 { let step = rem.min(12); mul_small(&mut limbs, 5u64.pow(step)); rem -= step; }
            }
            let mut dig = Vec::with_capacity(limbs.len() * 9);
            let top = *limbs.last().unwrap();
            dig.extend_from_slice(top.to_string().as_bytes());
            for &l in limbs[..limbs.len() - 1].iter().rev() { dig.extend_from_slice(format!("{l:09}").as_bytes()); }
            let exp = (dig.len() as i32 + e.min(0)) as i16;
            while dig.last() == Some(&b'0') { dig.pop(); }
            let mut buf = Vec::with_capacity(4 + dig.len());
            buf.push(0xC0);
            buf.extend_from_slice(&((exp + 1000) as u16).to_be_bytes());
            buf.extend_from_slice(&dig);
            buf.push(0);
            if neg { for b in &mut buf { *b = !*b; } }
            out.put_slice(&buf);
        }
    }
}

pub fn encode_decimal_memcomparable(dec: Decimal, out: &mut BytesMut) {
    let d = dec.normalize();
    if d.is_zero() { out.put_u8(0x80); return; }
    let (neg, mut m, mut dig, mut st) = (d.is_sign_negative(), d.mantissa().unsigned_abs(), [0u8; 32], 32usize);
    while m > 0 { st -= 1; dig[st] = b'0' + (m % 10) as u8; m /= 10; }
    let exp = ((32 - st) as i32 - d.scale() as i32) as i16;
    let mut end = 32usize; while end > st && dig[end - 1] == b'0' { end -= 1; }
    let (mut tmp, eb, dlen) = ([0u8; 40], ((exp + 1000) as u16).to_be_bytes(), end - st);
    tmp[0] = 0xC0; tmp[1] = eb[0]; tmp[2] = eb[1]; tmp[3..3 + dlen].copy_from_slice(&dig[st..end]);
    let tot = 4 + dlen;
    if neg { for b in &mut tmp[..tot] { *b = !*b; } }
    out.put_slice(&tmp[..tot]);
}
#[inline] fn skip_decimal_memcomparable(i: &[u8]) -> DbResult<&[u8]> {
    match *i.first().ok_or_else(|| DbError::Corruption("empty decimal key".into()))? {
        0x80 => Ok(&i[1..]),
        tag @ (0xC0 | 0x3F) => {
            if i.len() < 4 { return Err(DbError::Corruption("truncated decimal key".into())); }
            let tpos = i[3..].iter().position(|&b| b == if tag == 0x3F { 0xFF } else { 0 }).ok_or_else(|| DbError::Corruption("unterminated decimal key".into()))?;
            Ok(&i[4 + tpos..])
        }
        t => Err(DbError::Corruption(format!("invalid decimal sign tag {t}"))),
    }
}
pub fn decode_decimal_memcomparable(i: &[u8]) -> DbResult<(Decimal, &[u8])> {
    match *i.first().ok_or_else(|| DbError::Corruption("empty decimal key".into()))? {
        0x80 => Ok((Decimal::ZERO, &i[1..])),
        tag @ (0xC0 | 0x3F) => {
            let neg = tag == 0x3F;
            if i.len() < 4 { return Err(DbError::Corruption("truncated decimal key".into())); }
            let tpos = i[3..].iter().position(|&b| b == if neg { 0xFF } else { 0 }).ok_or_else(|| DbError::Corruption("unterminated decimal key".into()))?;
            if tpos == 0 || tpos > 29 { return Err(DbError::Corruption("invalid decimal digit count".into())); }
            let eb = if neg { [!i[1], !i[2]] } else { [i[1], i[2]] };
            let exp = (u16::from_be_bytes(eb) as i32) - 1000;
            if !(-28..=29).contains(&exp) { return Err(DbError::Corruption("decimal exponent out of bounds".into())); }
            let mut m = 0i128;
            for &rb in &i[3..3 + tpos] {
                let b = if neg { !rb } else { rb };
                if !b.is_ascii_digit() { return Err(DbError::Corruption("non-digit in decimal key".into())); }
                m = m.checked_mul(10).and_then(|v| v.checked_add((b - b'0') as i128)).ok_or_else(|| DbError::Corruption("decimal mantissa overflow".into()))?;
            }
            let (mut scale, dlen) = (0u32, tpos as i32);
            if exp < dlen {
                let s = dlen - exp; if s > 28 { return Err(DbError::Corruption("decimal scale out of bounds".into())); } scale = s as u32;
            } else {
                for _ in 0..(exp - dlen) { m = m.checked_mul(10).ok_or_else(|| DbError::Corruption("decimal scale overflow".into()))?; }
            }
            if neg { m = -m; }
            Ok((Decimal::try_from_i128_with_scale(m, scale).map_err(|e| DbError::Corruption(format!("invalid decoded decimal: {e}")))?, &i[4 + tpos..]))
        }
        t => Err(DbError::Corruption(format!("invalid decimal sign tag {t}"))),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)] pub struct BlobRef { pub col_id: u16, pub byte_len: u32, pub fingerprint: u64 }
#[derive(Debug, Clone)] pub enum StoredCell { Inline(Datum), BlobRef(BlobRef) }
const CELL_NULL: u8 = 0; const CELL_BOOL: u8 = 1; const CELL_INT64: u8 = 2; const CELL_FLOAT64: u8 = 3;
const CELL_DECIMAL: u8 = 4; const CELL_STRING: u8 = 5; const CELL_BYTES: u8 = 6; const CELL_DATE: u8 = 7;
const CELL_TIMESTAMP: u8 = 8; const CELL_JSONB_INLINE: u8 = 9; const CELL_JSONB_BLOB_REF: u8 = 10;

pub fn encode_row_cells(cells: &[StoredCell]) -> Bytes {
    let mut o = BytesMut::with_capacity(64); o.put_u16_le(cells.len() as u16);
    for c in cells {
        match c {
            StoredCell::Inline(d) => match d {
                Datum::Null => o.put_u8(CELL_NULL), Datum::Bool(b) => { o.put_u8(CELL_BOOL); o.put_u8(u8::from(*b)); }
                Datum::Int64(i) => { o.put_u8(CELL_INT64); o.put_i64_le(*i); } Datum::Float64(f) => { o.put_u8(CELL_FLOAT64); o.put_f64_le(*f); }
                Datum::Decimal(d) => { o.put_u8(CELL_DECIMAL); o.put_slice(&d.serialize()); }
                Datum::String(s) => { o.put_u8(CELL_STRING); o.put_u32_le(s.len() as u32); o.put_slice(s.as_bytes()); }
                Datum::Bytes(b) => { o.put_u8(CELL_BYTES); o.put_u32_le(b.len() as u32); o.put_slice(b); }
                Datum::Date(d) => { o.put_u8(CELL_DATE); o.put_i32_le(*d); } Datum::Timestamp(t) => { o.put_u8(CELL_TIMESTAMP); o.put_i64_le(*t); }
                Datum::Jsonb(j) => { o.put_u8(CELL_JSONB_INLINE); o.put_u32_le(j.len() as u32); o.put_slice(j.as_bytes()); }
            },
            StoredCell::BlobRef(r) => { o.put_u8(CELL_JSONB_BLOB_REF); o.put_u16_le(r.col_id); o.put_u32_le(r.byte_len); o.put_u64_le(r.fingerprint); }
        }
    }
    o.freeze()
}
#[inline] fn take<'a>(raw: &'a [u8], pos: &mut usize, n: usize) -> DbResult<&'a [u8]> {
    let end = pos.checked_add(n).ok_or_else(|| DbError::Corruption("row payload overflow".into()))?;
    let s = raw.get(*pos..end).ok_or_else(|| DbError::Corruption("truncated row cell".into()))?;
    *pos = end; Ok(s)
}
pub fn decode_row_cells_bytes(buf: &Bytes) -> DbResult<Vec<StoredCell>> { decode_row_inner(buf, Some(buf), None) }
pub fn decode_row_cells(raw: &[u8]) -> DbResult<Vec<StoredCell>> { decode_row_inner(raw, None, None) }
pub fn decode_row_projected(buf: &Bytes, needed: &[bool]) -> DbResult<Vec<StoredCell>> { decode_row_inner(buf, Some(buf), Some(needed)) }

fn decode_row_inner(raw: &[u8], owner: Option<&Bytes>, needed: Option<&[bool]>) -> DbResult<Vec<StoredCell>> {
    let mut pos = 0usize;
    let count = u16::from_le_bytes(take(raw, &mut pos, 2)?.try_into().unwrap()) as usize;
    let mut cells = Vec::with_capacity(count.min(raw.len()));
    let slice_b = |s: usize, l: usize| owner.map_or_else(|| Bytes::copy_from_slice(&raw[s..s + l]), |b| b.slice(s..s + l));
    let rd_len = |p: &mut usize| -> DbResult<usize> { Ok(u32::from_le_bytes(take(raw, p, 4)?.try_into().unwrap()) as usize) };
    for idx in 0..count {
        let tag = take(raw, &mut pos, 1)?[0];
        if !needed.is_none_or(|m| m.get(idx).copied().unwrap_or(false)) {
            let skip = match tag {
                CELL_NULL => 0, CELL_BOOL => 1, CELL_DATE => 4, CELL_INT64 | CELL_FLOAT64 | CELL_TIMESTAMP => 8,
                CELL_JSONB_BLOB_REF => 14, CELL_DECIMAL => 16, CELL_STRING | CELL_BYTES | CELL_JSONB_INLINE => rd_len(&mut pos)?,
                o => return Err(DbError::Corruption(format!("unknown row cell tag {o}"))),
            };
            let _ = take(raw, &mut pos, skip)?; cells.push(StoredCell::Inline(Datum::Null)); continue;
        }
        cells.push(match tag {
            CELL_NULL => StoredCell::Inline(Datum::Null),
            CELL_BOOL => StoredCell::Inline(Datum::Bool(take(raw, &mut pos, 1)?[0] != 0)),
            CELL_INT64 => StoredCell::Inline(Datum::Int64(i64::from_le_bytes(take(raw, &mut pos, 8)?.try_into().unwrap()))),
            CELL_FLOAT64 => StoredCell::Inline(Datum::Float64(f64::from_le_bytes(take(raw, &mut pos, 8)?.try_into().unwrap()))),
            CELL_DECIMAL => StoredCell::Inline(Datum::Decimal(Decimal::deserialize(take(raw, &mut pos, 16)?.try_into().unwrap()))),
            CELL_STRING => { let l = rd_len(&mut pos)?; StoredCell::Inline(Datum::String(std::str::from_utf8(take(raw, &mut pos, l)?).map_err(|_| DbError::Corruption("invalid utf8 in row".into()))?.to_owned())) }
            CELL_BYTES => { let l = rd_len(&mut pos)?; let st = pos; let _ = take(raw, &mut pos, l)?; StoredCell::Inline(Datum::Bytes(slice_b(st, l))) }
            CELL_DATE => StoredCell::Inline(Datum::Date(i32::from_le_bytes(take(raw, &mut pos, 4)?.try_into().unwrap()))),
            CELL_TIMESTAMP => StoredCell::Inline(Datum::Timestamp(i64::from_le_bytes(take(raw, &mut pos, 8)?.try_into().unwrap()))),
            CELL_JSONB_INLINE => { let l = rd_len(&mut pos)?; let st = pos; let _ = take(raw, &mut pos, l)?; StoredCell::Inline(Datum::Jsonb(if owner.is_some() { Jsonb::from_trusted_bytes(slice_b(st, l)) } else { Jsonb::from_bytes(slice_b(st, l))? })) }
            CELL_JSONB_BLOB_REF => { let b = take(raw, &mut pos, 14)?; StoredCell::BlobRef(BlobRef { col_id: u16::from_le_bytes(b[0..2].try_into().unwrap()), byte_len: u32::from_le_bytes(b[2..6].try_into().unwrap()), fingerprint: u64::from_le_bytes(b[6..14].try_into().unwrap()) }) }
            o => return Err(DbError::Corruption(format!("unknown row cell tag {o}"))),
        });
    }
    Ok(cells)
}
