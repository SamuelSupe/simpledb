use crate::error::{DbError, DbResult};
use crate::jsonb::{
    CanonicalJsonVal, Jsonb, JsonbRef, MAX_JSONB_DEPTH, TAG_ARRAY, TAG_FALSE, TAG_FLOAT64, TAG_INT32, TAG_INT64, TAG_OBJECT, TAG_STRING, TAG_TRUE, TAG_UINT64,
};
use crate::types::{CanonicalNum, DatabaseId, Datum, FinNum, IndexId, Lsn, PathId, TableId, TenantId, decode_f64_dyadic};
use bytes::{BufMut, Bytes, BytesMut};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::cmp::{Ordering, Reverse};
const_u8! { pub NS_CLUSTER_META = 0x00, NS_TENANT = 0x01, TENANT_NS_CATALOG = 0x00, TENANT_NS_DATA = 0x01, DATA_TAG_ROW = 0x01, DATA_TAG_INDEX = 0x02, DATA_TAG_INVERTED = 0x03, DATA_TAG_BLOB = 0x04, DATA_TAG_MVCC_LOCK = 0x05, DATA_TAG_MVCC_WRITE = 0x06, DATA_TAG_MVCC_DATA = 0x07, MVCC_SUBTAG_ROW = 0x01, MVCC_SUBTAG_INDEX = 0x02 }
const_u8! { MC_NULL = 0, MC_BOOL = 1, MC_INT64 = 2, MC_FLOAT64 = 3, MC_STRING = 4, MC_BYTES = 5, MC_DECIMAL = 6, MC_DATE = 7, MC_TIMESTAMP = 8, MC_JSONB = 9, MC_UINT64 = 10, MC_ENUM = 11, MC_JSONB_ORD = 12, MC_TIME = 13, MC_ENUM_ORD = 14 }
const_u8! { CJ_NULL = 0, CJ_BOOL = 1, CJ_NUMBER = 2, CJ_STRING = 3, CJ_CONTAINER = 4 }
const_u8! { CN_NEG_INF = 0x00, CN_NEG_HUGE = 0x10, CN_NEG_DEC = 0x20, CN_NEG_TINY = 0x30, CN_ZERO = 0x40, CN_POS_TINY = 0x50, CN_POS_DEC = 0x60, CN_POS_HUGE = 0x70, CN_POS_INF = 0x80, CN_NAN = 0x90 }
const_u8! { CELL_NULL = 0, CELL_BOOL = 1, CELL_INT64 = 2, CELL_FLOAT64 = 3, CELL_DECIMAL = 4, CELL_STRING = 5, CELL_BYTES = 6, CELL_DATE = 7, CELL_TIMESTAMP = 8, CELL_JSONB_INLINE = 9, CELL_JSONB_BLOB_REF = 10, CELL_UINT64 = 11, CELL_ENUM = 12, CELL_WIDE_DECIMAL = 13, CELL_TIME = 14 }
const IDEM_VAL_MAGIC: [u8; 4] = *b"IDM1";
pub const TX_RECEIPT_KEY_PREFIX: &str = "__txr:";
pub const TX_RECEIPT_TTL_MS: u64 = 300_000;
pub fn tx_receipt_idem_key(tx_id: &str) -> String { format!("{TX_RECEIPT_KEY_PREFIX}{tx_id}") }
fn take_arr<'a, const N: usize>(r: &'a [u8], msg: &str) -> DbResult<([u8; N], &'a [u8])> {
    Ok((r.get(..N).ok_or_else(|| cor(msg))?.try_into().unwrap(), &r[N..]))
}
fn take<'a>(raw: &'a [u8], pos: &mut usize, n: usize) -> DbResult<&'a [u8]> {
    let end = pos.checked_add(n).ok_or_else(|| cor("row payload overflow"))?; let s = raw.get(*pos..end).ok_or_else(|| cor("truncated row cell"))?;
    *pos = end; Ok(s)
}
macro_rules! rd_le { ($raw:expr, $pos:expr, $ty:ty) => { <$ty>::from_le_bytes(take($raw, $pos, std::mem::size_of::<$ty>())?.try_into().unwrap()) }; }
fn take_lp<'a>(raw: &'a [u8], pos: &mut usize) -> DbResult<(usize, &'a [u8])> {
    let l = rd_le!(raw, pos, u32) as usize; let st = *pos; Ok((st, take(raw, pos, l)?))
}
fn take_s<'a>(raw: &'a [u8], pos: &mut usize) -> DbResult<&'a str> {
    std::str::from_utf8(take_lp(raw, pos)?.1).map_err(|_| cor("invalid utf8 in row"))
}
def_fns! {
    fn cor(m: &str) -> DbError { DbError::Corruption(m.into()) }
    fn put_tag(o: &mut BytesMut, t: u8) -> &mut BytesMut { o.put_u8(t); o }
    fn dec_utf8(b: Vec<u8>, msg: &str) -> DbResult<String> { String::from_utf8(b).map_err(|_| cor(msg)) }
    fn tenant_pfx(tid: TenantId, ns: u8, cap: usize) -> BytesMut { let mut b = BytesMut::with_capacity(10 + cap); put_tag(&mut b, NS_TENANT).put_u64(tid); b.put_u8(ns); b }
    fn data_pfx(tid: TenantId, tbl: TableId, tag: Option<u8>, cap: usize) -> BytesMut { let mut b = tenant_pfx(tid, TENANT_NS_DATA, 5 + cap); b.put_u32(tbl); if let Some(t) = tag { b.put_u8(t); } b }
    fn finish_key(mut b: BytesMut, ids: &[u32], tail: &[u8]) -> Bytes { ids.iter().for_each(|&id| b.put_u32(id)); b.put_slice(tail); b.freeze() }
    fn cat_key(tid: TenantId, head: &[u8], ids: &[u32], tail: &[u8]) -> Bytes { let mut b = tenant_pfx(tid, TENANT_NS_CATALOG, head.len() + ids.len() * 4 + tail.len()); b.put_slice(head); finish_key(b, ids, tail) }
    fn data_key(tid: TenantId, tbl: TableId, tag: Option<u8>, ids: &[u32], tail: &[u8]) -> Bytes { finish_key(data_pfx(tid, tbl, tag, ids.len() * 4 + tail.len()), ids, tail) }
    fn mvcc_ts_key(tid: TenantId, tbl: TableId, tag: u8, lk: &[u8], ts: Option<u64>) -> Bytes { let mut b = data_pfx(tid, tbl, Some(tag), lk.len() + 12); encode_bytes_ascending(lk, &mut b); if let Some(t) = ts { b.put_u64(!t); } b.freeze() }
    fn is_data_tag(k: &[u8], tag: u8, min_len: usize) -> bool { k.len() >= min_len && k[0] == NS_TENANT && k[9] == TENANT_NS_DATA && k[14] == tag }
    fn data_key_hdr(k: &[u8]) -> (TenantId, TableId) { (u64::from_be_bytes(k[1..9].try_into().unwrap()), u32::from_be_bytes(k[10..14].try_into().unwrap())) }
    fn idem_exp(raw: &[u8]) -> Option<u64> { (raw.len() >= 12 && raw[..4] == IDEM_VAL_MAGIC).then(|| u64::from_le_bytes(raw[4..12].try_into().unwrap())) }
    fn decode_mvcc_ts_into(k: &[u8], tag: u8, lbl: &str, out: &mut Vec<u8>) -> DbResult<u64> { ensure!(is_data_tag(k, tag, 25) => DbError::Corruption(format!("invalid mvcc {lbl} key"))); out.clear(); let rest = walk_bytes_ascending(&k[15..], Some(out))?; ensure!(rest.len() == 8 => DbError::Corruption(format!("mvcc {lbl} missing ts"))); Ok(!u64::from_be_bytes(rest.try_into().unwrap())) }
    fn decode_mvcc_ts_key(k: &[u8], tag: u8, lbl: &str) -> DbResult<(TenantId, TableId, Vec<u8>, u64)> { let mut lk = Vec::with_capacity(k.len().saturating_sub(24)); let ts = decode_mvcc_ts_into(k, tag, lbl, &mut lk)?; let (tid, tbl) = data_key_hdr(k); Ok((tid, tbl, lk, ts)) }
    #[inline] pub fn tenant_key_bounds_stack(tid: TenantId) -> ([u8; 9], [u8; 9], usize) { let mk = |t: u64| { let mut a = [NS_TENANT; 9]; a[1..9].copy_from_slice(&t.to_be_bytes()); a }; let p = mk(tid); tid.checked_add(1).map_or((p, [NS_TENANT + 1, 0, 0, 0, 0, 0, 0, 0, 0], 1), |n| (p, mk(n), 9)) }
    pub fn prefix_end(prefix: &[u8]) -> Option<Bytes> { let mut e = prefix.to_vec(); while let Some(l) = e.pop() { if l < 0xFF { e.push(l + 1); return Some(Bytes::from(e)); } } None }
    /// Zero-allocation variant of `prefix_end` writing the strict exclusive upper bound into `out`.
    pub fn prefix_end_into(prefix: &[u8], out: &mut Vec<u8>) -> bool {
        out.clear();
        out.extend_from_slice(prefix);
        while let Some(l) = out.pop() {
            if l < 0xFF { out.push(l + 1); return true; }
        }
        false
    }
    pub fn encode_tenant_slug_key(slug: &str) -> Bytes { let mut b = BytesMut::with_capacity(16 + slug.len()); put_tag(&mut b, NS_CLUSTER_META).put_slice(b"tenant/by_slug/"); b.put_slice(slug.as_bytes()); b.freeze() }
    pub fn encode_tenant_slug_prefix() -> Bytes { encode_tenant_slug_key("") }
    pub fn encode_tenant_next_id_key() -> Bytes { Bytes::from_static(b"\x00tenant/next_id") }
    pub fn tenant_key_prefix(tid: TenantId) -> Bytes { let mut b = BytesMut::with_capacity(9); put_tag(&mut b, NS_TENANT).put_u64(tid); b.freeze() }
    pub fn tenant_key_end(tid: TenantId) -> Bytes { tid.checked_add(1).map_or_else(|| Bytes::from_static(&[NS_TENANT + 1]), tenant_key_prefix) }
    #[inline] pub fn extract_tenant_id(k: &[u8]) -> Option<TenantId> { (k.len() >= 9 && k[0] == NS_TENANT).then(|| u64::from_be_bytes(k[1..9].try_into().unwrap())) }
    /// Extracts `(tenant_id, table_id, optional_mvcc_write_commit_ts)` from any tenant data key.
    #[inline] pub fn extract_data_table_and_write_ts(k: &[u8]) -> Option<(TenantId, TableId, Option<u64>)> {
        if k.len() >= 15 && k[0] == NS_TENANT && k[9] == TENANT_NS_DATA {
            let (tid, tbl) = data_key_hdr(k);
            let wts = (k[14] == DATA_TAG_MVCC_WRITE && k.len() >= 25)
                .then(|| !u64::from_be_bytes(k[k.len() - 8..].try_into().unwrap()));
            Some((tid, tbl, wts))
        } else {
            None
        }
    }
    pub fn encode_trigger_key(tid: TenantId, db: DatabaseId, tbl: &str, trig: &str) -> Bytes { let mut b = tenant_pfx(tid, TENANT_NS_CATALOG, 25 + tbl.len() + trig.len()); b.put_slice(b"trig/"); b.put_u32(db); encode_bytes_ascending(tbl.as_bytes(), &mut b); b.put_slice(trig.as_bytes()); b.freeze() }
    pub fn encode_trigger_table_prefix(tid: TenantId, db: DatabaseId, tbl: &str) -> Bytes { encode_trigger_key(tid, db, tbl, "") }
    #[inline] pub fn is_idem_key(k: &[u8]) -> bool { k.len() >= 15 && k[0] == NS_TENANT && k[9] == TENANT_NS_CATALOG && k[10..15] == *b"idem/" }
    pub fn encode_idem_value(exp_ms: u64, payload: &[u8]) -> Bytes { let mut b = BytesMut::with_capacity(12 + payload.len()); b.put_slice(&IDEM_VAL_MAGIC); b.put_u64_le(exp_ms); b.put_slice(payload); b.freeze() }
    #[inline] pub fn decode_idem_value(raw: &Bytes) -> (Option<u64>, Bytes) { idem_exp(raw).map_or_else(|| (None, raw.clone()), |e| ((e != 0).then_some(e), raw.slice(12..))) }
    #[inline] pub fn is_idem_value_expired(raw: &[u8], now_ms: u64) -> bool { idem_exp(raw).is_some_and(|e| e > 0 && now_ms >= e) }
    pub fn encode_row_key(tid: TenantId, t: TableId, pk: &[Datum]) -> Bytes { datums_key(Some((tid, t, DATA_TAG_ROW, None)), pk, None) }
    pub fn encode_pk_suffix(pk: &[Datum]) -> Bytes { datums_key(None, pk, None) }
    pub fn encode_index_key(tid: TenantId, t: TableId, idx: IndexId, vals: &[Datum], pk: Option<&[u8]>) -> Bytes { datums_key(Some((tid, t, DATA_TAG_INDEX, Some(idx))), vals, pk) }
    pub fn encode_index_key_ordered(tid: TenantId, t: TableId, idx: IndexId, vals: &[Datum], desc: &[bool], pk: Option<&[u8]>) -> Bytes {
        let mut b = data_pfx(tid, t, Some(DATA_TAG_INDEX), 32); b.put_u32(idx);
        for (i, v) in vals.iter().enumerate() {
            if desc.get(i).copied().unwrap_or(false) { encode_datum_memcomparable_desc(v, &mut b); } else { encode_datum_memcomparable(v, &mut b); }
        }
        if let Some(p) = pk { b.put_slice(p); }
        b.freeze()
    }
    pub fn encode_inverted_index_key(tid: TenantId, t: TableId, idx: IndexId, pid: PathId, val: &CanonicalJsonVal, pk: &[u8]) -> Bytes { let mut b = data_pfx(tid, t, Some(DATA_TAG_INVERTED), 32 + pk.len()); b.put_u32(idx); b.put_u32(pid); encode_canonical_json_val(val, &mut b); b.put_slice(pk); b.freeze() }
    pub fn encode_inverted_val_prefix(tid: TenantId, t: TableId, idx: IndexId, pid: PathId, val: &CanonicalJsonVal) -> Bytes { encode_inverted_index_key(tid, t, idx, pid, val, &[]) }
    pub fn extract_pk_from_inverted_key(k: &[u8]) -> DbResult<&[u8]> { if k.len() >= 24 { skip_canonical_json_val(&k[23..]) } else { Err(cor("inverted index key too short")) } }
    /// Extract the trailing encoded PK bytes from a local JSON inverted index key
    /// (`[14B header | DATA_TAG_INVERTED | idx_id(4B) | path_id(4B) | canonical_json_val | pk_bytes]`).
    pub fn extract_pk_from_inverted_index_key(k: &[u8]) -> DbResult<&[u8]> {
        if k.len() >= 24 && k[14] == DATA_TAG_INVERTED {
            skip_canonical_json_val(&k[23..])
        } else {
            Err(cor("inverted index key too short or wrong tag"))
        }
    }
    /// True iff `[s, e)` is an exact value-equality prefix scan on a JSON inverted index
    /// (`s = [14B header | DATA_TAG_INVERTED | idx_id(4B) | path_id(4B) | exact canonical_json_val]`,
    /// `e = prefix_end(s)`), so all matching entries share identical bytes before trailing `pk_bytes`.
    pub fn is_exact_inverted_val_eq_prefix(s: &[u8], e: &[u8]) -> bool {
        if s.len() < 24 || s[14] != DATA_TAG_INVERTED {
            return false;
        }
        let Ok(rem) = skip_canonical_json_val(&s[23..]) else {
            return false;
        };
        rem.is_empty() && prefix_end(s).is_some_and(|pe| pe.as_ref() == e)
    }
    pub fn encode_blob_key(tid: TenantId, t: TableId, pk: &[u8], col: u16) -> Bytes { let mut b = data_pfx(tid, t, Some(DATA_TAG_BLOB), pk.len() + 2); b.put_slice(pk); b.put_u16(col); b.freeze() }
    #[inline] pub fn encode_mvcc_row_logical_key(pk_bytes: &[u8]) -> Bytes { let mut b = BytesMut::with_capacity(1 + pk_bytes.len()); put_tag(&mut b, MVCC_SUBTAG_ROW).put_slice(pk_bytes); b.freeze() }
    #[inline] pub fn encode_mvcc_index_logical_key(idx: IndexId, idx_key_suffix: &[u8]) -> Bytes { let mut b = BytesMut::with_capacity(5 + idx_key_suffix.len()); put_tag(&mut b, MVCC_SUBTAG_INDEX).put_u32(idx); b.put_slice(idx_key_suffix); b.freeze() }
    pub fn encode_mvcc_write_subtag_prefix(tid: TenantId, t: TableId, subtag: u8) -> Bytes { data_key(tid, t, Some(DATA_TAG_MVCC_WRITE), &[], &[subtag]) }
    pub fn decode_mvcc_write_logical_into(k: &[u8], out: &mut Vec<u8>) -> DbResult<u64> { decode_mvcc_ts_into(k, DATA_TAG_MVCC_WRITE, "write", out) }
    #[inline] pub fn parse_mvcc_lock_key(k: &[u8]) -> Option<(TenantId, TableId, &[u8])> { is_mvcc_lock_key(k).then(|| { let (tid, tbl) = data_key_hdr(k); (tid, tbl, &k[15..]) }) }
    #[inline] pub fn mvcc_write_key_prefix_and_ts(k: &[u8]) -> Option<(&[u8], u64)> { is_mvcc_write_key(k).then(|| { let s = k.len() - 8; (&k[..s], !u64::from_be_bytes(k[s..].try_into().unwrap())) }) }
    pub fn encode_mvcc_key(uk: &[u8], ts: Lsn) -> Bytes { let mut b = BytesMut::with_capacity(uk.len() + 8); b.put_slice(uk); b.put_u64(!ts); b.freeze() }
    #[inline] pub fn decode_mvcc_key(k: &[u8]) -> DbResult<(&[u8], Lsn)> { (k.len() >= 8).then(|| { let s = k.len() - 8; (&k[..s], !u64::from_be_bytes(k[s..].try_into().unwrap())) }).ok_or_else(|| cor("mvcc internal key < 8 bytes")) }
    #[inline] pub fn partition_hash_fmix64(bytes: &[u8]) -> u64 { let mut h = crate::fnv1a_64(bytes); h = (h ^ (h >> 33)).wrapping_mul(0xff51afd7ed558ccd); h = (h ^ (h >> 33)).wrapping_mul(0xc4ceb9fe1a85ec53); h ^ (h >> 33) }
    #[inline] pub fn cmp_internal_key(a: &[u8], b: &[u8]) -> Ordering { fn sp(s: &[u8]) -> (&[u8], &[u8]) { if s.len() >= 8 { s.split_at(s.len() - 8) } else { (s, &[][..]) } } if a.len() >= 8 && a.len() == b.len() { return a.cmp(b); } let ((au, at), (bu, bt)) = (sp(a), sp(b)); au.cmp(bu).then_with(|| at.cmp(bt)) }
    #[inline] pub fn cmp_internal_key_parts(raw: &[u8], uk: &[u8], ts: Lsn) -> Ordering { if raw.len() < 8 { return raw.cmp(uk).then(Ordering::Less); } let (ru, rt) = raw.split_at(raw.len() - 8); ru.cmp(uk).then_with(|| rt.cmp(&(!ts).to_be_bytes())) }
    #[inline] pub fn encode_i64_memcomparable(v: i64, out: &mut BytesMut) { out.put_u64((v as u64) ^ (1u64 << 63)); }
    #[inline] pub fn decode_i64_memcomparable(i: &[u8]) -> DbResult<(i64, &[u8])> { let (b, r) = take_arr::<8>(i, "truncated i64 key")?; Ok(((u64::from_be_bytes(b) ^ (1u64 << 63)) as i64, r)) }
    #[inline] pub fn encode_f64_memcomparable(v: f64, out: &mut BytesMut) { let b = (if v.is_nan() { f64::NAN } else if v == 0.0 { 0.0 } else { v }).to_bits(); out.put_u64(if (b >> 63) != 0 { !b } else { b ^ (1u64 << 63) }); }
    #[inline] pub fn decode_f64_memcomparable(i: &[u8]) -> DbResult<(f64, &[u8])> { let (b, r) = take_arr::<8>(i, "truncated f64 key")?; let e = u64::from_be_bytes(b); Ok((f64::from_bits(if (e >> 63) != 0 { e ^ (1u64 << 63) } else { !e }), r)) }
    pub fn encode_bytes_ascending(data: &[u8], out: &mut BytesMut) { let (ch, rem) = data.as_chunks::<8>(); for c in ch { out.put_slice(c); out.put_u8(0xFF); } let pad = 8 - rem.len(); out.put_slice(rem); out.put_bytes(0, pad); out.put_u8(0xFF - pad as u8); }
    #[inline] pub fn skip_bytes_ascending(input: &[u8]) -> DbResult<&[u8]> { walk_bytes_ascending(input, None) }
    pub fn decode_bytes_ascending(input: &[u8]) -> DbResult<(Vec<u8>, &[u8])> { let mut v = Vec::new(); let r = walk_bytes_ascending(input, Some(&mut v))?; Ok((v, r)) }
    pub fn decode_decimal_memcomparable(i: &[u8]) -> DbResult<(Decimal, &[u8])> { match decode_sql_decimal(i)? { (Datum::Decimal(d), r) => Ok((d, r)), _ => Err(cor("decimal exceeds narrow format")) } }
    pub fn encode_canonical_json_val(val: &CanonicalJsonVal, out: &mut BytesMut) { match val { CanonicalJsonVal::Null => out.put_u8(CJ_NULL), CanonicalJsonVal::Bool(b) => put_tag(out, CJ_BOOL).put_u8(u8::from(*b)), CanonicalJsonVal::Number(n) => encode_canonical_num(*n, put_tag(out, CJ_NUMBER)), CanonicalJsonVal::String(s) => encode_bytes_ascending(s.as_bytes(), put_tag(out, CJ_STRING)), CanonicalJsonVal::Container => out.put_u8(CJ_CONTAINER) } }
    fn skip_cell(raw: &[u8], pos: &mut usize, tag: u8) -> DbResult<()> { let n = match tag { CELL_NULL => 0, CELL_BOOL => 1, CELL_DATE => 4, CELL_UINT64 | CELL_INT64 | CELL_FLOAT64 | CELL_TIMESTAMP | CELL_TIME => 8, CELL_JSONB_BLOB_REF => 14, CELL_DECIMAL => 16, CELL_WIDE_DECIMAL | CELL_ENUM | CELL_STRING | CELL_BYTES | CELL_JSONB_INLINE => rd_le!(raw, pos, u32) as usize, o => return Err(DbError::Corruption(format!("unknown row cell tag {o}"))) }; take(raw, pos, n).map(|_| ()) }
    pub fn decode_row_cells_bytes(buf: &Bytes) -> DbResult<Vec<StoredCell>> { decode_row_inner(buf, Some(buf)) }
    pub fn decode_row_cells(raw: &[u8]) -> DbResult<Vec<StoredCell>> { decode_row_inner(raw, None) }
    pub fn decode_row_datums(buf: &Bytes, col_len: usize, needed: Option<&[bool]>) -> DbResult<DecodedRowDatums> { let (mut r, mut b) = (Vec::new(), Vec::new()); decode_row_into(buf, col_len, needed, &mut r, &mut b)?; Ok((r, b)) }
    fn decode_row_inner(raw: &[u8], owner: Option<&Bytes>) -> DbResult<Vec<StoredCell>> { let mut c = Vec::new(); decode_cells_core(raw, owner, None, |_, x| c.push(x))?; Ok(c) }
    fn datums_key(pfx: Option<(TenantId, TableId, u8, Option<IndexId>)>, vals: &[Datum], pk: Option<&[u8]>) -> Bytes { let mut b = pfx.map_or_else(|| BytesMut::with_capacity(16), |(tid, t, tag, idx)| { let mut b = data_pfx(tid, t, Some(tag), 32); if let Some(i) = idx { b.put_u32(i); } b }); vals.iter().for_each(|v| encode_datum_memcomparable(v, &mut b)); if let Some(p) = pk { b.put_slice(p); } b.freeze() }
    fn encode_dec_parts(neg: bool, exp: i64, digits: &[u8], out: &mut BytesMut) { let st = out.len(); out.put_u8(0xC0); if (-999..=64_534).contains(&exp) { out.put_u16((exp + 1000) as u16); } else { out.put_u16(if exp < -999 { 0x0000 } else { 0xFFFF }); encode_i64_memcomparable(exp, out); } out.put_slice(digits); out.put_u8(0); if neg { out[st..].iter_mut().for_each(|b| *b = !*b); } }
    pub fn decode_row_into(buf: &Bytes, col_len: usize, needed: Option<&[bool]>, row: &mut Vec<Datum>, blobs: &mut Vec<(usize, BlobRef)>) -> DbResult<()> { row.clear(); blobs.clear(); row.reserve(col_len); decode_cells_core(buf, Some(buf), needed, |idx, c| match c { StoredCell::Inline(d) => row.push(d), StoredCell::BlobRef(r) => { blobs.push((idx, r)); row.push(Datum::Null); } })?; if row.len() < col_len { row.resize(col_len, Datum::Null); } Ok(()) }
    /// Zero-copy slice variant of `decode_row_into` avoiding `Bytes::copy_from_slice` heap alloc per row.
    pub fn decode_row_into_slice(raw: &[u8], col_len: usize, needed: Option<&[bool]>, row: &mut Vec<Datum>, blobs: &mut Vec<(usize, BlobRef)>) -> DbResult<()> { row.clear(); blobs.clear(); row.reserve(col_len); decode_cells_core(raw, None, needed, |idx, c| match c { StoredCell::Inline(d) => row.push(d), StoredCell::BlobRef(r) => { blobs.push((idx, r)); row.push(Datum::Null); } })?; if row.len() < col_len { row.resize(col_len, Datum::Null); } Ok(()) }
}
macro_rules! def_keys {
    ($(@cat pub fn $cn:ident(tid: TenantId $(, $cid:ident: $cidt:ty)* $(; $ct:ident: &str)?) => $ch:expr;)*
     $(@pfx pub fn $pn:ident(tid: TenantId, t: TableId $(, $pid:ident: $pidt:ty)* $(; $pt:ident: &[u8])?) => $ptag:expr;)*
     $(@mvcc pub fn $mn:ident(tid: TenantId, t: TableId, lk: &[u8] $(, $ts:ident: u64)?) => $mtag:expr;)*
     $(@chk pub fn $kn:ident(k: &[u8]) => ($ktag:expr, $ml:expr);)*
     $(@mdec pub fn $dn:ident(k: &[u8]) => ($dtag:expr, $dlbl:literal);)*) => {
        $(pub fn $cn(tid: TenantId $(, $cid: $cidt)* $(, $ct: &str)?) -> Bytes { let tb: &[u8] = { let _t: &[u8] = &[]; $(let _t = $ct.as_bytes();)? _t }; cat_key(tid, $ch, &[$($cid),*], tb) })*
        $(pub fn $pn(tid: TenantId, t: TableId $(, $pid: $pidt)* $(, $pt: &[u8])?) -> Bytes { let tb: &[u8] = { let _t: &[u8] = &[]; $(let _t = $pt;)? _t }; data_key(tid, t, $ptag, &[$($pid),*], tb) })*
        $(pub fn $mn(tid: TenantId, t: TableId, lk: &[u8] $(, $ts: u64)?) -> Bytes { let to: Option<u64> = { let _o: Option<u64> = None; $(let _o = Some($ts);)? _o }; mvcc_ts_key(tid, t, $mtag, lk, to) })*
        $(#[inline] pub fn $kn(k: &[u8]) -> bool { is_data_tag(k, $ktag, $ml) })*
        $(pub fn $dn(k: &[u8]) -> DbResult<(TenantId, TableId, Vec<u8>, u64)> { decode_mvcc_ts_key(k, $dtag, $dlbl) })*
    };
}
def_keys! {
    @cat pub fn encode_db_key(tid: TenantId; db: &str) => b"db/"; @cat pub fn encode_db_prefix(tid: TenantId) => b"db/";
    @cat pub fn encode_table_key(tid: TenantId, db: DatabaseId; t: &str) => b"tbl/";
    @cat pub fn encode_table_db_prefix(tid: TenantId, db: DatabaseId) => b"tbl/";
    @cat pub fn encode_view_key(tid: TenantId, db: DatabaseId; v: &str) => b"view/";
    @cat pub fn encode_view_db_prefix(tid: TenantId, db: DatabaseId) => b"view/";
    @cat pub fn encode_trigger_db_prefix(tid: TenantId, db: DatabaseId) => b"trig/"; @cat pub fn encode_seq_key(tid: TenantId, t: TableId) => b"seq/";
    @cat pub fn encode_table_stats_key(tid: TenantId, db: DatabaseId, t: TableId) => b"stats/";
    @cat pub fn encode_catalog_version_key(tid: TenantId) => b"meta/catalog_version";
    @cat pub fn encode_next_object_id_key(tid: TenantId) => b"meta/next_object_id";
    @cat pub fn encode_jpath_key(tid: TenantId, t: TableId, i: IndexId; p: &str) => b"jpath/";
    @cat pub fn encode_jpath_prefix(tid: TenantId, t: TableId, i: IndexId) => b"jpath/";
    @cat pub fn encode_idem_key(tid: TenantId; k: &str) => b"idem/";
    @pfx pub fn encode_table_row_prefix(tid: TenantId, t: TableId) => Some(DATA_TAG_ROW);
    @pfx pub fn encode_table_all_data_prefix(tid: TenantId, t: TableId) => None;
    @pfx pub fn encode_row_key_from_pk_bytes(tid: TenantId, t: TableId; pk: &[u8]) => Some(DATA_TAG_ROW);
    @pfx pub fn encode_index_prefix(tid: TenantId, t: TableId, idx: IndexId) => Some(DATA_TAG_INDEX);
    @pfx pub fn encode_inverted_index_prefix(tid: TenantId, t: TableId, idx: IndexId) => Some(DATA_TAG_INVERTED);
    @pfx pub fn encode_inverted_path_prefix(tid: TenantId, t: TableId, idx: IndexId, pid: PathId) => Some(DATA_TAG_INVERTED);
    @pfx pub fn encode_mvcc_lock_key(tid: TenantId, t: TableId; logical_key: &[u8]) => Some(DATA_TAG_MVCC_LOCK);
    @pfx pub fn encode_mvcc_lock_table_prefix(tid: TenantId, t: TableId) => Some(DATA_TAG_MVCC_LOCK);
    @pfx pub fn encode_mvcc_write_table_prefix(tid: TenantId, t: TableId) => Some(DATA_TAG_MVCC_WRITE);
    @pfx pub fn encode_mvcc_data_table_prefix(tid: TenantId, t: TableId) => Some(DATA_TAG_MVCC_DATA);
    @mvcc pub fn encode_mvcc_write_key_prefix(tid: TenantId, t: TableId, lk: &[u8]) => DATA_TAG_MVCC_WRITE;
    @mvcc pub fn encode_mvcc_write_key(tid: TenantId, t: TableId, lk: &[u8], commit_ts: u64) => DATA_TAG_MVCC_WRITE;
    @mvcc pub fn encode_mvcc_data_key(tid: TenantId, t: TableId, lk: &[u8], start_ts: u64) => DATA_TAG_MVCC_DATA;
    @chk pub fn is_mvcc_lock_key(k: &[u8]) => (DATA_TAG_MVCC_LOCK, 15); @chk pub fn is_mvcc_write_key(k: &[u8]) => (DATA_TAG_MVCC_WRITE, 25);
    @chk pub fn is_mvcc_data_prefix(k: &[u8]) => (DATA_TAG_MVCC_DATA, 15); @chk pub fn is_mvcc_data_key(k: &[u8]) => (DATA_TAG_MVCC_DATA, 25);
    @mdec pub fn decode_mvcc_write_key(k: &[u8]) => (DATA_TAG_MVCC_WRITE, "write");
    @mdec pub fn decode_mvcc_data_key(k: &[u8]) => (DATA_TAG_MVCC_DATA, "data");
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalKey(pub Bytes);
#[repr(transparent)]
pub struct RawInternalKey([u8]);
impl RawInternalKey {
    #[inline]
    pub fn from_bytes(raw: &[u8]) -> &Self {
        // SAFETY: `RawInternalKey` is `#[repr(transparent)]` over `[u8]`.
        unsafe { &*(raw as *const [u8] as *const Self) }
    }
    #[inline]
    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}
impl PartialEq for RawInternalKey { #[inline] fn eq(&self, other: &Self) -> bool { self.0 == other.0 } }
impl Eq for RawInternalKey {}
impl PartialOrd for RawInternalKey { #[inline] fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) } }
impl Ord for RawInternalKey { #[inline] fn cmp(&self, other: &Self) -> Ordering { cmp_internal_key(&self.0, &other.0) } }
impl std::borrow::Borrow<RawInternalKey> for InternalKey {
    #[inline]
    fn borrow(&self) -> &RawInternalKey { RawInternalKey::from_bytes(&self.0) }
}
/// Format `(uk, !ts)` onto a stack buffer (≤248 B user key, zero heap alloc) and pass `&RawInternalKey` to `f`.
#[inline]
pub fn with_internal_key<R>(uk: &[u8], ts: Lsn, f: impl FnOnce(&RawInternalKey) -> R) -> R {
    let total = uk.len() + 8;
    if total <= 256 {
        let mut buf = [0u8; 256];
        buf[..uk.len()].copy_from_slice(uk);
        buf[uk.len()..total].copy_from_slice(&(!ts).to_be_bytes());
        f(RawInternalKey::from_bytes(&buf[..total]))
    } else {
        let mut buf = Vec::with_capacity(total);
        buf.extend_from_slice(uk);
        buf.extend_from_slice(&(!ts).to_be_bytes());
        f(RawInternalKey::from_bytes(&buf))
    }
}
impl InternalKey {
    def_fns! {
        #[inline] pub fn new(uk: &[u8], ts: Lsn) -> Self { Self(encode_mvcc_key(uk, ts)) }
        #[inline] pub fn from_raw(raw: Bytes) -> Self { Self(raw) }
        #[inline] pub fn as_bytes(&self) -> &[u8] { &self.0 }
        #[inline] pub fn user_key(&self) -> &[u8] { &self.0[..self.0.len().saturating_sub(8)] }
        #[inline] pub fn ts(&self) -> Lsn { decode_mvcc_key(&self.0).map_or(0, |(_, ts)| ts) }
    }
}
impl_ord_by!(@ord InternalKey, |a, b| cmp_internal_key(&a.0, &b.0));
fn encode_canonical_num(n: CanonicalNum, out: &mut BytesMut) {
    match n {
        CanonicalNum::NegInf => out.put_u8(CN_NEG_INF), CanonicalNum::NegHuge(Reverse(b)) => put_tag(out, CN_NEG_HUGE).put_u64(!b),
        CanonicalNum::NegFin(f) => encode_fin_memcomparable(f, put_tag(out, CN_NEG_DEC)),
        CanonicalNum::NegTiny(Reverse(b)) => put_tag(out, CN_NEG_TINY).put_u64(!b), CanonicalNum::Zero => out.put_u8(CN_ZERO),
        CanonicalNum::PosTiny(b) => put_tag(out, CN_POS_TINY).put_u64(b),
        CanonicalNum::PosFin(f) => encode_fin_memcomparable(f, put_tag(out, CN_POS_DEC)),
        CanonicalNum::PosHuge(b) => put_tag(out, CN_POS_HUGE).put_u64(b), CanonicalNum::PosInf => out.put_u8(CN_POS_INF),
        CanonicalNum::Nan => out.put_u8(CN_NAN),
    }
}
// BUG-55: order-isomorphic JSONB memcomparable encoding matching JsonbRef::cmp_json.
fn encode_jsonb_ord(r: JsonbRef<'_>, out: &mut BytesMut) {
    match r.tag() {
        TAG_INT32 | TAG_INT64 | TAG_UINT64 | TAG_FLOAT64 => {
            let n = r.as_canonical_num().unwrap_or(CanonicalNum::Zero); encode_canonical_num(n, put_tag(out, 1));
        }
        TAG_STRING => encode_bytes_ascending(r.as_str().unwrap_or("").as_bytes(), put_tag(out, 2)), TAG_OBJECT => {
            out.put_u8(3); for (k, v) in r.object_iter() { encode_bytes_ascending(k.as_bytes(), put_tag(out, 1)); encode_jsonb_ord(v, out); }
            out.put_u8(0);
        }
        TAG_ARRAY => { out.put_u8(4); r.array_iter().for_each(|e| encode_jsonb_ord(e, put_tag(out, 1))); out.put_u8(0); }
        TAG_FALSE | TAG_TRUE => put_tag(out, 5).put_u8(u8::from(r.tag() == TAG_TRUE)), _ => out.put_u8(0),
    }
}
fn decode_ord_seq<'a, T>(mut cur: &'a [u8], lbl: &str, mut elem: impl FnMut(&'a [u8]) -> DbResult<(T, &'a [u8])>) -> DbResult<(Vec<T>, &'a [u8])> {
    let mut out = Vec::new(); loop {
        let (&t, next) = cur.split_first().ok_or_else(|| DbError::Corruption(format!("unterminated jsonb {lbl} key")))?; match t {
            0 => return Ok((out, next)), 1 => { let (v, n) = elem(next)?; out.push(v); cur = n; }
            _ => { return Err(DbError::Corruption(format!("invalid jsonb {lbl} entry tag"))); }
        }
    }
}
fn decode_jsonb_ord(input: &[u8], depth: usize) -> DbResult<(serde_json::Value, &[u8])> {
    use serde_json::Value;
    ensure!(depth <= MAX_JSONB_DEPTH => cor("jsonb key exceeds max depth")); let (&tag, r) = input
        .split_first().ok_or_else(|| cor("truncated jsonb key"))?;
    let f64_v = |f: Option<f64>| { f.and_then(serde_json::Number::from_f64).map_or(Value::Null, Value::Number) }; match tag {
        0 => Ok((Value::Null, r)), 1 => match *r.first().ok_or_else(|| cor("truncated jsonb num"))? {
            CN_ZERO => Ok((Value::from(0i64), &r[1..])), sub @ (CN_NEG_HUGE | CN_NEG_TINY | CN_POS_TINY | CN_POS_HUGE) => {
                let (b, rest) = take_arr::<8>(&r[1..], "truncated jsonb num")?; let bits = u64::from_be_bytes(b);
                let f = if matches!(sub, CN_NEG_HUGE | CN_NEG_TINY) { -f64::from_bits(!bits) } else { f64::from_bits(bits) };
                Ok((f64_v(Some(f)), rest))
            }
            CN_NEG_DEC | CN_POS_DEC => {
                let (d, rest) = decode_sql_decimal(&r[1..])?; let v = match &d {
                    Datum::Decimal(dec) if dec.normalize().fract().is_zero() => {
                        let norm = dec.normalize();
                        rust_decimal::prelude::ToPrimitive::to_i64(&norm)
                            .map(Value::from)
                            .or_else(|| rust_decimal::prelude::ToPrimitive::to_u64(&norm).map(Value::from))
                            .unwrap_or_else(|| f64_v(d.as_f64()))
                    }
                    _ => f64_v(d.as_f64()),
                }; Ok((v, rest))
            }
            _ => Err(cor("invalid jsonb num subtag")),
        }, 2 => { let (b, rest) = decode_bytes_ascending(r)?; Ok((Value::String(dec_utf8(b, "invalid utf8 in jsonb key")?), rest)) }
        3 => {
            let (es, rest) = decode_ord_seq(r, "object", |cur| {
                let (kb, n) = decode_bytes_ascending(cur)?; let (v, n) = decode_jsonb_ord(n, depth + 1)?;
                Ok(((dec_utf8(kb, "invalid utf8 jsonb key")?, v), n))
            })?; Ok((Value::Object(es.into_iter().collect()), rest))
        }
        4 => { let (arr, rest) = decode_ord_seq(r, "array", |cur| decode_jsonb_ord(cur, depth + 1))?; Ok((Value::Array(arr), rest)) }
        5 => r.split_first().map(|(&b, rest)| (Value::Bool(b != 0), rest)).ok_or_else(|| cor("truncated jsonb bool key")),
        o => Err(DbError::Corruption(format!("invalid jsonb ord tag {o}"))),
    }
}
pub fn encode_datum_memcomparable(d: &Datum, out: &mut BytesMut) {
    match d {
        Datum::Null => out.put_u8(MC_NULL), Datum::Bool(b) => put_tag(out, MC_BOOL).put_u8(u8::from(*b)),
        Datum::Int64(v) => encode_i64_memcomparable(*v, put_tag(out, MC_INT64)),
        Datum::Float64(f) => encode_f64_memcomparable(*f, put_tag(out, MC_FLOAT64)),
        Datum::String(s) => encode_bytes_ascending(s.as_bytes(), put_tag(out, MC_STRING)),
        Datum::Bytes(b) => encode_bytes_ascending(b, put_tag(out, MC_BYTES)), Datum::UInt64(u) => put_tag(out, MC_UINT64).put_u64(*u),
        Datum::Enum(rank, label) => {
            put_tag(out, MC_ENUM_ORD).put_u16(*rank);
            encode_bytes_ascending(label.as_bytes(), out);
        }
        Datum::WideDecimal(d) => {
            out.put_u8(MC_DECIMAL); let (c, sc) = d.normalized().as_bigint_and_exponent(); let t = c.to_string(); let dig = t.trim_start_matches('-');
            if dig == "0" { out.put_u8(0x80); } else {
                let (neg, exp) = (t.starts_with('-'), (dig.len() as i64).saturating_sub(sc));
                encode_dec_parts(neg, exp, dig.trim_end_matches('0').as_bytes(), out);
            }
        }
        Datum::Decimal(d) => encode_decimal_memcomparable(*d, put_tag(out, MC_DECIMAL)),
        Datum::Date(d) => encode_i64_memcomparable(*d as i64, put_tag(out, MC_DATE)),
        Datum::Timestamp(us) => encode_i64_memcomparable(*us, put_tag(out, MC_TIMESTAMP)),
        Datum::Time(us) => encode_i64_memcomparable(*us, put_tag(out, MC_TIME)),
        Datum::Jsonb(j) => encode_jsonb_ord(j.as_ref(), put_tag(out, MC_JSONB_ORD)),
    }
}
pub fn encode_datum_memcomparable_desc(d: &Datum, out: &mut BytesMut) {
    let start = out.len();
    encode_datum_memcomparable(d, out);
    for b in &mut out[start..] { *b = !*b; }
}
pub fn decode_datum_memcomparable_desc(input: &[u8]) -> DbResult<(Datum, &[u8])> {
    let inv: Vec<u8> = input.iter().map(|&b| !b).collect();
    let (d, rem) = decode_datum_memcomparable(&inv)?;
    Ok((d, &input[inv.len() - rem.len()..]))
}
fn skip_bytes_descending(mut i: &[u8]) -> DbResult<&[u8]> {
    loop {
        let (grp, rest) = take_arr::<9>(i, "truncated descending bytes group")?;
        let m = !grp[8];
        i = rest;
        if m == 0xFF {
            continue;
        }
        let pad = (0xFF - m) as usize;
        if pad == 0 || pad > 8 || !grp[8 - pad..8].iter().all(|&b| b == 0xFF) {
            return Err(cor("invalid descending bytes padding"));
        }
        return Ok(i);
    }
}
pub fn skip_datum_memcomparable(input: &[u8]) -> DbResult<&[u8]> {
    let (&tag, r) = input.split_first().ok_or_else(|| cor("empty memcomparable key"))?;
    match tag {
        MC_NULL => Ok(r),
        MC_BOOL => r.get(1..).ok_or_else(|| cor("truncated bool key")),
        MC_INT64 | MC_FLOAT64 | MC_UINT64 | MC_DATE | MC_TIMESTAMP | MC_TIME => {
            r.get(8..).ok_or_else(|| cor("truncated fixed-width key"))
        }
        MC_STRING | MC_BYTES | MC_JSONB => skip_bytes_ascending(r),
        MC_ENUM => skip_bytes_ascending(r)?.get(2..).ok_or_else(|| cor("truncated ENUM key")),
        MC_ENUM_ORD => skip_bytes_ascending(r.get(2..).ok_or_else(|| cor("truncated ENUM key"))?),
        MC_DECIMAL => Ok(decode_sql_decimal(r)?.1),
        MC_JSONB_ORD => Ok(decode_jsonb_ord(r, 0)?.1),
        other => Err(DbError::Corruption(format!("unknown memcomparable tag {other}"))),
    }
}
pub fn skip_datum_memcomparable_desc(input: &[u8]) -> DbResult<&[u8]> {
    let (&inv_tag, r) = input.split_first().ok_or_else(|| cor("empty memcomparable desc key"))?;
    match !inv_tag {
        MC_NULL => Ok(r),
        MC_BOOL => r.get(1..).ok_or_else(|| cor("truncated bool desc key")),
        MC_INT64 | MC_FLOAT64 | MC_UINT64 | MC_DATE | MC_TIMESTAMP | MC_TIME => {
            r.get(8..).ok_or_else(|| cor("truncated fixed-width desc key"))
        }
        MC_STRING | MC_BYTES | MC_JSONB => skip_bytes_descending(r),
        MC_ENUM => skip_bytes_descending(r)?.get(2..).ok_or_else(|| cor("truncated ENUM desc key")),
        MC_ENUM_ORD => skip_bytes_descending(r.get(2..).ok_or_else(|| cor("truncated ENUM desc key"))?),
        _ => decode_datum_memcomparable_desc(input).map(|(_, rem)| rem),
    }
}
/// Extract the trailing encoded PK bytes from a non-unique BTree secondary index key
/// (`[14B header | DATA_TAG_INDEX | idx_id(4B) | col_vals... | pk_bytes]`).
pub fn extract_pk_from_btree_index_key<'a>(
    k: &'a [u8],
    col_count: usize,
    col_desc: &[bool],
) -> DbResult<&'a [u8]> {
    if k.len() < 19 || k[14] != DATA_TAG_INDEX {
        return Err(cor("btree index key too short"));
    }
    let mut cur = &k[19..];
    for i in 0..col_count {
        cur = if col_desc.get(i).copied().unwrap_or(false) {
            skip_datum_memcomparable_desc(cur)?
        } else {
            skip_datum_memcomparable(cur)?
        };
    }
    Ok(cur)
}
/// Decode selected column slots (`target_slots`, in caller's desired output order) from the first
/// `prefix_cols` columns of a BTree secondary index key or prefix
/// (`[14B header | DATA_TAG_INDEX | idx_id(4B) | col_0 | ... | col_{prefix_cols - 1} | rest]`).
///
/// Non-target columns are skipped without allocating `Datum`s, and `col_desc` bit-inversion is
/// respected. Returns `(decoded_datums, remaining_slice)` where `remaining_slice` begins
/// immediately after column `prefix_cols - 1`.
pub fn extract_btree_index_prefix_cols<'a>(
    k: &'a [u8],
    prefix_cols: usize,
    col_desc: &[bool],
    target_slots: &[usize],
) -> DbResult<(Vec<Datum>, &'a [u8])> {
    if k.len() < 19 || k[14] != DATA_TAG_INDEX {
        return Err(cor("btree index key too short"));
    }
    if target_slots.iter().any(|&slot| slot >= prefix_cols) {
        return Err(cor("btree index target slot out of range"));
    }
    let mut out = vec![Datum::Null; target_slots.len()];
    let mut cur = &k[19..];
    for i in 0..prefix_cols {
        let is_desc = col_desc.get(i).copied().unwrap_or(false);
        let needed = target_slots.contains(&i);
        if needed {
            let (d, next) = if is_desc {
                decode_datum_memcomparable_desc(cur)?
            } else {
                decode_datum_memcomparable(cur)?
            };
            for (pos, &slot) in target_slots.iter().enumerate() {
                if slot == i {
                    out[pos] = d.clone();
                }
            }
            cur = next;
        } else {
            cur = if is_desc {
                skip_datum_memcomparable_desc(cur)?
            } else {
                skip_datum_memcomparable(cur)?
            };
        }
    }
    Ok((out, cur))
}
/// Extract the decoded `Datum` values for `target_slots` (e.g. partition columns) and any
/// trailing bytes (empty for UNIQUE BTree keys without trailing PK; `pk_bytes` if appended)
/// from a complete BTree index key (`col_count` indexed columns).
#[inline]
pub fn extract_btree_index_key_cols<'a>(
    k: &'a [u8],
    col_count: usize,
    col_desc: &[bool],
    target_slots: &[usize],
) -> DbResult<(Vec<Datum>, &'a [u8])> {
    extract_btree_index_prefix_cols(k, col_count, col_desc, target_slots)
}
/// True iff `[s, e)` is an exact full-column equality prefix scan on a BTree secondary index
/// (`s = [14B header | DATA_TAG_INDEX | idx_id(4B) | exact col_count datums]`, `e = prefix_end(s)`),
/// so all matching entries share identical bytes before their trailing `pk_bytes`.
pub fn is_exact_btree_index_eq_prefix(
    s: &[u8],
    e: &[u8],
    col_count: usize,
    col_desc: &[bool],
) -> bool {
    if col_count == 0 || s.len() <= 19 || s[14] != DATA_TAG_INDEX {
        return false;
    }
    let Ok(rem) = extract_pk_from_btree_index_key(s, col_count, col_desc) else {
        return false;
    };
    rem.is_empty() && prefix_end(s).is_some_and(|pe| pe.as_ref() == e)
}
pub fn decode_datum_memcomparable(input: &[u8]) -> DbResult<(Datum, &[u8])> {
    let (&tag, r) = input.split_first().ok_or_else(|| cor("empty memcomparable key"))?; match tag {
        MC_NULL => Ok((Datum::Null, r)), MC_BOOL => r.split_first().map(|(&b, rest)| (Datum::Bool(b != 0), rest))
            .ok_or_else(|| cor("truncated bool key")),
        MC_INT64 => decode_i64_memcomparable(r).map(|(v, rest)| (Datum::Int64(v), rest)),
        MC_FLOAT64 => decode_f64_memcomparable(r).map(|(v, rest)| (Datum::Float64(v), rest)),
        MC_STRING => { let (b, rest) = decode_bytes_ascending(r)?; Ok((Datum::String(dec_utf8(b, "non-utf8 string in key")?), rest)) }
        MC_BYTES => decode_bytes_ascending(r).map(|(b, rest)| (Datum::Bytes(b.into()), rest)), MC_DECIMAL => decode_sql_decimal(r),
        MC_UINT64 => take_arr::<8>(r, "truncated uint64 key").map(|(b, rest)| (Datum::UInt64(u64::from_be_bytes(b)), rest)),
        MC_ENUM => {
            let (b, rest) = decode_bytes_ascending(r)?; let (rk, rest) = take_arr::<2>(rest, "truncated ENUM key")?;
            Ok((Datum::Enum(u16::from_be_bytes(rk), dec_utf8(b, "invalid ENUM key")?), rest))
        }
        MC_ENUM_ORD => {
            let (rk, rest) = take_arr::<2>(r, "truncated ENUM key")?; let (b, rest) = decode_bytes_ascending(rest)?;
            Ok((Datum::Enum(u16::from_be_bytes(rk), dec_utf8(b, "invalid ENUM key")?), rest))
        }
        MC_DATE => {
            let (v, rest) = decode_i64_memcomparable(r)?; Ok((Datum::Date(i32::try_from(v).map_err(|_| cor("date key outside i32"))?), rest))
        }
        MC_TIMESTAMP => decode_i64_memcomparable(r).map(|(v, rest)| (Datum::Timestamp(v), rest)),
        MC_TIME => decode_i64_memcomparable(r).map(|(v, rest)| (Datum::Time(v), rest)),
        MC_JSONB => { let (b, rest) = decode_bytes_ascending(r)?; Ok((Datum::Jsonb(Jsonb::from_bytes(b.into())?), rest)) }
        MC_JSONB_ORD => { let (v, rest) = decode_jsonb_ord(r, 0)?; Ok((Datum::Jsonb(Jsonb::try_from_serde_value(&v)?), rest)) }
        other => Err(DbError::Corruption(format!("unknown memcomparable tag {other}"))),
    }
}
pub fn skip_canonical_json_val(input: &[u8]) -> DbResult<&[u8]> {
    let (&tag, r) = input.split_first().ok_or_else(|| cor("empty canonical json value"))?; match tag {
        CJ_NULL | CJ_CONTAINER => Ok(r), CJ_BOOL => r.get(1..).ok_or_else(|| cor("truncated canonical bool")),
        CJ_NUMBER => match *r.first().ok_or_else(|| cor("truncated canonical number"))? {
            CN_NEG_INF | CN_ZERO | CN_POS_INF | CN_NAN => Ok(&r[1..]),
            CN_NEG_HUGE | CN_NEG_TINY | CN_POS_TINY | CN_POS_HUGE => { r.get(9..).ok_or_else(|| cor("truncated canonical number")) }
            CN_NEG_DEC | CN_POS_DEC => Ok(parse_dec_slice(&r[1..])?.3), s => Err(DbError::Corruption(format!("unknown canonical num subtag {s}"))),
        }, CJ_STRING => skip_bytes_ascending(r), t => Err(DbError::Corruption(format!("unknown canonical json tag {t}"))),
    }
}
fn walk_bytes_ascending<'a>(mut i: &'a [u8], mut out: Option<&mut Vec<u8>>) -> DbResult<&'a [u8]> {
    loop {
        let (grp, rest) = take_arr::<9>(i, "truncated ascending bytes group")?; let m = grp[8];
        i = rest; if m == 0xFF { if let Some(ref mut v) = out { v.extend_from_slice(&grp[..8]); } continue; }
        let pad = (0xFF - m) as usize; let ok = pad > 0 && pad <= 8 && grp[8 - pad..8].iter().all(|&b| b == 0);
        ensure!(ok => DbError::Corruption(format!("invalid bytes marker {m}")));
        if let Some(ref mut v) = out { v.extend_from_slice(&grp[..8 - pad]); }
        return Ok(i);
    }
}
fn encode_fin_memcomparable(fin: FinNum, out: &mut BytesMut) {
    let FinNum::Dyadic(bits) = fin else { if let FinNum::Dec(d) = fin { encode_decimal_memcomparable(d, out); } return; };
    let (neg, m, e) = decode_f64_dyadic(f64::from_bits(bits));
    // Max f64 (5^1074 * 2^53) fits in <= 86 base-10^9 limbs and <= 774 decimal digits (stack-allocated).
    const B: u64 = 1_000_000_000;
    let (mut limbs, mut nlimbs) = ([0u32; 96], if m >= B { 2usize } else { 1 }); (limbs[0], limbs[1]) = ((m % B) as u32, (m / B) as u32);
    let mut rem = e.unsigned_abs(); while rem > 0 {
        let s = rem.min(if e > 0 { 20 } else { 12 }); let (k, mut c) = (if e > 0 { 1u64 << s } else { 5u64.pow(s) }, 0u64);
        for l in &mut limbs[..nlimbs] { let v = (*l as u64) * k + c; (*l, c) = ((v % B) as u32, v / B); }
        while c > 0 { limbs[nlimbs] = (c % B) as u32; (nlimbs, c) = (nlimbs + 1, c / B); }
        rem -= s;
    }
    let (mut dig, mut dlen) = ([0u8; 864], 0usize); let (mut top, mut tbuf, mut tp) = (limbs[nlimbs - 1], [0u8; 10], 10usize);
    while top > 0 || tp == 10 { tp -= 1; tbuf[tp] = b'0' + (top % 10) as u8; top /= 10; }
    let ts = &tbuf[tp..]; dig[..ts.len()].copy_from_slice(ts); dlen += ts.len();
    for &l in limbs[..nlimbs - 1].iter().rev() { let mut v = l; for i in (0..9).rev() { dig[dlen + i] = b'0' + (v % 10) as u8; v /= 10; } dlen += 9; }
    let exp = dlen as i64 + i64::from(e.min(0)); while dlen > 0 && dig[dlen - 1] == b'0' { dlen -= 1; }
    encode_dec_parts(neg, exp, &dig[..dlen], out);
}
pub fn encode_decimal_memcomparable(dec: Decimal, out: &mut BytesMut) {
    let d = dec.normalize(); if d.is_zero() { return out.put_u8(0x80); }
    let (mut m, mut dig, mut st, mut end) = (d.mantissa().unsigned_abs(), [0u8; 32], 32, 32);
    while m > 0 { st -= 1; dig[st] = b'0' + (m % 10) as u8; m /= 10; }
    while end > st && dig[end - 1] == b'0' { end -= 1; }
    encode_dec_parts(d.is_sign_negative(), (32 - st) as i64 - d.scale() as i64, &dig[st..end], out);
}
fn parse_dec_slice(i: &[u8]) -> DbResult<(bool, u16, usize, &[u8])> {
    match *i.first().ok_or_else(|| cor("empty decimal key"))? {
        0x80 => Ok((false, 0, 0, &i[1..])), tag @ (0xC0 | 0x3F) if i.len() >= 4 => {
            let neg = tag == 0x3F; let u = |b: u8| if neg { !b } else { b };
            let raw_e = u16::from_be_bytes([u(i[1]), u(i[2])]); let ds = if raw_e == 0 || raw_e == 0xFFFF { 11 } else { 3 };
            ensure!(i.len() > ds => cor("truncated decimal key")); let tp = i[ds..].iter().position(|&b| b == if neg { 0xFF } else { 0 })
                .ok_or_else(|| cor("unterminated decimal key"))?;
            Ok((neg, raw_e, ds, &i[ds + tp + 1..]))
        }
        0xC0 | 0x3F => Err(cor("truncated decimal key")), t => Err(DbError::Corruption(format!("invalid decimal sign tag {t}"))),
    }
}
fn decode_sql_decimal(input: &[u8]) -> DbResult<(Datum, &[u8])> {
    let (neg, raw_e, ds, rest) = parse_dec_slice(input)?; if ds == 0 { return Ok((Datum::Decimal(Decimal::ZERO), rest)); }
    let u = |b: u8| if neg { !b } else { b }; let exp = if ds == 11 {
        let eb = u64::from_be_bytes(std::array::from_fn(|k| u(input[3 + k]))); let exp = (eb ^ (1u64 << 63)) as i64;
        let bad = (raw_e == 0 && exp >= -999) || (raw_e == 0xFFFF && exp <= 64_534); ensure!(!bad => cor("non-canonical decimal exponent")); exp
    } else { i64::from(raw_e) - 1000 }; let digits = &input[ds..input.len() - rest.len() - 1];
    ensure!(digits.len() <= 256 && exp.unsigned_abs() <= 10_000 => cor("decimal out of range"));
    let ok = !digits.is_empty() && digits.iter().all(|&b| u(b).is_ascii_digit()); ensure!(ok => cor("invalid decimal mantissa in key"));
    let scale = (digits.len() as i64).checked_sub(exp).ok_or_else(|| cor("decimal scale overflow in key"))?;
    ensure!(scale.unsigned_abs() <= 10_000 => cor("decimal out of range")); if digits.len() <= 29 && (-28..=28).contains(&scale) && exp <= 29 {
        let v = digits.iter().fold(0_i128, |a, &b| a * 10 + i128::from(u(b) - b'0'));
        if let Some(scaled) = (if neg { -v } else { v }).checked_mul(10_i128.pow((-scale).max(0) as u32))
            && let Ok(d) = Decimal::try_from_i128_with_scale(scaled, scale.max(0) as u32)
        { return Ok((Datum::Decimal(d), rest)); }
    }
    let bs: Vec<u8> = digits.iter().copied().map(u).collect(); let m = bigdecimal::num_bigint::BigInt::parse_bytes(&bs, 10)
        .ok_or_else(|| cor("invalid wide decimal in key"))?;
    Ok((Datum::WideDecimal(Box::new(bigdecimal::BigDecimal::new(if neg { -m } else { m }, scale))), rest))
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef { pub col_id: u16, pub byte_len: u32, pub fingerprint: u64 }
#[derive(Debug, Clone)]
pub enum StoredCell { Inline(Datum), BlobRef(BlobRef) }
fn encode_inline_datum(d: &Datum, o: &mut BytesMut) {
    let put_lp = |o: &mut BytesMut, tag: u8, b: &[u8]| { put_tag(o, tag).put_u32_le(b.len() as u32); o.put_slice(b); }; match d {
        Datum::Null => o.put_u8(CELL_NULL), Datum::Bool(b) => put_tag(o, CELL_BOOL).put_u8(u8::from(*b)),
        Datum::Int64(i) => put_tag(o, CELL_INT64).put_i64_le(*i), Datum::Float64(f) => put_tag(o, CELL_FLOAT64).put_f64_le(*f),
        Datum::UInt64(u) => put_tag(o, CELL_UINT64).put_u64_le(*u),
        Datum::Enum(r, l) => { put_tag(o, CELL_ENUM).put_u32_le(2 + l.len() as u32); o.put_u16_le(*r); o.put_slice(l.as_bytes()); }
        Datum::WideDecimal(d) => put_lp(o, CELL_WIDE_DECIMAL, d.to_plain_string().as_bytes()),
        Datum::Decimal(d) => put_tag(o, CELL_DECIMAL).put_slice(&d.serialize()), Datum::String(s) => put_lp(o, CELL_STRING, s.as_bytes()),
        Datum::Bytes(b) => put_lp(o, CELL_BYTES, b), Datum::Date(d) => put_tag(o, CELL_DATE).put_i32_le(*d),
        Datum::Timestamp(t) => put_tag(o, CELL_TIMESTAMP).put_i64_le(*t),
        Datum::Time(t) => put_tag(o, CELL_TIME).put_i64_le(*t),
        Datum::Jsonb(j) => put_lp(o, CELL_JSONB_INLINE, j.as_bytes()),
    }
}
pub fn encode_row_inline_datums(row: &[Datum]) -> Bytes {
    let n = u16::try_from(row.len()).expect("row cell count exceeds u16::MAX"); let mut o = BytesMut::with_capacity(2 + row.len() * 12);
    o.put_u16_le(n); for d in row { encode_inline_datum(d, &mut o); }
    o.freeze()
}
pub fn try_encode_row_cells(cells: &[StoredCell]) -> DbResult<Bytes> {
    let count = u16::try_from(cells.len()).map_err(|_| {
        DbError::DataOutOfRange(format!("row cell count {} exceeds maximum ({})", cells.len(), u16::MAX))
    })?; let mut o = BytesMut::with_capacity(2 + cells.len() * 12); o.put_u16_le(count); for c in cells {
        match c {
            StoredCell::Inline(d) => encode_inline_datum(d, &mut o), StoredCell::BlobRef(r) => {
                put_tag(&mut o, CELL_JSONB_BLOB_REF).put_u16_le(r.col_id); o.put_u32_le(r.byte_len); o.put_u64_le(r.fingerprint);
            }
        }
    }
    Ok(o.freeze())
}
/// Zero-clone direct inline row encoder when no column requires out-of-line BlobRef or virtual NULL substitution.
pub fn try_encode_row_inline_ref(row: &[Datum]) -> DbResult<Bytes> {
    let count = u16::try_from(row.len()).map_err(|_| {
        DbError::DataOutOfRange(format!("row cell count {} exceeds maximum ({})", row.len(), u16::MAX))
    })?;
    let mut o = BytesMut::with_capacity(2 + row.len() * 12);
    o.put_u16_le(count);
    for d in row {
        encode_inline_datum(d, &mut o);
    }
    Ok(o.freeze())
}

pub const WIRE_QUERY_BIN_CONTENT_TYPE: &str = "application/x-simpledb-bin";
pub const WIRE_QUERY_BIN_CONTENT_TYPE_V3: &str = "application/vnd.simpledb.bin-v3";
pub const WIRE_MULTI_BIN_CONTENT_TYPE_V2: &str = "application/vnd.simpledb.multi-v2";
const WIRE_QUERY_BIN_MAGIC: [u8; 4] = *b"SDB1";
const WIRE_QUERY_BIN_MAGIC_V2: [u8; 4] = *b"SDB2";
pub const WIRE_QUERY_BIN_MAGIC_V3: [u8; 4] = *b"SDB3";
const WIRE_MULTI_BIN_MAGIC_V1: [u8; 4] = *b"SDM1";
pub const WIRE_MULTI_BIN_MAGIC_V2: [u8; 4] = *b"SDM2";

#[derive(Debug, Clone)]
pub struct DecodedBinaryQueryResp {
    pub columns: Vec<crate::ColumnMeta>,
    pub rows: Vec<Vec<Datum>>,
    pub rows_affected: u64,
    pub last_insert_id: Option<u64>,
    pub lsn: u64,
    pub commit_lsn: u64,
    pub new_database: Option<String>,
    pub rows_changed: Option<u64>,
    pub warnings: Vec<crate::SqlWarning>,
    pub tx_committed_implicitly: bool,
}

/// Borrowed per-statement result payload for `SDM2` multi-statement binary framing.
#[derive(Debug, Clone)]
pub struct BinaryMultiSubResp<'a> {
    pub columns: &'a [crate::ColumnMeta],
    pub rows: &'a [Vec<Datum>],
    pub rows_affected: u64,
    pub last_insert_id: Option<u64>,
    pub lsn: u64,
    pub commit_lsn: u64,
    pub new_database: Option<&'a str>,
    pub rows_changed: Option<u64>,
    pub warnings: &'a [crate::SqlWarning],
    pub tx_committed_implicitly: bool,
}

/// Decoded `SDM1`/`SDM2` multi-statement binary response.
#[derive(Debug, Clone)]
pub struct DecodedBinaryMultiResp {
    pub lsn: u64,
    pub commit_lsn: u64,
    pub results: Vec<DecodedBinaryQueryResp>,
}

fn put_wire_str(out: &mut BytesMut, s: &str, msg: &str) -> DbResult<()> {
    let l = u32::try_from(s.len()).map_err(|_| cor(msg))?;
    out.put_u32_le(l);
    out.put_slice(s.as_bytes());
    Ok(())
}

fn encode_binary_query_cols_and_rows(
    out: &mut BytesMut,
    columns: &[crate::ColumnMeta],
    rows: &[Vec<Datum>],
    rich_cols: bool,
) -> DbResult<()> {
    let col_n = u32::try_from(columns.len()).map_err(|_| cor("too many columns"))?;
    out.put_u32_le(col_n);
    for c in columns {
        put_wire_str(out, &c.name, "column name too long")?;
        put_wire_str(out, &c.data_type, "column type too long")?;
        if rich_cols {
            let mask = u8::from(c.table.is_some())
                | (u8::from(c.org_table.is_some()) << 1)
                | (u8::from(c.org_name.is_some()) << 2)
                | (u8::from(c.flags != 0) << 3)
                | (u8::from(c.collation_id != 0) << 4);
            out.put_u8(mask);
            if let Some(ref t) = c.table { put_wire_str(out, t, "column table too long")?; }
            if let Some(ref ot) = c.org_table { put_wire_str(out, ot, "column org_table too long")?; }
            if let Some(ref on) = c.org_name { put_wire_str(out, on, "column org_name too long")?; }
            if c.flags != 0 { out.put_u16_le(c.flags); }
            if c.collation_id != 0 { out.put_u16_le(c.collation_id); }
        }
    }
    let row_n = u32::try_from(rows.len()).map_err(|_| cor("too many rows"))?;
    out.put_u32_le(row_n);
    for row in rows {
        let count = u16::try_from(row.len()).map_err(|_| cor("row column count exceeds u16::MAX"))?;
        let len_pos = out.len();
        out.put_u32_le(0);
        let start = out.len();
        out.put_u16_le(count);
        for d in row {
            encode_inline_datum(d, out);
        }
        let body_len = u32::try_from(out.len() - start).map_err(|_| cor("encoded row exceeds u32::MAX"))?;
        out[len_pos..len_pos + 4].copy_from_slice(&body_len.to_le_bytes());
    }
    Ok(())
}

/// Compact binary `/v1/query` response encoder for internal Proxy <-> Server transport.
/// Uses v2 (`SDB2`) whenever any `ColumnMeta` carries enriched metadata (`table`/`org_table`/
/// `org_name`/`flags`/`collation_id`), and stays v1 (`SDB1`) wire-compatible otherwise.
pub fn encode_binary_query_resp(
    columns: &[crate::ColumnMeta],
    rows: &[Vec<Datum>],
    rows_affected: u64,
    last_insert_id: Option<u64>,
    lsn: u64,
    commit_lsn: u64,
    new_database: Option<&str>,
) -> DbResult<Bytes> {
    let v2 = columns.iter().any(crate::ColumnMeta::has_rich_meta);
    let mut out = BytesMut::with_capacity(64 + columns.len() * if v2 { 40 } else { 24 } + rows.len() * 64);
    out.put_slice(if v2 { &WIRE_QUERY_BIN_MAGIC_V2 } else { &WIRE_QUERY_BIN_MAGIC });
    let flags = u8::from(last_insert_id.is_some()) | (u8::from(new_database.is_some()) << 1);
    out.put_u8(flags);
    out.put_u64_le(lsn);
    out.put_u64_le(commit_lsn);
    out.put_u64_le(rows_affected);
    if let Some(lid) = last_insert_id {
        out.put_u64_le(lid);
    }
    if let Some(db) = new_database {
        put_wire_str(&mut out, db, "database name too long")?;
    }
    encode_binary_query_cols_and_rows(&mut out, columns, rows, v2)?;
    Ok(out.freeze())
}

/// Structured v3 (`SDB3`) binary `/v1/query` response encoder embedding `rows_changed`,
/// arbitrary-size `warnings` (no 8 KiB HTTP header limit), and `tx_committed_implicitly`
/// alongside enriched `ColumnMeta` and inline rows.
#[allow(clippy::too_many_arguments)]
pub fn encode_binary_query_resp_v3(
    columns: &[crate::ColumnMeta],
    rows: &[Vec<Datum>],
    rows_affected: u64,
    last_insert_id: Option<u64>,
    lsn: u64,
    commit_lsn: u64,
    new_database: Option<&str>,
    rows_changed: Option<u64>,
    warnings: &[crate::SqlWarning],
    tx_committed_implicitly: bool,
) -> DbResult<Bytes> {
    let mut out = BytesMut::with_capacity(
        80 + columns.len() * 40 + rows.len() * 64 + warnings.len() * 48,
    );
    out.put_slice(&WIRE_QUERY_BIN_MAGIC_V3);
    let flags = u8::from(last_insert_id.is_some())
        | (u8::from(new_database.is_some()) << 1)
        | (u8::from(rows_changed.is_some()) << 2)
        | (u8::from(tx_committed_implicitly) << 3)
        | (u8::from(!warnings.is_empty()) << 4);
    out.put_u8(flags);
    out.put_u64_le(lsn);
    out.put_u64_le(commit_lsn);
    out.put_u64_le(rows_affected);
    if let Some(lid) = last_insert_id {
        out.put_u64_le(lid);
    }
    if let Some(db) = new_database {
        put_wire_str(&mut out, db, "database name too long")?;
    }
    if let Some(rc) = rows_changed {
        out.put_u64_le(rc);
    }
    if !warnings.is_empty() {
        let wn = u32::try_from(warnings.len()).map_err(|_| cor("too many warnings"))?;
        out.put_u32_le(wn);
        for w in warnings {
            put_wire_str(&mut out, &w.level, "warning level too long")?;
            out.put_u16_le(w.code);
            put_wire_str(&mut out, &w.message, "warning message too long")?;
        }
    }
    encode_binary_query_cols_and_rows(&mut out, columns, rows, true)?;
    Ok(out.freeze())
}

/// Decode `SDB1`, `SDB2`, or `SDB3` binary query response frames seamlessly.
pub fn decode_binary_query_resp(raw: &Bytes) -> DbResult<DecodedBinaryQueryResp> {
    let buf = raw.as_ref();
    let mut pos = 0usize;
    let magic = take(buf, &mut pos, 4)?;
    let version = if magic == WIRE_QUERY_BIN_MAGIC {
        1u8
    } else if magic == WIRE_QUERY_BIN_MAGIC_V2 {
        2u8
    } else if magic == WIRE_QUERY_BIN_MAGIC_V3 {
        3u8
    } else {
        return Err(cor("invalid binary query response magic"));
    };
    let flags = take(buf, &mut pos, 1)?[0];
    let lsn = rd_le!(buf, &mut pos, u64);
    let commit_lsn = rd_le!(buf, &mut pos, u64);
    let rows_affected = rd_le!(buf, &mut pos, u64);
    let last_insert_id = if (flags & 1) != 0 {
        Some(rd_le!(buf, &mut pos, u64))
    } else {
        None
    };
    let new_database = if (flags & 2) != 0 {
        Some(take_s(buf, &mut pos)?.to_owned())
    } else {
        None
    };
    let (rows_changed, tx_committed_implicitly, warnings) = if version >= 3 {
        let rc = if (flags & 4) != 0 {
            Some(rd_le!(buf, &mut pos, u64))
        } else {
            None
        };
        let implicit = (flags & 8) != 0;
        let ws = if (flags & 16) != 0 {
            let wn = rd_le!(buf, &mut pos, u32) as usize;
            let mut out = Vec::with_capacity(wn.min(1024));
            for _ in 0..wn {
                let level = take_s(buf, &mut pos)?.to_owned();
                let code = rd_le!(buf, &mut pos, u16);
                let message = take_s(buf, &mut pos)?.to_owned();
                out.push(crate::SqlWarning { level, code, message });
            }
            out
        } else {
            Vec::new()
        };
        (rc, implicit, ws)
    } else {
        (None, false, Vec::new())
    };
    let rich_cols = version >= 2;
    let col_n = rd_le!(buf, &mut pos, u32) as usize;
    let mut columns = Vec::with_capacity(col_n.min(256));
    for _ in 0..col_n {
        let name = take_s(buf, &mut pos)?.to_owned();
        let data_type = take_s(buf, &mut pos)?.to_owned();
        if rich_cols {
            let mask = take(buf, &mut pos, 1)?[0];
            let table = if (mask & 1) != 0 { Some(take_s(buf, &mut pos)?.to_owned()) } else { None };
            let org_table = if (mask & 2) != 0 { Some(take_s(buf, &mut pos)?.to_owned()) } else { None };
            let org_name = if (mask & 4) != 0 { Some(take_s(buf, &mut pos)?.to_owned()) } else { None };
            let cflags = if (mask & 8) != 0 { rd_le!(buf, &mut pos, u16) } else { 0 };
            let collation_id = if (mask & 16) != 0 { rd_le!(buf, &mut pos, u16) } else { 0 };
            columns.push(crate::ColumnMeta {
                name,
                data_type,
                table,
                org_table,
                org_name,
                flags: cflags,
                collation_id,
            });
        } else {
            columns.push(crate::ColumnMeta::simple(name, data_type));
        }
    }
    let row_n = rd_le!(buf, &mut pos, u32) as usize;
    let mut rows = Vec::with_capacity(row_n.min(4096));
    for _ in 0..row_n {
        let rlen = rd_le!(buf, &mut pos, u32) as usize;
        ensure!(pos.checked_add(rlen).is_some_and(|e| e <= buf.len()) => cor("truncated binary query row"));
        let row_slice = raw.slice(pos..pos + rlen);
        pos += rlen;
        let cell_n = if rlen >= 2 {
            u16::from_le_bytes([row_slice[0], row_slice[1]]) as usize
        } else {
            0
        };
        let mut vals = Vec::with_capacity(cell_n.min(columns.len()).min(rlen));
        let decoded_n = decode_cells_core(&row_slice, Some(&row_slice), None, |_, cell| {
            if let StoredCell::Inline(d) = cell {
                vals.push(d);
            } else {
                vals.push(Datum::Null);
            }
        })?;
        ensure!(decoded_n == columns.len() => cor("binary query row cell count mismatch"));
        rows.push(vals);
    }
    ensure!(pos == buf.len() => cor("trailing bytes in binary query response"));
    Ok(DecodedBinaryQueryResp {
        columns,
        rows,
        rows_affected,
        last_insert_id,
        lsn,
        commit_lsn,
        new_database,
        rows_changed,
        warnings,
        tx_committed_implicitly,
    })
}

/// Decode `SDB3` (or backward-compatible `SDB1`/`SDB2`) binary query response frames.
#[inline]
pub fn decode_binary_query_resp_v3(raw: &Bytes) -> DbResult<DecodedBinaryQueryResp> {
    decode_binary_query_resp(raw)
}

/// Encode multi-statement or `/v1/tx/batch` results using `SDM2` framing, where every
/// sub-result uses `SDB3` so per-statement `rows_changed`, `warnings`, and
/// `tx_committed_implicitly` are preserved losslessly without HTTP header truncation.
pub fn encode_binary_multi_resp_v2(
    results: &[BinaryMultiSubResp<'_>],
    lsn: u64,
    commit_lsn: u64,
) -> DbResult<Bytes> {
    let mut out = BytesMut::with_capacity(32 + results.len() * 96);
    out.put_slice(&WIRE_MULTI_BIN_MAGIC_V2);
    out.put_u64_le(lsn);
    out.put_u64_le(commit_lsn);
    let n = u32::try_from(results.len()).map_err(|_| cor("too many multi-statement results"))?;
    out.put_u32_le(n);
    for r in results {
        let sub_lsn = if r.lsn > 0 { r.lsn } else { lsn };
        let sub = encode_binary_query_resp_v3(
            r.columns,
            r.rows,
            r.rows_affected,
            r.last_insert_id,
            sub_lsn,
            r.commit_lsn,
            r.new_database,
            r.rows_changed,
            r.warnings,
            r.tx_committed_implicitly,
        )?;
        let len = u32::try_from(sub.len()).map_err(|_| cor("binary sub-result exceeds u32"))?;
        out.put_u32_le(len);
        out.put_slice(&sub);
    }
    Ok(out.freeze())
}

/// Decode `SDM2` (or backward-compatible `SDM1`) multi-statement binary responses.
pub fn decode_binary_multi_resp_v2(raw: &Bytes) -> DbResult<DecodedBinaryMultiResp> {
    let buf = raw.as_ref();
    let mut pos = 0usize;
    let magic = take(buf, &mut pos, 4)?;
    if magic != WIRE_MULTI_BIN_MAGIC_V2 && magic != WIRE_MULTI_BIN_MAGIC_V1 {
        return Err(cor("invalid binary multi response magic"));
    }
    let lsn = rd_le!(buf, &mut pos, u64);
    let commit_lsn = rd_le!(buf, &mut pos, u64);
    let count = rd_le!(buf, &mut pos, u32) as usize;
    let mut results = Vec::with_capacity(count.min(256));
    for _ in 0..count {
        let sub_len = rd_le!(buf, &mut pos, u32) as usize;
        ensure!(pos.checked_add(sub_len).is_some_and(|e| e <= buf.len()) => cor("truncated binary multi sub-result"));
        let sub_slice = raw.slice(pos..pos + sub_len);
        pos += sub_len;
        results.push(decode_binary_query_resp(&sub_slice)?);
    }
    ensure!(pos == buf.len() => cor("trailing bytes in binary multi response"));
    Ok(DecodedBinaryMultiResp { lsn, commit_lsn, results })
}
pub fn encode_row_cells(cells: &[StoredCell]) -> Bytes { try_encode_row_cells(cells).expect("row cell count exceeds u16::MAX") }
pub type DecodedRowDatums = (Vec<Datum>, Vec<(usize, BlobRef)>);
fn decode_cells_core(raw: &[u8], owner: Option<&Bytes>, needed: Option<&[bool]>, mut on_cell: impl FnMut(usize, StoredCell)) -> DbResult<usize> {
    let mut pos = 0usize; let count = rd_le!(raw, &mut pos, u16) as usize; let take_b = |pos: &mut usize| -> DbResult<Bytes> {
        let (st, s) = take_lp(raw, pos)?; Ok(owner.map_or_else(|| Bytes::copy_from_slice(s), |b| b.slice(st..st + s.len())))
    }; for idx in 0..count {
        let tag = take(raw, &mut pos, 1)?[0]; if !needed.is_none_or(|m| m.get(idx).copied().unwrap_or(false)) {
            skip_cell(raw, &mut pos, tag)?; on_cell(idx, StoredCell::Inline(Datum::Null)); continue;
        }
        let cell = if tag == CELL_JSONB_BLOB_REF {
            StoredCell::BlobRef(BlobRef {
                col_id: rd_le!(raw, &mut pos, u16), byte_len: rd_le!(raw, &mut pos, u32), fingerprint: rd_le!(raw, &mut pos, u64),
            })
        } else {
            StoredCell::Inline(match tag {
                CELL_NULL => Datum::Null, CELL_BOOL => Datum::Bool(take(raw, &mut pos, 1)?[0] != 0),
                CELL_INT64 => Datum::Int64(rd_le!(raw, &mut pos, i64)), CELL_FLOAT64 => Datum::Float64(rd_le!(raw, &mut pos, f64)),
                CELL_UINT64 => Datum::UInt64(rd_le!(raw, &mut pos, u64)), CELL_DATE => Datum::Date(rd_le!(raw, &mut pos, i32)),
                CELL_TIMESTAMP => Datum::Timestamp(rd_le!(raw, &mut pos, i64)),
                CELL_TIME => Datum::Time(rd_le!(raw, &mut pos, i64)),
                CELL_ENUM => {
                    let (_, p) = take_lp(raw, &mut pos)?; let lbl = p.get(2..).and_then(|s| std::str::from_utf8(s).ok())
                        .ok_or_else(|| cor("invalid ENUM payload"))?;
                    Datum::Enum(u16::from_le_bytes(p[..2].try_into().unwrap()), lbl.into())
                }
                CELL_WIDE_DECIMAL => {
                    let s = take_s(raw, &mut pos).map_err(|_| cor("invalid wide decimal"))?;
                    let digits = s.bytes().filter(u8::is_ascii_digit).count();
                    ensure!(
                        !s.is_empty()
                            && s.len() <= 512
                            && digits > 0
                            && digits <= 65
                            && !s.contains(['e', 'E'])
                            => cor("invalid wide decimal")
                    );
                    Datum::WideDecimal(Box::new(
                        s.parse().map_err(|_| cor("invalid wide decimal"))?,
                    ))
                } CELL_DECIMAL => {
                    let b: [u8; 16] = take(raw, &mut pos, 16)?.try_into().unwrap();
                    let ok = b[0] == 0 && b[1] == 0 && b[2] <= 28 && (b[3] & 0x7f) == 0; ensure!(ok => cor("invalid decimal payload in row"));
                    Datum::Decimal(Decimal::deserialize(b))
                }
                CELL_STRING => Datum::String(take_s(raw, &mut pos)?.into()), CELL_BYTES => Datum::Bytes(take_b(&mut pos)?),
                CELL_JSONB_INLINE => Datum::Jsonb(Jsonb::from_bytes(take_b(&mut pos)?)?),
                o => return Err(DbError::Corruption(format!("unknown row cell tag {o}"))),
            })
        }; on_cell(idx, cell);
    }
    ensure!(pos == raw.len() => cor("trailing bytes in row payload")); Ok(count)
}
#[inline]
pub fn decode_projected_row(
    buf: &Bytes, schema_col_count: usize, proj_cols: &[usize], col_needed: &[bool], is_strictly_ascending: bool,
) -> DbResult<Option<Vec<Datum>>> {
    let cap = if is_strictly_ascending { proj_cols.len() } else { schema_col_count }; let (mut vals, mut hit_blob) = (Vec::with_capacity(cap), false);
    let count = decode_cells_core(buf, Some(buf), Some(col_needed), |idx, c| {
        let need = col_needed.get(idx).copied().unwrap_or(false); match c {
            StoredCell::Inline(d) if !is_strictly_ascending || need => vals.push(d),
            StoredCell::BlobRef(_) => { hit_blob |= need; if !is_strictly_ascending { vals.push(Datum::Null); } }
            _ => {}
        }
    })?; if hit_blob || count < schema_col_count { return Ok(None); }
    if is_strictly_ascending { return Ok((vals.len() == proj_cols.len()).then_some(vals)); }
    Ok(Some(proj_cols.iter().map(|&ci| vals[ci].clone()).collect()))
}
#[inline]
pub fn extract_int_cols_from_row(raw: &[u8], targets: &[usize], max_target: usize, out: &mut [Option<i64>]) -> DbResult<bool> {
    let mut pos = 0usize; let count = rd_le!(raw, &mut pos, u16) as usize;
    // STOR-P1-3: Short legacy rows must fall back to schema-aware decoder.
    if count <= max_target { return Ok(false); }
    out[..targets.len()].fill(None); for idx in 0..max_target.saturating_add(1) {
        let tag = take(raw, &mut pos, 1)?[0]; if !targets.contains(&idx) { skip_cell(raw, &mut pos, tag)?; continue; }
        let val = match tag { CELL_NULL => None, CELL_INT64 => Some(rd_le!(raw, &mut pos, i64)), _ => return Ok(false) };
        for (slot, &t) in targets.iter().enumerate() { if t == idx { out[slot] = val; } }
    }
    Ok(true)
}

/// Compact column-level patch for leader-side atomic Read-Modify-Write updates.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum RowColPatch {
    /// Apply `col = col +/- delta` to a signed integer column with exact domain bounds.
    IntDelta {
        col_idx: u16,
        delta: i64,
        sub: bool,
        min: i64,
        max: i64,
        not_null: bool,
    },
    /// Replace a column with a pre-cast, validated inline `Datum`.
    SetDatum {
        col_idx: u16,
        value: Datum,
    },
}

enum PatchedCell<'a> {
    Initial,
    Null,
    Int64(i64),
    Ref(&'a Datum),
    WideDec(String, &'a Datum),
}

impl<'a> PatchedCell<'a> {
    #[inline]
    fn from_datum(d: &'a Datum) -> Self {
        match d {
            Datum::Null => Self::Null,
            Datum::Int64(v) => Self::Int64(*v),
            Datum::WideDecimal(w) => Self::WideDec(w.to_plain_string(), d),
            other => Self::Ref(other),
        }
    }

    #[inline]
    fn encoded_len(&self, orig_len: usize) -> usize {
        match self {
            Self::Initial => orig_len,
            Self::Null => 1,
            Self::Int64(_) => 9,
            Self::WideDec(s, _) => 5 + s.len(),
            Self::Ref(d) => match d {
                Datum::Null => 1,
                Datum::Bool(_) => 2,
                Datum::Date(_) => 5,
                Datum::Int64(_)
                | Datum::Float64(_)
                | Datum::UInt64(_)
                | Datum::Timestamp(_)
                | Datum::Time(_) => 9,
                Datum::Decimal(_) => 17,
                Datum::String(s) => 5 + s.len(),
                Datum::Bytes(b) => 5 + b.len(),
                Datum::Jsonb(j) => 5 + j.as_bytes().len(),
                Datum::Enum(_, l) => 7 + l.len(),
                Datum::WideDecimal(w) => 5 + w.to_plain_string().len(),
            },
        }
    }

    #[inline]
    fn encode_into(&self, orig: &[u8], out: &mut BytesMut) {
        match self {
            Self::Initial => out.put_slice(orig),
            Self::Null => out.put_u8(CELL_NULL),
            Self::Int64(v) => {
                out.put_u8(CELL_INT64);
                out.put_i64_le(*v);
            }
            Self::WideDec(s, _) => {
                out.put_u8(CELL_WIDE_DECIMAL);
                out.put_u32_le(s.len() as u32);
                out.put_slice(s.as_bytes());
            }
            Self::Ref(d) => encode_inline_datum(d, out),
        }
    }

    #[inline]
    fn write_in_place(&self, dst: &mut [u8]) {
        match self {
            Self::Initial => {}
            Self::Null => dst[0] = CELL_NULL,
            Self::Int64(v) => {
                dst[0] = CELL_INT64;
                dst[1..9].copy_from_slice(&v.to_le_bytes());
            }
            Self::WideDec(s, _) => {
                dst[0] = CELL_WIDE_DECIMAL;
                dst[1..5].copy_from_slice(&(s.len() as u32).to_le_bytes());
                dst[5..].copy_from_slice(s.as_bytes());
            }
            Self::Ref(d) => match d {
                Datum::Null => dst[0] = CELL_NULL,
                Datum::Bool(b) => {
                    dst[0] = CELL_BOOL;
                    dst[1] = u8::from(*b);
                }
                Datum::Int64(i) => {
                    dst[0] = CELL_INT64;
                    dst[1..9].copy_from_slice(&i.to_le_bytes());
                }
                Datum::Float64(f) => {
                    dst[0] = CELL_FLOAT64;
                    dst[1..9].copy_from_slice(&f.to_le_bytes());
                }
                Datum::UInt64(u) => {
                    dst[0] = CELL_UINT64;
                    dst[1..9].copy_from_slice(&u.to_le_bytes());
                }
                Datum::Date(dt) => {
                    dst[0] = CELL_DATE;
                    dst[1..5].copy_from_slice(&dt.to_le_bytes());
                }
                Datum::Timestamp(ts) => {
                    dst[0] = CELL_TIMESTAMP;
                    dst[1..9].copy_from_slice(&ts.to_le_bytes());
                }
                Datum::Time(tm) => {
                    dst[0] = CELL_TIME;
                    dst[1..9].copy_from_slice(&tm.to_le_bytes());
                }
                Datum::Decimal(dec) => {
                    dst[0] = CELL_DECIMAL;
                    dst[1..17].copy_from_slice(&dec.serialize());
                }
                Datum::String(s) => {
                    dst[0] = CELL_STRING;
                    dst[1..5].copy_from_slice(&(s.len() as u32).to_le_bytes());
                    dst[5..].copy_from_slice(s.as_bytes());
                }
                Datum::Bytes(b) => {
                    dst[0] = CELL_BYTES;
                    dst[1..5].copy_from_slice(&(b.len() as u32).to_le_bytes());
                    dst[5..].copy_from_slice(b);
                }
                Datum::Jsonb(j) => {
                    let jb = j.as_bytes();
                    dst[0] = CELL_JSONB_INLINE;
                    dst[1..5].copy_from_slice(&(jb.len() as u32).to_le_bytes());
                    dst[5..].copy_from_slice(jb);
                }
                Datum::Enum(r, l) => {
                    dst[0] = CELL_ENUM;
                    dst[1..5].copy_from_slice(&((2 + l.len()) as u32).to_le_bytes());
                    dst[5..7].copy_from_slice(&r.to_le_bytes());
                    dst[7..].copy_from_slice(l.as_bytes());
                }
                Datum::WideDecimal(w) => {
                    let s = w.to_plain_string();
                    dst[0] = CELL_WIDE_DECIMAL;
                    dst[1..5].copy_from_slice(&(s.len() as u32).to_le_bytes());
                    dst[5..].copy_from_slice(s.as_bytes());
                }
            },
        }
    }
}

struct TouchedCol<'a> {
    col_idx: usize,
    cell_start: usize,
    cell_end: usize,
    orig_tag: u8,
    state: PatchedCell<'a>,
}

fn decode_inline_cell(cell: &[u8]) -> DbResult<Datum> {
    let mut pos = 0usize;
    let tag = take(cell, &mut pos, 1)?[0];
    let datum = match tag {
        CELL_NULL => Datum::Null,
        CELL_BOOL => Datum::Bool(take(cell, &mut pos, 1)?[0] != 0),
        CELL_INT64 => Datum::Int64(rd_le!(cell, &mut pos, i64)),
        CELL_FLOAT64 => Datum::Float64(rd_le!(cell, &mut pos, f64)),
        CELL_UINT64 => Datum::UInt64(rd_le!(cell, &mut pos, u64)),
        CELL_DATE => Datum::Date(rd_le!(cell, &mut pos, i32)),
        CELL_TIMESTAMP => Datum::Timestamp(rd_le!(cell, &mut pos, i64)),
        CELL_TIME => Datum::Time(rd_le!(cell, &mut pos, i64)),
        CELL_ENUM => {
            let (_, p) = take_lp(cell, &mut pos)?;
            let lbl = p
                .get(2..)
                .and_then(|s| std::str::from_utf8(s).ok())
                .ok_or_else(|| cor("invalid ENUM payload"))?;
            Datum::Enum(u16::from_le_bytes(p[..2].try_into().unwrap()), lbl.into())
        }
        CELL_WIDE_DECIMAL => {
            let s = take_s(cell, &mut pos).map_err(|_| cor("invalid wide decimal"))?;
            let digits = s.bytes().filter(u8::is_ascii_digit).count();
            ensure!(
                !s.is_empty()
                    && s.len() <= 512
                    && digits > 0
                    && digits <= 65
                    && !s.contains(['e', 'E'])
                    => cor("invalid wide decimal")
            );
            Datum::WideDecimal(Box::new(s.parse().map_err(|_| cor("invalid wide decimal"))?))
        }
        CELL_DECIMAL => {
            let b: [u8; 16] = take(cell, &mut pos, 16)?.try_into().unwrap();
            let ok = b[0] == 0 && b[1] == 0 && b[2] <= 28 && (b[3] & 0x7f) == 0;
            ensure!(ok => cor("invalid decimal payload in row"));
            Datum::Decimal(Decimal::deserialize(b))
        }
        CELL_STRING => Datum::String(take_s(cell, &mut pos)?.into()),
        CELL_BYTES => {
            let (_, s) = take_lp(cell, &mut pos)?;
            Datum::Bytes(Bytes::copy_from_slice(s))
        }
        CELL_JSONB_INLINE => {
            let (_, s) = take_lp(cell, &mut pos)?;
            Datum::Jsonb(Jsonb::from_bytes(Bytes::copy_from_slice(s))?)
        }
        o => return Err(DbError::Corruption(format!("unknown row cell tag {o}"))),
    };
    ensure!(pos == cell.len() => cor("trailing bytes in row cell"));
    Ok(datum)
}

/// Compare a single touched cell's original raw slice against its patched `PatchedCell` state
/// using exact `Datum::eq` (`cmp_total`) semantics without decoding any untouched columns.
fn touched_cell_changed(orig: &[u8], state: &PatchedCell<'_>) -> DbResult<bool> {
    let orig_tag = orig[0];
    match (state, orig_tag) {
        (PatchedCell::Initial, _) => Ok(false),
        (PatchedCell::Null, CELL_NULL) => Ok(false),
        (PatchedCell::Null, _) | (_, CELL_NULL) => Ok(true),
        (PatchedCell::Int64(v), CELL_INT64) => {
            Ok(i64::from_le_bytes(orig[1..9].try_into().unwrap()) != *v)
        }
        (PatchedCell::Ref(Datum::Bool(b)), CELL_BOOL) => Ok((orig[1] != 0) != *b),
        (PatchedCell::Ref(Datum::UInt64(u)), CELL_UINT64) => {
            Ok(u64::from_le_bytes(orig[1..9].try_into().unwrap()) != *u)
        }
        (PatchedCell::Ref(Datum::Date(d)), CELL_DATE) => {
            Ok(i32::from_le_bytes(orig[1..5].try_into().unwrap()) != *d)
        }
        (PatchedCell::Ref(Datum::Timestamp(ts)), CELL_TIMESTAMP) => {
            Ok(i64::from_le_bytes(orig[1..9].try_into().unwrap()) != *ts)
        }
        (PatchedCell::Ref(Datum::Time(tm)), CELL_TIME) => {
            Ok(i64::from_le_bytes(orig[1..9].try_into().unwrap()) != *tm)
        }
        (PatchedCell::Ref(Datum::String(s)), CELL_STRING) => Ok(&orig[5..] != s.as_bytes()),
        (PatchedCell::Ref(Datum::Bytes(b)), CELL_BYTES) => Ok(&orig[5..] != b.as_ref()),
        (PatchedCell::Ref(Datum::Float64(f)), CELL_FLOAT64) => {
            let old = f64::from_le_bytes(orig[1..9].try_into().unwrap());
            Ok(Datum::Float64(old) != Datum::Float64(*f))
        }
        (PatchedCell::Ref(Datum::Decimal(d)), CELL_DECIMAL) => {
            let b: [u8; 16] = orig[1..17].try_into().unwrap();
            let ok = b[0] == 0 && b[1] == 0 && b[2] <= 28 && (b[3] & 0x7f) == 0;
            ensure!(ok => cor("invalid decimal payload in row"));
            Ok(Datum::Decimal(Decimal::deserialize(b)) != Datum::Decimal(*d))
        }
        (PatchedCell::Ref(Datum::Jsonb(j)), CELL_JSONB_INLINE) => {
            if &orig[5..] == j.as_bytes().as_ref() {
                Ok(false)
            } else {
                let old = Jsonb::from_bytes(Bytes::copy_from_slice(&orig[5..]))?;
                Ok(Datum::Jsonb(old) != Datum::Jsonb(j.clone()))
            }
        }
        (PatchedCell::Ref(Datum::Enum(r, l)), CELL_ENUM) => {
            if orig[5..7] == r.to_le_bytes() && &orig[7..] == l.as_bytes() {
                Ok(false)
            } else {
                Ok(decode_inline_cell(orig)? != Datum::Enum(*r, l.clone()))
            }
        }
        (PatchedCell::WideDec(s, d), CELL_WIDE_DECIMAL) => {
            if &orig[5..] == s.as_bytes() {
                Ok(false)
            } else {
                Ok(&decode_inline_cell(orig)? != *d)
            }
        }
        _ => {
            let old = decode_inline_cell(orig)?;
            Ok(match state {
                PatchedCell::Initial => false,
                PatchedCell::Null => old != Datum::Null,
                PatchedCell::Int64(v) => old != Datum::Int64(*v),
                PatchedCell::WideDec(_, d) | PatchedCell::Ref(d) => &old != *d,
            })
        }
    }
}

/// Apply `patches` directly to an encoded row payload via single-pass raw-byte splicing
/// without decoding untouched columns into `Vec<StoredCell>` / `Vec<Datum>`.
///
/// - When every patched cell retains its exact encoded byte width (e.g. `IntDelta`, fixed-width
///   `SetDatum` overwrites, or same-length `String`/`Bytes`/`Jsonb`), overwrites cells in-place
///   inside a single copy of `raw`.
/// - When any patched cell changes byte width (variable-length `SetDatum`, `NULL <-> non-NULL`,
///   `WideDecimal`, etc.), splices untouched byte spans and newly encoded cells into one
///   exact-capacity `BytesMut`.
/// - Preserves exact MySQL left-to-right sequential evaluation across repeated patches,
///   exact `NotNullViolation`/`DataOutOfRange` errors, untouched `CELL_JSONB_BLOB_REF` spans,
///   and `Ok(None)` fallback for short legacy rows or touched `BlobRef`/unexpected tags.
pub fn patch_encoded_row(raw: &[u8], expected_cols: usize, patches: &[RowColPatch]) -> DbResult<Option<Bytes>> {
    Ok(patch_encoded_row_with_changed(raw, expected_cols, patches)?.map(|(b, _)| b))
}

/// Like [`patch_encoded_row`], and also returns a boolean `changed` matching exact `Datum::eq`
/// (`old_row != new_row`) semantics across all touched cells (handling `-0.0 == 0.0`,
/// `Decimal`/`WideDecimal` scale equivalence, and semantic `Jsonb` equality without decoding
/// untouched columns).
pub fn patch_encoded_row_with_changed(
    raw: &[u8],
    expected_cols: usize,
    patches: &[RowColPatch],
) -> DbResult<Option<(Bytes, bool)>> {
    if patches.is_empty() {
        return Ok(Some((Bytes::copy_from_slice(raw), false)));
    }
    let mut pos = 0usize;
    let count = rd_le!(raw, &mut pos, u16) as usize;
    if count < expected_cols {
        return Ok(None);
    }
    let patch_col = |p: &RowColPatch| -> usize {
        match *p {
            RowColPatch::IntDelta { col_idx, .. } | RowColPatch::SetDatum { col_idx, .. } => {
                col_idx as usize
            }
        }
    };
    let mut touched_indices: Vec<usize> = Vec::with_capacity(patches.len().min(16));
    let mut max_col = 0usize;
    for p in patches {
        let ci = patch_col(p);
        if ci >= count {
            return Ok(None);
        }
        if ci > max_col {
            max_col = ci;
        }
        if !touched_indices.contains(&ci) {
            touched_indices.push(ci);
        }
    }
    touched_indices.sort_unstable();

    // Single forward scan over cell boundaries up to `max_col`: zero decoding of untouched columns.
    let mut touched: Vec<TouchedCol<'_>> = Vec::with_capacity(touched_indices.len());
    let mut ti = 0usize;
    for idx in 0..=max_col {
        let cell_start = pos;
        let tag = take(raw, &mut pos, 1)?[0];
        skip_cell(raw, &mut pos, tag)?;
        if ti < touched_indices.len() && idx == touched_indices[ti] {
            touched.push(TouchedCol {
                col_idx: idx,
                cell_start,
                cell_end: pos,
                orig_tag: tag,
                state: PatchedCell::Initial,
            });
            ti += 1;
        }
    }

    // Apply patches in exact left-to-right sequential order (MySQL UPDATE SET semantics).
    for p in patches {
        let ci = patch_col(p);
        let slot = touched
            .binary_search_by_key(&ci, |t| t.col_idx)
            .expect("touched column must exist");
        let t = &mut touched[slot];
        match p {
            RowColPatch::IntDelta { col_idx, delta, sub, min, max, not_null } => {
                let cur_opt = match &t.state {
                    PatchedCell::Initial => match t.orig_tag {
                        CELL_NULL => None,
                        CELL_INT64 => Some(i64::from_le_bytes(
                            raw[t.cell_start + 1..t.cell_start + 9].try_into().unwrap(),
                        )),
                        _ => return Ok(None),
                    },
                    PatchedCell::Null => None,
                    PatchedCell::Int64(v) => Some(*v),
                    PatchedCell::Ref(Datum::Null) => None,
                    PatchedCell::Ref(Datum::Int64(v)) => Some(*v),
                    PatchedCell::Ref(_) | PatchedCell::WideDec(_, _) => return Ok(None),
                };
                match cur_opt {
                    None => {
                        if *not_null {
                            return Err(DbError::NotNullViolation(format!("col#{col_idx}")));
                        }
                        t.state = PatchedCell::Null;
                    }
                    Some(cur) => {
                        let next = if *sub { cur.checked_sub(*delta) } else { cur.checked_add(*delta) }
                            .filter(|&v| v >= *min && v <= *max)
                            .ok_or_else(|| {
                                DbError::DataOutOfRange(format!("integer out of range at col#{col_idx}"))
                            })?;
                        t.state = PatchedCell::Int64(next);
                    }
                }
            }
            RowColPatch::SetDatum { value, .. } => {
                if t.orig_tag == CELL_JSONB_BLOB_REF {
                    return Ok(None);
                }
                t.state = PatchedCell::from_datum(value);
            }
        }
    }

    // Compute exact semantic `old_row != new_row` across touched cells only.
    let mut any_changed = false;
    for t in &touched {
        if !any_changed && touched_cell_changed(&raw[t.cell_start..t.cell_end], &t.state)? {
            any_changed = true;
        }
    }

    // Fast path A: all touched cells keep identical byte width -> in-place overwrite into 1 copy.
    let mut all_same_size = true;
    let mut total_len = raw.len();
    for t in &touched {
        let old_len = t.cell_end - t.cell_start;
        let new_len = t.state.encoded_len(old_len);
        if new_len != old_len {
            all_same_size = false;
            total_len = total_len - old_len + new_len;
        }
    }
    if all_same_size {
        let mut out = BytesMut::from(raw);
        for t in &touched {
            t.state.write_in_place(&mut out[t.cell_start..t.cell_end]);
        }
        return Ok(Some((out.freeze(), any_changed)));
    }

    // Fast path B: single exact-capacity raw-byte splice without decoding any untouched columns.
    let mut out = BytesMut::with_capacity(total_len);
    let mut cursor = 0usize;
    for t in &touched {
        out.put_slice(&raw[cursor..t.cell_start]);
        t.state.encode_into(&raw[t.cell_start..t.cell_end], &mut out);
        cursor = t.cell_end;
    }
    out.put_slice(&raw[cursor..]);
    debug_assert_eq!(out.len(), total_len);
    Ok(Some((out.freeze(), any_changed)))
}

// ---------------------------------------------------------------------------
// Stage 2: Raw-bytes single-column prefilter (zero-Datum, zero-alloc rejection)
// ---------------------------------------------------------------------------

mod raw_dec_wire {
    use rust_decimal::Decimal;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    pub fn serialize<S: Serializer>(d: &Decimal, s: S) -> Result<S::Ok, S::Error> {
        d.serialize().serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
        let r = <[u8; 16]>::deserialize(d)?;
        if r[0] != 0 || r[1] != 0 || r[2] > 28 || (r[3] & 0x7f) != 0 {
            return Err(serde::de::Error::custom("invalid Decimal wire bytes"));
        }
        Ok(Decimal::deserialize(r))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RawCmpOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl RawCmpOp {
    #[inline]
    pub fn matches_ord(self, ord: Ordering) -> bool {
        match self {
            Self::Eq => ord == Ordering::Equal,
            Self::NotEq => ord != Ordering::Equal,
            Self::Lt => ord == Ordering::Less,
            Self::LtEq => ord != Ordering::Greater,
            Self::Gt => ord == Ordering::Greater,
            Self::GtEq => ord != Ordering::Less,
        }
    }
    #[inline]
    pub fn flip(self) -> Self {
        match self {
            Self::Eq => Self::Eq,
            Self::NotEq => Self::NotEq,
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RawPredCond {
    IsNull,
    IsNotNull,
    BoolEq(bool),
    I64Cmp(RawCmpOp, i64),
    I64Between(i64, i64),
    /// Sorted deduplicated list of `i64` values (binary-searched directly on raw bytes).
    I64In(Vec<i64>),
    DateCmp(RawCmpOp, i32),
    DateBetween(i32, i32),
    TimestampCmp(RawCmpOp, i64),
    DecCmp(RawCmpOp, #[serde(with = "raw_dec_wire")] Decimal),
    DecBetween(
        #[serde(with = "raw_dec_wire")] Decimal,
        #[serde(with = "raw_dec_wire")] Decimal,
    ),
    StrCmp {
        op: RawCmpOp,
        val: String,
        ascii_ci: bool,
        #[serde(default)]
        pad_space: bool,
    },
    StrIn {
        vals: Vec<String>,
        ascii_ci: bool,
        #[serde(default)]
        pad_space: bool,
    },
    StrStartsWith {
        prefix: String,
        ascii_ci: bool,
    },
    StrContains {
        needle: String,
        ascii_ci: bool,
    },
    StrEndsWith {
        suffix: String,
        ascii_ci: bool,
    },
}

impl RawPredCond {
    /// Construct a canonically normalized, sorted, and deduplicated `StrIn` predicate.
    pub fn str_in(vals: Vec<String>, ascii_ci: bool, pad_space: bool) -> Self {
        let mut norm: Vec<String> = vals
            .into_iter()
            .map(|s| {
                let t = if pad_space { s.trim_end_matches(' ') } else { s.as_str() };
                if ascii_ci { t.to_ascii_uppercase() } else { t.to_owned() }
            })
            .collect();
        norm.sort_unstable();
        norm.dedup();
        Self::StrIn { vals: norm, ascii_ci, pad_space }
    }
}

/// Conjunctive single-column predicate evaluated directly on raw encoded row bytes.
///
/// Safety invariant: May ONLY return `false` when the SQL predicate is guaranteed FALSE or UNKNOWN
/// for that row. For any unrecognised cell representation (e.g. `CELL_WIDE_DECIMAL`, non-ASCII
/// under CI collation, or short legacy row), it conservatively returns `true` so the exact SQL
/// evaluator decides.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawColPred {
    pub col_idx: usize,
    pub cond: RawPredCond,
}

#[inline]
fn trim_pad_spaces(mut s: &[u8], pad_space: bool) -> &[u8] {
    if pad_space {
        while s.last() == Some(&b' ') {
            s = &s[..s.len() - 1];
        }
    }
    s
}

#[inline]
fn cmp_ascii_bytes(a: &[u8], b: &[u8], ascii_ci: bool, upper_fold: bool) -> Ordering {
    if !ascii_ci {
        return a.cmp(b);
    }
    if upper_fold {
        for (&x, &y) in a.iter().zip(b.iter()) {
            let ord = x.to_ascii_uppercase().cmp(&y.to_ascii_uppercase());
            if ord != Ordering::Equal {
                return ord;
            }
        }
    } else {
        for (&x, &y) in a.iter().zip(b.iter()) {
            let ord = x.to_ascii_lowercase().cmp(&y.to_ascii_lowercase());
            if ord != Ordering::Equal {
                return ord;
            }
        }
    }
    a.len().cmp(&b.len())
}

#[inline]
fn contains_ascii_ci(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    if needle.len() > haystack.len() {
        return false;
    }
    haystack.windows(needle.len()).any(|w| w.eq_ignore_ascii_case(needle))
}

/// Three-valued outcome of raw-byte prefiltering.
/// - `Reject`: row is provably FALSE or UNKNOWN under the conjunctive predicate.
/// - `ExactMatch`: every predicate was evaluated with exact SQL semantics on a standard non-short row.
/// - `NeedsFallback`: row had a legacy short column count, wide decimal, or non-ASCII CI string and
///   MUST be verified by the full SQL evaluator before being accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RawMatch {
    Reject,
    ExactMatch,
    NeedsFallback,
}

#[inline]
fn read_raw_cell_slice<'a>(raw: &'a [u8], pos: &mut usize, tag: u8) -> DbResult<&'a [u8]> {
    match tag {
        CELL_NULL => Ok(&[]),
        CELL_BOOL => take(raw, pos, 1),
        CELL_DATE => take(raw, pos, 4),
        CELL_INT64 | CELL_UINT64 | CELL_FLOAT64 | CELL_TIMESTAMP | CELL_TIME => take(raw, pos, 8),
        CELL_JSONB_BLOB_REF => take(raw, pos, 14),
        CELL_DECIMAL => take(raw, pos, 16),
        CELL_WIDE_DECIMAL | CELL_ENUM | CELL_STRING | CELL_BYTES | CELL_JSONB_INLINE => {
            let len = rd_le!(raw, pos, u32) as usize;
            take(raw, pos, len)
        }
        o => Err(DbError::Corruption(format!("unknown row cell tag {o}"))),
    }
}

#[inline]
pub fn eval_raw_cell(tag: u8, cell_bytes: &[u8], cond: &RawPredCond) -> RawMatch {
    use RawMatch::{ExactMatch as Yes, NeedsFallback as Fb, Reject as No};
    let b2m = |ok: bool| if ok { Yes } else { No };
    if tag == CELL_NULL {
        return b2m(matches!(cond, RawPredCond::IsNull));
    }
    match cond {
        RawPredCond::IsNull => No,
        RawPredCond::IsNotNull => Yes,
        RawPredCond::BoolEq(want) => match tag {
            CELL_BOOL => b2m((cell_bytes[0] != 0) == *want),
            CELL_INT64 => b2m((i64::from_le_bytes(cell_bytes.try_into().unwrap()) != 0) == *want),
            _ => Fb,
        },
        RawPredCond::I64Cmp(op, rhs) => match tag {
            CELL_INT64 => b2m(op.matches_ord(i64::from_le_bytes(cell_bytes.try_into().unwrap()).cmp(rhs))),
            CELL_UINT64 => {
                let u = u64::from_le_bytes(cell_bytes.try_into().unwrap());
                b2m(op.matches_ord(if *rhs < 0 { Ordering::Greater } else { u.cmp(&(*rhs as u64)) }))
            }
            CELL_DECIMAL => match decode_raw_decimal_parts(cell_bytes.try_into().unwrap()) {
                Some(_) => b2m(op.matches_ord(Decimal::deserialize(cell_bytes.try_into().unwrap()).cmp(&Decimal::from(*rhs)))),
                None => Fb,
            },
            _ => Fb,
        },
        RawPredCond::I64Between(lo, hi) => match tag {
            CELL_INT64 => {
                let v = i64::from_le_bytes(cell_bytes.try_into().unwrap());
                b2m(v >= *lo && v <= *hi)
            }
            CELL_DECIMAL => match decode_raw_decimal_parts(cell_bytes.try_into().unwrap()) {
                Some(_) => {
                    let d = Decimal::deserialize(cell_bytes.try_into().unwrap());
                    b2m(d >= Decimal::from(*lo) && d <= Decimal::from(*hi))
                }
                None => Fb,
            },
            _ => Fb,
        },
        RawPredCond::I64In(sorted) => match tag {
            CELL_INT64 => {
                let v = i64::from_le_bytes(cell_bytes.try_into().unwrap());
                b2m(if sorted.len() <= 8 { sorted.contains(&v) } else { sorted.binary_search(&v).is_ok() })
            }
            _ => Fb,
        },
        RawPredCond::DateCmp(op, rhs) => match tag {
            CELL_DATE => b2m(op.matches_ord(i32::from_le_bytes(cell_bytes.try_into().unwrap()).cmp(rhs))),
            _ => Fb,
        },
        RawPredCond::DateBetween(lo, hi) => match tag {
            CELL_DATE => {
                let v = i32::from_le_bytes(cell_bytes.try_into().unwrap());
                b2m(v >= *lo && v <= *hi)
            }
            _ => Fb,
        },
        RawPredCond::TimestampCmp(op, rhs) => match tag {
            CELL_TIMESTAMP => b2m(op.matches_ord(i64::from_le_bytes(cell_bytes.try_into().unwrap()).cmp(rhs))),
            _ => Fb,
        },
        RawPredCond::DecCmp(op, rhs) => match tag {
            CELL_DECIMAL => match decode_raw_decimal_parts(cell_bytes.try_into().unwrap()) {
                Some(_) => b2m(op.matches_ord(Decimal::deserialize(cell_bytes.try_into().unwrap()).cmp(rhs))),
                None => Fb,
            },
            CELL_INT64 => b2m(op.matches_ord(Decimal::from(i64::from_le_bytes(cell_bytes.try_into().unwrap())).cmp(rhs))),
            _ => Fb,
        },
        RawPredCond::DecBetween(lo, hi) => match tag {
            CELL_DECIMAL => match decode_raw_decimal_parts(cell_bytes.try_into().unwrap()) {
                Some(_) => {
                    let d = Decimal::deserialize(cell_bytes.try_into().unwrap());
                    b2m(d >= *lo && d <= *hi)
                }
                None => Fb,
            },
            CELL_INT64 => {
                let d = Decimal::from(i64::from_le_bytes(cell_bytes.try_into().unwrap()));
                b2m(d >= *lo && d <= *hi)
            }
            _ => Fb,
        },
        RawPredCond::StrCmp { op, val, ascii_ci, pad_space } => match tag {
            CELL_STRING => {
                if *ascii_ci && (!cell_bytes.is_ascii() || !val.is_ascii()) {
                    return Fb;
                }
                let a = trim_pad_spaces(cell_bytes, *pad_space);
                let b = trim_pad_spaces(val.as_bytes(), *pad_space);
                // Control bytes (`< 0x20` or `0x7F`) are primary-ignorable under UCA 9.0.0,
                // so conservatively delegate to the full collation evaluator.
                if *ascii_ci
                    && (a.iter().any(|&x| x < 0x20 || x == 0x7F)
                        || b.iter().any(|&x| x < 0x20 || x == 0x7F))
                {
                    return Fb;
                }
                if matches!(op, RawCmpOp::Eq | RawCmpOp::NotEq) {
                    let eq = if *ascii_ci { a.eq_ignore_ascii_case(b) } else { a == b };
                    return b2m(if *op == RawCmpOp::Eq { eq } else { !eq });
                }
                // Ordering comparisons under CI collations only agree across UCA 9.0.0, general_ci,
                // latin1_*_ci, and ascii_general_ci on pure ASCII alphanumerics (`0-9` < `a-z`);
                // punctuation/symbols differ (e.g. UCA 9.0.0 sorts `{` and `_` before `0` and `a`).
                if *ascii_ci
                    && (!a.iter().all(u8::is_ascii_alphanumeric)
                        || !b.iter().all(u8::is_ascii_alphanumeric))
                {
                    return Fb;
                }
                b2m(op.matches_ord(cmp_ascii_bytes(a, b, *ascii_ci, *pad_space)))
            }
            _ => Fb,
        },
        RawPredCond::StrIn { vals, ascii_ci, pad_space } => match tag {
            CELL_STRING => {
                if *ascii_ci && !cell_bytes.is_ascii() {
                    return Fb;
                }
                let a = trim_pad_spaces(cell_bytes, *pad_space);
                if *ascii_ci && a.iter().any(|&x| x < 0x20 || x == 0x7F) {
                    return Fb;
                }
                // Only use binary search when `vals` satisfies the canonical sorted invariant
                // (never silently miss rows if a caller supplies lowercase- or unsorted `vals`).
                let can_bsearch = vals.len() > 8 && {
                    let first = trim_pad_spaces(vals[0].as_bytes(), *pad_space);
                    let mid = trim_pad_spaces(vals[vals.len() / 2].as_bytes(), *pad_space);
                    let last = trim_pad_spaces(vals[vals.len() - 1].as_bytes(), *pad_space);
                    if *ascii_ci {
                        let no_lower = |s: &[u8]| !s.iter().any(u8::is_ascii_lowercase);
                        no_lower(first) && no_lower(mid) && no_lower(last) && first <= mid && mid <= last
                    } else {
                        first <= mid && mid <= last
                    }
                };
                if can_bsearch {
                    let hit = if *ascii_ci {
                        if vals.iter().any(|v| !v.is_ascii() || v.as_bytes().iter().any(|&x| x < 0x20 || x == 0x7F)) {
                            return Fb;
                        }
                        vals.binary_search_by(|v| {
                            let vb = trim_pad_spaces(v.as_bytes(), *pad_space);
                            vb.iter()
                                .map(u8::to_ascii_uppercase)
                                .cmp(a.iter().map(u8::to_ascii_uppercase))
                        })
                        .is_ok()
                    } else {
                        vals.binary_search_by(|v| trim_pad_spaces(v.as_bytes(), *pad_space).cmp(a))
                            .is_ok()
                    };
                    if hit {
                        return Yes;
                    }
                    // Verify sorted invariant before returning Reject if any edge case could exist.
                    let strictly_sorted = if *ascii_ci {
                        vals.windows(2).all(|w| {
                            let x = trim_pad_spaces(w[0].as_bytes(), *pad_space);
                            let y = trim_pad_spaces(w[1].as_bytes(), *pad_space);
                            x.iter().map(u8::to_ascii_uppercase).cmp(y.iter().map(u8::to_ascii_uppercase)) != Ordering::Greater
                        })
                    } else {
                        vals.windows(2).all(|w| {
                            trim_pad_spaces(w[0].as_bytes(), *pad_space) <= trim_pad_spaces(w[1].as_bytes(), *pad_space)
                        })
                    };
                    if strictly_sorted {
                        return No;
                    }
                }
                for v in vals {
                    let vb = trim_pad_spaces(v.as_bytes(), *pad_space);
                    if *ascii_ci {
                        if !v.is_ascii() || vb.iter().any(|&x| x < 0x20 || x == 0x7F) {
                            return Fb;
                        }
                        if a.eq_ignore_ascii_case(vb) {
                            return Yes;
                        }
                    } else if a == vb {
                        return Yes;
                    }
                }
                No
            }
            _ => Fb,
        },
        RawPredCond::StrStartsWith { prefix, ascii_ci } => match tag {
            CELL_STRING => {
                let pb = prefix.as_bytes();
                if *ascii_ci {
                    if !cell_bytes.is_ascii() || !prefix.is_ascii() {
                        return Fb;
                    }
                    b2m(cell_bytes.len() >= pb.len() && cell_bytes[..pb.len()].eq_ignore_ascii_case(pb))
                } else {
                    b2m(cell_bytes.starts_with(pb))
                }
            }
            _ => Fb,
        },
        RawPredCond::StrContains { needle, ascii_ci } => match tag {
            CELL_STRING => {
                let nb = needle.as_bytes();
                // Bug B3 fix: empty needle (`LIKE '%%'`) matches EVERY non-null string including `""`!
                if nb.is_empty() {
                    return Yes;
                }
                if *ascii_ci {
                    if !cell_bytes.is_ascii() || !needle.is_ascii() {
                        return Fb;
                    }
                    b2m(contains_ascii_ci(cell_bytes, nb))
                } else {
                    b2m(cell_bytes.len() >= nb.len() && cell_bytes.windows(nb.len()).any(|w| w == nb))
                }
            }
            _ => Fb,
        },
        RawPredCond::StrEndsWith { suffix, ascii_ci } => match tag {
            CELL_STRING => {
                let sb = suffix.as_bytes();
                if *ascii_ci {
                    if !cell_bytes.is_ascii() || !suffix.is_ascii() {
                        return Fb;
                    }
                    b2m(cell_bytes.len() >= sb.len() && cell_bytes[cell_bytes.len() - sb.len()..].eq_ignore_ascii_case(sb))
                } else {
                    b2m(cell_bytes.ends_with(sb))
                }
            }
            _ => Fb,
        },
    }
}

/// Evaluate conjunctive `preds` (MUST be sorted ascending by `col_idx`) returning exact 3-state `RawMatch`.
#[inline]
pub fn eval_raw_row_preds_exact(raw: &[u8], preds: &[RawColPred], max_col: usize) -> DbResult<RawMatch> {
    if preds.is_empty() { return Ok(RawMatch::ExactMatch); }
    filter_and_visit_raw_row(raw, preds, &[], max_col, |_, _, _| Ok(true))
}

/// Conservative boolean prefilter over raw row bytes (false ONLY when guaranteed rejected).
#[inline]
pub fn eval_raw_row_preds(raw: &[u8], preds: &[RawColPred], max_col: usize) -> DbResult<bool> {
    Ok(eval_raw_row_preds_exact(raw, preds, max_col)? != RawMatch::Reject)
}

/// Fused single-pass raw prefilter + columnar cell visitor for `ColumnBatch` vectorized decoders.
/// Evaluates `preds` AND visits `needed` columns in ONE forward pass over `raw` (up to `max_col`).
#[inline]
pub fn filter_and_visit_raw_row<F>(
    raw: &[u8],
    preds: &[RawColPred],
    needed: &[bool],
    max_col: usize,
    mut on_cell: F,
) -> DbResult<RawMatch>
where
    F: FnMut(usize, u8, &[u8]) -> DbResult<bool>,
{
    let mut pos = 0usize;
    let count = rd_le!(raw, &mut pos, u16) as usize;
    if count <= max_col { return Ok(RawMatch::NeedsFallback); }
    let (mut pi, n_preds, mut needs_fb) = (0usize, preds.len(), false);
    for idx in 0..=max_col {
        let tag = take(raw, &mut pos, 1)?[0];
        let has_pred = pi < n_preds && preds[pi].col_idx == idx;
        let is_needed = needed.get(idx).copied().unwrap_or(false);
        if !has_pred && !is_needed {
            skip_cell(raw, &mut pos, tag)?;
            continue;
        }
        let cell_bytes = read_raw_cell_slice(raw, &mut pos, tag)?;
        if has_pred {
            while pi < n_preds && preds[pi].col_idx == idx {
                match eval_raw_cell(tag, cell_bytes, &preds[pi].cond) {
                    RawMatch::Reject => return Ok(RawMatch::Reject),
                    RawMatch::NeedsFallback => needs_fb = true,
                    RawMatch::ExactMatch => {}
                }
                pi += 1;
            }
            if pi >= n_preds && needed.is_empty() { break; }
        }
        if is_needed && !needs_fb && (tag == CELL_JSONB_BLOB_REF || !on_cell(idx, tag, cell_bytes)?) {
            needs_fb = true;
        }
    }
    Ok(if needs_fb { RawMatch::NeedsFallback } else { RawMatch::ExactMatch })
}

/// Decode a validated 16-byte `CELL_DECIMAL` payload into `(signed_mantissa_i128, scale)`.
#[inline]
pub fn decode_raw_decimal_parts(b: [u8; 16]) -> Option<(i128, u8)> {
    if b[0] != 0 || b[1] != 0 || b[2] > 28 || (b[3] & 0x7f) != 0 {
        return None;
    }
    let d = Decimal::deserialize(b);
    Some((d.mantissa(), d.scale() as u8))
}

/// Public cell tag constants for raw-bytes columnar decoders in `simpledb-sql` / `simpledb-storage`.
pub mod cell_tags {
    pub const NULL: u8 = super::CELL_NULL;
    pub const BOOL: u8 = super::CELL_BOOL;
    pub const INT64: u8 = super::CELL_INT64;
    pub const FLOAT64: u8 = super::CELL_FLOAT64;
    pub const DECIMAL: u8 = super::CELL_DECIMAL;
    pub const STRING: u8 = super::CELL_STRING;
    pub const BYTES: u8 = super::CELL_BYTES;
    pub const DATE: u8 = super::CELL_DATE;
    pub const TIMESTAMP: u8 = super::CELL_TIMESTAMP;
    pub const TIME: u8 = super::CELL_TIME;
    pub const UINT64: u8 = super::CELL_UINT64;
    pub const ENUM: u8 = super::CELL_ENUM;
}

#[cfg(test)]
mod patch_row_tests {
    use super::*;

    fn decode_inline(raw: &[u8]) -> Vec<Datum> {
        let mut out = Vec::new();
        decode_cells_core(raw, None, None, |_, c| match c {
            StoredCell::Inline(d) => out.push(d),
            StoredCell::BlobRef(_) => panic!("unexpected blob ref"),
        })
        .unwrap();
        out
    }

    #[test]
    fn patch_encoded_row_int_delta_inplace_and_overflow() {
        let row = vec![
            Datum::Int64(42),
            Datum::String("alice".into()),
            Datum::Int64(1000),
            Datum::Null,
        ];
        let encoded = encode_row_inline_datums(&row);
        // Fast in-place IntDelta patch on col 2 (+250)
        let patched = patch_encoded_row(
            &encoded,
            4,
            &[RowColPatch::IntDelta {
                col_idx: 2,
                delta: 250,
                sub: false,
                min: i64::MIN,
                max: i64::MAX,
                not_null: true,
            }],
        )
        .unwrap()
        .expect("should patch in-place");
        assert_eq!(patched.len(), encoded.len());
        assert_eq!(
            decode_inline(&patched),
            vec![
                Datum::Int64(42),
                Datum::String("alice".into()),
                Datum::Int64(1250),
                Datum::Null,
            ]
        );
        // Subtraction delta (-1500)
        let patched2 = patch_encoded_row(
            &patched,
            4,
            &[RowColPatch::IntDelta {
                col_idx: 2,
                delta: 1500,
                sub: true,
                min: i64::MIN,
                max: i64::MAX,
                not_null: true,
            }],
        )
        .unwrap()
        .expect("should patch subtraction delta");
        assert_eq!(decode_inline(&patched2)[2], Datum::Int64(-250));
        // Overflow must return DataOutOfRange error
        let max_row = encode_row_inline_datums(&[Datum::Int64(i64::MAX)]);
        let err = patch_encoded_row(
            &max_row,
            1,
            &[RowColPatch::IntDelta {
                col_idx: 0,
                delta: 1,
                sub: false,
                min: i64::MIN,
                max: i64::MAX,
                not_null: true,
            }],
        );
        assert!(matches!(err, Err(DbError::DataOutOfRange(_))));
        // NULL + delta stays NULL when nullable, rejects with NotNullViolation when not_null
        let null_patched = patch_encoded_row(
            &encoded,
            4,
            &[RowColPatch::IntDelta {
                col_idx: 3,
                delta: 10,
                sub: false,
                min: i64::MIN,
                max: i64::MAX,
                not_null: false,
            }],
        )
        .unwrap()
        .expect("null delta keeps null");
        assert_eq!(decode_inline(&null_patched)[3], Datum::Null);
        let nn_err = patch_encoded_row(
            &encoded,
            4,
            &[RowColPatch::IntDelta {
                col_idx: 3,
                delta: 10,
                sub: false,
                min: i64::MIN,
                max: i64::MAX,
                not_null: true,
            }],
        );
        assert!(matches!(nn_err, Err(DbError::NotNullViolation(_))));
    }

    #[test]
    fn patch_encoded_row_set_datum_and_legacy_fallback() {
        let row = vec![
            Datum::Int64(7),
            Datum::String("short".into()),
            Datum::Int64(99),
        ];
        let encoded = encode_row_inline_datums(&row);
        let patched = patch_encoded_row(
            &encoded,
            3,
            &[
                RowColPatch::SetDatum {
                    col_idx: 1,
                    value: Datum::String("much_longer_payload".into()),
                },
                RowColPatch::IntDelta {
                    col_idx: 2,
                    delta: 9,
                    sub: true,
                    min: i64::MIN,
                    max: i64::MAX,
                    not_null: true,
                },
            ],
        )
        .unwrap()
        .expect("should rebuild row with SetDatum + IntDelta");
        assert_eq!(
            decode_inline(&patched),
            vec![
                Datum::Int64(7),
                Datum::String("much_longer_payload".into()),
                Datum::Int64(90),
            ]
        );
        // Legacy short row (count < expected_cols) cleanly returns Ok(None) for fallback
        let fallback = patch_encoded_row(
            &encoded,
            5,
            &[RowColPatch::IntDelta {
                col_idx: 2,
                delta: 1,
                sub: false,
                min: i64::MIN,
                max: i64::MAX,
                not_null: false,
            }],
        )
        .unwrap();
        assert!(fallback.is_none());
    }

    #[test]
    fn binary_query_resp_roundtrips_all_datum_variants() {
        let cols = vec![
            crate::ColumnMeta::simple("id", "BIGINT"),
            crate::ColumnMeta::simple("name", "VARCHAR(32)"),
            crate::ColumnMeta::simple("meta", "JSON"),
        ];
        let jb = Jsonb::from_json_str(r#"{"city":"tokyo","v":24}"#).unwrap();
        let rows = vec![
            vec![Datum::Int64(42), Datum::String("hello".into()), Datum::Jsonb(jb)],
            vec![Datum::Null, Datum::Bool(true), Datum::Bytes(Bytes::from_static(b"abc"))],
            vec![Datum::UInt64(99), Datum::Float64(3.25), Datum::Date(19700)],
            vec![Datum::Timestamp(1_700_000_000_000_000), Datum::Decimal(Decimal::new(1234, 2)), Datum::Enum(1, "pro".into())],
            vec![Datum::Time(-36_000_000_000), Datum::Time(72_000_000_000), Datum::Time(360_000_000_000)],
        ];
        let raw = encode_binary_query_resp(&cols, &rows, 4, Some(77), 12345, 0, Some("bench")).unwrap();
        assert_eq!(&raw[..4], b"SDB1");
        let dec = decode_binary_query_resp(&raw).unwrap();
        assert_eq!(dec.columns.len(), 3);
        assert_eq!(dec.columns[1].name, "name");
        assert_eq!(dec.rows, rows);
        assert_eq!(dec.rows_affected, 4);
        assert_eq!(dec.last_insert_id, Some(77));
        assert_eq!(dec.lsn, 12345);
        assert_eq!(dec.commit_lsn, 0);
        assert_eq!(dec.new_database.as_deref(), Some("bench"));

        // Enriched ColumnMeta triggers v2 (`SDB2`) and round-trips all metadata losslessly.
        let rich_cols = vec![
            crate::ColumnMeta {
                name: "user_id".into(),
                data_type: "BIGINT".into(),
                table: Some("u".into()),
                org_table: Some("users".into()),
                org_name: Some("id".into()),
                flags: crate::ColumnFlags::NOT_NULL | crate::ColumnFlags::PRI_KEY | crate::ColumnFlags::AUTO_INCREMENT,
                collation_id: 63,
            },
            crate::ColumnMeta {
                name: "email".into(),
                data_type: "VARCHAR(128)".into(),
                table: Some("u".into()),
                org_table: Some("users".into()),
                org_name: Some("email".into()),
                flags: crate::ColumnFlags::NOT_NULL | crate::ColumnFlags::UNIQUE_KEY,
                collation_id: crate::Collation::Utf8mb4GeneralCi.id(),
            },
            crate::ColumnMeta::simple("meta", "JSON"),
        ];
        let raw_v2 = encode_binary_query_resp(&rich_cols, &rows, 1, None, 99, 100, None).unwrap();
        assert_eq!(&raw_v2[..4], b"SDB2");
        let dec_v2 = decode_binary_query_resp(&raw_v2).unwrap();
        assert_eq!(dec_v2.columns, rich_cols);
        assert_eq!(dec_v2.rows, rows);
    }

    #[test]
    fn btree_local_index_pk_extraction_and_eq_prefix_detection() {
        let pk = encode_pk_suffix(&[Datum::Int64(123_456)]);
        // Single-column VARCHAR ASC
        let k1 = encode_index_key_ordered(1, 7, 2, &[Datum::String("Tokyo".into())], &[false], Some(&pk));
        assert_eq!(extract_pk_from_btree_index_key(&k1, 1, &[false]).unwrap(), pk.as_ref());
        // Exact equality prefix [pfx+val, prefix_end)
        let mut s1 = BytesMut::new();
        s1.extend_from_slice(&encode_index_prefix(1, 7, 2));
        encode_datum_memcomparable(&Datum::String("Tokyo".into()), &mut s1);
        let s1 = s1.freeze();
        let e1 = prefix_end(&s1).unwrap();
        assert!(is_exact_btree_index_eq_prefix(&s1, &e1, 1, &[false]));
        // Range end != prefix_end -> false
        assert!(!is_exact_btree_index_eq_prefix(&s1, &k1, 1, &[false]));
        // Composite (VARCHAR DESC, BIGINT ASC, NULL)
        let vals = [Datum::String("Osaka".into()), Datum::Int64(-99), Datum::Null];
        let desc = [true, false, false];
        let k2 = encode_index_key_ordered(1, 7, 3, &vals, &desc, Some(&pk));
        assert_eq!(extract_pk_from_btree_index_key(&k2, 3, &desc).unwrap(), pk.as_ref());
        // Partial prefix (only 1 of 3 columns) -> not exact full equality prefix
        let mut partial = BytesMut::new();
        partial.extend_from_slice(&encode_index_prefix(1, 7, 3));
        encode_datum_memcomparable_desc(&Datum::String("Osaka".into()), &mut partial);
        let partial = partial.freeze();
        let pe = prefix_end(&partial).unwrap();
        assert!(!is_exact_btree_index_eq_prefix(&partial, &pe, 3, &desc));
        // Full composite equality prefix -> true
        let full = encode_index_key_ordered(1, 7, 3, &vals, &desc, None);
        let fe = prefix_end(&full).unwrap();
        assert!(is_exact_btree_index_eq_prefix(&full, &fe, 3, &desc));
    }

    #[test]
    fn unique_btree_col_extraction_asc_desc_collation_nulls_and_inverted_pk() {
        let pk = encode_pk_suffix(&[Datum::Int64(9001), Datum::String("k".into())]);
        let uca = crate::collation::normalize_str_datum("Tokyo", crate::Collation::Utf8mb4GeneralCi);
        let wide = Datum::WideDecimal(Box::new(
            "123456789012345678901234567890.123456789".parse().unwrap(),
        ));
        let vals = vec![
            Datum::String("alice@example.com".into()),
            Datum::Int64(-42),
            uca.clone(),
            Datum::Timestamp(1_700_000_000_123_456),
            wide.clone(),
            Datum::Enum(2, "pro".into()),
        ];
        let desc = [true, false, true, false, true, false];
        // Standard UNIQUE key (no trailing PK)
        let uq_key = encode_index_key_ordered(9, 44, 5, &vals, &desc, None);
        let (extracted, trailing) =
            extract_btree_index_key_cols(&uq_key, vals.len(), &desc, &[2, 1, 5, 0]).unwrap();
        assert!(trailing.is_empty());
        assert_eq!(extracted, vec![uca.clone(), Datum::Int64(-42), Datum::Enum(2, "pro".into()), Datum::String("alice@example.com".into())]);

        // Prefix extraction stops at prefix_cols and returns exact byte offset before remaining cols
        let (pfx_vals, rem) = extract_btree_index_prefix_cols(&uq_key, 3, &desc, &[2, 1]).unwrap();
        assert_eq!(pfx_vals, vec![uca.clone(), Datum::Int64(-42)]);
        assert!(!rem.is_empty());
        let cut = uq_key.len() - rem.len();
        let exact_3_pfx = encode_index_key_ordered(9, 44, 5, &vals[..3], &desc[..3], None);
        assert_eq!(&uq_key[..cut], exact_3_pfx.as_ref());

        // UNIQUE key with NULLs + trailing PK
        let null_vals = vec![Datum::Null, Datum::Int64(77), Datum::Null];
        let null_desc = [true, false, false];
        let null_key = encode_index_key_ordered(9, 44, 5, &null_vals, &null_desc, Some(&pk));
        let (nv, tr) = extract_btree_index_key_cols(&null_key, 3, &null_desc, &[1, 0]).unwrap();
        assert_eq!(nv, vec![Datum::Int64(77), Datum::Null]);
        assert_eq!(tr, pk.as_ref());

        // Error cases: wrong tag, short key, slot out of bounds
        let row_key = encode_row_key(9, 44, &[Datum::Int64(1)]);
        assert!(extract_btree_index_key_cols(&row_key, 1, &[], &[0]).is_err());
        assert!(extract_btree_index_key_cols(&uq_key, vals.len(), &desc, &[99]).is_err());
        assert!(extract_btree_index_key_cols(&uq_key[..10], 1, &[], &[0]).is_err());

        // Local JSON Inverted index PK extraction across ALL CanonicalJsonVal variants
        let json_vals = vec![
            CanonicalJsonVal::Null,
            CanonicalJsonVal::Bool(false),
            CanonicalJsonVal::Bool(true),
            CanonicalJsonVal::from_i64(0),
            CanonicalJsonVal::from_i64(-9_876_543_210),
            CanonicalJsonVal::from_i64(9_876_543_210),
            CanonicalJsonVal::number(std::f64::consts::PI),
            CanonicalJsonVal::number(1e250),
            CanonicalJsonVal::number(-1e250),
            CanonicalJsonVal::number(1e-250),
            CanonicalJsonVal::number(-1e-250),
            CanonicalJsonVal::String(String::new()),
            CanonicalJsonVal::String("short".into()),
            CanonicalJsonVal::String("multi-chunk-utf8-東京-payload-0123456789".into()),
            CanonicalJsonVal::Container,
        ];
        for (i, jv) in json_vals.iter().enumerate() {
            let ik = encode_inverted_index_key(9, 44, 8, (i as u32) + 1, jv, &pk);
            assert_eq!(
                extract_pk_from_inverted_index_key(&ik).unwrap(),
                pk.as_ref(),
                "failed inverted PK extraction for variant #{i}: {jv:?}"
            );
            let vp = encode_inverted_val_prefix(9, 44, 8, (i as u32) + 1, jv);
            let ve = prefix_end(&vp).unwrap();
            assert!(is_exact_inverted_val_eq_prefix(&vp, &ve));
            assert!(!is_exact_inverted_val_eq_prefix(&ik, &ve));
        }
        // Wrong tag / truncated inverted key must fail
        assert!(extract_pk_from_inverted_index_key(&uq_key).is_err());
        assert!(extract_pk_from_inverted_index_key(&row_key).is_err());
        assert!(extract_pk_from_inverted_index_key(&[0u8; 20]).is_err());
        assert!(!is_exact_inverted_val_eq_prefix(&uq_key, &prefix_end(&uq_key).unwrap()));
    }

    #[test]
    fn patch_encoded_row_exhaustive_all_datum_types_splicing_and_blob_ref() {
        let wide1 = Datum::WideDecimal(Box::new("999999999999999999999999999999.0001".parse().unwrap()));
        let wide2 = Datum::WideDecimal(Box::new("-12345678901234567890123456789012345.99".parse().unwrap()));
        let jb1 = Datum::Jsonb(Jsonb::from_json_str(r#"{"a":1,"b":"x"}"#).unwrap());
        let jb2 = Datum::Jsonb(Jsonb::from_json_str(r#"{"a":2,"b":"longer_json_val","arr":[1,2,3]}"#).unwrap());
        let cells = vec![
            StoredCell::Inline(Datum::Int64(10)),
            StoredCell::Inline(Datum::UInt64(20)),
            StoredCell::Inline(Datum::Float64(1.5)),
            StoredCell::Inline(Datum::Bool(false)),
            StoredCell::Inline(Datum::Date(19_000)),
            StoredCell::Inline(Datum::Timestamp(1_700_000_000_000_000)),
            StoredCell::Inline(Datum::Time(3_600_000_000)),
            StoredCell::Inline(Datum::Decimal(Decimal::new(12345, 2))),
            StoredCell::Inline(Datum::String("pending".into())),
            StoredCell::Inline(Datum::Bytes(Bytes::from_static(b"abcd"))),
            StoredCell::Inline(jb1),
            StoredCell::Inline(Datum::Enum(1, "free".into())),
            StoredCell::Inline(wide1),
            StoredCell::Inline(Datum::Null),
            StoredCell::BlobRef(BlobRef { col_id: 15, byte_len: 8192, fingerprint: 0xdead_beef }),
        ];
        let raw = try_encode_row_cells(&cells).unwrap();

        let ref_apply = |orig: &[StoredCell], patches: &[RowColPatch]| -> Bytes {
            let mut c = orig.to_vec();
            for p in patches {
                match p {
                    RowColPatch::IntDelta { col_idx, delta, sub, .. } => {
                        if let StoredCell::Inline(Datum::Int64(v)) = c[*col_idx as usize] {
                            c[*col_idx as usize] = StoredCell::Inline(Datum::Int64(
                                if *sub { v - *delta } else { v + *delta },
                            ));
                        }
                    }
                    RowColPatch::SetDatum { col_idx, value } => {
                        c[*col_idx as usize] = StoredCell::Inline(value.clone());
                    }
                }
            }
            try_encode_row_cells(&c).unwrap()
        };

        // 1. Same-size in-place overwrites across fixed-width + same-length varlen types
        let same_size_patches = vec![
            RowColPatch::IntDelta { col_idx: 0, delta: 5, sub: false, min: i64::MIN, max: i64::MAX, not_null: true },
            RowColPatch::SetDatum { col_idx: 1, value: Datum::UInt64(999) },
            RowColPatch::SetDatum { col_idx: 2, value: Datum::Float64(-42.25) },
            RowColPatch::SetDatum { col_idx: 3, value: Datum::Bool(true) },
            RowColPatch::SetDatum { col_idx: 4, value: Datum::Date(20_000) },
            RowColPatch::SetDatum { col_idx: 5, value: Datum::Timestamp(1_800_000_000_000_000) },
            RowColPatch::SetDatum { col_idx: 6, value: Datum::Time(-7_200_000_000) },
            RowColPatch::SetDatum { col_idx: 7, value: Datum::Decimal(Decimal::new(-98765, 3)) },
            RowColPatch::SetDatum { col_idx: 8, value: Datum::String("shipped".into()) }, // 7 bytes == 7 bytes
            RowColPatch::SetDatum { col_idx: 9, value: Datum::Bytes(Bytes::from_static(b"WXYZ")) }, // 4 == 4
            RowColPatch::SetDatum { col_idx: 11, value: Datum::Enum(2, "paid".into()) }, // 4 == 4
            RowColPatch::SetDatum { col_idx: 13, value: Datum::Null },
        ];
        let p1 = patch_encoded_row(&raw, cells.len(), &same_size_patches).unwrap().unwrap();
        assert_eq!(p1.len(), raw.len(), "same-size patches must preserve exact length");
        assert_eq!(p1, ref_apply(&cells, &same_size_patches));

        // 2. Variable-length grow/shrink + NULL <-> non-NULL + WideDecimal + Jsonb + untouched BlobRef
        let varlen_patches = vec![
            RowColPatch::SetDatum { col_idx: 8, value: Datum::String("a_much_longer_status_string_🚀".into()) },
            RowColPatch::SetDatum { col_idx: 9, value: Datum::Null }, // non-NULL -> NULL
            RowColPatch::SetDatum { col_idx: 10, value: jb2 },
            RowColPatch::SetDatum { col_idx: 11, value: Datum::Enum(3, "enterprise".into()) },
            RowColPatch::SetDatum { col_idx: 12, value: wide2 },
            RowColPatch::SetDatum { col_idx: 13, value: Datum::String("was_null_now_string".into()) }, // NULL -> non-NULL
            // Repeated sequential patches on col 0: SetDatum(100) then IntDelta(-35) => 65
            RowColPatch::SetDatum { col_idx: 0, value: Datum::Int64(100) },
            RowColPatch::IntDelta { col_idx: 0, delta: 35, sub: true, min: i64::MIN, max: i64::MAX, not_null: true },
        ];
        let p2 = patch_encoded_row(&raw, cells.len(), &varlen_patches).unwrap().unwrap();
        assert_eq!(p2, ref_apply(&cells, &varlen_patches));
        // Untouched BlobRef at col 14 must be preserved verbatim
        let dec2 = decode_row_cells(&p2).unwrap();
        assert!(matches!(
            dec2[14],
            StoredCell::BlobRef(BlobRef { col_id: 15, byte_len: 8192, fingerprint: 0xdead_beef })
        ));

        // 3. Touching BlobRef at col 14 MUST return Ok(None) for schema-aware fallback
        let blob_touch = vec![RowColPatch::SetDatum { col_idx: 14, value: Datum::Null }];
        assert!(patch_encoded_row(&raw, cells.len(), &blob_touch).unwrap().is_none());

        // 4. SetDatum(Null) then IntDelta(not_null: true) MUST return NotNullViolation
        let set_null_then_delta = vec![
            RowColPatch::SetDatum { col_idx: 0, value: Datum::Null },
            RowColPatch::IntDelta { col_idx: 0, delta: 1, sub: false, min: i64::MIN, max: i64::MAX, not_null: true },
        ];
        assert!(matches!(
            patch_encoded_row(&raw, cells.len(), &set_null_then_delta),
            Err(DbError::NotNullViolation(_))
        ));

        // 5. Semantic `changed` detection matches `Datum::eq` (no false positive on -0.0==0.0,
        //    Decimal/WideDecimal scale differences, or semantic Jsonb 1 == 1.0)
        let sem_cells = vec![
            StoredCell::Inline(Datum::Float64(-0.0)),
            StoredCell::Inline(Datum::Decimal(Decimal::new(10, 1))), // 1.0
            StoredCell::Inline(Datum::WideDecimal(Box::new("100000000000000000000000000000.0".parse().unwrap()))),
            StoredCell::Inline(Datum::Jsonb(Jsonb::from_json_str("1").unwrap())),
        ];
        let sem_raw = try_encode_row_cells(&sem_cells).unwrap();
        let noop_sem = vec![
            RowColPatch::SetDatum { col_idx: 0, value: Datum::Float64(0.0) },
            RowColPatch::SetDatum { col_idx: 1, value: Datum::Decimal(Decimal::new(100, 2)) }, // 1.00
            RowColPatch::SetDatum { col_idx: 2, value: Datum::WideDecimal(Box::new("100000000000000000000000000000.00".parse().unwrap())) },
            RowColPatch::SetDatum { col_idx: 3, value: Datum::Jsonb(Jsonb::from_json_str("1.0").unwrap()) },
        ];
        let (sem_bytes, sem_changed) =
            patch_encoded_row_with_changed(&sem_raw, sem_cells.len(), &noop_sem).unwrap().unwrap();
        assert_ne!(sem_bytes.as_ref(), sem_raw.as_ref(), "raw bytes differ across representations");
        assert!(!sem_changed, "semantically equal Datum representations must report changed=false");
        assert_eq!(sem_bytes, ref_apply(&sem_cells, &noop_sem));

        let real_sem = vec![RowColPatch::SetDatum { col_idx: 1, value: Datum::Decimal(Decimal::new(105, 2)) }];
        let (_, real_changed) =
            patch_encoded_row_with_changed(&sem_raw, sem_cells.len(), &real_sem).unwrap().unwrap();
        assert!(real_changed);
    }
}
