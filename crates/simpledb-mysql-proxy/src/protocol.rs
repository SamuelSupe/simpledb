use crate::config::{ProxyError as E, ProxyResult as Res, ensure, normalize_sql_state};
use crate::upstream::UpstreamQueryResult as UpRes;
use bigdecimal::BigDecimal;
use bytes::{BufMut, Bytes, BytesMut};
use chrono::{DateTime, Datelike, NaiveDate, Timelike, Utc};
use simpledb_common::{
    ColumnMeta as Meta, Datum as D, MAX_TIME_US, TimeZoneSpec, types::parse_timestamp_str,
};
use std::{collections::HashMap, fmt::Write as _, io::ErrorKind, time::Duration};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub mod packet {
    pub use super::{
        PacketIo, put_lenenc_bytes, put_lenenc_int, put_lenenc_str, read_lenenc_bytes,
        read_lenenc_int, read_nul_bytes,
    };
}
pub mod resultset {
    pub use super::{
        WireOpts, decode_binary_params, decode_binary_params_with_tz, write_binary_resultset,
        write_text_resultset,
    };
}

pub const CLIENT_LONG_PASSWORD: u32 = 0x0000_0001;
pub const CLIENT_FOUND_ROWS: u32 = 0x0000_0002;
pub const CLIENT_LONG_FLAG: u32 = 0x0000_0004;
pub const CLIENT_CONNECT_WITH_DB: u32 = 0x0000_0008;
pub const CLIENT_LOCAL_FILES: u32 = 0x0000_0080;
pub const CLIENT_PROTOCOL_41: u32 = 0x0000_0200;
pub const CLIENT_SSL: u32 = 0x0000_0800;
pub const CLIENT_TRANSACTIONS: u32 = 0x0000_2000;
pub const CLIENT_SECURE_CONNECTION: u32 = 0x0000_8000;
pub const CLIENT_MULTI_STATEMENTS: u32 = 0x0001_0000;
pub const CLIENT_MULTI_RESULTS: u32 = 0x0002_0000;
pub const CLIENT_PLUGIN_AUTH: u32 = 0x0008_0000;
pub const CLIENT_CONNECT_ATTRS: u32 = 0x0010_0000;
pub const CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA: u32 = 0x0020_0000;
pub const CLIENT_SESSION_TRACK: u32 = 0x0080_0000;
pub const CLIENT_DEPRECATE_EOF: u32 = 0x0100_0000;

pub const SERVER_STATUS_IN_TRANS: u16 = 0x0001;
pub const SERVER_STATUS_AUTOCOMMIT: u16 = 0x0002;
pub const SERVER_MORE_RESULTS_EXISTS: u16 = 0x0008;
pub const SERVER_STATUS_CURSOR_EXISTS: u16 = 0x0040;
pub const SERVER_STATUS_LAST_ROW_SENT: u16 = 0x0080;
pub const SERVER_STATUS_NO_BACKSLASH_ESCAPES: u16 = 0x0200;
pub const SERVER_STATUS_IN_TRANS_READONLY: u16 = 0x2000;
pub const SERVER_SESSION_STATE_CHANGED: u16 = 0x4000;
pub const SESSION_TRACK_SCHEMA: u8 = 0x01;

pub const COM_QUIT: u8 = 0x01;
pub const COM_INIT_DB: u8 = 0x02;
pub const COM_QUERY: u8 = 0x03;
pub const COM_FIELD_LIST: u8 = 0x04;
pub const COM_STATISTICS: u8 = 0x09;
pub const COM_PROCESS_KILL: u8 = 0x0C;
pub const COM_PING: u8 = 0x0E;
pub const COM_CHANGE_USER: u8 = 0x11;
pub const COM_STMT_PREPARE: u8 = 0x16;
pub const COM_STMT_EXECUTE: u8 = 0x17;
pub const COM_STMT_SEND_LONG_DATA: u8 = 0x18;
pub const COM_STMT_CLOSE: u8 = 0x19;
pub const COM_STMT_RESET: u8 = 0x1A;
pub const COM_SET_OPTION: u8 = 0x1B;
pub const COM_STMT_FETCH: u8 = 0x1C;
pub const COM_RESET_CONNECTION: u8 = 0x1F;

pub const CURSOR_TYPE_NO_CURSOR: u8 = 0x00;
pub const CURSOR_TYPE_READ_ONLY: u8 = 0x01;

pub const CHARSET_UTF8MB4_GENERAL_CI: u16 = 45;

pub const MYSQL_TYPE_TINY: u8 = 0x01;
pub const MYSQL_TYPE_SHORT: u8 = 0x02;
pub const MYSQL_TYPE_LONG: u8 = 0x03;
pub const MYSQL_TYPE_FLOAT: u8 = 0x04;
pub const MYSQL_TYPE_DOUBLE: u8 = 0x05;
pub const MYSQL_TYPE_NULL: u8 = 0x06;
pub const MYSQL_TYPE_TIMESTAMP: u8 = 0x07;
pub const MYSQL_TYPE_LONGLONG: u8 = 0x08;
pub const MYSQL_TYPE_INT24: u8 = 0x09;
pub const MYSQL_TYPE_DATE: u8 = 0x0A;
pub const MYSQL_TYPE_TIME: u8 = 0x0B;
pub const MYSQL_TYPE_DATETIME: u8 = 0x0C;
pub const MYSQL_TYPE_YEAR: u8 = 0x0D;
pub const MYSQL_TYPE_BIT: u8 = 0x10;
pub const MYSQL_TYPE_JSON: u8 = 0xF5;
pub const MYSQL_TYPE_NEWDECIMAL: u8 = 0xF6;
pub const MYSQL_TYPE_BLOB: u8 = 0xFC;
pub const MYSQL_TYPE_VAR_STRING: u8 = 0xFD;
pub const MYSQL_TYPE_STRING: u8 = 0xFE;

pub const NOT_NULL_FLAG: u16 = 0x0001;
pub const PRI_KEY_FLAG: u16 = 0x0002;
pub const UNIQUE_KEY_FLAG: u16 = 0x0004;
pub const MULTIPLE_KEY_FLAG: u16 = 0x0008;
pub const BLOB_FLAG: u16 = 0x0010;
pub const UNSIGNED_FLAG: u16 = 0x0020;
pub const ZEROFILL_FLAG: u16 = 0x0040;
pub const BINARY_FLAG: u16 = 0x0080;
pub const ENUM_FLAG: u16 = 0x0100;
pub const AUTO_INCREMENT_FLAG: u16 = 0x0200;
pub const TIMESTAMP_FLAG: u16 = 0x0400;
pub const SET_FLAG: u16 = 0x0800;
pub const NUM_FLAG: u16 = 0x8000;
pub const MAX_FRAME_PAYLOAD: usize = 0x00FF_FFFF;

pub type ColTy = (u8, u16, u32, u8);
type Row = Vec<D>;
pub type UpOut = (u64, Option<u64>, Option<String>, i64);
#[derive(Clone, Copy)]
pub struct WireOpts(pub u32, pub u16, pub bool, pub bool);
impl WireOpts {
    pub fn eff(self) -> u16 {
        self.1 | (u16::from(self.3) * SERVER_MORE_RESULTS_EXISTS)
    }
}

pub struct WireBuf {
    pub buf: BytesMut,
    pub seq: u8,
    pub tz: TimeZoneSpec,
    pub from_binary_wire: bool,
    sc: String,
    hex: Vec<u8>,
    defs: Vec<ColTy>,
}
impl Default for WireBuf {
    fn default() -> Self {
        Self {
            buf: BytesMut::with_capacity(16_384),
            seq: 0,
            tz: TimeZoneSpec::Utc,
            from_binary_wire: false,
            sc: String::new(),
            hex: Vec::new(),
            defs: Vec::new(),
        }
    }
}
impl WireBuf {
    pub fn frame(&mut self, p: &[u8]) {
        let mut off = 0;
        loop {
            let n = (p.len() - off).min(MAX_FRAME_PAYLOAD);
            self.buf.reserve(4 + n);
            let h = [n as u8, (n >> 8) as u8, (n >> 16) as u8, self.seq];
            self.buf.put_slice(&h);
            self.seq = self.seq.wrapping_add(1);
            self.buf.put_slice(&p[off..off + n]);
            off += n;
            if n < MAX_FRAME_PAYLOAD {
                break;
            }
        }
    }
    fn finish(&mut self, hdr: usize) {
        let n = self.buf.len() - hdr - 4;
        if n < MAX_FRAME_PAYLOAD {
            let h = [n as u8, (n >> 8) as u8, (n >> 16) as u8, self.seq];
            self.buf[hdr..hdr + 4].copy_from_slice(&h);
            self.seq = self.seq.wrapping_add(1);
        } else {
            let body = self.buf.split_off(hdr + 4);
            self.buf.truncate(hdr);
            self.frame(&body);
        }
    }
    fn shrink_scratch(&mut self) {
        if self.buf.capacity() > 262_144 {
            self.buf = BytesMut::with_capacity(16_384);
        }
        if self.hex.capacity() > 65_536 {
            self.hex = Vec::new();
        } else {
            self.hex.clear();
        }
        if self.sc.capacity() > 65_536 {
            self.sc = String::new();
        } else {
            self.sc.clear();
        }
        if self.defs.capacity() > 256 {
            self.defs = Vec::new();
        } else {
            self.defs.clear();
        }
    }
    pub fn ok(&mut self, caps: u32, aff: u64, lid: u64, fl: u16, db: Option<&str>) {
        self.ok_ex(caps, aff, lid, fl, 0, db);
    }
    pub fn ok_ex(
        &mut self,
        caps: u32,
        aff: u64,
        lid: u64,
        mut fl: u16,
        warnings: u16,
        db: Option<&str>,
    ) {
        let track = db.filter(|_| caps & CLIENT_SESSION_TRACK != 0);
        fl |= u16::from(track.is_some()) * SERVER_SESSION_STATE_CHANGED;
        let hdr = self.buf.len();
        self.buf.put_slice(&[0; 5]);
        put_lenenc_int(&mut self.buf, aff);
        put_lenenc_int(&mut self.buf, lid);
        self.buf.put_u16_le(fl);
        self.buf.put_u16_le(warnings);
        if let Some(s) = track {
            let mut inner = BytesMut::with_capacity(s.len() + 9);
            put_lenenc_str(&mut inner, s);
            let mut ch = BytesMut::with_capacity(inner.len() + 10);
            ch.put_u8(SESSION_TRACK_SCHEMA);
            put_lenenc_bytes(&mut ch, &inner);
            self.buf.put_u8(0);
            put_lenenc_bytes(&mut self.buf, &ch);
        }
        self.finish(hdr);
    }
    pub fn write_local_infile_req(&mut self, filename: &str) {
        let hdr = self.buf.len();
        self.buf.put_slice(&[0; 4]);
        self.buf.put_u8(0xFB);
        self.buf.put_slice(filename.as_bytes());
        self.finish(hdr);
    }
    pub fn eof_if(&mut self, caps: u32, fl: u16) {
        self.eof_if_ex(caps, fl, 0);
    }
    pub fn eof_if_ex(&mut self, caps: u32, fl: u16, warnings: u16) {
        if caps & CLIENT_DEPRECATE_EOF == 0 {
            let (w, s) = (warnings.to_le_bytes(), fl.to_le_bytes());
            self.frame(&[0xFE, w[0], w[1], s[0], s[1]]);
        }
    }
    pub fn rowset_eof(&mut self, caps: u32, fl: u16) {
        self.rowset_eof_ex(caps, fl, 0);
    }
    pub fn rowset_eof_ex(&mut self, caps: u32, fl: u16, warnings: u16) {
        let (w, s) = (warnings.to_le_bytes(), fl.to_le_bytes());
        if caps & CLIENT_DEPRECATE_EOF != 0 {
            self.frame(&[0xFE, 0, 0, s[0], s[1], w[0], w[1]]);
        } else {
            self.frame(&[0xFE, w[0], w[1], s[0], s[1]]);
        }
    }
    pub fn col(&mut self, nm: (&str, &str, &str), ty: ColTy, def: Option<Option<&str>>) {
        self.col_full(nm.0, nm.1, nm.1, nm.2, nm.2, ty, 0, def);
    }
    pub fn col_rich(&mut self, schema: &str, c: &Meta, mut ty: ColTy, def: Option<Option<&str>>) {
        let tbl = c.table.as_deref().unwrap_or("");
        let org_tbl = c.org_table.as_deref().unwrap_or(tbl);
        let org_name = c.org_name.as_deref().unwrap_or(&c.name);
        let mut extra = c.flags;
        if matches!(ty.0, MYSQL_TYPE_STRING | MYSQL_TYPE_VAR_STRING) {
            extra &= !BLOB_FLAG;
        }
        ty.1 |= extra;
        self.col_full(schema, tbl, org_tbl, &c.name, org_name, ty, c.collation_id, def);
    }
    #[allow(clippy::too_many_arguments)]
    fn col_full(
        &mut self,
        schema: &str,
        table: &str,
        org_table: &str,
        name: &str,
        org_name: &str,
        ty: ColTy,
        collation_id: u16,
        def: Option<Option<&str>>,
    ) {
        let (ft, fl, len, dec) = ty;
        let is_text = (matches!(ft, MYSQL_TYPE_VAR_STRING | MYSQL_TYPE_STRING | MYSQL_TYPE_JSON)
            && fl & BINARY_FLAG == 0)
            || (ft == MYSQL_TYPE_BLOB && fl & BINARY_FLAG == 0);
        let cs: u16 = if is_text {
            if collation_id != 0 {
                collation_id
            } else {
                CHARSET_UTF8MB4_GENERAL_CI
            }
        } else {
            63
        };
        let hdr = self.buf.len();
        self.buf.put_slice(&[0; 4]);
        for s in ["def", schema, table, org_table, name, org_name] {
            put_lenenc_str(&mut self.buf, s);
        }
        let (c, l, f) = (cs.to_le_bytes(), len.to_le_bytes(), fl.to_le_bytes());
        let t = [
            12, c[0], c[1], l[0], l[1], l[2], l[3], ft, f[0], f[1], dec, 0, 0,
        ];
        self.buf.put_slice(&t);
        match def {
            Some(Some(v)) => put_lenenc_str(&mut self.buf, v),
            Some(None) => self.buf.put_u8(0xFB),
            None => {}
        }
        self.finish(hdr);
    }
    fn write_rs_header(&mut self, db: &str, o: WireOpts, cols: &[Meta], rows: &[Row]) -> usize {
        self.defs.clear();
        self.defs.reserve(cols.len());
        for (i, c) in cols.iter().enumerate() {
            self.defs.push(col_ty_from_simpledb(&c.data_type, rows, i));
        }
        let eff = o.eff();
        let mut h = [0u8; 9];
        let hn = encode_lenenc_int_arr(self.defs.len() as u64, &mut h);
        self.frame(&h[..hn]);
        for (i, c) in cols.iter().enumerate() {
            let ty = self.defs[i];
            self.col_rich(db, c, ty, None);
        }
        self.eof_if(o.0, eff);
        (self.defs.len() + 2).div_ceil(8)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn write_cursor_header(
        &mut self,
        db: &str,
        caps: u32,
        fl: u16,
        warnings: u16,
        cols: &[Meta],
        sample_rows: &[Row],
        streaming: bool,
    ) -> Vec<ColTy> {
        let mut defs = Vec::with_capacity(cols.len());
        for (i, c) in cols.iter().enumerate() {
            let dt = c.data_type.trim();
            let untyped = dt.is_empty() || dt.eq_ignore_ascii_case("ANY");
            let mut ty = if streaming && untyped {
                // H2: Never lock MYSQL_TYPE_NULL or guess LONGLONG from row 0 on streaming cursors;
                // emit consistent lenenc VAR_STRING so row 0 NULL + row 1 Int64 never desyncs wire.
                (MYSQL_TYPE_VAR_STRING, 0, 1020, 0)
            } else {
                col_ty_from_simpledb(dt, sample_rows, i)
            };
            if ty.0 == MYSQL_TYPE_NULL {
                ty = (MYSQL_TYPE_VAR_STRING, 0, 1020, 0);
            }
            defs.push(ty);
        }
        let mut h = [0u8; 9];
        let hn = encode_lenenc_int_arr(defs.len() as u64, &mut h);
        self.frame(&h[..hn]);
        for (i, c) in cols.iter().enumerate() {
            self.col_rich(db, c, defs[i], None);
        }
        self.rowset_eof_ex(caps, fl | SERVER_STATUS_CURSOR_EXISTS, warnings);
        defs
    }
    pub(crate) fn write_cursor_row(&mut self, defs: &[ColTy], row: &[D]) -> Res<()> {
        self.defs.clear();
        self.defs.extend_from_slice(defs);
        let blen = (defs.len() + 2).div_ceil(8);
        self.write_rs_row(true, blen, row)
    }
    fn write_rs_row(&mut self, bin: bool, blen: usize, row: &[D]) -> Res<()> {
        let hdr = self.buf.len();
        self.buf.put_slice(&[0; 4]);
        if bin {
            self.buf.put_u8(0);
            self.buf.resize(self.buf.len() + blen, 0);
        }
        let ncols = self.defs.len();
        for i in 0..ncols {
            let ty = self.defs[i];
            let v = row.get(i).unwrap_or(&D::Null);
            if v.is_null() {
                if bin {
                    self.buf[hdr + 5 + (i + 2) / 8] |= 1 << ((i + 2) % 8);
                } else {
                    self.buf.put_u8(0xFB);
                }
            } else if let Err(e) = self.write_cell(bin, ty, v) {
                self.buf.truncate(hdr);
                return Err(e);
            }
        }
        self.finish(hdr);
        Ok(())
    }
    pub fn datum_rs(&mut self, db: &str, o: WireOpts, cols: &[Meta], rows: &[Row]) -> Res<()> {
        self.datum_rs_ex(db, o, cols, rows, 0)
    }
    pub fn datum_rs_ex(
        &mut self,
        db: &str,
        o: WireOpts,
        cols: &[Meta],
        rows: &[Row],
        warnings: u16,
    ) -> Res<()> {
        let (rs_start, rs_seq) = (self.buf.len(), self.seq);
        let blen = self.write_rs_header(db, o, cols, rows);
        let eff = o.eff();
        for row in rows {
            if let Err(e) = self.write_rs_row(o.2, blen, row) {
                self.buf.truncate(rs_start);
                self.seq = rs_seq;
                return Err(e);
            }
        }
        self.rowset_eof_ex(o.0, eff, warnings);
        Ok(())
    }
    pub fn upstream_res(&mut self, db: &str, o: WireOpts, r: &UpRes) -> Res<UpOut> {
        let mut lsn = r.lsn.max(r.commit_lsn);
        if !r.results.is_empty() {
            let (mut lid, mut ndb, mut aff) = (None, None, 0);
            for (i, sub) in r.results.iter().enumerate() {
                let so = WireOpts(o.0, o.1, o.2, o.3 || i + 1 < r.results.len());
                let (sl, slid, sndb, saff) = self.upstream_res(db, so, sub)?;
                (lsn, lid, ndb, aff) = (lsn.max(sl), slid.or(lid), sndb.or(ndb), saff);
            }
            return Ok((lsn, lid, ndb, aff));
        }
        let warn_cnt = r.warnings.len().min(u16::MAX as usize) as u16;
        let aff = if r.columns.is_empty() {
            let eff_aff = if o.0 & CLIENT_FOUND_ROWS == 0 {
                r.rows_changed.unwrap_or(r.rows_affected)
            } else {
                r.rows_affected
            };
            let (lid, ndb) = (r.last_insert_id.unwrap_or(0), r.new_database.as_deref());
            self.ok_ex(o.0, eff_aff, lid, o.eff(), warn_cnt, ndb);
            eff_aff as i64
        } else {
            let prev_bin = self.from_binary_wire;
            self.from_binary_wire = r.meta.is_bin || r.meta.is_multi_bin;
            let res = self.datum_rs_ex(db, o, &r.columns, &r.rows, warn_cnt);
            self.from_binary_wire = prev_bin;
            res?;
            -1
        };
        Ok((lsn, r.last_insert_id, r.new_database.clone(), aff))
    }
    fn put_u64_text(&mut self, mut v: u64) {
        if v == 0 {
            put_lenenc_bytes(&mut self.buf, b"0");
            return;
        }
        let mut tmp = [0u8; 20];
        let mut i = tmp.len();
        while v > 0 {
            i -= 1;
            tmp[i] = b'0' + (v % 10) as u8;
            v /= 10;
        }
        put_lenenc_bytes(&mut self.buf, &tmp[i..]);
    }
    fn put_i64_text(&mut self, v: i64) {
        if v >= 0 {
            self.put_u64_text(v as u64);
            return;
        }
        let mut tmp = [0u8; 21];
        let mut i = tmp.len();
        let mut mag = v.unsigned_abs();
        while mag > 0 {
            i -= 1;
            tmp[i] = b'0' + (mag % 10) as u8;
            mag /= 10;
        }
        i -= 1;
        tmp[i] = b'-';
        put_lenenc_bytes(&mut self.buf, &tmp[i..]);
    }
    fn put_disp(&mut self, v: impl std::fmt::Display) {
        self.sc.clear();
        let _ = write!(self.sc, "{v}");
        put_lenenc_str(&mut self.buf, &self.sc);
    }
    fn write_cell(&mut self, bin: bool, ty: ColTy, v: &D) -> Res<()> {
        let (ft, bi) = (ty.0, bin && ty.0 != MYSQL_TYPE_JSON);
        let is_bin_temporal = bi && matches!(ft, 0x0A | 0x0B | 0x0C | 0x07);
        match v {
            D::Bool(b) if ft == MYSQL_TYPE_BIT => put_bit(&mut self.buf, ty.2, u64::from(*b)),
            D::Int64(n) if ft == MYSQL_TYPE_BIT => put_bit(&mut self.buf, ty.2, *n as u64),
            D::UInt64(n) if ft == MYSQL_TYPE_BIT => put_bit(&mut self.buf, ty.2, *n),
            D::Bool(b) if bi && put_bin_int(&mut self.buf, ft, u64::from(*b)) => {}
            D::Bool(b) if bi && ft == 0x05 => self.buf.put_f64_le(f64::from(*b)),
            D::Bool(b) if bi && ft == 0x04 => self.buf.put_f32_le(f32::from(*b)),
            D::Bool(_) | D::Int64(_) | D::UInt64(_) | D::Float64(_) if is_bin_temporal => {
                return Err(E::mysql(1292, "22007", "invalid binary temporal value"));
            }
            D::Bool(b) => {
                const B: [[&[u8]; 2]; 2] = [[b"0", b"1"], [b"false", b"true"]];
                put_lenenc_bytes(&mut self.buf, B[usize::from(ft == 0xF5)][usize::from(*b)]);
            }
            D::Int64(n) if bi && put_bin_int(&mut self.buf, ft, *n as u64) => {}
            D::Int64(n) if bi && ft == 0x05 => self.buf.put_f64_le(*n as f64),
            D::Int64(n) if bi && ft == 0x04 => self.buf.put_f32_le(*n as f32),
            D::UInt64(n) if bi && put_bin_int(&mut self.buf, ft, *n) => {}
            D::UInt64(n) if bi && ft == 0x05 => self.buf.put_f64_le(*n as f64),
            D::UInt64(n) if bi && ft == 0x04 => self.buf.put_f32_le(*n as f32),
            D::Float64(f) if bi && ft == 0x05 => self.buf.put_f64_le(*f),
            D::Float64(f) if bi && ft == 0x04 => self.buf.put_f32_le(*f as f32),
            D::Float64(f)
                if bi
                    && put_bin_int(
                        &mut self.buf,
                        ft,
                        if ty.1 & UNSIGNED_FLAG != 0 {
                            *f as u64
                        } else {
                            (*f as i64) as u64
                        },
                    ) => {}
            D::Int64(0) | D::UInt64(0) if !bi && ft == MYSQL_TYPE_YEAR => {
                put_lenenc_bytes(&mut self.buf, b"0000")
            }
            D::Int64(n) => self.put_i64_text(*n),
            D::UInt64(n) => self.put_u64_text(*n),
            D::Float64(f) => self.put_disp(f),
            D::Bytes(b) => put_lenenc_bytes(&mut self.buf, b),
            D::Date(d) if bi && matches!(ft, 0x0A | 0x0C | 0x07) => {
                let us = i64::from(*d)
                    .checked_mul(86_400_000_000)
                    .ok_or_else(|| E::mysql(1292, "22007", "date out of range"))?;
                put_bin_dt(&mut self.buf, ts_parts(us)?);
            }
            D::Timestamp(us) if matches!(ft, 0x0A | 0x0C | 0x07) => {
                // `TIMESTAMP` converts UTC <-> session `time_zone`; `DATETIME` stays naive wall-clock.
                let eff_us = if ft == MYSQL_TYPE_TIMESTAMP {
                    self.tz.utc_to_local_micros(*us)
                } else {
                    *us
                };
                if bi {
                    let mut p = ts_parts(eff_us)?;
                    if ft == 0x0A {
                        p = (p.0, p.1, p.2, 0, 0, 0, 0);
                    }
                    put_bin_dt(&mut self.buf, p);
                } else {
                    let p = ts_parts(eff_us)?;
                    format_dt_wire(p, ft, ty.3, &mut self.sc);
                    put_lenenc_str(&mut self.buf, &self.sc);
                }
            }
            D::Time(us) => {
                if bi && ft == MYSQL_TYPE_TIME {
                    put_bin_time_us(&mut self.buf, *us);
                } else if !bi {
                    format_time_wire(*us, ty.3, &mut self.sc);
                    put_lenenc_str(&mut self.buf, &self.sc);
                } else {
                    let mut tmp = String::new();
                    format_time_wire(*us, ty.3, &mut tmp);
                    self.cell_str(bin, ty, &tmp)?;
                }
            }
            D::Jsonb(j) => put_lenenc_str(&mut self.buf, &j.as_ref().to_json_string()),
            D::String(s) | D::Enum(_, s) => self.cell_str(bin, ty, s)?,
            x => self.cell_str(bin, ty, &x.to_string_lossy().unwrap_or_default())?,
        }
        Ok(())
    }
    fn cell_str(&mut self, bin: bool, (ft, fl, _, dec): ColTy, s: &str) -> Res<()> {
        // M3: Over binary SDB/SDM wire, `Datum::Bytes` already arrives as `D::Bytes` (handled
        // before `cell_str`), so never speculatively hex-decode `D::String` values like "cafe".
        // Only decode hex-encoded binary strings for legacy JSON/NDJSON upstream responses.
        let is_hex = !self.from_binary_wire
            && matches!(ft, MYSQL_TYPE_BLOB | MYSQL_TYPE_STRING | MYSQL_TYPE_VAR_STRING)
            && fl & BINARY_FLAG != 0
            && s.len().is_multiple_of(2);
        if ft == MYSQL_TYPE_JSON {
            self.hex.clear();
            let _ = serde_json::to_writer(&mut self.hex, s);
            put_lenenc_bytes(&mut self.buf, &self.hex);
        } else if is_hex && {
            self.hex.resize(s.len() / 2, 0);
            hex::decode_to_slice(s, &mut self.hex).is_ok()
        } {
            put_lenenc_bytes(&mut self.buf, &self.hex);
        } else if !bin {
            if ft == MYSQL_TYPE_TIMESTAMP
                && self.tz != TimeZoneSpec::Utc
                && let Ok(utc_us) = parse_timestamp_str(s)
            {
                let local_us = self.tz.utc_to_local_micros(utc_us);
                let p = ts_parts(local_us)?;
                format_dt_wire(p, ft, dec, &mut self.sc);
                put_lenenc_str(&mut self.buf, &self.sc);
                return Ok(());
            }
            if matches!(ft, 0x0C | 0x07)
                && let Some((b, f)) = s.split_once('.')
            {
                let fd = &f[..f.bytes().take_while(u8::is_ascii_digit).count()];
                let t = usize::from(dec.min(6));
                if t > 0 {
                    self.sc.clear();
                    let _ = write!(self.sc, "{b}.{fd:0<t$}");
                    put_lenenc_bytes(&mut self.buf, &self.sc.as_bytes()[..b.len() + 1 + t]);
                } else {
                    let o = if fd.bytes().all(|x| x == b'0') {
                        b
                    } else {
                        &s[..b.len() + 1 + fd.len()]
                    };
                    put_lenenc_str(&mut self.buf, o);
                }
            } else {
                put_lenenc_str(&mut self.buf, s);
            }
        } else if matches!(ft, 0x0A | 0x0C | 0x07) {
            let mut p = if ft == MYSQL_TYPE_TIMESTAMP && self.tz != TimeZoneSpec::Utc {
                let utc_us = parse_timestamp_str(s).map_err(E::proto)?;
                ts_parts(self.tz.utc_to_local_micros(utc_us))?
            } else {
                dt_parts(s)?
            };
            if ft == 0x0A {
                p = (p.0, p.1, p.2, 0, 0, 0, 0);
            }
            put_bin_dt(&mut self.buf, p);
        } else if ft == MYSQL_TYPE_TIME {
            put_bin_time(&mut self.buf, s)?;
        } else {
            let t = s.trim();
            match ft {
                0x01 | 0x02 | 0x0D | 0x03 | 0x09 | 0x08 => {
                    let u = fl & UNSIGNED_FLAG != 0;
                    let b = if u {
                        t.parse()
                    } else {
                        t.parse::<i64>().map(|x| x as u64)
                    };
                    put_bin_int(&mut self.buf, ft, b.map_err(E::proto)?);
                }
                0x04 => self.buf.put_f32_le(t.parse().map_err(E::proto)?),
                0x05 => self.buf.put_f64_le(t.parse().map_err(E::proto)?),
                _ => put_lenenc_str(&mut self.buf, s),
            }
        }
        Ok(())
    }
}

pub struct PacketIo<S> {
    pub(crate) io: S,
    rd: BytesMut,
    pub(crate) w: WireBuf,
    net_read_timeout: Duration,
    net_write_timeout: Duration,
}
impl<S: AsyncRead + AsyncWrite + Unpin> PacketIo<S> {
    pub fn new(io: S) -> Self {
        Self::with_timeouts(io, Duration::from_secs(30), Duration::from_secs(60))
    }
    pub fn with_timeouts(io: S, net_read_timeout: Duration, net_write_timeout: Duration) -> Self {
        Self {
            io,
            rd: BytesMut::with_capacity(16_384),
            w: WireBuf::default(),
            net_read_timeout,
            net_write_timeout,
        }
    }
    pub fn set_timeouts(&mut self, net_read_timeout: Duration, net_write_timeout: Duration) {
        self.net_read_timeout = net_read_timeout.max(Duration::from_secs(1));
        self.net_write_timeout = net_write_timeout.max(Duration::from_secs(1));
    }
    pub(crate) async fn flush_if_large(&mut self) -> Res<()> {
        if self.w.buf.len() >= 65_536 {
            self.flush_buf_only().await?;
        }
        Ok(())
    }
    pub fn into_inner(self) -> S {
        self.io
    }
    async fn fill(&mut self, n: usize) -> Res<()> {
        while self.rd.len() < n {
            self.rd.reserve((n - self.rd.len()).min(65_536));
            let got = self.io.read_buf(&mut self.rd).await?;
            ensure!(got != 0, E::ConnectionClosed);
        }
        Ok(())
    }
    async fn fill_timed(&mut self, n: usize) -> Res<()> {
        if self.rd.len() >= n {
            return Ok(());
        }
        tokio::time::timeout(self.net_read_timeout, self.fill(n))
            .await
            .map_err(|_| {
                E::Io(std::io::Error::new(
                    ErrorKind::TimedOut,
                    "net_read_timeout exceeded",
                ))
            })?
    }
    /// Unbuffered read for initial handshake so pipelined TLS ClientHello stays intact (BUG-11/12).
    pub async fn read_packet_unbuffered(&mut self, max: usize) -> Res<Bytes> {
        let mut h = [0u8; 4];
        if let Err(e) = self.io.read_exact(&mut h).await {
            return Err(if e.kind() == ErrorKind::UnexpectedEof {
                E::ConnectionClosed
            } else {
                e.into()
            });
        }
        let len = u32::from_le_bytes([h[0], h[1], h[2], 0]) as usize;
        self.w.seq = h[3].wrapping_add(1);
        ensure!(len <= max, E::too_large(max));
        let (mut buf, mut rem, mut tmp) = (Vec::with_capacity(len.min(4096)), len, [0u8; 4096]);
        while rem > 0 {
            let n = self.io.read(&mut tmp[..rem.min(4096)]).await?;
            ensure!(n != 0, E::ConnectionClosed);
            buf.extend_from_slice(&tmp[..n]);
            rem -= n;
        }
        Ok(buf.into())
    }
    /// Buffered read with continuation sequence check, per-frame net_read_timeout, and fatal 1153 on oversize.
    pub async fn read_packet(&mut self, max: usize) -> Res<Bytes> {
        let (mut body, mut prev) = (BytesMut::new(), None::<u8>);
        loop {
            if prev.is_none() {
                self.fill(4).await?;
            } else {
                self.fill_timed(4).await?;
            }
            let h = self.rd.split_to(4);
            let (len, s) = (u32::from_le_bytes([h[0], h[1], h[2], 0]) as usize, h[3]);
            self.w.seq = s.wrapping_add(1);
            let seq_ok = prev.is_none_or(|p| s == p.wrapping_add(1));
            ensure!(seq_ok, E::fatal(1156, "08S01", "packets out of order"));
            ensure!(body.len().saturating_add(len) <= max, E::too_large(max));
            self.fill_timed(len).await?;
            let chunk = self.rd.split_to(len);
            if len < MAX_FRAME_PAYLOAD {
                if prev.is_none() {
                    return Ok(chunk.freeze());
                }
                body.extend_from_slice(&chunk);
                return Ok(body.freeze());
            }
            body.extend_from_slice(&chunk);
            prev = Some(s);
        }
    }
    /// F-06: Packet read with `net_read_timeout` enforced on the initial 4-byte header AND total
    /// packet receipt (used inside `LOAD DATA LOCAL INFILE` main and drain loops).
    pub async fn read_packet_timed(&mut self, max: usize) -> Res<Bytes> {
        let timeout = self.net_read_timeout;
        tokio::time::timeout(timeout, self.read_packet(max))
            .await
            .map_err(|_| {
                E::Io(std::io::Error::new(
                    ErrorKind::TimedOut,
                    "net_read_timeout exceeded",
                ))
            })?
    }
    pub async fn write_packet(&mut self, p: &[u8]) -> Res<()> {
        self.w.frame(p);
        if self.w.buf.len() >= 65_536 {
            self.flush().await?;
        }
        Ok(())
    }
    /// Stream a resultset with incremental 64 KiB flushing and safe rollback on mid-rowset errors.
    pub async fn write_datum_rs(
        &mut self,
        db: &str,
        o: WireOpts,
        cols: &[Meta],
        rows: &[Row],
    ) -> Res<()> {
        self.write_datum_rs_ex(db, o, cols, rows, 0).await
    }
    pub async fn write_datum_rs_ex(
        &mut self,
        db: &str,
        o: WireOpts,
        cols: &[Meta],
        rows: &[Row],
        warnings: u16,
    ) -> Res<()> {
        let (rs_start, rs_seq) = (self.w.buf.len(), self.w.seq);
        let mut flushed_any = false;
        let blen = self.w.write_rs_header(db, o, cols, rows);
        let eff = o.eff();
        for row in rows {
            if self.w.buf.len() >= 65_536 {
                self.flush_buf_only().await?;
                flushed_any = true;
            }
            if let Err(e) = self.w.write_rs_row(o.2, blen, row) {
                if !flushed_any {
                    self.w.buf.truncate(rs_start);
                    self.w.seq = rs_seq;
                }
                // If earlier rows were already flushed, `write_rs_row` truncated the failed row back
                // to `hdr`, so the caller's `send_err` cleanly emits a valid MySQL ERR packet in
                // place of the next row packet without desyncing the TCP stream.
                return Err(e);
            }
        }
        self.w.rowset_eof_ex(o.0, eff, warnings);
        if self.w.buf.len() >= 65_536 {
            self.flush_buf_only().await?;
        }
        Ok(())
    }
    pub async fn write_upstream_res(&mut self, db: &str, o: WireOpts, r: &UpRes) -> Res<UpOut> {
        let mut lsn = r.lsn.max(r.commit_lsn);
        if !r.results.is_empty() {
            let (mut lid, mut ndb, mut aff) = (None, None, 0);
            for (i, sub) in r.results.iter().enumerate() {
                let so = WireOpts(o.0, o.1, o.2, o.3 || i + 1 < r.results.len());
                let (sl, slid, sndb, saff) = Box::pin(self.write_upstream_res(db, so, sub)).await?;
                (lsn, lid, ndb, aff) = (lsn.max(sl), slid.or(lid), sndb.or(ndb), saff);
            }
            return Ok((lsn, lid, ndb, aff));
        }
        let warn_cnt = r.warnings.len().min(u16::MAX as usize) as u16;
        let aff = if r.columns.is_empty() {
            let eff_aff = if o.0 & CLIENT_FOUND_ROWS == 0 {
                r.rows_changed.unwrap_or(r.rows_affected)
            } else {
                r.rows_affected
            };
            let (lid, ndb) = (r.last_insert_id.unwrap_or(0), r.new_database.as_deref());
            self.w.ok_ex(o.0, eff_aff, lid, o.eff(), warn_cnt, ndb);
            eff_aff as i64
        } else {
            let prev_bin = self.w.from_binary_wire;
            self.w.from_binary_wire = r.meta.is_bin || r.meta.is_multi_bin;
            let res = self
                .write_datum_rs_ex(db, o, &r.columns, &r.rows, warn_cnt)
                .await;
            self.w.from_binary_wire = prev_bin;
            res?;
            -1
        };
        Ok((lsn, r.last_insert_id, r.new_database.clone(), aff))
    }
    async fn flush_buf_only(&mut self) -> Res<()> {
        if !self.w.buf.is_empty() {
            tokio::time::timeout(self.net_write_timeout, self.io.write_all(&self.w.buf))
                .await
                .map_err(|_| {
                    E::Io(std::io::Error::new(
                        ErrorKind::TimedOut,
                        "net_write_timeout exceeded",
                    ))
                })??;
            self.w.buf.clear();
        }
        Ok(())
    }
    pub async fn flush(&mut self) -> Res<()> {
        tokio::time::timeout(self.net_write_timeout, async {
            if !self.w.buf.is_empty() {
                self.io.write_all(&self.w.buf).await?;
                self.w.buf.clear();
            }
            self.io.flush().await?;
            Ok::<(), std::io::Error>(())
        })
        .await
        .map_err(|_| {
            E::Io(std::io::Error::new(
                ErrorKind::TimedOut,
                "net_write_timeout exceeded",
            ))
        })??;
        self.w.shrink_scratch();
        Ok(())
    }
    pub async fn send_ok(&mut self, caps: u32, fl: u16, db: Option<&str>) -> Res<()> {
        self.w.ok(caps, 0, 0, fl, db);
        self.flush().await
    }
    pub async fn send_err(&mut self, err: &E) -> Res<()> {
        let (c, st, msg) = err.to_mysql_err();
        let m = &msg[..msg.floor_char_boundary(msg.len().min(2048))];
        let hdr = self.w.buf.len();
        self.w
            .buf
            .put_slice(&[0, 0, 0, 0, 0xFF, c as u8, (c >> 8) as u8, b'#']);
        self.w.buf.put_slice(normalize_sql_state(&st).as_bytes());
        self.w.buf.put_slice(m.as_bytes());
        self.w.finish(hdr);
        self.flush().await
    }
}

#[inline]
fn encode_lenenc_int_arr(v: u64, dst: &mut [u8; 9]) -> usize {
    if v < 251 {
        dst[0] = v as u8;
        1
    } else if v < 65_536 {
        dst[0] = 0xFC;
        dst[1..3].copy_from_slice(&(v as u16).to_le_bytes());
        3
    } else if v < (1 << 24) {
        dst[0] = 0xFD;
        dst[1] = v as u8;
        dst[2] = (v >> 8) as u8;
        dst[3] = (v >> 16) as u8;
        4
    } else {
        dst[0] = 0xFE;
        dst[1..9].copy_from_slice(&v.to_le_bytes());
        9
    }
}

#[inline]
pub fn put_lenenc_int(b: &mut BytesMut, v: u64) {
    if v < 251 {
        b.put_u8(v as u8);
    } else if v < 65_536 {
        b.put_u8(0xFC);
        b.put_u16_le(v as u16);
    } else if v < (1 << 24) {
        b.put_slice(&[0xFD, v as u8, (v >> 8) as u8, (v >> 16) as u8]);
    } else {
        b.put_u8(0xFE);
        b.put_u64_le(v);
    }
}
pub fn put_lenenc_bytes(b: &mut BytesMut, d: &[u8]) {
    put_lenenc_int(b, d.len() as u64);
    b.put_slice(d);
}
pub fn put_lenenc_str(b: &mut BytesMut, s: &str) {
    put_lenenc_bytes(b, s.as_bytes());
}

fn take<'a>(d: &'a [u8], p: &mut usize, n: usize) -> Res<&'a [u8]> {
    let end = p.checked_add(n).ok_or_else(|| E::proto("overflow"))?;
    let s = d.get(*p..end).ok_or_else(|| E::proto("truncated"))?;
    *p = end;
    Ok(s)
}
pub fn read_lenenc_int(d: &[u8], p: &mut usize) -> Res<u64> {
    let (f, mut a) = (take(d, p, 1)?[0], [0u8; 8]);
    let n = match f {
        0..=250 => return Ok(u64::from(f)),
        0xFC => 2,
        0xFD => 3,
        0xFE => 8,
        _ => return Err(E::proto("lenenc")),
    };
    a[..n].copy_from_slice(take(d, p, n)?);
    Ok(u64::from_le_bytes(a))
}
pub fn read_lenenc_bytes<'a>(d: &'a [u8], p: &mut usize) -> Res<&'a [u8]> {
    let n = usize::try_from(read_lenenc_int(d, p)?).map_err(|_| E::proto("overflow"))?;
    take(d, p, n)
}
pub fn read_nul_bytes<'a>(d: &'a [u8], p: &mut usize) -> Res<&'a [u8]> {
    let rest = d.get(*p..).ok_or_else(|| E::proto("EOF NUL"))?;
    let rel = rest.iter().position(|&b| b == 0);
    let rel = rel.ok_or_else(|| E::proto("missing NUL"))?;
    *p += rel + 1;
    Ok(&rest[..rel])
}

#[inline]
fn contains_ascii_ci(hay: &str, needle: &[u8]) -> bool {
    hay.as_bytes()
        .windows(needle.len())
        .any(|w| w.eq_ignore_ascii_case(needle))
}
#[inline]
fn ends_with_ascii_ci(s: &str, suffix: &[u8]) -> bool {
    let b = s.as_bytes();
    b.len() >= suffix.len() && b[b.len() - suffix.len()..].eq_ignore_ascii_case(suffix)
}

/// Zero-allocation mapping from SimpleDB column type string to MySQL wire `(type, flags, len, decimals)`.
pub fn col_ty_from_simpledb(data_type: &str, rows: &[Row], idx: usize) -> ColTy {
    let trimmed = data_type.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("ANY") {
        let mut cur: Option<ColTy> = None;
        for r in rows {
            let n = match r.get(idx) {
                None | Some(D::Null) => continue,
                Some(D::Bool(_)) => (0x01, NUM_FLAG, 1, 0),
                Some(D::Int64(_)) => (0x08, NUM_FLAG, 20, 0),
                Some(D::UInt64(_)) => (0x08, NUM_FLAG | UNSIGNED_FLAG, 20, 0),
                Some(D::Float64(_)) => (0x05, NUM_FLAG, 22, 31),
                Some(D::Decimal(d)) => (0xF6, NUM_FLAG, 40, d.scale().min(30) as u8),
                Some(D::WideDecimal(d)) => (
                    0xF6,
                    NUM_FLAG,
                    67,
                    d.fractional_digit_count().clamp(0, 30) as u8,
                ),
                Some(D::Bytes(_)) => (0xFC, BLOB_FLAG | BINARY_FLAG, 65_535, 0),
                Some(D::Date(_)) => (0x0A, BINARY_FLAG, 10, 0),
                Some(D::Timestamp(us)) => {
                    if us.rem_euclid(1_000_000) == 0 {
                        (0x0C, BINARY_FLAG, 19, 0)
                    } else {
                        (0x0C, BINARY_FLAG, 26, 6)
                    }
                }
                Some(D::Time(us)) => {
                    if us.rem_euclid(1_000_000) == 0 {
                        (MYSQL_TYPE_TIME, BINARY_FLAG, 10, 0)
                    } else {
                        (MYSQL_TYPE_TIME, BINARY_FLAG, 17, 6)
                    }
                }
                Some(D::Jsonb(_)) => (0xF5, BLOB_FLAG, u32::MAX, 0),
                _ => (0xFD, 0, 1020, 0),
            };
            cur = match cur {
                None => Some(n),
                Some(p) if (p.0, p.1) == (n.0, n.1) => Some((p.0, p.1, p.2.max(n.2), p.3.max(n.3))),
                Some((0x08, ..)) if n.0 == 0x05 => Some(n),
                Some(p @ (0x05, ..)) if n.0 == 0x08 => Some(p),
                _ => return (0xFD, 0, 1020, 0),
            };
        }
        return cur.unwrap_or((0x06, 0, 0, 0));
    }
    let u = contains_ascii_ci(trimmed, b"UNSIGNED") || contains_ascii_ci(trimmed, b"ZEROFILL");
    let (head, rest) = trimmed.split_once('(').unwrap_or((trimmed, ""));
    let base = head.split_whitespace().next().unwrap_or("");
    let arg = rest.split_once(')').map_or("", |x| x.0);
    let mut ns = arg.split(',').map(|x| x.trim().parse::<u32>().ok());
    let (n1, n2) = (ns.next().flatten(), ns.next().flatten());
    let (uf, du) = (u16::from(u) * UNSIGNED_FLAG, u32::from(u));
    if base.eq_ignore_ascii_case("BOOLEAN") || base.eq_ignore_ascii_case("BOOL") {
        (0x01, NUM_FLAG, 1, 0)
    } else if base.eq_ignore_ascii_case("TINYINT") {
        (0x01, NUM_FLAG | uf, 4 - du, 0)
    } else if base.eq_ignore_ascii_case("SMALLINT") {
        (0x02, NUM_FLAG | uf, 6 - du, 0)
    } else if base.eq_ignore_ascii_case("MEDIUMINT") {
        (MYSQL_TYPE_INT24, NUM_FLAG | uf, 9 - du, 0)
    } else if base.eq_ignore_ascii_case("INT") || base.eq_ignore_ascii_case("INTEGER") {
        (0x03, NUM_FLAG | uf, 11 - du, 0)
    } else if base.eq_ignore_ascii_case("BIGINT") {
        (0x08, NUM_FLAG | uf, 20, 0)
    } else if base.eq_ignore_ascii_case("FLOAT") {
        (0x04, NUM_FLAG | uf, 12, 31)
    } else if base.eq_ignore_ascii_case("DOUBLE") || base.eq_ignore_ascii_case("REAL") {
        (0x05, NUM_FLAG | uf, 22, 31)
    } else if base.eq_ignore_ascii_case("DATE") {
        (0x0A, BINARY_FLAG, 10, 0)
    } else if base.eq_ignore_ascii_case("TIME") {
        let f = n1.unwrap_or(0).min(6) as u8;
        (
            MYSQL_TYPE_TIME,
            BINARY_FLAG,
            10 + u32::from(f > 0) * (1 + u32::from(f)),
            f,
        )
    } else if base.eq_ignore_ascii_case("YEAR") {
        (MYSQL_TYPE_YEAR, NUM_FLAG | UNSIGNED_FLAG, 4, 0)
    } else if base.eq_ignore_ascii_case("BIT") {
        (
            MYSQL_TYPE_BIT,
            UNSIGNED_FLAG,
            n1.unwrap_or(1).clamp(1, 64),
            0,
        )
    } else if base.eq_ignore_ascii_case("JSON") {
        (0xF5, BLOB_FLAG, u32::MAX, 0)
    } else if base.eq_ignore_ascii_case("DECIMAL") || base.eq_ignore_ascii_case("NUMERIC") {
        (
            0xF6,
            NUM_FLAG | uf,
            n1.unwrap_or(10).saturating_add(2),
            n2.unwrap_or(0).min(30) as u8,
        )
    } else if base.eq_ignore_ascii_case("DATETIME") || base.eq_ignore_ascii_case("TIMESTAMP") {
        let f = n1.unwrap_or(0).min(6) as u8;
        let is_ts = base.eq_ignore_ascii_case("TIMESTAMP");
        let ft = if is_ts {
            MYSQL_TYPE_TIMESTAMP
        } else {
            MYSQL_TYPE_DATETIME
        };
        let fl = BINARY_FLAG | (u16::from(is_ts) * TIMESTAMP_FLAG);
        (ft, fl, 19 + u32::from(f > 0) * (1 + u32::from(f)), f)
    } else if base.eq_ignore_ascii_case("CHAR")
        || base.eq_ignore_ascii_case("NCHAR")
        || (base.eq_ignore_ascii_case("CHARACTER") && !contains_ascii_ci(trimmed, b"VARYING"))
    {
        (MYSQL_TYPE_STRING, 0, n1.unwrap_or(1).saturating_mul(4), 0)
    } else if base.eq_ignore_ascii_case("BINARY") {
        (MYSQL_TYPE_STRING, BINARY_FLAG, n1.unwrap_or(1), 0)
    } else if base.eq_ignore_ascii_case("VARBINARY") {
        (MYSQL_TYPE_VAR_STRING, BINARY_FLAG, n1.unwrap_or(255), 0)
    } else if base.eq_ignore_ascii_case("ENUM") {
        let members = parse_quoted_type_members(arg);
        let max_len = members
            .iter()
            .map(|m| m.chars().count() as u32)
            .max()
            .filter(|&n| n > 0)
            .unwrap_or(255);
        (MYSQL_TYPE_STRING, ENUM_FLAG, max_len.saturating_mul(4), 0)
    } else if base.eq_ignore_ascii_case("SET") {
        let members = parse_quoted_type_members(arg);
        let total_chars: u32 = if members.is_empty() {
            255
        } else {
            members
                .iter()
                .map(|m| m.chars().count() as u32)
                .sum::<u32>()
                .saturating_add(members.len().saturating_sub(1) as u32)
                .max(1)
        };
        (MYSQL_TYPE_STRING, SET_FLAG, total_chars.saturating_mul(4), 0)
    } else if base.eq_ignore_ascii_case("TINYBLOB") {
        (MYSQL_TYPE_BLOB, BLOB_FLAG | BINARY_FLAG, 255, 0)
    } else if base.eq_ignore_ascii_case("MEDIUMBLOB") {
        (MYSQL_TYPE_BLOB, BLOB_FLAG | BINARY_FLAG, 16_777_215, 0)
    } else if base.eq_ignore_ascii_case("LONGBLOB") {
        (MYSQL_TYPE_BLOB, BLOB_FLAG | BINARY_FLAG, u32::MAX, 0)
    } else if ends_with_ascii_ci(base, b"BLOB") {
        (MYSQL_TYPE_BLOB, BLOB_FLAG | BINARY_FLAG, n1.unwrap_or(65_535), 0)
    } else if base.eq_ignore_ascii_case("TINYTEXT") {
        (MYSQL_TYPE_BLOB, BLOB_FLAG, 1_020, 0)
    } else if base.eq_ignore_ascii_case("MEDIUMTEXT") {
        (MYSQL_TYPE_BLOB, BLOB_FLAG, 67_108_860, 0)
    } else if base.eq_ignore_ascii_case("LONGTEXT") {
        (MYSQL_TYPE_BLOB, BLOB_FLAG, u32::MAX, 0)
    } else if ends_with_ascii_ci(base, b"TEXT") {
        (MYSQL_TYPE_BLOB, BLOB_FLAG, 262_140, 0)
    } else {
        (MYSQL_TYPE_VAR_STRING, 0, n1.unwrap_or(255).saturating_mul(4), 0)
    }
}

fn parse_quoted_type_members(arg: &str) -> Vec<String> {
    let b = arg.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < b.len() {
        while i < b.len() && (b[i].is_ascii_whitespace() || b[i] == b',') {
            i += 1;
        }
        if i >= b.len() {
            break;
        }
        if matches!(b[i], b'\'' | b'"') {
            let q = b[i];
            i += 1;
            let mut s = String::new();
            while i < b.len() {
                if b[i] == b'\\' && i + 1 < b.len() {
                    i += 1;
                    if let Some(ch) = arg[i..].chars().next() {
                        s.push(ch);
                        i += ch.len_utf8();
                    }
                } else if b[i] == q {
                    if b.get(i + 1) == Some(&q) {
                        s.push(q as char);
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    let ch = arg[i..].chars().next().unwrap();
                    s.push(ch);
                    i += ch.len_utf8();
                }
            }
            out.push(s);
        } else {
            let st = i;
            while i < b.len() && b[i] != b',' {
                i += 1;
            }
            let item = arg[st..i].trim();
            if !item.is_empty() {
                out.push(item.to_owned());
            }
        }
    }
    out
}

fn format_dt_wire(
    (y, m, d, hh, mm, ss, us): (u16, u8, u8, u8, u8, u8, u32),
    ft: u8,
    dec: u8,
    out: &mut String,
) {
    out.clear();
    if ft == MYSQL_TYPE_DATE {
        let _ = write!(out, "{y:04}-{m:02}-{d:02}");
        return;
    }
    let _ = write!(out, "{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}");
    let p = dec.min(6);
    if p > 0 {
        let frac = us / 10u32.pow(6 - u32::from(p));
        let w = usize::from(p);
        let _ = write!(out, ".{frac:0w$}");
    } else if us > 0 {
        let _ = write!(out, ".{us:06}");
    }
}

fn format_time_wire(us: i64, dec: u8, out: &mut String) {
    out.clear();
    let neg = us < 0;
    let abs = us.unsigned_abs();
    let sub_us = (abs % 1_000_000) as u32;
    let total_secs = abs / 1_000_000;
    let sec = (total_secs % 60) as u8;
    let min = ((total_secs / 60) % 60) as u8;
    let hours = total_secs / 3600;
    let sgn = if neg { "-" } else { "" };
    let _ = write!(out, "{sgn}{hours:02}:{min:02}:{sec:02}");
    let p = dec.min(6);
    if p > 0 {
        let frac = sub_us / 10u32.pow(6 - u32::from(p));
        let w = usize::from(p);
        let _ = write!(out, ".{frac:0w$}");
    } else if sub_us > 0 {
        let _ = write!(out, ".{sub_us:06}");
    }
}

fn put_bin_time_us(wr: &mut BytesMut, us: i64) {
    if us == 0 {
        wr.put_u8(0);
        return;
    }
    let neg = u8::from(us < 0);
    let abs = us.unsigned_abs();
    let sub_us = (abs % 1_000_000) as u32;
    let total_secs = abs / 1_000_000;
    let sec = (total_secs % 60) as u8;
    let min = ((total_secs / 60) % 60) as u8;
    let total_hours = total_secs / 3600;
    let days = (total_hours / 24) as u32;
    let hh = (total_hours % 24) as u8;
    wr.put_u8(if sub_us > 0 { 12 } else { 8 });
    wr.put_u8(neg);
    wr.put_u32_le(days);
    wr.put_slice(&[hh, min, sec]);
    if sub_us > 0 {
        wr.put_u32_le(sub_us);
    }
}

fn put_bit(wr: &mut BytesMut, bits: u32, v: u64) {
    let n = (bits.div_ceil(8) as usize).clamp(1, 8);
    put_lenenc_bytes(wr, &v.to_be_bytes()[8 - n..]);
}
fn put_bin_time(wr: &mut BytesMut, s: &str) -> Res<()> {
    let t = s.trim();
    let (neg, rest) = t.strip_prefix('-').map_or((0u8, t), |r| (1u8, r));
    let (hms, frac) = rest.split_once('.').unwrap_or((rest, ""));
    let mut it = hms.split(':');
    let h: u32 = it
        .next()
        .and_then(|x| x.parse().ok())
        .ok_or_else(|| E::proto("TIME"))?;
    let m: u8 = it
        .next()
        .and_then(|x| x.parse().ok())
        .ok_or_else(|| E::proto("TIME"))?;
    let sec: u8 = it
        .next()
        .and_then(|x| x.parse().ok())
        .ok_or_else(|| E::proto("TIME"))?;
    let fb = frac.as_bytes();
    ensure!(
        it.next().is_none() && m < 60 && sec < 60 && fb.iter().all(u8::is_ascii_digit),
        E::proto("TIME")
    );
    let dig = |i: usize| u32::from(fb.get(i).copied().unwrap_or(b'0') - b'0');
    let us = if fb.is_empty() {
        0
    } else {
        (0..6).fold(0u32, |v, i| v * 10 + dig(i))
    };
    let (days, hh) = (h / 24, (h % 24) as u8);
    if days == 0 && hh == 0 && m == 0 && sec == 0 && us == 0 {
        wr.put_u8(0);
    } else {
        wr.put_u8(if us > 0 { 12 } else { 8 });
        wr.put_u8(neg);
        wr.put_u32_le(days);
        wr.put_slice(&[hh, m, sec]);
        if us > 0 {
            wr.put_u32_le(us);
        }
    }
    Ok(())
}
fn put_bin_int(wr: &mut BytesMut, ft: u8, bits: u64) -> bool {
    match ft {
        0x01 => wr.put_u8(bits as u8),
        0x02 | 0x0D => wr.put_u16_le(bits as u16),
        0x03 | 0x09 => wr.put_u32_le(bits as u32),
        0x08 => wr.put_u64_le(bits),
        _ => return false,
    }
    true
}
fn put_bin_dt(wr: &mut BytesMut, (y, m, d, hh, mm, ss, us): (u16, u8, u8, u8, u8, u8, u32)) {
    let t = u8::from((hh | mm | ss) > 0) * 3;
    let len = if us > 0 { 11 } else { 4 + t };
    let b = [len, y as u8, (y >> 8) as u8, m, d, hh, mm, ss];
    wr.put_slice(&b[..if us > 0 { 8 } else { len as usize + 1 }]);
    if us > 0 {
        wr.put_u32_le(us);
    }
}
fn dt_parts(s: &str) -> Res<(u16, u8, u8, u8, u8, u8, u32)> {
    let b = s.as_bytes();
    let d2 = |i: usize| {
        let (a, c) = (
            b.get(i)?.checked_sub(b'0')?,
            b.get(i + 1)?.checked_sub(b'0')?,
        );
        (a < 10 && c < 10).then_some(a * 10 + c)
    };
    let fast = || {
        (b.len() >= 10 && b[4] == b'-' && b[7] == b'-').then_some(())?;
        let (y, m, d) = (u16::from(d2(0)?) * 100 + u16::from(d2(2)?), d2(5)?, d2(8)?);
        ((1..=12).contains(&m) && (1..=31).contains(&d)).then_some(())?;
        if b.len() == 10 {
            return Some((y, m, d, 0, 0, 0, 0));
        }
        let ts = b.len() >= 19 && matches!(b[10], b' ' | b'T') && b[13] == b':' && b[16] == b':';
        ts.then_some(())?;
        let (hh, mm, ss) = (d2(11)?, d2(14)?, d2(17)?);
        (hh < 24 && mm < 60 && ss < 60).then_some(())?;
        if b.len() == 19 {
            return Some((y, m, d, hh, mm, ss, 0));
        }
        (b[19] == b'.' && b[20..].iter().all(u8::is_ascii_digit)).then_some(())?;
        let dig = |i: usize| u32::from(b.get(20 + i).copied().unwrap_or(b'0') - b'0');
        Some((y, m, d, hh, mm, ss, (0..6).fold(0, |v, i| v * 10 + dig(i))))
    };
    match fast() {
        Some(p) => Ok(p),
        None => ts_parts(parse_timestamp_str(s).map_err(E::proto)?),
    }
}
fn ts_parts(us: i64) -> Res<(u16, u8, u8, u8, u8, u8, u32)> {
    let t = DateTime::<Utc>::from_timestamp_micros(us).ok_or_else(|| E::proto("TS"))?;
    let y = u16::try_from(t.year())
        .ok()
        .filter(|&v| v <= 9999)
        .ok_or_else(|| E::mysql(1292, "22007", "date out of range"))?;
    Ok((
        y,
        t.month() as u8,
        t.day() as u8,
        t.hour() as u8,
        t.minute() as u8,
        t.second() as u8,
        t.timestamp_subsec_micros(),
    ))
}

pub async fn write_text_resultset<S>(
    io: &mut PacketIo<S>,
    c: u32,
    db: &str,
    cols: &[Meta],
    rows: &[Row],
    st: u16,
    _: u16,
) -> Res<()> {
    io.w.datum_rs(db, WireOpts(c, st, false, false), cols, rows)
}
pub async fn write_binary_resultset<S>(
    io: &mut PacketIo<S>,
    c: u32,
    db: &str,
    cols: &[Meta],
    rows: &[Row],
    st: u16,
    _: u16,
) -> Res<()> {
    io.w.datum_rs(db, WireOpts(c, st, true, false), cols, rows)
}

pub fn decode_binary_params(
    d: &[u8],
    pos: &mut usize,
    n: usize,
    cached: &mut Vec<(u8, u8)>,
    long: &HashMap<u16, Vec<u8>>,
) -> Res<Vec<D>> {
    decode_binary_params_with_tz(d, pos, n, cached, long, &TimeZoneSpec::Utc)
}

pub fn decode_binary_params_with_tz(
    d: &[u8],
    pos: &mut usize,
    n: usize,
    cached: &mut Vec<(u8, u8)>,
    long: &HashMap<u16, Vec<u8>>,
    tz: &TimeZoneSpec,
) -> Res<Vec<D>> {
    if n == 0 {
        return Ok(vec![]);
    }
    let bm = take(d, pos, n.div_ceil(8))?;
    match take(d, pos, 1)?[0] {
        1 => {
            let raw = take(d, pos, n * 2)?;
            cached.clear();
            cached.extend(raw.as_chunks::<2>().0.iter().map(|&[a, b]| (a, b)));
        }
        0 => ensure!(cached.len() == n, E::proto("missing param types")),
        _ => return Err(E::proto("bad new_params_bound_flag")),
    }
    let mut out = Vec::with_capacity(n);
    for (i, &(fty, uf)) in cached.iter().enumerate() {
        out.push(if let Some(raw) = long.get(&(i as u16)) {
            if matches!(fty, 0xF9..=0xFC | 0x10) {
                D::Bytes(Bytes::copy_from_slice(raw))
            } else if fty == 0xF5 {
                let s = String::from_utf8(raw.clone());
                D::String(s.map_err(|_| E::mysql(1366, "HY000", "UTF-8"))?)
            } else {
                // Go go-sql-driver/mysql (`0xFE`) and Node mysql2 (`0xFD`) send raw []byte/Buffer
                // binary payloads with string field types; fall back cleanly to Bytes when non-UTF-8.
                match String::from_utf8(raw.clone()) {
                    Ok(s) => D::String(s),
                    Err(err) => D::Bytes(Bytes::from(err.into_bytes())),
                }
            }
        } else if (bm[i / 8] & (1 << (i % 8))) != 0 || fty == 0x06 {
            D::Null
        } else {
            decode_param(d, pos, fty, uf & 0x80 != 0, tz)?
        });
    }
    Ok(out)
}

fn decode_param(d: &[u8], p: &mut usize, fty: u8, u: bool, tz: &TimeZoneSpec) -> Res<D> {
    let e_dt = || E::mysql(1292, "22007", "bad datetime");
    let rd_str = |p: &mut usize| -> Res<&str> {
        std::str::from_utf8(read_lenenc_bytes(d, p)?).map_err(|_| E::mysql(1366, "HY000", "UTF-8"))
    };
    let u32_ = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap());
    Ok(match fty {
        0x01 | 0x02 | 0x0D | 0x03 | 0x09 | 0x08 => {
            let n = [0, 1, 2, 4, 0, 0, 0, 0, 8, 4, 0, 0, 0, 2][fty as usize];
            let mut a = [0u8; 8];
            a[..n].copy_from_slice(take(d, p, n)?);
            let (v, sh) = (u64::from_le_bytes(a), 64 - n * 8);
            match (u, n) {
                (true, 8) => D::UInt64(v),
                (true, _) => D::Int64(v as i64),
                _ => D::Int64(((v as i64) << sh) >> sh),
            }
        }
        0x04 => {
            let v = f64::from(f32::from_le_bytes(take(d, p, 4)?.try_into().unwrap()));
            ensure!(v.is_finite(), E::mysql(1264, "22003", "non-finite float"));
            D::Float64(v)
        }
        0x05 => {
            let v = f64::from_le_bytes(take(d, p, 8)?.try_into().unwrap());
            ensure!(v.is_finite(), E::mysql(1264, "22003", "non-finite float"));
            D::Float64(v)
        }
        0x0A | 0x0C | 0x07 => {
            let len = take(d, p, 1)?[0] as usize;
            let r = take(d, p, len)?;
            ensure!(matches!(len, 4 | 7 | 11), e_dt());
            let y_u16 = u16::from_le_bytes([r[0], r[1]]);
            ensure!(y_u16 <= 9999, e_dt());
            let nd = NaiveDate::from_ymd_opt(i32::from(y_u16), r[2] as u32, r[3] as u32)
                .ok_or_else(e_dt)?;
            if fty == 0x0A {
                D::Date(nd.num_days_from_ce() - 719_163)
            } else {
                let g = |i| r.get(i).copied().unwrap_or(0) as u32;
                let us = if len == 11 { u32_(&r[7..]) } else { 0 };
                let wall_us = nd
                    .and_hms_micro_opt(g(4), g(5), g(6), us)
                    .ok_or_else(e_dt)?
                    .and_utc()
                    .timestamp_micros();
                let eff_us = if fty == MYSQL_TYPE_TIMESTAMP {
                    tz.local_to_utc_micros(wall_us)
                } else {
                    wall_us
                };
                D::Timestamp(eff_us)
            }
        }
        0x0B => {
            let len = take(d, p, 1)?[0] as usize;
            let r = take(d, p, len)?;
            if len == 0 {
                return Ok(D::Time(0));
            }
            ensure!(matches!(len, 8 | 12), E::proto("invalid TIME"));
            ensure!(
                r[5] < 24 && r[6] < 60 && r[7] < 60,
                E::mysql(1292, "22007", "invalid TIME")
            );
            let us = if len == 12 { u32_(&r[8..]) } else { 0 };
            ensure!(us < 1_000_000, E::mysql(1292, "22007", "invalid TIME"));
            let total_secs = (u64::from(u32_(&r[1..])) * 24 + u64::from(r[5])) * 3600
                + u64::from(r[6]) * 60
                + u64::from(r[7]);
            let abs_us = total_secs
                .checked_mul(1_000_000)
                .and_then(|v| v.checked_add(u64::from(us)))
                .filter(|&v| v <= MAX_TIME_US as u64)
                .ok_or_else(|| E::mysql(1292, "22007", "TIME out of range"))?;
            let signed = if r[0] != 0 {
                -(abs_us as i64)
            } else {
                abs_us as i64
            };
            D::Time(signed)
        }
        0x00 | 0xF6 => {
            let s = rd_str(p)?.trim();
            // Reject overly long decimal payloads BEFORE BigDecimal::from_str to prevent BigInt O(N^2) DoS,
            // and enforce <= 65 digits/scale matching simpledb-common so values never fall through to Jsonb.
            ensure!(
                !s.is_empty() && s.len() <= 256,
                E::mysql(1366, "22003", "DECIMAL out of range")
            );
            let bd = s
                .parse::<BigDecimal>()
                .map_err(|_| E::mysql(1366, "22003", "DECIMAL"))?;
            ensure!(
                bd.digits() <= 65 && bd.fractional_digit_count().unsigned_abs() <= 65,
                E::mysql(1366, "22003", "DECIMAL out of range")
            );
            D::exact_decimal(bd)
        }
        0xF9..=0xFC | 0x10 => D::Bytes(Bytes::copy_from_slice(read_lenenc_bytes(d, p)?)),
        0xF5 => D::String(rd_str(p)?.into()),
        0x0F | 0xF7 | 0xF8 | 0xFD | 0xFE => {
            let raw = read_lenenc_bytes(d, p)?;
            match std::str::from_utf8(raw) {
                Ok(s) => D::String(s.into()),
                Err(_) => D::Bytes(Bytes::copy_from_slice(raw)),
            }
        }
        o => return Err(E::mysql(1235, "42000", format!("bad param 0x{o:02x}"))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latent_parse_quoted_type_members_backslash_before_multibyte_utf8_no_panic() {
        let members = parse_quoted_type_members(r"'a\中b','\😀','ok'");
        assert_eq!(members, vec!["a中b", "😀", "ok"]);
        let ty = col_ty_from_simpledb(r"ENUM('a\中','\🚀')", &[], 0);
        assert_eq!(ty.0, MYSQL_TYPE_STRING);
        assert_ne!(ty.1 & ENUM_FLAG, 0);
    }
}
