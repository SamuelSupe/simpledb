//! Wave 2 MySQL 8.0 / 8.4 compatibility integration suite:
//! - `COM_STMT_PREPARE` upstream describe (`num_columns`, rich `ColumnDefinition41`, `1146` fail-fast, `!CLIENT_DEPRECATE_EOF`)
//! - Wire field types (`CHAR`, `BINARY`, `VARBINARY`, `ENUM`, `MEDIUMINT`, `TINY/MEDIUM/LONG` TEXT/BLOB, `TIME`)
//! - 9 MiB BLOB binary upload (`SDQ1`) + oversize `413 -> 1153/08S01` + `SDM1` binary multi-statement BLOB preservation
//! - `UNLOCK TABLES` preserving tx + `SAVEPOINT` (`mysqldump --single-transaction`), bad DDL syntax not committing tx, `1213` deadlock tx clear
//! - Interceptor fixes: `SERIALIZABLE` -> `1235`, `SET time_zone` validation (`1298`) & `TIMESTAMP` TZ conversion (naive `DATETIME`),
//!   `SET GLOBAL` -> `1227`, `@@GLOBAL.*` static defaults, `SET @var = <expr>` eval, `FROM DUAL`, `REPLACE(@@sql_mode, ...)`,
//!   `SET max_allowed_packet` -> `1621`, `SET unique_checks=0` -> OK+Note, unknown `SET` -> `1193`, driver sysvars,
//!   `SERVER_STATUS_NO_BACKSLASH_ESCAPES`, `SRV_CAPS` (`CLIENT_LOCAL_FILES` on, `CLIENT_PS_MULTI_RESULTS` off), `CLIENT_FOUND_ROWS`, `SHOW WARNINGS`
//! - `COM_CHANGE_USER` (`0x11`), `COM_STMT_FETCH` (`0x1C`) + `CURSOR_TYPE_READ_ONLY`, `COM_PROCESS_KILL` (`0x0C`), `LOAD DATA LOCAL INFILE` (`0xFB`)
//! - Partitioned table dump (`POST /v1/dump/sessions` + scan)

use axum::{
    Json, Router,
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use bytes::{BufMut, BytesMut};
use serde_json::json;
use simpledb_mysql_proxy::{
    MysqlProxyConfig, StaticUserEntry,
    auth::{AUTH_PLUGIN_CACHING_SHA2, AUTH_PLUGIN_NATIVE, compute_caching_sha2_scramble},
    protocol::{
        AUTO_INCREMENT_FLAG, BINARY_FLAG, BLOB_FLAG, CHARSET_UTF8MB4_GENERAL_CI,
        CLIENT_CONNECT_WITH_DB, CLIENT_DEPRECATE_EOF, CLIENT_FOUND_ROWS, CLIENT_LOCAL_FILES,
        CLIENT_LONG_FLAG, CLIENT_LONG_PASSWORD, CLIENT_MULTI_RESULTS, CLIENT_MULTI_STATEMENTS,
        CLIENT_PLUGIN_AUTH, CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA, CLIENT_PROTOCOL_41,
        CLIENT_SECURE_CONNECTION, CLIENT_TRANSACTIONS, COM_CHANGE_USER, COM_PROCESS_KILL,
        COM_QUERY, COM_QUIT, COM_STMT_EXECUTE, COM_STMT_FETCH, COM_STMT_PREPARE,
        COM_STMT_SEND_LONG_DATA, CURSOR_TYPE_READ_ONLY, ENUM_FLAG, MYSQL_TYPE_BLOB,
        MYSQL_TYPE_INT24, MYSQL_TYPE_LONG, MYSQL_TYPE_LONGLONG, MYSQL_TYPE_STRING, MYSQL_TYPE_TIME,
        MYSQL_TYPE_TIMESTAMP, MYSQL_TYPE_VAR_STRING, NOT_NULL_FLAG, PRI_KEY_FLAG,
        SERVER_MORE_RESULTS_EXISTS, SERVER_STATUS_CURSOR_EXISTS, SERVER_STATUS_IN_TRANS,
        SERVER_STATUS_LAST_ROW_SENT, SERVER_STATUS_NO_BACKSLASH_ESCAPES, UNIQUE_KEY_FLAG,
        col_ty_from_simpledb, put_lenenc_bytes, read_lenenc_bytes, read_lenenc_int, read_nul_bytes,
    },
    start_mysql_proxy,
};
use simpledb_common::config::{AuthConfig, StorageConfig, TxnConfig};
use simpledb_server::{RunningNode, start_primary_node};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Clone)]
struct ParsedColDef {
    table: String,
    org_table: String,
    name: String,
    org_name: String,
    collation: u16,
    col_len: u32,
    field_type: u8,
    flags: u16,
    decimals: u8,
}

fn parse_col_def(pkt: &[u8]) -> ParsedColDef {
    let mut p = 0;
    let _catalog = read_lenenc_bytes(pkt, &mut p).unwrap();
    let _schema = read_lenenc_bytes(pkt, &mut p).unwrap();
    let table = String::from_utf8_lossy(read_lenenc_bytes(pkt, &mut p).unwrap()).into_owned();
    let org_table = String::from_utf8_lossy(read_lenenc_bytes(pkt, &mut p).unwrap()).into_owned();
    let name = String::from_utf8_lossy(read_lenenc_bytes(pkt, &mut p).unwrap()).into_owned();
    let org_name = String::from_utf8_lossy(read_lenenc_bytes(pkt, &mut p).unwrap()).into_owned();
    assert_eq!(pkt[p], 0x0c);
    p += 1;
    let collation = u16::from_le_bytes([pkt[p], pkt[p + 1]]);
    p += 2;
    let col_len = u32::from_le_bytes(pkt[p..p + 4].try_into().unwrap());
    p += 4;
    let field_type = pkt[p];
    p += 1;
    let flags = u16::from_le_bytes([pkt[p], pkt[p + 1]]);
    p += 2;
    let decimals = pkt[p];
    ParsedColDef {
        table,
        org_table,
        name,
        org_name,
        collation,
        col_len,
        field_type,
        flags,
        decimals,
    }
}

fn parse_err(pkt: &[u8]) -> (u16, String, String) {
    assert_eq!(pkt[0], 0xFF);
    let code = u16::from_le_bytes([pkt[1], pkt[2]]);
    let st = String::from_utf8_lossy(&pkt[4..9]).into_owned();
    let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
    (code, st, msg)
}

fn parse_ok(pkt: &[u8]) -> (u64, u64, u16, u16) {
    assert!(pkt[0] == 0x00 || pkt[0] == 0xFE);
    let mut p = 1;
    let aff = read_lenenc_int(pkt, &mut p).unwrap();
    let lid = read_lenenc_int(pkt, &mut p).unwrap();
    let fl = u16::from_le_bytes([pkt[p], pkt[p + 1]]);
    let warns = u16::from_le_bytes([pkt[p + 2], pkt[p + 3]]);
    (aff, lid, fl, warns)
}

struct WireClient {
    io: TcpStream,
    seq: u8,
    caps: u32,
    srv_caps: u32,
    nonce: [u8; 20],
}

impl WireClient {
    async fn connect(
        addr: SocketAddr,
        user: &str,
        password: &str,
        db: Option<&str>,
        extra_caps: u32,
        deprecate_eof: bool,
    ) -> Result<Self, (u16, String, String)> {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut c = Self {
            io: tcp,
            seq: 0,
            caps: 0,
            srv_caps: 0,
            nonce: [0; 20],
        };
        let init = c.read_pkt().await.unwrap();
        assert_eq!(init[0], 10);
        let mut p = 1;
        let _ver = read_nul_bytes(&init, &mut p).unwrap();
        p += 4; // conn_id
        c.nonce[..8].copy_from_slice(&init[p..p + 8]);
        p += 9; // salt1 + filler
        let cap_lo = u16::from_le_bytes([init[p], init[p + 1]]) as u32;
        p += 2;
        p += 1; // charset
        p += 2; // status
        let cap_hi = u16::from_le_bytes([init[p], init[p + 1]]) as u32;
        p += 2;
        c.srv_caps = cap_lo | (cap_hi << 16);
        p += 1; // auth_plugin_data_len
        p += 10; // reserved
        c.nonce[8..20].copy_from_slice(&init[p..p + 12]);

        let mut caps = CLIENT_LONG_PASSWORD
            | CLIENT_LONG_FLAG
            | CLIENT_PROTOCOL_41
            | CLIENT_TRANSACTIONS
            | CLIENT_SECURE_CONNECTION
            | CLIENT_MULTI_RESULTS
            | CLIENT_PLUGIN_AUTH
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | extra_caps;
        if deprecate_eof {
            caps |= CLIENT_DEPRECATE_EOF;
        }
        if db.is_some() {
            caps |= CLIENT_CONNECT_WITH_DB;
        }
        c.caps = caps;

        let auth = if password.is_empty() {
            Vec::new()
        } else {
            compute_caching_sha2_scramble(password, &c.nonce).to_vec()
        };
        let mut r = BytesMut::new();
        r.put_u32_le(caps);
        r.put_u32_le(64 * 1024 * 1024);
        r.put_u8(CHARSET_UTF8MB4_GENERAL_CI as u8);
        r.put_slice(&[0; 23]);
        r.put_slice(user.as_bytes());
        r.put_u8(0);
        put_lenenc_bytes(&mut r, &auth);
        if let Some(d) = db {
            r.put_slice(d.as_bytes());
            r.put_u8(0);
        }
        r.put_slice(AUTH_PLUGIN_CACHING_SHA2.as_bytes());
        r.put_u8(0);
        c.write_pkt(&r).await;

        loop {
            let rep = c.read_pkt().await.unwrap();
            match rep[0] {
                0x00 => return Ok(c),
                0x01 if rep.get(1) == Some(&0x03) => continue, // fast auth ok -> read OK next
                0xFF => return Err(parse_err(&rep)),
                other => panic!("unexpected auth reply 0x{other:02x}: {rep:?}"),
            }
        }
    }

    async fn read_pkt(&mut self) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        loop {
            let mut h = [0u8; 4];
            match self.io.read_exact(&mut h).await {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof && out.is_empty() => {
                    return None;
                }
                Err(e) => panic!("read hdr: {e}"),
            }
            let len = (h[0] as usize) | ((h[1] as usize) << 8) | ((h[2] as usize) << 16);
            self.seq = h[3].wrapping_add(1);
            let start = out.len();
            out.resize(start + len, 0);
            self.io.read_exact(&mut out[start..]).await.unwrap();
            if len < 0xFF_FFFF {
                return Some(out);
            }
        }
    }

    async fn write_pkt(&mut self, mut p: &[u8]) {
        loop {
            let chunk = p.len().min(0xFF_FFFF);
            let mut h = [0u8; 4];
            h[0] = chunk as u8;
            h[1] = (chunk >> 8) as u8;
            h[2] = (chunk >> 16) as u8;
            h[3] = self.seq;
            self.seq = self.seq.wrapping_add(1);
            self.io.write_all(&h).await.unwrap();
            self.io.write_all(&p[..chunk]).await.unwrap();
            p = &p[chunk..];
            if chunk < 0xFF_FFFF {
                break;
            }
        }
    }

    async fn read_one_text_result(
        &mut self,
    ) -> Result<(u16, u64, u16, Vec<ParsedColDef>, Vec<Vec<Option<Vec<u8>>>>), (u16, String, String)>
    {
        let first = self.read_pkt().await.unwrap();
        match first[0] {
            0xFF => Err(parse_err(&first)),
            0x00 => {
                let (aff, _, fl, warns) = parse_ok(&first);
                Ok((fl, aff, warns, vec![], vec![]))
            }
            _ => {
                let mut p = 0;
                let nc = read_lenenc_int(&first, &mut p).unwrap() as usize;
                let mut cols = Vec::with_capacity(nc);
                for _ in 0..nc {
                    cols.push(parse_col_def(&self.read_pkt().await.unwrap()));
                }
                if self.caps & CLIENT_DEPRECATE_EOF == 0 {
                    let eof = self.read_pkt().await.unwrap();
                    assert_eq!(eof[0], 0xFE);
                }
                let mut rows = Vec::new();
                let (fl, warns) = loop {
                    let pkt = self.read_pkt().await.unwrap();
                    if pkt[0] == 0xFE && pkt.len() < 9 {
                        if self.caps & CLIENT_DEPRECATE_EOF != 0 {
                            let (_, _, fl, w) = parse_ok(&pkt);
                            break (fl, w);
                        } else {
                            let w = u16::from_le_bytes([pkt[1], pkt[2]]);
                            let fl = u16::from_le_bytes([pkt[3], pkt[4]]);
                            break (fl, w);
                        }
                    }
                    if pkt[0] == 0xFF {
                        return Err(parse_err(&pkt));
                    }
                    let mut q = 0;
                    let mut row = Vec::with_capacity(nc);
                    for _ in 0..nc {
                        if pkt[q] == 0xFB {
                            q += 1;
                            row.push(None);
                        } else {
                            row.push(Some(read_lenenc_bytes(&pkt, &mut q).unwrap().to_vec()));
                        }
                    }
                    rows.push(row);
                };
                Ok((fl, 0, warns, cols, rows))
            }
        }
    }

    async fn query_raw(
        &mut self,
        sql: &str,
    ) -> Result<(u16, u64, u16, Vec<ParsedColDef>, Vec<Vec<Option<Vec<u8>>>>), (u16, String, String)>
    {
        self.seq = 0;
        let mut b = Vec::with_capacity(1 + sql.len());
        b.push(COM_QUERY);
        b.extend_from_slice(sql.as_bytes());
        self.write_pkt(&b).await;
        self.read_one_text_result().await
    }

    async fn query(
        &mut self,
        sql: &str,
    ) -> Result<(u16, Vec<String>, Vec<Vec<Option<String>>>), (u16, String, String)> {
        let (fl, _, _, cols, raw_rows) = self.query_raw(sql).await?;
        let names = cols.into_iter().map(|c| c.name).collect();
        let rows = raw_rows
            .into_iter()
            .map(|r| {
                r.into_iter()
                    .map(|v| v.map(|b| String::from_utf8_lossy(&b).into_owned()))
                    .collect()
            })
            .collect();
        Ok((fl, names, rows))
    }

    async fn prepare(
        &mut self,
        sql: &str,
    ) -> Result<(u32, Vec<ParsedColDef>, Vec<ParsedColDef>), (u16, String, String)> {
        self.seq = 0;
        let mut b = Vec::with_capacity(1 + sql.len());
        b.push(COM_STMT_PREPARE);
        b.extend_from_slice(sql.as_bytes());
        self.write_pkt(&b).await;
        let ok = self.read_pkt().await.unwrap();
        if ok[0] == 0xFF {
            return Err(parse_err(&ok));
        }
        assert_eq!(ok[0], 0x00);
        let id = u32::from_le_bytes(ok[1..5].try_into().unwrap());
        let nc = u16::from_le_bytes(ok[5..7].try_into().unwrap()) as usize;
        let np = u16::from_le_bytes(ok[7..9].try_into().unwrap()) as usize;
        let mut params = Vec::with_capacity(np);
        if np > 0 {
            for _ in 0..np {
                params.push(parse_col_def(&self.read_pkt().await.unwrap()));
            }
            if self.caps & CLIENT_DEPRECATE_EOF == 0 {
                let eof = self.read_pkt().await.unwrap();
                assert_eq!(eof[0], 0xFE, "expected EOF after PREPARE params");
            }
        }
        let mut cols = Vec::with_capacity(nc);
        if nc > 0 {
            for _ in 0..nc {
                cols.push(parse_col_def(&self.read_pkt().await.unwrap()));
            }
            if self.caps & CLIENT_DEPRECATE_EOF == 0 {
                let eof = self.read_pkt().await.unwrap();
                assert_eq!(eof[0], 0xFE, "expected EOF after PREPARE columns");
            }
        }
        Ok((id, cols, params))
    }

    async fn quit(mut self) {
        self.seq = 0;
        self.write_pkt(&[COM_QUIT]).await;
    }
}

async fn start_primary_and_proxy(
    cfg_fn: impl FnOnce(&mut MysqlProxyConfig),
) -> (RunningNode, simpledb_mysql_proxy::RunningMysqlProxy) {
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig::default(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let mut cfg = MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        ..MysqlProxyConfig::default()
    };
    cfg_fn(&mut cfg);
    let proxy = start_mysql_proxy(cfg).await.unwrap();
    (primary, proxy)
}

#[tokio::test]
async fn wave2_prepare_metadata_1146_and_enriched_col_defs() {
    // Unit-level wire type / length checks for CHAR, BINARY, VARBINARY, ENUM, MEDIUMINT, TEXT/BLOB sizes.
    assert_eq!(col_ty_from_simpledb("CHAR(8)", &[], 0).0, MYSQL_TYPE_STRING);
    let (b_ft, b_fl, _, _) = col_ty_from_simpledb("BINARY(4)", &[], 0);
    assert_eq!(b_ft, MYSQL_TYPE_STRING);
    assert_ne!(b_fl & BINARY_FLAG, 0);
    assert_eq!(b_fl & BLOB_FLAG, 0, "BINARY(N) must not set BLOB_FLAG");
    let (vb_ft, vb_fl, _, _) = col_ty_from_simpledb("VARBINARY(16)", &[], 0);
    assert_eq!(vb_ft, MYSQL_TYPE_VAR_STRING);
    assert_ne!(vb_fl & BINARY_FLAG, 0);
    assert_eq!(vb_fl & BLOB_FLAG, 0, "VARBINARY(N) must not set BLOB_FLAG");
    let (e_ft, e_fl, _, _) = col_ty_from_simpledb("ENUM('a','b')", &[], 0);
    assert_eq!(e_ft, MYSQL_TYPE_STRING);
    assert_ne!(e_fl & ENUM_FLAG, 0);
    assert_eq!(col_ty_from_simpledb("MEDIUMINT", &[], 0).0, MYSQL_TYPE_INT24);
    assert_eq!(col_ty_from_simpledb("TINYTEXT", &[], 0).2, 255 * 4);
    assert_eq!(col_ty_from_simpledb("TEXT", &[], 0).2, 65_535 * 4);
    assert_eq!(col_ty_from_simpledb("MEDIUMTEXT", &[], 0).2, 16_777_215 * 4);
    assert_eq!(col_ty_from_simpledb("LONGTEXT", &[], 0).2, u32::MAX);
    assert_eq!(col_ty_from_simpledb("TINYBLOB", &[], 0).2, 255);
    assert_eq!(col_ty_from_simpledb("BLOB", &[], 0).2, 65_535);
    assert_eq!(col_ty_from_simpledb("MEDIUMBLOB", &[], 0).2, 16_777_215);
    assert_eq!(col_ty_from_simpledb("LONGBLOB", &[], 0).2, u32::MAX);

    let (primary, proxy) = start_primary_and_proxy(|_| {}).await;

    // Test BOTH deprecate_eof = false (legacy EOF packets) and deprecate_eof = true.
    let mut c_eof = WireClient::connect(proxy.addr, "root", "", None, 0, false)
        .await
        .unwrap();
    // 1. Handshake SRV_CAPS: CLIENT_LOCAL_FILES set, CLIENT_PS_MULTI_RESULTS (bit 18) cleared!
    assert_ne!(
        c_eof.srv_caps & CLIENT_LOCAL_FILES,
        0,
        "SRV_CAPS must advertise CLIENT_LOCAL_FILES"
    );
    assert_eq!(
        c_eof.srv_caps & (1 << 18),
        0,
        "SRV_CAPS must clear unsupported CLIENT_PS_MULTI_RESULTS"
    );

    // 2. COM_STMT_PREPARE against missing table must fail immediately with 1146 (42S02)!
    let err = c_eof
        .prepare("SELECT * FROM definitely_missing_tbl WHERE id = ?")
        .await
        .unwrap_err();
    assert_eq!((err.0, err.1.as_str()), (1146, "42S02"));

    c_eof
        .query(
            "CREATE TABLE rich_t (
                id INT AUTO_INCREMENT PRIMARY KEY,
                code CHAR(8) NOT NULL UNIQUE,
                bin_col BINARY(4),
                vbin_col VARBINARY(16),
                st ENUM('open','closed') NOT NULL,
                mid MEDIUMINT,
                t_col TIME,
                big_txt LONGTEXT
            )",
        )
        .await
        .unwrap();
    c_eof
        .query("INSERT INTO rich_t (code, bin_col, vbin_col, st, mid, t_col, big_txt) VALUES ('abc', X'01020304', X'AABB', 'open', 123456, '12:34:56', 'hello')")
        .await
        .unwrap();

    // 3. COM_STMT_PREPARE on real table returns real num_columns + ColumnDefinition41 + EOF!
    let (_sid, prep_cols, prep_params) = c_eof
        .prepare("SELECT id AS uid, code, bin_col, vbin_col, st, mid, t_col, big_txt FROM rich_t WHERE id = ?")
        .await
        .unwrap();
    assert_eq!(prep_params.len(), 1);
    assert_eq!(prep_cols.len(), 8);
    assert_eq!(prep_cols[0].name, "uid");
    assert_eq!(prep_cols[0].org_name, "id");
    assert_eq!(prep_cols[0].table, "rich_t");
    assert_eq!(prep_cols[0].org_table, "rich_t");
    assert_eq!(prep_cols[0].collation, 63);
    assert_eq!(prep_cols[0].decimals, 0);
    assert_ne!(prep_cols[0].flags & PRI_KEY_FLAG, 0);
    assert_ne!(prep_cols[0].flags & NOT_NULL_FLAG, 0);
    assert_ne!(prep_cols[0].flags & AUTO_INCREMENT_FLAG, 0);

    assert_eq!(prep_cols[1].field_type, MYSQL_TYPE_STRING);
    assert_eq!(prep_cols[1].collation, CHARSET_UTF8MB4_GENERAL_CI);
    assert_ne!(prep_cols[1].flags & UNIQUE_KEY_FLAG, 0);
    assert_ne!(prep_cols[1].flags & NOT_NULL_FLAG, 0);

    assert_eq!(prep_cols[2].field_type, MYSQL_TYPE_STRING);
    assert_ne!(prep_cols[2].flags & BINARY_FLAG, 0);
    assert_eq!(prep_cols[2].flags & BLOB_FLAG, 0);

    assert_eq!(prep_cols[3].field_type, MYSQL_TYPE_VAR_STRING);
    assert_ne!(prep_cols[3].flags & BINARY_FLAG, 0);
    assert_eq!(prep_cols[3].flags & BLOB_FLAG, 0);

    assert_eq!(prep_cols[4].field_type, MYSQL_TYPE_STRING);
    assert_ne!(prep_cols[4].flags & ENUM_FLAG, 0);

    // Wave 1 ddl.rs stores MEDIUMINT as INT until sql-ddl-meta merges DataType::MediumInt;
    // col_ty_from_simpledb("MEDIUMINT") -> MYSQL_TYPE_INT24 is verified above.
    assert!(matches!(prep_cols[5].field_type, MYSQL_TYPE_INT24 | MYSQL_TYPE_LONG));
    assert_eq!(prep_cols[6].field_type, MYSQL_TYPE_TIME);
    assert_eq!(prep_cols[7].field_type, MYSQL_TYPE_BLOB);
    assert_eq!(prep_cols[7].col_len, u32::MAX);

    // 4. Query execution also emits accurate ColumnDefinition41 metadata & wire types!
    let (_, _, _, qcols, qrows) = c_eof
        .query_raw("SELECT id, code, bin_col, vbin_col, st, mid, t_col, big_txt FROM rich_t")
        .await
        .unwrap();
    assert_eq!(qcols.len(), 8);
    assert_eq!(qcols[4].field_type, MYSQL_TYPE_STRING);
    assert_ne!(qcols[4].flags & ENUM_FLAG, 0);
    assert_eq!(qcols[6].field_type, MYSQL_TYPE_TIME);
    assert_eq!(qrows[0][6].as_deref(), Some(b"12:34:56".as_slice()));

    c_eof.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;

    // 5. End-to-end SDB2 enriched ColumnMeta wire decoding through proxy (table/org_table/org_name/flags/collation
    //    + CHAR/BINARY/VARBINARY/MEDIUMINT/LONGTEXT wire types & lengths).
    let sdb2_app = Router::new()
        .route("/v1/auth/me", get(|| async { Json(json!({"principal": "root", "role": "admin"})) }))
        .route(
            "/v1/query",
            post(|| async {
                use simpledb_common::{ColumnFlags as F, ColumnMeta, Datum};
                let mk = |name: &str, org: &str, ty: &str, flags: u16, cs: u16| ColumnMeta {
                    name: name.into(),
                    data_type: ty.into(),
                    table: Some("rich_t".into()),
                    org_table: Some("rich_t".into()),
                    org_name: Some(org.into()),
                    flags,
                    collation_id: cs,
                };
                let cols = vec![
                    mk("uid", "id", "INT", F::NOT_NULL | F::PRI_KEY | F::AUTO_INCREMENT | F::NUM, 63),
                    mk("code", "code", "CHAR(8)", F::NOT_NULL | F::UNIQUE_KEY, 45),
                    mk("bin_col", "bin_col", "BINARY(4)", F::BINARY, 63),
                    mk("vbin_col", "vbin_col", "VARBINARY(16)", F::BINARY, 63),
                    mk("mid", "mid", "MEDIUMINT", F::NUM, 63),
                    mk("big_txt", "big_txt", "LONGTEXT", F::BLOB, 45),
                ];
                let rows = vec![vec![
                    Datum::Int64(1),
                    Datum::String("abc".into()),
                    Datum::Bytes(bytes::Bytes::from_static(&[1, 2, 3, 4])),
                    Datum::Bytes(bytes::Bytes::from_static(&[0xAA, 0xBB])),
                    Datum::Int64(123_456),
                    Datum::String("hello".into()),
                ]];
                let body = simpledb_common::codec::encode_binary_query_resp(
                    &cols, &rows, 0, None, 1, 1, None,
                )
                .unwrap();
                (
                    StatusCode::OK,
                    [(
                        axum::http::header::CONTENT_TYPE,
                        simpledb_common::codec::WIRE_QUERY_BIN_CONTENT_TYPE,
                    )],
                    body,
                )
                    .into_response()
            }),
        );
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move { let _ = axum::serve(ln, sdb2_app).await; });
    let proxy2 = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{mock_addr}"),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut c2 = WireClient::connect(proxy2.addr, "root", "", None, 0, true)
        .await
        .unwrap();
    let (_, _, _, scols, srows) = c2.query_raw("SELECT * FROM rich_t").await.unwrap();
    assert_eq!(scols.len(), 6);
    assert_eq!((scols[0].name.as_str(), scols[0].org_name.as_str(), scols[0].table.as_str(), scols[0].org_table.as_str()), ("uid", "id", "rich_t", "rich_t"));
    assert_ne!(scols[0].flags & (PRI_KEY_FLAG | NOT_NULL_FLAG | AUTO_INCREMENT_FLAG), 0);
    assert_eq!(scols[1].field_type, MYSQL_TYPE_STRING);
    assert_eq!(scols[1].collation, CHARSET_UTF8MB4_GENERAL_CI);
    assert_ne!(scols[1].flags & UNIQUE_KEY_FLAG, 0);
    assert_eq!(scols[2].field_type, MYSQL_TYPE_STRING);
    assert_ne!(scols[2].flags & BINARY_FLAG, 0);
    assert_eq!(scols[2].flags & BLOB_FLAG, 0);
    assert_eq!(scols[3].field_type, MYSQL_TYPE_VAR_STRING);
    assert_ne!(scols[3].flags & BINARY_FLAG, 0);
    assert_eq!(scols[3].flags & BLOB_FLAG, 0);
    assert_eq!(scols[4].field_type, MYSQL_TYPE_INT24);
    assert_eq!(scols[5].field_type, MYSQL_TYPE_BLOB);
    assert_eq!(scols[5].col_len, u32::MAX);
    assert_eq!(srows[0][2].as_deref(), Some([1u8, 2, 3, 4].as_slice()));
    c2.quit().await;
    proxy2.shutdown().await;
    srv.abort();
}

#[tokio::test]
async fn wave2_9mib_blob_binary_upload_413_mapping_and_multistmt_blob() {
    let (primary, proxy) = start_primary_and_proxy(|_| {}).await;
    let mut c = WireClient::connect(
        proxy.addr,
        "root",
        "",
        None,
        CLIENT_MULTI_STATEMENTS,
        true,
    )
    .await
    .unwrap();
    c.query("CREATE TABLE blobs (id INT PRIMARY KEY, data LONGBLOB)")
        .await
        .unwrap();

    // 1. 9 MiB BLOB upload via COM_STMT_EXECUTE + COM_STMT_SEND_LONG_DATA (previously hit 16 MiB hex cliff!)
    let payload: Vec<u8> = (0..(9 * 1024 * 1024)).map(|i| ((i * 31) & 0xFF) as u8).collect();
    let (sid, _, _) = c
        .prepare("INSERT INTO blobs (id, data) VALUES (?, ?)")
        .await
        .unwrap();
    // Send 9 MiB in 1 MiB LONG_DATA chunks.
    for chunk in payload.chunks(1024 * 1024) {
        c.seq = 0;
        let mut ld = BytesMut::with_capacity(7 + chunk.len());
        ld.put_u8(COM_STMT_SEND_LONG_DATA);
        ld.put_u32_le(sid);
        ld.put_u16_le(1);
        ld.put_slice(chunk);
        c.write_pkt(&ld).await;
    }
    c.seq = 0;
    let mut ex = BytesMut::new();
    ex.put_u8(COM_STMT_EXECUTE);
    ex.put_u32_le(sid);
    ex.put_u8(0);
    ex.put_u32_le(1);
    ex.put_u8(0); // null bitmap
    ex.put_u8(1); // new params bound
    ex.put_slice(&[MYSQL_TYPE_LONGLONG, 0, MYSQL_TYPE_BLOB, 0]);
    ex.put_i64_le(1);
    c.write_pkt(&ex).await;
    let rep = c.read_pkt().await.unwrap();
    assert_eq!(rep[0], 0x00, "9 MiB BLOB upload failed: {:?}", parse_err(&rep));

    let (_, _, _, _, rows) = c
        .query_raw("SELECT data FROM blobs WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(rows[0][0].as_deref(), Some(payload.as_slice()));

    // 2. Multi-statement binary response (`SDM1`) preserves raw BLOB bytes in "ANY" column!
    c.seq = 0;
    let multi = b"SELECT X'DEADBEEF' AS raw_b; SELECT 1 AS ok";
    let mut cmd = Vec::with_capacity(1 + multi.len());
    cmd.push(COM_QUERY);
    cmd.extend_from_slice(multi);
    c.write_pkt(&cmd).await;
    let (fl1, _, _, _, r1) = c.read_one_text_result().await.unwrap();
    assert_ne!(fl1 & SERVER_MORE_RESULTS_EXISTS, 0);
    assert_eq!(
        r1[0][0].as_deref(),
        Some([0xDEu8, 0xAD, 0xBE, 0xEF].as_slice()),
        "multi-statement BLOB must preserve raw bytes instead of ASCII hex"
    );
    let (fl2, _, _, _, r2) = c.read_one_text_result().await.unwrap();
    assert_eq!(fl2 & SERVER_MORE_RESULTS_EXISTS, 0);
    assert_eq!(r2[0][0].as_deref(), Some(b"1".as_slice()));

    // 3. Multi-statement + BLOB tests complete; note: partitioned table dump is verified
    //    directly in `simpledb-server` unit tests (`dump::tests::dump_allows_partitioned_table_and_preserves_partition_ddl`).
    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;

    // 4. Upstream HTTP 413 maps cleanly to MySQL 1153 / 08S01 (not 2013)!
    let app = Router::new()
        .route("/v1/auth/me", get(|| async { Json(json!({"principal": "root", "role": "admin"})) }))
        .route(
            "/v1/query",
            post(|| async {
                (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    Json(json!({
                        "error": {
                            "code": 1153,
                            "sql_state": "08S01",
                            "message": "Got a packet bigger than 'max_allowed_packet' bytes"
                        }
                    })),
                )
                    .into_response()
            }),
        );
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move { let _ = axum::serve(ln, app).await; });
    let proxy2 = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{mock_addr}"),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut c2 = WireClient::connect(proxy2.addr, "root", "", None, 0, true)
        .await
        .unwrap();
    let err = c2.query("SELECT * FROM big").await.unwrap_err();
    assert_eq!((err.0, err.1.as_str()), (1153, "08S01"));
    c2.quit().await;
    proxy2.shutdown().await;
    srv.abort();
}

#[tokio::test]
async fn wave2_tx_unlock_tables_savepoint_bad_ddl_and_deadlock_1213() {
    let (primary, proxy) = start_primary_and_proxy(|_| {}).await;
    let mut c = WireClient::connect(proxy.addr, "root", "", None, 0, true)
        .await
        .unwrap();
    c.query("CREATE TABLE tx_t (id INT PRIMARY KEY, v VARCHAR(32))")
        .await
        .unwrap();

    // 1. mysqldump --single-transaction sequence: UNLOCK TABLES without prior LOCK TABLES
    //    must NOT commit active tx, preserving SERVER_STATUS_IN_TRANS so SAVEPOINT sp works!
    let (fl, _, _) = c
        .query("START TRANSACTION WITH CONSISTENT SNAPSHOT")
        .await
        .unwrap();
    assert_ne!(fl & SERVER_STATUS_IN_TRANS, 0);
    c.query("INSERT INTO tx_t VALUES (1, 'keep')").await.unwrap();
    let (fl_ul, _, _) = c.query("UNLOCK TABLES").await.unwrap();
    assert_ne!(
        fl_ul & SERVER_STATUS_IN_TRANS,
        0,
        "UNLOCK TABLES without held table locks must preserve SERVER_STATUS_IN_TRANS"
    );
    c.query("SAVEPOINT sp").await.expect("SAVEPOINT sp must not fail 1305");
    c.query("INSERT INTO tx_t VALUES (2, 'discard')").await.unwrap();
    c.query("ROLLBACK TO SAVEPOINT sp").await.unwrap();
    c.query("COMMIT").await.unwrap();
    let (_, _, rows) = c.query("SELECT id, v FROM tx_t ORDER BY id").await.unwrap();
    assert_eq!(rows, vec![vec![Some("1".into()), Some("keep".into())]]);

    // 2. LOCK TABLES followed by UNLOCK TABLES STILL implicitly commits active tx!
    c.query("BEGIN").await.unwrap();
    c.query("INSERT INTO tx_t VALUES (3, 'via_lock')").await.unwrap();
    let (fl_lt, _, _) = c.query("LOCK TABLES tx_t WRITE").await.unwrap();
    assert_eq!(fl_lt & SERVER_STATUS_IN_TRANS, 0);
    let (fl_ul2, _, _) = c.query("UNLOCK TABLES").await.unwrap();
    assert_eq!(fl_ul2 & SERVER_STATUS_IN_TRANS, 0);

    // 3. Syntax-error DDL inside open tx must NOT implicitly commit prior DML!
    c.query("BEGIN").await.unwrap();
    c.query("INSERT INTO tx_t VALUES (99, 'must_rollback')").await.unwrap();
    let err = c.query("CREATE TABLE bad_syn (").await.unwrap_err();
    assert_eq!(err.0, 1064, "bad DDL must return 1064 syntax error, got {err:?}");
    assert_eq!(
        proxy.metrics.active_transactions.load(Ordering::Relaxed),
        1,
        "failed DDL syntax error must NOT commit active tx"
    );
    c.query("ROLLBACK").await.unwrap();
    let (_, _, rows) = c.query("SELECT id FROM tx_t WHERE id = 99").await.unwrap();
    assert!(rows.is_empty(), "row 99 must have been rolled back!");

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;

    // 4. Mid-transaction deadlock (1213 / 40001) clears proxy tx state (SERVER_STATUS_IN_TRANS = 0)!
    let hits = Arc::new(AtomicUsize::new(0));
    let h2 = hits.clone();
    let app = Router::new()
        .route("/v1/auth/me", get(|| async { Json(json!({"principal": "root", "role": "admin"})) }))
        .route("/v1/tx/begin", post(|| async { Json(json!({"tx_id": "tx-dl", "read_lsn": 1})) }))
        .route("/v1/tx/rollback", post(|| async { Json(json!({"ok": true})) }))
        .route(
            "/v1/query",
            post(move || {
                let n = h2.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n != 1 {
                        (
                            StatusCode::OK,
                            Json(json!({"columns": [], "rows": [], "rows_affected": 1, "lsn": 2})),
                        )
                            .into_response()
                    } else {
                        (
                            StatusCode::CONFLICT,
                            Json(json!({
                                "error": {
                                    "code": 1213,
                                    "sql_state": "40001",
                                    "message": "Deadlock found when trying to get lock; try restarting transaction"
                                }
                            })),
                        )
                            .into_response()
                    }
                }
            }),
        );
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move { let _ = axum::serve(ln, app).await; });
    let proxy2 = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{mock_addr}"),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut c2 = WireClient::connect(proxy2.addr, "root", "", None, 0, true)
        .await
        .unwrap();
    c2.query("BEGIN").await.unwrap();
    c2.query("UPDATE t SET v = 1 WHERE id = 1").await.unwrap();
    assert_eq!(proxy2.metrics.active_transactions.load(Ordering::Relaxed), 1);
    let err = c2.query("UPDATE t SET v = 2 WHERE id = 2").await.unwrap_err();
    assert_eq!((err.0, err.1.as_str()), (1213, "40001"));
    assert_eq!(
        proxy2.metrics.active_transactions.load(Ordering::Relaxed),
        0,
        "1213 deadlock must clear proxy active transaction state"
    );
    let (fl_after, _, _) = c2.query("SELECT 1").await.unwrap();
    assert_eq!(
        fl_after & SERVER_STATUS_IN_TRANS,
        0,
        "SERVER_STATUS_IN_TRANS must be cleared after 1213 deadlock"
    );
    c2.quit().await;
    proxy2.shutdown().await;
    srv.abort();
}

#[tokio::test]
async fn wave2_interceptor_tz_global_serializable_user_vars_sysvars_and_found_rows() {
    let (primary, proxy) = start_primary_and_proxy(|_| {}).await;
    let mut c = WireClient::connect(proxy.addr, "root", "", None, 0, true)
        .await
        .unwrap();

    // 1. SERIALIZABLE rejected with 1235 (42000); READ UNCOMMITTED still safely upgrades to READ COMMITTED.
    for sql in [
        "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "SET transaction_isolation = 'SERIALIZABLE'",
    ] {
        let err = c.query(sql).await.unwrap_err();
        assert_eq!((err.0, err.1.as_str()), (1235, "42000"), "failed for {sql}");
    }
    c.query("SET SESSION TRANSACTION ISOLATION LEVEL READ UNCOMMITTED")
        .await
        .unwrap();
    let (_, _, rows) = c.query("SELECT @@transaction_isolation").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("READ-COMMITTED"));

    // 2. SET GLOBAL rejected with 1227 (42000), and @@GLOBAL.* reads static defaults, not session overrides!
    let err = c.query("SET GLOBAL autocommit = 0").await.unwrap_err();
    assert_eq!((err.0, err.1.as_str()), (1227, "42000"));
    let err = c.query("SET @@GLOBAL.sql_mode = ''").await.unwrap_err();
    assert_eq!((err.0, err.1.as_str()), (1227, "42000"));
    c.query("SET SESSION autocommit = 0").await.unwrap();
    let (_, _, rows) = c
        .query("SELECT @@SESSION.autocommit, @@GLOBAL.autocommit")
        .await
        .unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("0"));
    assert_eq!(rows[0][1].as_deref(), Some("1"));
    c.query("SET SESSION autocommit = 1").await.unwrap();

    // 3. Read-only max_allowed_packet (1621), unique_checks=0 (safe compat no-op + Note warning), unknown SET (1193), compat allowlist OK.
    assert_eq!(
        c.query("SET SESSION max_allowed_packet = 1048576").await.unwrap_err().0,
        1621
    );
    c.query("/*!40014 SET @OLD_UNIQUE_CHECKS=@@UNIQUE_CHECKS, UNIQUE_CHECKS=0 */")
        .await
        .unwrap();
    let (_, _, warns) = c.query("SHOW WARNINGS").await.unwrap();
    assert!(
        warns
            .iter()
            .any(|r| r.get(1).and_then(|v| v.as_deref()) == Some("1235")),
        "expected Note(1235) for unique_checks=0, got {warns:?}"
    );
    c.query("/*!40014 SET UNIQUE_CHECKS=@OLD_UNIQUE_CHECKS */")
        .await
        .unwrap();
    let (_, _, rows) = c.query("SELECT @@unique_checks").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("1"));
    assert_eq!(
        c.query("SET totally_unknown_var_xyz = 1").await.unwrap_err().0,
        1193
    );
    c.query("/*!80000 SET SESSION information_schema_stats_expiry=0 */")
        .await
        .unwrap();
    let (_, _, rows) = c
        .query("SELECT @@information_schema_stats_expiry")
        .await
        .unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("0"));
    c.query("SET SQL_NOTES = 0, SQL_QUOTE_SHOW_CREATE = 1")
        .await
        .unwrap();

    // 4. SET foreign_key_checks, innodb_lock_wait_timeout, group_concat_max_len + driver sysvars.
    c.query("SET foreign_key_checks = 0, innodb_lock_wait_timeout = 12, group_concat_max_len = 4096")
        .await
        .unwrap();
    let (_, _, rows) = c
        .query(
            "SELECT @@foreign_key_checks, @@innodb_lock_wait_timeout, @@group_concat_max_len, \
             @@gtid_mode, @@log_bin, @@binlog_format, @@innodb_version, @@max_connections, \
             @@explicit_defaults_for_timestamp, @@default_collation_for_utf8mb4, \
             @@character_set_database, @@collation_database, @@server_id, @@sql_require_primary_key",
        )
        .await
        .unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("0"));
    assert_eq!(rows[0][1].as_deref(), Some("12"));
    assert_eq!(rows[0][2].as_deref(), Some("4096"));
    assert_eq!(rows[0][3].as_deref(), Some("OFF"));
    assert_eq!(rows[0][4].as_deref(), Some("0"));
    assert_eq!(rows[0][5].as_deref(), Some("ROW"));
    assert_eq!(rows[0][6].as_deref(), Some("8.4.4"));
    assert!(rows[0][7].as_deref().unwrap().parse::<u64>().unwrap() >= 1);
    assert_eq!(rows[0][8].as_deref(), Some("1"));
    assert_eq!(rows[0][9].as_deref(), Some("utf8mb4_general_ci"));
    assert_eq!(rows[0][10].as_deref(), Some("utf8mb4"));
    assert_eq!(rows[0][11].as_deref(), Some("utf8mb4_general_ci"));
    assert_eq!(rows[0][12].as_deref(), Some("1"));
    assert_eq!(rows[0][13].as_deref(), Some("0"));

    // 5. SET @x = 1 + 2 evaluates expression (not raw string!), mixed @@var + NOW(), FROM DUAL, REPLACE(@@sql_mode, ...)
    c.query("SET @x = 1 + 2").await.unwrap();
    let (_, _, rows) = c.query("SELECT @x, @x + 10").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("3"));
    assert_eq!(rows[0][1].as_deref(), Some("13"));
    let (_, _, rows) = c.query("SELECT @@autocommit, NOW()").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("1"));
    assert!(rows[0][1].is_some());
    let (_, _, rows) = c.query("SELECT @@version FROM DUAL").await.unwrap();
    assert!(rows[0][0].as_deref().unwrap().starts_with("8.4.4-"));
    c.query("SET sql_mode = REPLACE(@@sql_mode, 'STRICT_TRANS_TABLES', 'NO_BACKSLASH_ESCAPES')")
        .await
        .unwrap();
    let (fl_nbe, _, rows) = c.query("SELECT @@sql_mode").await.unwrap();
    assert!(rows[0][0].as_deref().unwrap().contains("NO_BACKSLASH_ESCAPES"));
    assert_ne!(
        fl_nbe & SERVER_STATUS_NO_BACKSLASH_ESCAPES,
        0,
        "NO_BACKSLASH_ESCAPES must set SERVER_STATUS_NO_BACKSLASH_ESCAPES"
    );

    // 6. SET time_zone validation (1298) & TIMESTAMP text+binary TZ shift (DATETIME remains naive)!
    let err = c.query("SET time_zone = 'not_a_tz'").await.unwrap_err();
    assert_eq!((err.0, err.1.as_str()), (1298, "HY000"));
    c.query("CREATE TABLE tz_t (id INT PRIMARY KEY, ts TIMESTAMP, dt DATETIME)")
        .await
        .unwrap();
    c.query("INSERT INTO tz_t VALUES (1, '2025-01-01 00:00:00', '2025-01-01 00:00:00')")
        .await
        .unwrap();
    c.query("SET time_zone = '+08:00'").await.unwrap();
    let (_, _, rows) = c.query("SELECT ts, dt FROM tz_t WHERE id = 1").await.unwrap();
    assert_eq!(
        rows[0][0].as_deref(),
        Some("2025-01-01 08:00:00"),
        "TIMESTAMP must shift by +08:00"
    );
    assert_eq!(
        rows[0][1].as_deref(),
        Some("2025-01-01 00:00:00"),
        "DATETIME must remain naive wall-clock"
    );
    // Binary protocol TIMESTAMP read & bind under time_zone = '+08:00'!
    let (sid_r, _, _) = c.prepare("SELECT ts FROM tz_t WHERE id = 1").await.unwrap();
    c.seq = 0;
    let mut ex = BytesMut::new();
    ex.put_u8(COM_STMT_EXECUTE);
    ex.put_u32_le(sid_r);
    ex.put_u8(0);
    ex.put_u32_le(1);
    c.write_pkt(&ex).await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 1);
    let _cdef = c.read_pkt().await.unwrap();
    let brow = c.read_pkt().await.unwrap();
    // [0x00, null_bitmap, len=7, year_lo, year_hi, month, day, hour, min, sec]
    assert_eq!(brow[2], 7);
    assert_eq!(u16::from_le_bytes([brow[3], brow[4]]), 2025);
    assert_eq!((brow[5], brow[6], brow[7], brow[8], brow[9]), (1, 1, 8, 0, 0));
    assert_eq!(c.read_pkt().await.unwrap()[0], 0xFE);

    // Insert local 2025-01-01 10:00:00 via binary MYSQL_TYPE_TIMESTAMP under +08:00 -> stored as 02:00:00 UTC!
    let (sid_w, _, _) = c
        .prepare("INSERT INTO tz_t (id, ts, dt) VALUES (2, ?, '2025-01-01 10:00:00')")
        .await
        .unwrap();
    c.seq = 0;
    let mut exw = BytesMut::new();
    exw.put_u8(COM_STMT_EXECUTE);
    exw.put_u32_le(sid_w);
    exw.put_u8(0);
    exw.put_u32_le(1);
    exw.put_u8(0);
    exw.put_u8(1);
    exw.put_slice(&[MYSQL_TYPE_TIMESTAMP, 0]);
    exw.put_slice(&[7, 0xE9, 0x07, 1, 1, 10, 0, 0]); // 2025-01-01 10:00:00 local (+08:00)
    c.write_pkt(&exw).await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 0x00);
    c.query("SET time_zone = '+00:00'").await.unwrap();
    let (_, _, rows) = c.query("SELECT ts FROM tz_t WHERE id = 2").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("2025-01-01 02:00:00"));

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;

    // 7. CLIENT_FOUND_ROWS + real warning_count + SHOW WARNINGS via mock upstream returning rows_changed & warnings.
    let app = Router::new()
        .route("/v1/auth/me", get(|| async { Json(json!({"principal": "root", "role": "admin"})) }))
        .route(
            "/v1/query",
            post(|| async {
                Json(json!({
                    "columns": [],
                    "rows": [],
                    "rows_affected": 5,
                    "rows_changed": 2,
                    "warnings": [
                        {"level": "Warning", "code": 1265, "message": "Data truncated for column 'v' at row 1"}
                    ],
                    "lsn": 1
                }))
            }),
        );
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move { let _ = axum::serve(ln, app).await; });
    let proxy2 = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{mock_addr}"),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    // Without CLIENT_FOUND_ROWS -> affected_rows = rows_changed (2), warning_count = 1!
    let mut c_ch = WireClient::connect(proxy2.addr, "root", "", None, 0, true)
        .await
        .unwrap();
    let (_, aff, warns, _, _) = c_ch.query_raw("UPDATE t SET v = 1").await.unwrap();
    assert_eq!(aff, 2);
    assert_eq!(warns, 1);
    let (_, _, wrows) = c_ch.query("SHOW WARNINGS").await.unwrap();
    assert_eq!(wrows.len(), 1);
    assert_eq!(wrows[0][0].as_deref(), Some("Warning"));
    assert_eq!(wrows[0][1].as_deref(), Some("1265"));
    c_ch.quit().await;

    // With CLIENT_FOUND_ROWS -> affected_rows = rows_affected (5)!
    let mut c_fr = WireClient::connect(proxy2.addr, "root", "", None, CLIENT_FOUND_ROWS, true)
        .await
        .unwrap();
    let (_, aff_fr, warns_fr, _, _) = c_fr.query_raw("UPDATE t SET v = 1").await.unwrap();
    assert_eq!(aff_fr, 5);
    assert_eq!(warns_fr, 1);
    c_fr.quit().await;

    proxy2.shutdown().await;
    srv.abort();
}

#[tokio::test]
async fn wave2_change_user_cursors_kill_and_load_data_local() {
    let (primary, proxy) = start_primary_and_proxy(|cfg| {
        cfg.static_users = vec![
            StaticUserEntry {
                username: "alice".into(),
                password: "alicepw".into(),
                tenant: "default".into(),
                api_key: None,
                default_database: Some("default".into()),
                read_preference: None,
            },
            StaticUserEntry {
                username: "bob".into(),
                password: "bobpw".into(),
                tenant: "default".into(),
                api_key: None,
                default_database: Some("default".into()),
                read_preference: None,
            },
        ];
    })
    .await;

    let mut c = WireClient::connect(proxy.addr, "alice", "alicepw", None, CLIENT_LOCAL_FILES, true)
        .await
        .unwrap();
    let (_, _, rows) = c.query("SELECT USER()").await.unwrap();
    assert!(rows[0][0].as_deref().unwrap().starts_with("alice@"));

    // 1. COM_STMT_FETCH + CURSOR_TYPE_READ_ONLY (streaming 7 rows in batches of 3, 3, 1)!
    c.query("CREATE TABLE cur_t (id INT PRIMARY KEY, name VARCHAR(32))")
        .await
        .unwrap();
    c.query("INSERT INTO cur_t VALUES (1,'r1'),(2,'r2'),(3,'r3'),(4,'r4'),(5,'r5'),(6,'r6'),(7,'r7')")
        .await
        .unwrap();
    let (cur_sid, cur_cols, _) = c
        .prepare("SELECT id, name FROM cur_t ORDER BY id")
        .await
        .unwrap();
    assert_eq!(cur_cols.len(), 2);
    c.seq = 0;
    let mut ex = BytesMut::new();
    ex.put_u8(COM_STMT_EXECUTE);
    ex.put_u32_le(cur_sid);
    ex.put_u8(CURSOR_TYPE_READ_ONLY);
    ex.put_u32_le(1);
    c.write_pkt(&ex).await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 2);
    let _c1 = c.read_pkt().await.unwrap();
    let _c2 = c.read_pkt().await.unwrap();
    let hdr_eof = c.read_pkt().await.unwrap();
    assert_eq!(hdr_eof[0], 0xFE);
    let (_, _, hdr_fl, _) = parse_ok(&hdr_eof);
    assert_ne!(
        hdr_fl & SERVER_STATUS_CURSOR_EXISTS,
        0,
        "cursor open must set SERVER_STATUS_CURSOR_EXISTS"
    );

    let mut fetched = Vec::new();
    let mut batches = 0usize;
    loop {
        c.seq = 0;
        let mut f = BytesMut::new();
        f.put_u8(COM_STMT_FETCH);
        f.put_u32_le(cur_sid);
        f.put_u32_le(3);
        c.write_pkt(&f).await;
        batches += 1;
        let mut last = false;
        loop {
            let pkt = c.read_pkt().await.unwrap();
            if pkt[0] == 0xFE && pkt.len() < 9 {
                let (_, _, fl, _) = parse_ok(&pkt);
                if fl & SERVER_STATUS_LAST_ROW_SENT != 0 {
                    last = true;
                }
                break;
            }
            assert_eq!(pkt[0], 0x00);
            let id = i32::from_le_bytes(pkt[2..6].try_into().unwrap());
            let mut q = 6;
            let name = String::from_utf8_lossy(read_lenenc_bytes(&pkt, &mut q).unwrap()).into_owned();
            fetched.push((id, name));
        }
        if last {
            break;
        }
    }
    assert_eq!(batches, 3);
    assert_eq!(
        fetched,
        vec![
            (1, "r1".into()),
            (2, "r2".into()),
            (3, "r3".into()),
            (4, "r4".into()),
            (5, "r5".into()),
            (6, "r6".into()),
            (7, "r7".into()),
        ]
    );

    // 2. LOAD DATA LOCAL INFILE (0xFB handshake, quotes, escapes, \N NULL, IGNORE 1 LINES)!
    c.query("CREATE TABLE ldi_t (id INT PRIMARY KEY, name VARCHAR(64), note VARCHAR(64))")
        .await
        .unwrap();
    // Non-LOCAL LOAD DATA INFILE must be rejected cleanly with 1235.
    let err = c
        .query("LOAD DATA INFILE '/etc/passwd' INTO TABLE ldi_t")
        .await
        .unwrap_err();
    assert_eq!(err.0, 1235);

    let ldi_sql = "LOAD DATA LOCAL INFILE 'sample.csv' INTO TABLE ldi_t FIELDS TERMINATED BY ',' ENCLOSED BY '\"' LINES TERMINATED BY '\\n' IGNORE 1 LINES (id, name, note)";
    c.seq = 0;
    let mut cmd = Vec::with_capacity(1 + ldi_sql.len());
    cmd.push(COM_QUERY);
    cmd.extend_from_slice(ldi_sql.as_bytes());
    c.write_pkt(&cmd).await;
    let req = c.read_pkt().await.unwrap();
    assert_eq!(req[0], 0xFB, "expected LOCAL INFILE 0xFB request");
    assert_eq!(&req[1..], b"sample.csv");
    // Stream file in two chunks followed by empty terminator packet.
    c.write_pkt(b"id,name,note\n1,\"Alice, A\",\"line \\\"q\\\"\"\n2,\"Bob\",\\N\n").await;
    c.write_pkt(b"3,Charlie,ok\n").await;
    c.write_pkt(b"").await;
    let ok = c.read_pkt().await.unwrap();
    assert_eq!(ok[0], 0x00, "LOAD DATA LOCAL failed: {:?}", parse_err(&ok));
    let (aff, _, _, _) = parse_ok(&ok);
    assert_eq!(aff, 3);
    let (_, _, rows) = c
        .query("SELECT id, name, note FROM ldi_t ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![Some("1".into()), Some("Alice, A".into()), Some("line \"q\"".into())],
            vec![Some("2".into()), Some("Bob".into()), None],
            vec![Some("3".into()), Some("Charlie".into()), Some("ok".into())],
        ]
    );

    // 3. COM_CHANGE_USER (`0x11`) switches from alice -> bob cleanly and resets prepared statements!
    let bob_auth = compute_caching_sha2_scramble("bobpw", &c.nonce);
    c.seq = 0;
    let mut cu = BytesMut::new();
    cu.put_u8(COM_CHANGE_USER);
    cu.put_slice(b"bob\0");
    cu.put_u8(bob_auth.len() as u8);
    cu.put_slice(&bob_auth);
    cu.put_slice(b"default\0");
    cu.put_u16_le(CHARSET_UTF8MB4_GENERAL_CI);
    cu.put_slice(AUTH_PLUGIN_CACHING_SHA2.as_bytes());
    cu.put_u8(0);
    c.write_pkt(&cu).await;
    loop {
        let rep = c.read_pkt().await.unwrap();
        match rep[0] {
            0x00 => break,
            0x01 if rep.get(1) == Some(&0x03) => continue,
            other => panic!("unexpected COM_CHANGE_USER reply 0x{other:02x}: {rep:?}"),
        }
    }
    let (_, _, rows) = c.query("SELECT USER()").await.unwrap();
    assert!(rows[0][0].as_deref().unwrap().starts_with("bob@"));
    // Old prepared statement `cur_sid` must have been cleared on COM_CHANGE_USER!
    c.seq = 0;
    let mut ex_old = BytesMut::new();
    ex_old.put_u8(COM_STMT_EXECUTE);
    ex_old.put_u32_le(cur_sid);
    ex_old.put_u8(0);
    ex_old.put_u32_le(1);
    c.write_pkt(&ex_old).await;
    assert_eq!(parse_err(&c.read_pkt().await.unwrap()).0, 1243);

    // Wrong password in COM_CHANGE_USER fails with 1045 (28000) and closes connection.
    let mut c_bad = WireClient::connect(proxy.addr, "alice", "alicepw", None, 0, true)
        .await
        .unwrap();
    let bad_auth = compute_caching_sha2_scramble("wrongpw", &c_bad.nonce);
    c_bad.seq = 0;
    let mut cu_bad = BytesMut::new();
    cu_bad.put_u8(COM_CHANGE_USER);
    cu_bad.put_slice(b"bob\0");
    cu_bad.put_u8(bad_auth.len() as u8);
    cu_bad.put_slice(&bad_auth);
    cu_bad.put_slice(b"default\0");
    cu_bad.put_u16_le(CHARSET_UTF8MB4_GENERAL_CI);
    cu_bad.put_slice(AUTH_PLUGIN_NATIVE.as_bytes());
    cu_bad.put_u8(0);
    c_bad.write_pkt(&cu_bad).await;
    let rep = c_bad.read_pkt().await.unwrap();
    assert_eq!(parse_err(&rep).0, 1045);

    // 4. COM_PROCESS_KILL (`0x0C`) kills target connection cleanly!
    let mut victim = WireClient::connect(proxy.addr, "alice", "alicepw", None, 0, true)
        .await
        .unwrap();
    let (_, _, rows) = victim.query("SELECT CONNECTION_ID()").await.unwrap();
    let victim_cid: u32 = rows[0][0].as_deref().unwrap().parse().unwrap();

    c.seq = 0;
    let mut kill_pkt = BytesMut::new();
    kill_pkt.put_u8(COM_PROCESS_KILL);
    kill_pkt.put_u32_le(victim_cid);
    c.write_pkt(&kill_pkt).await;
    let krep = c.read_pkt().await.unwrap();
    assert_eq!(krep[0], 0x00, "COM_PROCESS_KILL failed: {krep:?}");

    // Victim connection should observe EOF shortly after kill.
    let closed = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        victim.read_pkt().await.is_none()
    })
    .await
    .unwrap_or(false);
    assert!(closed, "killed victim connection must close");

    // 5. Real proxy -> server -> simpledb-sql end-to-end: SHOW WARNINGS, CLIENT_FOUND_ROWS,
    //    foreign_key_checks=0, group_concat_max_len, and async GET_LOCK across two proxy clients!
    let (_, _, w_div, _, rows_div) = c.query_raw("SELECT 1 / 0").await.unwrap();
    assert_eq!(rows_div, vec![vec![None]]);
    assert_eq!(w_div, 1, "SELECT 1 / 0 must report warning_count = 1 via x-db-warnings");
    let (_, _, sw_rows) = c.query("SHOW WARNINGS").await.unwrap();
    assert_eq!(sw_rows.len(), 1);
    assert_eq!(sw_rows[0][0].as_deref(), Some("Warning"));
    assert_eq!(sw_rows[0][1].as_deref(), Some("1365"));

    c.query("CREATE TABLE e2e_rc (id INT PRIMARY KEY, v INT)").await.unwrap();
    c.query("INSERT INTO e2e_rc VALUES (1, 10)").await.unwrap();
    let (_, aff_no_change, _, _, _) = c.query_raw("UPDATE e2e_rc SET v = 10 WHERE id = 1").await.unwrap();
    assert_eq!(aff_no_change, 0, "without CLIENT_FOUND_ROWS, unchanged UPDATE must report 0");
    let mut c_found = WireClient::connect(proxy.addr, "alice", "alicepw", Some("default"), CLIENT_FOUND_ROWS, true)
        .await
        .unwrap();
    let (_, aff_found, _, _, _) = c_found.query_raw("UPDATE e2e_rc SET v = 10 WHERE id = 1").await.unwrap();
    assert_eq!(aff_found, 1, "with CLIENT_FOUND_ROWS, matched unchanged UPDATE must report 1");

    // foreign_key_checks=0 forwarded via session config / headers bypasses real server FK enforcement!
    c.query("CREATE TABLE e2e_p (id INT PRIMARY KEY)").await.unwrap();
    c.query("CREATE TABLE e2e_c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES e2e_p(id))")
        .await
        .unwrap();
    assert!(c.query("INSERT INTO e2e_c VALUES (1, 999)").await.is_err());
    c.query("SET foreign_key_checks = 0").await.unwrap();
    c.query("INSERT INTO e2e_c VALUES (1, 999)").await.unwrap();
    c.query("SET foreign_key_checks = 1").await.unwrap();

    // group_concat_max_len forwarded to server truncates GROUP_CONCAT + emits warning 1260!
    c.query("SET group_concat_max_len = 5").await.unwrap();
    c.query("CREATE TABLE e2e_gc (id INT PRIMARY KEY, s VARCHAR(16))").await.unwrap();
    c.query("INSERT INTO e2e_gc VALUES (1, 'aaa'), (2, 'bbb')").await.unwrap();
    let (_, _, w_gc, _, gc_rows) = c
        .query_raw("SELECT GROUP_CONCAT(s ORDER BY id SEPARATOR ',') FROM e2e_gc")
        .await
        .unwrap();
    assert_eq!(gc_rows, vec![vec![Some("aaa,b".into())]]);
    assert_eq!(w_gc, 1);
    let (_, _, sw_gc) = c.query("SHOW WARNINGS").await.unwrap();
    assert_eq!(sw_gc[0][1].as_deref(), Some("1260"));

    // Async GET_LOCK across two real proxy connections!
    let (_, _, gl1) = c.query("SELECT GET_LOCK('proxy_mig', 5)").await.unwrap();
    assert_eq!(gl1, vec![vec![Some("1".into())]]);
    let mut c_waiter = WireClient::connect(proxy.addr, "alice", "alicepw", Some("default"), 0, true)
        .await
        .unwrap();
    let waiter_task = tokio::spawn(async move {
        let res = c_waiter.query("SELECT GET_LOCK('proxy_mig', 5)").await.unwrap();
        c_waiter.quit().await;
        res.2
    });
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    let (_, _, rel) = c.query("SELECT RELEASE_LOCK('proxy_mig')").await.unwrap();
    assert_eq!(rel, vec![vec![Some("1".into())]]);
    assert_eq!(waiter_task.await.unwrap(), vec![vec![Some("1".into())]]);

    c_found.quit().await;
    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// End-to-end wire verification of all 11 live MySQL 8.4 verification fixes over real proxy + server.
#[tokio::test]
async fn wave3_live_proxy_11_bug_regressions() {
    let (primary, proxy) = start_primary_and_proxy(|_| {}).await;

    // Bug 5: Fresh connections executing IS_FREE_LOCK / IS_USED_LOCK / RELEASE_ALL_LOCKS as query #1!
    for q in [
        "SELECT IS_FREE_LOCK('fresh_k')",
        "SELECT IS_USED_LOCK('fresh_k')",
        "SELECT RELEASE_ALL_LOCKS()",
    ] {
        let mut fresh = WireClient::connect(proxy.addr, "root", "", Some("default"), 0, true)
            .await
            .unwrap();
        let (_, _, rows) = fresh.query(q).await.unwrap_or_else(|e| panic!("{q} failed on fresh conn: {e:?}"));
        assert_eq!(rows.len(), 1);
        fresh.quit().await;
    }

    let mut c = WireClient::connect(proxy.addr, "root", "", Some("default"), 0, true)
        .await
        .unwrap();

    // Bug 1 & 3: mysqldump query #1 (`information_schema_stats_expiry`), `UNIQUE_CHECKS=0/1`, `LOCK TABLES READ LOCAL`
    c.query("/*!80000 SET SESSION information_schema_stats_expiry=0 */").await.unwrap();
    c.query("/*!40014 SET @OLD_UNIQUE_CHECKS=@@UNIQUE_CHECKS, UNIQUE_CHECKS=0 */").await.unwrap();
    c.query("/*!40014 SET UNIQUE_CHECKS=@OLD_UNIQUE_CHECKS */").await.unwrap();

    // Bug 2: SHOW CREATE TABLE <view> returns 4 cols
    c.query("CREATE TABLE p_src (id INT PRIMARY KEY, a INT NOT NULL, ch CHAR(5), vc VARCHAR(5))").await.unwrap();
    c.query("INSERT INTO p_src VALUES (1, 10, 'abc  ', 'ok'), (2, 20, 'xy', 'hi')").await.unwrap();
    c.query("CREATE VIEW v_p_src AS SELECT id, a FROM p_src").await.unwrap();
    let (_, _, _, cols_v, rows_v) = c.query_raw("SHOW CREATE TABLE v_p_src").await.unwrap();
    assert_eq!(cols_v.len(), 4);
    assert_eq!(cols_v[0].name, "View");
    assert_eq!(rows_v.len(), 1);

    // Bug 3b: LOCK TABLES ... READ LOCAL
    c.query("LOCK TABLES p_src READ LOCAL").await.unwrap();
    let (_, _, rows) = c.query("SELECT COUNT(*) FROM p_src").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("2"));
    c.query("UNLOCK TABLES").await.unwrap();

    // Bug 4: SHOW TRIGGERS & SHOW CREATE TRIGGER emit `; END` and restore cleanly
    c.query("CREATE TABLE p_log (msg VARCHAR(64))").await.unwrap();
    c.query("CREATE TRIGGER trg_p AFTER INSERT ON p_src FOR EACH ROW BEGIN INSERT INTO p_log (msg) VALUES (CONCAT('id:', NEW.id)); END").await.unwrap();
    let (_, _, st_rows) = c.query("SHOW TRIGGERS").await.unwrap();
    assert!(st_rows[0][3].as_deref().unwrap().ends_with("; END"));
    let (_, _, sct_rows) = c.query("SHOW CREATE TRIGGER trg_p").await.unwrap();
    let dumped_trg = sct_rows[0][2].as_deref().unwrap().to_owned();
    assert!(dumped_trg.ends_with("; END"));
    c.query("DROP TRIGGER trg_p").await.unwrap();
    c.query(&dumped_trg).await.unwrap();

    // Bug 6: FROM-less LATERAL over wire
    let (_, _, lat_rows) = c
        .query("SELECT s.id, d.doubled FROM p_src s, LATERAL (SELECT s.a * 2 AS doubled) d ORDER BY s.id")
        .await
        .unwrap();
    assert_eq!(
        lat_rows,
        vec![
            vec![Some("1".into()), Some("20".into())],
            vec![Some("2".into()), Some("40".into())],
        ]
    );

    // Bug 7: ALTER TABLE options (including inside open tx)
    c.query("ALTER TABLE p_src COMMENT='ok'").await.unwrap();
    c.query("ALTER TABLE p_src ENGINE=InnoDB").await.unwrap();
    c.query("ALTER TABLE p_src DEFAULT CHARSET=utf8mb4").await.unwrap();
    c.query("BEGIN").await.unwrap();
    c.query("ALTER TABLE p_src COLLATE=utf8mb4_0900_ai_ci").await.unwrap();

    // Bug 8: FLOAT UNSIGNED & DECIMAL(5,2) UNSIGNED reject negatives with 1264 (22003)
    c.query("CREATE TABLE p_uns (id INT PRIMARY KEY, fu FLOAT UNSIGNED, du DECIMAL(5,2) UNSIGNED)").await.unwrap();
    let e_fu = c.query("INSERT INTO p_uns VALUES (1, -1.5, 1.00)").await.unwrap_err();
    assert_eq!((e_fu.0, e_fu.1.as_str()), (1264, "22003"));
    let e_du = c.query("INSERT INTO p_uns VALUES (2, 1.5, -0.01)").await.unwrap_err();
    assert_eq!((e_du.0, e_du.1.as_str()), (1264, "22003"));

    // Bug 9: Trigger SIGNAL SQLSTATE returns exact wire 1644 (45000)
    c.query("CREATE TABLE p_sig (id INT PRIMARY KEY, v INT)").await.unwrap();
    c.query("CREATE TRIGGER trg_p_sig BEFORE INSERT ON p_sig FOR EACH ROW BEGIN IF NEW.v < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'neg'; END IF; END").await.unwrap();
    let e_sig = c.query("INSERT INTO p_sig VALUES (1, -5)").await.unwrap_err();
    assert_eq!((e_sig.0, e_sig.1.as_str()), (1644, "45000"));
    assert_eq!(e_sig.2, "neg");

    // Bug 10: ONLY_FULL_GROUP_BY returns wire 1055 (42000)
    c.query("SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'").await.unwrap();
    let e_ofgb = c.query("SELECT a, vc FROM p_src GROUP BY a").await.unwrap_err();
    assert_eq!((e_ofgb.0, e_ofgb.1.as_str()), (1055, "42000"));

    // Bug 11: CHAR(5) wire 0xFE (MYSQL_TYPE_STRING), 1364/1406/1792 errnos, and whole-second DATETIME formatting
    let (_, _, _, cols_ch, rows_ch) = c.query_raw("SELECT ch, vc FROM p_src WHERE id = 1").await.unwrap();
    assert_eq!(cols_ch[0].field_type, MYSQL_TYPE_STRING, "CHAR(5) must wire as 0xFE (MYSQL_TYPE_STRING)");
    assert_eq!(cols_ch[1].field_type, MYSQL_TYPE_VAR_STRING, "VARCHAR(5) must wire as 0xFD");
    assert_eq!(rows_ch[0][0].as_deref(), Some(b"abc".as_slice()));

    let e_nodef = c.query("INSERT INTO p_src (id) VALUES (99)").await.unwrap_err();
    assert_eq!((e_nodef.0, e_nodef.1.as_str()), (1364, "HY000"));
    let e_long = c.query("INSERT INTO p_src VALUES (98, 1, 'a', '1234567890')").await.unwrap_err();
    assert_eq!((e_long.0, e_long.1.as_str()), (1406, "22001"));
    c.query("START TRANSACTION READ ONLY").await.unwrap();
    let e_ro = c.query("INSERT INTO p_src VALUES (97, 1, 'a', 'b')").await.unwrap_err();
    assert_eq!((e_ro.0, e_ro.1.as_str()), (1792, "25006"));
    c.query("ROLLBACK").await.unwrap();

    let (_, _, dt_rows) = c
        .query("SELECT TIMESTAMPADD(HOUR, 2, '2026-01-01 10:00:00'), CONVERT_TZ('2026-01-01 10:00:00', 'UTC', '+08:00'), ADDTIME('2026-01-01 10:00:00', '01:00:00')")
        .await
        .unwrap();
    assert_eq!(dt_rows[0][0].as_deref(), Some("2026-01-01 12:00:00"));
    assert_eq!(dt_rows[0][1].as_deref(), Some("2026-01-01 18:00:00"));
    assert_eq!(dt_rows[0][2].as_deref(), Some("2026-01-01 11:00:00"));

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}
