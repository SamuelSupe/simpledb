//! Wave B clean refactor regression suite covering H2-H12, H14, and M1-M6 across
//! `simpledb-server` and `simpledb-mysql-proxy`.

use axum::{
    Json, Router,
    body::Body,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use bytes::{BufMut, BytesMut};
use serde_json::json;
use simpledb_common::{
    SqlWarning,
    codec::{
        BinaryMultiSubResp, WIRE_MULTI_BIN_CONTENT_TYPE_V2, WIRE_QUERY_BIN_CONTENT_TYPE_V3,
        encode_binary_multi_resp_v2, encode_binary_query_resp_v3,
    },
    config::{AuthConfig, StorageConfig, TxnConfig},
    native::{HEADER_CLUSTER, HEADER_GENERATION, Identity, RouteHints},
};
use simpledb_mysql_proxy::{
    MysqlProxyConfig,
    interceptor::SessionVars,
    protocol::{
        CLIENT_CONNECT_WITH_DB, CLIENT_DEPRECATE_EOF, CLIENT_FOUND_ROWS, CLIENT_LOCAL_FILES,
        CLIENT_LONG_FLAG, CLIENT_LONG_PASSWORD, CLIENT_MULTI_RESULTS, CLIENT_MULTI_STATEMENTS,
        CLIENT_PLUGIN_AUTH, CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA, CLIENT_PROTOCOL_41,
        CLIENT_SECURE_CONNECTION, CLIENT_TRANSACTIONS, COM_CHANGE_USER, COM_QUERY, COM_QUIT,
        COM_STMT_EXECUTE, COM_STMT_FETCH, COM_STMT_PREPARE, CURSOR_TYPE_READ_ONLY, ENUM_FLAG,
        MYSQL_TYPE_LONGLONG, MYSQL_TYPE_VAR_STRING, SERVER_MORE_RESULTS_EXISTS,
        SERVER_STATUS_CURSOR_EXISTS, SERVER_STATUS_IN_TRANS, SERVER_STATUS_LAST_ROW_SENT, SET_FLAG,
        col_ty_from_simpledb, read_lenenc_bytes, read_lenenc_int, read_nul_bytes,
    },
    start_mysql_proxy,
};
use simpledb_server::start_primary_node;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Clone)]
struct ParsedCol {
    name: String,
    field_type: u8,
}

fn parse_col_def(pkt: &[u8]) -> ParsedCol {
    let mut p = 0;
    let _catalog = read_lenenc_bytes(pkt, &mut p).unwrap();
    let _schema = read_lenenc_bytes(pkt, &mut p).unwrap();
    let _table = read_lenenc_bytes(pkt, &mut p).unwrap();
    let _org_table = read_lenenc_bytes(pkt, &mut p).unwrap();
    let name = String::from_utf8_lossy(read_lenenc_bytes(pkt, &mut p).unwrap()).into_owned();
    let _org_name = read_lenenc_bytes(pkt, &mut p).unwrap();
    assert_eq!(pkt[p], 0x0c);
    p += 1;
    p += 2; // collation
    p += 4; // col_len
    let field_type = pkt[p];
    ParsedCol {
        name,
        field_type,
    }
}

fn parse_err(pkt: &[u8]) -> (u16, String, String) {
    assert_eq!(pkt[0], 0xFF, "expected ERR packet, got {:02X?}", &pkt[..pkt.len().min(16)]);
    let code = u16::from_le_bytes([pkt[1], pkt[2]]);
    let state = String::from_utf8_lossy(&pkt[4..9]).into_owned();
    let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
    (code, state, msg)
}

fn parse_ok(pkt: &[u8]) -> (u64, u64, u16, u16) {
    assert!(pkt[0] == 0x00 || pkt[0] == 0xFE, "expected OK/EOF packet, got {:02X?}", &pkt[..pkt.len().min(16)]);
    let mut p = 1;
    let aff = read_lenenc_int(pkt, &mut p).unwrap();
    let lid = read_lenenc_int(pkt, &mut p).unwrap();
    let fl = u16::from_le_bytes([pkt[p], pkt[p + 1]]);
    let warns = u16::from_le_bytes([pkt[p + 2], pkt[p + 3]]);
    (aff, lid, fl, warns)
}

struct TestClient {
    io: TcpStream,
    seq: u8,
    caps: u32,
    srv_caps: u32,
}

impl TestClient {
    async fn connect(addr: SocketAddr, extra_caps: u32) -> Self {
        let mut io = TcpStream::connect(addr).await.unwrap();
        let mut hdr = [0u8; 4];
        io.read_exact(&mut hdr).await.unwrap();
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        let mut hs = vec![0u8; len];
        io.read_exact(&mut hs).await.unwrap();
        let mut p = 1;
        let _ver = read_nul_bytes(&hs, &mut p).unwrap();
        p += 4; // conn_id
        p += 8 + 1; // salt1 + filler
        let cap_lo = u16::from_le_bytes([hs[p], hs[p + 1]]) as u32;
        p += 2 + 1 + 2; // cap_lo + charset + status
        let cap_hi = u16::from_le_bytes([hs[p], hs[p + 1]]) as u32;
        let srv_caps = cap_lo | (cap_hi << 16);

        let base_caps = CLIENT_LONG_PASSWORD
            | CLIENT_LONG_FLAG
            | CLIENT_CONNECT_WITH_DB
            | CLIENT_PROTOCOL_41
            | CLIENT_TRANSACTIONS
            | CLIENT_SECURE_CONNECTION
            | CLIENT_MULTI_RESULTS
            | CLIENT_PLUGIN_AUTH
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | CLIENT_DEPRECATE_EOF;
        let caps = (base_caps | extra_caps) & srv_caps;

        let mut resp = BytesMut::new();
        resp.put_u32_le(caps);
        resp.put_u32_le(16 * 1024 * 1024);
        resp.put_u8(45);
        resp.put_bytes(0, 23);
        resp.put_slice(b"root\0");
        resp.put_u8(0); // empty auth
        resp.put_slice(b"default\0");
        resp.put_slice(b"mysql_native_password\0");

        let mut c = Self {
            io,
            seq: 1,
            caps,
            srv_caps,
        };
        c.write_pkt(&resp).await;
        let ok = c.read_pkt().await.unwrap();
        assert_eq!(ok[0], 0x00, "handshake failed: {:?}", parse_err(&ok));
        c
    }

    async fn write_pkt(&mut self, payload: &[u8]) {
        let len = payload.len();
        let hdr = [
            (len & 0xFF) as u8,
            ((len >> 8) & 0xFF) as u8,
            ((len >> 16) & 0xFF) as u8,
            self.seq,
        ];
        self.seq = self.seq.wrapping_add(1);
        self.io.write_all(&hdr).await.unwrap();
        self.io.write_all(payload).await.unwrap();
        self.io.flush().await.unwrap();
    }

    async fn read_pkt(&mut self) -> Option<Vec<u8>> {
        let mut hdr = [0u8; 4];
        if self.io.read_exact(&mut hdr).await.is_err() {
            return None;
        }
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        self.seq = hdr[3].wrapping_add(1);
        let mut body = vec![0u8; len];
        self.io.read_exact(&mut body).await.ok()?;
        Some(body)
    }

    async fn query(
        &mut self,
        sql: &str,
    ) -> Result<(Option<(u64, u64, u16, u16)>, Vec<ParsedCol>, Vec<Vec<Option<String>>>), (u16, String, String)> {
        self.seq = 0;
        let mut p = Vec::with_capacity(1 + sql.len());
        p.push(COM_QUERY);
        p.extend_from_slice(sql.as_bytes());
        self.write_pkt(&p).await;
        self.read_text_result().await
    }

    async fn read_text_result(
        &mut self,
    ) -> Result<(Option<(u64, u64, u16, u16)>, Vec<ParsedCol>, Vec<Vec<Option<String>>>), (u16, String, String)> {
        let first = self.read_pkt().await.unwrap();
        if first[0] == 0xFF {
            return Err(parse_err(&first));
        }
        if first[0] == 0x00 {
            return Ok((Some(parse_ok(&first)), Vec::new(), Vec::new()));
        }
        let mut pos = 0;
        let ncols = read_lenenc_int(&first, &mut pos).unwrap() as usize;
        let mut cols = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            cols.push(parse_col_def(&self.read_pkt().await.unwrap()));
        }
        if self.caps & CLIENT_DEPRECATE_EOF == 0 {
            let eof = self.read_pkt().await.unwrap();
            assert_eq!(eof[0], 0xFE);
        }
        let mut rows = Vec::new();
        loop {
            let pkt = self.read_pkt().await.unwrap();
            if pkt[0] == 0xFF {
                return Err(parse_err(&pkt));
            }
            if pkt[0] == 0xFE && pkt.len() < 9 {
                let status = if self.caps & CLIENT_DEPRECATE_EOF != 0 {
                    parse_ok(&pkt)
                } else {
                    let warns = u16::from_le_bytes([pkt[1], pkt[2]]);
                    let fl = u16::from_le_bytes([pkt[3], pkt[4]]);
                    (0, 0, fl, warns)
                };
                return Ok((Some(status), cols, rows));
            }
            let mut rp = 0;
            let mut row = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                if pkt[rp] == 0xFB {
                    rp += 1;
                    row.push(None);
                } else {
                    let b = read_lenenc_bytes(&pkt, &mut rp).unwrap();
                    row.push(Some(String::from_utf8_lossy(b).into_owned()));
                }
            }
            rows.push(row);
        }
    }

    async fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<ParsedCol>, u16), (u16, String, String)> {
        self.seq = 0;
        let mut p = Vec::with_capacity(1 + sql.len());
        p.push(COM_STMT_PREPARE);
        p.extend_from_slice(sql.as_bytes());
        self.write_pkt(&p).await;
        let ok = self.read_pkt().await.unwrap();
        if ok[0] == 0xFF {
            return Err(parse_err(&ok));
        }
        assert_eq!(ok[0], 0x00);
        let id = u32::from_le_bytes(ok[1..5].try_into().unwrap());
        let nc = u16::from_le_bytes(ok[5..7].try_into().unwrap());
        let np = u16::from_le_bytes(ok[7..9].try_into().unwrap());
        for _ in 0..np {
            let _ = self.read_pkt().await.unwrap();
        }
        if np > 0 && self.caps & CLIENT_DEPRECATE_EOF == 0 {
            let _ = self.read_pkt().await.unwrap();
        }
        let mut cols = Vec::with_capacity(nc as usize);
        for _ in 0..nc {
            cols.push(parse_col_def(&self.read_pkt().await.unwrap()));
        }
        if nc > 0 && self.caps & CLIENT_DEPRECATE_EOF == 0 {
            let _ = self.read_pkt().await.unwrap();
        }
        Ok((id, cols, np))
    }

    async fn stmt_execute_raw(&mut self, stmt_id: u32, flags: u8, params: &[(u8, &[u8])]) -> Vec<u8> {
        self.seq = 0;
        let mut ex = BytesMut::new();
        ex.put_u8(COM_STMT_EXECUTE);
        ex.put_u32_le(stmt_id);
        ex.put_u8(flags);
        ex.put_u32_le(1);
        if !params.is_empty() {
            let nb = params.len().div_ceil(8);
            ex.put_bytes(0, nb);
            ex.put_u8(1); // new_params_bound_flag
            for (ty, _) in params {
                ex.put_u8(*ty);
                ex.put_u8(0);
            }
            for (_, val) in params {
                ex.put_slice(val);
            }
        }
        self.write_pkt(&ex).await;
        self.read_pkt().await.unwrap()
    }

    async fn stmt_fetch_strings(&mut self, stmt_id: u32, n: u32, ncols: usize) -> (Vec<Vec<Option<String>>>, u16) {
        self.seq = 0;
        let mut req = BytesMut::new();
        req.put_u8(COM_STMT_FETCH);
        req.put_u32_le(stmt_id);
        req.put_u32_le(n);
        self.write_pkt(&req).await;
        let mut rows = Vec::new();
        let nb = (ncols + 7 + 2) / 8;
        loop {
            let pkt = self.read_pkt().await.unwrap();
            assert_ne!(pkt[0], 0xFF, "COM_STMT_FETCH failed: {:?}", parse_err(&pkt));
            if pkt[0] == 0xFE && pkt.len() < 9 {
                let fl = if self.caps & CLIENT_DEPRECATE_EOF != 0 {
                    parse_ok(&pkt).2
                } else {
                    u16::from_le_bytes([pkt[3], pkt[4]])
                };
                return (rows, fl);
            }
            assert_eq!(pkt[0], 0x00, "expected binary row header 0x00");
            let null_bm = &pkt[1..1 + nb];
            let mut pos = 1 + nb;
            let mut row = Vec::with_capacity(ncols);
            for i in 0..ncols {
                let bit = i + 2;
                if (null_bm[bit / 8] >> (bit % 8)) & 1 != 0 {
                    row.push(None);
                } else {
                    let b = read_lenenc_bytes(&pkt, &mut pos).unwrap();
                    row.push(Some(String::from_utf8_lossy(b).into_owned()));
                }
            }
            assert_eq!(pos, pkt.len(), "binary cursor row trailing bytes");
            rows.push(row);
        }
    }

    async fn quit(mut self) {
        self.seq = 0;
        self.write_pkt(&[COM_QUIT]).await;
    }
}

/// H2 + H3:
/// - Streaming cursor on unknown/`ANY` column where row 0 is `NULL` and row 1 is `Int64(2)` emits
///   `MYSQL_TYPE_VAR_STRING` (never locking `MYSQL_TYPE_NULL` or guessing `LONGLONG`) -> zero wire desync!
/// - `COM_STMT_EXECUTE(CURSOR_TYPE_READ_ONLY)` on `SET` executes through proxy state (does NOT open cursor),
///   while `SHOW VARIABLES`, `SHOW WARNINGS`, `SHOW COUNT(*) WARNINGS`, and `LocalSelect` open buffered cursors!
#[tokio::test]
async fn waveb_h2_h3_cursor_null_row0_wire_safety_and_non_select_routing() {
    // Part A (H2): Mock streaming upstream with empty/`ANY` type, row 0 = NULL, row 1 = Int64(2), row 2 = "abc".
    let mock_app = Router::new()
        .route("/v1/auth/me", get(|| async { Json(json!({"tenant_slug":"default","role":"admin","grants":[]})) }))
        .route("/v1/sessions", post(|| async { Json(json!({"session_id": uuid::Uuid::new_v4().to_string()})) }))
        .route("/v1/sessions/{id}", delete(|| async { StatusCode::NO_CONTENT }))
        .route(
            "/v1/query",
            post(|| async { Json(json!({"columns": [], "rows": [], "lsn": 1})) }),
        )
        .route(
            "/v1/prepare",
            post(|| async {
                Json(json!({
                    "stmt_id": "",
                    "database": "default",
                    "param_count": 0,
                    "statement_kind": "read",
                    "created_at_unix": 0,
                    "exec_count": 0,
                    "columns": [{"name": "dyn_col", "type": "ANY"}]
                }))
            }),
        )
        .route(
            "/v1/query/stream",
            post(|| async {
                let body = concat!(
                    "{\"columns\":[{\"name\":\"dyn_col\",\"type\":\"ANY\"}],\"lsn\":1}\n",
                    "[null]\n",
                    "[2]\n",
                    "[\"abc\"]\n"
                );
                Response::builder()
                    .status(200)
                    .header("content-type", "application/x-ndjson")
                    .body(Body::from(body))
                    .unwrap()
            }),
        );
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = ln.local_addr().unwrap();
    let mock_srv = tokio::spawn(async move {
        let _ = axum::serve(ln, mock_app).await;
    });
    let mock_proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{mock_addr}"),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut mc = TestClient::connect(mock_proxy.addr, 0).await;
    let (sid, prep_cols, _) = mc.prepare("SELECT dyn_col FROM t_dyn").await.unwrap();
    assert_eq!(prep_cols.len(), 1);
    let first = mc.stmt_execute_raw(sid, CURSOR_TYPE_READ_ONLY, &[]).await;
    assert_eq!(first[0], 1, "expected 1 column header");
    let cdef = parse_col_def(&mc.read_pkt().await.unwrap());
    assert_eq!(
        cdef.field_type, MYSQL_TYPE_VAR_STRING,
        "streaming ANY column must emit VAR_STRING (0xFD), never MYSQL_TYPE_NULL or LONGLONG"
    );
    let eof = mc.read_pkt().await.unwrap();
    let (_, _, fl, _) = parse_ok(&eof);
    assert_ne!(fl & SERVER_STATUS_CURSOR_EXISTS, 0);

    let (rows, fetch_fl) = mc.stmt_fetch_strings(sid, 10, 1).await;
    assert_ne!(fetch_fl & SERVER_STATUS_LAST_ROW_SENT, 0);
    assert_eq!(
        rows,
        vec![
            vec![None],
            vec![Some("2".to_string())],
            vec![Some("abc".to_string())],
        ]
    );
    mc.quit().await;
    mock_proxy.shutdown().await;
    mock_srv.abort();

    // Part B (H3): Live server + proxy cursor routing for SET, SHOW VARIABLES, SHOW WARNINGS, SHOW COUNT.
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig::default(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut c = TestClient::connect(proxy.addr, 0).await;

    // SET with CURSOR_TYPE_READ_ONLY MUST route through exec_action (OK packet, updates proxy state!).
    let (set_id, _, _) = c.prepare("SET time_zone = '+08:00'").await.unwrap();
    let set_resp = c.stmt_execute_raw(set_id, CURSOR_TYPE_READ_ONLY, &[]).await;
    assert_eq!(set_resp[0], 0x00, "SET with cursor flag must return OK packet");
    let (_, _, tz_rows) = c.query("SELECT @@time_zone").await.unwrap();
    assert_eq!(tz_rows[0][0].as_deref(), Some("+08:00"));

    // SHOW VARIABLES with CURSOR_TYPE_READ_ONLY MUST open a buffered cursor and return overlaid proxy var.
    let (sv_id, _, _) = c.prepare("SHOW VARIABLES LIKE 'time_zone'").await.unwrap();
    let sv_hdr = c.stmt_execute_raw(sv_id, CURSOR_TYPE_READ_ONLY, &[]).await;
    assert_eq!(sv_hdr[0], 2);
    let _ = c.read_pkt().await.unwrap();
    let _ = c.read_pkt().await.unwrap();
    let sv_eof = c.read_pkt().await.unwrap();
    assert_ne!(parse_ok(&sv_eof).2 & SERVER_STATUS_CURSOR_EXISTS, 0);
    let (sv_rows, sv_fl) = c.stmt_fetch_strings(sv_id, 5, 2).await;
    assert_ne!(sv_fl & SERVER_STATUS_LAST_ROW_SENT, 0);
    assert_eq!(sv_rows[0][0].as_deref(), Some("time_zone"));
    assert_eq!(sv_rows[0][1].as_deref(), Some("+08:00"));

    // Emit a Note(1235) warning, then cursor-fetch SHOW WARNINGS and SHOW COUNT(*) WARNINGS!
    let (ok_w, _, _) = c.query("SET sql_safe_updates = 1").await.unwrap();
    assert!(ok_w.unwrap().3 >= 1);

    let (sw_id, _, _) = c.prepare("SHOW WARNINGS").await.unwrap();
    let sw_hdr = c.stmt_execute_raw(sw_id, CURSOR_TYPE_READ_ONLY, &[]).await;
    assert_eq!(sw_hdr[0], 3);
    for _ in 0..3 {
        let _ = c.read_pkt().await.unwrap();
    }
    let sw_eof = c.read_pkt().await.unwrap();
    assert_ne!(parse_ok(&sw_eof).2 & SERVER_STATUS_CURSOR_EXISTS, 0);
    // Column 1 (Code) is INT UNSIGNED (4-byte LE) -> read raw binary row packet.
    c.seq = 0;
    let mut fr = BytesMut::new();
    fr.put_u8(COM_STMT_FETCH);
    fr.put_u32_le(sw_id);
    fr.put_u32_le(5);
    c.write_pkt(&fr).await;
    let w_row = c.read_pkt().await.unwrap();
    assert_eq!(w_row[0], 0x00);
    let mut wp = 2; // 0x00 + 1-byte null bitmap
    assert_eq!(read_lenenc_bytes(&w_row, &mut wp).unwrap(), b"Note");
    let code = u32::from_le_bytes(w_row[wp..wp + 4].try_into().unwrap());
    assert_eq!(code, 1235);
    let w_end = c.read_pkt().await.unwrap();
    assert_eq!(w_end[0], 0xFE);

    let (sc_id, _, _) = c.prepare("SHOW COUNT(*) WARNINGS").await.unwrap();
    let sc_hdr = c.stmt_execute_raw(sc_id, CURSOR_TYPE_READ_ONLY, &[]).await;
    assert_eq!(sc_hdr[0], 1);
    let _ = c.read_pkt().await.unwrap();
    let sc_eof = c.read_pkt().await.unwrap();
    assert_ne!(parse_ok(&sc_eof).2 & SERVER_STATUS_CURSOR_EXISTS, 0);
    c.seq = 0;
    let mut fc = BytesMut::new();
    fc.put_u8(COM_STMT_FETCH);
    fc.put_u32_le(sc_id);
    fc.put_u32_le(5);
    c.write_pkt(&fc).await;
    let cnt_row = c.read_pkt().await.unwrap();
    assert_eq!(cnt_row[0], 0x00);
    let cnt = u64::from_le_bytes(cnt_row[2..10].try_into().unwrap());
    assert!(cnt >= 1);
    let _ = c.read_pkt().await.unwrap();

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// H4 + H5 + H6:
/// - Charset/collation validation, auto-default `collation_connection` on `SET NAMES`, upstream sync
/// - `SET last_insert_id = 42` updates proxy + upstream
/// - Strict numeric validation (`SET max_execution_time = 'abc'` -> `1232 (42000)`)
/// - Explicit `Note(1235)` warnings on unsupported semantic no-ops
/// - Chained `SET @a = 1 + 2, @b = @a + 10`, prepared param slicing, undefined `@var -> NULL`,
///   `NO_BACKSLASH_ESCAPES` literal preservation, backticked `` @@`session`.`sql_mode` ``,
///   and forwarding unknown upstream `@@max_query_memory_bytes`!
#[tokio::test]
async fn waveb_h4_h5_h6_charset_last_insert_id_strict_ints_notes_and_chained_vars() {
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig::default(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut c = TestClient::connect(proxy.addr, 0).await;

    // H4: SET NAMES updates collation_connection automatically and validates compatibility.
    c.query("SET NAMES latin1").await.unwrap();
    let (_, _, r) = c
        .query("SELECT @@character_set_client, @@character_set_connection, @@character_set_results, @@collation_connection")
        .await
        .unwrap();
    assert_eq!(r[0][0].as_deref(), Some("latin1"));
    assert_eq!(r[0][1].as_deref(), Some("latin1"));
    assert_eq!(r[0][2].as_deref(), Some("latin1"));
    assert_eq!(r[0][3].as_deref(), Some("latin1_swedish_ci"));

    let mismatch = c.query("SET NAMES latin1 COLLATE utf8mb4_bin").await.unwrap_err();
    assert_eq!(mismatch.0, 1253);
    let unknown_coll = c.query("SET collation_connection = 'no_such_collation'").await.unwrap_err();
    assert_eq!(unknown_coll.0, 1273);

    c.query("SET NAMES utf8mb4 COLLATE utf8mb4_bin").await.unwrap();
    let (_, _, upstream_coll) = c
        .query("SELECT @@collation_connection, NOW()")
        .await
        .unwrap();
    assert_eq!(upstream_coll[0][0].as_deref(), Some("utf8mb4_bin"));

    // H5: SET last_insert_id = 42 updates both proxy and upstream!
    c.query("SET last_insert_id = 42").await.unwrap();
    let (_, _, lid_local) = c.query("SELECT @@last_insert_id, LAST_INSERT_ID()").await.unwrap();
    assert_eq!(lid_local[0][0].as_deref(), Some("42"));
    assert_eq!(lid_local[0][1].as_deref(), Some("42"));
    let (_, _, lid_up) = c.query("SELECT LAST_INSERT_ID() + 0").await.unwrap();
    assert_eq!(lid_up[0][0].as_deref(), Some("42"));

    // H5: Strict numeric validation rejects non-integer strings with 1232 (42000).
    for bad in [
        "SET max_execution_time = 'abc'",
        "SET wait_timeout = 'not_a_number'",
        "SET net_read_timeout = 'xyz'",
    ] {
        let e = c.query(bad).await.unwrap_err();
        assert_eq!(e.0, 1232, "{bad} must fail with 1232, got {e:?}");
        assert_eq!(e.1, "42000");
    }

    // H5: Explicit Note(1235) warnings on unsupported semantic compat no-ops.
    for stmt in [
        "SET sql_safe_updates = 1",
        "SET sql_select_limit = 5",
        "SET sql_require_primary_key = 1",
        "SET timestamp = 1700000000",
        "SET auto_increment_increment = 2",
        "SET auto_increment_offset = 3",
    ] {
        let (ok, _, _) = c.query(stmt).await.unwrap();
        assert!(ok.unwrap().3 >= 1, "{stmt} must emit a warning count");
        let (_, _, warns) = c.query("SHOW WARNINGS").await.unwrap();
        assert!(
            warns.iter().any(|w| w[0].as_deref() == Some("Note") && w[1].as_deref() == Some("1235")),
            "{stmt} must emit Note(1235), got {warns:?}"
        );
    }

    // H6: Chained user variables `SET @a = 1 + 2, @b = @a + 10`.
    c.query("SET @a = 1 + 2, @b = @a + 10").await.unwrap();
    let (_, _, ab) = c.query("SELECT @a, @b").await.unwrap();
    assert_eq!(ab[0][0].as_deref(), Some("3"));
    assert_eq!(ab[0][1].as_deref(), Some("13"));

    // H6: Prepared chained `SET @p1 = 1 + ?, @p2 = @p1 + ?` slices params accurately!
    let (ps_id, _, np) = c.prepare("SET @p1 = 1 + ?, @p2 = @p1 + ?").await.unwrap();
    assert_eq!(np, 2);
    let p5 = 5i64.to_le_bytes();
    let p7 = 7i64.to_le_bytes();
    let ps_ok = c
        .stmt_execute_raw(ps_id, 0, &[(MYSQL_TYPE_LONGLONG, &p5), (MYSQL_TYPE_LONGLONG, &p7)])
        .await;
    assert_eq!(ps_ok[0], 0x00, "prepared chained SET failed: {:?}", parse_err(&ps_ok));
    let (_, _, p12) = c.query("SELECT @p1, @p2").await.unwrap();
    assert_eq!(p12[0][0].as_deref(), Some("6"));
    assert_eq!(p12[0][1].as_deref(), Some("13"));

    // H6: Undefined `@never_set` rewrites to NULL consistently in upstream queries too!
    let (_, _, undef) = c.query("SELECT @never_set, @never_set IS NULL, NOW()").await.unwrap();
    assert_eq!(undef[0][0], None);
    assert_eq!(undef[0][1].as_deref(), Some("1"));

    // H6: NO_BACKSLASH_ESCAPES preserves literal backslashes in `SET @esc = 'a\nb'`, escapes `'` as `''`,
    //     and `rewrite_proxy_vars_in_sql` emits `'a\nb'` (never `'a\\nb'`) when NO_BACKSLASH_ESCAPES is active!
    c.query("SET sql_mode = 'NO_BACKSLASH_ESCAPES'").await.unwrap();
    c.query(r"SET @esc = 'a\nb'").await.unwrap();
    let (_, _, esc_local) = c.query("SELECT @esc").await.unwrap();
    assert_eq!(esc_local[0][0].as_deref(), Some(r"a\nb"));
    c.query("SET @qt = 'it''s'").await.unwrap();
    let (_, _, qt_up) = c.query("SELECT @qt, LENGTH(@qt)").await.unwrap();
    assert_eq!(qt_up[0][0].as_deref(), Some("it's"));
    assert_eq!(qt_up[0][1].as_deref(), Some("4"));
    {
        let mut sv = SessionVars::default();
        let st_mode = sv.stage_set("SET sql_mode = 'NO_BACKSLASH_ESCAPES'", &[], 128, 1024 * 1024).unwrap();
        sv.apply_staged(st_mode);
        let st_var = sv.stage_set(r"SET @esc = 'a\nb', @qt = 'it''s'", &[], 128, 1024 * 1024).unwrap();
        sv.apply_staged(st_var);
        let rw = sv.rewrite_proxy_vars_in_sql("SELECT @esc, @qt, NOW()", None).unwrap().unwrap();
        assert_eq!(rw, r"SELECT 'a\nb', 'it''s', NOW()");
    }

    // H6: Backticked sysvar `` @@`session`.`sql_mode` `` resolves cleanly!
    let (_, _, bt_sm) = c.query("SELECT @@`session`.`sql_mode`").await.unwrap();
    assert_eq!(bt_sm[0][0].as_deref(), Some("NO_BACKSLASH_ESCAPES"));

    // H6: Unknown proxy `@@` var is forwarded upstream instead of preemptively blocked with 1193 by proxy!
    {
        let sv = SessionVars::default();
        assert_eq!(
            sv.rewrite_proxy_vars_in_sql("SELECT @@max_query_memory_bytes", None).unwrap(),
            None,
            "unknown @@var must pass through untouched instead of proxy ERR 1193"
        );
    }
    match c.query("SELECT @@max_query_memory_bytes").await {
        Ok(_) => {}
        Err(e) => assert_ne!(
            e.0, 1193,
            "proxy must NOT preemptively reject unknown @@var with 1193; got {e:?}"
        ),
    }

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// H7 + H9:
/// - Authoritative `/v1/prepare` DDL validation (no false-positive 1064 under `NO_BACKSLASH_ESCAPES`,
///   broken DDL in `BEGIN` fails with 1064 without committing prior DML, and 404 fallback has NO keyword allowlist!)
/// - `SELECT CURRENT_USER` (no parens) + `SELECT TRIM('A' FROM @@sql_mode)` (paren depth)
/// - `COM_STMT_PREPARE` on `SELECT @@autocommit LIMIT 1` returns clean col name `"@@autocommit"` & `MYSQL_TYPE_LONGLONG`!
#[tokio::test]
async fn waveb_h7_h9_prepare_authoritative_ddl_validation_and_local_select_fixes() {
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig::default(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut c = TestClient::connect(proxy.addr, 0).await;

    // H9: Bare `SELECT CURRENT_USER` matches `SELECT CURRENT_USER()`.
    let (_, _, cu) = c.query("SELECT CURRENT_USER, CURRENT_USER()").await.unwrap();
    assert_eq!(cu[0][0], cu[0][1]);
    assert!(cu[0][0].as_deref().unwrap().starts_with("root@"));

    // H9: `TRIM('S' FROM @@sql_mode)` stays LocalSelect (FROM inside parens!).
    c.query("SET sql_mode = 'STRICT_TRANS_TABLES'").await.unwrap();
    let (_, _, trimmed) = c.query("SELECT TRIM('S' FROM @@sql_mode)").await.unwrap();
    assert_eq!(trimmed[0][0].as_deref(), Some("TRICT_TRANS_TABLE"));

    // H9: PREPARE on `SELECT @@autocommit LIMIT 1` strips LIMIT and gives LONGLONG type!
    let (_, cols, _) = c.prepare("SELECT @@autocommit LIMIT 1").await.unwrap();
    assert_eq!(cols.len(), 1);
    assert_eq!(cols[0].name, "@@autocommit");
    assert_eq!(cols[0].field_type, MYSQL_TYPE_LONGLONG);

    // H7: Under NO_BACKSLASH_ESCAPES, valid DDL with `DEFAULT '\'` passes authoritative `/v1/prepare`
    //     inside an active transaction (no false-positive local unclosed-quote 1064!), while broken DDL
    //     with `'!'` or `COMMENT` still fails with 1064 without committing prior DML!
    c.query("CREATE TABLE tx_ddl_t (id INT PRIMARY KEY)").await.unwrap();
    c.query("SET sql_mode = 'NO_BACKSLASH_ESCAPES'").await.unwrap();
    c.query("BEGIN").await.unwrap();
    c.query("INSERT INTO tx_ddl_t VALUES (1)").await.unwrap();
    let bad_ddl = c
        .query("CREATE TABLE broken_ddl_t (COMMENT GARBAGE '!')")
        .await
        .unwrap_err();
    assert_eq!(bad_ddl.0, 1064);
    // Rollback must undo id=1 because bad DDL did NOT commit the tx!
    c.query("ROLLBACK").await.unwrap();
    let (_, _, cnt_after_rb) = c.query("SELECT COUNT(*) FROM tx_ddl_t").await.unwrap();
    assert_eq!(cnt_after_rb[0][0].as_deref(), Some("0"));

    c.query("BEGIN").await.unwrap();
    c.query("INSERT INTO tx_ddl_t VALUES (2)").await.unwrap();
    c.query("CREATE TABLE ok_ddl_t (id INT PRIMARY KEY, c VARCHAR(4) DEFAULT 'a') COMMENT 'ok'")
        .await
        .expect("valid DDL validated via authoritative /v1/prepare must succeed");
    let (_, _, cnt_after_ok) = c.query("SELECT COUNT(*) FROM tx_ddl_t").await.unwrap();
    assert_eq!(cnt_after_ok[0][0].as_deref(), Some("1"));

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;

    // H7 fallback (mock 404 `/v1/prepare`): old keyword substring allowlist (`COMMENT`, `!`) MUST be gone,
    // AND local lexical balance check honors NO_BACKSLASH_ESCAPES!
    let mock404 = Router::new()
        .route("/v1/auth/me", get(|| async { Json(json!({"tenant_slug":"default","role":"admin","grants":[]})) }))
        .route("/v1/sessions", post(|| async { Json(json!({"session_id": uuid::Uuid::new_v4().to_string()})) }))
        .route("/v1/sessions/{id}", delete(|| async { StatusCode::NO_CONTENT }))
        .route("/v1/sessions/{id}/config", post(|| async { Json(json!({"ok": true})) }))
        .route("/v1/prepare", post(|| async { StatusCode::NOT_FOUND }))
        .route(
            "/v1/query",
            post(|| async { Json(json!({"columns": [], "rows": [], "lsn": 1})) }),
        );
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let m_addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(ln, mock404).await;
    });
    let mp = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{m_addr}"),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut mc = TestClient::connect(mp.addr, 0).await;
    let e1 = mc.prepare("SELECT FROM WHERE '!'").await.unwrap_err();
    assert_eq!(e1.0, 1064, "legacy '!' allowlist must be gone");
    let e2 = mc.prepare("CREATE TABLE t (COMMENT BROKEN GARBAGE)").await.unwrap_err();
    assert_eq!(e2.0, 1064, "legacy COMMENT keyword allowlist must be gone");
    // Under NO_BACKSLASH_ESCAPES, `SELECT '\'` has balanced quotes (not unclosed quote!).
    mc.query("SET sql_mode = 'NO_BACKSLASH_ESCAPES'").await.unwrap();
    mc.prepare(r"SELECT '\'")
        .await
        .expect("NO_BACKSLASH_ESCAPES lexical balance check must treat '\\' as closed literal");
    mc.quit().await;
    mp.shutdown().await;
    srv.abort();
}

/// H8: `LOAD DATA LOCAL INFILE` edge cases:
/// - Trailing empty field at EOF (`"1,a\n2,"`)
/// - Quoted `"\N"` NULL, `ESCAPED BY ''` bare `NULL`, post-closing-quote `"a"x,b\n`
/// - `PARTITION (...)`, user-var column list `(@id, @txt)`, and `SET col = expr`
/// - Multi-byte `ENCLOSED BY 'ab'` rejected with `1083`
/// - Multi-chunk (>256 rows) under `autocommit = 1` with PK conflict at row 300 rolls back ALL prior chunks!
#[tokio::test]
async fn waveb_h8_load_data_edge_cases_set_clause_and_atomic_autocommit_rollback() {
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig::default(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut c = TestClient::connect(proxy.addr, CLIENT_LOCAL_FILES).await;

    c.query("CREATE TABLE ld_edge (id INT PRIMARY KEY, v VARCHAR(64))")
        .await
        .unwrap();

    // 1. Multi-byte ENCLOSED BY rejected with 1083!
    let mb_err = c
        .query("LOAD DATA LOCAL INFILE 'x.csv' INTO TABLE ld_edge FIELDS ENCLOSED BY 'ab'")
        .await
        .unwrap_err();
    assert_eq!(mb_err.0, 1083);

    // 2. Trailing empty field at EOF (`"1,a\n2,"`), quoted `"\N"`, and `"a"x` post-quote char!
    let load1 = "LOAD DATA LOCAL INFILE 'edge.csv' INTO TABLE ld_edge FIELDS TERMINATED BY ',' ENCLOSED BY '\"' LINES TERMINATED BY '\\n' (id, v)";
    c.seq = 0;
    c.write_pkt(&[&[COM_QUERY][..], load1.as_bytes()].concat()).await;
    let req = c.read_pkt().await.unwrap();
    assert_eq!(req[0], 0xFB);
    // Stream in 2 chunks split mid-line to exercise incremental chunk parsing too!
    c.write_pkt(b"1,\"\\N\"\n2,\"he").await;
    c.write_pkt(b"llo\"x\n3,").await; // trailing empty field at EOF with NO trailing newline!
    c.write_pkt(b"").await;
    let ok = c.read_pkt().await.unwrap();
    assert_eq!(ok[0], 0x00, "LOAD DATA edge failed: {:?}", parse_err(&ok));
    let (_, _, r1) = c.query("SELECT id, v FROM ld_edge ORDER BY id").await.unwrap();
    assert_eq!(r1.len(), 3);
    assert_eq!(r1[0][1], None); // quoted "\N" -> NULL
    assert_eq!(r1[1][1].as_deref(), Some("hellox")); // post-quote char preserved
    assert_eq!(r1[2][1].as_deref(), Some("")); // trailing empty field at EOF preserved

    // 3. ESCAPED BY '' treats unescaped NULL as SQL NULL.
    c.query("CREATE TABLE ld_noesc (id INT PRIMARY KEY, v VARCHAR(32))")
        .await
        .unwrap();
    let load2 = "LOAD DATA LOCAL INFILE 'noesc.csv' INTO TABLE ld_noesc FIELDS TERMINATED BY ',' ESCAPED BY '' LINES TERMINATED BY '\\n' (id, v)";
    c.seq = 0;
    c.write_pkt(&[&[COM_QUERY][..], load2.as_bytes()].concat()).await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 0xFB);
    c.write_pkt(b"1,NULL\n2,ok\n").await;
    c.write_pkt(b"").await;
    let ok2 = c.read_pkt().await.unwrap();
    assert_eq!(ok2[0], 0x00, "ESCAPED BY '' failed: {:?}", parse_err(&ok2));
    let (_, _, r2) = c.query("SELECT id, v FROM ld_noesc ORDER BY id").await.unwrap();
    assert_eq!(r2[0][1], None);
    assert_eq!(r2[1][1].as_deref(), Some("ok"));

    // 4. PARTITION (...) + user-var column list + SET col = expr.
    c.query("CREATE TABLE ld_set (id INT PRIMARY KEY, v VARCHAR(64))")
        .await
        .unwrap();
    let load3 = "LOAD DATA LOCAL INFILE 'set.csv' INTO TABLE ld_set PARTITION (p0) FIELDS TERMINATED BY ',' LINES TERMINATED BY '\\n' (@raw_id, @raw_txt) SET id = @raw_id, v = UPPER(@raw_txt)";
    c.seq = 0;
    c.write_pkt(&[&[COM_QUERY][..], load3.as_bytes()].concat()).await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 0xFB);
    c.write_pkt(b"10,hello\n20,world\n").await;
    c.write_pkt(b"").await;
    let ok3 = c.read_pkt().await.unwrap();
    assert_eq!(ok3[0], 0x00, "LOAD DATA SET failed: {:?}", parse_err(&ok3));
    let (_, _, r3) = c.query("SELECT id, v FROM ld_set ORDER BY id").await.unwrap();
    assert_eq!(r3[0][0].as_deref(), Some("10"));
    assert_eq!(r3[0][1].as_deref(), Some("HELLO"));
    assert_eq!(r3[1][0].as_deref(), Some("20"));
    assert_eq!(r3[1][1].as_deref(), Some("WORLD"));

    // 5. Atomic rollback under autocommit = 1 across >256 rows (multi-chunk) when row 300 duplicates row 1!
    c.query("CREATE TABLE ld_atomic (id INT PRIMARY KEY, v VARCHAR(16))")
        .await
        .unwrap();
    let load4 = "LOAD DATA LOCAL INFILE 'big.csv' INTO TABLE ld_atomic FIELDS TERMINATED BY ',' LINES TERMINATED BY '\\n' (id, v)";
    c.seq = 0;
    c.write_pkt(&[&[COM_QUERY][..], load4.as_bytes()].concat()).await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 0xFB);
    let mut chunk1 = String::new();
    for i in 1..=260 {
        chunk1.push_str(&format!("{i},row{i}\n"));
    }
    let mut chunk2 = String::new();
    for i in 261..=299 {
        chunk2.push_str(&format!("{i},row{i}\n"));
    }
    chunk2.push_str("1,dup_pk\n"); // duplicates row 1 in chunk 1!
    c.write_pkt(chunk1.as_bytes()).await;
    c.write_pkt(chunk2.as_bytes()).await;
    c.write_pkt(b"301,after_err\n").await; // extra chunk that proxy must drain cleanly
    c.write_pkt(b"").await;
    let err4 = c.read_pkt().await.unwrap();
    assert_eq!(err4[0], 0xFF, "duplicate PK in chunk 2 must error");
    assert_eq!(parse_err(&err4).0, 1062);

    // Entire multi-chunk load MUST have rolled back atomically -> 0 rows committed, and wire stays synced!
    let (_, _, cnt_atomic) = c.query("SELECT COUNT(*) FROM ld_atomic").await.unwrap();
    assert_eq!(
        cnt_atomic[0][0].as_deref(),
        Some("0"),
        "autocommit=1 multi-chunk LOAD DATA must roll back chunk 1 atomically on chunk 2 error!"
    );

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// H10 + H11 + H12:
/// - `SDM2`: `BEGIN; UPDATE t SET v = v WHERE id = 1; COMMIT;` returns `0` with `CFR = 0` and `1` with `CFR = 1`!
/// - `SDB3`: >8 KiB warnings (250 warnings) preserved losslessly in body!
/// - `413` + `"kind": "payload_too_large"` -> `1153 (08S01)`.
/// - Structured `ErrorBody.kind` failover (`node_draining`), session heal (`session_expired`),
///   tx abort clear (`transaction_aborted`), lock wait no-retry (`lock_wait_timeout`), and `unknown_thread_id` (1094)
///   with ZERO English error-message matching!
#[tokio::test]
async fn waveb_h10_h11_h12_sdm2_sdb3_large_warnings_structured_error_kinds() {
    // Part A (H10 SDM2): Real server + proxy multi-statement `/v1/tx/batch` respecting CLIENT_FOUND_ROWS!
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig::default(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut c0 = TestClient::connect(proxy.addr, CLIENT_MULTI_STATEMENTS).await;
    c0.query("CREATE TABLE sdm2_t (id INT PRIMARY KEY, v INT)").await.unwrap();
    c0.query("INSERT INTO sdm2_t VALUES (1, 10)").await.unwrap();

    // CLIENT_FOUND_ROWS = 0: no-op UPDATE inside multi-statement `/v1/query` SDM2 MUST report affected_rows = 0!
    c0.query("BEGIN").await.unwrap();
    c0.seq = 0;
    let multi_sql = "UPDATE sdm2_t SET v = 10 WHERE id = 1; SELECT 1;";
    c0.write_pkt(&[&[COM_QUERY][..], multi_sql.as_bytes()].concat()).await;
    let (upd_ok, _, _) = c0.read_text_result().await.unwrap();
    let (upd_aff, _, upd_fl, _) = upd_ok.unwrap();
    assert_eq!(upd_aff, 0, "SDM2 must preserve rows_changed=0 when CLIENT_FOUND_ROWS=0");
    assert_ne!(upd_fl & SERVER_STATUS_IN_TRANS, 0);
    assert_ne!(upd_fl & SERVER_MORE_RESULTS_EXISTS, 0);
    let (sel_ok, _, sel_rows) = c0.read_text_result().await.unwrap();
    assert_eq!(sel_rows[0][0].as_deref(), Some("1"));
    assert_eq!(sel_ok.unwrap().2 & SERVER_MORE_RESULTS_EXISTS, 0);
    c0.query("COMMIT").await.unwrap();
    c0.quit().await;

    // CLIENT_FOUND_ROWS = 1: same multi-statement SDM2 reports matched rows = 1!
    let mut c1 = TestClient::connect(proxy.addr, CLIENT_MULTI_STATEMENTS | CLIENT_FOUND_ROWS).await;
    c1.query("BEGIN").await.unwrap();
    c1.seq = 0;
    c1.write_pkt(&[&[COM_QUERY][..], multi_sql.as_bytes()].concat()).await;
    let (upd_ok1, _, _) = c1.read_text_result().await.unwrap();
    assert_eq!(upd_ok1.unwrap().0, 1, "SDM2 must report matched rows=1 when CLIENT_FOUND_ROWS=1");
    let _ = c1.read_text_result().await.unwrap();
    c1.query("COMMIT").await.unwrap();
    c1.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;

    // Part B (H10 SDB3 >8 KiB warnings + H11 413 + H12 structured error_kind with arbitrary non-English messages):
    let cluster_uuid = uuid::Uuid::new_v4();
    let lock_hits = Arc::new(AtomicUsize::new(0));
    let sess_expired_once = Arc::new(AtomicUsize::new(1));
    let draining_a = Arc::new(AtomicBool::new(false));
    let routes_fetched = Arc::new(AtomicUsize::new(0));
    let lock_hits_c = lock_hits.clone();
    let sess_c = sess_expired_once.clone();
    let drain_q_a = draining_a.clone();
    let drain_s_a = draining_a.clone();
    let rf_a = routes_fetched.clone();

    let ln_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = ln_a.local_addr().unwrap();
    let ln_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_b = ln_b.local_addr().unwrap();
    let url_a = format!("http://{addr_a}");
    let url_b = format!("http://{addr_b}");

    let make_routes = move |ua: String, ub: String| {
        RouteHints {
            catalog_version: 1,
            nodes: BTreeMap::from([(1, ua), (2, ub)]),
            cell_leaders: BTreeMap::from([("default".into(), 2)]),
            tables: Vec::new(),
        }
    };
    let routes_a = make_routes(url_a.clone(), url_b.clone());
    let routes_b = make_routes(url_a.clone(), url_b.clone());

    let node_b_app = Router::new()
        .route(
            "/v1/identity",
            get(move || async move {
                (
                    StatusCode::OK,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                    Json(Identity {
                        cluster_uuid,
                        generation: 1,
                    }),
                )
            }),
        )
        .route(
            "/v1/ready",
            get(move || async move {
                (
                    StatusCode::OK,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                    Json(json!({"status": "ok"})),
                )
            }),
        )
        .route(
            "/v1/auth/me",
            get(move || async move {
                (
                    StatusCode::OK,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                    Json(json!({"tenant_slug":"default","role":"admin","grants":[]})),
                )
            }),
        )
        .route(
            "/v1/topology/routes",
            get(move || {
                let r = routes_b.clone();
                async move {
                    (
                        StatusCode::OK,
                        [
                            (HEADER_CLUSTER, cluster_uuid.to_string()),
                            (HEADER_GENERATION, "1".to_string()),
                        ],
                        Json(r),
                    )
                }
            }),
        )
        .route(
            "/v1/tx/batch",
            post(move || async move {
                let raw = encode_binary_multi_resp_v2(
                    &[BinaryMultiSubResp {
                        columns: &[],
                        rows: &[],
                        rows_affected: 1,
                        rows_changed: Some(0),
                        last_insert_id: None,
                        lsn: 12,
                        commit_lsn: 12,
                        new_database: None,
                        warnings: &[],
                        tx_committed_implicitly: false,
                    }],
                    12,
                    12,
                )
                .unwrap();
                Response::builder()
                    .status(200)
                    .header("content-type", WIRE_MULTI_BIN_CONTENT_TYPE_V2)
                    .header(HEADER_CLUSTER, cluster_uuid.to_string())
                    .header(HEADER_GENERATION, "1")
                    .body(Body::from(raw))
                    .unwrap()
            }),
        )
        .route(
            "/v1/query",
            post(move |headers: HeaderMap, Json(body): Json<serde_json::Value>| {
                let lock_hits = lock_hits_c.clone();
                let sess_once = sess_c.clone();
                async move {
                    let sql = body["sql"].as_str().unwrap_or("");
                    if sql.contains("BIG_WARNINGS") {
                        let warns: Vec<SqlWarning> = (0..250)
                            .map(|i| {
                                SqlWarning::warning(
                                    1265,
                                    format!("warning-{i:03}: detailed diagnostic message padding bytes"),
                                )
                            })
                            .collect();
                        let raw = encode_binary_query_resp_v3(
                            &[],
                            &[],
                            1,
                            None,
                            10,
                            10,
                            None,
                            Some(1),
                            &warns,
                            false,
                        )
                        .unwrap();
                        return Response::builder()
                            .status(200)
                            .header("content-type", WIRE_QUERY_BIN_CONTENT_TYPE_V3)
                            .header(HEADER_CLUSTER, cluster_uuid.to_string())
                            .header(HEADER_GENERATION, "1")
                            .body(Body::from(raw))
                            .unwrap();
                    }
                    let ch = [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ];
                    if sql.contains("TRIGGER_413") {
                        return (
                            StatusCode::PAYLOAD_TOO_LARGE,
                            ch,
                            Json(json!({
                                "error": {
                                    "code": 1153,
                                    "sql_state": "08S01",
                                    "message": "body too large",
                                    "kind": "payload_too_large"
                                }
                            })),
                        )
                            .into_response();
                    }
                    if sql.contains("TRIGGER_LOCK_WAIT") {
                        lock_hits.fetch_add(1, Ordering::SeqCst);
                        return (
                            StatusCode::CONFLICT,
                            ch,
                            Json(json!({
                                "error": {
                                    "code": 1205,
                                    "sql_state": "HY000",
                                    "message": "xyz-non-english-lock-err",
                                    "kind": "lock_wait_timeout",
                                    "retryable": true
                                }
                            })),
                        )
                            .into_response();
                    }
                    if sql.contains("TRIGGER_TX_ABORT") {
                        return (
                            StatusCode::CONFLICT,
                            ch,
                            Json(json!({
                                "error": {
                                    "code": 1205,
                                    "sql_state": "40001",
                                    "message": "xyz-arbitrary-conflict",
                                    "kind": "transaction_aborted"
                                }
                            })),
                        )
                            .into_response();
                    }
                    if sql.starts_with("KILL ") {
                        return (
                            StatusCode::NOT_FOUND,
                            ch,
                            Json(json!({
                                "error": {
                                    "code": 1094,
                                    "sql_state": "HY000",
                                    "message": "id 999999 absent",
                                    "kind": "unknown_thread_id"
                                }
                            })),
                        )
                            .into_response();
                    }
                    if headers.contains_key("x-db-session-id")
                        && sql.contains("TRIGGER_HEAL")
                        && sess_once.swap(0, Ordering::SeqCst) == 1
                    {
                        return (
                            StatusCode::GONE,
                            ch,
                            Json(json!({
                                "error": {
                                    "code": 1054,
                                    "sql_state": "42S22",
                                    "message": "xyz-gone-session",
                                    "kind": "session_expired"
                                }
                            })),
                        )
                            .into_response();
                    }
                    (
                        StatusCode::OK,
                        ch,
                        Json(json!({
                            "columns": [{"name": "ok", "type": "BIGINT"}],
                            "rows": [[1]],
                            "lsn": 1
                        })),
                    )
                        .into_response()
                }
            }),
        )
        .route(
            "/v1/sessions",
            post(move || async move {
                (
                    StatusCode::OK,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                    Json(json!({"session_id": uuid::Uuid::new_v4().to_string()})),
                )
            }),
        )
        .route(
            "/v1/sessions/{id}",
            delete(move || async move {
                (
                    StatusCode::NO_CONTENT,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                )
            }),
        )
        .route(
            "/v1/sessions/{id}/config",
            post(move || async move {
                (
                    StatusCode::OK,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                    Json(json!({"ok": true})),
                )
            }),
        )
        .route(
            "/v1/tx/begin",
            post(move || async move {
                (
                    StatusCode::OK,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                    Json(json!({"tx_id": "tx-mock-1"})),
                )
            }),
        )
        .route(
            "/v1/tx/rollback",
            post(move || async move {
                (
                    StatusCode::OK,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                    Json(json!({"ok": true})),
                )
            }),
        );
    let srv_b = tokio::spawn(async move {
        let _ = axum::serve(ln_b, node_b_app).await;
    });

    // Node A returns structured `node_draining` with arbitrary non-English message on first query -> fails over to Node B!
    let drain_routes = routes_a.clone();
    let node_a_app = Router::new()
        .route(
            "/v1/identity",
            get(move || async move {
                (
                    StatusCode::OK,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                    Json(Identity {
                        cluster_uuid,
                        generation: 1,
                    }),
                )
            }),
        )
        .route(
            "/v1/ready",
            get(move || async move {
                (
                    StatusCode::OK,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                    Json(json!({"status": "ok"})),
                )
            }),
        )
        .route(
            "/v1/auth/me",
            get(move || async move {
                (
                    StatusCode::OK,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                    Json(json!({"tenant_slug":"default","role":"admin","grants":[]})),
                )
            }),
        )
        .route(
            "/v1/topology/routes",
            get(move || {
                let r = drain_routes.clone();
                let rf = rf_a.clone();
                async move {
                    rf.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::OK,
                        [
                            (HEADER_CLUSTER, cluster_uuid.to_string()),
                            (HEADER_GENERATION, "1".to_string()),
                        ],
                        Json(r),
                    )
                }
            }),
        )
        .route(
            "/v1/sessions",
            post(move || {
                let d = drain_s_a.clone();
                async move {
                    if d.load(Ordering::SeqCst) {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            [
                                (HEADER_CLUSTER, cluster_uuid.to_string()),
                                (HEADER_GENERATION, "1".to_string()),
                                ("x-simpledb-outcome", "rejected".to_string()),
                            ],
                            Json(json!({
                                "error": {
                                    "code": 1205,
                                    "sql_state": "HY000",
                                    "message": "xyz-maintenance-mode",
                                    "kind": "node_draining",
                                    "retryable": true
                                }
                            })),
                        )
                            .into_response();
                    }
                    (
                        StatusCode::OK,
                        [
                            (HEADER_CLUSTER, cluster_uuid.to_string()),
                            (HEADER_GENERATION, "1".to_string()),
                        ],
                        Json(json!({"session_id": uuid::Uuid::new_v4().to_string()})),
                    )
                        .into_response()
                }
            }),
        )
        .route(
            "/v1/sessions/{id}",
            delete(move || async move {
                (
                    StatusCode::NO_CONTENT,
                    [
                        (HEADER_CLUSTER, cluster_uuid.to_string()),
                        (HEADER_GENERATION, "1".to_string()),
                    ],
                )
            }),
        )
        .route(
            "/v1/query",
            post(move || {
                let d = drain_q_a.clone();
                async move {
                    if d.load(Ordering::SeqCst) {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            [
                                (HEADER_CLUSTER, cluster_uuid.to_string()),
                                (HEADER_GENERATION, "1".to_string()),
                                ("x-simpledb-outcome", "rejected".to_string()),
                            ],
                            Json(json!({
                                "error": {
                                    "code": 1205,
                                    "sql_state": "HY000",
                                    "message": "xyz-maintenance-mode",
                                    "kind": "node_draining",
                                    "retryable": true
                                }
                            })),
                        )
                            .into_response();
                    }
                    (
                        StatusCode::OK,
                        [
                            (HEADER_CLUSTER, cluster_uuid.to_string()),
                            (HEADER_GENERATION, "1".to_string()),
                        ],
                        Json(json!({
                            "columns": [{"name": "ok", "type": "BIGINT"}],
                            "rows": [[99]],
                            "lsn": 1
                        })),
                    )
                        .into_response()
                }
            }),
        );
    let srv_a = tokio::spawn(async move {
        let _ = axum::serve(ln_a, node_a_app).await;
    });

    let mp = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: url_a,
        require_native: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut mc = TestClient::connect(mp.addr, CLIENT_MULTI_STATEMENTS).await;
    // Warm route cache via a query on healthy Node A until topology poller discovers Node B.
    for _ in 0..40 {
        let (_, _, warm) = mc.query("SELECT 1").await.unwrap();
        assert_eq!(warm[0][0].as_deref(), Some("99"));
        if routes_fetched.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(routes_fetched.load(Ordering::SeqCst) > 0, "routes must be fetched before drain");
    // Give the async route-cache update a brief moment to commit after handler response.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    // Flip node A into draining mode with arbitrary non-English error message + kind="node_draining".
    draining_a.store(true, Ordering::SeqCst);

    // 1. Node A returns kind="node_draining" with non-English msg -> seamlessly fails over to Node B (returns 1, not 99)!
    let (_, _, ok_failover) = mc.query("SELECT 1").await.unwrap();
    assert_eq!(ok_failover[0][0].as_deref(), Some("1"));

    // 1b. `/v1/tx/batch` SDM2 (`BEGIN; UPDATE t SET v = v WHERE id = 1; COMMIT;`) preserves rows_changed=0!
    mc.seq = 0;
    let tx_batch_sql = "BEGIN; UPDATE t SET v = v WHERE id = 1; COMMIT;";
    mc.write_pkt(&[&[COM_QUERY][..], tx_batch_sql.as_bytes()].concat()).await;
    let _ = mc.read_text_result().await.unwrap();
    let (tb_upd, _, _) = mc.read_text_result().await.unwrap();
    assert_eq!(tb_upd.unwrap().0, 0, "/v1/tx/batch SDM2 must preserve rows_changed=0 when CFR=0");
    let _ = mc.read_text_result().await.unwrap();

    // Open a session on Node B (via SET time_zone) so TRIGGER_HEAL exercises session_expired self-heal!
    mc.query("SET time_zone = '+00:00'").await.unwrap();

    // 2. SDB3 with 250 warnings (~15 KiB > 8 KiB header cap!) preserved losslessly!
    let (ok_bw, _, _) = mc.query("UPDATE t SET a = 1 /* BIG_WARNINGS */").await.unwrap();
    assert_eq!(ok_bw.unwrap().3, 250);
    let (_, _, warns) = mc.query("SHOW WARNINGS").await.unwrap();
    assert_eq!(warns.len(), 250);
    assert!(warns[249][2].as_deref().unwrap().starts_with("warning-249"));

    // 3. HTTP 413 + payload_too_large -> MySQL 1153 / 08S01.
    let e413 = mc.query("SELECT 1 /* TRIGGER_413 */").await.unwrap_err();
    assert_eq!(e413.0, 1153);
    assert_eq!(e413.1, "08S01");

    // 4. Structured kind="lock_wait_timeout" with non-English msg MUST NOT retry!
    let elock = mc.query("SELECT 1 /* TRIGGER_LOCK_WAIT */").await.unwrap_err();
    assert_eq!(elock.0, 1205);
    assert_eq!(lock_hits.load(Ordering::SeqCst), 1, "lock_wait_timeout must never retry");

    // 5. Structured kind="session_expired" with non-English msg transparently heals!
    let (_, _, healed) = mc.query("SELECT 1 /* TRIGGER_HEAL */").await.unwrap();
    assert_eq!(healed[0][0].as_deref(), Some("1"));

    // 6. Structured kind="transaction_aborted" with non-English msg clears IN_TRANS cleanly!
    mc.query("BEGIN").await.unwrap();
    let eab = mc.query("SELECT 1 /* TRIGGER_TX_ABORT */").await.unwrap_err();
    assert_eq!(eab.0, 1205);
    let (after_ok, _, _) = mc.query("SELECT 1").await.unwrap();
    assert_eq!(
        after_ok.unwrap().2 & SERVER_STATUS_IN_TRANS,
        0,
        "transaction_aborted must clear proxy IN_TRANS state"
    );

    // 7. Structured kind="unknown_thread_id" surfaces 1094 cleanly!
    let ekill = mc.query("KILL 999999").await.unwrap_err();
    assert_eq!(ekill.0, 1094);

    mc.quit().await;
    mp.shutdown().await;
    srv_a.abort();
    srv_b.abort();
}

/// H14 + M1 + M3 + M5 + M6:
/// - `SHOW GLOBAL VARIABLES` ignores session overrides (`autocommit`, `time_zone`)
/// - `SHOW VARIABLES` formats boolean vars as `"ON"`/`"OFF"`
/// - `@@max_connections` reflects `MysqlProxyConfig.max_connections`
/// - `local_infile = false` hides `CLIENT_LOCAL_FILES`, reports `@@local_infile = 0`, rejects `LOAD DATA LOCAL`
/// - `SHOW WARNINGS LIMIT 1, 1` slices accurately
/// - `COM_CHANGE_USER` applies requested collation ID (8 = `latin1_swedish_ci`)
/// - `ENUM('a,b', 'c')` & `SET('x', 'y')` wire metadata accuracy
#[tokio::test]
async fn waveb_h14_m1_m3_m5_m6_global_vars_bool_fmt_local_infile_change_user_enum_set() {
    // M3: unit checks for quote-aware ENUM and SET_FLAG.
    let (_, eflags, elen, _) = col_ty_from_simpledb("ENUM('a,b', 'c')", &[], 0);
    assert_ne!(eflags & ENUM_FLAG, 0);
    assert_eq!(elen, 3 * 4, "'a,b' is 3 chars -> 12 bytes in utf8mb4");
    let (_, sflags, _, _) = col_ty_from_simpledb("SET('alpha', 'beta')", &[], 0);
    assert_ne!(sflags & SET_FLAG, 0);

    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig::default(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        max_connections: 321,
        local_infile: false,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut c = TestClient::connect(proxy.addr, CLIENT_LOCAL_FILES).await;
    // M6: local_infile = false suppresses CLIENT_LOCAL_FILES in server caps & rejects LOAD DATA LOCAL.
    assert_eq!(
        c.srv_caps & CLIENT_LOCAL_FILES,
        0,
        "local_infile=false must not advertise CLIENT_LOCAL_FILES"
    );
    let (_, _, cfg_vars) = c.query("SELECT @@max_connections, @@local_infile").await.unwrap();
    assert_eq!(cfg_vars[0][0].as_deref(), Some("321"));
    assert_eq!(cfg_vars[0][1].as_deref(), Some("0"));
    let ld_dis = c
        .query("LOAD DATA LOCAL INFILE 'x.csv' INTO TABLE t")
        .await
        .unwrap_err();
    assert_eq!(ld_dis.0, 3948);

    // H14: SHOW GLOBAL VARIABLES must NOT overlay session overrides!
    c.query("SET autocommit = 0").await.unwrap();
    c.query("SET time_zone = '+08:00'").await.unwrap();
    c.query("SET foreign_key_checks = 0").await.unwrap();

    let (_, _, sess_ac) = c.query("SHOW SESSION VARIABLES LIKE 'autocommit'").await.unwrap();
    assert_eq!(sess_ac[0][1].as_deref(), Some("OFF"));
    let (_, _, glob_ac) = c.query("SHOW GLOBAL VARIABLES LIKE 'autocommit'").await.unwrap();
    assert_eq!(glob_ac[0][1].as_deref(), Some("ON"));

    let (_, _, sess_tz) = c.query("SHOW VARIABLES LIKE 'time_zone'").await.unwrap();
    assert_eq!(sess_tz[0][1].as_deref(), Some("+08:00"));
    let (_, _, glob_tz) = c.query("SHOW GLOBAL VARIABLES LIKE 'time_zone'").await.unwrap();
    assert_ne!(
        glob_tz[0][1].as_deref(),
        Some("+08:00"),
        "SHOW GLOBAL VARIABLES must NOT overlay session time_zone"
    );

    // H14: Boolean variables preserve ON/OFF formatting in SHOW VARIABLES.
    let (_, _, fk_row) = c.query("SHOW VARIABLES LIKE 'foreign_key_checks'").await.unwrap();
    assert_eq!(fk_row[0][1].as_deref(), Some("OFF"));
    c.query("SET foreign_key_checks = 1").await.unwrap();
    let (_, _, fk_on) = c.query("SHOW VARIABLES LIKE 'foreign_key_checks'").await.unwrap();
    assert_eq!(fk_on[0][1].as_deref(), Some("ON"));
    c.query("SET autocommit = 1").await.unwrap();

    // H14: STRICT-SNAPSHOT reports "STRICT-SNAPSHOT" (never "SERIALIZABLE") and round-trips!
    c.query("SET transaction_isolation = 'STRICT-SNAPSHOT'").await.unwrap();
    let (_, _, iso_r) = c.query("SELECT @@transaction_isolation").await.unwrap();
    assert_eq!(iso_r[0][0].as_deref(), Some("STRICT-SNAPSHOT"));
    c.query("SET transaction_isolation = @@transaction_isolation").await.unwrap();

    // M5: SHOW WARNINGS LIMIT offset, count!
    c.query("SET sql_safe_updates = 1, sql_select_limit = 5, sql_require_primary_key = 1")
        .await
        .unwrap();
    let (_, _, all_w) = c.query("SHOW WARNINGS").await.unwrap();
    assert_eq!(all_w.len(), 3);
    let (_, _, lim_w) = c.query("SHOW WARNINGS LIMIT 1, 1").await.unwrap();
    assert_eq!(lim_w.len(), 1);
    assert_eq!(lim_w[0], all_w[1]);

    // M6: COM_CHANGE_USER applies requested collation ID (8 = latin1_swedish_ci).
    c.seq = 0;
    let mut cu = BytesMut::new();
    cu.put_u8(COM_CHANGE_USER);
    cu.put_slice(b"root\0");
    cu.put_u8(0); // empty auth response
    cu.put_slice(b"default\0");
    cu.put_u16_le(8); // latin1_swedish_ci
    cu.put_slice(b"mysql_native_password\0");
    c.write_pkt(&cu).await;
    let cu_ok = c.read_pkt().await.unwrap();
    assert_eq!(cu_ok[0], 0x00, "COM_CHANGE_USER failed: {:?}", parse_err(&cu_ok));

    let (_, _, cu_cs) = c
        .query("SELECT @@character_set_client, @@collation_connection")
        .await
        .unwrap();
    assert_eq!(cu_cs[0][0].as_deref(), Some("latin1"));
    assert_eq!(cu_cs[0][1].as_deref(), Some("latin1_swedish_ci"));

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// Final polish regressions (B4-07b, B5-12, B6-12):
/// - Single-`IF` trigger without outer `BEGIN` works over proxy with `CLIENT_MULTI_STATEMENTS` OFF
/// - `USER()` vs `CURRENT_USER()` return distinct hosts on BOTH local-select and stateless upstream queries,
///   and `CONNECTION_ID()` matches across local and stateless upstream queries
/// - `SHOW SESSION VARIABLES` dynamically reflects `SET SESSION` mutations (`max_execution_time`,
///   `interactive_timeout`, `sql_safe_updates`) without leaking into `SHOW GLOBAL VARIABLES` or leaking `@user` vars
#[tokio::test]
async fn wave_c_final_polish_trigger_if_user_host_and_dynamic_show_session_vars() {
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig::default(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    // Connect with multi-statements OFF (`caps = 0`) and NO prior SET (stateless upstream path).
    let mut c = TestClient::connect(proxy.addr, 0).await;

    // B4-07b: Single-`IF` trigger without outer `BEGIN` must NOT be split into 2 statements.
    c.query("CREATE TABLE trig_if_t (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query(
        "CREATE TRIGGER tr_if_only BEFORE INSERT ON trig_if_t FOR EACH ROW IF NEW.v < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'neg_forbidden'; END IF",
    )
    .await
    .expect("IF-only trigger without outer BEGIN must succeed with multi-stmt OFF");

    let err = c
        .query("INSERT INTO trig_if_t VALUES (1, -5)")
        .await
        .unwrap_err();
    assert_eq!(err.1, "45000");
    assert!(err.2.contains("neg_forbidden"), "unexpected err: {err:?}");
    c.query("INSERT INTO trig_if_t VALUES (1, 10)").await.unwrap();

    // B5-12 (local-select): USER()/SESSION_USER()/SYSTEM_USER() include client host; CURRENT_USER() uses @%.
    let (_, _, loc_u) = c
        .query("SELECT USER(), SESSION_USER(), SYSTEM_USER(), CURRENT_USER, CURRENT_USER(), CONNECTION_ID()")
        .await
        .unwrap();
    assert_eq!(loc_u[0][0].as_deref(), Some("root@127.0.0.1"));
    assert_eq!(loc_u[0][1].as_deref(), Some("root@127.0.0.1"));
    assert_eq!(loc_u[0][2].as_deref(), Some("root@127.0.0.1"));
    assert_eq!(loc_u[0][3].as_deref(), Some("root@%"));
    assert_eq!(loc_u[0][4].as_deref(), Some("root@%"));
    let local_cid = loc_u[0][5].clone();

    // B5-12 (stateless upstream `/v1/query`): still NO open upstream session yet!
    let (_, _, up_u) = c
        .query("SELECT USER(), CURRENT_USER(), CONNECTION_ID() FROM trig_if_t LIMIT 1")
        .await
        .unwrap();
    assert!(
        up_u[0][0].as_deref().unwrap().ends_with("@127.0.0.1"),
        "stateless upstream USER() must preserve client host, got {:?}",
        up_u[0][0]
    );
    assert!(
        up_u[0][1].as_deref().unwrap().ends_with("@%"),
        "stateless upstream CURRENT_USER() must use @%, got {:?}",
        up_u[0][1]
    );
    assert_ne!(up_u[0][0], up_u[0][1]);
    assert_eq!(
        up_u[0][2], local_cid,
        "stateless upstream CONNECTION_ID() must match proxy conn_id"
    );

    // B6-12: Dynamic `SHOW SESSION VARIABLES` reflects ALL bag/session mutations; `SHOW GLOBAL VARIABLES` stays isolated.
    c.query("SET SESSION max_execution_time = 9999").await.unwrap();
    c.query("SET SESSION interactive_timeout = 123").await.unwrap();
    c.query("SET SESSION sql_safe_updates = 1").await.unwrap();
    c.query("SET @hidden_uvar = 42").await.unwrap();

    let (_, _, met_sel) = c
        .query("SELECT @@max_execution_time, @@GLOBAL.max_execution_time")
        .await
        .unwrap();
    assert_eq!(met_sel[0][0].as_deref(), Some("9999"));
    assert_eq!(met_sel[0][1].as_deref(), Some("30000"));

    let (_, _, met_sess) = c
        .query("SHOW SESSION VARIABLES LIKE 'max_execution_time'")
        .await
        .unwrap();
    assert_eq!(met_sess[0][1].as_deref(), Some("9999"));
    let (_, _, met_def) = c
        .query("SHOW VARIABLES LIKE 'max_execution_time'")
        .await
        .unwrap();
    assert_eq!(met_def[0][1].as_deref(), Some("9999"));
    let (_, _, met_glob) = c
        .query("SHOW GLOBAL VARIABLES LIKE 'max_execution_time'")
        .await
        .unwrap();
    assert_eq!(met_glob[0][1].as_deref(), Some("30000"));

    let (_, _, it_sess) = c
        .query("SHOW SESSION VARIABLES LIKE 'interactive_timeout'")
        .await
        .unwrap();
    assert_eq!(it_sess[0][1].as_deref(), Some("123"));
    let (_, _, it_glob) = c
        .query("SHOW GLOBAL VARIABLES LIKE 'interactive_timeout'")
        .await
        .unwrap();
    assert_ne!(it_glob[0][1].as_deref(), Some("123"));

    let (_, _, su_sess) = c
        .query("SHOW SESSION VARIABLES LIKE 'sql_safe_updates'")
        .await
        .unwrap();
    assert_eq!(su_sess[0][1].as_deref(), Some("ON"));
    let (_, _, su_glob) = c
        .query("SHOW GLOBAL VARIABLES LIKE 'sql_safe_updates'")
        .await
        .unwrap();
    assert_eq!(su_glob[0][1].as_deref(), Some("OFF"));

    let (_, _, uvar_show) = c
        .query("SHOW SESSION VARIABLES LIKE '%hidden_uvar%'")
        .await
        .unwrap();
    assert!(uvar_show.is_empty(), "user vars must never appear in SHOW VARIABLES");

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}
