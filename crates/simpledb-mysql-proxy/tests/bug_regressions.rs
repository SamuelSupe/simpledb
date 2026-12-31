use axum::{
    Json, Router,
    routing::{delete, get, post},
};
use bytes::{BufMut, BytesMut};
use rustls::ClientConfig;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls_pki_types::pem::PemObject;
use serde_json::json;
use simpledb_common::config::{AuthConfig, StorageConfig, TlsConfig, TxnConfig};
use simpledb_common::{ColumnMeta, Datum};
use simpledb_mysql_proxy::auth::{
    AUTH_PLUGIN_CACHING_SHA2, AUTH_PLUGIN_CLEARTEXT, AUTH_PLUGIN_NATIVE, unmask_rsa_password,
};
use simpledb_mysql_proxy::interceptor::{
    ProxyAction, UP_COMMIT, UP_RO, UP_SESS, classify_statement, parse_use, split_sql_statements,
};
use simpledb_mysql_proxy::protocol::packet::{
    PacketIo, put_lenenc_bytes, read_lenenc_bytes, read_lenenc_int,
};
use simpledb_mysql_proxy::protocol::resultset::{
    decode_binary_params, write_binary_resultset, write_text_resultset,
};
use simpledb_mysql_proxy::protocol::{
    CHARSET_UTF8MB4_GENERAL_CI, CLIENT_DEPRECATE_EOF, CLIENT_LONG_FLAG, CLIENT_LONG_PASSWORD,
    CLIENT_MULTI_RESULTS, CLIENT_MULTI_STATEMENTS, CLIENT_PLUGIN_AUTH,
    CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA, CLIENT_PROTOCOL_41, CLIENT_SECURE_CONNECTION,
    CLIENT_SSL, CLIENT_TRANSACTIONS, COM_FIELD_LIST, COM_INIT_DB, COM_QUERY, COM_QUIT,
    COM_RESET_CONNECTION, COM_STMT_EXECUTE, COM_STMT_PREPARE, COM_STMT_SEND_LONG_DATA,
    MAX_FRAME_PAYLOAD, MYSQL_TYPE_LONGLONG, MYSQL_TYPE_NEWDECIMAL, MYSQL_TYPE_VAR_STRING,
    SERVER_MORE_RESULTS_EXISTS, SERVER_STATUS_IN_TRANS, UNSIGNED_FLAG, col_ty_from_simpledb,
};
use simpledb_mysql_proxy::{MysqlProxyConfig, StaticUserEntry, start_mysql_proxy};
use simpledb_server::start_primary_node;
use std::net::SocketAddr;
use std::pin::Pin;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsConnector;

struct RawClient {
    io: TcpStream,
    seq: u8,
}

impl RawClient {
    async fn connect(
        addr: SocketAddr,
        user: &str,
        plugin: &str,
        auth: &[u8],
    ) -> Result<Self, (u16, String, String)> {
        Self::connect_caps(addr, user, plugin, auth, 0).await
    }

    async fn connect_caps(
        addr: SocketAddr,
        user: &str,
        plugin: &str,
        auth: &[u8],
        extra_caps: u32,
    ) -> Result<Self, (u16, String, String)> {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut c = Self { io: tcp, seq: 0 };
        let init = c.read_pkt().await.unwrap();
        assert_eq!(init[0], 10);
        let caps = CLIENT_LONG_PASSWORD
            | CLIENT_LONG_FLAG
            | CLIENT_PROTOCOL_41
            | CLIENT_TRANSACTIONS
            | CLIENT_SECURE_CONNECTION
            | CLIENT_MULTI_RESULTS
            | CLIENT_PLUGIN_AUTH
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | CLIENT_DEPRECATE_EOF
            | extra_caps;
        let mut r = BytesMut::new();
        r.put_u32_le(caps);
        r.put_u32_le(64 * 1024 * 1024);
        r.put_u8(CHARSET_UTF8MB4_GENERAL_CI as u8);
        r.put_slice(&[0; 23]);
        r.put_slice(user.as_bytes());
        r.put_u8(0);
        put_lenenc_bytes(&mut r, auth);
        r.put_slice(plugin.as_bytes());
        r.put_u8(0);
        c.write_pkt(&r).await;
        let rep = c.read_pkt().await.unwrap();
        match rep[0] {
            0x00 => Ok(c),
            0xFF => Err(parse_err(&rep)),
            other => panic!("unexpected auth reply 0x{other:02x}"),
        }
    }

    async fn read_pkt(&mut self) -> Option<Vec<u8>> {
        let mut h = [0u8; 4];
        match self.io.read_exact(&mut h).await {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return None,
            Err(e) => panic!("read hdr: {e}"),
        }
        let len = (h[0] as usize) | ((h[1] as usize) << 8) | ((h[2] as usize) << 16);
        self.seq = h[3].wrapping_add(1);
        let mut body = vec![0u8; len];
        self.io.read_exact(&mut body).await.unwrap();
        Some(body)
    }

    async fn write_pkt(&mut self, p: &[u8]) {
        let n = p.len();
        let mut f = BytesMut::with_capacity(4 + n);
        f.put_slice(&[n as u8, (n >> 8) as u8, (n >> 16) as u8, self.seq]);
        self.seq = self.seq.wrapping_add(1);
        f.put_slice(p);
        self.io.write_all(&f).await.unwrap();
    }

    async fn query(
        &mut self,
        sql: &str,
    ) -> Result<(u16, Vec<String>, Vec<Vec<Option<String>>>), (u16, String, String)> {
        self.seq = 0;
        let mut b = Vec::with_capacity(1 + sql.len());
        b.push(COM_QUERY);
        b.extend_from_slice(sql.as_bytes());
        self.write_pkt(&b).await;
        let first = self.read_pkt().await.unwrap();
        match first[0] {
            0x00 => {
                let mut p = 1;
                let _ = read_lenenc_int(&first, &mut p).unwrap();
                let _ = read_lenenc_int(&first, &mut p).unwrap();
                let fl = u16::from_le_bytes([first[p], first[p + 1]]);
                Ok((fl, vec![], vec![]))
            }
            0xFF => Err(parse_err(&first)),
            _ => {
                let mut p = 0;
                let n = read_lenenc_int(&first, &mut p).unwrap() as usize;
                let mut cols = Vec::with_capacity(n);
                for _ in 0..n {
                    let cd = self.read_pkt().await.unwrap();
                    let mut q = 0;
                    for _ in 0..4 {
                        let _ = read_lenenc_bytes(&cd, &mut q).unwrap();
                    }
                    let name = String::from_utf8(read_lenenc_bytes(&cd, &mut q).unwrap().to_vec())
                        .unwrap();
                    cols.push(name);
                }
                let mut rows = Vec::new();
                let fl = loop {
                    let pkt = self.read_pkt().await.unwrap();
                    if pkt[0] == 0xFE && pkt.len() < 9 {
                        break u16::from_le_bytes([pkt[3], pkt[4]]);
                    }
                    let mut q = 0;
                    let mut row = Vec::with_capacity(n);
                    for _ in 0..n {
                        if pkt[q] == 0xFB {
                            q += 1;
                            row.push(None);
                        } else {
                            let v = read_lenenc_bytes(&pkt, &mut q).unwrap();
                            row.push(Some(String::from_utf8(v.to_vec()).unwrap()));
                        }
                    }
                    rows.push(row);
                };
                Ok((fl, cols, rows))
            }
        }
    }

    async fn query_multi(&mut self, sql: &str) -> Result<usize, (u16, String, String)> {
        self.seq = 0;
        let mut b = Vec::with_capacity(1 + sql.len());
        b.push(COM_QUERY);
        b.extend_from_slice(sql.as_bytes());
        self.write_pkt(&b).await;
        let mut count = 0usize;
        loop {
            let first = self.read_pkt().await.unwrap();
            count += 1;
            match first[0] {
                0x00 => {
                    let mut p = 1;
                    let _ = read_lenenc_int(&first, &mut p).unwrap();
                    let _ = read_lenenc_int(&first, &mut p).unwrap();
                    let fl = u16::from_le_bytes([first[p], first[p + 1]]);
                    if fl & SERVER_MORE_RESULTS_EXISTS == 0 {
                        return Ok(count);
                    }
                }
                0xFF => return Err(parse_err(&first)),
                _ => {
                    let mut p = 0;
                    let n = read_lenenc_int(&first, &mut p).unwrap() as usize;
                    for _ in 0..n {
                        let _ = self.read_pkt().await.unwrap();
                    }
                    let fl = loop {
                        let pkt = self.read_pkt().await.unwrap();
                        if pkt[0] == 0xFE && pkt.len() < 9 {
                            break u16::from_le_bytes([pkt[3], pkt[4]]);
                        }
                    };
                    if fl & SERVER_MORE_RESULTS_EXISTS == 0 {
                        return Ok(count);
                    }
                }
            }
        }
    }

    async fn quit(mut self) {
        self.seq = 0;
        self.write_pkt(&[COM_QUIT]).await;
    }
}

fn parse_err(pkt: &[u8]) -> (u16, String, String) {
    let code = u16::from_le_bytes([pkt[1], pkt[2]]);
    let st = String::from_utf8_lossy(&pkt[4..9]).to_string();
    let msg = String::from_utf8_lossy(&pkt[9..]).to_string();
    (code, st, msg)
}

async fn start_env(
    cfg_fn: impl FnOnce(&mut MysqlProxyConfig),
) -> (
    simpledb_server::RunningNode,
    simpledb_mysql_proxy::RunningMysqlProxy,
) {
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

/// BUG-01: Oversize packet returns fatal 1153 and closes TCP connection (no stream desync);
/// out-of-order continuation frame returns fatal 1156.
#[tokio::test]
async fn bug01_oversize_packet_and_out_of_order_continuation_are_fatal() {
    let (primary, proxy) = start_env(|c| c.max_allowed_packet = 2048).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    // Send a 4096-byte packet (> 2048 max_allowed_packet)
    let mut oversized = vec![b'a'; 4096];
    oversized[0] = COM_QUERY;
    c.seq = 0;
    c.write_pkt(&oversized).await;
    let err_pkt = c.read_pkt().await.expect("expected 1153 ERR packet");
    assert_eq!(err_pkt[0], 0xFF);
    let (code, st, _) = parse_err(&err_pkt);
    assert_eq!(code, 1153);
    assert_eq!(st, "08S01");
    // Connection must be closed by server immediately (EOF, no residual garbage bytes).
    assert!(
        c.read_pkt().await.is_none(),
        "server must close connection after fatal 1153"
    );

    // Out-of-order continuation sequence_id on multi-frame packet must return fatal 1156.
    let (mut client_io, server_io) = tokio::io::duplex(64 * 1024);
    let writer = tokio::spawn(async move {
        // Frame 1: full MAX_FRAME_PAYLOAD header with seq=0
        let n = MAX_FRAME_PAYLOAD;
        let h1 = [n as u8, (n >> 8) as u8, (n >> 16) as u8, 0];
        let _ = client_io.write_all(&h1).await;
        let zeros = vec![0u8; 64 * 1024];
        let mut rem = n;
        while rem > 0 {
            let chunk = rem.min(zeros.len());
            if client_io.write_all(&zeros[..chunk]).await.is_err() {
                return;
            }
            rem -= chunk;
        }
        // Frame 2: wrong seq=2 (should be 1)
        let _ = client_io.write_all(&[1, 0, 0, 2, b'x']).await;
    });
    let mut pio = PacketIo::new(server_io);
    let err = pio.read_packet(MAX_FRAME_PAYLOAD + 1024).await.unwrap_err();
    assert!(err.is_fatal());
    assert_eq!(err.to_mysql_err().0, 1156);
    drop(pio);
    let _ = writer.await;

    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-02: `BIGINT(20) UNSIGNED` preserves `UNSIGNED_FLAG` and `u64::MAX` in binary protocol.
#[tokio::test]
async fn bug02_bigint_width_unsigned_preserves_u64_max_in_binary_protocol() {
    let (ft, fl, _, _) = col_ty_from_simpledb("BIGINT(20) UNSIGNED", &[], 0);
    assert_eq!(ft, MYSQL_TYPE_LONGLONG);
    assert_ne!(fl & UNSIGNED_FLAG, 0);

    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c.query("CREATE TABLE u64_t (id INT PRIMARY KEY, v BIGINT UNSIGNED)")
        .await
        .unwrap();
    c.query("INSERT INTO u64_t VALUES (1, 18446744073709551615)")
        .await
        .unwrap();

    // Prepare + binary execute
    c.seq = 0;
    let mut prep = vec![COM_STMT_PREPARE];
    prep.extend_from_slice(b"SELECT v FROM u64_t WHERE id = ?");
    c.write_pkt(&prep).await;
    let ok = c.read_pkt().await.unwrap();
    assert_eq!(ok[0], 0x00);
    let stmt_id = u32::from_le_bytes(ok[1..5].try_into().unwrap());
    let num_cols = u16::from_le_bytes(ok[5..7].try_into().unwrap());
    let num_params = u16::from_le_bytes(ok[7..9].try_into().unwrap());
    assert_eq!(num_cols, 1);
    assert_eq!(num_params, 1);
    let _param_def = c.read_pkt().await.unwrap();
    let _col_def = c.read_pkt().await.unwrap();

    c.seq = 0;
    let mut ex = BytesMut::new();
    ex.put_u8(COM_STMT_EXECUTE);
    ex.put_u32_le(stmt_id);
    ex.put_u8(0);
    ex.put_u32_le(1);
    ex.put_u8(0);
    ex.put_u8(1);
    ex.put_u8(MYSQL_TYPE_LONGLONG);
    ex.put_u8(0);
    ex.put_i64_le(1);
    c.write_pkt(&ex).await;

    let col_cnt = c.read_pkt().await.unwrap();
    assert_eq!(col_cnt[0], 1);
    let col_def = c.read_pkt().await.unwrap();
    // Parse column type & flags at end of ColumnDefinition41
    let mut p = 0;
    for _ in 0..6 {
        let _ = read_lenenc_bytes(&col_def, &mut p).unwrap();
    }
    let ftype = col_def[p + 1 + 2 + 4];
    let fflags = u16::from_le_bytes([col_def[p + 8], col_def[p + 9]]);
    assert_eq!(ftype, MYSQL_TYPE_LONGLONG);
    assert_ne!(
        fflags & UNSIGNED_FLAG,
        0,
        "BIGINT UNSIGNED must set UNSIGNED_FLAG"
    );

    let row_pkt = c.read_pkt().await.unwrap();
    // Binary row: [0x00, null_bitmap (1 byte), 8-byte u64 LE]
    assert_eq!(row_pkt[0], 0x00);
    assert_eq!(row_pkt[1], 0x00);
    let val = u64::from_le_bytes(row_pkt[2..10].try_into().unwrap());
    assert_eq!(val, u64::MAX);
    let eof = c.read_pkt().await.unwrap();
    assert_eq!(eof[0], 0xFE);

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-03: `SET sysvar = @user_var` evaluates user variable and failed multi-SET is atomic.
#[tokio::test]
async fn bug03_set_from_user_var_and_atomic_multi_set() {
    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();

    c.query("SET @OLD_SQL_MODE = @@SQL_MODE").await.unwrap();
    c.query("SET sql_mode = ''").await.unwrap();
    let (_, _, rows) = c.query("SELECT @@sql_mode").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some(""));

    c.query("SET sql_mode = @OLD_SQL_MODE").await.unwrap();
    let (_, _, rows) = c.query("SELECT @@sql_mode").await.unwrap();
    assert_eq!(
        rows[0][0].as_deref(),
        Some("STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION")
    );

    // Failed multi-SET must not partially mutate autocommit.
    let err = c
        .query("SET autocommit = 0, transaction_isolation = 'INVALID_ISO'")
        .await
        .unwrap_err();
    assert_eq!(err.0, 1231);
    let (_, _, rows) = c.query("SELECT @@autocommit").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("1"));

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-04: String literal `'GET_LOCK('` doesn't pin session; `GET_LOCK ('k', 0)` with space does.
#[tokio::test]
async fn bug04_get_lock_scanner_quotes_and_whitespace() {
    let lit = classify_statement("SELECT 'GET_LOCK('").unwrap();
    assert!(matches!(lit, ProxyAction::Upstream { f } if f & UP_SESS == 0));
    let sp = classify_statement("SELECT GET_LOCK ('k', 0)").unwrap();
    assert!(matches!(sp, ProxyAction::Upstream { f } if f & UP_SESS != 0));
    let cm = classify_statement("SELECT /* c */ RELEASE_LOCK ('k')").unwrap();
    assert!(matches!(cm, ProxyAction::Upstream { f } if f & UP_SESS != 0));

    let (primary, proxy) = start_env(|_| {}).await;
    let mut c1 = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    let mut c2 = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();

    let (_, _, r) = c1.query("SELECT 'GET_LOCK('").await.unwrap();
    assert_eq!(r[0][0].as_deref(), Some("GET_LOCK("));

    let (_, _, r1) = c1.query("SELECT GET_LOCK ('bug04_key', 0)").await.unwrap();
    assert_eq!(r1[0][0].as_deref(), Some("1"));
    let (_, _, r2) = c2.query("SELECT GET_LOCK ('bug04_key', 0)").await.unwrap();
    assert_eq!(r2[0][0].as_deref(), Some("0"));
    let (_, _, rel) = c1.query("SELECT RELEASE_LOCK ('bug04_key')").await.unwrap();
    assert_eq!(rel[0][0].as_deref(), Some("1"));
    let (_, _, r2b) = c2.query("SELECT GET_LOCK ('bug04_key', 0)").await.unwrap();
    assert_eq!(r2b[0][0].as_deref(), Some("1"));
    let _ = c2.query("SELECT RELEASE_LOCK ('bug04_key')").await.unwrap();

    c1.quit().await;
    c2.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-05: `LOCK TABLES` implicitly commits active tx; `SHOW`/`DESCRIBE`/`EXPLAIN` do not open tx.
#[tokio::test]
async fn bug05_lock_tables_implicit_commit_and_show_describe_no_tx() {
    let (primary, proxy) = start_env(|_| {}).await;
    let mut c1 = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    let mut c2 = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();

    c1.query("CREATE TABLE t5 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c1.query("SET autocommit = 0").await.unwrap();

    let (fl, _, _) = c1.query("SHOW TABLES").await.unwrap();
    assert_eq!(
        fl & SERVER_STATUS_IN_TRANS,
        0,
        "SHOW TABLES must not start tx"
    );
    let (fl, _, _) = c1.query("DESCRIBE t5").await.unwrap();
    assert_eq!(fl & SERVER_STATUS_IN_TRANS, 0, "DESCRIBE must not start tx");
    let (fl, _, _) = c1.query("EXPLAIN SELECT * FROM t5").await.unwrap();
    assert_eq!(fl & SERVER_STATUS_IN_TRANS, 0, "EXPLAIN must not start tx");

    let (fl, _, _) = c1.query("INSERT INTO t5 VALUES (1, 99)").await.unwrap();
    assert_ne!(fl & SERVER_STATUS_IN_TRANS, 0);
    assert_eq!(proxy.metrics.active_transactions.load(Ordering::Relaxed), 1);

    // LOCK TABLES must implicitly commit active tx before running LOCK TABLES.
    c1.query("LOCK TABLES t5 WRITE").await.unwrap();
    assert_eq!(proxy.metrics.active_transactions.load(Ordering::Relaxed), 0);
    c1.query("UNLOCK TABLES").await.unwrap();

    let (_, _, rows) = c2.query("SELECT v FROM t5 WHERE id = 1").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("99"));

    c1.quit().await;
    c2.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-06: Failed `/v1/tx/commit` sends best-effort `/v1/tx/rollback` so row locks don't leak.
#[tokio::test]
async fn bug06_failed_commit_triggers_best_effort_rollback() {
    let rolled_back = Arc::new(AtomicBool::new(false));
    let rb_flag = rolled_back.clone();
    let app = Router::new()
        .route("/v1/auth/me", get(|| async { Json(json!({"principal": "root", "role": "admin"})) }))
        .route("/v1/tx/begin", post(|| async { Json(json!({"tx_id": "tx-bug06", "read_lsn": 1})) }))
        .route("/v1/query", post(|| async { Json(json!({"columns": [], "rows": [], "rows_affected": 1, "lsn": 2})) }))
        .route("/v1/tx/commit", post(|| async {
            (axum::http::StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": {"code": 1105, "sql_state": "HY000", "message": "injected commit failure"}})))
        }))
        .route("/v1/tx/rollback", post(move || {
            let f = rb_flag.clone();
            async move {
                f.store(true, Ordering::SeqCst);
                Json(json!({"status": "rolled_back"}))
            }
        }));
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(ln, app).await;
    });

    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{mock_addr}"),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c.query("BEGIN").await.unwrap();
    c.query("UPDATE t SET v = 1").await.unwrap();
    let err = c.query("COMMIT").await.unwrap_err();
    assert_eq!(err.0, 1105);
    assert!(
        rolled_back.load(Ordering::SeqCst),
        "failed commit must trigger rollback"
    );
    assert_eq!(proxy.metrics.active_transactions.load(Ordering::Relaxed), 0);

    c.quit().await;
    proxy.shutdown().await;
    srv.abort();
}

/// BUG-07: `COM_STMT_PREPARE` rejects invalid SQL, binary EXECUTE binds `?` in SET/LocalSelect,
/// and failed `decode_binary_params` clears stale `long_data`.
#[tokio::test]
async fn bug07_prepare_validation_local_params_and_long_data_cleanup() {
    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();

    // 1. Invalid SQL rejected at prepare time with 1064
    c.seq = 0;
    let mut bad = vec![COM_STMT_PREPARE];
    bad.extend_from_slice(b"SELECT FROM WHERE ???");
    c.write_pkt(&bad).await;
    let rep = c.read_pkt().await.unwrap();
    assert_eq!(rep[0], 0xFF);
    assert_eq!(parse_err(&rep).0, 1064);

    // 2. Binary EXECUTE binds `?` in SET @v = ?
    c.seq = 0;
    let mut p1 = vec![COM_STMT_PREPARE];
    p1.extend_from_slice(b"SET @b7 = ?");
    c.write_pkt(&p1).await;
    let ok = c.read_pkt().await.unwrap();
    assert_eq!(ok[0], 0x00);
    let sid1 = u32::from_le_bytes(ok[1..5].try_into().unwrap());
    let _ = c.read_pkt().await.unwrap();

    c.seq = 0;
    let mut ex = BytesMut::new();
    ex.put_u8(COM_STMT_EXECUTE);
    ex.put_u32_le(sid1);
    ex.put_u8(0);
    ex.put_u32_le(1);
    ex.put_u8(0);
    ex.put_u8(1);
    ex.put_u8(MYSQL_TYPE_LONGLONG);
    ex.put_u8(0);
    ex.put_i64_le(42);
    c.write_pkt(&ex).await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 0x00);
    let (_, _, rows) = c.query("SELECT @b7").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("42"));

    // 3. Binary EXECUTE binds `?` in LocalSelect (`SELECT ?, DATABASE()`)
    c.seq = 0;
    let mut p2 = vec![COM_STMT_PREPARE];
    p2.extend_from_slice(b"SELECT ?, DATABASE()");
    c.write_pkt(&p2).await;
    let ok2 = c.read_pkt().await.unwrap();
    assert_eq!(ok2[0], 0x00);
    let sid2 = u32::from_le_bytes(ok2[1..5].try_into().unwrap());
    let nc2 = u16::from_le_bytes(ok2[5..7].try_into().unwrap());
    let np2 = u16::from_le_bytes(ok2[7..9].try_into().unwrap());
    for _ in 0..np2 {
        let _ = c.read_pkt().await.unwrap();
    }
    for _ in 0..nc2 {
        let _ = c.read_pkt().await.unwrap();
    }

    // Send invalid UTF-8 JSON long_data, trigger decode_binary_params error (1366), then verify stale long_data is cleared!
    c.seq = 0;
    let mut ld = BytesMut::new();
    ld.put_u8(COM_STMT_SEND_LONG_DATA);
    ld.put_u32_le(sid2);
    ld.put_u16_le(0);
    ld.put_slice(&[0xFF, 0xFE]);
    c.write_pkt(&ld).await;

    c.seq = 0;
    let mut ex_bad = BytesMut::new();
    ex_bad.put_u8(COM_STMT_EXECUTE);
    ex_bad.put_u32_le(sid2);
    ex_bad.put_u8(0);
    ex_bad.put_u32_le(1);
    ex_bad.put_u8(0);
    ex_bad.put_u8(1);
    ex_bad.put_u8(0xF5); // MYSQL_TYPE_JSON strictly requires valid UTF-8
    ex_bad.put_u8(0);
    c.write_pkt(&ex_bad).await;
    let err_rep = c.read_pkt().await.unwrap();
    assert_eq!(err_rep[0], 0xFF);
    assert_eq!(parse_err(&err_rep).0, 1366);

    // Re-execute with valid string "fresh" -> must NOT see stale long_data!
    c.seq = 0;
    let mut ex_ok = BytesMut::new();
    ex_ok.put_u8(COM_STMT_EXECUTE);
    ex_ok.put_u32_le(sid2);
    ex_ok.put_u8(0);
    ex_ok.put_u32_le(1);
    ex_ok.put_u8(0);
    ex_ok.put_u8(1);
    ex_ok.put_u8(MYSQL_TYPE_VAR_STRING);
    ex_ok.put_u8(0);
    put_lenenc_bytes(&mut ex_ok, b"fresh");
    c.write_pkt(&ex_ok).await;

    assert_eq!(c.read_pkt().await.unwrap()[0], 2);
    let _c1 = c.read_pkt().await.unwrap();
    let _c2 = c.read_pkt().await.unwrap();
    let row = c.read_pkt().await.unwrap();
    let mut q = 2; // 0x00 header + 1-byte null bitmap
    assert_eq!(read_lenenc_bytes(&row, &mut q).unwrap(), b"fresh");
    assert_eq!(read_lenenc_bytes(&row, &mut q).unwrap(), b"default");
    assert_eq!(c.read_pkt().await.unwrap()[0], 0xFE);

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-08: `USE` unescapes doubled backticks cleanly.
#[test]
fn bug08_use_unescapes_doubled_backticks() {
    assert_eq!(parse_use("USE `my``db`").unwrap(), "my`db");
    assert_eq!(parse_use("USE DATABASE `a``b``c`").unwrap(), "a`b`c");
    assert!(parse_use("USE `unterminated").is_err());
}

/// BUG-09: `mysql_native_password` accepts `[0x00]` for empty password; RSA unmask rejects missing NUL.
#[tokio::test]
async fn bug09_native_empty_password_nul_and_rsa_missing_nul() {
    let nonce = [0x41u8; 20];
    // Payload without NUL terminator after XOR must be rejected.
    let no_nul: Vec<u8> = b"secret"
        .iter()
        .enumerate()
        .map(|(i, b)| b ^ nonce[i % 20])
        .collect();
    assert!(unmask_rsa_password(&no_nul, &nonce).is_err());
    // Payload with trailing NUL must succeed.
    let mut with_nul = no_nul;
    with_nul.push(nonce[6]); // 0x00 ^ nonce[6]
    assert_eq!(unmask_rsa_password(&with_nul, &nonce).unwrap(), "secret");

    let (primary, proxy) = start_env(|c| {
        c.static_users = vec![StaticUserEntry {
            username: "empty_user".into(),
            password: String::new(),
            tenant: "default".into(),
            ..Default::default()
        }];
    })
    .await;
    let mut c = RawClient::connect(proxy.addr, "empty_user", AUTH_PLUGIN_NATIVE, &[0x00])
        .await
        .expect("empty password with [0x00] must succeed for mysql_native_password");
    let (_, _, rows) = c.query("SELECT 1").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("1"));

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-10: `SHOW COUNT(*) WARNINGS/ERRORS` supported and `COM_RESET_CONNECTION` propagates
/// `eager_sql_session` errors instead of silently ignoring them.
#[tokio::test]
async fn bug10_show_count_and_eager_session_reset() {
    let (primary, proxy) = start_env(|c| c.eager_sql_session = true).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    let (_, cols, rows) = c.query("SHOW COUNT(*) WARNINGS").await.unwrap();
    assert_eq!(cols, vec!["@@session.warning_count"]);
    assert_eq!(rows[0][0].as_deref(), Some("0"));
    let (_, cols, rows) = c.query("SHOW COUNT(*) ERRORS").await.unwrap();
    assert_eq!(cols, vec!["@@session.error_count"]);
    assert_eq!(rows[0][0].as_deref(), Some("0"));

    // Reset connection succeeds when upstream sessions are healthy.
    c.seq = 0;
    c.write_pkt(&[COM_RESET_CONNECTION]).await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 0x00);
    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;

    // Verify COM_RESET_CONNECTION propagates error when /v1/sessions fails on reset.
    let calls = Arc::new(AtomicUsize::new(0));
    let c2 = calls.clone();
    let app = Router::new()
        .route("/v1/auth/me", get(|| async { Json(json!({"principal": "root", "role": "admin"})) }))
        .route("/v1/sessions", post(move || {
            let n = c2.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    (axum::http::StatusCode::OK, Json(json!({"session_id": "00000000-0000-0000-0000-000000000001"})))
                } else {
                    (axum::http::StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": {"code": 1105, "sql_state": "HY000", "message": "session create failed"}})))
                }
            }
        }))
        .route("/v1/sessions/{id}", delete(|| async { Json(json!({"deleted": true})) }));
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(ln, app).await;
    });
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{mock_addr}"),
        eager_sql_session: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c.seq = 0;
    c.write_pkt(&[COM_RESET_CONNECTION]).await;
    let rep = c.read_pkt().await.unwrap();
    assert_eq!(
        rep[0], 0xFF,
        "COM_RESET_CONNECTION must propagate eager_sql_session error"
    );
    assert_eq!(parse_err(&rep).0, 1105);
    proxy.shutdown().await;
    srv.abort();
}

/// Wrapper stream that prepends framed SSLRequest into the very first TLS ClientHello write
/// so both arrive in a single TCP segment (BUG-11).
struct PipelinedSslStream {
    tcp: TcpStream,
    prefix: Vec<u8>,
}
impl AsyncRead for PipelinedSslStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.tcp).poll_read(cx, buf)
    }
}
impl AsyncWrite for PipelinedSslStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if !self.prefix.is_empty() {
            let mut combined = Vec::with_capacity(self.prefix.len() + buf.len());
            combined.extend_from_slice(&self.prefix);
            combined.extend_from_slice(buf);
            match Pin::new(&mut self.tcp).poll_write(cx, &combined) {
                Poll::Ready(Ok(written)) => {
                    let plen = self.prefix.len();
                    if written >= plen {
                        self.prefix.clear();
                        return Poll::Ready(Ok(written - plen));
                    }
                    self.prefix.drain(..written);
                    return Poll::Ready(Ok(0));
                }
                other => return other,
            }
        }
        Pin::new(&mut self.tcp).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}

/// BUG-11: Pipelined `SSLRequest` + TLS `ClientHello` in a single TCP segment must succeed.
#[tokio::test]
async fn bug11_pipelined_ssl_request_and_tls_client_hello() {
    let dir = tempfile::tempdir().unwrap();
    let (ca_key, ca_crt) = (dir.path().join("ca.key"), dir.path().join("ca.crt"));
    let (srv_key, srv_csr, srv_crt, ext) = (
        dir.path().join("srv.key"),
        dir.path().join("srv.csr"),
        dir.path().join("srv.crt"),
        dir.path().join("srv.ext"),
    );
    let run_ssl = |args: &[&str]| {
        let out = Command::new("openssl")
            .args(args)
            .output()
            .expect("openssl");
        assert!(
            out.status.success(),
            "openssl failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_ssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=Bug11 Test CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca_crt.to_str().unwrap(),
    ]);
    run_ssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-subj",
        "/CN=localhost",
        "-keyout",
        srv_key.to_str().unwrap(),
        "-out",
        srv_csr.to_str().unwrap(),
    ]);
    std::fs::write(
        &ext,
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();
    run_ssl(&[
        "x509",
        "-req",
        "-days",
        "1",
        "-CAcreateserial",
        "-in",
        srv_csr.to_str().unwrap(),
        "-CA",
        ca_crt.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-extfile",
        ext.to_str().unwrap(),
        "-out",
        srv_crt.to_str().unwrap(),
    ]);

    let (primary, proxy) = start_env(|c| {
        c.tls = Some(TlsConfig {
            cert_path: srv_crt.to_str().unwrap().into(),
            key_path: srv_key.to_str().unwrap().into(),
            client_ca_path: None,
        });
        c.require_tls = true;
    })
    .await;

    let mut tcp = TcpStream::connect(proxy.addr).await.unwrap();
    tcp.set_nodelay(true).unwrap();
    // Read Initial Handshake v10
    let mut h = [0u8; 4];
    tcp.read_exact(&mut h).await.unwrap();
    let len = (h[0] as usize) | ((h[1] as usize) << 8) | ((h[2] as usize) << 16);
    let mut init = vec![0u8; len];
    tcp.read_exact(&mut init).await.unwrap();
    assert_eq!(init[0], 10);

    // Build framed SSLRequest (seq=1) to coalesce with TLS ClientHello in ONE write!
    let caps = CLIENT_LONG_PASSWORD
        | CLIENT_LONG_FLAG
        | CLIENT_PROTOCOL_41
        | CLIENT_SSL
        | CLIENT_TRANSACTIONS
        | CLIENT_SECURE_CONNECTION
        | CLIENT_PLUGIN_AUTH
        | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
        | CLIENT_DEPRECATE_EOF;
    let mut ssl_frame = BytesMut::with_capacity(36);
    ssl_frame.put_slice(&[32, 0, 0, 1]);
    ssl_frame.put_u32_le(caps);
    ssl_frame.put_u32_le(64 * 1024 * 1024);
    ssl_frame.put_u8(CHARSET_UTF8MB4_GENERAL_CI as u8);
    ssl_frame.put_slice(&[0; 23]);

    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut roots = rustls::RootCertStore::empty();
    for c in CertificateDer::pem_file_iter(&ca_crt).unwrap() {
        roots.add(c.unwrap()).unwrap();
    }
    let tls_cfg = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(tls_cfg));
    let piped = PipelinedSslStream {
        tcp,
        prefix: ssl_frame.to_vec(),
    };
    let mut tls = connector
        .connect(ServerName::try_from("localhost").unwrap(), piped)
        .await
        .expect("pipelined SSLRequest + TLS ClientHello must succeed");

    // Send HandshakeResponse41 (seq=2) over TLS and verify login OK!
    let mut resp = BytesMut::new();
    resp.put_u32_le(caps);
    resp.put_u32_le(64 * 1024 * 1024);
    resp.put_u8(CHARSET_UTF8MB4_GENERAL_CI as u8);
    resp.put_slice(&[0; 23]);
    resp.put_slice(b"root\0");
    put_lenenc_bytes(&mut resp, &[]);
    resp.put_slice(AUTH_PLUGIN_CACHING_SHA2.as_bytes());
    resp.put_u8(0);
    let n = resp.len();
    let mut frame = BytesMut::with_capacity(4 + n);
    frame.put_slice(&[n as u8, (n >> 8) as u8, (n >> 16) as u8, 2]);
    frame.put_slice(&resp);
    tls.write_all(&frame).await.unwrap();
    tls.flush().await.unwrap();

    let mut rh = [0u8; 4];
    tls.read_exact(&mut rh).await.unwrap();
    let rlen = (rh[0] as usize) | ((rh[1] as usize) << 8) | ((rh[2] as usize) << 16);
    let mut ok = vec![0u8; rlen];
    tls.read_exact(&mut ok).await.unwrap();
    assert_eq!(
        ok[0], 0x00,
        "TLS login after pipelined SSLRequest must succeed"
    );

    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-12: Pre-auth handshake packets are capped at 64 KiB (rejecting 4-byte 16 MiB OOM headers
/// immediately without allocating) and `DECIMAL` params reject runaway exponents.
#[tokio::test]
async fn bug12_pre_auth_oversize_dos_and_decimal_exponent_oom_guard() {
    let (primary, proxy) = start_env(|_| {}).await;

    // Send only a 4-byte header claiming 16 MiB - 1 before auth -> immediate fatal 1153 + close.
    let mut tcp = TcpStream::connect(proxy.addr).await.unwrap();
    let mut h = [0u8; 4];
    tcp.read_exact(&mut h).await.unwrap();
    let len = (h[0] as usize) | ((h[1] as usize) << 8) | ((h[2] as usize) << 16);
    let mut init = vec![0u8; len];
    tcp.read_exact(&mut init).await.unwrap();

    tcp.write_all(&[0xFF, 0xFF, 0xFF, 0x01]).await.unwrap();
    let mut eh = [0u8; 4];
    tcp.read_exact(&mut eh).await.unwrap();
    let elen = (eh[0] as usize) | ((eh[1] as usize) << 8) | ((eh[2] as usize) << 16);
    let mut err = vec![0u8; elen];
    tcp.read_exact(&mut err).await.unwrap();
    assert_eq!(err[0], 0xFF);
    assert_eq!(parse_err(&err).0, 1153, "pre-auth oversize must fail 1153");
    let mut eof = [0u8; 1];
    assert_eq!(tcp.read(&mut eof).await.unwrap(), 0, "TCP must close");

    // Binary DECIMAL parameter with huge exponent (e.g. 1e99999999) must be rejected (no OOM).
    let mut payload = BytesMut::new();
    payload.put_u8(0); // null bitmap
    payload.put_u8(1); // new_params_bound_flag = 1
    payload.put_u8(MYSQL_TYPE_NEWDECIMAL);
    payload.put_u8(0);
    put_lenenc_bytes(&mut payload, b"1e99999999");
    let mut pos = 0;
    let mut cached = vec![];
    let err = decode_binary_params(&payload, &mut pos, 1, &mut cached, &Default::default())
        .expect_err("runaway decimal exponent must be rejected");
    assert_eq!(err.to_mysql_err().0, 1366);

    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-13: `/v1/tx/batch` must never double-execute on error/timeout, must respect
/// `SET TRANSACTION READ ONLY`, and must not collapse `SAVEPOINT` blocks into `/v1/tx/batch`.
#[tokio::test]
async fn bug13_tx_batch_no_double_exec_and_read_only_and_savepoint() {
    // Part A: Mock upstream where /v1/tx/batch returns 504 timeout -> /v1/tx/begin must NOT run!
    let batch_calls = Arc::new(AtomicUsize::new(0));
    let begin_calls = Arc::new(AtomicUsize::new(0));
    let (bc1, bg1) = (batch_calls.clone(), begin_calls.clone());
    let app = Router::new()
        .route(
            "/v1/auth/me",
            get(|| async { Json(json!({"principal": "root", "role": "admin"})) }),
        )
        .route(
            "/v1/tx/batch",
            post(move || {
                bc1.fetch_add(1, Ordering::SeqCst);
                async {
                    (
                        axum::http::StatusCode::GATEWAY_TIMEOUT,
                        Json(json!({"error": {"code": 1205, "sql_state": "HY000", "message": "timeout"}})),
                    )
                }
            }),
        )
        .route(
            "/v1/tx/begin",
            post(move || {
                bg1.fetch_add(1, Ordering::SeqCst);
                async { Json(json!({"tx_id": "tx-dup", "read_lsn": 1})) }
            }),
        );
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(ln, app).await;
    });
    let mock_proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{mock_addr}"),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut mc = RawClient::connect_caps(
        mock_proxy.addr,
        "root",
        AUTH_PLUGIN_CACHING_SHA2,
        &[],
        CLIENT_MULTI_STATEMENTS,
    )
    .await
    .unwrap();
    let err = mc
        .query_multi("BEGIN; INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); COMMIT;")
        .await
        .expect_err("tx_batch timeout must propagate error");
    assert_eq!(err.0, 1205);
    assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        begin_calls.load(Ordering::SeqCst),
        0,
        "failed tx_batch must NEVER silently retry via /v1/tx/begin"
    );
    assert_eq!(
        mock_proxy
            .metrics
            .active_transactions
            .load(Ordering::Relaxed),
        0
    );
    mc.quit().await;
    mock_proxy.shutdown().await;
    srv.abort();

    // Part B: Real SimpleDB — SET TRANSACTION READ ONLY + SAVEPOINT inside multi-stmt tx.
    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect_caps(
        proxy.addr,
        "root",
        AUTH_PLUGIN_CACHING_SHA2,
        &[],
        CLIENT_MULTI_STATEMENTS,
    )
    .await
    .unwrap();
    c.query("CREATE TABLE b13 (id INT PRIMARY KEY)")
        .await
        .unwrap();

    c.query("SET TRANSACTION READ ONLY").await.unwrap();
    let err = c
        .query_multi("BEGIN; INSERT INTO b13 VALUES (1); COMMIT;")
        .await
        .expect_err("SET TRANSACTION READ ONLY must block write in BEGIN..COMMIT multi-stmt");
    assert_eq!(err.0, 1792);
    // Clean up open interactive tx after error inside multi-stmt
    c.query("ROLLBACK").await.unwrap();

    // SAVEPOINT + ROLLBACK TO SAVEPOINT inside multi-stmt BEGIN..COMMIT must work cleanly.
    let nres = c
        .query_multi(
            "BEGIN; INSERT INTO b13 VALUES (10); SAVEPOINT sp1; INSERT INTO b13 VALUES (20); ROLLBACK TO SAVEPOINT sp1; COMMIT;",
        )
        .await
        .unwrap();
    assert_eq!(nres, 6);
    let (_, _, rows) = c.query("SELECT id FROM b13 ORDER BY id").await.unwrap();
    assert_eq!(rows, vec![vec![Some("10".into())]]);

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-14: `SET autocommit = 1` when already 1 inside an explicit `BEGIN` tx must NOT commit;
/// `SET LOCAL transaction_isolation` must behave as `SESSION` (not next-tx-only).
#[tokio::test]
async fn bug14_set_autocommit_1_noop_in_explicit_tx_and_set_local_session() {
    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c.query("CREATE TABLE b14 (id INT PRIMARY KEY)")
        .await
        .unwrap();

    // autocommit starts ON (1). Explicit BEGIN + INSERT + SET autocommit=1 + ROLLBACK.
    c.query("BEGIN").await.unwrap();
    c.query("INSERT INTO b14 VALUES (1)").await.unwrap();
    let (fl, _, _) = c.query("SET autocommit = 1").await.unwrap();
    assert_ne!(
        fl & SERVER_STATUS_IN_TRANS,
        0,
        "no-op SET autocommit=1 must keep explicit tx open"
    );
    c.query("ROLLBACK").await.unwrap();
    let (_, _, rows) = c.query("SELECT id FROM b14").await.unwrap();
    assert!(
        rows.is_empty(),
        "row inserted before no-op SET autocommit=1 must be rolled back, got {rows:?}"
    );

    // SET LOCAL is a synonym for SET SESSION in MySQL.
    c.query("SET LOCAL transaction_isolation = 'READ-COMMITTED'")
        .await
        .unwrap();
    let (_, _, rows) = c.query("SELECT @@transaction_isolation").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("READ-COMMITTED"));
    c.query("BEGIN").await.unwrap();
    c.query("COMMIT").await.unwrap();
    let (_, _, rows) = c.query("SELECT @@transaction_isolation").await.unwrap();
    assert_eq!(
        rows[0][0].as_deref(),
        Some("READ-COMMITTED"),
        "SET LOCAL must persist beyond one tx"
    );

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-15: Leading, inline, and trailing SQL comments (`/* trace_id=... */`) must not break
/// `COMMIT`, `ROLLBACK`, `START TRANSACTION READ ONLY`, `SET`, `USE`, `SELECT @@...`, or `/*!...*/`.
#[tokio::test]
async fn bug15_trailing_and_inline_sql_comments_and_leading_cond_comment() {
    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c.query("CREATE TABLE b15 (id INT PRIMARY KEY)")
        .await
        .unwrap();

    // COMMIT with trailing comment must commit proxy tx (not leak!).
    c.query("BEGIN /* trace=1 */").await.unwrap();
    c.query("INSERT INTO b15 VALUES (1)").await.unwrap();
    let (fl, _, _) = c.query("COMMIT /* trace=2 */").await.unwrap();
    assert_eq!(fl & SERVER_STATUS_IN_TRANS, 0);
    assert_eq!(proxy.metrics.active_transactions.load(Ordering::Relaxed), 0);

    // ROLLBACK with trailing comment must roll back proxy tx.
    c.query("BEGIN").await.unwrap();
    c.query("INSERT INTO b15 VALUES (2)").await.unwrap();
    let (fl, _, _) = c.query("ROLLBACK /* trace=3 */").await.unwrap();
    assert_eq!(fl & SERVER_STATUS_IN_TRANS, 0);
    let (_, _, rows) = c.query("SELECT id FROM b15").await.unwrap();
    assert_eq!(rows, vec![vec![Some("1".into())]]);

    // Inline + trailing comments on START TRANSACTION READ ONLY must preserve READ ONLY.
    c.query("START /* c */ TRANSACTION READ /* d */ ONLY /* trace=4 */")
        .await
        .unwrap();
    let err = c
        .query("INSERT INTO b15 VALUES (3)")
        .await
        .expect_err("READ ONLY must be preserved with inline/trailing comments");
    assert_eq!(err.0, 1792);
    c.query("ROLLBACK /* done */").await.unwrap();

    // SET, USE, SELECT @@..., and leading comment before /*!40101 ... */
    c.query("SET /* c */ autocommit = 0 /* trace=5 */")
        .await
        .unwrap();
    let (_, _, rows) = c.query("SELECT @@autocommit /* trace=6 */").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("0"));
    c.query("SET autocommit = 1 /* trace=7 */").await.unwrap();
    c.query("USE `default` /* trace=8 */").await.unwrap();
    c.query("/* lead */ /*!40101 SET NAMES utf8mb4 */ /* tail */")
        .await
        .unwrap();

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-16: Binary protocol must encode mixed `UInt64`/`Float64`, `Date`/`Timestamp` in VARCHAR
/// columns, RFC3339 TZ datetime text formatting, and reject BCE year wrap cleanly.
#[tokio::test]
async fn bug16_binary_protocol_mixed_uint64_float_date_in_varchar_and_tz_format() {
    struct MemIo(Vec<u8>);
    impl AsyncRead for MemIo {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    impl AsyncWrite for MemIo {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            self.0.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    fn split_frames(raw: &[u8]) -> Vec<Vec<u8>> {
        let (mut out, mut p) = (vec![], 0);
        while p < raw.len() {
            let n =
                (raw[p] as usize) | ((raw[p + 1] as usize) << 8) | ((raw[p + 2] as usize) << 16);
            out.push(raw[p + 4..p + 4 + n].to_vec());
            p += 4 + n;
        }
        out
    }

    // 1. Mixed UInt64 + Float64 in "ANY" column (promoted to MYSQL_TYPE_DOUBLE) in binary protocol.
    let mut io = PacketIo::new(MemIo(vec![]));
    let cols = [ColumnMeta::simple("v", "ANY")];
    let rows = vec![vec![Datum::UInt64(u64::MAX)], vec![Datum::Float64(1.5)]];
    write_binary_resultset(&mut io, CLIENT_DEPRECATE_EOF, "", &cols, &rows, 2, 0)
        .await
        .unwrap();
    io.flush().await.unwrap();
    let pkts = split_frames(&io.into_inner().0);
    // [col_count, col_def, row0, row1, eof]
    assert_eq!(
        pkts[2].len(),
        2 + 8,
        "row0 UInt64 in DOUBLE col must be 8-byte f64"
    );
    assert_eq!(
        f64::from_le_bytes(pkts[2][2..10].try_into().unwrap()),
        u64::MAX as f64
    );
    assert_eq!(pkts[3].len(), 2 + 8);
    assert_eq!(f64::from_le_bytes(pkts[3][2..10].try_into().unwrap()), 1.5);

    // 2. Date + String in "ANY" column (MYSQL_TYPE_VAR_STRING) must encode Date as UTF-8 lenenc str.
    let mut io = PacketIo::new(MemIo(vec![]));
    let rows = vec![vec![Datum::Date(20_103)], vec![Datum::String("abc".into())]];
    write_binary_resultset(&mut io, CLIENT_DEPRECATE_EOF, "", &cols, &rows, 2, 0)
        .await
        .unwrap();
    io.flush().await.unwrap();
    let pkts = split_frames(&io.into_inner().0);
    let mut q = 2;
    let s = std::str::from_utf8(read_lenenc_bytes(&pkts[2], &mut q).unwrap()).unwrap();
    assert_eq!(s, "2025-01-15");
    assert_eq!(q, pkts[2].len());

    // 3. Text DATETIME(6) with RFC3339 trailing 'Z' must strip 'Z' before zero-padding.
    let mut io = PacketIo::new(MemIo(vec![]));
    let dt_cols = [ColumnMeta::simple("ts", "DATETIME(6)")];
    let dt_rows = vec![vec![Datum::String("2025-01-15 12:34:56.5Z".into())]];
    write_text_resultset(&mut io, CLIENT_DEPRECATE_EOF, "", &dt_cols, &dt_rows, 2, 0)
        .await
        .unwrap();
    io.flush().await.unwrap();
    let pkts = split_frames(&io.into_inner().0);
    let mut q = 0;
    let formatted = std::str::from_utf8(read_lenenc_bytes(&pkts[2], &mut q).unwrap()).unwrap();
    assert_eq!(formatted, "2025-01-15 12:34:56.500000");

    // 4. Negative BCE timestamp must fail cleanly with 1292 (not wrap year to 65535).
    let mut io = PacketIo::new(MemIo(vec![]));
    let bce = vec![vec![Datum::Timestamp(-62_200_000_000_000_000)]];
    let err = write_binary_resultset(&mut io, CLIENT_DEPRECATE_EOF, "", &dt_cols, &bce, 2, 0)
        .await
        .expect_err("BCE year must error instead of wrapping u16");
    assert_eq!(err.to_mysql_err().0, 1292);
}

/// BUG-17: Writable CTEs (`WITH ... UPDATE/DELETE/INSERT`), `EXPLAIN ANALYZE`, and
/// `CREATE/DROP TEMPORARY TABLE` must be classified accurately.
#[test]
fn bug17_writable_cte_explain_analyze_and_temporary_table_classification() {
    for sql in [
        "WITH c AS (SELECT 1) UPDATE t SET v = 2",
        "WITH c AS (SELECT 1) DELETE FROM t WHERE id = 1",
        "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c",
        "EXPLAIN ANALYZE DELETE FROM t WHERE id = 1",
    ] {
        match classify_statement(sql).unwrap() {
            ProxyAction::Upstream { f } => {
                assert_eq!(f & UP_RO, 0, "mutating '{sql}' must NOT have UP_RO");
            }
            other => panic!("unexpected action for '{sql}': {other:?}"),
        }
    }
    match classify_statement("EXPLAIN SELECT * FROM t").unwrap() {
        ProxyAction::Upstream { f } => assert_ne!(f & UP_RO, 0),
        other => panic!("unexpected: {other:?}"),
    }
    for sql in [
        "CREATE TEMPORARY TABLE tmp (id INT)",
        "DROP TEMPORARY TABLE IF EXISTS tmp",
    ] {
        match classify_statement(sql).unwrap() {
            ProxyAction::Upstream { f } => {
                assert_eq!(f & UP_COMMIT, 0, "TEMPORARY DDL must not set UP_COMMIT");
                assert_ne!(f & UP_SESS, 0, "TEMPORARY DDL must pin session");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }
}

/// BUG-18: `COM_STMT_SEND_LONG_DATA` bounds `param_id` & total statement bytes; invalid
/// `new_params_bound_flag` rejected; `COM_FIELD_LIST` trims trailing NUL; prepared `SHOW VARIABLES LIKE ?` works.
#[tokio::test]
async fn bug18_long_data_oob_param_id_bad_bound_flag_field_list_nul_and_prep_show_vars() {
    let (primary, proxy) = start_env(|c| c.max_allowed_packet = 2048).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c.query("CREATE TABLE b18 (id INT PRIMARY KEY, name VARCHAR(32))")
        .await
        .unwrap();

    // 1. COM_FIELD_LIST with NUL-terminated wildcard `b18\0id\0` must return column `id`.
    c.seq = 0;
    c.write_pkt(&[&[COM_FIELD_LIST][..], b"b18\0id\0"].concat())
        .await;
    let col = c.read_pkt().await.unwrap();
    assert_ne!(col[0], 0xFE, "NUL-terminated wildcard must match `id`");
    let eof = c.read_pkt().await.unwrap();
    assert_eq!(eof[0], 0xFE);

    // 2. Prepared `SHOW VARIABLES LIKE ?` binds parameter properly.
    c.seq = 0;
    c.write_pkt(&[&[COM_STMT_PREPARE][..], b"SHOW VARIABLES LIKE ?"].concat())
        .await;
    let ok = c.read_pkt().await.unwrap();
    let sv_id = u32::from_le_bytes(ok[1..5].try_into().unwrap());
    let sv_nc = u16::from_le_bytes(ok[5..7].try_into().unwrap());
    let sv_np = u16::from_le_bytes(ok[7..9].try_into().unwrap());
    for _ in 0..sv_np {
        let _ = c.read_pkt().await.unwrap();
    }
    for _ in 0..sv_nc {
        let _ = c.read_pkt().await.unwrap();
    }
    c.seq = 0;
    let mut ex = BytesMut::new();
    ex.put_u8(COM_STMT_EXECUTE);
    ex.put_u32_le(sv_id);
    ex.put_u8(0);
    ex.put_u32_le(1);
    ex.put_u8(0);
    ex.put_u8(1);
    ex.put_u8(MYSQL_TYPE_VAR_STRING);
    ex.put_u8(0);
    put_lenenc_bytes(&mut ex, b"autocommit");
    c.write_pkt(&ex).await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 2);
    let _c1 = c.read_pkt().await.unwrap();
    let _c2 = c.read_pkt().await.unwrap();
    let row = c.read_pkt().await.unwrap();
    let mut q = 2;
    assert_eq!(read_lenenc_bytes(&row, &mut q).unwrap(), b"autocommit");
    assert_eq!(read_lenenc_bytes(&row, &mut q).unwrap(), b"ON");
    assert_eq!(c.read_pkt().await.unwrap()[0], 0xFE);

    // 3. Invalid new_params_bound_flag = 2 must be rejected.
    c.seq = 0;
    let mut bad_f = BytesMut::new();
    bad_f.put_u8(COM_STMT_EXECUTE);
    bad_f.put_u32_le(sv_id);
    bad_f.put_u8(0);
    bad_f.put_u32_le(1);
    bad_f.put_u8(0);
    bad_f.put_u8(2); // invalid flag!
    c.write_pkt(&bad_f).await;
    let rep = c.read_pkt().await.unwrap();
    assert_eq!(rep[0], 0xFF);
    assert_eq!(parse_err(&rep).0, 1047);

    // 4. Total COM_STMT_SEND_LONG_DATA across multiple params > max_allowed_packet -> fatal 1153.
    let mut c2 = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c2.seq = 0;
    c2.write_pkt(&[&[COM_STMT_PREPARE][..], b"SELECT ?, ?"].concat())
        .await;
    let ok = c2.read_pkt().await.unwrap();
    let s2 = u32::from_le_bytes(ok[1..5].try_into().unwrap());
    let s2_nc = u16::from_le_bytes(ok[5..7].try_into().unwrap());
    let s2_np = u16::from_le_bytes(ok[7..9].try_into().unwrap());
    for _ in 0..s2_np {
        let _ = c2.read_pkt().await.unwrap();
    }
    for _ in 0..s2_nc {
        let _ = c2.read_pkt().await.unwrap();
    }
    // Out-of-range param_id=999 must be ignored (no memory allocated).
    let mut ld = BytesMut::new();
    ld.put_u8(COM_STMT_SEND_LONG_DATA);
    ld.put_u32_le(s2);
    ld.put_u16_le(999);
    ld.put_slice(&[b'x'; 1500]);
    c2.seq = 0;
    c2.write_pkt(&ld).await;
    // Now send 1500B to param 0 and 1500B to param 1 (total 3000 > 2048) -> fatal 1153.
    for pid in [0u16, 1u16] {
        let mut p = BytesMut::new();
        p.put_u8(COM_STMT_SEND_LONG_DATA);
        p.put_u32_le(s2);
        p.put_u16_le(pid);
        p.put_slice(&[b'a'; 1500]);
        c2.seq = 0;
        c2.write_pkt(&p).await;
    }
    let rep = c2.read_pkt().await.unwrap();
    assert_eq!(rep[0], 0xFF);
    assert_eq!(parse_err(&rep).0, 1153);

    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-19: `split_sql_statements` must split statements after `CREATE TRIGGER ... END;`;
/// `eval_local_select` must handle `LIMIT n OFFSET m` and not return spurious `1193` on `@@var = 1`.
#[tokio::test]
async fn bug19_trigger_splitter_following_stmt_and_local_select_exprs_and_offset() {
    let stmts = split_sql_statements(
        "CREATE TRIGGER tr AFTER INSERT ON a FOR EACH ROW BEGIN INSERT INTO b VALUES (1); INSERT INTO b VALUES (2); END; SELECT 1;",
    );
    assert_eq!(
        stmts.len(),
        2,
        "must not swallow SELECT 1 after trigger END;"
    );
    assert!(stmts[0].starts_with("CREATE TRIGGER"));
    assert_eq!(stmts[1], "SELECT 1");

    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    // LIMIT 1 OFFSET 1 returns 0 rows; LIMIT 1 OFFSET 0 returns 1 row.
    let (_, _, rows) = c.query("SELECT @@version LIMIT 1 OFFSET 1").await.unwrap();
    assert!(rows.is_empty());
    let (_, _, rows) = c.query("SELECT @@version LIMIT 1 OFFSET 0").await.unwrap();
    assert_eq!(rows.len(), 1);
    // `SELECT @@autocommit = 1` must NOT fail with bogus 1193 `Unknown system variable 'autocommit ='`.
    if let Err((code, _, msg)) = c.query("SELECT @@autocommit = 1").await {
        assert_ne!(code, 1193, "must not raise spurious 1193: {msg}");
    }

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-20: `caching_sha2_password` empty auth for non-empty password rejects immediately (no 0x01 0x04);
/// `mysql_clear_password` enforces TLS even for empty-password accounts; UTF-8 database names work.
#[tokio::test]
async fn bug20_auth_empty_pw_no_challenge_cleartext_oracle_and_utf8_database() {
    let (primary, proxy) = start_env(|c| {
        c.static_users = vec![
            StaticUserEntry {
                username: "locked_user".into(),
                password: "secret".into(),
                tenant: "default".into(),
                ..Default::default()
            },
            StaticUserEntry {
                username: "empty_user".into(),
                password: String::new(),
                tenant: "default".into(),
                ..Default::default()
            },
        ];
    })
    .await;

    // 1. Empty password for non-empty static user must return immediate 1045 (NOT 0x01 0x04).
    let err = RawClient::connect(proxy.addr, "locked_user", AUTH_PLUGIN_CACHING_SHA2, &[0x00])
        .await
        .err()
        .expect("empty password for locked_user must be rejected directly");
    assert_eq!(err.0, 1045);

    // 2. Cleartext plugin without TLS must fail with TLS error even for empty-password user.
    let err = RawClient::connect(proxy.addr, "empty_user", AUTH_PLUGIN_CLEARTEXT, &[0x00])
        .await
        .err()
        .expect("cleartext without TLS must fail even for empty password");
    assert_eq!(err.0, 1045);
    assert!(err.2.contains("TLS"), "got: {}", err.2);

    // 3. UTF-8 database name (`测试库`) must work across CREATE DATABASE, USE, BEGIN, INSERT, SELECT.
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c.query("CREATE DATABASE `测试库`").await.unwrap();
    c.query("USE `测试库`").await.unwrap();
    c.query("CREATE TABLE t (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query("BEGIN").await.unwrap();
    c.query("INSERT INTO t VALUES (42)").await.unwrap();
    c.query("COMMIT").await.unwrap();
    let (_, _, rows) = c.query("SELECT id FROM t").await.unwrap();
    assert_eq!(rows, vec![vec![Some("42".into())]]);

    // Control characters in COM_INIT_DB / USE must be rejected with 1049.
    assert!(parse_use("USE `bad\r\ndb`").is_err());
    c.seq = 0;
    c.write_pkt(&[&[COM_INIT_DB][..], b"bad\r\ndb"].concat())
        .await;
    let rep = c.read_pkt().await.unwrap();
    assert_eq!(rep[0], 0xFF);
    assert_eq!(parse_err(&rep).0, 1049);

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-21: Multi-statement `exec_batch` must separate batched statements with `\n;\n` so a
/// trailing `--` or `#` single-line comment does not swallow subsequent statements.
#[tokio::test]
async fn bug21_exec_batch_single_line_comment_does_not_swallow_next_stmt() {
    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect_caps(
        proxy.addr,
        "root",
        AUTH_PLUGIN_CACHING_SHA2,
        &[],
        CLIENT_MULTI_STATEMENTS,
    )
    .await
    .unwrap();
    c.query("CREATE TABLE b21 (id INT PRIMARY KEY)")
        .await
        .unwrap();

    let n = c
        .query_multi(
            "INSERT INTO b21 VALUES (1) -- first\n; INSERT INTO b21 VALUES (2) # second\n; INSERT INTO b21 VALUES (3);",
        )
        .await
        .unwrap();
    assert_eq!(n, 3, "all 3 statements must execute and emit OK packets");
    let (_, _, rows) = c.query("SELECT id FROM b21 ORDER BY id").await.unwrap();
    assert_eq!(
        rows,
        vec![
            vec![Some("1".into())],
            vec![Some("2".into())],
            vec![Some("3".into())],
        ]
    );

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-22: Security hardening — SQLi in SET sql_mode / SHOW VARIABLES LIKE ?, UTF-8 norm_var panic,
/// trigger-splitter bypass with CLIENT_MULTI_STATEMENTS=false, and static_users normalization + static_users_only.
#[tokio::test]
async fn bug22_security_sqli_utf8_panic_trigger_bypass_and_static_user_normalization() {
    // 1. Trigger splitter must NOT be fooled by string literals containing trigger keywords,
    //    and MUST handle nested IF ... END IF; blocks inside real triggers.
    let spoof =
        split_sql_statements("SELECT 'CREATE TRIGGER x FOR EACH ROW BEGIN'; DROP TABLE victim");
    assert_eq!(
        spoof.len(),
        2,
        "string literal must not swallow second statement"
    );
    let nested_trig = split_sql_statements(
        "CREATE TRIGGER tr AFTER INSERT ON a FOR EACH ROW BEGIN IF NEW.x > 0 THEN INSERT INTO b VALUES (1); END IF; END; SELECT 1;",
    );
    assert_eq!(
        nested_trig.len(),
        2,
        "nested IF..END IF inside trigger must not prematurely end trigger"
    );
    assert_eq!(nested_trig[1], "SELECT 1");

    // 2. Real proxy tests for SQLi, UTF-8 non-panic, trigger bypass rejection, and static_users.
    let (primary, proxy) = start_env(|c| {
        c.static_users = vec![StaticUserEntry {
            username: "root".into(),
            password: "real_password".into(),
            tenant: "default".into(),
            ..Default::default()
        }];
        c.static_users_only = true;
    })
    .await;

    // Case/whitespace bypass against static user `root` MUST be rejected.
    for bad_user in ["ROOT", "Root", " root ", "root ", "unlisted_user"] {
        let err = RawClient::connect(proxy.addr, bad_user, AUTH_PLUGIN_CACHING_SHA2, &[])
            .await
            .err()
            .expect("bypass or unlisted user must fail");
        assert_eq!(err.0, 1045, "user {bad_user:?} should fail 1045");
    }

    // Connect cleanly via standalone dev proxy for query security checks.
    proxy.shutdown().await;
    let proxy2 = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    // Connect WITHOUT CLIENT_MULTI_STATEMENTS.
    let mut c = RawClient::connect(proxy2.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c.query("CREATE TABLE victim (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query("INSERT INTO victim VALUES (1)").await.unwrap();

    // Trigger-spoofing multi-statement without CLIENT_MULTI_STATEMENTS must fail with 1064.
    let err = c
        .query("SELECT 'CREATE TRIGGER x FOR EACH ROW BEGIN'; DROP TABLE victim")
        .await
        .unwrap_err();
    assert_eq!(err.0, 1064);

    // SET sql_mode SQLi payload must fail with 1231 and never touch `victim`.
    let err = c
        .query("SET sql_mode = \"STRICT_TRANS_TABLES'; DROP TABLE victim; --\"")
        .await
        .unwrap_err();
    assert_eq!(err.0, 1231);

    // SHOW VARIABLES LIKE ? prepared with quote + backslash injection payload must not fail or inject.
    let mut prep = vec![COM_STMT_PREPARE];
    prep.extend_from_slice(b"SHOW VARIABLES LIKE ?");
    c.seq = 0;
    c.write_pkt(&prep).await;
    let ok = c.read_pkt().await.unwrap();
    assert_eq!(ok[0], 0x00, "prepare failed: {ok:?}");
    let sid = u32::from_le_bytes(ok[1..5].try_into().unwrap());
    let nc = u16::from_le_bytes(ok[5..7].try_into().unwrap());
    let np = u16::from_le_bytes(ok[7..9].try_into().unwrap());
    assert_eq!(np, 1);
    for _ in 0..np {
        let _ = c.read_pkt().await.unwrap(); // param def
    }
    for _ in 0..nc {
        let _ = c.read_pkt().await.unwrap(); // col def
    }

    let mut ex = BytesMut::new();
    ex.put_u8(COM_STMT_EXECUTE);
    ex.put_u32_le(sid);
    ex.put_u8(0);
    ex.put_u32_le(1);
    ex.put_u8(0); // null bitmap
    ex.put_u8(1); // new params bound
    ex.put_u8(MYSQL_TYPE_VAR_STRING);
    ex.put_u8(0);
    put_lenenc_bytes(&mut ex, b"\\' OR 1=1; DROP TABLE victim; --");
    c.seq = 0;
    c.write_pkt(&ex).await;
    let first = c.read_pkt().await.unwrap();
    assert_ne!(first[0], 0xFF, "SHOW VARIABLES LIKE ? must not error");
    // Drain 2 column defs + EOF
    let mut p = 0;
    let ncols = read_lenenc_int(&first, &mut p).unwrap() as usize;
    for _ in 0..ncols {
        let _ = c.read_pkt().await.unwrap();
    }
    loop {
        let pkt = c.read_pkt().await.unwrap();
        if pkt[0] == 0xFE && pkt.len() < 9 {
            break;
        }
    }

    // Multi-byte UTF-8 variable names in norm_var MUST NOT panic!
    let _ = c.query("SELECT @@中中中").await;
    let _ = c.query("SET 中中中 = 1").await;

    // Verify `victim` table is completely intact and connection is healthy.
    let (_, _, rows) = c.query("SELECT id FROM victim").await.unwrap();
    assert_eq!(rows, vec![vec![Some("1".into())]]);

    c.quit().await;
    proxy2.shutdown().await;
    primary.shutdown().await;
}

/// BUG-23: Binary parameter hardening — reject oversized DECIMAL DoS, non-finite FLOAT/DOUBLE,
/// and invalid DATE/TIME fields.
#[test]
fn bug23_bigdecimal_dos_float_nan_and_temporal_validation() {
    let empty_long = std::collections::HashMap::new();
    let decode_one = |fty: u8, payload: &[u8]| {
        let mut pkt = BytesMut::new();
        pkt.put_u8(0); // null bitmap
        pkt.put_u8(1); // new params bound
        pkt.put_u8(fty);
        pkt.put_u8(0); // signed
        pkt.put_slice(payload);
        let mut pos = 0;
        let mut cached = Vec::new();
        decode_binary_params(&pkt, &mut pos, 1, &mut cached, &empty_long)
    };

    // 1. Oversized DECIMAL (>256 bytes or >65 digits) rejected with 1366 (no OOM / no Jsonb).
    let huge_dec = "9".repeat(70);
    let mut b = BytesMut::new();
    put_lenenc_bytes(&mut b, huge_dec.as_bytes());
    let err = decode_one(MYSQL_TYPE_NEWDECIMAL, &b).unwrap_err();
    assert_eq!(err.to_mysql_err().0, 1366);

    // 2. Non-finite DOUBLE (NaN / Inf) rejected with 1264.
    let nan_bytes = f64::NAN.to_le_bytes();
    let err = decode_one(0x05, &nan_bytes).unwrap_err();
    assert_eq!(err.to_mysql_err().0, 1264);

    // 3. Invalid DATE year (10000) rejected with 1292.
    let bad_date = [4u8, 0x10, 0x27, 1, 1]; // year=10000, month=1, day=1
    let err = decode_one(0x0A, &bad_date).unwrap_err();
    assert_eq!(err.to_mysql_err().0, 1292);

    // 4. Invalid TIME minutes=99 rejected with 1292.
    let bad_time = [8u8, 0, 0, 0, 0, 0, 1, 99, 0];
    let err = decode_one(0x0B, &bad_time).unwrap_err();
    assert_eq!(err.to_mysql_err().0, 1292);
}

/// BUG-24: Interceptor correctness — is_q full-span check, quote-aware parens, LIKE escape,
/// read_only/warning_count vars, LIMIT offset,count, parenthesized SELECT & REPLACE() classification.
#[tokio::test]
async fn bug24_interceptor_quotes_parens_like_unquote_and_noop_sql_mode() {
    // Classification checks:
    assert!(matches!(
        classify_statement("(SELECT 1)"),
        Ok(ProxyAction::Upstream { f }) if f & UP_RO != 0
    ));
    assert!(matches!(
        classify_statement("SELECT REPLACE('abc', 'a', 'x')"),
        Ok(ProxyAction::Upstream { f }) if f & UP_RO != 0
    ));
    assert!(matches!(
        classify_statement("DROP TABLE t"),
        Ok(ProxyAction::Upstream { f }) if f & UP_RO == 0
    ));

    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();

    // `'a' = 'b'` must NOT be stripped as a single quoted literal!
    let (_, _, rows) = c.query("SELECT 'a' = 'b'").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("0"));

    // `(1) + (2)` must NOT have mismatched outer parens stripped!
    let (_, _, rows) = c.query("SELECT (1) + (2)").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("3"));

    // Newly added local system variables.
    let (_, _, rows) = c
        .query("SELECT @@read_only, @@super_read_only, @@warning_count, @@error_count")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            Some("0".into()),
            Some("0".into()),
            Some("0".into()),
            Some("0".into())
        ]]
    );

    // MySQL `LIMIT offset, count` syntax on local SELECT.
    let (_, _, rows) = c.query("SELECT @@version LIMIT 1, 1").await.unwrap();
    assert!(rows.is_empty());
    let (_, _, rows) = c.query("SELECT @@version LIMIT 0, 1").await.unwrap();
    assert_eq!(rows.len(), 1);

    // LIKE backslash escape: `\_` matches literal underscore only.
    let (_, _, rows) = c.query(r"SHOW VARIABLES LIKE 'sql\_mode'").await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some("sql_mode"));

    // No-op `SET sql_mode = 'STRICT_TRANS_TABLES'` succeeds locally without opening /v1/sessions.
    c.query("SET sql_mode = 'STRICT_TRANS_TABLES'")
        .await
        .unwrap();

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-25: COM_FIELD_LIST reads Default (not Extra), COM_RESET_CONNECTION preserves database &
/// resets multi-stmt flag, COMMIT AND CHAIN no-op outside tx, max_multi_statements enforced.
#[tokio::test]
async fn bug25_session_reset_db_field_list_default_and_commit_and_chain() {
    let (primary, proxy) = start_env(|c| {
        c.max_multi_statements = 3;
    })
    .await;
    let mut c = RawClient::connect_caps(
        proxy.addr,
        "root",
        AUTH_PLUGIN_CACHING_SHA2,
        &[],
        CLIENT_MULTI_STATEMENTS,
    )
    .await
    .unwrap();

    // 1. max_multi_statements = 3 rejects 4 statements cleanly.
    let err = c
        .query_multi("SELECT 1; SELECT 2; SELECT 3; SELECT 4;")
        .await
        .unwrap_err();
    assert_eq!(err.0, 1064);
    assert!(err.2.contains("too many statements"), "got: {}", err.2);

    // 2. COMMIT AND CHAIN when not in tx must NOT start a new transaction.
    c.query("COMMIT AND CHAIN").await.unwrap();
    assert_eq!(
        proxy.metrics.active_transactions.load(Ordering::Relaxed),
        0,
        "COMMIT AND CHAIN outside tx must be a no-op"
    );

    // 3. COM_FIELD_LIST default value check & COM_RESET_CONNECTION database preservation.
    c.query("CREATE DATABASE reset_keep_db").await.unwrap();
    c.query("USE reset_keep_db").await.unwrap();
    c.query("CREATE TABLE fl_t (id INT PRIMARY KEY, tag VARCHAR(32) DEFAULT 'hello_def')")
        .await
        .unwrap();

    c.seq = 0;
    let mut fl_pkt = vec![COM_FIELD_LIST];
    fl_pkt.extend_from_slice(b"fl_t\0");
    c.write_pkt(&fl_pkt).await;
    let mut defaults = Vec::new();
    loop {
        let p = c.read_pkt().await.unwrap();
        if p[0] == 0xFE && p.len() < 9 {
            break;
        }
        let mut off = 0;
        for _ in 0..6 {
            let _ = read_lenenc_bytes(&p, &mut off).unwrap();
        }
        // fixed length fields: 1 + 12 = 13 bytes
        off += 13;
        let def = if off < p.len() && p[off] == 0xFB {
            None
        } else {
            Some(String::from_utf8(read_lenenc_bytes(&p, &mut off).unwrap().to_vec()).unwrap())
        };
        defaults.push(def);
    }
    assert_eq!(defaults.len(), 2);
    assert!(
        defaults[1]
            .as_deref()
            .is_some_and(|d| d.contains("hello_def")),
        "COM_FIELD_LIST must report column Default, got: {defaults:?}"
    );

    // COM_RESET_CONNECTION keeps current database (`reset_keep_db`).
    c.seq = 0;
    c.write_pkt(&[COM_RESET_CONNECTION]).await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 0x00);
    let (_, _, rows) = c.query("SELECT DATABASE()").await.unwrap();
    assert_eq!(rows, vec![vec![Some("reset_keep_db".into())]]);

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-26: `x-simpledb-outcome: unknown` always takes precedence over raw JSON error code (no rollback),
/// and `/health` + `/ready` redact embedded credentials in `upstream_url`.
#[tokio::test]
async fn bug26_outcome_unknown_precedence_and_admin_url_redaction() {
    let rb_calls = Arc::new(AtomicUsize::new(0));
    let rb = rb_calls.clone();
    let app = Router::new()
        .route("/v1/ready", get(|| async { Json(json!({"status": "ok"})) }))
        .route(
            "/v1/auth/me",
            get(|| async {
                Json(json!({"tenant_slug": "default", "role": "admin", "grants": []}))
            }),
        )
        .route(
            "/v1/tx/begin",
            post(|| async { Json(json!({"tx_id": "tx-1", "read_lsn": 1})) }),
        )
        .route(
            "/v1/tx/commit",
            post(|| async {
                (
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                    [("x-simpledb-outcome", "unknown")],
                    Json(json!({
                        "error": {
                            "code": 1105,
                            "sql_state": "HY000",
                            "message": "raft commit uncertain"
                        }
                    })),
                )
            }),
        )
        .route(
            "/v1/tx/rollback",
            post(move || {
                rb.fetch_add(1, Ordering::SeqCst);
                async { Json(json!({"rolled_back": true})) }
            }),
        );

    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(ln, app).await;
    });

    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        admin_listen: Some("127.0.0.1:0".parse().unwrap()),
        upstream_url: format!("http://admin:supersecret_pw@{mock_addr}"),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    // 1. /health and /ready must NOT leak `supersecret_pw`.
    let adm = proxy.admin_addr.unwrap();
    let http = reqwest::Client::new();
    for path in ["/health", "/ready"] {
        let txt = http
            .get(format!("http://{adm}{path}"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            !txt.contains("supersecret_pw"),
            "{path} leaked credential in upstream_url: {txt}"
        );
    }

    // 2. Commit returning x-simpledb-outcome: unknown with JSON code 1105 must STILL yield 1180/08007
    //    and MUST NOT trigger /v1/tx/rollback.
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c.query("BEGIN").await.unwrap();
    let err = c.query("COMMIT").await.unwrap_err();
    assert_eq!((err.0, err.1.as_str()), (1180, "08007"));
    assert_eq!(rb_calls.load(Ordering::SeqCst), 0);

    c.quit().await;
    proxy.shutdown().await;
    srv.abort();
}

/// BUG-27: CREATE/DROP TEMPORARY TABLE inside an active transaction must NEVER silently commit
/// the transaction, and DROP TEMPORARY TABLE must NEVER drop a persistent table.
#[tokio::test]
async fn bug27_temp_table_inside_tx_no_silent_commit_and_drop_temp_safety() {
    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();

    c.query("CREATE TABLE accounts (id INT PRIMARY KEY, bal INT)")
        .await
        .unwrap();

    // 1. BEGIN -> INSERT -> CREATE TEMPORARY TABLE -> ROLLBACK must roll back the INSERT!
    c.query("BEGIN").await.unwrap();
    c.query("INSERT INTO accounts VALUES (1, 100)")
        .await
        .unwrap();
    c.query("CREATE TEMPORARY TABLE tmp_roll (x INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query("ROLLBACK").await.unwrap();
    let (_, _, rows) = c.query("SELECT COUNT(*) FROM accounts").await.unwrap();
    assert_eq!(
        rows,
        vec![vec![Some("0".into())]],
        "CREATE TEMPORARY TABLE must NOT silently commit the enclosing transaction"
    );

    // 2. Transaction stays open across CREATE & DROP TEMPORARY TABLE and commits cleanly.
    c.query("BEGIN").await.unwrap();
    c.query("INSERT INTO accounts VALUES (2, 200)")
        .await
        .unwrap();
    c.query("CREATE TEMPORARY TABLE tmp_keep (x INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query("INSERT INTO accounts VALUES (3, 300)")
        .await
        .unwrap();
    c.query("DROP TEMPORARY TABLE tmp_keep").await.unwrap();
    c.query("COMMIT").await.unwrap();
    let (_, _, rows) = c.query("SELECT COUNT(*) FROM accounts").await.unwrap();
    assert_eq!(rows, vec![vec![Some("2".into())]]);

    // 3. DROP TEMPORARY TABLE on a persistent table name must NOT drop the persistent table!
    let err = c.query("DROP TEMPORARY TABLE accounts").await.unwrap_err();
    assert_ne!(err.0, 0);
    let (_, _, rows) = c.query("SELECT COUNT(*) FROM accounts").await.unwrap();
    assert_eq!(
        rows,
        vec![vec![Some("2".into())]],
        "DROP TEMPORARY TABLE must never drop persistent tables"
    );

    // 4. Inside READ ONLY tx, CREATE TEMPORARY TABLE still works (per MySQL 8.4).
    c.query("START TRANSACTION READ ONLY").await.unwrap();
    c.query("CREATE TEMPORARY TABLE tmp_ro (k INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query("DROP TEMPORARY TABLE tmp_ro").await.unwrap();
    c.query("COMMIT").await.unwrap();

    // CTAS must read our own pending write, even when shadowing its source.
    c.query("BEGIN").await.unwrap();
    c.query("UPDATE accounts SET bal=201 WHERE id=2")
        .await
        .unwrap();
    c.query("CREATE TEMPORARY TABLE accounts AS SELECT bal FROM accounts WHERE id=2")
        .await
        .unwrap();
    assert_eq!(
        c.query("SELECT bal FROM accounts").await.unwrap().2,
        [[Some("201".into())]]
    );
    c.query("DROP TEMPORARY TABLE accounts").await.unwrap();
    c.query("ROLLBACK").await.unwrap();
    assert_eq!(
        c.query("SELECT bal FROM accounts WHERE id=2")
            .await
            .unwrap()
            .2,
        [[Some("200".into())]]
    );

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn temp_rows_follow_savepoints_rollback_and_failed_batches() {
    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect_caps(
        proxy.addr,
        "root",
        AUTH_PLUGIN_CACHING_SHA2,
        &[],
        CLIENT_MULTI_STATEMENTS,
    )
    .await
    .unwrap();
    c.query("CREATE TEMPORARY TABLE cart (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query("INSERT INTO cart VALUES (1,10),(2,20),(3,30)")
        .await
        .unwrap();
    c.query("CREATE TABLE orders (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query("BEGIN").await.unwrap();
    c.query("UPDATE cart SET v=11 WHERE id=1").await.unwrap();
    c.query("INSERT INTO orders VALUES (1)").await.unwrap();
    c.query("SAVEPOINT s").await.unwrap();
    c.query("DELETE FROM cart WHERE id<>2").await.unwrap();
    c.query("INSERT INTO orders VALUES (2)").await.unwrap();
    c.query("REPLACE INTO cart VALUES (2,22),(4,40)")
        .await
        .unwrap();
    c.query("ROLLBACK TO s").await.unwrap();
    assert_eq!(
        c.query("SELECT id FROM orders").await.unwrap().2,
        [[Some("1".into())]]
    );
    let all = "SELECT v FROM cart ORDER BY id";
    let original = vec![
        vec![Some("10".into())],
        vec![Some("20".into())],
        vec![Some("30".into())],
    ];
    let mut changed = original.clone();
    changed[0][0] = Some("11".into());
    assert_eq!(c.query(all).await.unwrap().2, changed);
    c.query("ROLLBACK").await.unwrap();
    assert!(c.query("SELECT * FROM orders").await.unwrap().2.is_empty());
    assert_eq!(c.query(all).await.unwrap().2, original);
    c.query_multi("BEGIN; UPDATE cart SET v=11 WHERE id=1; COMMIT")
        .await
        .unwrap();
    assert_eq!(
        c.query_multi("BEGIN; DELETE FROM cart WHERE id=1; INSERT INTO cart VALUES (2,42); COMMIT")
            .await
            .unwrap_err()
            .0,
        1062
    );
    assert_eq!(c.query(all).await.unwrap().2, changed);
    c.query("BEGIN").await.unwrap();
    c.query("DELETE FROM cart").await.unwrap();
    c.query("DROP TEMPORARY TABLE cart").await.unwrap();
    c.query("CREATE TEMPORARY TABLE cart (v INT)")
        .await
        .unwrap();
    c.query("INSERT INTO cart VALUES (99)").await.unwrap();
    c.query("ROLLBACK").await.unwrap();
    assert!(c.query("SELECT * FROM cart").await.unwrap().2.is_empty());
    c.query("CREATE TEMPORARY TABLE items (id INT AUTO_INCREMENT PRIMARY KEY, sku INT UNIQUE)")
        .await
        .unwrap();
    c.query("INSERT INTO items(sku) VALUES (10),(20)").await.unwrap();
    c.query("BEGIN").await.unwrap();
    c.query("SAVEPOINT saved").await.unwrap();
    c.query("REPLACE INTO items VALUES (1,20),(NULL,30)").await.unwrap();
    c.query("ROLLBACK TO saved").await.unwrap();
    c.query("INSERT INTO items(sku) VALUES (40)").await.unwrap();
    c.query("COMMIT").await.unwrap();
    assert_eq!(
        c.query("SELECT id,sku FROM items ORDER BY id").await.unwrap().2,
        [
            [Some("1".into()), Some("10".into())],
            [Some("2".into()), Some("20".into())],
            [Some("4".into()), Some("40".into())],
        ]
    );
    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-28: Binary non-UTF-8 []byte/Buffer params (Go/mysql2), ORM sql_mode + CONCAT(@@sql_mode,...),
/// SAVEPOINT with autocommit=0 implicit tx, and atomic SET autocommit=1 + invalid sql_mode.
#[tokio::test]
async fn bug28_non_utf8_bytes_param_orm_sql_mode_concat_and_savepoint_autocommit0() {
    // 1. Unit check: non-UTF-8 payload sent with MYSQL_TYPE_VAR_STRING (0xFD) & MYSQL_TYPE_STRING (0xFE)
    //    decodes cleanly as Datum::Bytes instead of failing 1366 UTF-8.
    let raw_bin = [0xFFu8, 0xFE, 0x00, 0x80];
    let empty_long = std::collections::HashMap::new();
    for fty in [MYSQL_TYPE_VAR_STRING, 0xFEu8] {
        let mut pkt = BytesMut::new();
        pkt.put_u8(0);
        pkt.put_u8(1);
        pkt.put_u8(fty);
        pkt.put_u8(0);
        put_lenenc_bytes(&mut pkt, &raw_bin);
        let mut pos = 0;
        let mut cached = Vec::new();
        let params = decode_binary_params(&pkt, &mut pos, 1, &mut cached, &empty_long).unwrap();
        assert_eq!(
            params,
            vec![Datum::Bytes(bytes::Bytes::copy_from_slice(&raw_bin))]
        );
    }

    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();

    // 2. Django/MySQL 8.4 & Rails CONCAT(@@sql_mode, ...) initialization succeed!
    c.query("SET sql_mode = 'ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,TRADITIONAL'")
        .await
        .unwrap();
    c.query("SET @@SESSION.sql_mode = CONCAT(CONCAT(@@sql_mode, ',STRICT_ALL_TABLES'), ',NO_AUTO_VALUE_ON_ZERO')")
        .await
        .unwrap();
    let (_, _, rows) = c.query("SELECT @@sql_mode").await.unwrap();
    let mode_s = rows[0][0].as_deref().unwrap_or("");
    assert!(mode_s.contains("STRICT_ALL_TABLES"), "got: {mode_s}");
    assert!(mode_s.contains("NO_AUTO_VALUE_ON_ZERO"), "got: {mode_s}");

    // 3. `SET autocommit = 0; SAVEPOINT sp1; INSERT ...; ROLLBACK TO SAVEPOINT sp1; COMMIT;`
    c.query("CREATE TABLE sp_t (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query("SET autocommit = 0").await.unwrap();
    c.query("SAVEPOINT sp1").await.unwrap();
    c.query("INSERT INTO sp_t VALUES (1)").await.unwrap();
    c.query("ROLLBACK TO SAVEPOINT sp1").await.unwrap();
    c.query("COMMIT").await.unwrap();
    let (_, _, rows) = c.query("SELECT COUNT(*) FROM sp_t").await.unwrap();
    assert_eq!(rows, vec![vec![Some("0".into())]]);

    // 4. `SET autocommit = 1, sql_mode = 'INVALID_BAD_MODE'` must NOT commit active tx on failure.
    c.query("INSERT INTO sp_t VALUES (99)").await.unwrap();
    let err = c
        .query("SET autocommit = 1, sql_mode = 'NON_EXISTENT_MODE_XYZ'")
        .await
        .unwrap_err();
    assert_ne!(err.0, 0);
    // Rollback must still undo row 99 because the failed SET did not commit the tx!
    c.query("ROLLBACK").await.unwrap();
    let (_, _, rows) = c.query("SELECT COUNT(*) FROM sp_t").await.unwrap();
    assert_eq!(rows, vec![vec![Some("0".into())]]);

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-29: Extended COM_STMT_PREPARE syntax (UPDATE/DELETE IGNORE, MEMBER OF, MOD, !expr),
/// LAST_INSERT_ID() in upstream SQL & LAST_INSERT_ID(expr), scalar IF() in triggers,
/// multi-stmt PREPARE/EXECUTE/DEALLOCATE, and autocommit multi-write partial commit reporting.
#[tokio::test]
async fn bug29_extended_prepare_last_insert_id_upstream_trigger_if_and_multistmt_prepare() {
    // 1. Trigger splitter with scalar `IF(cond, a, b)` must NOT swallow following statement.
    let stmts = split_sql_statements(
        "CREATE TRIGGER tr AFTER INSERT ON a FOR EACH ROW BEGIN INSERT INTO b VALUES (IF(NEW.x > 0, 1, 0)); END; SELECT 1;",
    );
    assert_eq!(
        stmts.len(),
        2,
        "scalar IF() must not unbalance trigger depth: {stmts:?}"
    );
    assert_eq!(stmts[1], "SELECT 1");

    let (primary, proxy) = start_env(|_| {}).await;
    let mut c = RawClient::connect_caps(
        proxy.addr,
        "root",
        AUTH_PLUGIN_CACHING_SHA2,
        &[],
        CLIENT_MULTI_STATEMENTS,
    )
    .await
    .unwrap();

    // 2. Extended MySQL syntax prepares cleanly in COM_STMT_PREPARE (table `t` exists).
    c.query("CREATE TABLE t (id INT PRIMARY KEY, v INT, tags JSON, a INT, flag INT)")
        .await
        .unwrap();
    for sql in [
        "UPDATE IGNORE t SET v = ? WHERE id = ?",
        "DELETE IGNORE FROM t WHERE id = ?",
        "SELECT * FROM t WHERE ? MEMBER OF(tags)",
        "SELECT a MOD ? FROM t",
        "SELECT !flag FROM t",
    ] {
        let mut p = vec![COM_STMT_PREPARE];
        p.extend_from_slice(sql.as_bytes());
        c.seq = 0;
        c.write_pkt(&p).await;
        let ok = c.read_pkt().await.unwrap();
        assert_eq!(
            ok[0],
            0x00,
            "prepare failed for `{sql}`: {:?}",
            parse_err(&ok)
        );
        let nc = u16::from_le_bytes(ok[5..7].try_into().unwrap());
        let np = u16::from_le_bytes(ok[7..9].try_into().unwrap());
        for _ in 0..np {
            let _ = c.read_pkt().await.unwrap();
        }
        for _ in 0..nc {
            let _ = c.read_pkt().await.unwrap();
        }
    }

    // 3. LAST_INSERT_ID() works in upstream SQL (`INSERT INTO child VALUES (LAST_INSERT_ID())`)
    //    and `SELECT LAST_INSERT_ID(42)` updates subsequent `SELECT LAST_INSERT_ID()`.
    c.query("CREATE TABLE parent_lid (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(32))")
        .await
        .unwrap();
    c.query("CREATE TABLE child_lid (id INT AUTO_INCREMENT PRIMARY KEY, pid INT)")
        .await
        .unwrap();
    c.query("INSERT INTO parent_lid (name) VALUES ('p1')")
        .await
        .unwrap();
    assert_eq!(
        c.query("SELECT LAST_INSERT_ID()+100").await.unwrap().2,
        [[Some("101".into())]]
    );
    c.query("INSERT INTO child_lid (pid) VALUES (LAST_INSERT_ID())")
        .await
        .unwrap();
    let (_, _, rows) = c.query("SELECT pid FROM child_lid").await.unwrap();
    assert_eq!(rows, vec![vec![Some("1".into())]]);

    c.query("SELECT LAST_INSERT_ID(42)").await.unwrap();
    let (_, _, rows) = c.query("SELECT LAST_INSERT_ID()").await.unwrap();
    assert_eq!(rows, vec![vec![Some("42".into())]]);
    for (sql, expected) in [
        ("SELECT LAST_INSERT_ID(43) AS marker", "43"),
        ("SELECT LAST_INSERT_ID(44), 77", "44"),
        ("SELECT LAST_INSERT_ID(45) + 5", "45"),
        ("SELECT 123 AS LAST_INSERT_ID", "45"),
        ("SELECT LAST_INSERT_ID(0) AS marker", "0"),
    ] {
        c.query(sql).await.unwrap();
        assert_eq!(
            c.query("SELECT LAST_INSERT_ID()").await.unwrap().2,
            [[Some(expected.to_owned())]],
            "{sql}"
        );
    }

    // 4. Multi-statement SQL PREPARE / EXECUTE / DEALLOCATE succeeds.
    let n = c
        .query_multi("PREPARE s FROM 'SELECT 7'; EXECUTE s; DEALLOCATE PREPARE s;")
        .await
        .unwrap();
    assert_eq!(n, 3);

    // 5. Autocommit multi-write reports OK(MORE_RESULTS_EXISTS) for stmt 1 BEFORE ERR 1062 for stmt 2.
    c.query("CREATE TABLE uq_mw (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.seq = 0;
    let mut qb = vec![COM_QUERY];
    qb.extend_from_slice(b"INSERT INTO uq_mw VALUES (1); INSERT INTO uq_mw VALUES (1);");
    c.write_pkt(&qb).await;
    let pkt1 = c.read_pkt().await.unwrap();
    assert_eq!(pkt1[0], 0x00, "stmt 1 committed -> must emit OK first");
    let pkt2 = c.read_pkt().await.unwrap();
    assert_eq!(pkt2[0], 0xFF, "stmt 2 duplicate -> must emit ERR second");
    assert_eq!(parse_err(&pkt2).0, 1062);

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-30: Native Multi-Raft COM_PING enforces generation fencing (retires + closes stale connection),
/// and expired upstream SQL session (1054) transparently self-heals on non-session queries.
#[tokio::test]
async fn bug30_native_com_ping_generation_fencing_and_expired_session_self_heal() {
    use simpledb_common::native::{HEADER_CLUSTER, HEADER_GENERATION, Identity};
    use std::sync::atomic::AtomicU64;

    // Part A: COM_PING fails with fatal 2013 GENERATION_MISMATCH after generation bump.
    let cluster_uuid = uuid::Uuid::new_v4();
    let cur_gen = Arc::new(AtomicU64::new(1));
    let (g1, g2, g3) = (cur_gen.clone(), cur_gen.clone(), cur_gen.clone());
    let hdrs = move |g: u64| {
        [
            (HEADER_CLUSTER, cluster_uuid.to_string()),
            (HEADER_GENERATION, g.to_string()),
        ]
    };
    let native_app = Router::new()
        .route(
            "/v1/identity",
            get(move || {
                let g = g1.load(Ordering::SeqCst);
                async move {
                    (
                        axum::http::StatusCode::OK,
                        hdrs(g),
                        Json(Identity {
                            cluster_uuid,
                            generation: g,
                        }),
                    )
                }
            }),
        )
        .route(
            "/v1/ready",
            get(move || {
                let g = g2.load(Ordering::SeqCst);
                async move {
                    (
                        axum::http::StatusCode::OK,
                        hdrs(g),
                        Json(json!({"status": "ok"})),
                    )
                }
            }),
        )
        .route(
            "/v1/auth/me",
            get(move || {
                let g = g3.load(Ordering::SeqCst);
                async move {
                    (
                        axum::http::StatusCode::OK,
                        hdrs(g),
                        Json(json!({"tenant_slug":"default","role":"admin","grants":[]})),
                    )
                }
            }),
        );
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(ln, native_app).await;
    });
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{addr}"),
        require_native: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c.seq = 0;
    c.write_pkt(&[simpledb_mysql_proxy::protocol::COM_PING])
        .await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 0x00);

    // Bump cluster generation -> COM_PING must return 2013 GENERATION_MISMATCH and close socket!
    cur_gen.store(2, Ordering::SeqCst);
    c.seq = 0;
    c.write_pkt(&[simpledb_mysql_proxy::protocol::COM_PING])
        .await;
    let rep = c.read_pkt().await.unwrap();
    assert_eq!(rep[0], 0xFF);
    let err = parse_err(&rep);
    assert_eq!(err.0, 2013);
    assert!(err.2.contains("GENERATION_MISMATCH"), "got: {}", err.2);
    let mut b = [0u8; 1];
    assert_eq!(c.io.read(&mut b).await.unwrap(), 0, "socket must close");
    proxy.shutdown().await;
    srv.abort();

    // Part B: Expired upstream SQL session (1054) transparently self-heals on subsequent query.
    let expired_once = Arc::new(AtomicBool::new(true));
    let ex = expired_once.clone();
    let heal_app = Router::new()
        .route("/v1/ready", get(|| async { Json(json!({"status": "ok"})) }))
        .route(
            "/v1/auth/me",
            get(|| async { Json(json!({"tenant_slug":"default","role":"admin","grants":[]})) }),
        )
        .route(
            "/v1/sessions",
            post(|| async { Json(json!({"session_id": uuid::Uuid::new_v4().to_string()})) }),
        )
        .route(
            "/v1/sessions/{id}",
            delete(|| async { axum::http::StatusCode::NO_CONTENT }),
        )
        .route(
            "/v1/query",
            post(move |headers: axum::http::HeaderMap| {
                let ex = ex.clone();
                async move {
                    if headers.contains_key("x-db-session-id") && ex.swap(false, Ordering::SeqCst) {
                        return (
                            axum::http::StatusCode::GONE,
                            Json(json!({
                                "error": {
                                    "code": 1054,
                                    "sql_state": "42S22",
                                    "message": "invalid or expired SQL session",
                                    "kind": "session_expired"
                                }
                            })),
                        );
                    }
                    (
                        axum::http::StatusCode::OK,
                        Json(json!({
                            "columns": [{"name": "ok", "type": "BIGINT"}],
                            "rows": [[1]],
                            "lsn": 1
                        })),
                    )
                }
            }),
        );
    let ln2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = ln2.local_addr().unwrap();
    let srv2 = tokio::spawn(async move {
        let _ = axum::serve(ln2, heal_app).await;
    });
    let proxy2 = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{addr2}"),
        eager_sql_session: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut c2 = RawClient::connect(proxy2.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    let (_, _, rows) = c2.query("SELECT 1 FROM t").await.unwrap();
    assert_eq!(rows, vec![vec![Some("1".into())]]);
    c2.quit().await;
    proxy2.shutdown().await;
    srv2.abort();
}

/// SEC-12 (Part 3) + BUG-C10 (Part 2):
/// 1. `ro_user` (ReadOnly API key) MUST stay read-only even after `START TRANSACTION READ WRITE`.
/// 2. 0-byte `COM_STMT_SEND_LONG_DATA` frames across distinct `param_id`s are charged per-entry
///    overhead against `max_allowed_packet` (no unbounded `HashMap` growth).
#[tokio::test]
async fn sec12_long_data_zero_byte_accounting_and_bug_c10_ro_user_enforcement() {
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "c-sec12",
        StorageConfig {
            object_store: simpledb_common::config::ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            ..StorageConfig::default()
        },
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: true,
            admin_token: Some("adm-sec12".into()),
        },
    )
    .await
    .unwrap();
    let (_, rw_key) = primary
        .state
        .sql()
        .tenants()
        .issue_api_key("default", simpledb_common::ApiKeyRole::ReadWrite)
        .await
        .unwrap();
    let (_, ro_key) = primary
        .state
        .sql()
        .tenants()
        .issue_api_key("default", simpledb_common::ApiKeyRole::ReadOnly)
        .await
        .unwrap();
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        max_allowed_packet: 1024,
        static_users: vec![
            StaticUserEntry {
                username: "rw_user".into(),
                password: String::new(),
                tenant: "default".into(),
                api_key: Some(rw_key),
                ..Default::default()
            },
            StaticUserEntry {
                username: "ro_reader".into(),
                password: String::new(),
                tenant: "default".into(),
                api_key: Some(ro_key),
                ..Default::default()
            },
        ],
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    // Setup table with rw user
    let mut rw = RawClient::connect(proxy.addr, "rw_user", AUTH_PLUGIN_NATIVE, &[0x00])
        .await
        .unwrap();
    rw.query("CREATE TABLE ro_guard (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    rw.quit().await;

    // 1. BUG-C10: `ro_reader` attempting `START TRANSACTION READ WRITE` must still open a read-only
    //    tx (and NOT fail `/v1/tx/begin` with 403 due to `read_only: false`, while rejecting writes!).
    let mut ro = RawClient::connect(proxy.addr, "ro_reader", AUTH_PLUGIN_NATIVE, &[0x00])
        .await
        .unwrap();
    ro.query("START TRANSACTION READ WRITE").await.unwrap();
    let (_, _, rows) = ro.query("SELECT COUNT(*) FROM ro_guard").await.unwrap();
    assert_eq!(rows[0][0].as_deref(), Some("0"));
    let err = ro
        .query("INSERT INTO ro_guard VALUES (1, 10)")
        .await
        .expect_err("BUG-C10: ro_user overrode read-only mode via START TRANSACTION READ WRITE");
    assert!(
        err.0 == 1290 || err.0 == 1044,
        "expected read-only/forbidden error (1290 or 1044), got {err:?}"
    );
    let _ = ro.query("ROLLBACK").await;
    ro.quit().await;

    // 2. SEC-12: Prepare a statement with 24 parameters; sending 17 zero-byte LONG_DATA entries
    //    (17 * 64B = 1088B > max_allowed_packet=1024B) MUST reject with fatal 1153!
    let mut c = RawClient::connect(proxy.addr, "rw_user", AUTH_PLUGIN_NATIVE, &[0x00])
        .await
        .unwrap();
    let qs = vec!["?"; 24].join(", ");
    c.seq = 0;
    c.write_pkt(&[&[COM_STMT_PREPARE][..], format!("SELECT {qs}").as_bytes()].concat())
        .await;
    let ok = c.read_pkt().await.unwrap();
    assert_eq!(ok[0], 0x00, "prepare must succeed");
    let stmt_id = u32::from_le_bytes(ok[1..5].try_into().unwrap());
    // Drain 24 param defs + 24 col defs (with CLIENT_DEPRECATE_EOF = off -> 2 EOFs? check RawClient caps!)
    let n_cols = u16::from_le_bytes([ok[5], ok[6]]);
    let n_params = u16::from_le_bytes([ok[7], ok[8]]);
    for _ in 0..n_params {
        let _ = c.read_pkt().await.unwrap();
    }
    for _ in 0..n_cols {
        let _ = c.read_pkt().await.unwrap();
    }
    // Send 16 zero-byte LONG_DATA entries (16 * 64 = 1024 <= 1024) -> ok
    for pid in 0u16..16 {
        let mut p = Vec::with_capacity(7);
        p.push(COM_STMT_SEND_LONG_DATA);
        p.extend_from_slice(&stmt_id.to_le_bytes());
        p.extend_from_slice(&pid.to_le_bytes());
        c.seq = 0;
        c.write_pkt(&p).await;
    }
    // 17th distinct pid (17 * 64 = 1088 > 1024) must trigger error packet (0xFF) or EOF!
    let mut p = Vec::with_capacity(7);
    p.push(COM_STMT_SEND_LONG_DATA);
    p.extend_from_slice(&stmt_id.to_le_bytes());
    p.extend_from_slice(&16u16.to_le_bytes());
    c.seq = 0;
    c.write_pkt(&p).await;
    let resp = c.read_pkt().await;
    assert!(
        resp.is_none() || resp.as_ref().is_some_and(|b| b.first() == Some(&0xff)),
        "SEC-12: 0-byte LONG_DATA flood bypassed max_allowed_packet: {resp:?}"
    );

    proxy.shutdown().await;
    primary.shutdown().await;
}

/// BUG-PX-1: Explicit `BEGIN` / `START TRANSACTION [READ ONLY]` on Native Multi-Raft MUST NOT
/// silently exit into AUTOCOMMIT read-write mode after a statement-level error (e.g. 1062/1290),
/// while implicit `autocommit = 0` first-statement errors still clear `pending_tx` (MEDIUM-4).
#[tokio::test]
async fn bug_px1_explicit_begin_survives_statement_error_and_ro_enforcement() {
    use axum::http::{HeaderMap, HeaderName, StatusCode};
    use simpledb_common::native::{HEADER_CLUSTER, HEADER_GENERATION, Identity};
    use std::sync::Mutex;

    let cluster_uuid = uuid::Uuid::new_v4();
    let hdrs = move || {
        [
            (HEADER_CLUSTER, cluster_uuid.to_string()),
            (HEADER_GENERATION, "1".to_string()),
        ]
    };

    #[derive(Default)]
    struct MockState {
        queries: Vec<(String, Option<bool>, Option<String>)>,
        rolled_back: Vec<String>,
        tx_seq: u64,
    }
    let st = Arc::new(Mutex::new(MockState::default()));
    let (st_q, st_rb) = (st.clone(), st.clone());

    let app = Router::new()
        .route(
            "/v1/identity",
            get(move || async move {
                (
                    StatusCode::OK,
                    hdrs(),
                    Json(Identity {
                        cluster_uuid,
                        generation: 1,
                    }),
                )
            }),
        )
        .route(
            "/v1/ready",
            get(move || async move { (StatusCode::OK, hdrs(), Json(json!({"status": "ok"}))) }),
        )
        .route(
            "/v1/auth/me",
            get(move || async move {
                (
                    StatusCode::OK,
                    hdrs(),
                    Json(json!({"tenant_slug":"default","role":"admin","grants":[]})),
                )
            }),
        )
        .route(
            "/v1/tx/rollback",
            post(move |Json(body): Json<serde_json::Value>| {
                let st_rb = st_rb.clone();
                async move {
                    if let Some(id) = body.get("tx_id").and_then(|v| v.as_str()) {
                        st_rb.lock().unwrap().rolled_back.push(id.to_owned());
                    }
                    (StatusCode::OK, hdrs(), Json(json!({"ok": true})))
                }
            }),
        )
        .route(
            "/v1/query",
            post(move |h: HeaderMap, Json(body): Json<serde_json::Value>| {
                let st_q = st_q.clone();
                async move {
                    let sql = body["sql"].as_str().unwrap_or("").to_owned();
                    let begin_ro = body
                        .get("begin_tx")
                        .and_then(|b| b.get("read_only"))
                        .and_then(|v| v.as_bool());
                    let tx_id = h
                        .get("x-tx-id")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    let mut g = st_q.lock().unwrap();
                    g.queries.push((sql.clone(), begin_ro, tx_id));
                    let mut out_h = HeaderMap::new();
                    out_h.insert(
                        HeaderName::from_static(HEADER_CLUSTER),
                        cluster_uuid.to_string().parse().unwrap(),
                    );
                    out_h.insert(
                        HeaderName::from_static(HEADER_GENERATION),
                        "1".parse().unwrap(),
                    );
                    if begin_ro == Some(true) && sql.to_ascii_uppercase().starts_with("INSERT") {
                        return (
                            StatusCode::FORBIDDEN,
                            out_h,
                            Json(json!({
                                "error": {
                                    "code": 1792,
                                    "sql_state": "25006",
                                    "message": "cannot execute write in a read-only transaction"
                                }
                            })),
                        );
                    }
                    if sql.contains("DUP_KEY") {
                        return (
                            StatusCode::CONFLICT,
                            out_h,
                            Json(json!({
                                "error": {
                                    "code": 1062,
                                    "sql_state": "23000",
                                    "message": "Duplicate entry '1' for key 'PRIMARY'"
                                }
                            })),
                        );
                    }
                    if begin_ro.is_some() {
                        g.tx_seq += 1;
                        let tid = format!("tx-{}", g.tx_seq);
                        out_h.insert("x-tx-id", tid.parse().unwrap());
                    }
                    (
                        StatusCode::OK,
                        out_h,
                        Json(json!({"columns": [], "rows": [], "rows_affected": 1, "lsn": 1})),
                    )
                }
            }),
        );

    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(ln, app).await;
    });
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{addr}"),
        require_native: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();

    // Case A: Explicit BEGIN + 1062 duplicate key -> subsequent UPDATE MUST stay in transaction!
    let (fl_begin, _, _) = c.query("BEGIN").await.unwrap();
    assert_ne!(fl_begin & SERVER_STATUS_IN_TRANS, 0);
    let err = c
        .query("INSERT INTO t VALUES (1, 'DUP_KEY')")
        .await
        .expect_err("dup key must fail with 1062");
    assert_eq!(err.0, 1062);
    let (fl_upd, _, _) = c.query("UPDATE t SET v = 2 WHERE id = 1").await.unwrap();
    assert_ne!(
        fl_upd & SERVER_STATUS_IN_TRANS,
        0,
        "BUG-PX-1: UPDATE after 1062 inside explicit BEGIN ran as AUTOCOMMIT!"
    );
    c.query("ROLLBACK").await.unwrap();

    // Case B: START TRANSACTION READ ONLY + 1792 -> second INSERT MUST ALSO fail 1792!
    c.query("START TRANSACTION READ ONLY").await.unwrap();
    let err1 = c
        .query("INSERT INTO t VALUES (2, 'ro1')")
        .await
        .expect_err("first RO write must fail 1792");
    assert_eq!(err1.0, 1792);
    let err2 = c
        .query("INSERT INTO t VALUES (3, 'ro2')")
        .await
        .expect_err("BUG-PX-1: second write after 1792 bypassed READ ONLY transaction!");
    assert_eq!(err2.0, 1792);
    c.query("ROLLBACK").await.unwrap();

    // Case C: Implicit `autocommit = 0` first-statement error clears `pending_tx` (MEDIUM-4).
    c.query("SET autocommit = 0").await.unwrap();
    let err_ac = c
        .query("INSERT INTO t VALUES (4, 'DUP_KEY')")
        .await
        .expect_err("dup key must fail 1062");
    assert_eq!(err_ac.0, 1062);
    // `SELECT DATABASE()` is evaluated locally without starting a new implicit tx,
    // exposing whether `pending_tx` was cleared after the failed first statement.
    let (fl_local, _, _) = c.query("SELECT DATABASE()").await.unwrap();
    assert_eq!(
        fl_local & SERVER_STATUS_IN_TRANS,
        0,
        "MEDIUM-4: implicit autocommit=0 first-stmt error must not leak IN_TRANS"
    );

    {
        let g = st.lock().unwrap();
        assert_eq!(g.queries[1].0, "UPDATE t SET v = 2 WHERE id = 1");
        assert_eq!(g.queries[1].1, Some(false));
        assert_eq!(g.rolled_back, vec!["tx-1"]);
        assert_eq!(g.queries[2].1, Some(true));
        assert_eq!(g.queries[3].1, Some(true));
    }

    c.quit().await;
    proxy.shutdown().await;
    srv.abort();
}

/// BUG-PX-2: Self-healing an expired SQL session (`1054`) on statement #1 of a lazy Native
/// `BEGIN` MUST preserve `begin_tx` on the retry instead of auto-committing statement #1.
#[tokio::test]
async fn bug_px2_expired_session_heal_preserves_lazy_begin_tx() {
    use axum::http::{HeaderMap, HeaderName, StatusCode};
    use simpledb_common::native::{HEADER_CLUSTER, HEADER_GENERATION, Identity};
    use std::sync::Mutex;

    let cluster_uuid = uuid::Uuid::new_v4();
    let hdrs = move || {
        [
            (HEADER_CLUSTER, cluster_uuid.to_string()),
            (HEADER_GENERATION, "1".to_string()),
        ]
    };

    let expired_once = Arc::new(AtomicBool::new(true));
    let retry_saw_begin = Arc::new(AtomicBool::new(false));
    let rolled_back = Arc::new(Mutex::new(Vec::<String>::new()));
    let (ex_q, rsb_q, rb_h) = (
        expired_once.clone(),
        retry_saw_begin.clone(),
        rolled_back.clone(),
    );

    let app = Router::new()
        .route(
            "/v1/identity",
            get(move || async move {
                (
                    StatusCode::OK,
                    hdrs(),
                    Json(Identity {
                        cluster_uuid,
                        generation: 1,
                    }),
                )
            }),
        )
        .route(
            "/v1/ready",
            get(move || async move { (StatusCode::OK, hdrs(), Json(json!({"status": "ok"}))) }),
        )
        .route(
            "/v1/auth/me",
            get(move || async move {
                (
                    StatusCode::OK,
                    hdrs(),
                    Json(json!({"tenant_slug":"default","role":"admin","grants":[]})),
                )
            }),
        )
        .route(
            "/v1/sessions",
            post(move || async move {
                (
                    StatusCode::OK,
                    hdrs(),
                    Json(json!({"session_id": uuid::Uuid::new_v4().to_string()})),
                )
            }),
        )
        .route(
            "/v1/sessions/{id}",
            delete(move || async move { (StatusCode::NO_CONTENT, hdrs()) }),
        )
        .route(
            "/v1/tx/rollback",
            post(move |Json(body): Json<serde_json::Value>| {
                let rb_h = rb_h.clone();
                async move {
                    if let Some(id) = body.get("tx_id").and_then(|v| v.as_str()) {
                        rb_h.lock().unwrap().push(id.to_owned());
                    }
                    (StatusCode::OK, hdrs(), Json(json!({"ok": true})))
                }
            }),
        )
        .route(
            "/v1/query",
            post(move |h: HeaderMap, Json(body): Json<serde_json::Value>| {
                let (ex_q, rsb_q) = (ex_q.clone(), rsb_q.clone());
                async move {
                    let mut out_h = HeaderMap::new();
                    out_h.insert(
                        HeaderName::from_static(HEADER_CLUSTER),
                        cluster_uuid.to_string().parse().unwrap(),
                    );
                    out_h.insert(
                        HeaderName::from_static(HEADER_GENERATION),
                        "1".parse().unwrap(),
                    );
                    if h.contains_key("x-db-session-id") && ex_q.swap(false, Ordering::SeqCst) {
                        return (
                            StatusCode::GONE,
                            out_h,
                            Json(json!({
                                "error": {
                                    "code": 1054,
                                    "sql_state": "42S22",
                                    "message": "invalid or expired SQL session",
                                    "kind": "session_expired"
                                }
                            })),
                        );
                    }
                    if body.get("begin_tx").is_some() {
                        rsb_q.store(true, Ordering::SeqCst);
                        out_h.insert("x-tx-id", "tx-healed-1".parse().unwrap());
                    }
                    (
                        StatusCode::OK,
                        out_h,
                        Json(json!({"columns": [], "rows": [], "rows_affected": 1, "lsn": 1})),
                    )
                }
            }),
        );

    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(ln, app).await;
    });
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{addr}"),
        require_native: true,
        eager_sql_session: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();
    c.query("BEGIN").await.unwrap();
    let (fl, _, _) = c.query("INSERT INTO t VALUES (10)").await.unwrap();
    assert_ne!(
        fl & SERVER_STATUS_IN_TRANS,
        0,
        "BUG-PX-2: healed retry lost transaction context"
    );
    assert!(
        retry_saw_begin.load(Ordering::SeqCst),
        "BUG-PX-2: retry after 1054 session heal dropped begin_tx!"
    );
    c.query("ROLLBACK").await.unwrap();
    assert_eq!(*rolled_back.lock().unwrap(), vec!["tx-healed-1"]);

    c.quit().await;
    proxy.shutdown().await;
    srv.abort();
}

/// BUG-PX-3 & BUG-PX-4:
/// 1. `node draining` (503/1205 HY000) on cached partition leader transparently fails over
///    stateless writes and piggybacked lazy `BEGIN`s to a healthy node.
/// 2. When `upstream_url` (primary) drains or shuts down on a Native cluster, stateless
///    reads/writes, lazy `BEGIN` + pinned `COMMIT`, `COM_PING` (with generation fencing intact),
///    and brand-new client logins all fail over transparently to cached healthy Native peers.
/// 3. Dead/draining pinned `sid_ep` self-heals cleanly across queries, `SET sql_mode`, and
///    eager `START TRANSACTION WITH CONSISTENT SNAPSHOT`.
#[tokio::test]
async fn bug_px3_and_px4_native_draining_primary_failover_and_dead_sid_ep() {
    use axum::http::{HeaderMap, HeaderName, StatusCode};
    use simpledb_common::native::{
        HEADER_CLUSTER, HEADER_GENERATION, Identity, RouteHints, RouteStrategyHint, TableRouteHint,
    };
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicU64;

    let cluster_uuid = uuid::Uuid::new_v4();

    struct NodeCtl {
        id: u64,
        draining: AtomicBool,
        gen_num: AtomicU64,
        query_hits: AtomicUsize,
        commit_hits: AtomicUsize,
        begin_hits: AtomicUsize,
    }
    impl NodeCtl {
        fn new(id: u64) -> Arc<Self> {
            Arc::new(Self {
                id,
                draining: AtomicBool::new(false),
                gen_num: AtomicU64::new(1),
                query_hits: AtomicUsize::new(0),
                commit_hits: AtomicUsize::new(0),
                begin_hits: AtomicUsize::new(0),
            })
        }
    }

    let ln1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ln2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ln3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = ln1.local_addr().unwrap();
    let addr2 = ln2.local_addr().unwrap();
    let addr3 = ln3.local_addr().unwrap();
    let url1 = format!("http://{addr1}");
    let url2 = format!("http://{addr2}");
    let url3 = format!("http://{addr3}");
    let ctl1 = NodeCtl::new(1);
    let ctl2 = NodeCtl::new(2);
    let ctl3 = NodeCtl::new(3);

    let make_router = move |ctl: Arc<NodeCtl>, u1: String, u2: String, u3: String| {
        let mk_hdrs = move |g: u64, tx: Option<&str>| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static(HEADER_CLUSTER),
                cluster_uuid.to_string().parse().unwrap(),
            );
            h.insert(
                HeaderName::from_static(HEADER_GENERATION),
                g.to_string().parse().unwrap(),
            );
            if let Some(t) = tx {
                h.insert("x-tx-id", t.parse().unwrap());
            }
            h
        };
        let drain_resp = move |g: u64| {
            let mut h = mk_hdrs(g, None);
            h.insert("x-simpledb-outcome", "rejected".parse().unwrap());
            (
                StatusCode::SERVICE_UNAVAILABLE,
                h,
                Json(json!({
                    "error": {
                        "code": 1205,
                        "sql_state": "HY000",
                        "message": "Server busy: node draining",
                        "kind": "node_draining",
                        "retryable": true
                    }
                })),
            )
        };
        let (c_id, c_rdy, c_me, c_rt, c_q, c_bg, c_cm, c_rb, c_ss) = (
            ctl.clone(),
            ctl.clone(),
            ctl.clone(),
            ctl.clone(),
            ctl.clone(),
            ctl.clone(),
            ctl.clone(),
            ctl.clone(),
            ctl.clone(),
        );
        Router::new()
            .route(
                "/v1/identity",
                get(move || {
                    let c = c_id.clone();
                    async move {
                        let g = c.gen_num.load(Ordering::SeqCst);
                        (
                            StatusCode::OK,
                            mk_hdrs(g, None),
                            Json(Identity {
                                cluster_uuid,
                                generation: g,
                            }),
                        )
                    }
                }),
            )
            .route(
                "/v1/ready",
                get(move || {
                    let c = c_rdy.clone();
                    async move {
                        let g = c.gen_num.load(Ordering::SeqCst);
                        if c.draining.load(Ordering::SeqCst) {
                            return (
                                StatusCode::SERVICE_UNAVAILABLE,
                                mk_hdrs(g, None),
                                Json(json!({"status": "draining"})),
                            );
                        }
                        (StatusCode::OK, mk_hdrs(g, None), Json(json!({"status": "ok"})))
                    }
                }),
            )
            .route(
                "/v1/auth/me",
                get(move || {
                    let c = c_me.clone();
                    async move {
                        let g = c.gen_num.load(Ordering::SeqCst);
                        if c.draining.load(Ordering::SeqCst) {
                            return drain_resp(g);
                        }
                        (
                            StatusCode::OK,
                            mk_hdrs(g, None),
                            Json(json!({"tenant_slug":"default","role":"admin","grants":[]})),
                        )
                    }
                }),
            )
            .route(
                "/v1/topology/routes",
                get(move || {
                    let (c, u1, u2, u3) = (c_rt.clone(), u1.clone(), u2.clone(), u3.clone());
                    async move {
                        let g = c.gen_num.load(Ordering::SeqCst);
                        if c.draining.load(Ordering::SeqCst) {
                            return drain_resp(g);
                        }
                        let hints = RouteHints {
                            catalog_version: 1,
                            nodes: BTreeMap::from([(1, u1), (2, u2), (3, u3)]),
                            cell_leaders: BTreeMap::from([
                                ("c0".into(), 1),
                                ("c1".into(), 2),
                                ("c2".into(), 3),
                            ]),
                            tables: vec![TableRouteHint {
                                db: "default".into(),
                                table: "kv".into(),
                                col: "id".into(),
                                unsigned_bigint: false,
                                strategy: RouteStrategyHint::Range {
                                    bounds: vec![(1000, 0), (2000, 1)],
                                    max_partition: Some(2),
                                },
                                placements: vec![
                                    (0, "c0".into()),
                                    (1, "c1".into()),
                                    (2, "c2".into()),
                                ],
                            }],
                        };
                        (
                            StatusCode::OK,
                            mk_hdrs(g, None),
                            Json(serde_json::to_value(hints).unwrap()),
                        )
                    }
                }),
            )
            .route(
                "/v1/sessions",
                post(move || {
                    let c = c_ss.clone();
                    async move {
                        let g = c.gen_num.load(Ordering::SeqCst);
                        if c.draining.load(Ordering::SeqCst) {
                            return drain_resp(g);
                        }
                        (
                            StatusCode::OK,
                            mk_hdrs(g, None),
                            Json(json!({"session_id": uuid::Uuid::new_v4().to_string()})),
                        )
                    }
                }),
            )
            .route(
                "/v1/sessions/{id}",
                delete(move || async move { (StatusCode::NO_CONTENT, mk_hdrs(1, None)) }),
            )
            .route(
                "/v1/tx/begin",
                post(move || {
                    let c = c_bg.clone();
                    async move {
                        let g = c.gen_num.load(Ordering::SeqCst);
                        if c.draining.load(Ordering::SeqCst) {
                            return drain_resp(g);
                        }
                        let n = c.begin_hits.fetch_add(1, Ordering::SeqCst) + 1;
                        (
                            StatusCode::OK,
                            mk_hdrs(g, None),
                            Json(json!({"tx_id": format!("n{}-eager-{n}", c.id), "read_lsn": 1})),
                        )
                    }
                }),
            )
            .route(
                "/v1/tx/commit",
                post(move |Json(body): Json<serde_json::Value>| {
                    let c = c_cm.clone();
                    async move {
                        let g = c.gen_num.load(Ordering::SeqCst);
                        let tid = body["tx_id"].as_str().unwrap_or("");
                        let expected_prefix = format!("n{}-", c.id);
                        if !tid.starts_with(&expected_prefix) {
                            return (
                                StatusCode::NOT_FOUND,
                                mk_hdrs(g, None),
                                Json(json!({
                                    "error": {"code": 1305, "sql_state": "25000", "message": "wrong node for tx"}
                                })),
                            );
                        }
                        c.commit_hits.fetch_add(1, Ordering::SeqCst);
                        (StatusCode::OK, mk_hdrs(g, None), Json(json!({"commit_lsn": 2})))
                    }
                }),
            )
            .route(
                "/v1/tx/rollback",
                post(move || {
                    let c = c_rb.clone();
                    async move {
                        let g = c.gen_num.load(Ordering::SeqCst);
                        (StatusCode::OK, mk_hdrs(g, None), Json(json!({"ok": true})))
                    }
                }),
            )
            .route(
                "/v1/query",
                post(move |Json(body): Json<serde_json::Value>| {
                    let c = c_q.clone();
                    async move {
                        let g = c.gen_num.load(Ordering::SeqCst);
                        if c.draining.load(Ordering::SeqCst) {
                            return drain_resp(g);
                        }
                        let hit = c.query_hits.fetch_add(1, Ordering::SeqCst) + 1;
                        let tx = body
                            .get("begin_tx")
                            .map(|_| format!("n{}-lazy-{hit}", c.id));
                        (
                            StatusCode::OK,
                            mk_hdrs(g, tx.as_deref()),
                            Json(json!({
                                "columns": [{"name": "node", "type": "BIGINT"}],
                                "rows": [[c.id]],
                                "rows_affected": 1,
                                "lsn": 1
                            })),
                        )
                    }
                }),
            )
    };

    let r1 = make_router(ctl1.clone(), url1.clone(), url2.clone(), url3.clone());
    let r2 = make_router(ctl2.clone(), url1.clone(), url2.clone(), url3.clone());
    let r3 = make_router(ctl3.clone(), url1, url2, url3);

    let (sd1_tx, sd1_rx) = tokio::sync::oneshot::channel::<()>();
    let srv1 = tokio::spawn(async move {
        let _ = axum::serve(ln1, r1)
            .with_graceful_shutdown(async move {
                let _ = sd1_rx.await;
            })
            .await;
    });
    let srv2 = tokio::spawn(async move {
        let _ = axum::serve(ln2, r2).await;
    });
    let srv3 = tokio::spawn(async move {
        let _ = axum::serve(ln3, r3).await;
    });

    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{addr1}"),
        require_native: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();

    // 1. Warm route cache until id=1500 routes directly to node 2.
    let mut routed_to_n2 = false;
    for _ in 0..40 {
        let (_, _, rows) = c.query("SELECT node FROM kv WHERE id = 1500").await.unwrap();
        if rows == vec![vec![Some("2".into())]] {
            routed_to_n2 = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(routed_to_n2, "route cache should route id=1500 to node 2");

    // 2. Drain cached leader (node 2): stateless write AND lazy BEGIN must fail over to node 1.
    ctl2.draining.store(true, Ordering::SeqCst);
    let (_, _, rows) = c
        .query("UPDATE kv SET v = 1 WHERE id = 1500")
        .await
        .expect("BUG-PX-4: stateless write failed on draining leader");
    assert_eq!(rows, vec![vec![Some("1".into())]]);
    c.query("BEGIN").await.unwrap();
    let (_, _, rows) = c
        .query("UPDATE kv SET v = 2 WHERE id = 1500")
        .await
        .expect("BUG-PX-4: lazy BEGIN failed on draining leader");
    assert_eq!(rows, vec![vec![Some("1".into())]]);
    c.query("COMMIT").await.unwrap();
    assert!(ctl1.commit_hits.load(Ordering::SeqCst) >= 1);

    // 3. Drain PRIMARY (node 1) while node 3 is healthy: stateless writes, lazy BEGIN + pinned
    //    COMMIT, and COM_PING must all fail over cleanly to node 3!
    ctl1.draining.store(true, Ordering::SeqCst);
    let (_, _, rows) = c
        .query("UPDATE kv SET v = 3 WHERE id = 100")
        .await
        .expect("BUG-PX-4: stateless write failed while primary draining");
    assert_eq!(rows, vec![vec![Some("3".into())]]);
    c.query("BEGIN").await.unwrap();
    let (_, _, rows) = c
        .query("UPDATE kv SET v = 4 WHERE id = 100")
        .await
        .expect("BUG-PX-4: lazy BEGIN failed while primary draining");
    assert_eq!(rows, vec![vec![Some("3".into())]]);
    c.query("COMMIT")
        .await
        .expect("BUG-PX-4: COMMIT must stay pinned to node 3");
    assert!(ctl3.commit_hits.load(Ordering::SeqCst) >= 1);
    c.seq = 0;
    c.write_pkt(&[simpledb_mysql_proxy::protocol::COM_PING])
        .await;
    assert_eq!(c.read_pkt().await.unwrap()[0], 0x00, "COM_PING via node 3");

    // 4. BUG-PX-3: Pin SQL sessions (`sid_ep = Some(node3)`) on two connections, restore node 1,
    //    then drain node 3 -> both normal query + `SET sql_mode` AND eager `START TRANSACTION
    //    WITH CONSISTENT SNAPSHOT` must heal dead `sid_ep` cleanly to node 1!
    c.query("SET sql_mode = 'STRICT_TRANS_TABLES'")
        .await
        .unwrap();
    let mut c_eager = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .expect("new client login must succeed while primary draining");
    c_eager
        .query("SET sql_mode = 'STRICT_TRANS_TABLES'")
        .await
        .unwrap();

    ctl1.draining.store(false, Ordering::SeqCst);
    ctl3.draining.store(true, Ordering::SeqCst);

    let (_, _, rows) = c
        .query("SELECT node FROM kv WHERE id = 100")
        .await
        .expect("BUG-PX-3: query on dead sid_ep must self-heal to healthy node 1");
    assert_eq!(rows, vec![vec![Some("1".into())]]);
    c.query("SET sql_mode = 'NO_ENGINE_SUBSTITUTION'")
        .await
        .expect("BUG-PX-3: SET sql_mode on dead sid_ep must self-heal");

    c_eager
        .query("START TRANSACTION WITH CONSISTENT SNAPSHOT")
        .await
        .expect("BUG-PX-3: eager BEGIN on dead sid_ep must self-heal to node 1");
    let (_, _, rows) = c_eager
        .query("SELECT node FROM kv WHERE id = 100")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec![Some("1".into())]]);
    c_eager.query("COMMIT").await.unwrap();
    c_eager.quit().await;

    // 5. Completely kill primary TCP listener (node 1) while node 3 is healthy:
    //    brand-new client login on BOTH the existing proxy (using dynamically cached peers
    //    from `/v1/topology/routes`) AND a cold proxy with `replica_urls` must succeed via
    //    node 3, and generation bump on node 3 must still trigger fatal 2013 GENERATION_MISMATCH!
    ctl3.draining.store(false, Ordering::SeqCst);
    let _ = sd1_tx.send(());
    let _ = srv1.await;

    let mut c_dyn = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .expect("BUG-PX-4: login on proxy with cached topology must survive dead primary");
    let (_, _, rows) = c_dyn
        .query("SELECT node FROM kv WHERE id = 100")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec![Some("3".into())]]);
    c_dyn.quit().await;

    let proxy_cold = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{addr1}"),
        replica_urls: vec![format!("http://{addr3}")],
        require_native: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let mut c_new = RawClient::connect(proxy_cold.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .expect("BUG-PX-4: cold login must fail over when primary is dead");
    let (_, _, rows) = c_new
        .query("SELECT node FROM kv WHERE id = 100")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec![Some("3".into())]]);
    ctl3.gen_num.store(2, Ordering::SeqCst);
    c_new.seq = 0;
    c_new
        .write_pkt(&[simpledb_mysql_proxy::protocol::COM_PING])
        .await;
    let rep = c_new.read_pkt().await.unwrap();
    assert_eq!(rep[0], 0xFF);
    let err = parse_err(&rep);
    assert_eq!(err.0, 2013);
    assert!(err.2.contains("GENERATION_MISMATCH"), "got: {}", err.2);

    c.quit().await;
    proxy_cold.shutdown().await;
    proxy.shutdown().await;
    srv2.abort();
    srv3.abort();
}

/// P1-1: `/v1/prepare` returns an AST-bound `RouteTemplate`, cached on `PreparedStmt`, and
/// `COM_STMT_EXECUTE` resolves the target partition leader in O(1) directly from binary `params`
/// without SQL re-parsing (verified with a `WITH` CTE statement that `extract_route_probe` does
/// NOT parse, plus a composite `(tenant VARCHAR, uid BIGINT)` `HashMulti` table!).
#[tokio::test]
async fn p1_1_prepare_route_template_routes_com_stmt_execute_without_sql_reparse() {
    use axum::{
        Json, Router,
        http::{HeaderMap, HeaderValue, StatusCode},
        routing::{delete, get, post},
    };
    use simpledb_common::native::{
        HEADER_CLUSTER, HEADER_GENERATION, Identity, RouteHints, RouteKeySlot, RouteKeyType,
        RouteStrategyHint, RouteTemplate, RouteTemplateKind, TableRouteHint, partition_for_hint,
    };
    use simpledb_common::{Collation, Datum};
    use std::collections::BTreeMap;

    let cluster_uuid = uuid::Uuid::new_v4();
    let cluster_hdr = cluster_uuid.to_string();
    let mk_hdrs = move || {
        let mut h = HeaderMap::new();
        h.insert(HEADER_CLUSTER, HeaderValue::from_str(&cluster_hdr).unwrap());
        h.insert(HEADER_GENERATION, HeaderValue::from_static("1"));
        h
    };

    let ln1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ln2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ln3 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = ln1.local_addr().unwrap();
    let addr2 = ln2.local_addr().unwrap();
    let addr3 = ln3.local_addr().unwrap();
    let (url1, url2, url3) = (
        format!("http://{addr1}"),
        format!("http://{addr2}"),
        format!("http://{addr3}"),
    );

    let comp_hint = TableRouteHint {
        db: "default".into(),
        table: "events".into(),
        col: "tenant".into(),
        unsigned_bigint: false,
        strategy: RouteStrategyHint::HashMulti {
            columns: vec!["tenant".into(), "uid".into()],
            col_types: vec![
                RouteKeyType::String {
                    collation_id: Collation::Utf8mb4Bin.id(),
                },
                RouteKeyType::Int64,
            ],
            algo_mod_int: false,
            num_partitions: 3,
        },
        placements: vec![(0, "c0".into()), (1, "c1".into()), (2, "c2".into())],
    };
    // Find a `uid` where `("acme", uid)` routes to a non-primary node (c1 -> node 2 or c2 -> node 3).
    let target_uid: i64 = (1..100i64)
        .find(|&u| {
            let p = partition_for_hint(
                &comp_hint,
                &[Datum::String("acme".into()), Datum::Int64(u)],
            )
            .unwrap();
            p == 1 || p == 2
        })
        .unwrap();
    let expected_comp_node: i64 = i64::from(
        partition_for_hint(
            &comp_hint,
            &[Datum::String("acme".into()), Datum::Int64(target_uid)],
        )
        .unwrap(),
    ) + 1;

    let make_router = |node_id: i64, u1: String, u2: String, u3: String, ch: TableRouteHint| {
        let mk1 = mk_hdrs.clone();
        let mk2 = mk_hdrs.clone();
        let mk3 = mk_hdrs.clone();
        let mk4 = mk_hdrs.clone();
        let mk5 = mk_hdrs.clone();
        let mk6 = mk_hdrs.clone();
        let mk7 = mk_hdrs.clone();
        Router::new()
            .route(
                "/v1/identity",
                get(move || async move {
                    (
                        StatusCode::OK,
                        mk1(),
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
                    (StatusCode::OK, mk2(), Json(json!({"status": "ok"})))
                }),
            )
            .route(
                "/v1/auth/me",
                get(move || async move {
                    (
                        StatusCode::OK,
                        mk3(),
                        Json(json!({"tenant_slug":"default","role":"admin","grants":[]})),
                    )
                }),
            )
            .route(
                "/v1/topology/routes",
                get(move || {
                    let (u1, u2, u3, ch) = (u1.clone(), u2.clone(), u3.clone(), ch.clone());
                    let mk4 = mk4.clone();
                    async move {
                        let hints = RouteHints {
                            catalog_version: 1,
                            nodes: BTreeMap::from([(1, u1), (2, u2), (3, u3)]),
                            cell_leaders: BTreeMap::from([
                                ("c0".into(), 1),
                                ("c1".into(), 2),
                                ("c2".into(), 3),
                            ]),
                            tables: vec![
                                TableRouteHint {
                                    db: "default".into(),
                                    table: "kv".into(),
                                    col: "id".into(),
                                    unsigned_bigint: false,
                                    strategy: RouteStrategyHint::Range {
                                        bounds: vec![(1000, 0), (2000, 1)],
                                        max_partition: Some(2),
                                    },
                                    placements: vec![
                                        (0, "c0".into()),
                                        (1, "c1".into()),
                                        (2, "c2".into()),
                                    ],
                                },
                                ch,
                            ],
                        };
                        (
                            StatusCode::OK,
                            mk4(),
                            Json(serde_json::to_value(hints).unwrap()),
                        )
                    }
                }),
            )
            .route(
                "/v1/prepare",
                post(move |Json(body): Json<serde_json::Value>| {
                    let mk5 = mk5.clone();
                    async move {
                        let sql = body["sql"].as_str().unwrap_or("");
                        let tpl = if sql.contains("events") {
                            Some(RouteTemplate {
                                db: "default".into(),
                                table: "events".into(),
                                columns: vec!["tenant".into(), "uid".into()],
                                kind: RouteTemplateKind::Point,
                                key_slots: vec![
                                    RouteKeySlot::Literal(Datum::String("acme".into())),
                                    RouteKeySlot::Param(0),
                                ],
                            })
                        } else {
                            Some(RouteTemplate {
                                db: "default".into(),
                                table: "kv".into(),
                                columns: vec!["id".into()],
                                kind: RouteTemplateKind::Point,
                                key_slots: vec![RouteKeySlot::Param(0)],
                            })
                        };
                        (
                            StatusCode::CREATED,
                            mk5(),
                            Json(json!({
                                "stmt_id": "",
                                "database": "default",
                                "param_count": 1,
                                "statement_kind": "read_only",
                                "created_at_unix": 0,
                                "exec_count": 0,
                                "columns": [{"name": "node", "type": "BIGINT"}],
                                "route_template": tpl,
                            })),
                        )
                    }
                }),
            )
            .route(
                "/v1/sessions/{id}",
                delete(move || async move { (StatusCode::NO_CONTENT, mk6()) }),
            )
            .route(
                "/v1/query",
                post(move || async move {
                    (
                        StatusCode::OK,
                        mk7(),
                        Json(json!({
                            "columns": [{"name": "node", "type": "BIGINT"}],
                            "rows": [[node_id]],
                            "rows_affected": 0,
                            "lsn": 1
                        })),
                    )
                }),
            )
    };

    let r1 = make_router(1, url1.clone(), url2.clone(), url3.clone(), comp_hint.clone());
    let r2 = make_router(2, url1.clone(), url2.clone(), url3.clone(), comp_hint.clone());
    let r3 = make_router(3, url1, url2, url3, comp_hint);
    let srv1 = tokio::spawn(async move {
        let _ = axum::serve(ln1, r1).await;
    });
    let srv2 = tokio::spawn(async move {
        let _ = axum::serve(ln2, r2).await;
    });
    let srv3 = tokio::spawn(async move {
        let _ = axum::serve(ln3, r3).await;
    });

    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{addr1}"),
        require_native: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut c = RawClient::connect(proxy.addr, "root", AUTH_PLUGIN_CACHING_SHA2, &[])
        .await
        .unwrap();

    // Warm route cache via one query until id=1500 routes to node 2.
    let mut warmed = false;
    for _ in 0..40 {
        let (_, _, rows) = c.query("SELECT node FROM kv WHERE id = 1500").await.unwrap();
        if rows == vec![vec![Some("2".into())]] {
            warmed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(warmed, "route cache failed to warm");

    // Helper: COM_STMT_PREPARE a 1-param, 1-col query.
    async fn prep_1p_1c(c: &mut RawClient, sql: &str) -> u32 {
        c.seq = 0;
        let mut p = vec![COM_STMT_PREPARE];
        p.extend_from_slice(sql.as_bytes());
        c.write_pkt(&p).await;
        let ok = c.read_pkt().await.unwrap();
        assert_eq!(ok[0], 0x00, "prepare ok");
        let stmt_id = u32::from_le_bytes(ok[1..5].try_into().unwrap());
        let _param_def = c.read_pkt().await.unwrap();
        let _col_def = c.read_pkt().await.unwrap();
        stmt_id
    }

    // Helper: COM_STMT_EXECUTE with one i64 binary parameter and read back single BIGINT row.
    async fn exec_i64_node(c: &mut RawClient, stmt_id: u32, param: i64) -> i64 {
        c.seq = 0;
        let mut ex = BytesMut::new();
        ex.put_u8(COM_STMT_EXECUTE);
        ex.put_u32_le(stmt_id);
        ex.put_u8(0);
        ex.put_u32_le(1);
        ex.put_u8(0); // null bitmap
        ex.put_u8(1); // new_params_bound
        ex.put_u8(MYSQL_TYPE_LONGLONG);
        ex.put_u8(0);
        ex.put_i64_le(param);
        c.write_pkt(&ex).await;

        let col_cnt = c.read_pkt().await.unwrap();
        assert_eq!(col_cnt[0], 1);
        let _col_def = c.read_pkt().await.unwrap();
        let row = c.read_pkt().await.unwrap();
        assert_eq!(row[0], 0x00, "binary row header");
        // Binary row: [0x00][null_bitmap (1 byte for 1 col)][i64 LE]
        let node = i64::from_le_bytes(row[2..10].try_into().unwrap());
        let eof = c.read_pkt().await.unwrap();
        assert_eq!(eof[0], 0xFE, "rowset EOF");
        node
    }

    // 1. `WITH` CTE statement cannot be parsed by `extract_route_probe`; routing MUST happen via
    //    the cached `/v1/prepare` `RouteTemplate`!
    let stmt_kv = prep_1p_1c(
        &mut c,
        "WITH dummy AS (SELECT 1) SELECT node FROM kv WHERE id = ?",
    )
    .await;
    assert_eq!(exec_i64_node(&mut c, stmt_kv, 1500).await, 2);
    assert_eq!(exec_i64_node(&mut c, stmt_kv, 2500).await, 3);
    assert_eq!(exec_i64_node(&mut c, stmt_kv, 500).await, 1);

    // 2. Composite `(tenant VARCHAR, uid BIGINT)` `HashMulti` table via cached `RouteTemplate`!
    let stmt_ev = prep_1p_1c(
        &mut c,
        "WITH dummy AS (SELECT 1) SELECT node FROM events WHERE tenant = 'acme' AND uid = ?",
    )
    .await;
    assert_eq!(
        exec_i64_node(&mut c, stmt_ev, target_uid).await,
        expected_comp_node
    );

    c.quit().await;
    proxy.shutdown().await;
    srv1.abort();
    srv2.abort();
    srv3.abort();
}
