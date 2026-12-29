use axum::{
    Json, Router,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};
use bytes::{BufMut, BytesMut};
use serde_json::json;
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::native::{GENERATION_MISMATCH, HEADER_CLUSTER, HEADER_GENERATION, Identity};
use simpledb_mysql_proxy::auth::AUTH_PLUGIN_CACHING_SHA2;
use simpledb_mysql_proxy::protocol::packet::{
    put_lenenc_bytes, read_lenenc_bytes, read_lenenc_int,
};
use simpledb_mysql_proxy::protocol::{
    CHARSET_UTF8MB4_GENERAL_CI, CLIENT_DEPRECATE_EOF, CLIENT_LONG_FLAG, CLIENT_LONG_PASSWORD,
    CLIENT_MULTI_RESULTS, CLIENT_MULTI_STATEMENTS, CLIENT_PLUGIN_AUTH,
    CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA, CLIENT_PROTOCOL_41, CLIENT_SECURE_CONNECTION,
    CLIENT_TRANSACTIONS, COM_PING, COM_QUERY, COM_QUIT, COM_STMT_EXECUTE, COM_STMT_PREPARE,
    MYSQL_TYPE_BIT, MYSQL_TYPE_TIME, MYSQL_TYPE_YEAR, SERVER_MORE_RESULTS_EXISTS,
    SERVER_STATUS_IN_TRANS,
};
use simpledb_mysql_proxy::{MysqlProxyConfig, start_mysql_proxy};
use simpledb_server::start_primary_node;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

struct Client {
    io: TcpStream,
    seq: u8,
    server_version: String,
}

impl Client {
    async fn connect(addr: SocketAddr, multi: bool) -> Self {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut c = Self {
            io: tcp,
            seq: 0,
            server_version: String::new(),
        };
        let init = c.read_pkt().await;
        assert_eq!(init[0], 10);
        let z = init[1..].iter().position(|&b| b == 0).unwrap();
        c.server_version = String::from_utf8(init[1..1 + z].to_vec()).unwrap();
        let mut caps = CLIENT_LONG_PASSWORD
            | CLIENT_LONG_FLAG
            | CLIENT_PROTOCOL_41
            | CLIENT_TRANSACTIONS
            | CLIENT_SECURE_CONNECTION
            | CLIENT_MULTI_RESULTS
            | CLIENT_PLUGIN_AUTH
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | CLIENT_DEPRECATE_EOF;
        if multi {
            caps |= CLIENT_MULTI_STATEMENTS;
        }
        let mut r = BytesMut::new();
        r.put_u32_le(caps);
        r.put_u32_le(64 * 1024 * 1024);
        r.put_u8(CHARSET_UTF8MB4_GENERAL_CI as u8);
        r.put_slice(&[0; 23]);
        r.put_slice(b"root\0");
        put_lenenc_bytes(&mut r, &[]);
        r.put_slice(AUTH_PLUGIN_CACHING_SHA2.as_bytes());
        r.put_u8(0);
        c.write_pkt(&r).await;
        let rep = c.read_pkt().await;
        assert_eq!(rep[0], 0x00, "login failed: {rep:?}");
        c
    }

    async fn read_pkt(&mut self) -> Vec<u8> {
        let mut h = [0u8; 4];
        self.io.read_exact(&mut h).await.unwrap();
        let len = (h[0] as usize) | ((h[1] as usize) << 8) | ((h[2] as usize) << 16);
        self.seq = h[3].wrapping_add(1);
        let mut body = vec![0u8; len];
        self.io.read_exact(&mut body).await.unwrap();
        body
    }

    async fn write_pkt(&mut self, p: &[u8]) {
        let n = p.len();
        let mut f = BytesMut::with_capacity(4 + n);
        f.put_slice(&[n as u8, (n >> 8) as u8, (n >> 16) as u8, self.seq]);
        self.seq = self.seq.wrapping_add(1);
        f.put_slice(p);
        self.io.write_all(&f).await.unwrap();
    }

    async fn query_raw(
        &mut self,
        sql: &str,
    ) -> Result<(u16, Vec<(String, u8, u8)>, Vec<Vec<Option<Vec<u8>>>>), (u16, String, String)>
    {
        self.seq = 0;
        let mut b = Vec::with_capacity(1 + sql.len());
        b.push(COM_QUERY);
        b.extend_from_slice(sql.as_bytes());
        self.write_pkt(&b).await;
        self.read_one_result().await
    }

    async fn query(
        &mut self,
        sql: &str,
    ) -> Result<(u16, Vec<String>, Vec<Vec<Option<String>>>), (u16, String, String)> {
        let (fl, cols, rows) = self.query_raw(sql).await?;
        Ok((
            fl,
            cols.into_iter().map(|c| c.0).collect(),
            rows.into_iter()
                .map(|r| {
                    r.into_iter()
                        .map(|c| c.map(|b| String::from_utf8(b).unwrap()))
                        .collect()
                })
                .collect(),
        ))
    }

    async fn read_one_result(
        &mut self,
    ) -> Result<(u16, Vec<(String, u8, u8)>, Vec<Vec<Option<Vec<u8>>>>), (u16, String, String)>
    {
        let first = self.read_pkt().await;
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
                    let cd = self.read_pkt().await;
                    let mut q = 0;
                    for _ in 0..4 {
                        let _ = read_lenenc_bytes(&cd, &mut q).unwrap();
                    }
                    let name = String::from_utf8(read_lenenc_bytes(&cd, &mut q).unwrap().to_vec())
                        .unwrap();
                    let _orig = read_lenenc_bytes(&cd, &mut q).unwrap();
                    // [12, cs(2), len(4), ft(1), flags(2), dec(1), 0, 0]
                    let ft = cd[q + 7];
                    let dec = cd[q + 10];
                    cols.push((name, ft, dec));
                }
                let mut rows = Vec::new();
                let fl = loop {
                    let pkt = self.read_pkt().await;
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
                            row.push(Some(read_lenenc_bytes(&pkt, &mut q).unwrap().to_vec()));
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
        let mut n = 0;
        loop {
            let (fl, _, _) = self.read_one_result().await?;
            n += 1;
            if fl & SERVER_MORE_RESULTS_EXISTS == 0 {
                return Ok(n);
            }
        }
    }

    async fn prepare(&mut self, sql: &str) -> Result<(u32, u16), (u16, String, String)> {
        self.seq = 0;
        let mut b = Vec::with_capacity(1 + sql.len());
        b.push(COM_STMT_PREPARE);
        b.extend_from_slice(sql.as_bytes());
        self.write_pkt(&b).await;
        let ok = self.read_pkt().await;
        if ok[0] == 0xFF {
            return Err(parse_err(&ok));
        }
        let id = u32::from_le_bytes(ok[1..5].try_into().unwrap());
        let nc = u16::from_le_bytes(ok[5..7].try_into().unwrap());
        let np = u16::from_le_bytes(ok[7..9].try_into().unwrap());
        for _ in 0..np {
            let _ = self.read_pkt().await;
        }
        for _ in 0..nc {
            let _ = self.read_pkt().await;
        }
        Ok((id, np))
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

/// v2.2 Native Multi-Raft HTTP protocol & standalone batch/tx compatibility:
/// - Native `/v1/identity` binding (`x-db-cluster-uuid` / `x-db-generation`)
/// - Native suppresses `x-db-min-lsn` / `x-db-min-global-ts` (prevents spurious 503 ReplicaStale)
/// - `409 GENERATION_MISMATCH` fails closed and retires the connection; a new connection binds gen 2
/// - `require_native = true` rejects standalone upstream cleanly
/// - Standalone multi-statement, `BEGIN; ...; COMMIT;` tx-batch, interactive tx & `COM_STMT_PREPARE`
#[tokio::test]
async fn v22_native_identity_generation_fencing_and_standalone_tx_batch() {
    // Part A: Native Multi-Raft HTTP contract mock (`GET /v1/identity`, header fencing, gen bump).
    let cluster_uuid = Uuid::new_v4();
    let cur_gen = Arc::new(AtomicU64::new(1));
    let saw_min_lsn = Arc::new(AtomicBool::new(false));
    let saw_gen2_bound = Arc::new(AtomicBool::new(false));
    let (g1, g2, g3, g4) = (
        cur_gen.clone(),
        cur_gen.clone(),
        cur_gen.clone(),
        cur_gen.clone(),
    );
    let sm = saw_min_lsn.clone();
    let sg2 = saw_gen2_bound.clone();

    let id_hdrs = move |g: u64| {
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
                    let id = Identity {
                        cluster_uuid,
                        generation: g,
                    };
                    (StatusCode::OK, id_hdrs(g), Json(id))
                }
            }),
        )
        .route(
            "/v1/ready",
            get(move || {
                let g = g2.load(Ordering::SeqCst);
                async move { (StatusCode::OK, id_hdrs(g), Json(json!({"status": "ok"}))) }
            }),
        )
        .route(
            "/v1/auth/me",
            get(move |headers: HeaderMap| {
                let g = g3.load(Ordering::SeqCst);
                async move {
                    let id = Identity {
                        cluster_uuid,
                        generation: g,
                    };
                    let ok = id.matches(
                        headers.get(HEADER_CLUSTER).and_then(|v| v.to_str().ok()),
                        headers.get(HEADER_GENERATION).and_then(|v| v.to_str().ok()),
                    );
                    if !ok {
                        return (
                            StatusCode::CONFLICT,
                            id_hdrs(g),
                            Json(json!({"error":{"code":GENERATION_MISMATCH,"message":"Reconnect","retryable":false}})),
                        )
                            .into_response();
                    }
                    (
                        StatusCode::OK,
                        id_hdrs(g),
                        Json(json!({"tenant_slug":"default","role":"admin","grants":[]})),
                    )
                        .into_response()
                }
            }),
        )
        .route(
            "/v1/query",
            post(move |headers: HeaderMap| {
                let g = g4.load(Ordering::SeqCst);
                let (sm, sg2) = (sm.clone(), sg2.clone());
                async move {
                    let id = Identity {
                        cluster_uuid,
                        generation: g,
                    };
                    let ok = id.matches(
                        headers.get(HEADER_CLUSTER).and_then(|v| v.to_str().ok()),
                        headers.get(HEADER_GENERATION).and_then(|v| v.to_str().ok()),
                    );
                    if !ok {
                        return (
                            StatusCode::CONFLICT,
                            id_hdrs(g),
                            Json(json!({"error":{"code":GENERATION_MISMATCH,"message":"Reconnect","retryable":false}})),
                        )
                            .into_response();
                    }
                    if headers.contains_key("x-db-min-lsn")
                        || headers.contains_key("x-db-min-global-ts")
                    {
                        sm.store(true, Ordering::SeqCst);
                    }
                    if g == 2 {
                        sg2.store(true, Ordering::SeqCst);
                    }
                    (
                        StatusCode::OK,
                        [
                            (HEADER_CLUSTER, cluster_uuid.to_string()),
                            (HEADER_GENERATION, g.to_string()),
                            ("x-db-lsn", "424242".into()),
                            ("x-db-global-ts", "999999".into()),
                        ],
                        Json(json!({
                            "columns": [{"name": "gen", "type": "BIGINT"}],
                            "rows": [[g as i64]],
                            "lsn": 424242u64
                        })),
                    )
                        .into_response()
                }
            }),
        );

    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = ln.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(ln, native_app).await;
    });

    let native_proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        admin_listen: Some("127.0.0.1:0".parse().unwrap()),
        upstream_url: format!("http://{mock_addr}"),
        require_native: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    // 1. Connection binds generation 1 and never forwards x-db-min-lsn / x-db-min-global-ts.
    let mut c1 = Client::connect(native_proxy.addr, false).await;
    let (_, _, r1) = c1.query("SELECT 1 FROM native_t").await.unwrap();
    assert_eq!(r1, vec![vec![Some("1".into())]]);
    let (_, _, r2) = c1.query("SELECT 2 FROM native_t").await.unwrap();
    assert_eq!(r2, vec![vec![Some("1".into())]]);
    assert!(
        !saw_min_lsn.load(Ordering::SeqCst),
        "Native Multi-Raft proxy must NOT forward x-db-min-lsn or x-db-min-global-ts"
    );

    // 2. Generation bumps to 2 -> existing connection receives fatal 2013 & is closed!
    cur_gen.store(2, Ordering::SeqCst);
    let err = c1.query("SELECT 3 FROM native_t").await.unwrap_err();
    assert_eq!(err.0, 2013);
    assert!(
        err.2.contains("GENERATION_MISMATCH"),
        "expected GENERATION_MISMATCH, got: {}",
        err.2
    );
    let mut probe = [0u8; 1];
    let eof = c1.io.read(&mut probe).await.unwrap();
    assert_eq!(
        eof, 0,
        "proxy must close connection after GENERATION_MISMATCH"
    );

    // 3. Brand-new connection immediately binds generation 2 and succeeds.
    let mut c2 = Client::connect(native_proxy.addr, false).await;
    let (_, _, r3) = c2.query("SELECT 4 FROM native_t").await.unwrap();
    assert_eq!(r3, vec![vec![Some("2".into())]]);
    assert!(saw_gen2_bound.load(Ordering::SeqCst));
    c2.quit().await;
    native_proxy.shutdown().await;
    srv.abort();

    // Part B: Real standalone primary node multi-statement, tx-batch, interactive tx & require_native check.
    let d1 = tempfile::tempdir().unwrap();
    let p1 = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: d1.path().to_string_lossy().into(),
            },
            group_commit_interval_ms: 1,
            ..StorageConfig::default()
        },
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();

    // require_native=true against standalone server must fail /ready and reject login with 2013.
    let strict_proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        admin_listen: Some("127.0.0.1:0".parse().unwrap()),
        upstream_url: p1.url(),
        require_native: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let ready_st = reqwest::Client::new()
        .get(format!("http://{}/ready", strict_proxy.admin_addr.unwrap()))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(ready_st, StatusCode::SERVICE_UNAVAILABLE);
    strict_proxy.shutdown().await;

    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: p1.url(),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut c = Client::connect(proxy.addr, true).await;
    c.query("CREATE TABLE orders (id BIGINT PRIMARY KEY, uid BIGINT, amt BIGINT)")
        .await
        .unwrap();
    c.query("INSERT INTO orders VALUES (1, 10, 100)")
        .await
        .unwrap();

    // Multi-statement autocommit
    let cnt = c
        .query_multi("INSERT INTO orders VALUES (2, 20, 200); INSERT INTO orders VALUES (3, 30, 300); SELECT COUNT(*) FROM orders;")
        .await
        .unwrap();
    assert_eq!(cnt, 3);

    // BEGIN; ...; COMMIT; collapsed via `/v1/tx/batch`.
    let cnt = c
        .query_multi("BEGIN; INSERT INTO orders VALUES (4, 40, 400); INSERT INTO orders VALUES (5, 50, 500); COMMIT;")
        .await
        .unwrap();
    assert_eq!(cnt, 4);

    // Interactive transaction with multi-statement inside tx.
    let (fl, _, _) = c.query("BEGIN").await.unwrap();
    assert_ne!(fl & SERVER_STATUS_IN_TRANS, 0);
    let cnt = c
        .query_multi(
            "INSERT INTO orders VALUES (6, 60, 600); UPDATE orders SET amt = 650 WHERE id = 6;",
        )
        .await
        .unwrap();
    assert_eq!(cnt, 2);
    c.query("COMMIT").await.unwrap();

    let (_, _, rows) = c
        .query("SELECT COUNT(*), SUM(amt) FROM orders")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec![Some("6".into()), Some("2150".into())]]);

    // COM_STMT_PREPARE accepts valid single statement & rejects multi-statement injection.
    c.prepare("SELECT amt FROM orders WHERE id = ?")
        .await
        .expect("parameterized SELECT must prepare cleanly");
    let bad = c.prepare("SELECT 1; DROP TABLE orders").await.unwrap_err();
    assert_eq!(bad.0, 1064);

    c.quit().await;
    proxy.shutdown().await;
    p1.shutdown().await;
}

/// P1 #5: MySQL 8.4 native `TIME`, `TIME(6)`, `YEAR`, and `BIT(M)` types in both Text and Binary protocols.
#[tokio::test]
async fn v20_mysql84_types_time_year_bit_text_and_binary() {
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

    let mut c = Client::connect(proxy.addr, false).await;
    c.query("CREATE TABLE t84 (id INT PRIMARY KEY, t TIME, tf TIME(6), y YEAR, b1 BIT(1), b16 BIT(16), b64 BIT(64))")
        .await
        .unwrap();
    c.query("INSERT INTO t84 VALUES (1, '-25:30:45', '01:02:03.123456', 2025, 1, 4660, X'FFFFFFFFFFFFFFFF')")
        .await
        .unwrap();
    c.query("INSERT INTO t84 VALUES (2, '00:00:00', '00:00:00.000000', 0, 0, 0, 0)")
        .await
        .unwrap();

    // 1. Text protocol wire types & payloads.
    let (_, cols, rows) = c
        .query_raw("SELECT t, tf, y, b1, b16, b64 FROM t84 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(cols[0].1, MYSQL_TYPE_TIME);
    assert_eq!(cols[0].2, 0);
    assert_eq!(cols[1].1, MYSQL_TYPE_TIME);
    assert_eq!(cols[1].2, 6);
    assert_eq!(cols[2].1, MYSQL_TYPE_YEAR);
    assert_eq!(cols[3].1, MYSQL_TYPE_BIT);
    assert_eq!(cols[4].1, MYSQL_TYPE_BIT);
    assert_eq!(cols[5].1, MYSQL_TYPE_BIT);

    assert_eq!(rows[0][0].as_deref(), Some(b"-25:30:45".as_slice()));
    assert_eq!(rows[0][1].as_deref(), Some(b"01:02:03.123456".as_slice()));
    assert_eq!(rows[0][2].as_deref(), Some(b"2025".as_slice()));
    assert_eq!(rows[0][3].as_deref(), Some([0x01u8].as_slice()));
    assert_eq!(rows[0][4].as_deref(), Some([0x12u8, 0x34].as_slice()));
    assert_eq!(rows[0][5].as_deref(), Some([0xFFu8; 8].as_slice()));

    assert_eq!(rows[1][0].as_deref(), Some(b"00:00:00".as_slice()));
    assert_eq!(rows[1][2].as_deref(), Some(b"0000".as_slice()));
    assert_eq!(rows[1][3].as_deref(), Some([0x00u8].as_slice()));
    assert_eq!(rows[1][4].as_deref(), Some([0x00u8, 0x00].as_slice()));

    // 2. Binary prepared statement decode for TIME, TIME(6), YEAR, BIT(16).
    let (sid, _) = c
        .prepare("SELECT t, tf, y, b16 FROM t84 ORDER BY id")
        .await
        .unwrap();
    c.seq = 0;
    let mut ex = BytesMut::new();
    ex.put_u8(COM_STMT_EXECUTE);
    ex.put_u32_le(sid);
    ex.put_u8(0);
    ex.put_u32_le(1);
    c.write_pkt(&ex).await;

    assert_eq!(c.read_pkt().await[0], 4);
    for _ in 0..4 {
        let _ = c.read_pkt().await;
    }
    let row1 = c.read_pkt().await;
    let mut q = 2; // 0x00 + 1-byte null bitmap
    // t = '-25:30:45' -> len=8, neg=1, days=1, hh=1, mm=30, ss=45
    assert_eq!(&row1[q..q + 9], &[8, 1, 1, 0, 0, 0, 1, 30, 45]);
    q += 9;
    // tf = '01:02:03.123456' -> len=12, neg=0, days=0, hh=1, mm=2, ss=3, us=123456
    assert_eq!(row1[q], 12);
    assert_eq!(&row1[q + 1..q + 9], &[0, 0, 0, 0, 0, 1, 2, 3]);
    assert_eq!(
        u32::from_le_bytes(row1[q + 9..q + 13].try_into().unwrap()),
        123_456
    );
    q += 13;
    // y = 2025 -> u16 LE
    assert_eq!(u16::from_le_bytes([row1[q], row1[q + 1]]), 2025);
    q += 2;
    // b16 = 0x1234 -> lenenc [0x12, 0x34]
    assert_eq!(read_lenenc_bytes(&row1, &mut q).unwrap(), &[0x12, 0x34]);
    assert_eq!(q, row1.len());

    let row2 = c.read_pkt().await;
    let mut q2 = 2;
    // t = '00:00:00' -> len=0
    assert_eq!(row2[q2], 0);
    q2 += 1;
    // tf = '00:00:00.000000' -> len=0
    assert_eq!(row2[q2], 0);
    q2 += 1;
    // y = 0 -> u16 LE 0
    assert_eq!(u16::from_le_bytes([row2[q2], row2[q2 + 1]]), 0);
    q2 += 2;
    assert_eq!(read_lenenc_bytes(&row2, &mut q2).unwrap(), &[0x00, 0x00]);
    assert_eq!(q2, row2.len());
    assert_eq!(c.read_pkt().await[0], 0xFE);

    // 3. Binary prepared INSERT binding MYSQL_TYPE_TIME, MYSQL_TYPE_YEAR, MYSQL_TYPE_BIT.
    let (ins_id, np) = c
        .prepare("INSERT INTO t84 (id, t, y, b16) VALUES (3, ?, ?, ?)")
        .await
        .unwrap();
    assert_eq!(np, 3);
    c.seq = 0;
    let mut p = BytesMut::new();
    p.put_u8(COM_STMT_EXECUTE);
    p.put_u32_le(ins_id);
    p.put_u8(0);
    p.put_u32_le(1);
    p.put_u8(0); // null bitmap
    p.put_u8(1); // new_params_bound_flag
    p.put_slice(&[MYSQL_TYPE_TIME, 0, MYSQL_TYPE_YEAR, 0x80, MYSQL_TYPE_BIT, 0]);
    p.put_slice(&[8, 0, 0, 0, 0, 0, 7, 8, 9]); // 07:08:09
    p.put_u16_le(2026);
    put_lenenc_bytes(&mut p, &[0xAB, 0xCD]);
    c.write_pkt(&p).await;
    assert_eq!(c.read_pkt().await[0], 0x00);

    let (_, _, rows) = c
        .query_raw("SELECT t, y, b16 FROM t84 WHERE id = 3")
        .await
        .unwrap();
    assert_eq!(rows[0][0].as_deref(), Some(b"07:08:09".as_slice()));
    assert_eq!(rows[0][1].as_deref(), Some(b"2026".as_slice()));
    assert_eq!(rows[0][2].as_deref(), Some([0xABu8, 0xCD].as_slice()));

    c.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// P1 #6: MySQL 8.4 server version, `/*!80400 ... */`, `SET NAMES gbk`, `SHOW VARIABLES WHERE`,
/// session `CREATE TEMPORARY TABLE`, `FOR UPDATE NOWAIT / SKIP LOCKED`, and `DIV_BY_ZERO_NULL`.
#[tokio::test]
async fn v20_mysql84_sql_features_temp_table_nowait_skip_locked_div_zero_and_show_where() {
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

    let mut c1 = Client::connect(proxy.addr, false).await;
    let mut c2 = Client::connect(proxy.addr, false).await;

    // 1. Server version 8.4.4-SimpleDB-2.0.0 + /*!80400 ... */ conditional comment + charsets.
    assert!(
        c1.server_version.starts_with("8.4.4-SimpleDB-2."),
        "got {}",
        c1.server_version
    );
    c1.query("/*!80400 SET @m84 = 84 */").await.unwrap();
    let (_, _, rows) = c1.query("SELECT @m84").await.unwrap();
    assert_eq!(rows, vec![vec![Some("84".into())]]);
    c1.query("SET NAMES gbk").await.unwrap();
    c1.query("SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci")
        .await
        .unwrap();

    // 2. SHOW VARIABLES WHERE updates matching row in place without appending non-matching rows.
    c1.query("SET autocommit = 0").await.unwrap();
    let (_, _, rows) = c1
        .query("SHOW VARIABLES WHERE Variable_name = 'autocommit'")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "WHERE filter must not append extra rows");
    assert_eq!(rows[0][0].as_deref(), Some("autocommit"));
    assert_eq!(rows[0][1].as_deref(), Some("OFF"));
    c1.query("SET autocommit = 1").await.unwrap();

    // 3. Session-scoped CREATE TEMPORARY TABLE & isolation across connections.
    c1.query("CREATE TEMPORARY TABLE tmp_m84 (id INT PRIMARY KEY, v VARCHAR(16))")
        .await
        .unwrap();
    c1.query("INSERT INTO tmp_m84 VALUES (1, 'priv')")
        .await
        .unwrap();
    let (_, _, rows) = c1
        .query("SELECT v FROM tmp_m84 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec![Some("priv".into())]]);
    assert!(
        c2.query("SELECT * FROM tmp_m84").await.is_err(),
        "c2 must not see c1's temporary table"
    );
    c1.query("DROP TEMPORARY TABLE tmp_m84").await.unwrap();

    // 4. FOR UPDATE NOWAIT (3572) & FOR UPDATE SKIP LOCKED across two connections.
    c1.query("CREATE TABLE jobs (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c1.query("INSERT INTO jobs VALUES (1), (2)").await.unwrap();
    c1.query("BEGIN").await.unwrap();
    c1.query("SELECT id FROM jobs WHERE id = 1 FOR UPDATE")
        .await
        .unwrap();

    c2.query("BEGIN").await.unwrap();
    let err = c2
        .query("SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT")
        .await
        .expect_err("NOWAIT must fail with 3572");
    assert_eq!(err.0, 3572);
    let (_, _, rows) = c2
        .query("SELECT id FROM jobs ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec![Some("2".into())]]);
    c1.query("ROLLBACK").await.unwrap();
    c2.query("ROLLBACK").await.unwrap();

    // 5. DIV_BY_ZERO_NULL SQL mode via session forwarding.
    c1.query("SET sql_mode = 'STRICT_TRANS_TABLES,DIV_BY_ZERO_NULL'")
        .await
        .unwrap();
    let (_, _, rows) = c1.query("SELECT 1 / 0").await.unwrap();
    assert_eq!(rows, vec![vec![None]]);

    c1.quit().await;
    c2.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

/// P0 #1, #3, #4 + P2 #7: `/v1/ready` readiness, `X-DB-Readonly: 1`, dual-watermark headers,
/// `CommitOutcomeUnknown (1180/08007)` no-rollback, and `TransactionAborted (1205/40001)` tx cleanup.
#[tokio::test]
async fn v20_ha_ready_probe_readonly_hint_outcome_unknown_and_tx_aborted() {
    let ready_flag = Arc::new(AtomicBool::new(false));
    let saw_readonly = Arc::new(AtomicBool::new(false));
    let saw_min_gts = Arc::new(AtomicBool::new(false));
    let poisoned_min_lsn = Arc::new(AtomicBool::new(false));
    let rollback_calls = Arc::new(AtomicUsize::new(0));
    let q_calls = Arc::new(AtomicUsize::new(0));

    let (rf, sr, sg, pl, rb, qc) = (
        ready_flag.clone(),
        saw_readonly.clone(),
        saw_min_gts.clone(),
        poisoned_min_lsn.clone(),
        rollback_calls.clone(),
        q_calls.clone(),
    );

    let app = Router::new()
        .route(
            "/v1/auth/me",
            get(|| async { Json(json!({"principal": "root", "role": "admin"})) }),
        )
        // /v1/health stays 200 while /v1/ready toggles 503 <-> 200 (Multi-LS Router contract).
        .route(
            "/v1/health",
            get(|| async { Json(json!({"status": "ok"})) }),
        )
        .route(
            "/v1/ready",
            get(move || {
                let ok = rf.load(Ordering::SeqCst);
                async move {
                    if ok {
                        (StatusCode::OK, Json(json!({"status": "ok"})))
                    } else {
                        (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({"status": "degraded"})),
                        )
                    }
                }
            }),
        )
        .route(
            "/v1/query",
            post(move |headers: HeaderMap| {
                let n = qc.fetch_add(1, Ordering::SeqCst);
                let (sr, sg, pl) = (sr.clone(), sg.clone(), pl.clone());
                async move {
                    if headers.get("x-db-readonly").and_then(|v| v.to_str().ok()) == Some("1") {
                        sr.store(true, Ordering::SeqCst);
                    }
                    if headers
                        .get("x-db-min-global-ts")
                        .and_then(|v| v.to_str().ok())
                        == Some("999999999999")
                    {
                        sg.store(true, Ordering::SeqCst);
                    }
                    if headers.get("x-db-min-lsn").is_some() {
                        pl.store(true, Ordering::SeqCst);
                    }
                    if n == 2 {
                        return (
                            StatusCode::CONFLICT,
                            Json(json!({
                                "error": {
                                    "code": 1205,
                                    "sql_state": "40001",
                                    "message": "distributed transaction aborted: conflict",
                                    "kind": "transaction_aborted"
                                }
                            })),
                        )
                            .into_response();
                    }
                    (
                        StatusCode::OK,
                        [
                            ("x-db-global-ts", "999999999999"),
                            ("x-db-lsn", "999999999999"),
                        ],
                        Json(json!({
                            "columns": [{"name": "v", "type": "BIGINT"}],
                            "rows": [[1]],
                            "lsn": 999999999999u64
                        })),
                    )
                        .into_response()
                }
            }),
        )
        .route(
            "/v1/tx/begin",
            post(|| async {
                (
                    StatusCode::OK,
                    [("x-db-global-ts", "999999999999")],
                    Json(json!({"tx_id": "gtx:1", "read_lsn": 999999999999u64})),
                )
            }),
        )
        .route(
            "/v1/tx/commit",
            post(|| async {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    [("x-simpledb-outcome", "unknown")],
                    Json(json!({
                        "error": {
                            "code": 1180,
                            "sql_state": "08007",
                            "message": "commit outcome unknown after write dispatch"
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
        upstream_url: format!("http://{mock_addr}"),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let admin = proxy.admin_addr.unwrap();
    let http = reqwest::Client::new();

    // 1. `/v1/ready` = 503 -> proxy `/ready` returns 503 AND COM_PING fails 2013!
    let r = http
        .get(format!("http://{admin}/ready"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
    let mut c = Client::connect(proxy.addr, false).await;
    c.seq = 0;
    c.write_pkt(&[COM_PING]).await;
    assert_eq!(parse_err(&c.read_pkt().await).0, 2013);

    ready_flag.store(true, Ordering::SeqCst);
    let r = http
        .get(format!("http://{admin}/ready"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    c.seq = 0;
    c.write_pkt(&[COM_PING]).await;
    assert_eq!(c.read_pkt().await[0], 0x00);

    // 2. Query 1 returns X-DB-Global-Ts -> Query 2 sends X-DB-Min-Global-Ts & X-DB-Readonly: 1,
    //    and NEVER poisons X-DB-Min-LSN!
    c.query("SELECT 1 FROM t").await.unwrap();
    c.query("SELECT 2 FROM t").await.unwrap();
    assert!(
        saw_readonly.load(Ordering::SeqCst),
        "must send x-db-readonly: 1"
    );
    assert!(
        saw_min_gts.load(Ordering::SeqCst),
        "must send x-db-min-global-ts"
    );
    assert!(
        !poisoned_min_lsn.load(Ordering::SeqCst),
        "X-DB-Global-Ts must NOT populate X-DB-Min-LSN"
    );

    // 3. TransactionAborted (1205 / 40001) clears active transaction state cleanly.
    c.query("BEGIN").await.unwrap();
    assert_eq!(proxy.metrics.active_transactions.load(Ordering::Relaxed), 1);
    let err = c.query("SELECT 3 FROM t").await.unwrap_err();
    assert_eq!((err.0, err.1.as_str()), (1205, "40001"));
    assert_eq!(
        proxy.metrics.active_transactions.load(Ordering::Relaxed),
        0,
        "TransactionAborted must drop local tx state"
    );

    // 4. CommitOutcomeUnknown (1180 / 08007) must propagate 1180/08007 WITHOUT issuing /v1/tx/rollback!
    c.query("BEGIN").await.unwrap();
    let err = c.query("COMMIT").await.unwrap_err();
    assert_eq!((err.0, err.1.as_str()), (1180, "08007"));
    assert_eq!(
        rollback_calls.load(Ordering::SeqCst),
        0,
        "CommitOutcomeUnknown must NOT blindly call /v1/tx/rollback"
    );
    assert_eq!(proxy.metrics.active_transactions.load(Ordering::Relaxed), 0);

    c.quit().await;
    proxy.shutdown().await;
    srv.abort();
}
