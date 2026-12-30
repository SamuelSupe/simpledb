//! Wave 2 Security & Stability regression tests for `simpledb-mysql-proxy`:
//! - F-03: Intra-tenant RBAC & ownership enforcement in `COM_PROCESS_KILL` / `KILL <id>`
//! - F-05: `NO_BACKSLASH_ESCAPES` multi-statement gate & `COM_STMT_PREPARE` placeholder counting
//! - F-06: `LOAD DATA LOCAL INFILE` bounded incremental parse->flush, `net_read_timeout` + pre-drain rollback, and fatal framing drain close
//! - F-08: Cursor open count cap, buffered cursor memory cap, dedicated `cursor_idle_timeout`, and `query_stream` error tx state cleanup
//! - F-11: Multi-statement batching proxy variable rewriting & autocommit `LOAD DATA` honoring `transaction_read_only`

use axum::{
    Json, Router,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};
use bytes::{BufMut, Bytes, BytesMut};
use serde_json::{Value, json};
use simpledb_common::config::{AuthConfig, StorageConfig, TxnConfig};
use simpledb_mysql_proxy::{
    MysqlProxyConfig, StaticUserEntry,
    auth::{AUTH_PLUGIN_CACHING_SHA2, compute_caching_sha2_scramble},
    protocol::{
        CHARSET_UTF8MB4_GENERAL_CI, CLIENT_CONNECT_WITH_DB, CLIENT_DEPRECATE_EOF,
        CLIENT_LOCAL_FILES, CLIENT_LONG_FLAG, CLIENT_LONG_PASSWORD, CLIENT_MULTI_RESULTS,
        CLIENT_MULTI_STATEMENTS, CLIENT_PLUGIN_AUTH, CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA,
        CLIENT_PROTOCOL_41, CLIENT_SECURE_CONNECTION, CLIENT_TRANSACTIONS, COM_PING,
        COM_PROCESS_KILL, COM_QUERY, COM_STMT_EXECUTE, COM_STMT_FETCH, COM_STMT_PREPARE,
        CURSOR_TYPE_READ_ONLY, SERVER_MORE_RESULTS_EXISTS, SERVER_STATUS_CURSOR_EXISTS,
        SERVER_STATUS_IN_TRANS, put_lenenc_bytes, read_lenenc_bytes, read_lenenc_int,
        read_nul_bytes,
    },
    start_mysql_proxy,
};
use simpledb_server::{RunningNode, start_primary_node};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct MiniClient {
    io: TcpStream,
    seq: u8,
    conn_id: u32,
}

fn parse_err(pkt: &[u8]) -> (u16, String, String) {
    assert_eq!(pkt[0], 0xFF, "expected ERR packet, got {pkt:?}");
    let code = u16::from_le_bytes([pkt[1], pkt[2]]);
    let st = String::from_utf8_lossy(&pkt[4..9]).into_owned();
    let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
    (code, st, msg)
}

fn parse_ok(pkt: &[u8]) -> (u64, u64, u16, u16) {
    assert!(pkt[0] == 0x00 || pkt[0] == 0xFE, "expected OK/EOF, got {pkt:?}");
    let mut p = 1;
    let aff = read_lenenc_int(pkt, &mut p).unwrap();
    let lid = read_lenenc_int(pkt, &mut p).unwrap();
    let fl = u16::from_le_bytes([pkt[p], pkt[p + 1]]);
    let warns = u16::from_le_bytes([pkt[p + 2], pkt[p + 3]]);
    (aff, lid, fl, warns)
}

impl MiniClient {
    async fn connect(
        addr: SocketAddr,
        user: &str,
        password: &str,
        extra_caps: u32,
    ) -> Result<Self, (u16, String, String)> {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut c = Self {
            io: tcp,
            seq: 0,
            conn_id: 0,
        };
        let init = c.read_pkt().await.unwrap();
        assert_eq!(init[0], 10);
        let mut p = 1;
        let _ver = read_nul_bytes(&init, &mut p).unwrap();
        c.conn_id = u32::from_le_bytes(init[p..p + 4].try_into().unwrap());
        p += 4;
        let mut nonce = [0u8; 20];
        nonce[..8].copy_from_slice(&init[p..p + 8]);
        p += 9; // salt1 + filler
        p += 2 + 1 + 2 + 2 + 1 + 10;
        nonce[8..20].copy_from_slice(&init[p..p + 12]);

        let caps = CLIENT_LONG_PASSWORD
            | CLIENT_LONG_FLAG
            | CLIENT_PROTOCOL_41
            | CLIENT_TRANSACTIONS
            | CLIENT_SECURE_CONNECTION
            | CLIENT_MULTI_RESULTS
            | CLIENT_PLUGIN_AUTH
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | CLIENT_DEPRECATE_EOF
            | CLIENT_CONNECT_WITH_DB
            | extra_caps;
        let auth_resp = if password.is_empty() {
            Vec::new()
        } else {
            compute_caching_sha2_scramble(password, &nonce).to_vec()
        };
        let mut b = BytesMut::new();
        b.put_u32_le(caps);
        b.put_u32_le(64 * 1024 * 1024);
        b.put_u8(CHARSET_UTF8MB4_GENERAL_CI as u8);
        b.put_bytes(0, 23);
        b.put_slice(user.as_bytes());
        b.put_u8(0);
        put_lenenc_bytes(&mut b, &auth_resp);
        b.put_slice(b"default\0");
        b.put_slice(AUTH_PLUGIN_CACHING_SHA2.as_bytes());
        b.put_u8(0);
        c.write_pkt(&b).await;

        loop {
            let rep = c.read_pkt().await.unwrap();
            match rep[0] {
                0x00 => return Ok(c),
                0xFF => return Err(parse_err(&rep)),
                0x01 if rep.get(1) == Some(&0x03) => continue,
                0x01 if rep.get(1) == Some(&0x04) => {
                    // Proxy requests RSA or cleartext password; send cleartext password + NUL (test uses allow_cleartext / RSA).
                    let mut pw = password.as_bytes().to_vec();
                    pw.push(0);
                    c.write_pkt(&pw).await;
                }
                other => panic!("unexpected auth packet 0x{other:02x}: {rep:?}"),
            }
        }
    }

    async fn read_pkt(&mut self) -> Option<Vec<u8>> {
        let mut h = [0u8; 4];
        if self.io.read_exact(&mut h).await.is_err() {
            return None;
        }
        let len = u32::from_le_bytes([h[0], h[1], h[2], 0]) as usize;
        self.seq = h[3].wrapping_add(1);
        let mut buf = vec![0u8; len];
        if len > 0 && self.io.read_exact(&mut buf).await.is_err() {
            return None;
        }
        Some(buf)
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

    async fn query(&mut self, sql: &str) -> Result<(u16, Vec<Vec<Option<String>>>), (u16, String, String)> {
        self.seq = 0;
        let mut b = BytesMut::with_capacity(1 + sql.len());
        b.put_u8(COM_QUERY);
        b.put_slice(sql.as_bytes());
        self.write_pkt(&b).await;
        self.read_one_result().await
    }

    async fn read_one_result(
        &mut self,
    ) -> Result<(u16, Vec<Vec<Option<String>>>), (u16, String, String)> {
        let first = self.read_pkt().await.unwrap();
        match first[0] {
            0x00 => {
                let (_, _, fl, _) = parse_ok(&first);
                Ok((fl, Vec::new()))
            }
            0xFF => Err(parse_err(&first)),
            _ => {
                let mut p = 0;
                let ncols = read_lenenc_int(&first, &mut p).unwrap() as usize;
                for _ in 0..ncols {
                    let _ = self.read_pkt().await.unwrap();
                }
                let mut rows = Vec::new();
                loop {
                    let rp = self.read_pkt().await.unwrap();
                    if rp[0] == 0xFE && rp.len() < 0xFF_FFFF {
                        let (_, _, fl, _) = parse_ok(&rp);
                        return Ok((fl, rows));
                    }
                    if rp[0] == 0xFF {
                        return Err(parse_err(&rp));
                    }
                    let mut rp_pos = 0;
                    let mut row = Vec::with_capacity(ncols);
                    for _ in 0..ncols {
                        if rp[rp_pos] == 0xFB {
                            rp_pos += 1;
                            row.push(None);
                        } else {
                            let s = read_lenenc_bytes(&rp, &mut rp_pos).unwrap();
                            row.push(Some(String::from_utf8_lossy(s).into_owned()));
                        }
                    }
                    rows.push(row);
                }
            }
        }
    }

    async fn query_multi(&mut self, sql: &str) -> Result<usize, (u16, String, String)> {
        self.seq = 0;
        let mut b = BytesMut::with_capacity(1 + sql.len());
        b.put_u8(COM_QUERY);
        b.put_slice(sql.as_bytes());
        self.write_pkt(&b).await;
        let mut count = 0usize;
        loop {
            let (fl, _) = self.read_one_result().await?;
            count += 1;
            if fl & SERVER_MORE_RESULTS_EXISTS == 0 {
                break;
            }
        }
        Ok(count)
    }

    async fn prepare(&mut self, sql: &str) -> Result<(u32, u16, u16), (u16, String, String)> {
        self.seq = 0;
        let mut b = BytesMut::with_capacity(1 + sql.len());
        b.put_u8(COM_STMT_PREPARE);
        b.put_slice(sql.as_bytes());
        self.write_pkt(&b).await;
        let rep = self.read_pkt().await.unwrap();
        if rep[0] == 0xFF {
            return Err(parse_err(&rep));
        }
        assert_eq!(rep[0], 0x00);
        let stmt_id = u32::from_le_bytes(rep[1..5].try_into().unwrap());
        let num_cols = u16::from_le_bytes(rep[5..7].try_into().unwrap());
        let num_params = u16::from_le_bytes(rep[7..9].try_into().unwrap());
        for _ in 0..num_params {
            let _ = self.read_pkt().await.unwrap();
        }
        for _ in 0..num_cols {
            let _ = self.read_pkt().await.unwrap();
        }
        Ok((stmt_id, num_cols, num_params))
    }

    async fn ping(&mut self) -> Result<u16, (u16, String, String)> {
        self.seq = 0;
        self.write_pkt(&[COM_PING]).await;
        let rep = self.read_pkt().await.unwrap();
        if rep[0] == 0xFF {
            Err(parse_err(&rep))
        } else {
            Ok(parse_ok(&rep).2)
        }
    }
}

async fn start_primary_and_proxy(
    auth: AuthConfig,
    cfg_fn: impl FnOnce(&mut MysqlProxyConfig),
) -> (RunningNode, simpledb_mysql_proxy::RunningMysqlProxy) {
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "secfix-proxy-cell",
        StorageConfig::default(),
        TxnConfig::default(),
        auth,
    )
    .await
    .unwrap();
    let mut cfg = MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        allow_cleartext_without_tls: true,
        ..MysqlProxyConfig::default()
    };
    cfg_fn(&mut cfg);
    let proxy = start_mysql_proxy(cfg).await.unwrap();
    (primary, proxy)
}

#[tokio::test]
async fn f03_mysql_proxy_kill_enforces_rbac_ownership_and_tenant_isolation() {
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("proxy-adm-secret".into()),
    };
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "f03-cell",
        StorageConfig::default(),
        TxnConfig::default(),
        auth,
    )
    .await
    .unwrap();
    let http = reqwest::Client::new();
    let base = primary.url();

    // Provision tenant t1 (admin key, scoped dml key, read_only key) and tenant t2 (admin key).
    let t1: Value = http
        .post(format!("{base}/v1/admin/tenants"))
        .header("authorization", "Bearer proxy-adm-secret")
        .json(&json!({"slug": "t1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t1_adm_key = t1["initial_api_key"].as_str().unwrap().to_string();

    let t1_dml: Value = http
        .post(format!("{base}/v1/admin/tenants/t1/keys"))
        .header("authorization", "Bearer proxy-adm-secret")
        .json(&json!({"role": "read_write", "rbac_roles": ["dml"]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t1_dml_key = t1_dml["api_key"].as_str().unwrap().to_string();

    let t1_ro: Value = http
        .post(format!("{base}/v1/admin/tenants/t1/keys"))
        .header("authorization", "Bearer proxy-adm-secret")
        .json(&json!({"role": "read_only"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t1_ro_key = t1_ro["api_key"].as_str().unwrap().to_string();

    let t2: Value = http
        .post(format!("{base}/v1/admin/tenants"))
        .header("authorization", "Bearer proxy-adm-secret")
        .json(&json!({"slug": "t2"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t2_adm_key = t2["initial_api_key"].as_str().unwrap().to_string();

    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: base,
        allow_cleartext_without_tls: true,
        static_users: vec![
            StaticUserEntry {
                username: "t1_adm".into(),
                password: "pw".into(),
                tenant: "t1".into(),
                api_key: Some(t1_adm_key),
                ..Default::default()
            },
            StaticUserEntry {
                username: "t1_dml".into(),
                password: "pw".into(),
                tenant: "t1".into(),
                api_key: Some(t1_dml_key),
                ..Default::default()
            },
            StaticUserEntry {
                username: "t1_ro".into(),
                password: "pw".into(),
                tenant: "t1".into(),
                api_key: Some(t1_ro_key),
                ..Default::default()
            },
            StaticUserEntry {
                username: "t2_adm".into(),
                password: "pw".into(),
                tenant: "t2".into(),
                api_key: Some(t2_adm_key),
                ..Default::default()
            },
        ],
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut victim = MiniClient::connect(proxy.addr, "t1_adm", "pw", 0).await.unwrap();
    // Open an upstream session on victim so both local and upstream paths are exercised.
    victim.query("SET sql_mode = 'STRICT_TRANS_TABLES'").await.unwrap();
    let victim_cid = victim.conn_id;

    let mut attacker_ro = MiniClient::connect(proxy.addr, "t1_ro", "pw", 0).await.unwrap();
    let mut attacker_dml = MiniClient::connect(proxy.addr, "t1_dml", "pw", 0).await.unwrap();
    let mut other_tenant = MiniClient::connect(proxy.addr, "t2_adm", "pw", 0).await.unwrap();

    // 1. ReadOnly user trying SQL `KILL` and `COM_PROCESS_KILL` against victim MUST fail with 1095.
    let e_ro_sql = attacker_ro.query(&format!("KILL {victim_cid}")).await.unwrap_err();
    assert_eq!(e_ro_sql.0, 1095, "F-03: ro_user SQL KILL must be denied with 1095: {e_ro_sql:?}");

    attacker_ro.seq = 0;
    let mut kp = BytesMut::new();
    kp.put_u8(COM_PROCESS_KILL);
    kp.put_u32_le(victim_cid);
    attacker_ro.write_pkt(&kp).await;
    let krep = attacker_ro.read_pkt().await.unwrap();
    assert_eq!(parse_err(&krep).0, 1095, "F-03: ro_user COM_PROCESS_KILL must be denied with 1095");

    // 2. Non-admin ReadWrite (`dml` role) trying `KILL <victim>` MUST fail with 1095.
    let e_dml = attacker_dml.query(&format!("KILL {victim_cid}")).await.unwrap_err();
    assert_eq!(e_dml.0, 1095, "F-03: non-admin RW KILL must be denied with 1095: {e_dml:?}");

    // 3. Cross-tenant admin trying `KILL <victim>` MUST fail with uniform 1094 (no existence leak).
    let e_cross = other_tenant.query(&format!("KILL {victim_cid}")).await.unwrap_err();
    assert_eq!(e_cross.0, 1094, "F-03: cross-tenant KILL must return uniform 1094: {e_cross:?}");

    // Victim must STILL be alive and healthy after all unauthorized kill attempts!
    let (_, rows) = victim.query("SELECT 1").await.unwrap();
    assert_eq!(rows, vec![vec![Some("1".into())]]);

    // 4. Tenant admin (`victim` / `t1_adm`) killing `attacker_dml` (even idle) MUST succeed!
    let dml_cid = attacker_dml.conn_id;
    victim.query(&format!("KILL {dml_cid}")).await.unwrap();
    let dml_closed = tokio::time::timeout(Duration::from_secs(3), async {
        attacker_dml.read_pkt().await.is_none()
    })
    .await
    .unwrap_or(false);
    assert!(dml_closed, "authorized admin KILL must close target connection");

    // 5. Same principal killing its OWN second connection MUST succeed (even for ro_user!).
    let mut ro_second = MiniClient::connect(proxy.addr, "t1_ro", "pw", 0).await.unwrap();
    let ro_second_cid = ro_second.conn_id;
    attacker_ro.query(&format!("KILL {ro_second_cid}")).await.unwrap();
    let ro_closed = tokio::time::timeout(Duration::from_secs(3), async {
        ro_second.read_pkt().await.is_none()
    })
    .await
    .unwrap_or(false);
    assert!(ro_closed, "same-principal self-connection KILL must succeed");

    proxy.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn f05_proxy_no_backslash_escapes_multi_stmt_gate_and_prepare() {
    let auth_cfg = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm-f05".into()),
    };
    let (primary, _proxy_unused) = start_primary_and_proxy(auth_cfg, |_| {}).await;
    _proxy_unused.shutdown().await;
    let http = reqwest::Client::new();
    let base = format!("http://{}", primary.addr);
    let rw_v: Value = http
        .post(format!("{base}/v1/admin/tenants/default/keys"))
        .header("authorization", "Bearer adm-f05")
        .json(&json!({"role": "read_write"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rw_key = rw_v["api_key"].as_str().unwrap().to_string();
    let ro_v: Value = http
        .post(format!("{base}/v1/admin/tenants/default/keys"))
        .header("authorization", "Bearer adm-f05")
        .json(&json!({"role": "read_only"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ro_key = ro_v["api_key"].as_str().unwrap().to_string();
    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: base.clone(),
        allow_cleartext_without_tls: true,
        static_users: vec![
            StaticUserEntry {
                username: "rw_u".into(),
                password: "pw".into(),
                tenant: "default".into(),
                api_key: Some(rw_key),
                ..Default::default()
            },
            StaticUserEntry {
                username: "ro_u".into(),
                password: "pw".into(),
                tenant: "default".into(),
                api_key: Some(ro_key),
                ..Default::default()
            },
        ],
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    // Seed table via rw_u.
    let mut rw = MiniClient::connect(proxy.addr, "rw_u", "pw", 0).await.unwrap();
    rw.query("CREATE TABLE f05_t (id INT PRIMARY KEY)").await.unwrap();
    drop(rw);

    // Connect as ro_u with CLIENT_MULTI_STATEMENTS = OFF!
    let mut c = MiniClient::connect(proxy.addr, "ro_u", "pw", 0).await.unwrap();
    c.query("SET sql_mode = 'NO_BACKSLASH_ESCAPES'").await.unwrap();

    // 1. Multi-statement gate MUST reject `SELECT '\'; SELECT 2 -- '` when CLIENT_MULTI_STATEMENTS is OFF!
    let err = c.query("SELECT '\\'; SELECT 2 -- '").await.unwrap_err();
    assert_eq!(err.0, 1064, "F-05: NO_BACKSLASH_ESCAPES must enforce multi-stmt off gate: {err:?}");

    // 2. Under NO_BACKSLASH_ESCAPES, `SELECT '\' FROM f05_t FOR UPDATE -- '` classifies as a write
    //    on BOTH proxy (syncing `sql_mode` to upstream session + routing primary) and server (403 -> 1044)!
    let e_ro = c.query("SELECT '\\' FROM f05_t FOR UPDATE -- '").await.unwrap_err();
    assert_eq!(
        e_ro.0, 1044,
        "F-05: FOR UPDATE after '\\' under NO_BACKSLASH_ESCAPES must reject read-only user: {e_ro:?}"
    );
    assert!(
        e_ro.2.contains("read-only"),
        "expected read-only rejection message, got: {e_ro:?}"
    );

    // 2b. Real `simpledb-server` `/v1/prepare` honors `NO_BACKSLASH_ESCAPES` via `SimpleDbDialect`
    //     so `SELECT '\', ?` prepares cleanly with 2 result columns and 1 live `?` placeholder.
    let (_real_sid, real_ncols, real_nparams) = c.prepare("SELECT '\\', ?").await.unwrap();
    assert_eq!(
        (real_ncols, real_nparams),
        (2, 1),
        "F-05: real simpledb-server /v1/prepare must honor NO_BACKSLASH_ESCAPES"
    );

    drop(c);
    proxy.shutdown().await;
    primary.shutdown().await;

    // 3. COM_STMT_PREPARE + COM_STMT_EXECUTE on `SELECT '\', ?` + proxy write routing under NO_BACKSLASH_ESCAPES:
    //    Mock upstream returns 404 on `/v1/prepare` so proxy also exercises its local fallback
    //    `validate_prepared_sql_ext` and `count_placeholders_ext(&single, no_bs)` end-to-end.
    let seen_params: Arc<std::sync::Mutex<Vec<simpledb_common::Datum>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_read_pref: Arc<std::sync::Mutex<Option<String>>> =
        Arc::new(std::sync::Mutex::new(None));
    let sp = seen_params.clone();
    let srp = seen_read_pref.clone();
    let mock_app = Router::new()
        .route("/v1/ready", get(|| async { StatusCode::OK }))
        .route("/v1/auth/me", get(|| async {
            Json(json!({
                "authenticated": false,
                "principal": "anonymous",
                "tenant": "default",
                "role": "read_write",
                "rbac_roles": [],
                "grants": [],
                "is_admin": true
            }))
        }))
        .route("/v1/sessions", post(|| async {
            Json(json!({"session_id": "00000000-0000-0000-0000-000000000001", "conn_id": 1}))
        }))
        .route("/v1/sessions/{id}/config", post(|| async {
            Json(json!({"ok": true}))
        }))
        .route("/v1/prepare", post(|| async { StatusCode::NOT_FOUND }))
        .route(
            "/v1/query",
            post(move |headers: HeaderMap, body: Bytes| {
                let sp = sp.clone();
                let srp = srp.clone();
                async move {
                    *srp.lock().unwrap() = headers
                        .get("x-db-read-preference")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    let is_bin = headers
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|ct| {
                            ct.starts_with(simpledb_server::protocol::WIRE_QUERY_REQ_BIN_CONTENT_TYPE)
                        });
                    let params = if is_bin {
                        simpledb_server::protocol::decode_binary_query_req(&body)
                            .map(|r| r.params)
                            .unwrap_or_default()
                    } else {
                        serde_json::from_slice::<simpledb_server::protocol::QueryRequest>(&body)
                            .map(|r| r.params)
                            .unwrap_or_default()
                    };
                    *sp.lock().unwrap() = params;
                    Json(json!({
                        "columns": [
                            {"name": "s", "type": "VARCHAR"},
                            {"name": "p", "type": "BIGINT"}
                        ],
                        "rows": [["\\", 42]],
                        "rows_affected": 0,
                        "last_insert_id": null,
                        "lsn": 1,
                        "node_role": "primary",
                        "execution_ms": 0.1
                    }))
                }
            }),
        );
    let m_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let m_addr = m_ln.local_addr().unwrap();
    let m_srv = tokio::spawn(async move {
        let _ = axum::serve(m_ln, mock_app).await;
    });
    let m_proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{m_addr}"),
        allow_cleartext_without_tls: true,
        read_preference: simpledb_common::ReadPreference::ReplicaPrefer,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut mc = MiniClient::connect(m_proxy.addr, "root", "", 0).await.unwrap();
    // With default backslash escaping, `SELECT '\', ?'` is a single literal with 0 placeholders.
    let (_sid0, _, nparams0) = mc.prepare("SELECT '\\', ?'").await.unwrap();
    assert_eq!(nparams0, 0, "default sql_mode must treat \\' as escaped quote");

    // With NO_BACKSLASH_ESCAPES, `SELECT '\' FROM f05_t FOR UPDATE -- '` MUST classify as write
    // and route to `primary` (NOT `prefer_replica`)!
    mc.query("SET sql_mode = 'NO_BACKSLASH_ESCAPES'").await.unwrap();
    let _ = mc.query("SELECT '\\' FROM f05_t FOR UPDATE -- '").await.unwrap();
    assert_eq!(
        seen_read_pref.lock().unwrap().as_deref(),
        Some("primary"),
        "F-05: proxy must classify FOR UPDATE after '\\' as write and route to primary"
    );

    // With NO_BACKSLASH_ESCAPES, `SELECT '\', ?` has 1 live `?` placeholder!
    let (sid, _ncols, nparams) = mc.prepare("SELECT '\\', ?").await.unwrap();
    assert_eq!(nparams, 1, "F-05: count_placeholders_ext must see `?` after `'\\'`");

    // Execute prepared statement with binary Int64 param 42.
    mc.seq = 0;
    let mut ex = BytesMut::new();
    ex.put_u8(COM_STMT_EXECUTE);
    ex.put_u32_le(sid);
    ex.put_u8(0); // flags
    ex.put_u32_le(1); // iteration_count
    ex.put_u8(0); // null bitmap (1 param -> 1 byte)
    ex.put_u8(1); // new_params_bound_flag
    ex.put_u8(0x08); // MYSQL_TYPE_LONGLONG
    ex.put_u8(0x00); // signed
    ex.put_i64_le(42);
    mc.write_pkt(&ex).await;
    let hdr = mc.read_pkt().await.unwrap();
    assert_eq!(hdr[0], 2, "expected 2 columns");
    let _c1 = mc.read_pkt().await.unwrap();
    let _c2 = mc.read_pkt().await.unwrap();
    let row_pkt = mc.read_pkt().await.unwrap();
    assert_eq!(row_pkt[0], 0x00, "expected binary row packet");
    let eof_pkt = mc.read_pkt().await.unwrap();
    assert_eq!(eof_pkt[0], 0xFE);
    assert_eq!(
        seen_params.lock().unwrap().as_slice(),
        &[simpledb_common::Datum::Int64(42)],
        "F-05: bound parameter 42 must reach upstream"
    );

    drop(mc);
    m_proxy.shutdown().await;
    m_srv.abort();
}

#[tokio::test]
async fn f06_and_f11_load_data_bounded_timeout_fatal_drain_and_read_only_and_batch_vars() {
    let (primary, proxy) = start_primary_and_proxy(AuthConfig::default(), |cfg| {
        cfg.net_read_timeout_secs = 1;
        cfg.local_infile = true;
    })
    .await;

    let mut c = MiniClient::connect(
        proxy.addr,
        "root",
        "",
        CLIENT_LOCAL_FILES | CLIENT_MULTI_STATEMENTS,
    )
    .await
    .unwrap();
    c.query("CREATE TABLE ld_t (id INT PRIMARY KEY, v INT)").await.unwrap();

    // F-11a: Multi-statement batching (`exec_batch`) MUST rewrite proxy `@user_var`!
    c.query("SET @x = 42").await.unwrap();
    let cnt = c
        .query_multi("INSERT INTO ld_t VALUES (1, @x); INSERT INTO ld_t VALUES (2, @x);")
        .await
        .unwrap();
    assert_eq!(cnt, 2);
    let (_, rows) = c.query("SELECT id, v FROM ld_t ORDER BY id").await.unwrap();
    assert_eq!(
        rows,
        vec![
            vec![Some("1".into()), Some("42".into())],
            vec![Some("2".into()), Some("42".into())],
        ],
        "F-11: exec_batch must rewrite @x instead of inserting NULL"
    );

    // F-11b: Autocommit LOAD DATA MUST honor `SET SESSION TRANSACTION READ ONLY`!
    c.query("SET SESSION TRANSACTION READ ONLY").await.unwrap();
    let ro_ld = c
        .query("LOAD DATA LOCAL INFILE 'ro.csv' INTO TABLE ld_t FIELDS TERMINATED BY ','")
        .await
        .unwrap_err();
    assert_eq!(
        ro_ld.0, 1792,
        "F-11: LOAD DATA must be rejected when session transaction_read_only=ON: {ro_ld:?}"
    );
    c.query("SET SESSION TRANSACTION READ WRITE").await.unwrap();

    // F-06a: Single large packet with 1,200 rows loads cleanly via incremental bounded `parse -> flush`.
    c.seq = 0;
    let ld_sql = "LOAD DATA LOCAL INFILE 'big.csv' INTO TABLE ld_t FIELDS TERMINATED BY ','";
    let mut qb = BytesMut::with_capacity(1 + ld_sql.len());
    qb.put_u8(COM_QUERY);
    qb.put_slice(ld_sql.as_bytes());
    c.write_pkt(&qb).await;
    let fb = c.read_pkt().await.unwrap();
    assert_eq!(fb[0], 0xFB, "expected LOCAL INFILE 0xFB request");
    let mut payload = String::new();
    for i in 100..1300 {
        payload.push_str(&format!("{i},{i}\n"));
    }
    c.write_pkt(payload.as_bytes()).await;
    c.write_pkt(&[]).await; // EOF
    let ok_pkt = c.read_pkt().await.unwrap();
    assert_eq!(ok_pkt[0], 0x00, "LOAD DATA failed: {ok_pkt:?}");
    let (_, cnt_rows) = c.query("SELECT COUNT(*) FROM ld_t").await.unwrap();
    assert_eq!(cnt_rows[0][0].as_deref(), Some("1202"));

    // F-06b: Stalled LOAD DATA after first flushed batch (which started auto_tx!) must hit
    // `net_read_timeout` (~1s), roll back `started_auto_tx`, and close connection cleanly!
    let mut stalled = MiniClient::connect(proxy.addr, "root", "", CLIENT_LOCAL_FILES)
        .await
        .unwrap();
    stalled.seq = 0;
    let mut qb2 = BytesMut::with_capacity(1 + ld_sql.len());
    qb2.put_u8(COM_QUERY);
    qb2.put_slice(ld_sql.as_bytes());
    stalled.write_pkt(&qb2).await;
    assert_eq!(stalled.read_pkt().await.unwrap()[0], 0xFB);
    // Send 300 rows (> max_rows_per_chunk=256) so auto_tx starts and inserts chunk 1, then STOP sending!
    let mut chunk1 = String::new();
    for i in 2000..2300 {
        chunk1.push_str(&format!("{i},{i}\n"));
    }
    stalled.write_pkt(chunk1.as_bytes()).await;
    // Wait up to 4s: proxy MUST time out on net_read_timeout=1s and close socket.
    let closed = tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            match stalled.read_pkt().await {
                None => return true,
                Some(p) if p[0] == 0xFF => continue,
                Some(_) => return false,
            }
        }
    })
    .await
    .unwrap_or(false);
    assert!(closed, "F-06: stalled LOAD DATA must time out and close connection");
    // Verify partial chunk 1 was rolled back (still 1202 rows, none of 2000..2300 committed).
    let (_, after_stall) = c.query("SELECT COUNT(*) FROM ld_t").await.unwrap();
    assert_eq!(after_stall[0][0].as_deref(), Some("1202"));

    // F-06c: Fatal framing error (out-of-order seq) during post-error drain closes connection cleanly!
    let mut desync = MiniClient::connect(proxy.addr, "root", "", CLIENT_LOCAL_FILES)
        .await
        .unwrap();
    desync.seq = 0;
    let mut qb3 = BytesMut::with_capacity(1 + ld_sql.len());
    qb3.put_u8(COM_QUERY);
    qb3.put_slice(ld_sql.as_bytes());
    desync.write_pkt(&qb3).await;
    assert_eq!(desync.read_pkt().await.unwrap()[0], 0xFB);
    // Trigger column count mismatch error (expected 2, got 3 on row 2), without sending EOF!
    desync.write_pkt(b"3001,1\n3002,2,3\n").await;
    // Now send a continuation packet with bogus out-of-order sequence number during drain!
    desync.seq = desync.seq.wrapping_add(17);
    desync.write_pkt(b"garbage\n").await;
    let desync_closed = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match desync.read_pkt().await {
                None => return true,
                Some(p) if p[0] == 0xFF => continue,
                Some(_) => return false,
            }
        }
    })
    .await
    .unwrap_or(false);
    assert!(desync_closed, "F-06: fatal framing error during drain must close connection");

    proxy.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn f08_cursor_limits_memory_budget_idle_timeout_and_stream_err_tx_cleanup() {
    let (primary, proxy) = start_primary_and_proxy(AuthConfig::default(), |cfg| {
        cfg.max_open_cursors_per_conn = 2;
        cfg.max_buffered_cursor_bytes_per_conn = 4096;
        cfg.max_buffered_cursor_bytes_global = 8192;
        cfg.cursor_idle_timeout_secs = 1;
    })
    .await;

    let mut c = MiniClient::connect(proxy.addr, "root", "", 0).await.unwrap();
    c.query("CREATE TABLE cur_lim (id INT PRIMARY KEY, pad VARCHAR(512))")
        .await
        .unwrap();
    for i in 1..=20 {
        let pad = "a".repeat(300);
        c.query(&format!("INSERT INTO cur_lim VALUES ({i}, '{pad}')"))
            .await
            .unwrap();
    }

    // 1. `max_open_cursors_per_conn = 2`: 3rd open cursor rejected cleanly with 1461.
    let (s1, _, _) = c.prepare("SELECT id FROM cur_lim ORDER BY id").await.unwrap();
    let (s2, _, _) = c.prepare("SELECT id FROM cur_lim ORDER BY id").await.unwrap();
    let (s3, _, _) = c.prepare("SELECT id FROM cur_lim ORDER BY id").await.unwrap();

    async fn open_cursor(c: &mut MiniClient, sid: u32) -> Result<(), (u16, String, String)> {
        c.seq = 0;
        let mut ex = BytesMut::new();
        ex.put_u8(COM_STMT_EXECUTE);
        ex.put_u32_le(sid);
        ex.put_u8(CURSOR_TYPE_READ_ONLY);
        ex.put_u32_le(1);
        c.write_pkt(&ex).await;
        let first = c.read_pkt().await.unwrap();
        if first[0] == 0xFF {
            return Err(parse_err(&first));
        }
        let ncols = first[0] as usize;
        for _ in 0..ncols {
            let _ = c.read_pkt().await.unwrap();
        }
        let eof = c.read_pkt().await.unwrap();
        let (_, _, fl, _) = parse_ok(&eof);
        assert_ne!(fl & SERVER_STATUS_CURSOR_EXISTS, 0);
        Ok(())
    }

    open_cursor(&mut c, s1).await.unwrap();
    open_cursor(&mut c, s2).await.unwrap();
    let e_max = open_cursor(&mut c, s3).await.unwrap_err();
    assert_eq!(e_max.0, 1461, "F-08: 3rd open cursor must be rejected with 1461: {e_max:?}");

    // 2. Dedicated `cursor_idle_timeout = 1s`: even if client sends COM_PING, idle cursors expire!
    tokio::time::sleep(Duration::from_millis(600)).await;
    c.ping().await.unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    c.ping().await.unwrap();

    // Fetching expired s1 MUST fail with 1325 (Cursor is not open)!
    c.seq = 0;
    let mut fp = BytesMut::new();
    fp.put_u8(COM_STMT_FETCH);
    fp.put_u32_le(s1);
    fp.put_u32_le(1);
    c.write_pkt(&fp).await;
    let frep = c.read_pkt().await.unwrap();
    assert_eq!(
        parse_err(&frep).0,
        1325,
        "F-08: idle cursor must expire after cursor_idle_timeout despite COM_PING"
    );

    // 3. Buffered cursor exceeding `max_buffered_cursor_bytes_per_conn = 4096` rejected with 1105!
    //    `FOR UPDATE` sets `ro = false` so `exec_cursor_open` uses the buffered `/v1/query` path
    //    (`open_buffered_cursor`), where 20 rows * ~300B > 6000B > 4096B!
    let (s_big, _, _) = c
        .prepare("SELECT id, pad FROM cur_lim ORDER BY id FOR UPDATE")
        .await
        .unwrap();
    let e_mem = open_cursor(&mut c, s_big).await.unwrap_err();
    assert_eq!(
        e_mem.0, 1105,
        "F-08: oversized buffered cursor must be rejected with 1105: {e_mem:?}"
    );
    // Connection remains healthy and synced after cursor budget rejection!
    c.ping().await.unwrap();

    // 3b. Verify global buffered cursor cap (`8192` bytes) across multiple connections:
    //     Each `LIMIT 9` buffered cursor holds ~3400 bytes (< 4096 per-conn cap):
    //     conn1 (3400) + conn2 (3400) = 6800 <= 8192 OK; conn3 (+3400 = 10200 > 8192) -> 1105!
    let mut c2 = MiniClient::connect(proxy.addr, "root", "", 0).await.unwrap();
    let mut c3 = MiniClient::connect(proxy.addr, "root", "", 0).await.unwrap();
    let (s_g1, _, _) = c
        .prepare("SELECT id, pad FROM cur_lim ORDER BY id LIMIT 9 FOR UPDATE")
        .await
        .unwrap();
    let (s_g2, _, _) = c2
        .prepare("SELECT id, pad FROM cur_lim ORDER BY id LIMIT 9 FOR UPDATE")
        .await
        .unwrap();
    let (s_g3, _, _) = c3
        .prepare("SELECT id, pad FROM cur_lim ORDER BY id LIMIT 9 FOR UPDATE")
        .await
        .unwrap();
    open_cursor(&mut c, s_g1).await.unwrap();
    open_cursor(&mut c2, s_g2).await.unwrap();
    let e_glob = open_cursor(&mut c3, s_g3).await.unwrap_err();
    assert_eq!(
        e_glob.0, 1105,
        "F-08: global buffered cursor memory cap must reject 3rd conn with 1105: {e_glob:?}"
    );
    // Dropping c2 releases its global buffered cursor budget via RAII so c3 can now succeed!
    drop(c2);
    tokio::time::sleep(Duration::from_millis(100)).await;
    open_cursor(&mut c3, s_g3).await.unwrap();
    drop(c3);

    proxy.shutdown().await;
    primary.shutdown().await;

    // 4. `exec_cursor_open` routing `query_stream` deadlock/tx-aborted errors through `handle_query_err_tx_state`!
    let mock_app = Router::new()
        .route("/v1/auth/me", get(|| async {
            Json(json!({
                "authenticated": false,
                "principal": "anonymous",
                "tenant": "default",
                "role": "read_write",
                "rbac_roles": [],
                "grants": [],
                "is_admin": true
            }))
        }))
        .route("/v1/prepare", post(|| async {
            (StatusCode::CREATED, Json(json!({
                "stmt_id": "",
                "database": "default",
                "param_count": 0,
                "statement_kind": "read_only",
                "created_at_unix": 0,
                "exec_count": 0,
                "columns": [{"name": "id", "type": "INT"}]
            })))
        }))
        .route("/v1/tx/begin", post(|| async {
            Json(json!({
                "tx_id": "mock-tx-1",
                "read_lsn": 1,
                "expires_in_secs": 60,
                "node_role": "primary"
            }))
        }))
        .route("/v1/tx/rollback", post(|| async {
            Json(json!({"rolled_back": true}))
        }))
        .route("/v1/query/stream", post(|| async {
            (
                StatusCode::CONFLICT,
                [("x-simpledb-error-kind", "deadlock")],
                Json(json!({
                    "error": {
                        "code": 1213,
                        "sql_state": "40001",
                        "message": "Deadlock found when trying to get lock",
                        "retryable": true,
                        "kind": "deadlock"
                    }
                })),
            )
                .into_response()
        }))
        .route("/v1/ready", get(|| async { StatusCode::OK }));
    let mock_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_ln.local_addr().unwrap();
    let mock_task = tokio::spawn(async move {
        let _ = axum::serve(mock_ln, mock_app).await;
    });

    let mock_proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: format!("http://{mock_addr}"),
        allow_cleartext_without_tls: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut mc = MiniClient::connect(mock_proxy.addr, "root", "", 0).await.unwrap();
    let (fl_begin, _) = mc.query("BEGIN").await.unwrap();
    assert_ne!(fl_begin & SERVER_STATUS_IN_TRANS, 0);
    let (msid, _, _) = mc.prepare("SELECT id FROM t").await.unwrap();
    mc.seq = 0;
    let mut ex = BytesMut::new();
    ex.put_u8(COM_STMT_EXECUTE);
    ex.put_u32_le(msid);
    ex.put_u8(CURSOR_TYPE_READ_ONLY);
    ex.put_u32_le(1);
    mc.write_pkt(&ex).await;
    let err_rep = mc.read_pkt().await.unwrap();
    assert_eq!(parse_err(&err_rep).0, 1213);

    // After 1213 deadlock on `query_stream`, `SERVER_STATUS_IN_TRANS` MUST be cleared!
    let fl_after = mc.ping().await.unwrap();
    assert_eq!(
        fl_after & SERVER_STATUS_IN_TRANS,
        0,
        "F-08: query_stream deadlock error must clear SERVER_STATUS_IN_TRANS"
    );

    mock_proxy.shutdown().await;
    mock_task.abort();
}
