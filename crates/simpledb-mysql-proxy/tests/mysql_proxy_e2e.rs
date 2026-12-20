use aws_lc_rs::rsa::{OAEP_SHA1_MGF1SHA1, OaepPublicEncryptingKey, PublicEncryptingKey};
use base64::Engine as _;
use bytes::{BufMut, Bytes, BytesMut};
use rustls::ClientConfig;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls_pki_types::pem::PemObject;
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TlsConfig, TxnConfig};
use simpledb_mysql_proxy::auth::{
    AUTH_PLUGIN_CACHING_SHA2, AUTH_PLUGIN_CLEARTEXT, AUTH_PLUGIN_NATIVE,
    compute_caching_sha2_scramble, compute_native_scramble,
};
use simpledb_mysql_proxy::protocol::packet::{
    put_lenenc_bytes, put_lenenc_str, read_lenenc_bytes, read_lenenc_int, read_nul_bytes,
};
use simpledb_mysql_proxy::protocol::{
    CHARSET_UTF8MB4_GENERAL_CI, CLIENT_CONNECT_WITH_DB, CLIENT_DEPRECATE_EOF, CLIENT_LONG_FLAG,
    CLIENT_LONG_PASSWORD, CLIENT_MULTI_RESULTS, CLIENT_MULTI_STATEMENTS, CLIENT_PLUGIN_AUTH,
    CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA, CLIENT_PROTOCOL_41, CLIENT_SECURE_CONNECTION,
    CLIENT_SESSION_TRACK, CLIENT_SSL, CLIENT_TRANSACTIONS, COM_FIELD_LIST, COM_INIT_DB, COM_PING,
    COM_QUERY, COM_QUIT, COM_RESET_CONNECTION, COM_SET_OPTION, COM_STATISTICS, COM_STMT_CLOSE,
    COM_STMT_EXECUTE, COM_STMT_PREPARE, COM_STMT_RESET, COM_STMT_SEND_LONG_DATA, MYSQL_TYPE_BLOB,
    MYSQL_TYPE_DATE, MYSQL_TYPE_DATETIME, MYSQL_TYPE_DOUBLE, MYSQL_TYPE_FLOAT, MYSQL_TYPE_JSON,
    MYSQL_TYPE_LONG, MYSQL_TYPE_LONGLONG, MYSQL_TYPE_NEWDECIMAL, MYSQL_TYPE_NULL, MYSQL_TYPE_SHORT,
    MYSQL_TYPE_TIMESTAMP, MYSQL_TYPE_TINY, MYSQL_TYPE_VAR_STRING, SERVER_MORE_RESULTS_EXISTS,
    SERVER_STATUS_AUTOCOMMIT, SERVER_STATUS_IN_TRANS, UNSIGNED_FLAG,
};
use simpledb_mysql_proxy::{MysqlProxyConfig, StaticUserEntry, start_mysql_proxy};
use simpledb_server::start_primary_node;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

// ============================================================================
// Lightweight MySQL v10 Wire-Protocol Test Client
// ============================================================================

enum ClientStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for ClientStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for ClientStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

#[derive(Debug, Clone)]
struct ConnectOpts {
    user: String,
    password: String,
    database: Option<String>,
    plugin: String,
    deprecate_eof: bool,
    multi_statements: bool,
    tls_ca_pem: Option<String>,
}

impl Default for ConnectOpts {
    fn default() -> Self {
        Self {
            user: "root".into(),
            password: String::new(),
            database: None,
            plugin: AUTH_PLUGIN_CACHING_SHA2.into(),
            deprecate_eof: true,
            multi_statements: false,
            tls_ca_pem: None,
        }
    }
}

#[derive(Debug, Clone)]
struct ColDef {
    name: String,
    field_type: u8,
    flags: u16,
    decimals: u8,
    _default_val: Option<String>,
}

#[derive(Debug, Clone)]
enum QueryOutcome {
    Ok {
        affected_rows: u64,
        last_insert_id: u64,
        status_flags: u16,
    },
    Rows {
        columns: Vec<ColDef>,
        rows: Vec<Vec<Option<Vec<u8>>>>,
        status_flags: u16,
    },
    Err {
        code: u16,
        sql_state: String,
        _message: String,
    },
}

struct TestMysqlClient {
    io: ClientStream,
    seq: u8,
    caps: u32,
    server_version: String,
    conn_id: u32,
}

impl TestMysqlClient {
    async fn connect(addr: SocketAddr, opts: ConnectOpts) -> Result<Self, (u16, String, String)> {
        let tcp = TcpStream::connect(addr).await.expect("tcp connect");
        let mut client = Self {
            io: ClientStream::Plain(tcp),
            seq: 0,
            caps: 0,
            server_version: String::new(),
            conn_id: 0,
        };

        let init = client.read_pkt().await.expect("initial handshake");
        assert_eq!(init[0], 10, "protocol version must be 10");
        let mut pos = 1;
        client.server_version =
            String::from_utf8(read_nul_bytes(&init, &mut pos).unwrap().to_vec()).unwrap();
        client.conn_id = u32::from_le_bytes(init[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let mut nonce = [0u8; 20];
        nonce[..8].copy_from_slice(&init[pos..pos + 8]);
        pos += 9; // + filler
        let cap_lo = u16::from_le_bytes(init[pos..pos + 2].try_into().unwrap());
        pos += 2 + 1 + 2; // cap_lo + charset + status
        let cap_hi = u16::from_le_bytes(init[pos..pos + 2].try_into().unwrap());
        let srv_caps = u32::from(cap_lo) | (u32::from(cap_hi) << 16);
        pos += 2 + 1 + 10; // cap_hi + auth_len + reserved
        nonce[8..20].copy_from_slice(&init[pos..pos + 12]);

        let mut caps = CLIENT_LONG_PASSWORD
            | CLIENT_LONG_FLAG
            | CLIENT_PROTOCOL_41
            | CLIENT_TRANSACTIONS
            | CLIENT_SECURE_CONNECTION
            | CLIENT_MULTI_RESULTS
            | CLIENT_PLUGIN_AUTH
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | CLIENT_SESSION_TRACK;
        if opts.database.is_some() {
            caps |= CLIENT_CONNECT_WITH_DB;
        }
        if opts.deprecate_eof {
            caps |= CLIENT_DEPRECATE_EOF;
        }
        if opts.multi_statements {
            caps |= CLIENT_MULTI_STATEMENTS;
        }
        let use_tls = opts.tls_ca_pem.is_some();
        if use_tls {
            assert!(
                srv_caps & CLIENT_SSL != 0,
                "server did not advertise CLIENT_SSL"
            );
            caps |= CLIENT_SSL;
        }
        client.caps = caps;

        // Upgrade to TLS if requested.
        if let Some(ref ca_path) = opts.tls_ca_pem {
            let mut ssl_req = BytesMut::with_capacity(32);
            ssl_req.put_u32_le(caps);
            ssl_req.put_u32_le(64 * 1024 * 1024);
            ssl_req.put_u8(CHARSET_UTF8MB4_GENERAL_CI as u8);
            ssl_req.put_slice(&[0u8; 23]);
            client.write_pkt(&ssl_req).await;

            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            let mut roots = rustls::RootCertStore::empty();
            for cert in CertificateDer::pem_file_iter(ca_path).unwrap() {
                roots.add(cert.unwrap()).unwrap();
            }
            let tls_cfg = ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let connector = TlsConnector::from(Arc::new(tls_cfg));
            let ClientStream::Plain(tcp) = client.io else {
                unreachable!()
            };
            let tls = connector
                .connect(ServerName::try_from("localhost").unwrap(), tcp)
                .await
                .expect("client TLS handshake");
            client.io = ClientStream::Tls(Box::new(tls));
        }

        let auth_resp = build_auth_response(&opts.plugin, &opts.password, &nonce);

        let mut resp = BytesMut::new();
        resp.put_u32_le(caps);
        resp.put_u32_le(64 * 1024 * 1024);
        resp.put_u8(CHARSET_UTF8MB4_GENERAL_CI as u8);
        resp.put_slice(&[0u8; 23]);
        resp.put_slice(opts.user.as_bytes());
        resp.put_u8(0);
        put_lenenc_bytes(&mut resp, &auth_resp);
        if let Some(ref db) = opts.database {
            resp.put_slice(db.as_bytes());
            resp.put_u8(0);
        }
        resp.put_slice(opts.plugin.as_bytes());
        resp.put_u8(0);
        client.write_pkt(&resp).await;

        let mut cur_nonce = nonce;
        loop {
            let pkt = client.read_pkt().await.expect("auth reply");
            match pkt[0] {
                0x00 => return Ok(client),
                0xFF => return Err(parse_err_pkt(&pkt)),
                0xFE => {
                    // AuthSwitchRequest
                    let mut p = 1;
                    let new_plugin =
                        String::from_utf8(read_nul_bytes(&pkt, &mut p).unwrap().to_vec()).unwrap();
                    let new_nonce_slice = read_nul_bytes(&pkt, &mut p).unwrap();
                    cur_nonce.copy_from_slice(&new_nonce_slice[..20]);
                    let switched = build_auth_response(&new_plugin, &opts.password, &cur_nonce);
                    client.write_pkt(&switched).await;
                }
                0x01 => {
                    if pkt.as_ref() == [0x01, 0x03] {
                        // fast auth ok -> read final OK packet
                        continue;
                    } else if pkt.as_ref() == [0x01, 0x04] {
                        // full authentication
                        if use_tls {
                            let mut pw = opts.password.as_bytes().to_vec();
                            pw.push(0);
                            client.write_pkt(&pw).await;
                        } else {
                            // Request RSA public key
                            client.write_pkt(&[0x02]).await;
                            let pem_pkt = client.read_pkt().await.expect("rsa pubkey");
                            assert_eq!(pem_pkt[0], 0x01);
                            let pem_str = std::str::from_utf8(
                                pem_pkt[1..].strip_suffix(&[0]).unwrap_or(&pem_pkt[1..]),
                            )
                            .unwrap();
                            let encrypted =
                                rsa_encrypt_password(pem_str, &opts.password, &cur_nonce);
                            client.write_pkt(&encrypted).await;
                        }
                    } else {
                        panic!("unexpected 0x01 auth packet: {pkt:?}");
                    }
                }
                other => panic!("unexpected auth packet tag 0x{other:02x}"),
            }
        }
    }

    async fn read_pkt(&mut self) -> std::io::Result<Bytes> {
        let mut hdr = [0u8; 4];
        self.io.read_exact(&mut hdr).await?;
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        self.seq = hdr[3].wrapping_add(1);
        let mut buf = vec![0u8; len];
        if len > 0 {
            self.io.read_exact(&mut buf).await?;
        }
        Ok(Bytes::from(buf))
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
        if len > 0 {
            self.io.write_all(payload).await.unwrap();
        }
        self.io.flush().await.unwrap();
    }

    async fn send_cmd(&mut self, cmd: u8, body: &[u8]) {
        self.seq = 0;
        let mut buf = BytesMut::with_capacity(1 + body.len());
        buf.put_u8(cmd);
        buf.put_slice(body);
        self.write_pkt(&buf).await;
    }

    async fn query_all(&mut self, sql: &str) -> Vec<QueryOutcome> {
        self.send_cmd(COM_QUERY, sql.as_bytes()).await;
        let mut out = Vec::new();
        loop {
            let outcome = self.read_single_result(false).await;
            let more = match &outcome {
                QueryOutcome::Ok { status_flags, .. } | QueryOutcome::Rows { status_flags, .. } => {
                    *status_flags & SERVER_MORE_RESULTS_EXISTS != 0
                }
                QueryOutcome::Err { .. } => false,
            };
            out.push(outcome);
            if !more {
                break;
            }
        }
        out
    }

    async fn query(&mut self, sql: &str) -> QueryOutcome {
        let mut all = self.query_all(sql).await;
        assert_eq!(
            all.len(),
            1,
            "expected 1 result for `{sql}`, got {}",
            all.len()
        );
        all.pop().unwrap()
    }

    async fn read_single_result(&mut self, binary: bool) -> QueryOutcome {
        let first = self.read_pkt().await.expect("result header");
        match first[0] {
            0x00 => {
                let mut pos = 1;
                let affected_rows = read_lenenc_int(&first, &mut pos).unwrap();
                let last_insert_id = read_lenenc_int(&first, &mut pos).unwrap();
                let status_flags = u16::from_le_bytes(first[pos..pos + 2].try_into().unwrap());
                QueryOutcome::Ok {
                    affected_rows,
                    last_insert_id,
                    status_flags,
                }
            }
            0xFF => {
                let (code, sql_state, _message) = parse_err_pkt(&first);
                QueryOutcome::Err {
                    code,
                    sql_state,
                    _message,
                }
            }
            _ => {
                let mut pos = 0;
                let col_count = read_lenenc_int(&first, &mut pos).unwrap() as usize;
                let mut columns = Vec::with_capacity(col_count);
                for _ in 0..col_count {
                    let pkt = self.read_pkt().await.unwrap();
                    columns.push(parse_col_def(&pkt, false));
                }
                if self.caps & CLIENT_DEPRECATE_EOF == 0 {
                    let eof = self.read_pkt().await.unwrap();
                    assert_eq!(eof[0], 0xFE);
                }
                let mut rows = Vec::new();
                let status_flags = loop {
                    let pkt = self.read_pkt().await.unwrap();
                    if pkt[0] == 0xFE && pkt.len() < 9 {
                        break parse_eof_status(&pkt, self.caps & CLIENT_DEPRECATE_EOF != 0);
                    }
                    if pkt[0] == 0xFF {
                        let (code, sql_state, _message) = parse_err_pkt(&pkt);
                        return QueryOutcome::Err {
                            code,
                            sql_state,
                            _message,
                        };
                    }
                    if binary {
                        rows.push(parse_binary_row(&pkt, &columns));
                    } else {
                        rows.push(parse_text_row(&pkt, col_count));
                    }
                };
                QueryOutcome::Rows {
                    columns,
                    rows,
                    status_flags,
                }
            }
        }
    }

    async fn stmt_prepare(&mut self, sql: &str) -> Result<(u32, u16, u16), (u16, String, String)> {
        self.send_cmd(COM_STMT_PREPARE, sql.as_bytes()).await;
        let pkt = self.read_pkt().await.unwrap();
        if pkt[0] == 0xFF {
            return Err(parse_err_pkt(&pkt));
        }
        assert_eq!(pkt[0], 0x00);
        let stmt_id = u32::from_le_bytes(pkt[1..5].try_into().unwrap());
        let num_cols = u16::from_le_bytes(pkt[5..7].try_into().unwrap());
        let num_params = u16::from_le_bytes(pkt[7..9].try_into().unwrap());
        if num_params > 0 {
            for _ in 0..num_params {
                let _ = self.read_pkt().await.unwrap();
            }
            if self.caps & CLIENT_DEPRECATE_EOF == 0 {
                let eof = self.read_pkt().await.unwrap();
                assert_eq!(eof[0], 0xFE);
            }
        }
        if num_cols > 0 {
            for _ in 0..num_cols {
                let _ = self.read_pkt().await.unwrap();
            }
            if self.caps & CLIENT_DEPRECATE_EOF == 0 {
                let eof = self.read_pkt().await.unwrap();
                assert_eq!(eof[0], 0xFE);
            }
        }
        Ok((stmt_id, num_cols, num_params))
    }

    async fn stmt_send_long_data(&mut self, stmt_id: u32, param_id: u16, chunk: &[u8]) {
        let mut buf = BytesMut::with_capacity(6 + chunk.len());
        buf.put_u32_le(stmt_id);
        buf.put_u16_le(param_id);
        buf.put_slice(chunk);
        self.send_cmd(COM_STMT_SEND_LONG_DATA, &buf).await;
    }

    async fn stmt_execute_raw(&mut self, stmt_id: u32, param_payload: &[u8]) -> QueryOutcome {
        let mut buf = BytesMut::with_capacity(9 + param_payload.len());
        buf.put_u32_le(stmt_id);
        buf.put_u8(0); // flags
        buf.put_u32_le(1); // iteration_count
        buf.put_slice(param_payload);
        self.send_cmd(COM_STMT_EXECUTE, &buf).await;
        self.read_single_result(true).await
    }

    async fn stmt_reset(&mut self, stmt_id: u32) -> QueryOutcome {
        self.send_cmd(COM_STMT_RESET, &stmt_id.to_le_bytes()).await;
        self.read_single_result(false).await
    }

    async fn stmt_close(&mut self, stmt_id: u32) {
        self.send_cmd(COM_STMT_CLOSE, &stmt_id.to_le_bytes()).await;
    }

    async fn ping(&mut self) -> QueryOutcome {
        self.send_cmd(COM_PING, &[]).await;
        self.read_single_result(false).await
    }

    async fn init_db(&mut self, db: &str) -> QueryOutcome {
        self.send_cmd(COM_INIT_DB, db.as_bytes()).await;
        self.read_single_result(false).await
    }

    async fn statistics(&mut self) -> String {
        self.send_cmd(COM_STATISTICS, &[]).await;
        let pkt = self.read_pkt().await.unwrap();
        String::from_utf8(pkt.to_vec()).unwrap()
    }

    async fn field_list(&mut self, table: &str, wildcard: &str) -> Vec<ColDef> {
        let mut body = BytesMut::new();
        body.put_slice(table.as_bytes());
        body.put_u8(0);
        body.put_slice(wildcard.as_bytes());
        self.send_cmd(COM_FIELD_LIST, &body).await;
        let mut cols = Vec::new();
        loop {
            let pkt = self.read_pkt().await.unwrap();
            if pkt[0] == 0xFE && pkt.len() < 9 {
                break;
            }
            cols.push(parse_col_def(&pkt, true));
        }
        cols
    }

    async fn set_option(&mut self, opt: u16) {
        self.send_cmd(COM_SET_OPTION, &opt.to_le_bytes()).await;
        let pkt = self.read_pkt().await.unwrap();
        assert_eq!(pkt[0], 0xFE);
    }

    async fn reset_connection(&mut self) -> QueryOutcome {
        self.send_cmd(COM_RESET_CONNECTION, &[]).await;
        self.read_single_result(false).await
    }

    async fn quit(mut self) {
        self.send_cmd(COM_QUIT, &[]).await;
    }
}

fn build_auth_response(plugin: &str, password: &str, nonce: &[u8; 20]) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    match plugin {
        AUTH_PLUGIN_NATIVE => compute_native_scramble(password, nonce).to_vec(),
        AUTH_PLUGIN_CACHING_SHA2 => compute_caching_sha2_scramble(password, nonce).to_vec(),
        AUTH_PLUGIN_CLEARTEXT => {
            let mut v = password.as_bytes().to_vec();
            v.push(0);
            v
        }
        _ => Vec::new(),
    }
}

fn rsa_encrypt_password(pem: &str, password: &str, nonce: &[u8; 20]) -> Vec<u8> {
    let b64: String = pem.lines().filter(|l| !l.starts_with("-----")).collect();
    let der = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .unwrap();
    let pk = OaepPublicEncryptingKey::new(PublicEncryptingKey::from_der(&der).unwrap()).unwrap();
    let mut masked = password.as_bytes().to_vec();
    masked.push(0);
    for (i, b) in masked.iter_mut().enumerate() {
        *b ^= nonce[i % 20];
    }
    let mut ct = vec![0u8; pk.ciphertext_size()];
    pk.encrypt(&OAEP_SHA1_MGF1SHA1, &masked, &mut ct, None)
        .unwrap()
        .to_vec()
}

fn parse_err_pkt(pkt: &[u8]) -> (u16, String, String) {
    let code = u16::from_le_bytes([pkt[1], pkt[2]]);
    let state = std::str::from_utf8(&pkt[4..9])
        .unwrap_or("HY000")
        .to_string();
    let msg = String::from_utf8_lossy(&pkt[9..]).to_string();
    (code, state, msg)
}

fn parse_eof_status(pkt: &[u8], deprecate_eof: bool) -> u16 {
    if deprecate_eof {
        // 0xFE, affected(0x00), last_id(0x00), status_flags(u16), warnings(u16)
        u16::from_le_bytes([pkt[3], pkt[4]])
    } else {
        // 0xFE, warnings(u16), status_flags(u16)
        u16::from_le_bytes([pkt[3], pkt[4]])
    }
}

fn parse_col_def(pkt: &[u8], has_default: bool) -> ColDef {
    let mut pos = 0;
    let _catalog = read_lenenc_bytes(pkt, &mut pos).unwrap();
    let _schema = read_lenenc_bytes(pkt, &mut pos).unwrap();
    let _table = read_lenenc_bytes(pkt, &mut pos).unwrap();
    let _org_table = read_lenenc_bytes(pkt, &mut pos).unwrap();
    let name = String::from_utf8(read_lenenc_bytes(pkt, &mut pos).unwrap().to_vec()).unwrap();
    let _org_name = read_lenenc_bytes(pkt, &mut pos).unwrap();
    let fixed_len = read_lenenc_int(pkt, &mut pos).unwrap() as usize;
    assert_eq!(fixed_len, 0x0C);
    let _charset = u16::from_le_bytes(pkt[pos..pos + 2].try_into().unwrap());
    let _col_len = u32::from_le_bytes(pkt[pos + 2..pos + 6].try_into().unwrap());
    let field_type = pkt[pos + 6];
    let flags = u16::from_le_bytes(pkt[pos + 7..pos + 9].try_into().unwrap());
    let decimals = pkt[pos + 9];
    pos += 12;
    let default_val = if has_default && pos < pkt.len() {
        if pkt[pos] == 0xFB {
            None
        } else {
            Some(String::from_utf8(read_lenenc_bytes(pkt, &mut pos).unwrap().to_vec()).unwrap())
        }
    } else {
        None
    };
    ColDef {
        name,
        field_type,
        flags,
        decimals,
        _default_val: default_val,
    }
}

fn parse_text_row(pkt: &[u8], col_count: usize) -> Vec<Option<Vec<u8>>> {
    let mut pos = 0;
    let mut row = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        if pkt[pos] == 0xFB {
            pos += 1;
            row.push(None);
        } else {
            row.push(Some(read_lenenc_bytes(pkt, &mut pos).unwrap().to_vec()));
        }
    }
    row
}

fn parse_binary_row(pkt: &[u8], cols: &[ColDef]) -> Vec<Option<Vec<u8>>> {
    assert_eq!(pkt[0], 0x00, "binary row must start with 0x00");
    let bitmap_len = (cols.len() + 2).div_ceil(8);
    let bitmap = &pkt[1..1 + bitmap_len];
    let mut pos = 1 + bitmap_len;
    let mut row = Vec::with_capacity(cols.len());
    for (idx, col) in cols.iter().enumerate() {
        let bit = idx + 2;
        if (bitmap[bit / 8] & (1u8 << (bit % 8))) != 0 {
            row.push(None);
            continue;
        }
        let val = match col.field_type {
            MYSQL_TYPE_TINY => {
                let b = pkt[pos..pos + 1].to_vec();
                pos += 1;
                b
            }
            MYSQL_TYPE_SHORT => {
                let b = pkt[pos..pos + 2].to_vec();
                pos += 2;
                b
            }
            MYSQL_TYPE_LONG | MYSQL_TYPE_FLOAT => {
                let b = pkt[pos..pos + 4].to_vec();
                pos += 4;
                b
            }
            MYSQL_TYPE_LONGLONG | MYSQL_TYPE_DOUBLE => {
                let b = pkt[pos..pos + 8].to_vec();
                pos += 8;
                b
            }
            MYSQL_TYPE_DATE | MYSQL_TYPE_DATETIME | MYSQL_TYPE_TIMESTAMP => {
                let len = pkt[pos] as usize;
                let b = pkt[pos..pos + 1 + len].to_vec();
                pos += 1 + len;
                b
            }
            _ => read_lenenc_bytes(pkt, &mut pos).unwrap().to_vec(),
        };
        row.push(Some(val));
    }
    assert_eq!(pos, pkt.len(), "trailing unread bytes in binary row");
    row
}

fn text_str(cell: &Option<Vec<u8>>) -> Option<String> {
    cell.as_ref().map(|b| String::from_utf8(b.clone()).unwrap())
}

/// Generate a test root CA (`CA:TRUE`) and CA-signed end-entity server cert (`CA:FALSE`,
/// `SAN=DNS:localhost,IP:127.0.0.1`) so both `rustls-webpki` and `mysql --ssl-mode=VERIFY_IDENTITY`
/// verify the certificate chain cleanly.
fn generate_test_ca_and_server_tls(dir: &std::path::Path) -> (String, String, String) {
    let ca_key = dir.join("ca.key");
    let ca_crt = dir.join("ca.crt");
    let srv_key = dir.join("server.key");
    let srv_csr = dir.join("server.csr");
    let srv_crt = dir.join("server.crt");
    let ext_file = dir.join("server.ext");

    let run = |args: &[&str]| {
        let out = std::process::Command::new("openssl")
            .args(args)
            .output()
            .expect("run openssl");
        assert!(
            out.status.success(),
            "openssl {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };

    run(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca_crt.to_str().unwrap(),
        "-days",
        "1",
        "-subj",
        "/CN=SimpleDB Test CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
    ]);

    run(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        srv_key.to_str().unwrap(),
        "-out",
        srv_csr.to_str().unwrap(),
        "-subj",
        "/CN=localhost",
    ]);

    std::fs::write(
        &ext_file,
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();

    run(&[
        "x509",
        "-req",
        "-in",
        srv_csr.to_str().unwrap(),
        "-CA",
        ca_crt.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        srv_crt.to_str().unwrap(),
        "-days",
        "1",
        "-extfile",
        ext_file.to_str().unwrap(),
    ]);

    (
        ca_crt.to_string_lossy().into_owned(),
        srv_crt.to_string_lossy().into_owned(),
        srv_key.to_string_lossy().into_owned(),
    )
}

// ============================================================================
// E2E Test Cases
// ============================================================================

#[tokio::test]
async fn e2e_text_protocol_types_crud_and_driver_probes() {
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

    let mut cli = TestMysqlClient::connect(proxy.addr, ConnectOpts::default())
        .await
        .expect("anonymous dev connect");
    assert!(cli.server_version.starts_with("8.4.4-SimpleDB-"));
    assert!(cli.conn_id >= 1);

    // Driver bootstrap probes
    let QueryOutcome::Rows { rows, .. } = cli.query("SELECT @@version_comment LIMIT 1").await
    else {
        panic!("expected rows");
    };
    assert_eq!(
        text_str(&rows[0][0]).as_deref(),
        Some("SimpleDB MySQL-Compatible Proxy")
    );

    let QueryOutcome::Rows { columns, rows, .. } = cli
        .query("/* mysql-connector-j */ SELECT @@session.auto_increment_increment AS aii, @@transaction_isolation AS iso, @@autocommit AS ac, DATABASE() AS db, CONNECTION_ID() AS cid, VERSION() AS ver")
        .await
    else {
        panic!("expected rows");
    };
    assert_eq!(columns.len(), 6);
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("1"));
    assert_eq!(text_str(&rows[0][1]).as_deref(), Some("REPEATABLE-READ"));
    assert_eq!(text_str(&rows[0][2]).as_deref(), Some("1"));
    assert_eq!(text_str(&rows[0][3]).as_deref(), Some("default"));
    assert_eq!(
        text_str(&rows[0][4]).as_deref(),
        Some(cli.conn_id.to_string().as_str())
    );
    assert!(
        text_str(&rows[0][5])
            .unwrap()
            .starts_with("8.4.4-SimpleDB-")
    );

    // SHOW WARNINGS & user vars
    let QueryOutcome::Rows { columns, rows, .. } = cli.query("SHOW WARNINGS").await else {
        panic!("expected SHOW WARNINGS rows");
    };
    assert_eq!(columns.len(), 3);
    assert!(rows.is_empty());

    assert!(matches!(
        cli.query("/*!40101 SET @old_mode = @@sql_mode */, SET NAMES utf8mb4")
            .await,
        QueryOutcome::Err { .. } | QueryOutcome::Ok { .. }
    ));
    assert!(matches!(
        cli.query("SET @old_mode = @@sql_mode").await,
        QueryOutcome::Ok { .. }
    ));
    let QueryOutcome::Rows { rows, .. } = cli.query("SELECT @old_mode").await else {
        panic!("expected user var");
    };
    assert!(
        text_str(&rows[0][0])
            .unwrap()
            .contains("STRICT_TRANS_TABLES")
    );

    // Database creation & USE / COM_INIT_DB
    assert!(matches!(
        cli.query("CREATE DATABASE shop").await,
        QueryOutcome::Ok { .. }
    ));
    assert!(matches!(
        cli.query("USE shop").await,
        QueryOutcome::Ok { .. }
    ));
    let QueryOutcome::Rows { rows, .. } = cli.query("SELECT DATABASE()").await else {
        panic!("expected DATABASE()");
    };
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("shop"));

    assert!(matches!(
        cli.init_db("default").await,
        QueryOutcome::Ok { .. }
    ));
    assert!(matches!(cli.init_db("shop").await, QueryOutcome::Ok { .. }));
    assert!(matches!(
        cli.init_db("does_not_exist").await,
        QueryOutcome::Err { code: 1049, .. }
    ));

    // All MySQL types table
    assert!(matches!(
        cli.query(
            "CREATE TABLE all_types (
                id BIGINT AUTO_INCREMENT PRIMARY KEY,
                b BOOLEAN,
                ti TINYINT,
                si SMALLINT,
                i INT,
                ub BIGINT UNSIGNED,
                f FLOAT,
                d DOUBLE,
                decv DECIMAL(18,4),
                vc VARCHAR(64),
                txt TEXT,
                bl BLOB,
                dt DATE,
                dtm DATETIME(6),
                ts TIMESTAMP,
                js JSON,
                en ENUM('alpha','beta')
            )"
        )
        .await,
        QueryOutcome::Ok { .. }
    ));

    let QueryOutcome::Ok {
        affected_rows,
        last_insert_id,
        ..
    } = cli
        .query(
            "INSERT INTO all_types (b, ti, si, i, ub, f, d, decv, vc, txt, bl, dt, dtm, ts, js, en)
             VALUES (TRUE, -5, 320, 42000, 18446744073709551615, 1.5, 3.25, 12345.6789, 'hello', 'world', X'DEADBEEF', '2026-12-14', '2026-12-14 10:20:30.123456', '2026-12-14 10:20:30', '{\"k\":1}', 'beta')",
        )
        .await
    else {
        panic!("expected insert ok");
    };
    assert_eq!(affected_rows, 1);
    assert_eq!(last_insert_id, 1);

    let QueryOutcome::Rows { rows, .. } = cli.query("SELECT LAST_INSERT_ID(), ROW_COUNT()").await
    else {
        panic!("expected LAST_INSERT_ID/ROW_COUNT");
    };
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("1"));
    assert_eq!(text_str(&rows[0][1]).as_deref(), Some("1"));

    let QueryOutcome::Rows { columns, rows, .. } = cli.query("SELECT * FROM all_types").await
    else {
        panic!("expected SELECT * rows");
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(columns[1].field_type, MYSQL_TYPE_TINY);
    assert_eq!(text_str(&rows[0][1]).as_deref(), Some("1"));
    assert_eq!(columns[5].field_type, MYSQL_TYPE_LONGLONG);
    assert_ne!(columns[5].flags & UNSIGNED_FLAG, 0);
    assert_eq!(
        text_str(&rows[0][5]).as_deref(),
        Some("18446744073709551615")
    );
    assert_eq!(columns[8].field_type, MYSQL_TYPE_NEWDECIMAL);
    assert_eq!(columns[8].decimals, 4);
    assert_eq!(text_str(&rows[0][8]).as_deref(), Some("12345.6789"));
    // BLOB must arrive as raw decoded bytes (not ASCII hex)!
    assert_eq!(columns[11].field_type, MYSQL_TYPE_BLOB);
    assert_eq!(rows[0][11].as_deref(), Some(&[0xDE, 0xAD, 0xBE, 0xEF][..]));
    assert_eq!(columns[12].field_type, MYSQL_TYPE_DATE);
    assert_eq!(text_str(&rows[0][12]).as_deref(), Some("2026-12-14"));
    assert_eq!(columns[13].field_type, MYSQL_TYPE_DATETIME);
    assert_eq!(
        text_str(&rows[0][13]).as_deref(),
        Some("2026-12-14 10:20:30.123456")
    );
    assert_eq!(columns[14].field_type, MYSQL_TYPE_TIMESTAMP);
    assert_eq!(
        text_str(&rows[0][14]).as_deref(),
        Some("2026-12-14 10:20:30")
    );
    assert_eq!(columns[15].field_type, MYSQL_TYPE_JSON);
    assert_eq!(text_str(&rows[0][15]).as_deref(), Some("{\"k\":1}"));
    assert_eq!(text_str(&rows[0][16]).as_deref(), Some("beta"));

    // Duplicate PK -> MySQL 1062 / 23000
    let QueryOutcome::Err {
        code, sql_state, ..
    } = cli
        .query("INSERT INTO all_types (id, vc) VALUES (1, 'dup')")
        .await
    else {
        panic!("expected duplicate key error");
    };
    assert_eq!(code, 1062);
    assert_eq!(sql_state, "23000");

    // COM_FIELD_LIST, COM_PING, COM_STATISTICS
    let fl = cli.field_list("all_types", "%").await;
    assert_eq!(fl.len(), 17);
    assert_eq!(fl[0].name, "id");
    assert!(matches!(cli.ping().await, QueryOutcome::Ok { .. }));
    let stats = cli.statistics().await;
    assert!(stats.contains("Uptime:") && stats.contains("Questions:"));

    cli.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn e2e_binary_prepared_statements_and_long_data() {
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

    // Test both deprecate_eof=true and deprecate_eof=false clients
    for deprecate_eof in [true, false] {
        let mut cli = TestMysqlClient::connect(
            proxy.addr,
            ConnectOpts {
                deprecate_eof,
                ..ConnectOpts::default()
            },
        )
        .await
        .unwrap();

        let tbl = if deprecate_eof { "ps_new" } else { "ps_old" };
        assert!(matches!(
            cli.query(&format!(
                "CREATE TABLE {tbl} (
                    id BIGINT PRIMARY KEY,
                    u BIGINT UNSIGNED,
                    score DOUBLE,
                    amt DECIMAL(12,2),
                    note VARCHAR(64),
                    raw BLOB,
                    d DATE,
                    ts DATETIME(6),
                    opt_col INT
                )"
            ))
            .await,
            QueryOutcome::Ok { .. }
        ));

        let ins_sql = format!(
            "INSERT INTO {tbl} (id, u, score, amt, note, raw, d, ts, opt_col) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
        );
        let (stmt_id, _cols, num_params) = cli.stmt_prepare(&ins_sql).await.unwrap();
        assert_eq!(num_params, 9);

        // Send BLOB via COM_STMT_SEND_LONG_DATA in two chunks (param index 5)
        cli.stmt_send_long_data(stmt_id, 5, &[0x01, 0x02, 0x03])
            .await;
        cli.stmt_send_long_data(stmt_id, 5, &[0x04, 0x05]).await;

        let mut p = BytesMut::new();
        // Null bitmap for 9 params = 2 bytes; param 8 (opt_col) is NULL -> byte 1 bit 0 = 0x01
        p.put_u8(0x00);
        p.put_u8(0x01);
        p.put_u8(1); // new_params_bound_flag = 1
        // 9 param types:
        p.put_slice(&[
            MYSQL_TYPE_LONGLONG,
            0x00,
            MYSQL_TYPE_LONGLONG,
            0x80, // unsigned
            MYSQL_TYPE_DOUBLE,
            0x00,
            MYSQL_TYPE_NEWDECIMAL,
            0x00,
            MYSQL_TYPE_VAR_STRING,
            0x00,
            MYSQL_TYPE_BLOB,
            0x00, // supplied via long_data
            MYSQL_TYPE_DATE,
            0x00,
            MYSQL_TYPE_DATETIME,
            0x00,
            MYSQL_TYPE_NULL,
            0x00,
        ]);
        // Values (skipping param 5 long_data and param 8 NULL):
        p.put_i64_le(100);
        p.put_u64_le(u64::MAX - 7);
        p.put_f64_le(98.5);
        put_lenenc_str(&mut p, "456.78");
        put_lenenc_str(&mut p, "prepared?");
        // param 6: DATE 2026-07-04
        p.put_u8(4);
        p.put_u16_le(2026);
        p.put_u8(7);
        p.put_u8(4);
        // param 7: DATETIME 2026-07-04 15:16:17.654321
        p.put_u8(11);
        p.put_u16_le(2026);
        p.put_u8(7);
        p.put_u8(4);
        p.put_u8(15);
        p.put_u8(16);
        p.put_u8(17);
        p.put_u32_le(654_321);

        let QueryOutcome::Ok { affected_rows, .. } = cli.stmt_execute_raw(stmt_id, &p).await else {
            panic!("expected insert stmt ok");
        };
        assert_eq!(affected_rows, 1);

        // Execute SELECT prepared statement twice: first with new_params_bound_flag=1, then 0.
        let sel_sql =
            format!("SELECT id, u, score, amt, note, raw, d, ts, opt_col FROM {tbl} WHERE id = ?");
        let (sel_id, _, np) = cli.stmt_prepare(&sel_sql).await.unwrap();
        assert_eq!(np, 1);

        let mut sp1 = BytesMut::new();
        sp1.put_u8(0); // null bitmap
        sp1.put_u8(1); // new_params_bound_flag=1
        sp1.put_u8(MYSQL_TYPE_LONGLONG);
        sp1.put_u8(0);
        sp1.put_i64_le(100);

        for flag in [1u8, 0u8] {
            let mut sp = BytesMut::new();
            sp.put_u8(0);
            sp.put_u8(flag);
            if flag == 1 {
                sp.put_u8(MYSQL_TYPE_LONGLONG);
                sp.put_u8(0);
            }
            sp.put_i64_le(100);
            let QueryOutcome::Rows { rows, .. } = cli.stmt_execute_raw(sel_id, &sp).await else {
                panic!("expected binary select rows");
            };
            assert_eq!(rows.len(), 1);
            let r = &rows[0];
            assert_eq!(
                i64::from_le_bytes(r[0].as_ref().unwrap().as_slice().try_into().unwrap()),
                100
            );
            assert_eq!(
                u64::from_le_bytes(r[1].as_ref().unwrap().as_slice().try_into().unwrap()),
                u64::MAX - 7
            );
            assert_eq!(
                f64::from_le_bytes(r[2].as_ref().unwrap().as_slice().try_into().unwrap()),
                98.5
            );
            assert_eq!(text_str(&r[3]).as_deref(), Some("456.78"));
            assert_eq!(text_str(&r[4]).as_deref(), Some("prepared?"));
            assert_eq!(r[5].as_deref(), Some(&[0x01, 0x02, 0x03, 0x04, 0x05][..]));
            // Binary DATE: [4, year_lo, year_hi, 7, 4]
            let dbytes = r[6].as_ref().unwrap();
            assert_eq!(dbytes[0], 4);
            assert_eq!(u16::from_le_bytes([dbytes[1], dbytes[2]]), 2026);
            assert_eq!((dbytes[3], dbytes[4]), (7, 4));
            // Binary DATETIME(6): 11 bytes with micros=654321
            let tbytes = r[7].as_ref().unwrap();
            assert_eq!(tbytes[0], 11);
            assert_eq!(
                u32::from_le_bytes([tbytes[8], tbytes[9], tbytes[10], tbytes[11]]),
                654_321
            );
            // NULL column
            assert!(r[8].is_none());
        }

        // Reset + Close -> execute after close returns 1243
        assert!(matches!(
            cli.stmt_reset(sel_id).await,
            QueryOutcome::Ok { .. }
        ));
        cli.stmt_close(sel_id).await;
        cli.stmt_close(stmt_id).await;
        assert!(matches!(
            cli.stmt_execute_raw(sel_id, &sp1).await,
            QueryOutcome::Err { code: 1243, .. }
        ));

        cli.quit().await;
    }

    proxy.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn e2e_transactions_autocommit_savepoints_and_disconnect_rollback() {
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

    let mut c1 = TestMysqlClient::connect(proxy.addr, ConnectOpts::default())
        .await
        .unwrap();
    let mut c2 = TestMysqlClient::connect(proxy.addr, ConnectOpts::default())
        .await
        .unwrap();

    assert!(matches!(
        c1.query("CREATE TABLE accounts (id INT PRIMARY KEY, bal INT)")
            .await,
        QueryOutcome::Ok { .. }
    ));

    // 1. Explicit BEGIN + ROLLBACK
    let QueryOutcome::Ok { status_flags, .. } = c1.query("BEGIN").await else {
        panic!("BEGIN failed");
    };
    assert_ne!(status_flags & SERVER_STATUS_IN_TRANS, 0);
    assert!(matches!(
        c1.query("INSERT INTO accounts VALUES (1, 100)").await,
        QueryOutcome::Ok { .. }
    ));
    // Invisible on c2
    let QueryOutcome::Rows { rows, .. } = c2.query("SELECT COUNT(*) FROM accounts").await else {
        panic!("c2 count failed");
    };
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("0"));
    let QueryOutcome::Ok { status_flags, .. } = c1.query("ROLLBACK").await else {
        panic!("ROLLBACK failed");
    };
    assert_eq!(status_flags & SERVER_STATUS_IN_TRANS, 0);

    // 2. SAVEPOINT + ROLLBACK TO SAVEPOINT + COMMIT
    assert!(matches!(
        c1.query("START TRANSACTION").await,
        QueryOutcome::Ok { .. }
    ));
    assert!(matches!(
        c1.query("INSERT INTO accounts VALUES (1, 100)").await,
        QueryOutcome::Ok { .. }
    ));
    assert!(matches!(
        c1.query("SAVEPOINT sp1").await,
        QueryOutcome::Ok { .. }
    ));
    assert!(matches!(
        c1.query("INSERT INTO accounts VALUES (2, 200)").await,
        QueryOutcome::Ok { .. }
    ));
    assert!(matches!(
        c1.query("ROLLBACK TO SAVEPOINT sp1").await,
        QueryOutcome::Ok { .. }
    ));
    assert!(matches!(c1.query("COMMIT").await, QueryOutcome::Ok { .. }));

    let QueryOutcome::Rows { rows, .. } =
        c2.query("SELECT id, bal FROM accounts ORDER BY id").await
    else {
        panic!("select after commit failed");
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("1"));

    // 3. SET autocommit = 0 -> implicit tx -> SET autocommit = 1 (implicit commit)
    let QueryOutcome::Ok { status_flags, .. } = c1.query("SET autocommit = 0").await else {
        panic!("SET autocommit=0 failed");
    };
    assert_eq!(status_flags & SERVER_STATUS_AUTOCOMMIT, 0);
    assert!(matches!(
        c1.query("INSERT INTO accounts VALUES (3, 300)").await,
        QueryOutcome::Ok { .. }
    ));
    // Still uncommitted on c2
    let QueryOutcome::Rows { rows, .. } = c2.query("SELECT COUNT(*) FROM accounts").await else {
        panic!("count failed");
    };
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("1"));
    // Enabling autocommit commits implicitly
    let QueryOutcome::Ok { status_flags, .. } = c1.query("SET autocommit = 1").await else {
        panic!("SET autocommit=1 failed");
    };
    assert_ne!(status_flags & SERVER_STATUS_AUTOCOMMIT, 0);
    assert_eq!(status_flags & SERVER_STATUS_IN_TRANS, 0);
    let QueryOutcome::Rows { rows, .. } = c2.query("SELECT COUNT(*) FROM accounts").await else {
        panic!("count failed");
    };
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("2"));

    // 4. START TRANSACTION READ ONLY rejects writes
    assert!(matches!(
        c1.query("START TRANSACTION READ ONLY").await,
        QueryOutcome::Ok { .. }
    ));
    assert!(matches!(
        c1.query("INSERT INTO accounts VALUES (4, 400)").await,
        QueryOutcome::Err { code: 1290, .. }
    ));
    assert!(matches!(
        c1.query("ROLLBACK").await,
        QueryOutcome::Ok { .. }
    ));

    // 5. COM_RESET_CONNECTION rolls back active tx and resets autocommit=1
    assert!(matches!(
        c1.query("SET autocommit = 0").await,
        QueryOutcome::Ok { .. }
    ));
    assert!(matches!(
        c1.query("INSERT INTO accounts VALUES (5, 500)").await,
        QueryOutcome::Ok { .. }
    ));
    assert!(matches!(
        c1.reset_connection().await,
        QueryOutcome::Ok { .. }
    ));
    let QueryOutcome::Rows { rows, .. } = c2.query("SELECT COUNT(*) FROM accounts").await else {
        panic!("count failed");
    };
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("2"));

    // 6. Abrupt disconnect auto-rolls-back uncommitted tx
    {
        let mut c3 = TestMysqlClient::connect(proxy.addr, ConnectOpts::default())
            .await
            .unwrap();
        assert!(matches!(c3.query("BEGIN").await, QueryOutcome::Ok { .. }));
        assert!(matches!(
            c3.query("INSERT INTO accounts VALUES (99, 999)").await,
            QueryOutcome::Ok { .. }
        ));
        // Drop c3 without COMMIT/ROLLBACK/QUIT
    }
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert_eq!(
        proxy
            .metrics
            .active_transactions
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    let QueryOutcome::Rows { rows, .. } = c2.query("SELECT COUNT(*) FROM accounts").await else {
        panic!("count failed");
    };
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("2"));

    c1.quit().await;
    c2.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn e2e_multi_statements_and_multi_results() {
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

    // Multi-statement rejected when CLIENT_MULTI_STATEMENTS is OFF
    let mut cli = TestMysqlClient::connect(
        proxy.addr,
        ConnectOpts {
            multi_statements: false,
            ..ConnectOpts::default()
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        cli.query("SELECT 1; SELECT 2").await,
        QueryOutcome::Err { code: 1064, .. }
    ));

    // Enable dynamically via COM_SET_OPTION(0)
    cli.set_option(0).await;
    assert!(matches!(
        cli.query("CREATE TABLE ms (id INT PRIMARY KEY, v VARCHAR(16))")
            .await,
        QueryOutcome::Ok { .. }
    ));

    let results = cli
        .query_all("BEGIN; INSERT INTO ms VALUES (1, 'a'); INSERT INTO ms VALUES (2, 'b'); SELECT id, v FROM ms ORDER BY id; COMMIT;")
        .await;
    assert_eq!(results.len(), 5);
    assert!(matches!(results[0], QueryOutcome::Ok { .. }));
    assert!(matches!(
        results[1],
        QueryOutcome::Ok {
            affected_rows: 1,
            ..
        }
    ));
    assert!(matches!(
        results[2],
        QueryOutcome::Ok {
            affected_rows: 1,
            ..
        }
    ));
    let QueryOutcome::Rows { ref rows, .. } = results[3] else {
        panic!("expected SELECT result at index 3");
    };
    assert_eq!(rows.len(), 2);
    assert_eq!(text_str(&rows[1][1]).as_deref(), Some("b"));
    assert!(matches!(results[4], QueryOutcome::Ok { .. }));

    cli.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn e2e_auth_passthrough_tls_rsa_oaep_and_static_users() {
    let tmp = tempfile::tempdir().unwrap();
    let (ca_path, cert_path, key_path) = generate_test_ca_and_server_tls(tmp.path());

    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig::default(),
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: true,
            admin_token: Some("adm_secret".into()),
        },
    )
    .await
    .unwrap();

    // Provision tenant `acme` with RW and RO API keys via SimpleDB HTTP admin API.
    let http = reqwest::Client::new();
    let create_resp: serde_json::Value = http
        .post(format!("{}/v1/admin/tenants", primary.url()))
        .header("authorization", "Bearer adm_secret")
        .json(&serde_json::json!({ "slug": "acme" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rw_key = create_resp["initial_api_key"].as_str().unwrap().to_string();

    let ro_resp: serde_json::Value = http
        .post(format!("{}/v1/admin/tenants/acme/keys", primary.url()))
        .header("authorization", "Bearer adm_secret")
        .json(&serde_json::json!({ "role": "read_only" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ro_key = ro_resp["api_key"].as_str().unwrap().to_string();

    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        tls: Some(TlsConfig {
            cert_path: cert_path.clone(),
            key_path: key_path.clone(),
            client_ca_path: None,
        }),
        static_users: vec![StaticUserEntry {
            username: "legacy_app".into(),
            password: "legacy_password_123".into(),
            tenant: "acme".into(),
            api_key: Some(rw_key.clone()),
            default_database: None,
            read_preference: None,
        }],
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    // 1. Passthrough caching_sha2_password over non-TLS RSA-OAEP
    let mut cli_rsa = TestMysqlClient::connect(
        proxy.addr,
        ConnectOpts {
            user: "acme".into(),
            password: rw_key.clone(),
            plugin: AUTH_PLUGIN_CACHING_SHA2.into(),
            ..ConnectOpts::default()
        },
    )
    .await
    .expect("caching_sha2 RSA-OAEP login");
    assert!(matches!(
        cli_rsa
            .query("CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(32))")
            .await,
        QueryOutcome::Ok { .. }
    ));
    assert!(matches!(
        cli_rsa
            .query("INSERT INTO items VALUES (1, 'rsa_ok')")
            .await,
        QueryOutcome::Ok { .. }
    ));
    cli_rsa.quit().await;

    // 2. Passthrough caching_sha2_password over TLS (SSLRequest)
    let mut cli_tls = TestMysqlClient::connect(
        proxy.addr,
        ConnectOpts {
            user: "acme".into(),
            password: rw_key.clone(),
            plugin: AUTH_PLUGIN_CACHING_SHA2.into(),
            tls_ca_pem: Some(ca_path.clone()),
            ..ConnectOpts::default()
        },
    )
    .await
    .expect("caching_sha2 over TLS login");
    let QueryOutcome::Rows { rows, .. } =
        cli_tls.query("SELECT name FROM items WHERE id = 1").await
    else {
        panic!("select over TLS failed");
    };
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("rsa_ok"));
    cli_tls.quit().await;

    // 3. Passthrough mysql_clear_password over TLS
    let mut cli_clear = TestMysqlClient::connect(
        proxy.addr,
        ConnectOpts {
            user: "acme".into(),
            password: ro_key.clone(),
            plugin: AUTH_PLUGIN_CLEARTEXT.into(),
            tls_ca_pem: Some(ca_path.clone()),
            ..ConnectOpts::default()
        },
    )
    .await
    .expect("mysql_clear_password over TLS login");
    // RO API key can read, cannot write
    assert!(matches!(
        cli_clear.query("SELECT * FROM items").await,
        QueryOutcome::Rows { .. }
    ));
    assert!(matches!(
        cli_clear.query("INSERT INTO items VALUES (2, 'no')").await,
        QueryOutcome::Err {
            code: 1044 | 1290,
            ..
        }
    ));
    cli_clear.quit().await;

    // 4. Passthrough mysql_native_password switches to caching_sha2_password via AuthSwitchRequest
    let mut cli_switch = TestMysqlClient::connect(
        proxy.addr,
        ConnectOpts {
            user: "acme".into(),
            password: rw_key.clone(),
            plugin: AUTH_PLUGIN_NATIVE.into(),
            ..ConnectOpts::default()
        },
    )
    .await
    .expect("AuthSwitchRequest to caching_sha2");
    assert!(matches!(cli_switch.ping().await, QueryOutcome::Ok { .. }));
    cli_switch.quit().await;

    // 5. Wrong password rejected with 1045
    let err = TestMysqlClient::connect(
        proxy.addr,
        ConnectOpts {
            user: "acme".into(),
            password: "smdb_rw_wrong".into(),
            ..ConnectOpts::default()
        },
    )
    .await
    .err()
    .expect("wrong password must fail");
    assert_eq!(err.0, 1045);

    // 6. Static user via mysql_native_password AND caching_sha2_password fast-auth
    for plugin in [AUTH_PLUGIN_NATIVE, AUTH_PLUGIN_CACHING_SHA2] {
        let mut cli_static = TestMysqlClient::connect(
            proxy.addr,
            ConnectOpts {
                user: "legacy_app".into(),
                password: "legacy_password_123".into(),
                plugin: plugin.into(),
                ..ConnectOpts::default()
            },
        )
        .await
        .expect("static user login");
        let QueryOutcome::Rows { rows, .. } = cli_static.query("SELECT COUNT(*) FROM items").await
        else {
            panic!("static user select failed");
        };
        assert_eq!(text_str(&rows[0][0]).as_deref(), Some("1"));
        cli_static.quit().await;
    }

    // 7. require_tls rejects plaintext client
    let proxy_tls_only = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary.url(),
        tls: Some(TlsConfig {
            cert_path: cert_path.clone(),
            key_path: key_path.clone(),
            client_ca_path: None,
        }),
        require_tls: true,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();
    let plain_err = TestMysqlClient::connect(
        proxy_tls_only.addr,
        ConnectOpts {
            user: "acme".into(),
            password: rw_key.clone(),
            ..ConnectOpts::default()
        },
    )
    .await
    .err()
    .expect("plaintext must be rejected when require_tls=true");
    assert_eq!(plain_err.0, 1045);

    proxy_tls_only.shutdown().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn e2e_ryw_sessions_and_admin_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into_owned(),
        },
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };

    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        scfg,
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();

    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        admin_listen: Some("127.0.0.1:0".parse().unwrap()),
        upstream_url: primary.url(),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut c1 = TestMysqlClient::connect(proxy.addr, ConnectOpts::default())
        .await
        .unwrap();
    let mut c2 = TestMysqlClient::connect(proxy.addr, ConnectOpts::default())
        .await
        .unwrap();

    // Write + immediate read on same connection verifies causal RYW (X-DB-Min-LSN)
    assert!(matches!(
        c1.query("CREATE TABLE kv (k INT PRIMARY KEY, v VARCHAR(32))")
            .await,
        QueryOutcome::Ok { .. }
    ));
    for i in 1..=10 {
        assert!(matches!(
            c1.query(&format!("INSERT INTO kv VALUES ({i}, 'val_{i}')"))
                .await,
            QueryOutcome::Ok { .. }
        ));
        let QueryOutcome::Rows { rows, .. } =
            c1.query(&format!("SELECT v FROM kv WHERE k = {i}")).await
        else {
            panic!("RYW select failed");
        };
        assert_eq!(
            text_str(&rows[0][0]).as_deref(),
            Some(format!("val_{i}").as_str())
        );
    }

    // Lazy /v1/sessions lifecycle: GET_LOCK held by c1 blocks c2, released automatically on c1 disconnect
    let QueryOutcome::Rows { rows, .. } = c1.query("SELECT GET_LOCK('deploy_lock', 0)").await
    else {
        panic!("GET_LOCK failed");
    };
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("1"));

    let QueryOutcome::Rows { rows, .. } = c2.query("SELECT GET_LOCK('deploy_lock', 0)").await
    else {
        panic!("GET_LOCK on c2 failed");
    };
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("0"));

    // Disconnect c1 -> proxy closes upstream SQL session -> c2 acquires lock!
    c1.quit().await;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let QueryOutcome::Rows { rows, .. } = c2.query("SELECT GET_LOCK('deploy_lock', 0)").await
    else {
        panic!("GET_LOCK on c2 after c1 quit failed");
    };
    assert_eq!(text_str(&rows[0][0]).as_deref(), Some("1"));

    // Admin HTTP /health, /ready, /metrics
    let adm = proxy.admin_addr.expect("admin addr");
    let http = reqwest::Client::new();
    let health: serde_json::Value = http
        .get(format!("http://{adm}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");

    let ready = http
        .get(format!("http://{adm}/ready"))
        .send()
        .await
        .unwrap();
    assert_eq!(ready.status(), 200);

    let metrics_txt = http
        .get(format!("http://{adm}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_txt.contains("simpledb_mysql_proxy_connections_total"));
    assert!(
        metrics_txt.contains("simpledb_mysql_proxy_queries_total{protocol=\"text\",status=\"ok\"}")
    );

    c2.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn e2e_real_mysql_cli_interoperability() {
    // Skip gracefully only if `mysql` CLI is not installed in the host/VM environment.
    if std::process::Command::new("mysql")
        .arg("--version")
        .output()
        .is_err()
    {
        return;
    }

    let tmp = tempfile::tempdir().unwrap();
    let (ca_path, cert_path, key_path) = generate_test_ca_and_server_tls(tmp.path());

    // 1. Anonymous dev mode with real `mysql` CLI
    let primary_dev = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig::default(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let proxy_dev = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary_dev.url(),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let port = proxy_dev.addr.port().to_string();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new("mysql")
            .args([
                "-h",
                "127.0.0.1",
                "-P",
                &port,
                "-u",
                "root",
                "--protocol=TCP",
                "-N",
                "-B",
                "-e",
                "CREATE TABLE cli_t (id INT PRIMARY KEY, msg VARCHAR(32)); BEGIN; INSERT INTO cli_t VALUES (1, 'hello_mysql_cli'); COMMIT; SELECT id, msg FROM cli_t;",
            ])
            .output()
            .expect("run mysql cli")
    })
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "mysql CLI dev mode failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "1\thello_mysql_cli"
    );
    proxy_dev.shutdown().await;
    primary_dev.shutdown().await;

    // 2. Authenticated tenant over TLS AND non-TLS RSA-OAEP with real `mysql` CLI
    let primary_auth = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig::default(),
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: true,
            admin_token: Some("adm_cli".into()),
        },
    )
    .await
    .unwrap();
    let http = reqwest::Client::new();
    let created: serde_json::Value = http
        .post(format!("{}/v1/admin/tenants", primary_auth.url()))
        .header("authorization", "Bearer adm_cli")
        .json(&serde_json::json!({ "slug": "acme" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let api_key = created["initial_api_key"].as_str().unwrap().to_string();

    let proxy_auth = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstream_url: primary_auth.url(),
        tls: Some(TlsConfig {
            cert_path: cert_path.clone(),
            key_path: key_path.clone(),
            client_ca_path: None,
        }),
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    // 2a. Non-TLS RSA-OAEP (`--ssl-mode=DISABLED --get-server-public-key`)
    let port_auth = proxy_auth.addr.port().to_string();
    let key_clone = api_key.clone();
    let out_rsa = tokio::task::spawn_blocking(move || {
        std::process::Command::new("mysql")
            .env("MYSQL_PWD", &key_clone)
            .args([
                "-h",
                "127.0.0.1",
                "-P",
                &port_auth,
                "-u",
                "acme",
                "--protocol=TCP",
                "--ssl-mode=DISABLED",
                "--get-server-public-key",
                "-N",
                "-B",
                "-e",
                "CREATE TABLE sec (id INT PRIMARY KEY, v VARCHAR(32)); INSERT INTO sec VALUES (7, 'rsa_cli_ok'); SELECT v FROM sec WHERE id = 7;",
            ])
            .output()
            .expect("run mysql cli rsa")
    })
    .await
    .unwrap();
    assert!(
        out_rsa.status.success(),
        "mysql CLI RSA-OAEP failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out_rsa.stdout),
        String::from_utf8_lossy(&out_rsa.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out_rsa.stdout).trim(),
        "rsa_cli_ok"
    );

    // 2b. TLS with full certificate identity verification (`--ssl-mode=VERIFY_IDENTITY --ssl-ca=...`)
    let port_tls = proxy_auth.addr.port().to_string();
    let key_clone2 = api_key.clone();
    let ca_clone = ca_path.clone();
    let out_tls = tokio::task::spawn_blocking(move || {
        std::process::Command::new("mysql")
            .env("MYSQL_PWD", &key_clone2)
            .args([
                "-h",
                "127.0.0.1",
                "-P",
                &port_tls,
                "-u",
                "acme",
                "--protocol=TCP",
                "--ssl-mode=VERIFY_IDENTITY",
                &format!("--ssl-ca={ca_clone}"),
                "-N",
                "-B",
                "-e",
                "SELECT id, v FROM sec WHERE id = 7;",
            ])
            .output()
            .expect("run mysql cli tls")
    })
    .await
    .unwrap();
    assert!(
        out_tls.status.success(),
        "mysql CLI TLS failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out_tls.stdout),
        String::from_utf8_lossy(&out_tls.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out_tls.stdout).trim(),
        "7\trsa_cli_ok"
    );

    proxy_auth.shutdown().await;
    primary_auth.shutdown().await;
}

#[tokio::test]
async fn e2e_observability_tracing_slow_queries_and_metrics() {
    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::routing::post;
    use axum::{Json, Router};
    use simpledb_common::config::OtelConfig;
    use simpledb_server::{ServerOptions, start_primary_node_with_options};
    use tokio::sync::Mutex;

    let spans_store: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/v1/traces",
            post(
                |State(st): State<Arc<Mutex<Vec<serde_json::Value>>>>,
                 Json(v): Json<serde_json::Value>| async move {
                    if let Some(rs) = v["resourceSpans"].as_array() {
                        let mut g = st.lock().await;
                        for r in rs {
                            if let Some(ss) = r["scopeSpans"].as_array() {
                                for s in ss {
                                    if let Some(arr) = s["spans"].as_array() {
                                        for sp in arr {
                                            g.push(sp.clone());
                                        }
                                    }
                                }
                            }
                        }
                    }
                    StatusCode::OK
                },
            ),
        )
        .with_state(spans_store.clone());
    let collector_ln = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let collector_url = format!("http://{}", collector_ln.local_addr().unwrap());
    let collector_task = tokio::spawn(async move {
        let _ = axum::serve(collector_ln, app).await;
    });

    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into_owned(),
        },
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        scfg,
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions {
            otel: Some(OtelConfig {
                otlp_traces_endpoint: Some(collector_url.clone()),
                service_name: "simpledb-primary-test".into(),
                flush_interval_ms: 80,
                ..OtelConfig::default()
            }),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();

    let proxy = start_mysql_proxy(MysqlProxyConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        admin_listen: Some("127.0.0.1:0".parse().unwrap()),
        upstream_url: primary.url(),
        slow_query_threshold_ms: 0,
        otlp_traces_endpoint: Some(collector_url.clone()),
        otel_service_name: "simpledb-mysql-proxy-test".into(),
        otel_sample_ratio: 1.0,
        ..MysqlProxyConfig::default()
    })
    .await
    .unwrap();

    let mut cli = TestMysqlClient::connect(proxy.addr, ConnectOpts::default())
        .await
        .unwrap();

    let tid = "4bf92f3577b34da6a3ce929d0e0e4736";
    let parent_span = "00f067aa0ba902b7";
    let sql = format!(
        "/* traceparent='00-{tid}-{parent_span}-01' */ CREATE TABLE trace_tbl (id INT PRIMARY KEY, v VARCHAR(16))"
    );
    assert!(matches!(cli.query(&sql).await, QueryOutcome::Ok { .. }));

    let tid2 = "5bf92f3577b34da6a3ce929d0e0e4737";
    let parent2 = "11f067aa0ba902b8";
    let sql2 = format!(
        "/* traceparent='00-{tid2}-{parent2}-01' */ INSERT INTO trace_tbl VALUES (1, 'ok')"
    );
    assert!(matches!(cli.query(&sql2).await, QueryOutcome::Ok { .. }));

    // Trigger a failing query with sqlcommenter traceparent and verify error.message on OTLP error span
    let tid_err = "6bf92f3577b34da6a3ce929d0e0e4738";
    let parent_err = "22f067aa0ba902b9";
    let sql_err = format!(
        "/* traceparent='00-{tid_err}-{parent_err}-01' */ SELECT * FROM no_such_proxy_obs_tbl"
    );
    assert!(matches!(cli.query(&sql_err).await, QueryOutcome::Err { .. }));

    // COM_STATISTICS must report real slow query count (not hardcoded 0!)
    let stats = cli.statistics().await;
    assert!(
        stats.contains("Slow queries: ") && !stats.contains("Slow queries: 0  "),
        "expected non-zero slow queries in COM_STATISTICS, got: {stats}"
    );

    // Wait for OTLP background batches to flush (200ms proxy / 80ms primary)
    tokio::time::sleep(std::time::Duration::from_millis(550)).await;

    let spans = spans_store.lock().await;
    let proxy_sp = spans
        .iter()
        .find(|s| s["traceId"] == tid2 && s["name"] == "mysql.query")
        .unwrap_or_else(|| panic!("missing mysql.query span for {tid2}; got spans: {spans:?}"));
    assert_eq!(
        proxy_sp["parentSpanId"], parent2,
        "mysql.query span must link to sqlcommenter parent span"
    );
    let proxy_span_id = proxy_sp["spanId"].as_str().unwrap();

    let upstream_sp = spans
        .iter()
        .find(|s| s["traceId"] == tid2 && s["name"] == "simpledb.query")
        .unwrap_or_else(|| {
            panic!("missing upstream simpledb.query span for {tid2}; got spans: {spans:?}")
        });
    assert_eq!(
        upstream_sp["parentSpanId"], proxy_span_id,
        "upstream simpledb.query span must link directly to mysql.query span"
    );

    let err_sp = spans
        .iter()
        .find(|s| s["traceId"] == tid_err && s["name"] == "mysql.query")
        .unwrap_or_else(|| panic!("missing error mysql.query span for {tid_err}; got spans: {spans:?}"));
    assert_eq!(err_sp["status"]["code"], 2, "failed mysql.query span must have ERROR status code 2");
    let has_err_msg = err_sp["attributes"]
        .as_array()
        .is_some_and(|a| a.iter().any(|kv| kv["key"] == "error.message" && kv["value"]["stringValue"].as_str().is_some_and(|s| !s.is_empty())));
    assert!(has_err_msg, "failed mysql.query span must carry non-empty error.message attribute: {err_sp:?}");
    drop(spans);

    // Check upgraded Prometheus /metrics output from MySQL proxy
    let adm = proxy.admin_addr.unwrap();
    let metrics_text = reqwest::Client::new()
        .get(format!("http://{adm}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_text.contains("# HELP simpledb_mysql_proxy_queries_total "));
    assert!(metrics_text.contains("# TYPE simpledb_mysql_proxy_queries_total counter"));
    assert!(metrics_text.contains("simpledb_mysql_proxy_query_duration_seconds_bucket{"));
    assert!(metrics_text.contains("simpledb_mysql_proxy_upstream_duration_seconds_bucket{"));
    assert!(metrics_text.contains("simpledb_mysql_proxy_slow_queries_total "));
    assert!(metrics_text.contains("simpledb_mysql_proxy_otel_spans_exported_total "));

    // Verify active_sessions gauge does NOT leak after disconnect (open session via GET_LOCK, quit, scrape)
    assert!(matches!(
        cli.query("SELECT GET_LOCK('obs_sess_leak_chk', 0)").await,
        QueryOutcome::Rows { .. }
    ));
    cli.quit().await;
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    let m_after_quit = reqwest::Client::new()
        .get(format!("http://{adm}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        m_after_quit.contains("simpledb_mysql_proxy_active_sessions 0\n"),
        "active_sessions gauge leaked after clean disconnect:\n{m_after_quit}"
    );
    // Strict non-interleaving Prometheus exposition format check on proxy /metrics
    let mut closed = std::collections::HashSet::<String>::new();
    let mut cur: Option<String> = None;
    for line in m_after_quit.lines().map(str::trim).filter(|l| !l.is_empty()) {
        if let Some(rest) = line.strip_prefix("# HELP ").or_else(|| line.strip_prefix("# TYPE ")) {
            let fam = rest.split_whitespace().next().unwrap().to_owned();
            if cur.as_deref() != Some(fam.as_str()) {
                if let Some(prev) = cur.take() {
                    closed.insert(prev);
                }
                assert!(!closed.contains(&fam), "interleaved proxy metric family '{fam}'");
                cur = Some(fam);
            }
        } else if !line.starts_with('#') {
            let m = line.split(|c: char| c == '{' || c.is_ascii_whitespace()).next().unwrap();
            let c = cur.as_deref().unwrap();
            assert!(
                m == c || m.strip_prefix(c).is_some_and(|s| matches!(s, "_bucket" | "_sum" | "_count")),
                "interleaved proxy sample '{m}' inside '{c}'"
            );
        }
    }

    proxy.shutdown().await;
    primary.shutdown().await;
    collector_task.abort();
}
