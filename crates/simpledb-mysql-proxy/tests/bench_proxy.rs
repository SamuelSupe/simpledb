use bytes::{BufMut, BytesMut};
use simpledb_common::config::{AuthConfig, StorageConfig, TxnConfig};
use simpledb_common::{ColumnMeta, Datum};
use simpledb_mysql_proxy::interceptor::classify_statement;
use simpledb_mysql_proxy::protocol::packet::{
    PacketIo, put_lenenc_bytes, read_lenenc_int, read_nul_bytes,
};
use simpledb_mysql_proxy::protocol::resultset::{write_binary_resultset, write_text_resultset};
use simpledb_mysql_proxy::protocol::{
    CHARSET_UTF8MB4_GENERAL_CI, CLIENT_DEPRECATE_EOF, CLIENT_LONG_FLAG, CLIENT_LONG_PASSWORD,
    CLIENT_MULTI_RESULTS, CLIENT_MULTI_STATEMENTS, CLIENT_PLUGIN_AUTH,
    CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA, CLIENT_PROTOCOL_41, CLIENT_SECURE_CONNECTION,
    CLIENT_TRANSACTIONS, COM_QUERY, COM_QUIT, COM_STMT_EXECUTE, COM_STMT_PREPARE,
    MYSQL_TYPE_LONGLONG, SERVER_MORE_RESULTS_EXISTS,
};
use simpledb_mysql_proxy::upstream::UpstreamQueryResult;
use simpledb_mysql_proxy::{MysqlProxyConfig, start_mysql_proxy};
use simpledb_server::start_primary_node;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;

struct SinkIo(usize);
impl AsyncRead for SinkIo {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
impl AsyncWrite for SinkIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.0 += buf.len();
        Poll::Ready(Ok(buf.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

struct FastClient {
    io: TcpStream,
    buf: BytesMut,
    seq: u8,
}

impl FastClient {
    async fn connect(addr: SocketAddr) -> Self {
        let tcp = TcpStream::connect(addr).await.unwrap();
        tcp.set_nodelay(true).unwrap();
        let mut c = Self {
            io: tcp,
            buf: BytesMut::with_capacity(64 * 1024),
            seq: 0,
        };
        let _init = c.read_pkt().await;
        let caps = CLIENT_LONG_PASSWORD
            | CLIENT_LONG_FLAG
            | CLIENT_PROTOCOL_41
            | CLIENT_TRANSACTIONS
            | CLIENT_SECURE_CONNECTION
            | CLIENT_MULTI_STATEMENTS
            | CLIENT_MULTI_RESULTS
            | CLIENT_PLUGIN_AUTH
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | CLIENT_DEPRECATE_EOF;
        let mut resp = BytesMut::new();
        resp.put_u32_le(caps);
        resp.put_u32_le(64 * 1024 * 1024);
        resp.put_u8(CHARSET_UTF8MB4_GENERAL_CI as u8);
        resp.put_slice(&[0u8; 23]);
        resp.put_slice(b"root\0");
        put_lenenc_bytes(&mut resp, &[]);
        resp.put_slice(b"caching_sha2_password\0");
        c.write_pkt(&resp).await;
        let ok = c.read_pkt().await;
        assert_eq!(ok[0], 0x00, "login failed: {ok:?}");
        c
    }

    async fn read_pkt(&mut self) -> Vec<u8> {
        while self.buf.len() < 4 {
            let n = self.io.read_buf(&mut self.buf).await.unwrap();
            assert!(n > 0, "unexpected EOF");
        }
        let len =
            (self.buf[0] as usize) | ((self.buf[1] as usize) << 8) | ((self.buf[2] as usize) << 16);
        self.seq = self.buf[3].wrapping_add(1);
        while self.buf.len() < 4 + len {
            let n = self.io.read_buf(&mut self.buf).await.unwrap();
            assert!(n > 0, "unexpected EOF in body");
        }
        let frame = self.buf.split_to(4 + len);
        frame[4..].to_vec()
    }

    async fn write_pkt(&mut self, payload: &[u8]) {
        let len = payload.len();
        let mut frame = BytesMut::with_capacity(4 + len);
        frame.put_u8((len & 0xFF) as u8);
        frame.put_u8(((len >> 8) & 0xFF) as u8);
        frame.put_u8(((len >> 16) & 0xFF) as u8);
        frame.put_u8(self.seq);
        self.seq = self.seq.wrapping_add(1);
        frame.put_slice(payload);
        self.io.write_all(&frame).await.unwrap();
    }

    async fn query_drain(&mut self, sql: &str) -> usize {
        self.seq = 0;
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(COM_QUERY);
        cmd.extend_from_slice(sql.as_bytes());
        self.write_pkt(&cmd).await;
        self.drain_results().await
    }

    async fn drain_results(&mut self) -> usize {
        let mut total_rows = 0usize;
        loop {
            let first = self.read_pkt().await;
            match first[0] {
                0x00 => {
                    let mut p = 1;
                    let _ = read_lenenc_int(&first, &mut p).unwrap();
                    let _ = read_lenenc_int(&first, &mut p).unwrap();
                    let flags = u16::from_le_bytes([first[p], first[p + 1]]);
                    if flags & SERVER_MORE_RESULTS_EXISTS == 0 {
                        break;
                    }
                }
                0xFF => {
                    let mut p = 9;
                    let msg = String::from_utf8_lossy(&first[p.min(first.len())..]);
                    let _ = &mut p;
                    panic!("query error: {msg}");
                }
                _ => {
                    let mut p = 0;
                    let cols = read_lenenc_int(&first, &mut p).unwrap() as usize;
                    for _ in 0..cols {
                        let _ = self.read_pkt().await;
                    }
                    let flags = loop {
                        let pkt = self.read_pkt().await;
                        if pkt[0] == 0xFE && pkt.len() < 9 {
                            break u16::from_le_bytes([pkt[3], pkt[4]]);
                        }
                        total_rows += 1;
                    };
                    if flags & SERVER_MORE_RESULTS_EXISTS == 0 {
                        break;
                    }
                }
            }
        }
        total_rows
    }

    async fn prepare(&mut self, sql: &str) -> u32 {
        self.seq = 0;
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(COM_STMT_PREPARE);
        cmd.extend_from_slice(sql.as_bytes());
        self.write_pkt(&cmd).await;
        let ok = self.read_pkt().await;
        assert_eq!(ok[0], 0x00);
        let id = u32::from_le_bytes(ok[1..5].try_into().unwrap());
        let np = u16::from_le_bytes(ok[7..9].try_into().unwrap());
        for _ in 0..np {
            let _ = self.read_pkt().await;
        }
        id
    }

    async fn exec_i64(&mut self, stmt_id: u32, val: i64, bind_types: bool) -> usize {
        self.seq = 0;
        let mut cmd = BytesMut::with_capacity(24);
        cmd.put_u8(COM_STMT_EXECUTE);
        cmd.put_u32_le(stmt_id);
        cmd.put_u8(0);
        cmd.put_u32_le(1);
        cmd.put_u8(0); // null bitmap
        cmd.put_u8(u8::from(bind_types));
        if bind_types {
            cmd.put_u8(MYSQL_TYPE_LONGLONG);
            cmd.put_u8(0);
        }
        cmd.put_i64_le(val);
        self.write_pkt(&cmd).await;
        self.drain_results().await
    }

    async fn quit(mut self) {
        self.seq = 0;
        self.write_pkt(&[COM_QUIT]).await;
    }
}

#[tokio::test]
#[ignore]
async fn bench_mysql_proxy_suite() {
    // 1. SQL Classification micro-bench
    let sqls = [
        "SELECT id, val, cnt FROM kv WHERE id = 42",
        "INSERT INTO kv (id, val, cnt) VALUES (1, 'hello', 0)",
        "UPDATE kv SET cnt = cnt + 1 WHERE id = 42",
        "DELETE FROM kv WHERE id = 42",
        "SELECT @@version_comment LIMIT 1",
        "BEGIN",
        "COMMIT",
    ];
    let n_cls = 50_000usize;
    let t0 = Instant::now();
    let mut sink_cls = 0usize;
    for i in 0..n_cls {
        let act = std::hint::black_box(classify_statement(sqls[i % sqls.len()]).unwrap());
        sink_cls = sink_cls.wrapping_add(matches!(
            act,
            simpledb_mysql_proxy::interceptor::ProxyAction::Upstream { .. }
        ) as usize);
    }
    let dt_cls = t0.elapsed();
    let _ = read_nul_bytes(b"a\0", &mut 0);

    // 2. JSON -> MySQL Text & Binary 1000-row Resultset Transcode micro-bench
    let sample_json = build_1000_row_json();
    let n_rs = 200usize;
    let t0 = Instant::now();
    let mut bytes_text = 0usize;
    for _ in 0..n_rs {
        let parsed: UpstreamQueryResult = serde_json::from_slice(&sample_json).unwrap();
        let mut io = PacketIo::new(SinkIo(0));
        write_text_resultset(
            &mut io,
            CLIENT_DEPRECATE_EOF,
            "default",
            &parsed.columns,
            &parsed.rows,
            2,
            0,
        )
        .await
        .unwrap();
        io.flush().await.unwrap();
        bytes_text += io.into_inner().0;
    }
    let dt_text_rs = t0.elapsed();

    let t0 = Instant::now();
    let mut bytes_bin = 0usize;
    for _ in 0..n_rs {
        let parsed: UpstreamQueryResult = serde_json::from_slice(&sample_json).unwrap();
        let mut io = PacketIo::new(SinkIo(0));
        write_binary_resultset(
            &mut io,
            CLIENT_DEPRECATE_EOF,
            "default",
            &parsed.columns,
            &parsed.rows,
            2,
            0,
        )
        .await
        .unwrap();
        io.flush().await.unwrap();
        bytes_bin += io.into_inner().0;
    }
    let dt_bin_rs = t0.elapsed();

    // 3..6 End-to-End Benchmarks against real SimpleDB Primary
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        StorageConfig {
            group_commit_interval_ms: 1,
            ..StorageConfig::default()
        },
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

    let mut cli = FastClient::connect(proxy.addr).await;
    cli.query_drain("CREATE TABLE kv (id BIGINT PRIMARY KEY, val VARCHAR(64), cnt BIGINT)")
        .await;
    for i in 1..=500 {
        cli.query_drain(&format!("INSERT INTO kv VALUES ({i}, 'val_{i}', {i})"))
            .await;
    }

    // 3. E2E Local probe (`SELECT @@version_comment LIMIT 1`)
    let n_local = 5_000usize;
    let t0 = Instant::now();
    for _ in 0..n_local {
        let r = cli.query_drain("SELECT @@version_comment LIMIT 1").await;
        assert_eq!(r, 1);
    }
    let dt_local = t0.elapsed();

    // 4a. E2E Text point SELECT
    let n_pt = 2_000usize;
    let t0 = Instant::now();
    for i in 0..n_pt {
        let id = (i % 500) + 1;
        let r = cli
            .query_drain(&format!("SELECT id, val, cnt FROM kv WHERE id = {id}"))
            .await;
        assert_eq!(r, 1);
    }
    let dt_pt_text = t0.elapsed();

    // 4b. E2E Binary Prepared point SELECT
    let stmt_id = cli
        .prepare("SELECT id, val, cnt FROM kv WHERE id = ?")
        .await;
    let t0 = Instant::now();
    for i in 0..n_pt {
        let id = ((i % 500) + 1) as i64;
        let r = cli.exec_i64(stmt_id, id, i == 0).await;
        assert_eq!(r, 1);
    }
    let dt_pt_bin = t0.elapsed();

    // 5. E2E Multi-statement batch (50 batches x 50 inserts = 2,500 inserts)
    cli.query_drain("CREATE TABLE bulk (id BIGINT PRIMARY KEY, v VARCHAR(32))")
        .await;
    let batches = 40usize;
    let per_batch = 50usize;
    let t0 = Instant::now();
    for b in 0..batches {
        let mut script = String::with_capacity(per_batch * 48);
        for j in 0..per_batch {
            let id = b * per_batch + j + 1;
            use std::fmt::Write;
            let _ = write!(script, "INSERT INTO bulk VALUES ({id}, 'row_{id}');");
        }
        cli.query_drain(&script).await;
    }
    let dt_multi = t0.elapsed();

    // 5b. E2E Transactional Multi-statement batch (`BEGIN; 50x INSERT; COMMIT;` -> 1 /v1/tx/batch RPC)
    cli.query_drain("CREATE TABLE bulk_tx (id BIGINT PRIMARY KEY, v VARCHAR(32))")
        .await;
    let t0 = Instant::now();
    for b in 0..batches {
        let mut script = String::with_capacity(per_batch * 48 + 16);
        script.push_str("BEGIN;");
        for j in 0..per_batch {
            let id = b * per_batch + j + 1;
            use std::fmt::Write;
            let _ = write!(script, "INSERT INTO bulk_tx VALUES ({id}, 'row_{id}');");
        }
        script.push_str("COMMIT;");
        cli.query_drain(&script).await;
    }
    let dt_multi_tx = t0.elapsed();

    // 5c. E2E Multi-statement read script (40 batches x 50 point SELECTs = 2,000 SELECTs)
    let t0 = Instant::now();
    let mut multi_sel_rows = 0usize;
    for b in 0..batches {
        let mut script = String::with_capacity(per_batch * 48);
        for j in 0..per_batch {
            let id = ((b * per_batch + j) % 500) + 1;
            use std::fmt::Write;
            let _ = write!(script, "SELECT id, val, cnt FROM kv WHERE id = {id};");
        }
        multi_sel_rows += cli.query_drain(&script).await;
    }
    assert_eq!(multi_sel_rows, batches * per_batch);
    let dt_multi_sel = t0.elapsed();

    // 6. E2E 500-row SELECT scan
    let n_scan = 200usize;
    let t0 = Instant::now();
    let mut scan_rows = 0usize;
    for _ in 0..n_scan {
        scan_rows += cli
            .query_drain("SELECT id, val, cnt FROM kv ORDER BY id")
            .await;
    }
    let dt_scan = t0.elapsed();

    println!("\n=== MYSQL PROXY BENCHMARK ===");
    println!(
        "1. classify_statement ({n_cls}):     {:>10.0} ops/s ({:>7.2} us/op) [sink={sink_cls}]",
        n_cls as f64 / dt_cls.as_secs_f64(),
        dt_cls.as_secs_f64() * 1e6 / n_cls as f64
    );
    println!(
        "2a. JSON->Text 1000r ({n_rs}x):      {:>10.0} rows/s ({:>7.2} ms/1k) [bytes={bytes_text}]",
        (n_rs * 1000) as f64 / dt_text_rs.as_secs_f64(),
        dt_text_rs.as_secs_f64() * 1e3 / n_rs as f64
    );
    println!(
        "2b. JSON->Bin  1000r ({n_rs}x):      {:>10.0} rows/s ({:>7.2} ms/1k) [bytes={bytes_bin}]",
        (n_rs * 1000) as f64 / dt_bin_rs.as_secs_f64(),
        dt_bin_rs.as_secs_f64() * 1e3 / n_rs as f64
    );
    println!(
        "3. E2E local probe ({n_local}):       {:>10.0} ops/s ({:>7.2} us/op)",
        n_local as f64 / dt_local.as_secs_f64(),
        dt_local.as_secs_f64() * 1e6 / n_local as f64
    );
    println!(
        "4a. E2E text point SELECT ({n_pt}): {:>10.0} ops/s ({:>7.2} us/op)",
        n_pt as f64 / dt_pt_text.as_secs_f64(),
        dt_pt_text.as_secs_f64() * 1e6 / n_pt as f64
    );
    println!(
        "4b. E2E bin  point SELECT ({n_pt}): {:>10.0} ops/s ({:>7.2} us/op)",
        n_pt as f64 / dt_pt_bin.as_secs_f64(),
        dt_pt_bin.as_secs_f64() * 1e6 / n_pt as f64
    );
    println!(
        "5. E2E multi-stmt ({} ins):   {:>10.0} ins/s ({:>7.2} ms/50-ins)",
        batches * per_batch,
        (batches * per_batch) as f64 / dt_multi.as_secs_f64(),
        dt_multi.as_secs_f64() * 1e3 / batches as f64
    );
    println!(
        "5b. E2E tx-batch ({} ins):    {:>10.0} ins/s ({:>7.2} ms/50-ins)",
        batches * per_batch,
        (batches * per_batch) as f64 / dt_multi_tx.as_secs_f64(),
        dt_multi_tx.as_secs_f64() * 1e3 / batches as f64
    );
    println!(
        "5c. E2E multi-SELECT ({} q):  {:>10.0} qps   ({:>7.2} ms/50-sel)",
        batches * per_batch,
        (batches * per_batch) as f64 / dt_multi_sel.as_secs_f64(),
        dt_multi_sel.as_secs_f64() * 1e3 / batches as f64
    );
    println!(
        "6. E2E 500-row scan ({scan_rows} r): {:>10.0} rows/s ({:>7.2} ms/500r)",
        scan_rows as f64 / dt_scan.as_secs_f64(),
        dt_scan.as_secs_f64() * 1e3 / n_scan as f64
    );

    cli.quit().await;
    proxy.shutdown().await;
    primary.shutdown().await;
}

fn build_1000_row_json() -> Vec<u8> {
    let cols = vec![
        ColumnMeta {
            name: "id".into(),
            data_type: "BIGINT".into(),
        },
        ColumnMeta {
            name: "u".into(),
            data_type: "BIGINT UNSIGNED".into(),
        },
        ColumnMeta {
            name: "score".into(),
            data_type: "DOUBLE".into(),
        },
        ColumnMeta {
            name: "amt".into(),
            data_type: "DECIMAL(18,4)".into(),
        },
        ColumnMeta {
            name: "name".into(),
            data_type: "VARCHAR(64)".into(),
        },
        ColumnMeta {
            name: "raw".into(),
            data_type: "BLOB".into(),
        },
        ColumnMeta {
            name: "d".into(),
            data_type: "DATE".into(),
        },
        ColumnMeta {
            name: "ts".into(),
            data_type: "DATETIME(6)".into(),
        },
    ];
    let mut rows = Vec::with_capacity(1000);
    for i in 0..1000i64 {
        rows.push(vec![
            Datum::Int64(i),
            Datum::UInt64(10_000_000_000 + i as u64),
            Datum::Float64(i as f64 * 1.25),
            Datum::String(format!("{i}.1234")),
            Datum::String(format!("customer_name_{i}")),
            Datum::String("deadbeef01020304".into()),
            Datum::String("2026-12-14".into()),
            Datum::String("2026-12-14 10:20:30.123456".into()),
        ]);
    }
    serde_json::to_vec(&serde_json::json!({
        "columns": cols,
        "rows": rows,
        "rows_affected": 0,
        "last_insert_id": null,
        "lsn": 100,
        "node_role": "primary",
        "execution_ms": 0.5
    }))
    .unwrap()
}
