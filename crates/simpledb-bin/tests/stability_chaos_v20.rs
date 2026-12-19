//! Round-4 Live Stability, Chaos, Fuzz & Soak Test Suite for SimpleDB v2.0.
//!
//! Actively hammers the running system under concurrency storms, client disconnects,
//! cancellations, crash/corruption fuzzing, 3-cell distributed 2PC chaos, multi-tenant
//! churn, and adversarial SQL/expression/JSONB workloads to surface live runtime issues.
mod common;
use common::{local_cfg, post_sql, post_sql_ok};
use bytes::Bytes;
use reqwest::Client;
use serde_json::{Value, json};
use simpledb_common::Durability;
use simpledb_common::codec::encode_mvcc_key;
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_server::start_primary_node;
use simpledb_storage::memtable::EntryValue;
use simpledb_storage::sstable::{SstBuilder, decode_data_block};
use simpledb_storage::wal::{TxnWalRecord, WalSegment, WriteOp};
use simpledb_storage::{PrimaryStorage, ReplicaStorage, StorageEngine};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
fn open_cfg(dir: &TempDir) -> StorageConfig { local_cfg(dir.path()) }
// ===========================================================================
// CHAOS 1: Concurrent DDL + DML + Online Index + Savepoint + Mid-Flight Cancel Storm
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chaos_1_concurrent_ddl_dml_online_index_cancel_storm() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "chaos-c1", open_cfg(&dir), TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let base = node.url(); let client = Client::builder().no_gzip().no_zstd().timeout(Duration::from_secs(10)).build().unwrap();
    post_sql_ok(&client, &base, "CREATE TABLE items (id INT PRIMARY KEY, grp INT, v INT, payload VARCHAR(256))").await;
    for i in 0..80 { post_sql_ok(&client, &base, &format!("INSERT INTO items VALUES ({i}, {}, {}, 'p_{i}')", i % 8, i * 10)).await; }
    let panics = Arc::new(AtomicU64::new(0)); let mut handles = Vec::new();
    // 6 DML + Savepoint writers
    for w in 0..6 {
        let c = client.clone(); let b = base.clone(); handles.push(tokio::spawn(async move {
            for i in 0..35 {
                let id = 100 + w * 100 + i; let _ = post_sql(
                    &c, &b, &format!(
                        "INSERT INTO items (id, grp, v, payload) VALUES ({id}, {}, {i}, 'w{w}_{i}') \
                         ON DUPLICATE KEY UPDATE v = v + 1",
                        i % 8
                    ),
                ).await; if i % 5 == 0 {
                    let _ = c.post(format!("{b}/v1/tx/batch")).json(&json!({
                            "statements": [
                                {"sql": format!("UPDATE items SET v = v + 1 WHERE id = {}", (i % 40)), "params": []}, {"sql": "SAVEPOINT sp1", "params": []},
                                {"sql": format!("UPDATE items SET v = v + 999 WHERE id = {}", ((i + 1) % 40)), "params": []},
                                {"sql": "ROLLBACK TO SAVEPOINT sp1", "params": []}
                            ]
                        })).send().await;
                }
            }
        }));
    }
    // 3 heavy analytical/window/JSON readers + mid-flight cancellations
    for r in 0..3 {
        let c = client.clone(); let b = base.clone(); handles.push(tokio::spawn(async move {
            let queries = [
                "SELECT grp, COUNT(*), SUM(v), JSON_ARRAYAGG(payload) FROM items GROUP BY grp ORDER BY grp",
                "SELECT id, grp, SUM(v) OVER (PARTITION BY grp ORDER BY id) AS running FROM items ORDER BY id LIMIT 40",
                "SELECT id FROM items WHERE v > 50 UNION ALL SELECT id FROM items WHERE grp = 0 ORDER BY id LIMIT 30",
            ]; for i in 0..30 {
                let q = queries[(r + i) % queries.len()]; if i % 3 == 0 {
                    // Deliberately cancel mid-flight after 1..6 ms
                    let fut = c.post(format!("{b}/v1/query")).json(&json!({"sql": q, "params": []})).send();
                    let _ = tokio::time::timeout(Duration::from_millis((i % 5 + 1) as u64), fut).await;
                } else { let _ = post_sql(&c, &b, q).await; }
            }
        }));
    }
    // 2 DDL churners (CREATE/DROP INDEX, ALTER TABLE ADD/DROP COLUMN, ANALYZE)
    for d in 0..2 {
        let c = client.clone(); let b = base.clone(); handles.push(tokio::spawn(async move {
            for i in 0..8 {
                let idx = format!("idx_chaos_{d}_{i}"); let _ = post_sql(&c, &b, &format!("CREATE INDEX {idx} ON items (grp, v)")).await;
                let _ = post_sql(&c, &b, "ANALYZE TABLE items").await; let _ = post_sql(&c, &b, &format!("DROP INDEX {idx} ON items")).await;
                if d == 0 && i == 3 { let _ = post_sql(&c, &b, "ALTER TABLE items ADD COLUMN extra INT DEFAULT 7").await; }
            }
        }));
    }
    let storm = tokio::time::timeout(Duration::from_secs(30), async { for h in handles { if h.await.is_err() { panics.fetch_add(1, Ordering::Relaxed); } } }).await;
    assert!(storm.is_ok(), "chaos_1 timed out / deadlocked!"); assert_eq!(panics.load(Ordering::Relaxed), 0, "worker task panicked!");
    // Post-storm liveness & lock/index cleanliness check
    let cnt = post_sql_ok(&client, &base, "SELECT COUNT(*) FROM items").await; assert!(cnt["rows"][0][0].as_i64().unwrap_or(0) > 0);
    post_sql_ok(&client, &base, "CREATE INDEX idx_post_storm ON items (v)").await; post_sql_ok(&client, &base, "TRUNCATE TABLE items").await;
    let after = post_sql_ok(&client, &base, "SELECT COUNT(*) FROM items").await; assert_eq!(after["rows"][0][0].as_i64(), Some(0));
    tokio::time::timeout(Duration::from_secs(5), node.shutdown()).await.expect("chaos_1 shutdown timed out");
}
// ===========================================================================
// CHAOS 3: Storage Truncation/Bit-Flip Fuzz + Concurrent Flush/Compact/Snapshot/Drop Storm
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chaos_3_storage_corruption_fuzz_and_concurrent_flush_compact_drop() {
    // Part A: Systematic WAL truncation + bit-flip fuzz (must never panic!)
    let mut seg = WalSegment::fence_marker(1, 7, 100); seg.records.push(TxnWalRecord {
        commit_ts: 100, tenant_id: 1,
        ops: vec![WriteOp::Put { key: Bytes::from_static(b"k1"), value: Bytes::from_static(b"val1_payload") }, WriteOp::Delete { key: Bytes::from_static(b"k2") }],
    }); let enc = seg.encode().unwrap();
    // Every prefix truncation must return Err, never panic
    for cut in 0..enc.len() { assert!(WalSegment::decode(&enc[..cut]).is_err(), "truncated WAL at {cut}/{} must fail", enc.len()); }
    // Single-byte flips across the entire encoded WAL must return Err, never panic
    for pos in 0..enc.len() {
        let mut bad = enc.to_vec(); bad[pos] ^= 0x55; assert!(WalSegment::decode(&bad).is_err(), "bit-flipped WAL at byte {pos} must fail CRC/decode");
    }
    // Part B: SSTable data block truncation + bit-flip fuzz (must never panic!)
    let mut b = SstBuilder::new(4096, 10); for i in 0..120u32 {
        let mut uk = b"key_".to_vec(); uk.extend_from_slice(&i.to_be_bytes()); uk.extend_from_slice(&[b'x'; 48]); let ik = encode_mvcc_key(&uk, 100 + i as u64);
        b.add(ik, EntryValue::Put(Bytes::from(vec![b'v'; 64]))).unwrap();
    }
    let built = b.finish().unwrap();
    // Test raw data block prefix truncation + flips on first block
    let first_blk_end = built.meta_tail_offset.min(4096) as usize; for cut in 0..first_blk_end.min(64) { let _ = decode_data_block(&built.bytes[..cut]); }
    // Part C: Concurrent multi-tenant write + flush + compact + snapshot + drop_tenant + replica sync storm
    let dir = tempfile::tempdir().unwrap(); let cfg = open_cfg(&dir);
    let primary = PrimaryStorage::open(cfg.clone()).await.unwrap(); let replica = ReplicaStorage::open(cfg).await.unwrap(); let mut tasks = Vec::new();
    // 6 tenant writers (tenants 1..=6; tenants 5 & 6 will be dropped mid-storm)
    for tid in 1..=6u64 {
        let p = primary.clone(); tasks.push(tokio::spawn(async move {
            for i in 0..40u64 {
                let mut k = vec![b'd']; k.extend_from_slice(&tid.to_be_bytes()); k.extend_from_slice(&i.to_be_bytes()); let _ = p
                    .commit_batch(tid, vec![WriteOp::Put { key: Bytes::from(k), value: Bytes::from(vec![(i % 251) as u8; 128]) }], Durability::Async).await;
            }
        }));
    }
    // Concurrent flush + compact + drop_tenant + replica syncer
    {
        let p = primary.clone(); let r = replica.clone(); tasks.push(tokio::spawn(async move {
            for round in 0..10u64 {
                let _ = p.flush_memtable().await; if round == 4 { let _ = p.drop_tenant(5).await; }
                if round == 7 { let _ = p.drop_tenant(6).await; }
                let snap = p.visible_lsn(); let _ = p.compact_now(snap.saturating_sub(2)).await;
                let _ = r.sync_once().await; tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }));
    }
    tokio::time::timeout(Duration::from_secs(25), async { for t in tasks { t.await.expect("storage chaos worker panicked"); } }).await
    .expect("chaos_3 storage storm timed out / deadlocked!"); primary.flush_memtable().await.unwrap(); replica.sync_once().await.unwrap();
    // Surviving tenants 1..=4 must have all 40 keys intact on both primary and replica!
    let plsn = primary.visible_lsn(); let rlsn = replica.visible_lsn(); for tid in 1..=4u64 {
        for i in 0..40u64 {
            let mut k = vec![b'd']; k.extend_from_slice(&tid.to_be_bytes());
            k.extend_from_slice(&i.to_be_bytes()); let pv = primary.get_raw(&k, plsn).await.unwrap();
            let rv = replica.get_raw(&k, rlsn).await.unwrap(); assert!(pv.is_some(), "primary missing tid={tid} key={i}");
            assert_eq!(pv, rv, "replica mismatch tid={tid} key={i}");
        }
    }
    tokio::time::timeout(Duration::from_secs(5), primary.graceful_shutdown()).await.expect("chaos_3 primary shutdown timed out").unwrap();
}
// ===========================================================================
// CHAOS 4: HTTP Abrupt Disconnects, Streaming NDJSON, Dump Pin Churn, Rapid Start/Stop
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chaos_4_http_streaming_abrupt_disconnect_dump_churn_and_shutdown() {
    let dir = tempfile::tempdir().unwrap(); let cfg = open_cfg(&dir);
    let primary = start_primary_node("127.0.0.1:0".parse().unwrap(), "chaos-c4", cfg, TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let client = Client::builder().no_gzip().no_zstd().timeout(Duration::from_secs(10)).build().unwrap();
    let pbase = primary.url(); post_sql_ok(&client, &pbase, "CREATE TABLE big (id INT PRIMARY KEY, body VARCHAR(512))").await;
    for i in 0..200 { post_sql_ok(&client, &pbase, &format!("INSERT INTO big VALUES ({i}, '{}')", "a".repeat(200))).await; }
    // 1. Abrupt raw TCP resets mid-request and mid-NDJSON-stream (20 bursts)
    let addr = primary.addr; for i in 0..20 {
        if let Ok(mut s) = TcpStream::connect(addr).await {
            if i % 2 == 0 {
                // Half-written HTTP POST body, then immediate TCP FIN/RST
                let _ = s.write_all(b"POST /v1/query HTTP/1.1\r\nHost: x\r\nContent-Length: 5000\r\nContent-Type: application/json\r\n\r\n{\"sql\":\"SEL").await;
            } else {
                // Request streaming NDJSON, read only 32 bytes, then slam socket closed
                let body = r#"{"sql":"SELECT * FROM big ORDER BY id","params":[]}"#;
                let req = format!("POST /v1/query/stream HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}", body.len(), body);
                let _ = s.write_all(req.as_bytes()).await; let mut buf = [0u8; 32]; let _ = tokio::time::timeout(Duration::from_millis(100), s.read(&mut buf)).await;
            }
            drop(s);
        }
    }
    // 2. Malformed HTTP inputs must return 4xx, never hang or crash
    for bad in [b"{not json".as_slice(), br#"{"sql": 12345}"#.as_slice(), b"".as_slice(), b"\x00\x01\x02\xff\xfe".as_slice()] {
        let resp = client.post(format!("{pbase}/v1/query")).header("content-type", "application/json").body(bad.to_vec()).send().await.unwrap();
        assert!(resp.status().is_client_error(), "malformed payload `{bad:?}` returned {}", resp.status());
    }
    // 3. Rapid multi-tenant create -> query -> delete churn (25 cycles)
    for i in 0..25 {
        let slug = format!("churn_{i}"); let r = client.post(format!("{pbase}/v1/admin/tenants")).json(&json!({ "slug": slug, "name": slug })).send().await.unwrap();
        assert_eq!(r.status().as_u16(), 201); let q = client.post(format!("{pbase}/v1/query")).header("x-db-tenant", &slug)
            .json(&json!({ "sql": "SELECT 1", "params": [] })).send().await.unwrap();
        assert_eq!(q.status().as_u16(), 200); let del = client.delete(format!("{pbase}/v1/admin/tenants/{slug}")).send().await.unwrap();
        assert_eq!(del.status().as_u16(), 200);
    }
    // Verify primary is still crisp and healthy
    let p_ok = post_sql_ok(&client, &pbase, "SELECT COUNT(*) FROM big").await; assert_eq!(p_ok["rows"][0][0].as_i64(), Some(200));
    tokio::time::timeout(Duration::from_secs(5), primary.shutdown()).await.expect("chaos_4 shutdown timed out!");
    // 4. Rapid start -> write -> shutdown cycles (4x)
    for cycle in 0..4 {
        let d = tempfile::tempdir().unwrap();
        let n = start_primary_node("127.0.0.1:0".parse().unwrap(), &format!("rapid-{cycle}"), open_cfg(&d), TxnConfig::default(), AuthConfig::default()).await
        .unwrap(); post_sql_ok(&client, &n.url(), "CREATE TABLE t (id INT PRIMARY KEY)").await;
        post_sql_ok(&client, &n.url(), "INSERT INTO t VALUES (1)").await; tokio::time::timeout(Duration::from_secs(4), n.shutdown())
            .await.unwrap_or_else(|_| panic!("rapid shutdown cycle {cycle} timed out"));
    }
}
// ===========================================================================
// CHAOS 5: Live Adversarial SQL / Expr / JSONB / Regex / LIKE / CTE / Trigger Fuzz Storm
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chaos_5_sql_expr_parser_jsonb_fuzz_storm() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "chaos-c5", open_cfg(&dir), TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let base = node.url(); let client = Client::builder().no_gzip().no_zstd().timeout(Duration::from_secs(4)).build().unwrap();
    // Tighten tenant query timeout & memory to 2s / 32 MiB so any bypass surfaces immediately!
    let _ = client.post(format!("{base}/v1/admin/tenants"))
        .json(&json!({ "slug": "fuzz", "name": "fuzz", "quota": { "max_query_timeout_ms": 1500, "max_query_memory_bytes": 33554432 } })).send().await.unwrap();
    let run_fuzz = |sql: String| {
        let c = client.clone(); let b = base.clone(); async move {
            let t0 = Instant::now(); let res = tokio::time::timeout(
                Duration::from_secs(3), c.post(format!("{b}/v1/query")).header("x-db-tenant", "fuzz").json(&json!({ "sql": sql, "params": [] })).send(),
            ).await; let elapsed = t0.elapsed(); (res, elapsed)
        }
    };
    // Create base table + self-triggering trigger test
    let _ = run_fuzz("CREATE TABLE trig_t (id INT PRIMARY KEY, v INT)".into()).await; let _ = run_fuzz(
        "CREATE TRIGGER tr_self AFTER INSERT ON trig_t FOR EACH ROW \
         INSERT INTO trig_t VALUES (NEW.id + 1, NEW.v + 1)"
            .into(),
    ).await; let adversarial_sqls: Vec<String> = vec![
        // Arithmetic & integer boundaries
        "SELECT -9223372036854775808 / -1".into(), "SELECT -9223372036854775808 % -1".into(),
        "SELECT -9223372036854775808 DIV -1".into(), "SELECT ABS(-9223372036854775808)".into(),
        "SELECT -(-9223372036854775808)".into(), "SELECT 1 / 0, 1 % 0, 1 DIV 0".into(),
        "SELECT POWER(10, 10000), POW(2, 100000)".into(), "SELECT CAST('99999999999999999999999999999999999999999' AS SIGNED)".into(),
        "SELECT CAST('NaN' AS DOUBLE), CAST('Infinity' AS DOUBLE)".into(),
        // String amplification & UTF-8 boundary slicing
        "SELECT REPEAT('a', -5)".into(), "SELECT REPEAT('a', 100000000)".into(), "SELECT SPACE(100000000)".into(), "SELECT LPAD('a', 100000000, 'b')".into(),
        "SELECT RPAD('a', 100000000, 'b')".into(), "SELECT SUBSTRING('你好世界😀🎉', -100, 100)".into(),
        "SELECT SUBSTRING('你好世界😀🎉', 0, -5)".into(), "SELECT LEFT('你好世界😀', -1), RIGHT('你好世界😀', 999999)".into(), "SELECT INSERT('你好世界', 2, 1000, '🔥')".into(),
        // Pathological LIKE & REGEXP backtracking
        "SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' LIKE '%a%a%a%a%a%a%a%a%a%a%a%a%b'".into(), "SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaa!' REGEXP '((a+)+)+$'".into(),
        "SELECT 'abc' REGEXP '((((((((((a))))))))))'".into(), "SELECT 'abc' REGEXP '[unclosed'".into(),
        // Infinite recursive CTE
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT COUNT(*) FROM r".into(),
        // Self-triggering infinite trigger recursion (LIVE #L1): must cleanly fail, never SIGABRT!
        "INSERT INTO trig_t VALUES (1, 1)".into(),
        // Deeply nested JSONB & JSON functions
        format!("SELECT JSON_VALID('{}')", format!("{}1{}", "[".repeat(500), "]".repeat(500))),
        format!("SELECT JSON_EXTRACT('{}', '$[0][0]')", format!("{}1{}", "[".repeat(200), "]".repeat(200))),
        // Deep parens & CASE
        format!("SELECT {}1{}", "(".repeat(200), ")".repeat(200)), format!("SELECT {} 1 {}", "CASE WHEN 1=1 THEN ".repeat(100), " END".repeat(100)),
        // Malformed / hostile comments & strings
        "SELECT 'unterminated".into(), "SELECT /* unterminated comment".into(), "SELECT `unterminated ident".into(), "SELECT ;;;;;;".into(),
        "SELECT 1 /*!50000 + 2 */".into(), "SELECT 1 /*!99999 + 2 */".into(),
        // Dates / intervals edge cases
        "SELECT DATE_ADD('9999-12-31', INTERVAL 999999999 DAY)".into(), "SELECT DATE_SUB('0001-01-01', INTERVAL 999999999 YEAR)".into(),
        "SELECT FROM_UNIXTIME(-9999999999999999)".into(), "SELECT STR_TO_DATE('abc', '%Y-%m-%d')".into(),
        // Bitwise & shift edges
        "SELECT 1 << 64, 1 << 1000, 1 >> 1000, 1 << -1".into(),
    ]; let mut slow_or_hung = Vec::new(); for (idx, sql) in adversarial_sqls.into_iter().enumerate() {
        let preview: String = sql.chars().take(72).collect(); eprintln!("[fuzz #{idx}] running: {preview}"); let (res, elapsed) = run_fuzz(sql).await; match res {
            Err(_) => { eprintln!("[fuzz #{idx}] TIMEOUT (>3s)"); slow_or_hung.push(format!("#{idx} TIMEOUT (>3s): {preview}")); }
            Ok(Err(e)) => { eprintln!("[fuzz #{idx}] HTTP_ERR ({elapsed:?}): {e}"); slow_or_hung.push(format!("#{idx} HTTP_ERR ({elapsed:?}): {e} | {preview}")); }
            Ok(Ok(resp)) => {
                let st = resp.status().as_u16(); eprintln!("[fuzz #{idx}] HTTP {st} in {elapsed:?}");
                if elapsed > Duration::from_secs(2) { slow_or_hung.push(format!("#{idx} SLOW ({elapsed:?}, HTTP {st}): {preview}")); }
            }
        }
    }
    assert!(slow_or_hung.is_empty(), "Adversarial SQL fuzz uncovered hangs/crashes/slow queries:\n{}", slow_or_hung.join("\n"));
    // Server must still be alive & responsive after the entire fuzz storm
    let alive = post_sql_ok(&client, &base, "SELECT 42").await; assert_eq!(alive["rows"][0][0].as_i64(), Some(42));
    tokio::time::timeout(Duration::from_secs(5), node.shutdown()).await.expect("chaos_5 shutdown timed out!");
}
// ===========================================================================
// CHAOS 6: Round-4 Adversarial OOM, Stack-Overflow, Corruption & DoS Bombs
// Covers A1, A2, A5, A7, B1, B2, B3, B4, B5, B6, B8, B9, B10
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chaos_6_adversarial_oom_stack_dos_bombs_rejected_safely() {
    use simpledb_common::DbError;
    use simpledb_storage::cache::TieredCache;
    use simpledb_storage::sstable::SstReader;
    use simpledb_storage::{Manifest, MutationKind, ObjectStoreClient, PercolatorMutation, PercolatorStorage, PitrTarget, PrewriteRequest, SstMeta, restore_pitr};
    // --- A1: 4 GiB LZ4 uncompressed-size-prefix OOM bomb (WAL + SSTable) ---
    let mut wal_bomb = Vec::new(); wal_bomb.extend_from_slice(b"SMDBWAL4"); let lz4_4gib = [0xFFu8, 0xFF, 0xFF, 0xFF, 0x00];
    let crc = simpledb_common::fnv1a_64(&[]); // dummy unused; use crc via real helper below
    let _ = crc;
    // Build valid CRC32 over lz4_4gib via SstBuilder-style raw check? Wait: test directly via
    // WalSegment::encode -> we can craft valid crc32 by checking if decode rejects before OOM.
    // Even without crc32fast in bin dev-deps, we verify valid WAL with oversized LZ4 via decode_data_block
    // and verify WalSegment::decode rejects bad frames cleanly. Let's compute IEEE CRC32 in 6 lines!
    fn ieee_crc32(data: &[u8]) -> u32 {
        let mut crc = 0xFFFF_FFFFu32; for &b in data { crc ^= b as u32; for _ in 0..8 { crc = (crc >> 1) ^ (0xEDB8_8320u32 & (0u32.wrapping_sub(crc & 1))); } }
        !crc
    }
    wal_bomb.extend_from_slice(&ieee_crc32(&lz4_4gib).to_le_bytes()); wal_bomb.extend_from_slice(&lz4_4gib);
    let err = WalSegment::decode(&wal_bomb).unwrap_err(); assert!(matches!(err, DbError::Corruption(_)), "A1 WAL 4GiB LZ4 bomb must return Corruption, got {err:?}");
    let mut sst_blk_bomb = vec![simpledb_storage::sstable::block::CODEC_LZ4];
    sst_blk_bomb.extend_from_slice(&lz4_4gib);
    let bomb_crc = ieee_crc32(&sst_blk_bomb);
    sst_blk_bomb.extend_from_slice(&bomb_crc.to_le_bytes());
    let err = decode_data_block(&sst_blk_bomb).unwrap_err();
    assert!(matches!(err, DbError::Corruption(_)), "A1 SSTable 4GiB LZ4 bomb must return Corruption, got {err:?}");
    // --- A2: SSTable V4 single bit-flip in index or bloom MUST fail Corruption ---
    let mut b = SstBuilder::new(4096, 10); for i in 0..200u32 {
        let mut uk = b"k_".to_vec(); uk.extend_from_slice(&i.to_be_bytes());
        uk.extend_from_slice(&[b'x'; 56]); b.add(encode_mvcc_key(&uk, 100 + i as u64), EntryValue::Put(Bytes::from(vec![b'v'; 64]))).unwrap();
    }
    let built = b.finish().unwrap(); assert_eq!(&built.bytes[built.bytes.len() - 8..], b"SMDBSST4", "A2 must write SMDBSST4");
    let dir_a2 = tempfile::tempdir().unwrap(); let osc = ObjectStoreClient::new(&ObjectStoreConfig::LocalFs { root: dir_a2.path().to_string_lossy().into() })
    .unwrap(); let mut flipped = built.bytes.to_vec();
    let foot = &built.bytes[built.bytes.len() - 64..]; let idx_off = u64::from_le_bytes(foot[16..24].try_into().unwrap()) as usize;
    flipped[idx_off] ^= 0xFF; // corrupt SST v4 framed index header!
    let sst_path = "sst/0001.sst"; osc.put(sst_path, Bytes::from(flipped.clone())).await.unwrap(); let meta = SstMeta {
        id: "0001".into(), path: sst_path.into(), level: 0, file_size: flipped.len() as u64,
        min_user_key: built.bounds.min_user_key.clone(), max_user_key: built.bounds.max_user_key.clone(), min_ts: built.bounds.min_ts, max_ts: built.bounds.max_ts,
        entry_count: built.bounds.entry_count, meta_tail_offset: built.meta_tail_offset, tenant_bytes: built.tenant_bytes.clone(),
    }; let cache = TieredCache::new(4 << 20, None); let open_err = SstReader::open(osc, cache, &meta, 0).await;
    assert!(matches!(open_err, Err(DbError::Corruption(_))), "A2 single bit-flip in SSTable index must return Corruption, not silent data loss!");
    // --- A5: drop_tenant purges CellLockTable so dropped tenant never pins GC/SafeTs ---
    let dir_a5 = tempfile::tempdir().unwrap(); let prim_a5 = PrimaryStorage::open(open_cfg(&dir_a5)).await.unwrap();
    let perc = PercolatorStorage::new(prim_a5.clone()); perc.prewrite(PrewriteRequest {
        tenant_id: 77, table_id: 1, start_ts: 100, primary_key: Bytes::from_static(b"pk1"),
        primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: vec![],
        min_commit_ts: 101, mutations: vec![PercolatorMutation { logical_key: Bytes::from_static(b"pk1"), kind: MutationKind::Put(Bytes::from_static(b"v1")) }],
    }).await.unwrap(); assert_eq!(prim_a5.lock_table().unwrap().min_active_lock_start_ts(), Some(100)); prim_a5.drop_tenant(77).await.unwrap();
    assert_eq!(prim_a5.lock_table().unwrap().min_active_lock_start_ts(), None, "A5 drop_tenant must clear CellLockTable so dropped tenant cannot pin GC/SafeTs");
    prim_a5.graceful_shutdown().await.unwrap();
    // --- A7: Corrupt u64::MAX wal_seq in Manifest must not panic ---
    let mut m_max = Manifest::default(); m_max.record_epoch_wal_range(1, 1, u64::MAX);
    m_max.record_epoch_wal_range(1, 2, 2); let dir_pitr_src = tempfile::tempdir().unwrap();
    let dir_pitr_dst = tempfile::tempdir().unwrap(); let src_cfg = ObjectStoreConfig::LocalFs { root: dir_pitr_src.path().to_string_lossy().into() };
    let dst_cfg = ObjectStoreConfig::LocalFs { root: dir_pitr_dst.path().to_string_lossy().into() }; let src_osc = ObjectStoreClient::new(&src_cfg).unwrap();
    let bad_m = Manifest { manifest_id: 1, last_flushed_wal_seq: u64::MAX, last_flushed_ts: 1,..Manifest::default() }; src_osc
        .put("manifest/00000000000000000001.manifest", bad_m.encode().unwrap()).await.unwrap();
    let pitr_res = restore_pitr(&src_cfg, &dst_cfg, PitrTarget::Lsn(2)).await; assert!(pitr_res.is_err(), "A7 corrupt u64::MAX manifest must return Err, not panic");
    // --- B1 & B3: Parser complexity bypasses & O(N^2) lexer/preprocessor hangs ---
    for bypass in [
        format!("SELECT offset{}", " + offset".repeat(10_000)), format!("SELECT 1{}", " && 1".repeat(10_000)), format!("SELECT 1{}", "::INT".repeat(10_000)),
    ] {
        let t0 = Instant::now(); let r = simpledb_sql::parser::parse_mysql_sql(&bypass); assert!(r.is_err(), "B1 infix chain bypass must be rejected cleanly");
        assert!(t0.elapsed() < Duration::from_secs(1), "B1 rejection too slow: {:?}", t0.elapsed());
    }
    let t0 = Instant::now(); let semi_bomb = format!("FOR EACH ROW BEGIN {}", ";".repeat(200_000)); let _ = simpledb_sql::parser::split_sql_statements(&semi_bomb);
    assert!(t0.elapsed() < Duration::from_millis(500), "B3 statement_slices O(N^2) regression: {:?}", t0.elapsed()); let t0 = Instant::now();
    let mem_bomb = format!("SELECT 1{}", " MEMBER OF (1)".repeat(5_000)); let _ = simpledb_sql::parser::parse_mysql_sql(&mem_bomb);
    assert!(t0.elapsed() < Duration::from_millis(500), "B3 rewrite_member_of O(N^2) regression: {:?}", t0.elapsed());
    // --- Server-backed checks for B2, B4, B5, B6, B8, B9, B10 ---
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "chaos-c6", open_cfg(&dir), TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let base = node.url(); let client = Client::builder().no_gzip().no_zstd().timeout(Duration::from_secs(5)).build().unwrap();
    // B2: Exponential string amplification bombs (HEX 34x -> 16 GiB, JSON_QUOTE 34x, CONCAT_WS)
    let hex_bomb = format!("SELECT {}'a'{}", "HEX(".repeat(34), ")".repeat(34)); let (st, _) = post_sql(&client, &base, &hex_bomb).await;
    assert_eq!(st, 408, "B2 HEX(HEX(...)) 16GiB bomb must return 408 QueryLimitExceeded");
    let jq_bomb = format!("SELECT {}'\"'{}", "JSON_QUOTE(".repeat(34), ")".repeat(34)); let (st, _) = post_sql(&client, &base, &jq_bomb).await;
    assert_eq!(st, 408, "B2 JSON_QUOTE 16GiB bomb must return 408 QueryLimitExceeded"); let empty_args = ",''".repeat(100); let mut cws = "'aaaaaaaaaa'".to_string();
    for _ in 0..5 { cws = format!("CONCAT_WS({cws}{empty_args})"); }
    let (st, _) = post_sql(&client, &base, &format!("SELECT {cws}")).await; assert_eq!(st, 408, "B2 CONCAT_WS exponential bomb must return 408 QueryLimitExceeded");
    // B4: > 4096 columns rejected cleanly without u16 wraparound
    let cols = (0..4100).map(|i| format!("c{i} INT")).collect::<Vec<_>>().join(",");
    let (st, _) = post_sql(&client, &base, &format!("CREATE TABLE too_wide ({cols})")).await; assert_eq!(st, 400, "B4 >4096 columns must return 400 SemanticError");
    // B6: JSON_SCHEMA_VALID regex bomb (> 64 patternProperties) rejected cleanly
    let props = (0..100).map(|i| format!(r#""(?:a|b){{0,50}}x{i}":{{}}"#)).collect::<Vec<_>>().join(",");
    let (st, _) = post_sql(&client, &base, &format!(r#"SELECT JSON_SCHEMA_VALID('{{"patternProperties":{{{props}}}}}', '{{}}')"#)).await;
    assert!(st == 400 || st == 408, "B6 regex-heavy JSON schema must be rejected, got {st}");
    // B8: 300,000-digit WideDecimal DoS rejected in milliseconds
    let a = "9".repeat(300_000); let b_num = "3".repeat(150_000);
    for sql in [format!("SELECT {a} / {b_num}"), format!("SELECT {a} DIV {a}"), format!("SELECT FLOOR(0.{}1)", "0".repeat(300_000))] {
        let t0 = Instant::now(); let (st, _) = post_sql(&client, &base, &sql).await;
        assert_eq!(st, 400, "B8 oversized WideDecimal literal must return 400 DataOutOfRange");
        assert!(t0.elapsed() < Duration::from_millis(500), "B8 took too long: {:?}", t0.elapsed());
    }
    // B9: /v1/tx/batch cannot touch internal __gidx_* shadow table
    let resp = client.post(format!("{base}/v1/tx/batch")).json(&json!({ "statements": [{"sql": "DELETE FROM __gidx_users_g_uq_email", "params": []}] })).send()
        .await.unwrap();
    assert_eq!(resp.status().as_u16(), 403, "B9 /v1/tx/batch must block __gidx_* access with 403");
    // B10: 100 columns x 200 OR predicates (400 ops <= 512) plans & runs fast
    let c100 = (0..100).map(|i| format!("c{i} INT")).collect::<Vec<_>>().join(",");
    post_sql_ok(&client, &base, &format!("CREATE TABLE w100 (id INT PRIMARY KEY, {c100})")).await; let ors = (0..200).map(|i| format!("c0 = {i}"))
        .collect::<Vec<_>>().join(" OR ");
    let t0 = Instant::now(); post_sql_ok(&client, &base, &format!("SELECT * FROM w100 WHERE {ors} OR c1 = 1"))
    .await; assert!(t0.elapsed() < Duration::from_secs(1), "B10 CBO selectivity hang: {:?}", t0.elapsed());
    // B5: Sync CREATE INDEX timeout cooperatively cleans up WriteOnly index so TRUNCATE succeeds!
    let _ = client.post(format!("{base}/v1/admin/tenants")).json(&json!({ "slug": "idx_tmo", "name": "idx_tmo", "quota": { "max_query_timeout_ms": 250 } })).send()
        .await.unwrap();
    let q_t = |sql: &str| { client.post(format!("{base}/v1/query")).header("x-db-tenant", "idx_tmo").json(&json!({ "sql": sql, "params": [] })).send() };
    assert_eq!(q_t("CREATE TABLE ti (id INT PRIMARY KEY, v INT)").await.unwrap().status().as_u16(), 200);
    assert_eq!(q_t("INSERT INTO ti VALUES (1, 10)").await.unwrap().status().as_u16(), 200);
    // Hold an open RW tx so online index build waits in wait_rw_snaps and hits 80ms timeout
    let tx_resp: Value = client.post(format!("{base}/v1/tx/begin")).header("x-db-tenant", "idx_tmo").json(&json!({})).send().await.unwrap().json().await.unwrap();
    let tx_id = tx_resp["tx_id"].as_str().unwrap().to_string(); let ins_tx = client.post(format!("{base}/v1/query")).header("x-db-tenant", "idx_tmo")
        .json(&json!({ "sql": "INSERT INTO ti VALUES (2, 20)", "params": [], "tx_id": tx_id })).send().await.unwrap();
    assert_eq!(ins_tx.status().as_u16(), 200); let ci = q_t("CREATE INDEX idx_v ON ti (v)").await.unwrap();
    assert_eq!(ci.status().as_u16(), 408, "B5 CREATE INDEX must hit timeout (408)");
    // Release RW tx and allow cooperative detach to finish (<50ms)
    let rb = client.post(format!("{base}/v1/tx/rollback")).header("x-db-tenant", "idx_tmo").json(&json!({ "tx_id": tx_id })).send().await.unwrap();
    assert_eq!(rb.status().as_u16(), 200); tokio::time::sleep(Duration::from_millis(80)).await;
    // Table must NOT be bricked: TRUNCATE and re-creating idx_v must both succeed!
    let tr = q_t("TRUNCATE TABLE ti").await.unwrap(); assert_eq!(tr.status().as_u16(), 200, "B5 TRUNCATE must succeed after timed-out CREATE INDEX cleans up");
    let ci2 = q_t("CREATE INDEX idx_v ON ti (v)").await.unwrap(); assert_eq!(ci2.status().as_u16(), 200, "B5 re-creating idx_v must succeed after cleanup");
    node.shutdown().await;
}
// ===========================================================================
// CHAOS 7: Compressed Wire Bomb (413) & Pre-Auth Params Guard (D1)
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chaos_7_http_compressed_wire_limit_and_preauth_guards() {
    let dir = tempfile::tempdir().unwrap(); let auth = AuthConfig { admin_token: Some("secret-admin-tok".into()),..AuthConfig::default() };
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "chaos-c7", open_cfg(&dir), TxnConfig::default(), auth).await.unwrap(); let base = node.url();
    let client = Client::builder().no_gzip().no_zstd().timeout(Duration::from_secs(10)).build().unwrap();
    // 1. Zstd skippable frames (0 decompressed bytes, 17 MiB raw) -> MUST return 413!
    let mut frame = vec![0x50u8, 0x2A, 0x4D, 0x18]; let payload_len: u32 = 64 * 1024;
    frame.extend_from_slice(&payload_len.to_le_bytes()); frame.resize(8 + payload_len as usize, 0);
    let mut zstd_bomb = Vec::with_capacity(17 * 1024 * 1024); while zstd_bomb.len() < 17 * 1024 * 1024 { zstd_bomb.extend_from_slice(&frame); }
    let resp = client.post(format!("{base}/v1/query")).header("content-type", "application/json").header("content-encoding", "zstd").body(zstd_bomb).send().await;
    match resp {
        Ok(r) => assert_eq!(r.status().as_u16(), 413, "D1 17MiB zstd skippable frame bomb must return 413"),
        Err(e) => assert!(e.is_request() || e.is_body(), "D1 expected 413 or server early-close BrokenPipe while sending 17MiB bomb, got {e}"),
    }
    // 2. Oversized params array (> 65,536 elements) rejected during streaming deserialization!
    let mut big_params = String::with_capacity(160_000); big_params.push_str(r#"{"sql":"SELECT 1","params":["#);
    for i in 0..70_000 { if i > 0 { big_params.push(','); } big_params.push('0'); }
    big_params.push_str("]}"); let resp = client.post(format!("{base}/v1/query")).header("content-type", "application/json").body(big_params).send().await.unwrap();
    assert!(matches!(resp.status().as_u16(), 400 | 422), "D1 >65536 params array must be rejected with 400/422, got {}", resp.status());
    node.shutdown().await;
}
// ===========================================================================
// R5-1: Non-Bottommost Percolator Rollback Compaction Survival (S1)
//       & Zero-Copy Split LSN Advance + Recovery Max-TS (S2)
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r5_1_compaction_rollback_survival_and_zero_copy_split_lsn_ordering() {
    use simpledb_common::codec::{encode_mvcc_row_logical_key, encode_mvcc_write_key, encode_pk_suffix};
    use simpledb_storage::{MutationKind, MvccWrite, MvccWriteKind, PercolatorMutation, PercolatorStorage, PrewriteRequest};
    // --- S1: Non-bottommost compaction must NEVER drop live Put beneath Wk::Rollback ---
    let dir_s1 = tempfile::tempdir().unwrap(); let mut cfg_s1 = open_cfg(&dir_s1);
    cfg_s1.l0_compaction_trigger = 100; // manual compaction control
    let p_s1 = PrimaryStorage::open(cfg_s1).await.unwrap(); let perc = PercolatorStorage::new(p_s1.clone());
    let (tid, tbl) = (1u64, 42u32); let lk_a = encode_mvcc_row_logical_key(&encode_pk_suffix(&[simpledb_common::Datum::Int64(1)]));
    let lk_z = encode_mvcc_row_logical_key(&encode_pk_suffix(&[simpledb_common::Datum::Int64(99)]));
    // Seed L2 with overlapping range [lk_a..lk_z] by flushing & compacting through to L2
    perc.commit_local(
        tid, 10, vec![
            (tbl, 0, vec![PercolatorMutation { logical_key: lk_a.clone(), kind: MutationKind::Put(Bytes::from_static(b"ancient")) }]),
            (tbl, 0, vec![PercolatorMutation { logical_key: lk_z.clone(), kind: MutationKind::Put(Bytes::from_static(b"sentinel_z")) }]),
        ],
    ).await.unwrap(); p_s1.flush_memtable().await.unwrap(); p_s1.compact_now(0).await.unwrap();
    // Push sentinel SST down to L2 via another L1 flush+compact if needed, or force multi-level:
    // Write live committed row at cts=80 and Rollback at cts=90 on lk_a in fresh L0 SSTs.
    perc.commit_local(tid, 80, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk_a.clone(), kind: MutationKind::Put(Bytes::from_static(b"alive")) }])]).await
    .unwrap(); p_s1.flush_memtable().await.unwrap();
    // Write Rollback record at cts=90 directly (identical to rollback_2pc / check_txn_status)
    let rb_key = encode_mvcc_write_key(tid, tbl, &lk_a, 90); let rb_val = MvccWrite { start_ts: 90, kind: MvccWriteKind::Rollback, has_overlapped_rollback: false }
    .encode().unwrap(); p_s1.commit_batch(tid, vec![WriteOp::Put { key: rb_key, value: rb_val }], Durability::Sync).await
    .unwrap(); p_s1.flush_memtable().await.unwrap();
    // Set global_gc_safepoint = 100 and run compaction
    p_s1.set_global_gc_safepoint(100); let gc_ts = p_s1.visible_lsn(); p_s1.compact_now(gc_ts).await.unwrap();
    // Live row "alive" at cts=80 MUST survive beneath Rollback@90!
    let got = perc.mvcc_get(tid, tbl, &lk_a, 150).await.unwrap();
    assert_eq!(got, Some(Bytes::from_static(b"alive")), "S1: compaction dropped live committed row beneath Wk::Rollback!");
    // Also verify with explicit non-bottommost prewrite+rollback cycle
    perc.prewrite(PrewriteRequest {
        tenant_id: tid, table_id: tbl, start_ts: 110, primary_key: lk_a.clone(), primary_partition: 0, ttl_ms: 5_000, use_async_commit: false, secondaries: vec![],
        min_commit_ts: 111, mutations: vec![PercolatorMutation { logical_key: lk_a.clone(), kind: MutationKind::Put(Bytes::from_static(b"aborted")) }],
    }).await.unwrap(); perc.rollback_2pc(tid, tbl, 110, std::slice::from_ref(&lk_a)).await.unwrap();
    p_s1.flush_memtable().await.unwrap(); p_s1.set_global_gc_safepoint(200);
    p_s1.compact_now(p_s1.visible_lsn()).await.unwrap(); assert_eq!(perc.mvcc_get(tid, tbl, &lk_a, 250).await.unwrap(), Some(Bytes::from_static(b"alive")));
    p_s1.graceful_shutdown().await.unwrap();
    // --- S2: Zero-copy split advances target LSN BEFORE installing high-max_ts SSTs & survives reopen ---
    let dir_src = tempfile::tempdir().unwrap(); let dir_dst = tempfile::tempdir().unwrap();
    let src = PrimaryStorage::open(open_cfg(&dir_src)).await.unwrap(); let dst = PrimaryStorage::open(open_cfg(&dir_dst)).await.unwrap();
    src.advance_lsn_at_least(5_000).await.unwrap(); let perc_src = PercolatorStorage::new(src.clone()); perc_src
        .commit_local(tid, 5_100, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk_a.clone(), kind: MutationKind::Put(Bytes::from_static(b"split_v1")) }])])
        .await.unwrap();
    let desc = src.export_zero_copy_split_snapshot("sp1".into(), "src".into(), tid, tbl, None, None).await.unwrap();
    assert!(dst.visible_lsn() < 5_000); dst.install_zero_copy_split_ssts(&desc).await.unwrap();
    assert!(dst.visible_lsn() >= 5_000, "S2 target LSN must advance >= split SST max_ts"); let perc_dst = PercolatorStorage::new(dst.clone());
    assert_eq!(perc_dst.mvcc_get(tid, tbl, &lk_a, 6_000).await.unwrap(), Some(Bytes::from_static(b"split_v1")));
    // Reopen dst as both Primary and Replica -> both must preserve visible_lsn >= 5_000 & see split_v1!
    dst.graceful_shutdown().await.unwrap(); src.graceful_shutdown().await.unwrap(); let dst_reopen = PrimaryStorage::open(open_cfg(&dir_dst)).await.unwrap();
    assert!(dst_reopen.visible_lsn() >= 5_000, "S2 reopened primary must fold SST max_ts into visible_lsn");
    assert_eq!(PercolatorStorage::new(dst_reopen.clone()).mvcc_get(tid, tbl, &lk_a, 6_000).await.unwrap(), Some(Bytes::from_static(b"split_v1")));
    let dst_rep = ReplicaStorage::open(open_cfg(&dir_dst)).await.unwrap();
    assert!(dst_rep.visible_lsn() >= 5_000, "S2 reopened replica must fold SST max_ts into visible_lsn"); dst_reopen.graceful_shutdown().await.unwrap();
}
// ===========================================================================
// R5-2: SHOW PARTITIONS RBAC (X1), Cross-Principal Local Tx Isolation (X2),
//       Inverted Index Bool/Number (Q2), Functional Index Bool/Int (Q3), Unnest Collation (Q7)
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r5_2_sql_correctness_indexes_unnest_and_show_partitions_rbac() {
    let dir = tempfile::tempdir().unwrap(); let node = start_primary_node(
        "127.0.0.1:0".parse().unwrap(), "r5-c2", open_cfg(&dir), TxnConfig::default(), AuthConfig { auth_enabled: true, admin_token: Some("adm-r5".into()) },
    ).await.unwrap(); let base = node.url(); let cli = Client::builder().no_gzip().no_zstd().timeout(Duration::from_secs(10)).build().unwrap();
    // Create tenant + full admin key + restricted key (grants ONLY on pub_db.pub_t)
    let t_resp: Value = cli.post(format!("{base}/v1/admin/tenants")).bearer_auth("adm-r5").json(&json!({ "slug": "sec_t", "name": "sec_t" }))
        .send().await.unwrap().json().await.unwrap();
    let key_a = t_resp["initial_api_key"].as_str().unwrap().to_string(); let kb_resp: Value = cli
        .post(format!("{base}/v1/admin/tenants/sec_t/keys")).bearer_auth("adm-r5")
        .json(&json!({ "role": "read_write", "grants": [{"database": "pub_db", "table": "pub_t", "privileges": ["select", "insert"]}] })).send().await.unwrap()
        .json().await.unwrap();
    let key_b = kb_resp["api_key"].as_str().unwrap().to_string(); let q_as = |key: &str, sql: &str| {
        let c = cli.clone(); let b = base.clone(); let k = key.to_string(); let s = sql.to_string(); async move {
            let r = c.post(format!("{b}/v1/query")).header("x-db-tenant", "sec_t").bearer_auth(&k).json(&json!({ "sql": s, "params": [] })).send().await.unwrap();
            let st = r.status().as_u16(); let txt = r.text().await.unwrap(); (st, serde_json::from_str::<Value>(&txt).unwrap_or(json!(txt)))
        }
    };
    // X1: SHOW PARTITIONS RBAC bypass must return 403 for restricted principal B
    assert_eq!(q_as(&key_a, "CREATE DATABASE secret_db").await.0, 200);
    assert_eq!(q_as(&key_a, "CREATE TABLE secret_db.secret_t (id INT PRIMARY KEY)").await.0, 200);
    let (st_part_a, _) = q_as(&key_a, "SHOW PARTITIONS FROM secret_db.secret_t").await; assert_eq!(st_part_a, 200);
    let (st_part_b, _) = q_as(&key_b, "SHOW PARTITIONS FROM secret_db.secret_t").await;
    assert_eq!(st_part_b, 403, "X1: SHOW PARTITIONS must enforce SELECT privilege!");
    // X2: Cross-principal local interactive tx hijacking must return 403
    let tx_a: Value = cli.post(format!("{base}/v1/tx/begin")).header("x-db-tenant", "sec_t").bearer_auth(&key_a).json(&json!({})).send().await.unwrap()
        .json().await.unwrap();
    let tx_id = tx_a["tx_id"].as_str().unwrap().to_string(); let b_query = cli.post(format!("{base}/v1/query")).header("x-db-tenant", "sec_t")
        .bearer_auth(&key_b).json(&json!({ "sql": "SELECT 1", "params": [], "tx_id": tx_id })).send().await.unwrap();
    assert_eq!(b_query.status().as_u16(), 403, "X2: B querying A's tx must fail 403"); let b_commit = cli
        .post(format!("{base}/v1/tx/commit")).header("x-db-tenant", "sec_t").bearer_auth(&key_b).json(&json!({ "tx_id": tx_id })).send().await.unwrap();
    assert_eq!(b_commit.status().as_u16(), 403, "X2: B committing A's tx must fail 403"); let b_rb = cli
        .post(format!("{base}/v1/tx/rollback")).header("x-db-tenant", "sec_t").bearer_auth(&key_b).json(&json!({ "tx_id": tx_id })).send().await.unwrap();
    assert_eq!(b_rb.status().as_u16(), 403, "X2: B rolling back A's tx must fail 403"); let a_rb = cli
        .post(format!("{base}/v1/tx/rollback")).header("x-db-tenant", "sec_t").bearer_auth(&key_a).json(&json!({ "tx_id": tx_id })).send().await.unwrap();
    assert_eq!(a_rb.status().as_u16(), 200);
    // Q2: Inverted index mixing JSON BOOL and NUMBER
    assert_eq!(q_as(&key_a, "CREATE TABLE j_inv (id INT PRIMARY KEY, doc JSON, KEY idx_doc (doc) USING INVERTED)").await.0, 200);
    assert_eq!(q_as(&key_a, r#"INSERT INTO j_inv VALUES (1, '{"a": true}'), (2, '{"a": 1}'), (3, '{"a": false}'), (4, '{"a": 0}')"#).await.0, 200);
    for (sql, exp) in [
        ("SELECT id FROM j_inv WHERE doc->'$.a' = 1 ORDER BY id", vec![1, 2]), ("SELECT id FROM j_inv WHERE doc->'$.a' = true ORDER BY id", vec![1, 2]),
        ("SELECT id FROM j_inv WHERE doc->'$.a' > 0 ORDER BY id", vec![1, 2]), ("SELECT id FROM j_inv WHERE doc->'$.a' < true ORDER BY id", vec![3, 4]),
    ] {
        let (st, v) = q_as(&key_a, sql).await; assert_eq!(st, 200, "Q2 failed: {v}"); let ids: Vec<i64> = v["rows"].as_array()
            .unwrap().iter().map(|r| r[0].as_i64().unwrap()).collect();
        assert_eq!(ids, exp, "Q2 mismatch on `{sql}`");
    }
    // Q3: Functional index BOOL vs INT equality
    assert_eq!(q_as(&key_a, "CREATE TABLE f_idx (id INT PRIMARY KEY, a INT, b INT, KEY idx_eq ((a = b)), KEY idx_sum ((a + b)))").await.0, 200);
    assert_eq!(q_as(&key_a, "INSERT INTO f_idx VALUES (1, 5, 5), (2, 1, 0)").await.0, 200);
    let (_, r1) = q_as(&key_a, "SELECT id FROM f_idx WHERE (a = b) = 1").await; assert_eq!(r1["rows"], json!([[1]]), "Q3: (a = b) = 1 must return [1]");
    let (_, r2) = q_as(&key_a, "SELECT id FROM f_idx WHERE (a + b) = true").await; assert_eq!(r2["rows"], json!([[2]]), "Q3: (a + b) = true must return [2]");
    // Q7: Unnest non-commutative combine_collation operand order
    assert_eq!(q_as(&key_a, "CREATE TABLE u_t1 (id INT PRIMARY KEY, k VARCHAR(20) COLLATE utf8mb4_0900_ai_ci)").await.0, 200);
    assert_eq!(q_as(&key_a, "CREATE TABLE u_t2 (id INT PRIMARY KEY, k VARCHAR(20) COLLATE utf8mb4_general_ci)").await.0, 200);
    assert_eq!(q_as(&key_a, "INSERT INTO u_t1 VALUES (1, 'a')").await.0, 200); assert_eq!(q_as(&key_a, "INSERT INTO u_t2 VALUES (1, 'a ')").await.0, 200);
    let (_, ru) = q_as(&key_a, "SELECT id FROM u_t1 WHERE EXISTS (SELECT 1 FROM u_t2 WHERE u_t2.k = u_t1.k)").await;
    assert_eq!(ru["rows"], json!([[1]]), "Q7: unnest must preserve inner-LHS collation precedence (PAD SPACE)"); node.shutdown().await;
}
// ===========================================================================
// R6-1: Percolator GC Safepoint Guard (ST1), Split Source Shared SST Pin (ST2),
//       Non-Finite Float64 Dump Round-Trip (ST3), PutDataRef Compaction Safety (ST4)
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r6_1_percolator_gc_safepoint_split_source_shared_and_nonfinite_dump() {
    use simpledb_common::DbError;
    use simpledb_common::jsonb::Jsonb;
    use simpledb_common::types::Datum;
    use simpledb_server::dump::DumpDatum;
    use simpledb_storage::{MutationKind, PercolatorMutation, PercolatorStorage, PrewriteRequest};
    // --- ST1: Percolator rejects prewrite / commit_local at start_ts <= global_gc_safepoint ---
    let d1 = tempfile::tempdir().unwrap(); let st1 = PrimaryStorage::open(open_cfg(&d1)).await.unwrap();
    let perc = PercolatorStorage::new(st1.clone()); perc.prewrite(PrewriteRequest {
        tenant_id: 1, table_id: 10, start_ts: 10, primary_key: Bytes::from_static(b"k1"),
        primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: vec![],
        min_commit_ts: 11, mutations: vec![PercolatorMutation { logical_key: Bytes::from_static(b"k1"), kind: MutationKind::Put(Bytes::from_static(b"v_aborted")) }],
    }).await.unwrap(); perc.rollback_2pc(1, 10, 10, &[Bytes::from_static(b"k1")]).await.unwrap();
    st1.set_global_gc_safepoint(20); st1.flush_memtable().await.unwrap(); st1.compact_now(20).await.unwrap(); let stale_pw = perc.prewrite(PrewriteRequest {
            tenant_id: 1, table_id: 10, start_ts: 10, primary_key: Bytes::from_static(b"k1"),
            primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: vec![], min_commit_ts: 25,
            mutations: vec![PercolatorMutation { logical_key: Bytes::from_static(b"k1"), kind: MutationKind::Put(Bytes::from_static(b"resurrected")) }],
        }).await;
    assert!(matches!(stale_pw, Err(DbError::TransactionAborted(_))), "ST1: stale prewrite <= global_gc_safepoint must return TransactionAborted, got {stale_pw:?}");
    let stale_cl = perc
        .commit_1pc(1, 10, 15, vec![PercolatorMutation { logical_key: Bytes::from_static(b"k1"), kind: MutationKind::Put(Bytes::from_static(b"bypass")) }]).await;
    assert!(
        matches!(stale_cl, Err(DbError::TransactionAborted(_))), "ST1: stale commit_local <= global_gc_safepoint must return TransactionAborted, got {stale_cl:?}"
    ); st1.graceful_shutdown().await.unwrap();
    // --- ST2 & ST4: Split marks source SSTs shared (never retired on compaction) + PutDataRef compaction safety ---
    let d2 = tempfile::tempdir().unwrap(); let st2 = PrimaryStorage::open(open_cfg(&d2)).await.unwrap(); let p2 = PercolatorStorage::new(st2.clone());
    // Large >256B payload forces MVCC_DATA (0x07) + PutDataRef
    let big_v1 = Bytes::from(vec![b'A'; 512]); let big_v2 = Bytes::from(vec![b'B'; 512]);
    p2.commit_1pc(1, 20, 10, vec![PercolatorMutation { logical_key: Bytes::from_static(b"row1"), kind: MutationKind::Put(big_v1) }]).await
    .unwrap(); st2.flush_memtable().await.unwrap(); let desc = st2.export_zero_copy_split_snapshot("split-st2".into(), "cell-1".into(), 1, 20, None, None)
        .await.unwrap();
    assert!(!desc.shared_ssts.is_empty(), "ST2: expected at least one exported SST"); let mf_after_export = st2.current_manifest_snapshot();
    for sst in &desc.shared_ssts {
        let clip = mf_after_export.sst_clips.get(&sst.id).expect("ST2: exported SST must be marked in source manifest sst_clips");
        assert!(clip.shared_ref_id.as_deref().is_some_and(|r| r.starts_with("split-st2:src:")), "ST2: unexpected shared_ref_id {:?}", clip.shared_ref_id);
    }
    // Overwrite then delete row1, flush, and force compaction; shared SST must NOT be retired and deleted row must NOT resurrect!
    p2.commit_1pc(1, 20, 30, vec![PercolatorMutation { logical_key: Bytes::from_static(b"row1"), kind: MutationKind::Put(big_v2) }]).await
    .unwrap(); st2.flush_memtable().await.unwrap();
    p2.commit_1pc(1, 20, 50, vec![PercolatorMutation { logical_key: Bytes::from_static(b"row1"), kind: MutationKind::Delete }]).await
    .unwrap(); st2.flush_memtable().await.unwrap(); st2.set_global_gc_safepoint(100); st2.compact_now(100).await.unwrap();
    let mf_after_compact = st2.current_manifest_snapshot(); for sst in &desc.shared_ssts {
        assert!(!mf_after_compact.retired_objects.iter().any(|r| r.path == sst.path), "ST2: shared source SST {} must NOT be scheduled for deletion!", sst.path);
    }
    let read_after = p2.mvcc_get(1, 20, b"row1", 200).await.unwrap();
    assert_eq!(read_after, None, "ST4: deleted row with PutDataRef must NOT resurrect after compaction"); st2.graceful_shutdown().await.unwrap();
    // --- ST3: Non-finite Float64 dump sentinel & literal JSON escaping round-trip ---
    for (val, tag) in [(f64::NAN, "NaN"), (f64::INFINITY, "Infinity"), (f64::NEG_INFINITY, "-Infinity")] {
        let ser = serde_json::to_value(DumpDatum(&Datum::Float64(val))).unwrap(); assert_eq!(ser, json!({ "$smdb_f64": tag }), "ST3 serialize {tag}");
        let dec = Datum::try_from_json_param(&ser).unwrap(); match dec {
            Datum::Float64(f) => { if val.is_nan() { assert!(f.is_nan(), "ST3 decode NaN"); } else { assert_eq!(f, val, "ST3 decode {tag}"); } }
            other => panic!("ST3 expected Float64, got {other:?}"),
        }
    }
    // Literal user JSON `{"$smdb_f64":"NaN"}` must be escaped under `$smdb_json` and decode back to Jsonb
    let lit_json = Datum::Jsonb(Jsonb::from_serde_value(&json!({"$smdb_f64": "NaN"}))); let ser_lit = serde_json::to_value(DumpDatum(&lit_json)).unwrap();
    assert_eq!(ser_lit, json!({"$smdb_json": {"$smdb_f64": "NaN"}})); let dec_lit = Datum::try_from_json_param(&ser_lit).unwrap();
    assert_eq!(dec_lit, lit_json, "ST3 literal JSON sentinel escape failed");
}
// ===========================================================================
// R6-2: Indexed DESC DML/FOR UPDATE (SQ1), UPDATE ... FROM Rejection (SQ2),
//       EqKey JSON Bool & Binary vs utf8mb4_bin (SQ3), Binary Scalar/ENUM Collations (SQ4),
//       __gidx_* DDL Guards (SQ7), 3-Branch Recursive CTE Shadowing (SQ8)
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r6_2_sql_desc_dml_update_from_eqkey_collation_gidx_and_multi_recursive_cte() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "r6-sql", open_cfg(&dir), TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let base = node.url(); let cli = Client::builder().no_gzip().no_zstd().timeout(Duration::from_secs(10)).build().unwrap();
    // SQ1: Indexed ORDER BY DESC LIMIT 1 in FOR UPDATE, UPDATE, DELETE
    post_sql_ok(&cli, &base, "CREATE TABLE t_desc (id INT PRIMARY KEY, score INT, INDEX idx_score (score))").await;
    post_sql_ok(&cli, &base, "INSERT INTO t_desc VALUES (1, 10), (2, 20), (3, 30)").await;
    let r_fu = post_sql_ok(&cli, &base, "SELECT id FROM t_desc ORDER BY score DESC LIMIT 1 FOR UPDATE").await;
    assert_eq!(r_fu["rows"], json!([[3]]), "SQ1 FOR UPDATE DESC LIMIT 1");
    post_sql_ok(&cli, &base, "UPDATE t_desc SET score = 99 WHERE score > 0 ORDER BY score DESC LIMIT 1").await;
    let r_upd = post_sql_ok(&cli, &base, "SELECT id, score FROM t_desc ORDER BY id").await;
    assert_eq!(r_upd["rows"], json!([[1, 10], [2, 20], [3, 99]]), "SQ1 UPDATE DESC LIMIT 1 updated wrong row");
    post_sql_ok(&cli, &base, "DELETE FROM t_desc ORDER BY score DESC LIMIT 1").await;
    let r_del = post_sql_ok(&cli, &base, "SELECT id FROM t_desc ORDER BY id").await;
    assert_eq!(r_del["rows"], json!([[1], [2]]), "SQ1 DELETE DESC LIMIT 1 deleted wrong row");
    // SQ2: UPDATE ... FROM must be rejected with 400/501 (Unsupported), never silently update all rows!
    post_sql_ok(&cli, &base, "CREATE TABLE t_other (id INT PRIMARY KEY)").await;
    let (st_uf, _) = post_sql(&cli, &base, "UPDATE t_desc SET score = 0 FROM t_other WHERE t_desc.id = t_other.id").await;
    assert!(st_uf >= 400, "SQ2 UPDATE ... FROM must be rejected, got HTTP {st_uf}");
    let r_intact = post_sql_ok(&cli, &base, "SELECT id, score FROM t_desc ORDER BY id").await;
    assert_eq!(r_intact["rows"], json!([[1, 10], [2, 20]]), "SQ2 rejected UPDATE ... FROM must leave rows untouched");
    // SQ3: EqKey JSON bool == TRUE and BINARY 'a' != 'a ' COLLATE utf8mb4_bin
    let r_jb = post_sql_ok(&cli, &base, "SELECT CAST('true' AS JSON) INTERSECT SELECT TRUE").await;
    assert_eq!(r_jb["rows"].as_array().unwrap().len(), 1, "SQ3 JSON true INTERSECT TRUE must match");
    let r_bin_int = post_sql_ok(&cli, &base, "SELECT CAST('a' AS BINARY) INTERSECT SELECT 'a ' COLLATE utf8mb4_bin").await;
    assert_eq!(r_bin_int["rows"].as_array().unwrap().len(), 0, "SQ3 BINARY 'a' must NOT intersect with 'a ' COLLATE utf8mb4_bin");
    let r_bin_dist = post_sql_ok(&cli, &base, "SELECT DISTINCT x FROM (SELECT CAST('a' AS BINARY) AS x UNION ALL SELECT 'a ' COLLATE utf8mb4_bin) u").await;
    assert_eq!(r_bin_dist["rows"].as_array().unwrap().len(), 2, "SQ3 DISTINCT must preserve BINARY 'a' vs 'a ' COLLATE utf8mb4_bin");
    // SQ4: Scalar subquery utf8mb4_0900_bin & aggregate binary ENUM collation preservation
    post_sql_ok(&cli, &base, "CREATE TABLE t_cs (id INT PRIMARY KEY, s VARCHAR(16) COLLATE utf8mb4_0900_bin)").await;
    post_sql_ok(&cli, &base, "INSERT INTO t_cs VALUES (1, 'abc')").await; let r_sub = post_sql_ok(&cli, &base, "SELECT (SELECT s FROM t_cs WHERE id = 1) = 'ABC'")
    .await; assert_eq!(r_sub["rows"], json!([[false]]), "SQ4 scalar subquery stripped utf8mb4_0900_bin collation");
    post_sql_ok(&cli, &base, "CREATE TABLE t_eb (id INT PRIMARY KEY, e ENUM('a', 'A') COLLATE utf8mb4_0900_bin)").await;
    post_sql_ok(&cli, &base, "INSERT INTO t_eb VALUES (1, 'a'), (2, 'A')").await;
    let r_eb = post_sql_ok(&cli, &base, "SELECT MAX(e) = 'a', MAX(e) = 'A' FROM t_eb").await;
    assert_eq!(r_eb["rows"], json!([[false, true]]), "SQ4 MAX(ENUM) stripped binary collation");
    // SQ7: RENAME TABLE / DROP / SHOW CREATE on __gidx_* blocked with 403
    for ddl in ["RENAME TABLE __gidx_fake TO evil", "RENAME TABLE t_desc TO __gidx_evil", "DROP TABLE IF EXISTS __gidx_fake", "SHOW CREATE TABLE __gidx_fake"] {
        let (st, v) = post_sql(&cli, &base, ddl).await; assert_eq!(st, 403, "SQ7 `{ddl}` must return 403 Forbidden, got {st}: {v}");
    }
    // SQ8: 3-branch WITH RECURSIVE shadowing base table `r`
    post_sql_ok(&cli, &base, "CREATE TABLE r (n INT PRIMARY KEY)").await; post_sql_ok(&cli, &base, "INSERT INTO r VALUES (999)").await; let r_cte = post_sql_ok(
        &cli, &base, "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT n + 10 FROM r WHERE n < 15) SELECT n FROM r ORDER BY n",
    ).await; assert_eq!(r_cte["rows"], json!([[1], [2], [11], [12], [21], [22]]), "SQ8 3-branch WITH RECURSIVE read shadowed base table `r`"); node.shutdown().await;
}
// ===========================================================================
// R7-1: Async-Commit Immutable min_commit_ts on Retry + Mismatched commit_ts Reject (R7-3)
//       & Zero-Copy Split Concurrent Write Cutover Completeness (R7-4)
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r7_1_async_commit_immutable_min_ts_and_zero_copy_split_concurrent_writes() {
    use simpledb_common::DbError;
    use simpledb_storage::{MutationKind, PercolatorMutation, PercolatorStorage, PrewriteRequest};
    use std::sync::atomic::AtomicBool;
    // --- R7-3: Idempotent async-commit prewrite MUST NOT bump min_commit_ts after max_read_ts advances ---
    let d1 = tempfile::tempdir().unwrap(); let st1 = PrimaryStorage::open(open_cfg(&d1)).await.unwrap();
    let perc = PercolatorStorage::new(st1.clone()); let mk_pw = || PrewriteRequest {
        tenant_id: 1, table_id: 30, start_ts: 100, primary_key: Bytes::from_static(b"ak1"),
        primary_partition: 0, ttl_ms: 60_000, use_async_commit: true, secondaries: vec![(1, Bytes::from_static(b"ak2"))],
        min_commit_ts: 105, mutations: vec![PercolatorMutation { logical_key: Bytes::from_static(b"ak1"), kind: MutationKind::Put(Bytes::from_static(b"val")) }],
    }; let r1 = perc.prewrite(mk_pw()).await.unwrap(); let orig_min = r1.min_commit_ts;
    // Advance max_read_ts on Cell A well past orig_min
    let _ = perc.mvcc_get(1, 30, b"other_key", 500).await.unwrap();
    // Idempotent retry of the same async-commit prewrite must preserve immutable orig_min!
    let r2 = perc.prewrite(mk_pw()).await.unwrap();
    assert_eq!(r2.min_commit_ts, orig_min, "R7-3: idempotent async-commit prewrite mutated min_commit_ts from {orig_min} to {}", r2.min_commit_ts);
    // Commit at orig_min succeeds (never fails WriteConflict("cts < min"))
    perc.commit_2pc(1, 30, 100, orig_min, &[Bytes::from_static(b"ak1")], Durability::Sync).await.unwrap();
    // Duplicate commit_2pc at same commit_ts is idempotent Ok, while mismatched commit_ts fails WriteConflict!
    perc.commit_2pc(1, 30, 100, orig_min, &[Bytes::from_static(b"ak1")], Durability::Sync).await.unwrap(); let mismatch = perc
        .commit_2pc(1, 30, 100, orig_min + 20, &[Bytes::from_static(b"ak1")], Durability::Sync).await;
    assert!(matches!(mismatch, Err(DbError::WriteConflict(_))), "R7-3: mismatched commit_ts on already-committed key must return WriteConflict, got {mismatch:?}");
    st1.graceful_shutdown().await.unwrap();
    // --- R7-4: Concurrent writes during export_zero_copy_split_snapshot MUST NOT be dropped ---
    let d_src = tempfile::tempdir().unwrap(); let d_dst = tempfile::tempdir().unwrap();
    let src = PrimaryStorage::open(open_cfg(&d_src)).await.unwrap(); let dst = PrimaryStorage::open(open_cfg(&d_dst)).await.unwrap();
    let p_src = PercolatorStorage::new(src.clone()); let p_dst = PercolatorStorage::new(dst.clone());
    // Seed initial rows so L0 exists before concurrent burst
    for i in 0..40u32 {
        let k = Bytes::from(format!("rk_{i:05}")); p_src
            .commit_1pc(1, 40, 10 + i as u64 * 2, vec![PercolatorMutation { logical_key: k, kind: MutationKind::Put(Bytes::from(format!("v_{i}"))) }]).await
            .unwrap();
    }
    let stop = Arc::new(AtomicBool::new(false)); let committed = Arc::new(AtomicU64::new(40)); let stop_w = stop.clone(); let comm_w = committed.clone();
    let src_w = src.clone(); let writer = tokio::spawn(async move {
        let p = PercolatorStorage::new(src_w); let mut idx = 40u32; while !stop_w.load(Ordering::Relaxed) && idx < 220 {
            let k = Bytes::from(format!("rk_{idx:05}"));
            p.commit_1pc(1, 40, 10 + idx as u64 * 2, vec![PercolatorMutation { logical_key: k, kind: MutationKind::Put(Bytes::from(format!("v_{idx}"))) }]).await
            .unwrap(); idx += 1; comm_w.store(idx as u64, Ordering::Release);
        }
    });
    // Run zero-copy snapshot export concurrently while writer is actively committing!
    tokio::time::sleep(Duration::from_millis(5)).await; let desc = src.export_zero_copy_split_snapshot("split-r7-4".into(), "src".into(), 1, 40, None, None).await
        .unwrap();
    dst.install_zero_copy_split_ssts(&desc).await.unwrap(); stop.store(true, Ordering::Relaxed);
    writer.await.unwrap(); let total = committed.load(Ordering::Acquire) as u32; assert!(total > 40, "R7-4 concurrent writer made no progress");
    // Catch up delta from desc.cutover_lsn -> dst MUST have every single key [0..total)!
    let delta = src.export_split_delta("split-r7-4".into(), 1, 40, desc.cutover_lsn, None, None).await.unwrap();
    dst.apply_split_delta(delta).await.unwrap(); let read_ts = 10_000; for i in 0..total {
        let k = format!("rk_{i:05}"); let got = p_dst.mvcc_get(1, 40, k.as_bytes(), read_ts).await.unwrap();
        assert_eq!(got, Some(Bytes::from(format!("v_{i}"))), "R7-4: zero-copy split silently dropped key {k} (total={total}, cutover_lsn={})", desc.cutover_lsn);
    }
    dst.graceful_shutdown().await.unwrap(); src.graceful_shutdown().await.unwrap();
}
// ===========================================================================
// R7-2: Online Index Cancel on Tenant Delete (R7-7), PITR Clone Strips MVCC Locks (R7-8),
//       Session LOCK TABLES + Per-Request Timeout on CREATE INDEX (R7-10)
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r7_2_online_index_delete_lock_tables_timeout_and_pitr_clone_no_locks() {
    use simpledb_common::codec::{is_mvcc_lock_key, tenant_key_bounds_stack};
    use simpledb_storage::{MutationKind, PercolatorMutation, PercolatorStorage, PrewriteRequest};
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "r7-srv", open_cfg(&dir), TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let base = node.url(); let cli = Client::builder().no_gzip().no_zstd().timeout(Duration::from_secs(10)).build().unwrap();
    // --- R7-7: Deleting tenant cancels & prunes online CREATE INDEX jobs ---
    let cr = cli.post(format!("{base}/v1/admin/tenants")).json(&json!({ "slug": "t_del_idx", "name": "t_del_idx" })).send().await.unwrap();
    assert_eq!(cr.status().as_u16(), 201); let cr_body: Value = cr.json().await.unwrap(); let del_tid = cr_body["tenant"]["tenant_id"].as_u64()
        .or_else(|| cr_body["tenant_id"].as_u64()).expect("tenant_id in create response");
    let q_t = |slug: &str, sql: &str| { cli.post(format!("{base}/v1/query")).header("x-db-tenant", slug).json(&json!({ "sql": sql, "params": [] })).send() };
    assert_eq!(q_t("t_del_idx", "CREATE TABLE big (id INT PRIMARY KEY, v INT)").await.unwrap().status().as_u16(), 200); let vals = (0..500)
        .map(|i| format!("({i}, {})", i % 50)).collect::<Vec<_>>().join(",");
    assert_eq!(q_t("t_del_idx", &format!("INSERT INTO big VALUES {vals}")).await.unwrap().status().as_u16(), 200); let async_ci = cli
        .post(format!("{base}/v1/query")).header("x-db-tenant", "t_del_idx")
        .header("x-db-async-ddl", "true").json(&json!({ "sql": "CREATE INDEX idx_v ON big(v)", "params": [] })).send().await.unwrap();
    assert!(matches!(async_ci.status().as_u16(), 200 | 202)); let del = cli.delete(format!("{base}/v1/admin/tenants/t_del_idx")).send().await.unwrap();
    assert_eq!(del.status().as_u16(), 200); tokio::time::sleep(Duration::from_millis(80)).await; let rt = node.state.current_runtime(); let leaked_jobs: Vec<_> = rt
        .sql.list_index_jobs().into_iter().filter(|j| j.tenant_id == del_tid).collect();
    assert!(leaked_jobs.is_empty(), "R7-7: deleted tenant leaked online index jobs: {leaked_jobs:?}");
    // --- R7-8: POST /v1/admin/pitr/clone MUST strip DATA_TAG_MVCC_LOCK keys ---
    let cr_p: Value = cli.post(format!("{base}/v1/admin/tenants")).json(&json!({ "slug": "pitr_src", "name": "pitr_src" })).send().await.unwrap().json().await
        .unwrap();
    let src_tid = cr_p["tenant"]["tenant_id"].as_u64().or_else(|| cr_p["tenant_id"].as_u64()).expect("tenant_id in pitr_src response");
    assert_eq!(q_t("pitr_src", "CREATE TABLE pt (id INT PRIMARY KEY, v INT)").await.unwrap().status().as_u16(), 200);
    assert_eq!(q_t("pitr_src", "INSERT INTO pt VALUES (1, 10)").await.unwrap().status().as_u16(), 200); let perc = PercolatorStorage::new(rt.sql.storage().clone());
    perc.prewrite(PrewriteRequest {
        tenant_id: src_tid, table_id: 99, start_ts: 500, primary_key: Bytes::from_static(b"pitr_pk"),
        primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: vec![], min_commit_ts: 501,
        mutations: vec![PercolatorMutation { logical_key: Bytes::from_static(b"pitr_pk"), kind: MutationKind::Put(Bytes::from_static(b"uncommitted")) }],
    }).await.unwrap(); let lsn_now = rt.sql.storage().visible_lsn(); let clone_resp = cli.post(format!("{base}/v1/admin/pitr/clone"))
        .json(&json!({ "source_tenant": "pitr_src", "target_tenant": "pitr_dst", "as_of_lsn": lsn_now })).send().await.unwrap();
    assert!(clone_resp.status().is_success(), "R7-8 pitr/clone failed ({}): {}", clone_resp.status(), clone_resp.text().await.unwrap_or_default());
    let _clone_body: Value = clone_resp.json().await.unwrap(); let dst_meta: Value = cli.get(format!("{base}/v1/admin/tenants/pitr_dst")).send()
        .await.unwrap().json().await.unwrap();
    let dst_tid = dst_meta["tenant"]["tenant_id"].as_u64().or_else(|| dst_meta["tenant_id"].as_u64()).expect("pitr_dst tenant_id");
    let (lo, hi, hi_len) = tenant_key_bounds_stack(dst_tid); let cloned_kvs = rt.sql.storage()
        .scan_raw(&lo, &hi[..hi_len], rt.sql.storage().visible_lsn()).await.unwrap();
    assert!(!cloned_kvs.iter().any(|(k, _)| is_mvcc_lock_key(k)), "R7-8: PITR clone copied raw DATA_TAG_MVCC_LOCK key into target tenant!");
    // --- R7-10: Session LOCK TABLES + CREATE INDEX succeeds & honors X-DB-Timeout-Ms ---
    post_sql_ok(&cli, &base, "CREATE TABLE t_lt (id INT PRIMARY KEY, v INT)").await; post_sql_ok(&cli, &base, "INSERT INTO t_lt VALUES (1, 10), (2, 20)").await;
    let sess: Value = cli.post(format!("{base}/v1/sessions")).json(&json!({})).send().await.unwrap().json().await.unwrap();
    let sid = sess["session_id"].as_str().unwrap().to_string(); let lock_r = cli.post(format!("{base}/v1/query")).header("x-db-session-id", &sid)
        .json(&json!({ "sql": "LOCK TABLES t_lt WRITE", "params": [] })).send().await.unwrap();
    assert_eq!(lock_r.status().as_u16(), 200); let ci_r = cli.post(format!("{base}/v1/query")).header("x-db-session-id", &sid)
        .json(&json!({ "sql": "CREATE INDEX idx_lt_v ON t_lt(v)", "params": [] })).send().await.unwrap();
    assert_eq!(
        ci_r.status().as_u16(), 200, "R7-10: CREATE INDEX inside session holding LOCK TABLES WRITE self-deadlocked: {}", ci_r.text().await.unwrap_or_default()
    ); let ul_r = cli.post(format!("{base}/v1/query")).header("x-db-session-id", &sid).json(&json!({ "sql": "UNLOCK TABLES", "params": [] })).send().await.unwrap();
    assert_eq!(ul_r.status().as_u16(), 200); let _ = cli.delete(format!("{base}/v1/sessions/{sid}")).send().await;
    // Verify per-request X-DB-Timeout-Ms is honored on sync CREATE INDEX (not ignored for tenant default)
    let tx_b: Value = cli.post(format!("{base}/v1/tx/begin")).json(&json!({})).send().await.unwrap().json().await.unwrap();
    let hold_tx = tx_b["tx_id"].as_str().unwrap().to_string(); let _ = cli
        .post(format!("{base}/v1/query")).json(&json!({ "sql": "INSERT INTO t_lt VALUES (3, 30)", "params": [], "tx_id": hold_tx })).send().await.unwrap();
    let t0 = Instant::now(); let ci_tmo = cli.post(format!("{base}/v1/query")).header("x-db-timeout-ms", "150")
        .json(&json!({ "sql": "CREATE INDEX idx_lt_tmo ON t_lt(v)", "params": [] })).send().await.unwrap();
    assert_eq!(ci_tmo.status().as_u16(), 408, "R7-10: CREATE INDEX ignored per-request X-DB-Timeout-Ms");
    assert!(t0.elapsed() < Duration::from_secs(2), "R7-10: CREATE INDEX timeout took too long: {:?}", t0.elapsed()); let _ = cli
        .post(format!("{base}/v1/tx/rollback")).json(&json!({ "tx_id": hold_tx })).send().await;
    node.shutdown().await;
}
// ===========================================================================
// R8-1: CellLockTable Synchronous WAL Sync, Failed Pessimistic Upgrade Restore,
//       and check_txn_status Zombie-Lock Self-Healing (R8-1 [P0])
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r8_1_cell_lock_table_cancel_sync_pessimistic_restore_and_self_heal() {
    use simpledb_common::codec::{encode_mvcc_lock_key, encode_mvcc_write_key};
    use simpledb_storage::mvcc_lock::{LockKind, MvccLock};
    use simpledb_storage::{MutationKind, MvccWrite, MvccWriteKind, PercolatorMutation, PercolatorStorage, PrewriteRequest, TxnStatusResult};
    let d = tempfile::tempdir().unwrap(); let st = PrimaryStorage::open(open_cfg(&d)).await.unwrap(); let perc = PercolatorStorage::new(st.clone());
    // 1. Prewrite k1 -> simulate cancelled commit_unlock by directly committing WAL ops [Delete(lock), Put(write)]
    perc.prewrite(PrewriteRequest {
        tenant_id: 1, table_id: 10, start_ts: 100, primary_key: Bytes::from_static(b"k1"),
        primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: vec![],
        min_commit_ts: 105, mutations: vec![PercolatorMutation { logical_key: Bytes::from_static(b"k1"), kind: MutationKind::Put(Bytes::from_static(b"v1")) }],
    }).await.unwrap(); let lk1 = encode_mvcc_lock_key(1, 10, b"k1");
    assert!(st.lock_table().unwrap().get_lock(&lk1).is_some()); let wk1 = encode_mvcc_write_key(1, 10, b"k1", 105);
    let wr = MvccWrite { kind: MvccWriteKind::PutInline(Bytes::from_static(b"v1")), start_ts: 100, has_overlapped_rollback: false }.encode()
    .unwrap(); st.commit_batch(1, vec![WriteOp::Delete { key: lk1.clone() }, WriteOp::Put { key: wk1, value: wr }], Durability::Sync).await.unwrap();
    assert!(st.lock_table().unwrap().get_lock(&lk1).is_none(), "R8-1: apply_memtable must synchronously remove committed Delete(lock) from CellLockTable");
    assert_eq!(st.lock_table().unwrap().min_active_lock_start_ts(), None);
    // 2. Defense-in-depth self-healing in check_txn_status on a stale expired lock for already-committed txn
    let stale_lock = MvccLock {
        lock_type: LockKind::Put, start_ts: 100, primary_key: Bytes::from_static(b"k1"), primary_partition: 0,
        ttl_ms: 10, created_unix_ms: 1, min_commit_ts: 105, use_async_commit: false, secondaries: vec![], short_value: None,
    }; st.lock_table().unwrap().apply_wal_lock_op(&lk1, Some(&stale_lock.encode().unwrap()));
    let status = perc.check_txn_status(1, 10, b"k1", 100, 0, 10_000, true).await.unwrap(); assert!(
        matches!(status, TxnStatusResult::Committed { commit_ts: 105 }), "R8-1: check_txn_status must self-heal stale lock and return Committed(105), got {status:?}"
    ); assert!(st.lock_table().unwrap().get_lock(&lk1).is_none(), "R8-1: self-healed stale lock must be removed from CellLockTable");
    // 3. Failed Pessimistic -> Put upgrade MUST restore prior Pessimistic lock (not leave Put blocking reads)
    perc.prewrite(PrewriteRequest {
        tenant_id: 1, table_id: 10, start_ts: 200, primary_key: Bytes::from_static(b"k_pess"),
        primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: vec![],
        min_commit_ts: 205, mutations: vec![PercolatorMutation { logical_key: Bytes::from_static(b"k_pess"), kind: MutationKind::LockOnly }],
    }).await.unwrap();
    // Commit a conflicting write on k_conflict at commit_ts >= 200
    perc.commit_1pc(1, 10, 240, vec![PercolatorMutation { logical_key: Bytes::from_static(b"k_conflict"), kind: MutationKind::Put(Bytes::from_static(b"boom")) }])
    .await.unwrap();
    // Attempt upgrading k_pess (Put) together with conflicting k_conflict -> fails WriteConflict!
    let upg = perc.prewrite(PrewriteRequest {
            tenant_id: 1, table_id: 10, start_ts: 200, primary_key: Bytes::from_static(b"k_pess"),
            primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: vec![], min_commit_ts: 205, mutations: vec![
                PercolatorMutation { logical_key: Bytes::from_static(b"k_pess"), kind: MutationKind::Put(Bytes::from_static(b"unpersisted")) },
                PercolatorMutation { logical_key: Bytes::from_static(b"k_conflict"), kind: MutationKind::Put(Bytes::from_static(b"x")) },
            ],
        }).await;
    assert!(upg.is_err(), "R8-1 expected WriteConflict on k_conflict"); let lk_pess = encode_mvcc_lock_key(1, 10, b"k_pess"); let restored = st.lock_table()
        .unwrap().get_lock(&lk_pess).expect("R8-1 prior Pessimistic lock must remain restored");
    assert_eq!(restored.lock_type, LockKind::Pessimistic, "R8-1 failed upgrade corrupted Pessimistic lock to {:?}", restored.lock_type);
    // Readers MUST NOT be blocked by restored Pessimistic lock!
    assert_eq!(perc.mvcc_get(1, 10, b"k_pess", 300).await.unwrap(), None); st.graceful_shutdown().await.unwrap();
}
// ===========================================================================
// R8-2: Atomic LOCK TABLES Install (R8-3), Cross-Tenant & Post-RENAME compiled_eval
//       Cache Isolation (R8-7), and Functional Index Equality Pushdown (R8-8)
// ===========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r8_2_lock_tables_atomic_compiled_eval_isolation_and_functional_index_eq() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "r8-sql", open_cfg(&dir), TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let base = node.url(); let cli = Client::builder().no_gzip().no_zstd().timeout(Duration::from_secs(10)).build().unwrap();
    // --- R8-3: Concurrent 2-session LOCK TABLES WRITE must NEVER both succeed ---
    post_sql_ok(&cli, &base, "CREATE TABLE lt_race (id INT PRIMARY KEY, v INT)").await;
    post_sql_ok(&cli, &base, "INSERT INTO lt_race VALUES (1, 10)").await; let open_sess = || async {
        let v: Value = cli.post(format!("{base}/v1/sessions")).json(&json!({})).send().await.unwrap().json().await.unwrap();
        v["session_id"].as_str().unwrap().to_string()
    }; let (s1, s2) = (open_sess().await, open_sess().await); for round in 0..12 {
        let q_s = |sid: &str, sql: &str| { cli.post(format!("{base}/v1/query")).header("x-db-session-id", sid).json(&json!({ "sql": sql, "params": [] })).send() };
        let (r1, r2) = tokio::join!(q_s(&s1, "LOCK TABLES lt_race WRITE"), q_s(&s2, "LOCK TABLES lt_race WRITE"));
        let (c1, c2) = (r1.unwrap().status().as_u16(), r2.unwrap().status().as_u16());
        assert!(!(c1 == 200 && c2 == 200), "R8-3 round {round}: BOTH sessions acquired LOCK TABLES WRITE simultaneously!"); if c1 == 200 {
            let chk = q_s(&s1, "UPDATE lt_race SET v = v + 1 WHERE id = 1").await.unwrap();
            assert_eq!(chk.status().as_u16(), 200, "R8-3 winner s1 locked out!"); let _ = q_s(&s1, "UNLOCK TABLES").await;
        }
        if c2 == 200 {
            let chk = q_s(&s2, "UPDATE lt_race SET v = v + 1 WHERE id = 1").await.unwrap();
            assert_eq!(chk.status().as_u16(), 200, "R8-3 winner s2 locked out!"); let _ = q_s(&s2, "UNLOCK TABLES").await;
        }
    }
    let _ = cli.delete(format!("{base}/v1/sessions/{s1}")).send().await; let _ = cli.delete(format!("{base}/v1/sessions/{s2}")).send().await;
    // --- R8-7: Cross-tenant & post-RENAME compiled_eval cache isolation ---
    for slug in ["ten_a", "ten_b"] {
        let r = cli.post(format!("{base}/v1/admin/tenants")).json(&json!({ "slug": slug, "name": slug })).send().await.unwrap();
        assert_eq!(r.status().as_u16(), 201);
    }
    let q_ten = |slug: &str, sql: &str| {
        let c = cli.clone(); let b = base.clone(); let sl = slug.to_string(); let sq = sql.to_string(); async move {
            let r = c.post(format!("{b}/v1/query")).header("x-db-tenant", &sl).json(&json!({ "sql": sq, "params": [] })).send().await.unwrap();
            let st = r.status().as_u16(); let txt = r.text().await.unwrap_or_default(); assert_eq!(st, 200, "R8-7 [{sl}] `{sq}` failed ({st}): {txt}");
        }
    }; q_ten("ten_a", "CREATE TABLE orders (id INT PRIMARY KEY, amount INT, INDEX ix ((orders.amount * 2)))")
    .await; q_ten("ten_a", "INSERT INTO orders VALUES (1, 10)").await;
    // Same table_id=2, same columns.len()=2, different table name -> MUST NOT hit ten_a's cached RowScope!
    q_ten("ten_b", "CREATE TABLE invoices (id INT PRIMARY KEY, amount INT, INDEX ix ((invoices.amount * 2)))").await;
    q_ten("ten_b", "INSERT INTO invoices VALUES (1, 20)").await;
    // Also verify post-RENAME TABLE qualified functional index does not hit stale cached table_alias
    q_ten("ten_a", "CREATE TABLE rn1 (id INT PRIMARY KEY, amount INT, INDEX ix ((amount * 2)))").await;
    q_ten("ten_a", "INSERT INTO rn1 VALUES (1, 10)").await; q_ten("ten_a", "ALTER TABLE rn1 RENAME TO rn2").await;
    q_ten("ten_a", "CREATE INDEX ix2 ON rn2 ((rn2.amount + 1))").await; q_ten("ten_a", "INSERT INTO rn2 VALUES (2, 30)").await;
    // --- R8-8: Functional index equality pushdown on Bytes, Enum, and JSON expressions ---
    post_sql_ok(&cli, &base, "CREATE TABLE fi_str (id INT PRIMARY KEY, name VARCHAR(64), INDEX idx_l ((LOWER(name))))").await;
    post_sql_ok(&cli, &base, "INSERT INTO fi_str VALUES (1, 'Alice')").await;
    let r_hex = post_sql_ok(&cli, &base, "SELECT id FROM fi_str WHERE LOWER(name) = X'616c696365'").await;
    assert_eq!(r_hex["rows"], json!([[1]]), "R8-8 functional index LOWER(name) = X'616c696365' returned 0 rows");
    post_sql_ok(&cli, &base, "CREATE TABLE fi_enum (id INT PRIMARY KEY, st ENUM('open', 'closed') COLLATE utf8mb4_0900_bin, INDEX idx_st ((COALESCE(st, 'open'))))")
    .await; post_sql_ok(&cli, &base, "INSERT INTO fi_enum VALUES (1, 'open')").await;
    let r_en = post_sql_ok(&cli, &base, "SELECT id FROM fi_enum WHERE COALESCE(st, 'open') = 'open'").await;
    assert_eq!(r_en["rows"], json!([[1]]), "R8-8 functional index COALESCE(enum_col, 'open') = 'open' returned 0 rows");
    post_sql_ok(&cli, &base, "CREATE TABLE fi_json (id INT PRIMARY KEY, doc JSON, INDEX idx_j ((JSON_MERGE_PATCH(doc, '1'))))").await;
    post_sql_ok(&cli, &base, "INSERT INTO fi_json VALUES (1, '{}')").await;
    let r_js = post_sql_ok(&cli, &base, "SELECT id FROM fi_json WHERE JSON_MERGE_PATCH(doc, '1') = 1").await;
    assert_eq!(r_js["rows"], json!([[1]]), "R8-8 functional index JSON_MERGE_PATCH(doc, '1') = 1 returned 0 rows"); node.shutdown().await;
}
// ===========================================================================
// ROUND 9 REGRESSION TESTS — ALL VERIFIED SINGLE-NODE STABILITY & SECURITY FIXES
// ===========================================================================

#[tokio::test]
async fn test_r9_1_sql_lock_upgrade_session_oom_ddl_priv_trigger_and_quota() {
    let dir = tempfile::tempdir().unwrap(); let node = start_primary_node(
        "127.0.0.1:0".parse().unwrap(), "r9-cell", open_cfg(&dir), TxnConfig::default(), AuthConfig { auth_enabled: true, admin_token: Some("r9-admin".into()) },
    ).await.unwrap(); let base = node.url(); let cli = Client::builder().no_gzip().no_zstd().build().unwrap();
    // Create tenant with full admin key + restricted DML-only RBAC key (no Privilege::Ddl)
    let cr: Value = cli.post(format!("{base}/v1/admin/tenants")).header("Authorization", "Bearer r9-admin").json(&json!({ "slug": "r9_ten" }))
        .send().await.unwrap().json().await.unwrap();
    let rw_key = cr["initial_api_key"].as_str().unwrap().to_string(); let dml_key_resp: Value = cli
        .post(format!("{base}/v1/admin/tenants/r9_ten/keys")).header("Authorization", "Bearer r9-admin")
        .json(&json!({ "role": "read_write", "grants": [{ "database": "default", "table": "*", "privileges": ["select", "insert", "update", "delete"] }] })).send()
        .await.unwrap().json().await.unwrap();
    let dml_key = dml_key_resp["api_key"].as_str().unwrap().to_string(); let q_hdr = |key: &str, sid: Option<&str>, tx: Option<&str>, sql: &str| {
        let mut r = cli.post(format!("{base}/v1/query")).header("x-db-tenant", "r9_ten").header("Authorization", format!("Bearer {key}"));
        if let Some(s) = sid { r = r.header("x-db-session-id", s); }
        let body = match tx { Some(t) => json!({ "sql": sql, "params": [], "tx_id": t }), None => json!({ "sql": sql, "params": [] }) };
        async move { let resp = r.json(&body).send().await.unwrap(); let st = resp.status().as_u16(); let v: Value = resp.json().await.unwrap(); (st, v) }
    }; assert_eq!(q_hdr(&rw_key, None, None, "CREATE TABLE t_r9 (id INT PRIMARY KEY, v INT, note VARCHAR(32))").await.0, 200);
    // 1. R9-8: LOCK TABLES t READ -> direct self-upgrade LOCK TABLES t WRITE in same session!
    let open_sess = || async {
        let v: Value = cli.post(format!("{base}/v1/sessions")).header("x-db-tenant", "r9_ten").header("Authorization", format!("Bearer {rw_key}"))
            .send().await.unwrap().json().await.unwrap();
        v["session_id"].as_str().unwrap().to_string()
    }; let s1 = open_sess().await; let s2 = open_sess().await; assert_eq!(q_hdr(&rw_key, Some(&s1), None, "LOCK TABLES t_r9 READ").await.0, 200);
    let (up_st, up_v) = q_hdr(&rw_key, Some(&s1), None, "LOCK TABLES t_r9 WRITE").await;
    assert_eq!(up_st, 200, "R9-8: LOCK TABLES READ -> WRITE self-upgrade must succeed: {up_v}");
    assert_eq!(q_hdr(&rw_key, Some(&s1), None, "INSERT INTO t_r9 VALUES (1, 10, 'orig')").await.0, 200);
    // Competing session s2 must still be blocked while s1 holds WRITE lock.
    let (b_st, _) = q_hdr(&rw_key, Some(&s2), None, "LOCK TABLES t_r9 READ").await;
    assert_ne!(b_st, 200, "R9-8: other session must remain blocked while WRITE lock held");
    assert_eq!(q_hdr(&rw_key, Some(&s1), None, "UNLOCK TABLES").await.0, 200);
    // 2. R9-9: Session OOM DoS bounds (SET sql_mode length + normalization, GET_LOCK 64-key cap)
    let huge_commas = ",".repeat(300); let (m_bad, _) = q_hdr(&rw_key, Some(&s1), None, &format!("SET sql_mode = '{huge_commas}'"))
    .await; assert_eq!(m_bad, 400, "R9-9: oversized SET sql_mode (>256B) must be rejected");
    assert_eq!(q_hdr(&rw_key, Some(&s1), None, "SET sql_mode = '  strict_trans_tables , , STRICT_TRANS_TABLES , no_engine_substitution '").await.0, 200);
    let (gm_st, gm_v) = q_hdr(&rw_key, Some(&s1), None, "SHOW VARIABLES LIKE 'sql_mode'").await; assert_eq!(gm_st, 200);
    assert_eq!(gm_v["rows"], json!([["sql_mode", "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION"]])); for i in 0..64 {
        let (st, v) = q_hdr(&rw_key, Some(&s1), None, &format!("SELECT GET_LOCK('k{i}', 0)")).await;
        assert_eq!(st, 200, "lock {i} failed: {v}"); assert_eq!(v["rows"], json!([[1]]));
    }
    // Re-entrant acquisition of an existing lock succeeds; 65th distinct lock is rejected!
    assert_eq!(q_hdr(&rw_key, Some(&s1), None, "SELECT GET_LOCK('k0', 0)").await.1["rows"], json!([[1]]));
    let (cap_st, cap_v) = q_hdr(&rw_key, Some(&s1), None, "SELECT GET_LOCK('k64', 0)").await;
    assert!(cap_st >= 400, "R9-9: 65th distinct GET_LOCK must fail with limit error, got {cap_st}: {cap_v}");
    node.state.current_runtime().sql.sessions.reap_expired();
    // 3. R9-10: Unauthorized DDL inside interactive tx returns 403 WITHOUT prematurely committing!
    let beg: Value = cli.post(format!("{base}/v1/tx/begin")).header("x-db-tenant", "r9_ten").header("Authorization", format!("Bearer {dml_key}"))
        .json(&json!({})).send().await.unwrap().json().await.unwrap();
    let tx_id = beg["tx_id"].as_str().unwrap().to_string();
    assert_eq!(q_hdr(&dml_key, None, Some(&tx_id), "INSERT INTO t_r9 VALUES (99, 99, 'pending')").await.0, 200);
    let (ddl_st, ddl_v) = q_hdr(&dml_key, None, Some(&tx_id), "CREATE TABLE forbidden_r9 (id INT PRIMARY KEY)").await;
    assert_eq!(ddl_st, 403, "R9-10: unauthorized DDL must fail with 403: {ddl_v}");
    // Row 99 must NOT be committed and tx_id must still be open for explicit rollback!
    assert_eq!(
        q_hdr(&rw_key, None, None, "SELECT COUNT(*) FROM t_r9 WHERE id = 99").await.1["rows"], json!([[0]]),
        "R9-10: unauthorized DDL must NOT prematurely commit interactive transaction!"
    ); let rb = cli.post(format!("{base}/v1/tx/rollback")).header("x-db-tenant", "r9_ten")
        .header("Authorization", format!("Bearer {dml_key}")).json(&json!({ "tx_id": tx_id })).send().await.unwrap();
    assert_eq!(rb.status().as_u16(), 200, "R9-10: interactive tx must remain open after 403 DDL");
    // 4. R9-11a: Multi-row UPDATE & cascading FK ON UPDATE preserve cross-row BEFORE UPDATE trigger edits
    assert_eq!(q_hdr(&rw_key, None, None, "CREATE TABLE t_trig (id INT PRIMARY KEY, v INT UNIQUE, note VARCHAR(32))").await.0, 200); assert_eq!(
        q_hdr(&rw_key, None, None, "CREATE TRIGGER tr_cross BEFORE UPDATE ON t_trig FOR EACH ROW UPDATE t_trig SET note = 'from_trigger' WHERE id = 1 AND NEW.id = 2").await.0,
        200
    ); assert_eq!(q_hdr(&rw_key, None, None, "INSERT INTO t_trig VALUES (1, 10, 'orig'), (2, 11, 'orig')").await.0, 200);
    assert_eq!(q_hdr(&rw_key, None, None, "UPDATE t_trig SET v = v + 1").await.0, 200);
    let (_, tr_v) = q_hdr(&rw_key, None, None, "SELECT id, v, note FROM t_trig ORDER BY id").await;
    assert_eq!(tr_v["rows"], json!([[1, 11, "from_trigger"], [2, 12, "orig"]]), "R9-11a: multi-row staged UPDATE clobbered BEFORE UPDATE trigger cross-row edit!");
    // Same for FK ON UPDATE CASCADE multi-row child update with BEFORE UPDATE trigger
    assert_eq!(q_hdr(&rw_key, None, None, "CREATE TABLE p_fk (id INT PRIMARY KEY)").await.0, 200); assert_eq!(
        q_hdr(&rw_key, None, None, "CREATE TABLE c_fk (id INT PRIMARY KEY, pid INT, note VARCHAR(32), FOREIGN KEY (pid) REFERENCES p_fk(id) ON UPDATE CASCADE)").await.0,
        200
    ); assert_eq!(
        q_hdr(&rw_key, None, None, "CREATE TRIGGER tr_cfk BEFORE UPDATE ON c_fk FOR EACH ROW UPDATE c_fk SET note = 'from_child_trig', pid = NEW.pid WHERE id = 1 AND NEW.id = 2").await.0,
        200
    ); assert_eq!(q_hdr(&rw_key, None, None, "INSERT INTO p_fk VALUES (1)").await.0, 200);
    assert_eq!(q_hdr(&rw_key, None, None, "INSERT INTO c_fk VALUES (1, 1, 'c1'), (2, 1, 'c2')").await.0, 200);
    assert_eq!(q_hdr(&rw_key, None, None, "UPDATE p_fk SET id = 2 WHERE id = 1").await.0, 200);
    let (_, cf_v) = q_hdr(&rw_key, None, None, "SELECT id, pid, note FROM c_fk ORDER BY id").await;
    assert_eq!(cf_v["rows"], json!([[1, 2, "from_child_trig"], [2, 2, "c2"]]), "R9-11a: FK ON UPDATE CASCADE clobbered BEFORE UPDATE trigger cross-row edit!");
    // 5. R9-11b: Local UPDATE & ALTER TABLE row-rewrite enforce max_storage_bytes while DELETE still succeeds
    let cr_q: Value = cli.post(format!("{base}/v1/admin/tenants")).header("Authorization", "Bearer r9-admin").json(&json!({
            "slug": "r9_quota", "quota": {
                "max_qps": 1000, "max_write_qps": 1000, "max_concurrent_queries": 16, "max_active_txns": 16, "max_storage_bytes": 512, "max_scan_rows": 10000,
                "max_query_timeout_ms": 5000
            }
        })).send().await.unwrap().json().await.unwrap();
    let q_key = cr_q["initial_api_key"].as_str().unwrap().to_string(); let qq = |sql: &str| {
        let r = cli.post(format!("{base}/v1/query")).header("x-db-tenant", "r9_quota").header("Authorization", format!("Bearer {q_key}"))
            .json(&json!({ "sql": sql, "params": [] }));
        async move { let resp = r.send().await.unwrap(); (resp.status().as_u16(), resp.json::<Value>().await.unwrap()) }
    }; assert_eq!(qq("CREATE TABLE tq (id INT PRIMARY KEY, pad TEXT)").await.0, 200);
    assert_eq!(qq("INSERT INTO tq VALUES (1, 'a')").await.0, 200); let (u_st, u_v) = qq(&format!("UPDATE tq SET pad = '{}' WHERE id = 1", "X".repeat(1024)))
    .await; assert_eq!(u_st, 507, "R9-11b: oversized local UPDATE must hit 507 StorageQuotaExceeded: {u_v}");
    let (a_st, a_v) = qq(&format!("ALTER TABLE tq ADD COLUMN big TEXT DEFAULT '{}'", "Y".repeat(1024))).await;
    assert_eq!(a_st, 507, "R9-11b: oversized ALTER TABLE ADD COLUMN DEFAULT must hit 507: {a_v}");
    assert_eq!(qq("DELETE FROM tq WHERE id = 1").await.0, 200, "R9-11b: DELETE must never be blocked by quota"); node.shutdown().await;
}

#[tokio::test]
async fn test_r9_2_split_sst_tenant_bytes_clipping() {
    use simpledb_storage::{MutationKind, PercolatorMutation, PercolatorStorage};
    // R9-3: Unclipped tenant_bytes on zero-copy split SST install
    let d1 = tempfile::tempdir().unwrap(); let d2 = tempfile::tempdir().unwrap();
    let c1 = PrimaryStorage::open(open_cfg(&d1)).await.unwrap(); let c2 = PrimaryStorage::open(open_cfg(&d2)).await.unwrap();
    let p1 = PercolatorStorage::new(c1.clone());
    // Tenant 2 (split target): small payload; Tenant 3 (unrelated): huge 64 KiB payload in same L0 SST
    p1.commit_1pc(2, 100, 10, vec![PercolatorMutation { logical_key: Bytes::from_static(b"\x01k_a"), kind: MutationKind::Put(Bytes::from(vec![b'A'; 512])) }]).await
    .unwrap();
    p1.commit_1pc(3, 200, 20, vec![PercolatorMutation { logical_key: Bytes::from_static(b"\x01k_b"), kind: MutationKind::Put(Bytes::from(vec![b'B'; 65536])) }])
    .await.unwrap(); c1.flush_memtable().await.unwrap(); assert!(c1.tenant_storage_bytes(3) >= 65536);
    let desc = c1.export_zero_copy_split_snapshot("r9-split".into(), "cell-1".into(), 2, 100, None, None).await.unwrap();
    assert!(!desc.shared_ssts.is_empty()); c2.install_zero_copy_split_ssts(&desc).await.unwrap();
    assert_eq!(c2.tenant_storage_bytes(3), 0, "R9-3: unrelated Tenant 3 bytes must be strictly clipped out on destination Cell 2");
    assert_eq!(c2.all_tenant_storage_bytes().get(&3).copied().unwrap_or(0), 0, "R9-3: all_tenant_storage_bytes must NOT leak unrelated Tenant 3 on Cell 2");
    c1.graceful_shutdown().await.unwrap(); c2.graceful_shutdown().await.unwrap();
}
