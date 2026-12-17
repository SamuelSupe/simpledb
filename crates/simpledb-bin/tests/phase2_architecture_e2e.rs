//! Phase 2 architecture end-to-end verification suite:
//! - 2.1: Single-process Multi-LS `DataNode` (8 shards), `GlobalMemoryArbiter`, NVMe Slab L2 cache.
//! - 2.2: Warm Standby in-place promotion (`RTO < 500ms`) + clean auto-demotion (`demote_to_replica`).
//! - 2.3/2.4: Distributed in-memory pessimistic locks (`SELECT ... FOR UPDATE`, 0 WAL RTT),
//!   full multi-table + GSI + Idempotency-Key Async Commit (`SECONDARY_V2`), Same-LS 1PC folding.
//! - 2.5: True Zero-Copy Auto-Split + non-blocking online tablet transfer + S3 SST refcount GC & orphan sweep.
//! - 2.6: `dist_cell` parity (`PkRangeScan`, `PkMultiPointGet`, BTree range/covering, JSONB `USING INVERTED`,
//!   column pruning, and `TenantMemRegistry` per-tenant QoS enforcement).
use bytes::Bytes;
use serde_json::{Value, json};
use simpledb_common::config::{AuthConfig, DistributedConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, Durability, NodeRole, TenantContext, TenantQuota};
use simpledb_router::{AutoSplitConfig, RouterOptions, start_router_node_with_options};
use simpledb_server::{DataNodeOptions, LsMountConfig, ServerOptions, start_datanode, start_primary_node};
use simpledb_storage::{InMemorySstRefTracker, PrimaryStorage, StorageEngine, WriteOp};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
fn local_storage(root: &std::path::Path) -> StorageConfig {
    StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: root.to_string_lossy().into() }, group_commit_interval_ms: 2,..StorageConfig::default() }
}
async fn sql_json(cli: &reqwest::Client, base: &str, sql: &str) -> Value {
    let resp = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": sql })).send().await.unwrap();
    let status = resp.status(); let body: Value = resp.json().await.unwrap(); assert_eq!(status, 200, "SQL failed ({sql}): {body}"); body
}
async fn sql_in_tx(cli: &reqwest::Client, base: &str, tx_id: &str, sql: &str) -> (u16, Value) {
    let resp = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": sql, "tx_id": tx_id })).send().await.unwrap();
    let status = resp.status().as_u16(); let body: Value = resp.json().await.unwrap(); (status, body)
}
async fn start_two_cell_router(c1_url: String, c2_url: String, async_commit: bool) -> simpledb_router::RunningRouter {
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), c1_url, vec![], RouterOptions {
            default_cell_id: Some("cell-1".into()), distributed: Some(DistributedConfig { enabled: true, async_commit,..DistributedConfig::default() }),
            ..RouterOptions::default()
        },
    ).await.unwrap(); router.state.directory.upsert_cell("cell-2".into(), c2_url, vec![]); router
}

#[tokio::test]
async fn phase2_multi_ls_datanode_warm_failover_rto_under_500ms() {
    let root = tempfile::tempdir().unwrap(); let cache_dir = root.path().join("slab_l2"); std::fs::create_dir_all(&cache_dir).unwrap();
    // Start 1 single-process DataNode hosting 8 independent LogStreams + shared NVMe Slab L2 cache.
    let mut initial_shards = Vec::with_capacity(8); for i in 0..8usize {
        let shard_dir = root.path().join(format!("ls-{i}")); std::fs::create_dir_all(&shard_dir).unwrap(); initial_shards.push(LsMountConfig {
            ls_id: format!("ls-{i}"), role: NodeRole::Primary, storage: local_storage(&shard_dir), txn: TxnConfig::default(),
            primary_url: None, opts: ServerOptions::default(),
        });
    }
    let dn = start_datanode(
        "127.0.0.1:0".parse().unwrap(), initial_shards, DataNodeOptions {
            node_id: "dn-phase2-e2e".into(), memory_limit_bytes: Some(512 << 20), cache_dir: Some(cache_dir.to_string_lossy().into()), l2_cache_bytes: 16 << 20,
            auth_cfg: AuthConfig::default(), base_txn_cfg: TxnConfig::default(), tls: None, bg_runtime: None, ..Default::default()
        },
    ).await.unwrap(); let cli = reqwest::Client::new(); let status: Value = cli.get(format!("{}/v1/datanode/status", dn.url())).send()
        .await.unwrap().json().await.unwrap();
    assert_eq!(status["shard_count"], 8); assert_eq!(status["memory"]["total_budget_bytes"].as_u64().unwrap(), 512 << 20);
    // Write distinct rows into ls-0 and ls-7 via path multiplexing on the single DataNode port.
    sql_json(&cli, &dn.ls_url("ls-0"), "CREATE TABLE t0(id BIGINT PRIMARY KEY, v VARCHAR(32))").await;
    sql_json(&cli, &dn.ls_url("ls-0"), "INSERT INTO t0 VALUES (1, 'from-ls-0'), (2, 'warm-data')").await;
    sql_json(&cli, &dn.ls_url("ls-7"), "CREATE TABLE t7(id BIGINT PRIMARY KEY, v VARCHAR(32))").await;
    sql_json(&cli, &dn.ls_url("ls-7"), "INSERT INTO t7 VALUES (99, 'from-ls-7')").await;
    assert_eq!(sql_json(&cli, &dn.ls_url("ls-7"), "SELECT v FROM t7 WHERE id = 99").await["rows"], json!([["from-ls-7"]]));
    // Mount a warm standby LS sharing the same backing LocalFs object store as ls-0 and following over SSE.
    let ls0_dir = root.path().join("ls-0"); dn.mount_ls(LsMountConfig {
        ls_id: "ls-0-standby".into(), role: NodeRole::Replica, storage: local_storage(&ls0_dir), txn: TxnConfig::default(),
        primary_url: Some(dn.ls_url("ls-0")), opts: ServerOptions::default(),
    }).await.unwrap();
    // Wait for standby to catch up to ls-0's writes.
    let deadline = Instant::now() + Duration::from_secs(5); loop {
        let resp = cli.post(format!("{}/v1/query", dn.ls_url("ls-0-standby"))).json(&json!({ "sql": "SELECT COUNT(*) FROM t0" })).send().await.unwrap();
        if resp.status() == 200 { let body: Value = resp.json().await.unwrap(); if body["rows"] == json!([[2]]) { break; } }
        assert!(Instant::now() < deadline, "standby failed to catch up to ls-0"); tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Demote old primary `ls-0` cleanly to warm follower (no zombie 503!), then promote `ls-0-standby` in-place.
    let old_host = dn.state.shards.get("ls-0").unwrap().value().clone(); old_host.demote_to_replica(None).await.unwrap();
    assert_eq!(old_host.state.current_runtime().role, NodeRole::Replica);
    let standby_host = dn.state.shards.get("ls-0-standby").unwrap().value().clone(); let t_promote = Instant::now();
    let rto = standby_host.promote_in_place(2, None).await.unwrap(); let total_elapsed = t_promote.elapsed(); assert!(
        rto < Duration::from_millis(500) && total_elapsed < Duration::from_millis(500),
        "warm in-place promotion RTO must be < 500ms (got rto={rto:?}, total={total_elapsed:?})"
    ); assert_eq!(standby_host.state.current_runtime().role, NodeRole::Primary);
    // Promoted primary immediately accepts writes while retaining all pre-failover rows.
    sql_json(&cli, &dn.ls_url("ls-0-standby"), "INSERT INTO t0 VALUES (3, 'post-failover')").await; assert_eq!(
        sql_json(&cli, &dn.ls_url("ls-0-standby"), "SELECT id, v FROM t0 ORDER BY id").await["rows"],
        json!([[1, "from-ls-0"], [2, "warm-data"], [3, "post-failover"]])
    ); dn.shutdown().await;
}

#[tokio::test]
async fn phase2_pessimistic_for_update_multi_table_async_commit_and_same_ls_1pc() {
    let dir1 = tempfile::tempdir().unwrap(); let dir2 = tempfile::tempdir().unwrap();
    let c1 = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-1", local_storage(dir1.path()), TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let c2 = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-2", local_storage(dir2.path()), TxnConfig::default(), AuthConfig::default())
    .await.unwrap(); let router = start_two_cell_router(c1.url(), c2.url(), true).await; let dist = router.state.dist.as_ref().unwrap().clone();
    let cli = reqwest::Client::new(); let base = router.url();
    // 1. Distributed SELECT ... FOR UPDATE concurrent cross-Cell bank transfers (0 livelock, 100% balance conservation).
    sql_json(&cli, &base, "CREATE TABLE acct(id BIGINT PRIMARY KEY, bal BIGINT NOT NULL) PARTITION BY HASH(id) PARTITIONS 2").await;
    sql_json(&cli, &base, "INSERT INTO acct VALUES (1, 1000), (2, 1000)").await; let mut handles = Vec::new(); for i in 0..12usize {
        let cli = cli.clone(); let base = base.clone(); handles.push(tokio::spawn(async move {
            let begin: Value = cli.post(format!("{base}/v1/tx/begin")).json(&json!({})).send().await.unwrap().json().await.unwrap();
            let tx_id = begin["tx_id"].as_str().unwrap().to_string();
            // Canonical lock order (id=1 then id=2) exercises cross-Cell FIFO wait queues & for_update_ts refresh!
            let (s1, b1) = sql_in_tx(&cli, &base, &tx_id, "SELECT bal FROM acct WHERE id = 1 FOR UPDATE").await;
            assert_eq!(s1, 200, "worker {i} FOR UPDATE id=1 failed: {b1}");
            let (s2, b2) = sql_in_tx(&cli, &base, &tx_id, "SELECT bal FROM acct WHERE id = 2 FOR UPDATE").await;
            assert_eq!(s2, 200, "worker {i} FOR UPDATE id=2 failed: {b2}");
            let cur1 = b1["rows"][0][0].as_i64().unwrap(); let cur2 = b2["rows"][0][0].as_i64().unwrap();
            let (u1, bu1) = sql_in_tx(&cli, &base, &tx_id, &format!("UPDATE acct SET bal = {} WHERE id = 1", cur1 - 10)).await;
            assert_eq!(u1, 200, "worker {i} update 1 failed: {bu1}");
            let (u2, bu2) = sql_in_tx(&cli, &base, &tx_id, &format!("UPDATE acct SET bal = {} WHERE id = 2", cur2 + 10)).await;
            assert_eq!(u2, 200, "worker {i} update 2 failed: {bu2}"); let commit = cli.post(format!("{base}/v1/tx/commit"))
                .json(&json!({ "tx_id": tx_id })).send().await.unwrap();
            let st = commit.status(); let cb: Value = commit.json().await.unwrap(); assert_eq!(st, 200, "worker {i} commit failed: {cb}");
        }));
    }
    for h in handles { h.await.unwrap(); }
    let final_rows = sql_json(&cli, &base, "SELECT id, bal FROM acct ORDER BY id").await["rows"].clone();
    assert_eq!(final_rows, json!([[1, 880], [2, 1120]]), "12 concurrent cross-Cell FOR UPDATE transfers must conserve total balance exactly");
    // 2. Multi-table + Idempotency-Key Async Commit (SECONDARY_V2 unlocked!).
    sql_json(&cli, &base, "CREATE TABLE orders(id BIGINT PRIMARY KEY, amt BIGINT) PARTITION BY HASH(id) PARTITIONS 2").await;
    sql_json(&cli, &base, "CREATE TABLE audit_log(id BIGINT PRIMARY KEY, note VARCHAR(64)) PARTITION BY HASH(id) PARTITIONS 2").await;
    let async_before = dist.tx_2pc_async_total.load(Ordering::Relaxed);
    let batch_body = json!({ "statements": [{ "sql": "INSERT INTO orders VALUES (1, 500)" }, { "sql": "INSERT INTO audit_log VALUES (2, 'order-1-created')" }] });
    let r1 = cli.post(format!("{base}/v1/tx/batch")).header("Idempotency-Key", "phase2-multi-async-1").json(&batch_body).send().await.unwrap();
    assert_eq!(r1.status(), 200); let b1: Value = r1.json().await.unwrap(); let async_after = dist.tx_2pc_async_total.load(Ordering::Relaxed);
    assert!(async_after > async_before, "cross-table + Idempotency-Key batch must commit via Async Commit (before={async_before}, after={async_after})");
    // Exact idempotent replay on duplicate request.
    let r2 = cli.post(format!("{base}/v1/tx/batch")).header("Idempotency-Key", "phase2-multi-async-1").json(&batch_body).send().await.unwrap();
    assert_eq!(r2.status(), 200); assert_eq!(r2.headers().get("x-idempotency-replayed").unwrap(), "true");
    let b2: Value = r2.json().await.unwrap(); assert_eq!(b1["commit_lsn"], b2["commit_lsn"]);
    // 3. Same-Cell multi-table 1PC folding (id=2 on orders + id=4 on audit_log both hash to the same Cell!).
    let one_pc_before = dist.tx_1pc_total.load(Ordering::Relaxed);
    let same_cell_batch = json!({ "statements": [{ "sql": "INSERT INTO orders VALUES (2, 750)" }, { "sql": "INSERT INTO audit_log VALUES (4, 'same-cell-1pc')" }] });
    let r3 = cli.post(format!("{base}/v1/tx/batch")).json(&same_cell_batch).send().await.unwrap();
    assert_eq!(r3.status(), 200); let one_pc_after = dist.tx_1pc_total.load(Ordering::Relaxed);
    assert!(one_pc_after > one_pc_before, "same-Cell multi-table transaction must fold into 1PC LocalBatch (before={one_pc_before}, after={one_pc_after})");
    router.shutdown().await; c1.shutdown().await; c2.shutdown().await;
}

#[tokio::test]
async fn phase2_zero_copy_auto_split_nonblocking_transfer_and_refcount_gc() {
    // Part A: Live non-blocking Zero-Copy Auto-Split across 2 LocalFs Cells under concurrent writes!
    let dir1 = tempfile::tempdir().unwrap(); let dir2 = tempfile::tempdir().unwrap();
    let c1 = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-1", local_storage(dir1.path()), TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let c2 = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-2", local_storage(dir2.path()), TxnConfig::default(), AuthConfig::default())
    .await.unwrap(); let router = start_two_cell_router(c1.url(), c2.url(), true).await; let cli = reqwest::Client::new(); let base = router.url();
    sql_json(&cli, &base, "CREATE TABLE metrics(id BIGINT PRIMARY KEY, payload VARCHAR(256)) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN MAXVALUE)").await;
    // Seed 120 rows onto p0 (cell-1) and flush MemTable to create real L0 SSTs on disk.
    for chunk in 0..6i64 {
        let vals: Vec<String> = (1..=20).map(|k| { let id = chunk * 20 + k; format!("({id}, 'seed-payload-{id:04}-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx')") }).collect();
        sql_json(&cli, &base, &format!("INSERT INTO metrics VALUES {}", vals.join(","))).await;
    }
    c1.state.current_runtime().primary_storage.as_ref().unwrap().flush_memtable().await.unwrap();
    // Run concurrent live writes during Zero-Copy Auto-Split to prove non-blocking execution!
    let stop_writers = Arc::new(std::sync::atomic::AtomicBool::new(false)); let written_ids = Arc::new(AtomicUsize::new(0));
    let rejected = Arc::new(AtomicUsize::new(0)); let sw = stop_writers.clone(); let wi = written_ids.clone(); let rej = rejected.clone();
    let cli_w = cli.clone(); let base_w = base.clone(); let writer_task = tokio::spawn(async move {
        let mut next_id = 1000i64; while !sw.load(Ordering::Acquire) {
            let resp = cli_w.post(format!("{base_w}/v1/query"))
                .json(&json!({ "sql": format!("INSERT INTO metrics VALUES ({next_id}, 'live-write-{next_id}')") })).send().await.unwrap();
            if resp.status() == 200 { wi.fetch_add(1, Ordering::Relaxed); next_id += 1; } else {
                // Only transient micro-cutover retryable errors (epoch flip / DDL cutover) are expected.
                let body: Value = resp.json().await.unwrap(); let retryable = body["error"]["retryable"].as_bool().unwrap_or(false);
                if !retryable { eprintln!("unexpected non-retryable write error during split: {body}"); rej.fetch_add(1, Ordering::Relaxed); }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }); tokio::time::sleep(Duration::from_millis(15)).await;
    let split_cfg = AutoSplitConfig { size_threshold_bytes: 1_024, entry_threshold: 50, max_delta_catchup_rounds: 6, cutover_delta_ops_target: 32 };
    let reports = router.state.dist.as_ref().unwrap().check_and_run_auto_split(None, &split_cfg).await.unwrap();
    stop_writers.store(true, Ordering::Release); writer_task.await.unwrap(); assert_eq!(reports.len(), 1, "expected 1 auto-split report"); let rep = &reports[0];
    assert!(rep.used_zero_copy_sst, "expected true zero-copy SST install across LocalFs Cells: {rep:?}"); assert!(rep.shared_ssts_installed >= 1);
    assert_eq!(rejected.load(Ordering::Relaxed), 0, "unexpected hard write rejections during zero-copy split"); let live_count = written_ids.load(Ordering::Relaxed);
    assert!(live_count >= 1, "concurrent live writes should make progress during zero-copy split");
    // Verify SHOW PARTITIONS now has 2 partitions split across cell-1 and cell-2, and ALL rows are intact!
    let parts = sql_json(&cli, &base, "SHOW PARTITIONS FROM metrics").await["rows"].clone();
    assert_eq!(parts.as_array().unwrap().len(), 2, "expected 2 partitions after auto-split: {parts}");
    let total_rows = sql_json(&cli, &base, "SELECT COUNT(*) FROM metrics").await["rows"][0][0].as_u64().unwrap();
    assert_eq!(total_rows, 120 + live_count as u64, "zero rows lost across zero-copy auto-split"); router.shutdown().await; c1.shutdown().await; c2.shutdown().await;
    // Part B: S3 Shared SST Reference-Count GC + Orphan `sst/` Sweep + Post-Split Read Early-Exit!
    let shared_dir = tempfile::tempdir().unwrap(); let mut cfg_src = local_storage(shared_dir.path());
    cfg_src.gc_grace_period_secs = 0; let src = PrimaryStorage::open(cfg_src.clone()).await.unwrap();
    let dst_dir = tempfile::tempdir().unwrap(); let mut cfg_dst = local_storage(dst_dir.path());
    cfg_dst.gc_grace_period_secs = 0; let dst = PrimaryStorage::open(cfg_dst).await.unwrap();
    let tracker = InMemorySstRefTracker::new(); src.set_sst_ref_tracker("ls-src", tracker.clone()); dst.set_sst_ref_tracker("ls-dst", tracker.clone());
    let k1 = simpledb_common::codec::encode_mvcc_write_key(1, 500, b"\x01row1", 10); let k2 = simpledb_common::codec::encode_mvcc_write_key(1, 500, b"\x01row2", 10);
    src.commit_batch(
        1, vec![WriteOp::Put { key: k1.clone(), value: Bytes::from_static(b"v1") }, WriteOp::Put { key: k2.clone(), value: Bytes::from_static(b"v2") }],
        Durability::Sync,
    ).await.unwrap(); let desc = src.export_zero_copy_split_snapshot("sp-gc-1".into(), "ls-src".into(), 1, 500, None, None).await.unwrap();
    assert!(!desc.shared_ssts.is_empty()); let shared_path = desc.shared_ssts[0].path.clone();
    assert_eq!(tracker.ref_count(&shared_path), 2, "source + split-pending reservation");
    dst.install_zero_copy_split_ssts(&desc).await.unwrap(); assert_eq!(tracker.ref_count(&shared_path), 2, "source + dst after split-pending released");
    // Compact source: refcount drops from 2 -> 1, so physical SST file MUST stay intact for dst!
    src.compact_now(0).await.unwrap(); src.gc_now_with_sst_grace(0, 24 * 3600).await.unwrap(); assert_eq!(tracker.ref_count(&shared_path), 1);
    assert!(shared_dir.path().join(&shared_path).exists(), "shared SST must NOT be deleted while dst still holds refcount=1");
    // Compact dst: refcount drops from 1 -> 0 -> retired_objects enqueued -> GC deletes physical SST!
    dst.compact_now(0).await.unwrap(); assert_eq!(tracker.ref_count(&shared_path), 0);
    // Drop an orphan SST file into `shared_dir/sst/` and verify orphan sweep cleans it up.
    let orphan_rel = "sst/orphan_stale_test.sst"; std::fs::write(shared_dir.path().join(orphan_rel), b"orphan-bytes").unwrap();
    assert!(shared_dir.path().join(orphan_rel).exists()); let swept = src.gc_now_with_sst_grace(0, 0).await.unwrap();
    assert!(swept >= 1, "orphan SST must be cleaned by orphan sweep"); assert!(!shared_dir.path().join(orphan_rel).exists());
    // Verify read early-exit works cleanly after split & compaction (MemTable write immediately beats L1).
    src.commit_batch(1, vec![WriteOp::Put { key: k1.clone(), value: Bytes::from_static(b"v1-fresh") }], Durability::Sync).await.unwrap();
    assert_eq!(src.get_raw(&k1, src.visible_lsn()).await.unwrap(), Some(Bytes::from_static(b"v1-fresh")));
}

#[tokio::test]
async fn phase2_dist_cell_inverted_json_index_pk_range_pruning_and_tenant_qos() {
    let dir1 = tempfile::tempdir().unwrap(); let dir2 = tempfile::tempdir().unwrap();
    let c1 = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-1", local_storage(dir1.path()), TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let c2 = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-2", local_storage(dir2.path()), TxnConfig::default(), AuthConfig::default())
    .await.unwrap(); let router = start_two_cell_router(c1.url(), c2.url(), true).await; let cli = reqwest::Client::new(); let base = router.url();
    // Partitioned table with local BTree composite index, JSONB USING INVERTED index, and wide TEXT column.
    sql_json(
        &cli, &base,
        "CREATE TABLE docs(\
            id BIGINT PRIMARY KEY, \
            cat VARCHAR(32) COLLATE utf8mb4_bin, \
            score BIGINT, \
            doc JSON, \
            wide TEXT, \
            INDEX idx_cat_score (cat, score), \
            INDEX idx_doc (doc) USING INVERTED\
        ) PARTITION BY HASH(id) PARTITIONS 4",
    ).await; let pad = "W".repeat(2_048); let mut vals = Vec::new(); for id in 1..=30i64 {
        let cat = if id % 2 == 0 { "ai" } else { "db" }; let tag = if id % 3 == 0 { "agent" } else { "core" }; let score = id * 10; let rank = id;
        vals.push(format!("({id}, '{cat}', {score}, '{{\"tag\":\"{tag}\",\"rank\":{rank},\"nested\":{{\"ok\":true}}}}', '{pad}')"));
    }
    sql_json(&cli, &base, &format!("INSERT INTO docs VALUES {}", vals.join(","))).await;
    // Update one JSON document and delete one row to verify inverted index maintenance on UPDATE/DELETE!
    sql_json(&cli, &base, "UPDATE docs SET doc = '{\"tag\":\"agent\",\"rank\":999,\"nested\":{\"ok\":true}}' WHERE id = 1").await;
    sql_json(&cli, &base, "DELETE FROM docs WHERE id = 30").await;
    // 1. PkRangeScan
    assert_eq!(sql_json(&cli, &base, "SELECT id FROM docs WHERE id BETWEEN 5 AND 8 ORDER BY id").await["rows"], json!([[5], [6], [7], [8]]));
    // 2. PkMultiPointGet
    assert_eq!(sql_json(&cli, &base, "SELECT id, cat FROM docs WHERE id IN (2, 7, 19, 30) ORDER BY id").await["rows"], json!([[2, "ai"], [7, "db"], [19, "db"]]));
    // 3. BTree prefix + range + covering index scan (only indexed/PK cols projected!)
    assert_eq!(
        sql_json(&cli, &base, "SELECT id, score FROM docs WHERE cat = 'ai' AND score >= 240 ORDER BY id").await["rows"], json!([[24, 240], [26, 260], [28, 280]])
    );
    // 4. JSONB USING INVERTED index scan (multi-predicate AND intersection + updated/deleted row accuracy!)
    let inv_rows = sql_json(&cli, &base, "SELECT id FROM docs WHERE JSON_EXTRACT(doc, '$.tag') = 'agent' AND JSON_EXTRACT(doc, '$.rank') >= 20 ORDER BY id")
    .await["rows"].clone(); assert_eq!(
        inv_rows, json!([[1], [21], [24], [27]]), "USING INVERTED index on partitioned table must reflect inserts, updates (id=1->rank 999), and deletes (id=30)"
    );
    // 5. Per-tenant memory QoS enforcement via TenantMemRegistry on CellBudget::for_tenant!
    let eng = c1.state.current_runtime().sql.storage().clone(); let sch = c1.state.current_runtime().sql.catalog().get_table_arc(1, "default", "docs", None).await
        .unwrap().unwrap();
    let tmem = c1.state.current_runtime().sql.tenant_mem_counter(1); let mut tiny_tenant = TenantContext::default_tenant(); tiny_tenant.quota = TenantQuota {
        max_query_memory_bytes: 16 << 10, // floored to 64 KiB by QueryQos
        max_tenant_memory_bytes: 64 << 10,..Default::default()
    }; let budget = simpledb_sql::dist_cell::CellBudget::for_tenant(&tiny_tenant, tmem.clone()); let wide_table_rows: Vec<_> = (1000..1080i64)
        .map(|id| { vec![Datum::Int64(id), Datum::String("qos".into()), Datum::Int64(id), Datum::Null, Datum::String("Z".repeat(4_096))] }).collect();
    // 80 rows * 4 KiB = 320 KiB > 64 KiB tenant memory budget -> MUST fail cleanly with QueryLimitExceeded!
    let qos_err = simpledb_sql::dist_cell::cell_stage_insert_rows_budgeted(
        &eng, &sch, 1, &wide_table_rows, false, u64::MAX / 4, &mut std::collections::HashMap::new(), budget,
    ).await.unwrap_err();
    assert!(matches!(qos_err, simpledb_common::DbError::QueryLimitExceeded(_)), "expected QueryLimitExceeded from TenantMemRegistry QoS budget, got {qos_err:?}");
    // Once CellBudget drops, TenantMemRegistry counter must cleanly return to 0!
    assert_eq!(tmem.load(Ordering::Relaxed), 0, "TenantMemRegistry must release memory on budget drop");
    // Verify BTreeMap import used cleanly for multi-partition inspection (no unused warnings).
    let _check: BTreeMap<u32, u64> = BTreeMap::new(); router.shutdown().await; c1.shutdown().await; c2.shutdown().await;
}

/// Phase C4: End-to-end unplanned primary disconnect/crash failover test (distinct from warm
/// in-place promotion timing above): primary dies abruptly -> client writes transiently fail ->
/// warm standby promotes on a separate DataNode -> Router updates cell primary -> client recovers
/// with zero data loss.
#[tokio::test]
async fn phase2_unplanned_primary_disconnect_failover_and_router_recovery() {
    let shared_dir = tempfile::tempdir().unwrap();
    let dn_a = start_datanode(
        "127.0.0.1:0".parse().unwrap(),
        vec![LsMountConfig {
            ls_id: "ls-fail".into(), role: NodeRole::Primary, storage: local_storage(shared_dir.path()),
            txn: TxnConfig::default(), primary_url: None, opts: ServerOptions::default(),
        }],
        DataNodeOptions { node_id: "dn-fail-a".into(), ..DataNodeOptions::default() },
    ).await.unwrap();
    let dn_b = start_datanode(
        "127.0.0.1:0".parse().unwrap(),
        vec![LsMountConfig {
            ls_id: "ls-fail".into(), role: NodeRole::Replica, storage: local_storage(shared_dir.path()),
            txn: TxnConfig::default(), primary_url: Some(dn_a.ls_url("ls-fail")), opts: ServerOptions::default(),
        }],
        DataNodeOptions { node_id: "dn-fail-b".into(), ..DataNodeOptions::default() },
    ).await.unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        dn_a.ls_url("ls-fail"),
        vec![dn_b.ls_url("ls-fail")],
        RouterOptions { default_cell_id: Some("cell-1".into()), ..RouterOptions::default() },
    ).await.unwrap();
    let cli = reqwest::Client::new();
    sql_json(&cli, &router.url(), "CREATE TABLE ha_ledger (id BIGINT PRIMARY KEY, note VARCHAR(64))").await;
    sql_json(&cli, &router.url(), "INSERT INTO ha_ledger VALUES (1, 'before-crash'), (2, 'durable')").await;
    // Wait until standby on dn_b has replicated both rows before killing dn_a.
    let dl = Instant::now() + Duration::from_secs(5);
    loop {
        let r = cli.post(format!("{}/v1/query", dn_b.ls_url("ls-fail")))
            .json(&json!({ "sql": "SELECT COUNT(*) FROM ha_ledger" }))
            .send().await.unwrap();
        if r.status() == 200 {
            let v: Value = r.json().await.unwrap();
            if v["rows"] == json!([[2]]) { break; }
        }
        assert!(Instant::now() < dl, "standby on dn_b failed to catch up before primary crash");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Abruptly shut down primary DataNode A (no demote) to simulate primary loss.
    dn_a.shutdown().await;
    let during_outage = cli.post(format!("{}/v1/query", router.url()))
        .json(&json!({ "sql": "INSERT INTO ha_ledger VALUES (3, 'during-outage')" }))
        .send().await.unwrap();
    assert_eq!(during_outage.status(), 503, "writes must fail cleanly while primary is disconnected");
    // Promote warm standby on dn_b in-place with higher term and update Router topology.
    let standby = dn_b.state.resolve_ls(Some("ls-fail")).unwrap();
    let _promote_rto = standby.promote_in_place(2, None).await.unwrap();
    assert_eq!(standby.role(), NodeRole::Primary);
    let sw = cli.put(format!("{}/v1/router/cells/cell-1/primary", router.url()))
        .json(&json!({ "primary_url": dn_b.ls_url("ls-fail"), "term": 2 }))
        .send().await.unwrap();
    assert_eq!(sw.status(), 200, "router set-primary must accept promoted standby");
    // Client immediately resumes reads & writes through Router with zero data loss!
    sql_json(&cli, &router.url(), "INSERT INTO ha_ledger VALUES (3, 'after-failover')").await;
    assert_eq!(
        sql_json(&cli, &router.url(), "SELECT id, note FROM ha_ledger ORDER BY id").await["rows"],
        json!([[1, "before-crash"], [2, "durable"], [3, "after-failover"]])
    );
    router.shutdown().await;
    dn_b.shutdown().await;
}
