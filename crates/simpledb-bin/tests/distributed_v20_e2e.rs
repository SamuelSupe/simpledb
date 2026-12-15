//! Comprehensive SimpleDB v2.0 E2E, Chaos & Property Test Suite (P1 + P2 + P3).
//!
//! Spins up real 3-Cell clusters (3 Primary + optional Replica nodes + distributed Router with
//! embedded TSO, Percolator 1-RTT Async Commit 2PC, Two-Stage Global Agg, Co-located & Shuffle
//! Joins, Generation-based Partition Split, and Global Secondary Indexes).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use proptest::prelude::*;
use reqwest::{Client, Response};
use serde_json::{Value, json};
use simpledb_common::Datum;
use simpledb_common::codec::{encode_mvcc_row_logical_key, encode_pk_suffix};
use simpledb_common::config::{
    AuthConfig, DistributedConfig, ObjectStoreConfig, StorageConfig, TsoMode, TxnConfig,
};
use simpledb_router::{RouterOptions, RunningRouter, start_router_node_with_options};
use simpledb_server::internal_dist::INTERNAL_DIST_RPC_PATH;
use simpledb_server::internal_dist::wire::{
    DistRpcReq, DistRpcResp, DistWriteOp, ExecPrewriteReq, TableTarget,
};
use simpledb_server::{RunningNode, start_primary_node, start_replica_node};
use simpledb_storage::{MutationKind, PercolatorMutation};
use tempfile::TempDir;

struct ThreeCellCluster {
    _dirs: Vec<TempDir>,
    primaries: Vec<RunningNode>,
    replicas: Vec<RunningNode>,
    router: RunningRouter,
    client: Client,
}

impl ThreeCellCluster {
    async fn start(async_commit: bool, with_replicas: bool) -> Self {
        let mut dirs = Vec::new();
        let mut primaries = Vec::new();
        let mut replicas = Vec::new();
        let mut cell_specs: Vec<(String, String, Vec<String>)> = Vec::new();

        for i in 1..=3 {
            let cid = format!("cell-{i}");
            let dir = tempfile::tempdir().unwrap();
            let storage_cfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs {
                    root: dir.path().to_string_lossy().to_string(),
                },
                group_commit_interval_ms: 1,
                gc_grace_period_secs: 0,
                replica_poll_interval_ms: 20,
                replica_lsn_wait_timeout_ms: 500,
                blob_inline_threshold_bytes: 256,
                ..StorageConfig::default()
            };
            let primary = start_primary_node(
                "127.0.0.1:0".parse().unwrap(),
                &cid,
                storage_cfg.clone(),
                TxnConfig::default(),
                AuthConfig::default(),
            )
            .await
            .unwrap();
            let mut rep_urls = Vec::new();
            if with_replicas {
                let rep = start_replica_node(
                    "127.0.0.1:0".parse().unwrap(),
                    &cid,
                    storage_cfg.clone(),
                    TxnConfig::default(),
                    AuthConfig::default(),
                    Some(primary.url()),
                )
                .await
                .unwrap();
                rep_urls.push(rep.url());
                replicas.push(rep);
            }
            cell_specs.push((cid, primary.url(), rep_urls));
            primaries.push(primary);
            dirs.push(dir);
        }

        let dist_cfg = DistributedConfig {
            enabled: true,
            tso_mode: TsoMode::Embedded,
            async_commit,
            async_commit_max_keys: 256,
            async_commit_max_secondary_bytes: 4096,
            lock_ttl_ms: 3_000,
            ..DistributedConfig::default()
        };

        let router = start_router_node_with_options(
            "127.0.0.1:0".parse().unwrap(),
            cell_specs[0].1.clone(),
            cell_specs[0].2.clone(),
            RouterOptions {
                default_cell_id: Some(cell_specs[0].0.clone()),
                distributed: Some(dist_cfg),
                ..RouterOptions::default()
            },
        )
        .await
        .unwrap();

        for (cid, purl, rurls) in cell_specs.into_iter().skip(1) {
            router.state.directory.upsert_cell(cid, purl, rurls);
        }
        // Let initial health & safe_ts loops settle.
        tokio::time::sleep(Duration::from_millis(60)).await;

        Self {
            _dirs: dirs,
            primaries,
            replicas,
            router,
            client: Client::builder().no_gzip().no_zstd().build().unwrap(),
        }
    }

    fn url(&self) -> String {
        self.router.url()
    }

    async fn post(&self, path: &str, body: &Value) -> Response {
        self.client
            .post(format!("{}{path}", self.url()))
            .json(body)
            .send()
            .await
            .unwrap()
    }

    async fn query(&self, sql: &str) -> Value {
        self.query_params(sql, json!([])).await
    }

    async fn query_params(&self, sql: &str, params: Value) -> Value {
        let resp = self
            .post("/v1/query", &json!({ "sql": sql, "params": params }))
            .await;
        let status = resp.status();
        let text = resp.text().await.unwrap();
        assert_eq!(status.as_u16(), 200, "SQL `{sql}` failed: {text}");
        serde_json::from_str(&text).unwrap()
    }

    async fn query_raw(&self, sql: &str) -> (u16, Value) {
        let resp = self.post("/v1/query", &json!({ "sql": sql })).await;
        let status = resp.status().as_u16();
        let val: Value = resp.json().await.unwrap();
        (status, val)
    }

    async fn tx_batch(&self, statements: Value) -> (u16, Value) {
        let resp = self
            .post("/v1/tx/batch", &json!({ "statements": statements }))
            .await;
        let status = resp.status().as_u16();
        let val: Value = resp.json().await.unwrap();
        (status, val)
    }

    async fn shutdown(self) {
        self.router.shutdown().await;
        for r in self.replicas {
            r.shutdown().await;
        }
        for p in self.primaries {
            p.shutdown().await;
        }
    }
}

fn datum_i64(v: &Value) -> i64 {
    if let Some(i) = v.as_i64() {
        return i;
    }
    if let Some(f) = v.as_f64() {
        return f.round() as i64;
    }
    if let Some(s) = v.as_str() {
        if let Ok(i) = s.parse::<i64>() {
            return i;
        }
        if let Ok(f) = s.parse::<f64>() {
            return f.round() as i64;
        }
    }
    panic!("expected numeric value, got {v:?}");
}

fn datum_f64(v: &Value) -> f64 {
    if let Some(f) = v.as_f64() {
        return f;
    }
    if let Some(i) = v.as_i64() {
        return i as f64;
    }
    if let Some(s) = v.as_str()
        && let Ok(f) = s.parse::<f64>()
    {
        return f;
    }
    panic!("expected float/decimal value, got {v:?}");
}

// ---------------------------------------------------------------------------
// T1: Partition DDL, Validation, Routing, SHOW PARTITIONS & EXPLAIN DISTRIBUTED
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_v20_partition_ddl_routing_explain_and_validation() {
    let c = ThreeCellCluster::start(true, false).await;

    // 1. Reject PK missing partition column
    let (st_bad_pk, body_bad_pk) = c
        .query_raw(
            "CREATE TABLE bad_pk (id BIGINT PRIMARY KEY, uid BIGINT) PARTITION BY HASH(uid) PARTITIONS 3",
        )
        .await;
    assert_ne!(
        st_bad_pk, 200,
        "PK missing partition column should fail: {body_bad_pk}"
    );

    // 2. Reject cross-shard FOREIGN KEY
    let (st_fk, body_fk) = c
        .query_raw(
            "CREATE TABLE bad_fk (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES other(id)) PARTITION BY HASH(id) PARTITIONS 3",
        )
        .await;
    assert_ne!(st_fk, 200, "cross-shard FK should fail: {body_fk}");

    // 3. Create HASH, KEY, and RANGE partitioned tables + PARTITION GROUP
    c.query(
        "CREATE TABLE t_hash (id BIGINT PRIMARY KEY, name VARCHAR(64), val BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
    )
    .await;
    c.query(
        "CREATE TABLE t_key (k1 BIGINT, k2 VARCHAR(32), v BIGINT, PRIMARY KEY (k1, k2)) PARTITION BY KEY(k1, k2) PARTITIONS 3",
    )
    .await;
    c.query(
        "CREATE TABLE t_range (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (100), PARTITION p1 VALUES LESS THAN (200), PARTITION p2 VALUES LESS THAN MAXVALUE)",
    )
    .await;

    // 4. SHOW PARTITIONS returns 3 placements across cell-1, cell-2, cell-3
    let show = c.query("SHOW PARTITIONS FROM t_hash").await;
    let part_rows = show["rows"].as_array().unwrap();
    assert_eq!(part_rows.len(), 3, "SHOW PARTITIONS: {show}");
    let cells: Vec<&str> = part_rows.iter().map(|r| r[2].as_str().unwrap()).collect();
    assert!(cells.contains(&"cell-1"));
    assert!(cells.contains(&"cell-2"));
    assert!(cells.contains(&"cell-3"));

    // 5. EXPLAIN DISTRIBUTED verifies SinglePartitionRead & TwoStageAgg
    let exp_point = c
        .query("EXPLAIN DISTRIBUTED SELECT id, val FROM t_hash WHERE id = 42")
        .await;
    assert!(
        exp_point["rows"][0][1]
            .as_str()
            .unwrap()
            .starts_with("SinglePartitionRead"),
        "unexpected explain: {exp_point}"
    );

    let exp_agg = c
        .query("EXPLAIN DISTRIBUTED SELECT COUNT(*), SUM(val) FROM t_hash")
        .await;
    assert!(
        exp_agg["rows"][0][1]
            .as_str()
            .unwrap()
            .starts_with("TwoStage"),
        "unexpected explain: {exp_agg}"
    );

    // 6. Insert 150 rows across 3 partitions & verify uniform placement + exact count
    for batch_start in (1..=150i64).step_by(30) {
        let vals: Vec<String> = (batch_start..batch_start + 30)
            .map(|id| format!("({id}, 'row_{id}', {})", id * 10))
            .collect();
        c.query(&format!(
            "INSERT INTO t_hash (id, name, val) VALUES {}",
            vals.join(", ")
        ))
        .await;
    }

    let agg = c
        .query("SELECT COUNT(*), SUM(val), MIN(id), MAX(id) FROM t_hash")
        .await;
    let r = agg["rows"][0].as_array().unwrap();
    assert_eq!(datum_i64(&r[0]), 150);
    assert_eq!(datum_i64(&r[1]), (1..=150i64).map(|x| x * 10).sum::<i64>());
    assert_eq!(datum_i64(&r[2]), 1);
    assert_eq!(datum_i64(&r[3]), 150);

    // 7. Verify KEY & RANGE partitioned tables work cleanly
    c.query("INSERT INTO t_key (k1, k2, v) VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)")
        .await;
    let k_cnt = c.query("SELECT COUNT(*), SUM(v) FROM t_key").await;
    assert_eq!(datum_i64(&k_cnt["rows"][0][0]), 3);
    assert_eq!(datum_i64(&k_cnt["rows"][0][1]), 60);

    c.query("INSERT INTO t_range (id, v) VALUES (50, 1), (150, 2), (250, 3)")
        .await;
    let r_pruned = c
        .query("SELECT id, v FROM t_range WHERE id >= 100 AND id < 200")
        .await;
    assert_eq!(r_pruned["rows"].as_array().unwrap().len(), 1);
    assert_eq!(datum_i64(&r_pruned["rows"][0][0]), 150);

    c.shutdown().await;
}

// ---------------------------------------------------------------------------
// T2: Cross-Shard Native 2PC Bank Transfers (Async Commit & Classic 2-RTT)
// ---------------------------------------------------------------------------
async fn run_bank_transfer_suite(async_commit: bool) {
    let c = Arc::new(ThreeCellCluster::start(async_commit, false).await);
    c.query(
        "CREATE TABLE accounts (id BIGINT PRIMARY KEY, bal BIGINT NOT NULL CHECK (bal >= 0)) PARTITION BY HASH(id) PARTITIONS 3",
    )
    .await;

    let n_accounts: i64 = 90;
    let init_bal: i64 = 1_000;
    let expected_total = n_accounts * init_bal;

    let vals: Vec<String> = (1..=n_accounts)
        .map(|i| format!("({i}, {init_bal})"))
        .collect();
    c.query(&format!(
        "INSERT INTO accounts (id, bal) VALUES {}",
        vals.join(", ")
    ))
    .await;

    // Verify intra-batch same-key read-your-own-writes overlay (id=1 debited twice, id=2 credited twice!)
    let (st_ov, body_ov) = c
        .tx_batch(json!([
            {"sql": "UPDATE accounts SET bal = bal - 10 WHERE id = 1"},
            {"sql": "UPDATE accounts SET bal = bal - 15 WHERE id = 1"},
            {"sql": "UPDATE accounts SET bal = bal + 25 WHERE id = 2"}
        ]))
        .await;
    assert_eq!(st_ov, 200, "same-key overlay batch failed: {body_ov}");
    let r1 = c.query("SELECT bal FROM accounts WHERE id = 1").await;
    let r2 = c.query("SELECT bal FROM accounts WHERE id = 2").await;
    assert_eq!(datum_i64(&r1["rows"][0][0]), 975);
    assert_eq!(datum_i64(&r2["rows"][0][0]), 1025);

    // Verify cross-shard atomic rollback when CHECK (bal >= 0) fails on one shard!
    let (st_chk, _body_chk) = c
        .tx_batch(json!([
            {"sql": "UPDATE accounts SET bal = bal + 500 WHERE id = 2"},
            {"sql": "UPDATE accounts SET bal = bal - 999999 WHERE id = 3"}
        ]))
        .await;
    assert_ne!(
        st_chk, 200,
        "CHECK violation must abort entire cross-shard 2PC tx"
    );
    let r2_after = c.query("SELECT bal FROM accounts WHERE id = 2").await;
    let r3_after = c.query("SELECT bal FROM accounts WHERE id = 3").await;
    assert_eq!(
        datum_i64(&r2_after["rows"][0][0]),
        1025,
        "shard 2 must roll back!"
    );
    assert_eq!(
        datum_i64(&r3_after["rows"][0][0]),
        1000,
        "shard 3 must roll back!"
    );

    // Concurrent cross-shard 2PC bank transfers (16 tasks x 20 transfers = 320 cross-shard txns!)
    let mut handles = Vec::new();
    for worker in 0..16usize {
        let cc = c.clone();
        handles.push(tokio::spawn(async move {
            let mut seed = (worker as u64 + 1).wrapping_mul(0x9E3779B97F4A7C15);
            let mut ok_count = 0usize;
            for _ in 0..20 {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                let src = ((seed >> 16) as i64).abs() % n_accounts + 1;
                // Force dst to be on a DIFFERENT partition (id % 3 != src % 3)
                let dst_offset = (((seed >> 32) as i64).abs() % 2) + 1;
                let dst = ((src - 1 + dst_offset) % n_accounts) + 1;
                let amt = ((seed >> 48) as i64).abs() % 7 + 1;

                let (st, _) = cc
                    .tx_batch(json!([
                        {"sql": "UPDATE accounts SET bal = bal - ? WHERE id = ?", "params": [amt, src]},
                        {"sql": "UPDATE accounts SET bal = bal + ? WHERE id = ?", "params": [amt, dst]}
                    ]))
                    .await;
                if st == 200 {
                    ok_count += 1;
                }
            }
            ok_count
        }));
    }

    let mut total_ok = 0usize;
    for h in handles {
        total_ok += h.await.unwrap();
    }
    assert!(
        total_ok >= 200,
        "expected most cross-shard 2PC transfers to succeed, got {total_ok}/320"
    );

    // Exact global balance conservation invariant!
    let check = c
        .query("SELECT COUNT(*), SUM(bal), MIN(bal) FROM accounts")
        .await;
    let row = check["rows"][0].as_array().unwrap();
    assert_eq!(datum_i64(&row[0]), n_accounts);
    let got_sum = datum_i64(&row[1]);
    if got_sum != expected_total {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let check2 = c
            .query("SELECT COUNT(*), SUM(bal), MIN(bal) FROM accounts")
            .await;
        let got_sum2 = datum_i64(&check2["rows"][0][1]);
        panic!(
            "SUM(bal) conservation violated! async_commit={async_commit}, immediate_sum={got_sum} (read_lsn={}), after_80ms_sum={got_sum2} (read_lsn={}), expected={expected_total}",
            check["lsn"], check2["lsn"]
        );
    }
    assert!(datum_i64(&row[2]) >= 0, "negative balance found!");

    let dist = c.router.state.dist.as_ref().unwrap();
    if async_commit {
        assert!(
            dist.tx_2pc_async_total
                .load(std::sync::atomic::Ordering::Relaxed)
                > 0,
            "expected Async Commit 2PC path to execute"
        );
    } else {
        assert!(
            dist.tx_2pc_classic_total
                .load(std::sync::atomic::Ordering::Relaxed)
                > 0,
            "expected Classic 2-RTT 2PC path to execute"
        );
    }

    Arc::try_unwrap(c).ok().unwrap().shutdown().await;
}

#[tokio::test]
async fn test_v20_cross_shard_2pc_bank_transfers_async_commit() {
    run_bank_transfer_suite(true).await;
}

#[tokio::test]
async fn test_v20_cross_shard_2pc_bank_transfers_classic_2rtt() {
    run_bank_transfer_suite(false).await;
}

// ---------------------------------------------------------------------------
// T3: Interactive Global Transactions (`gtx:...`), Snapshot Isolation & Rollback
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_v20_interactive_global_tx_si_commit_and_rollback() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query(
        "CREATE TABLE wallets (id BIGINT PRIMARY KEY, bal BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
    )
    .await;
    c.query("INSERT INTO wallets (id, bal) VALUES (1, 100), (2, 100), (3, 100)")
        .await;

    // 1. Begin interactive global tx -> returns `gtx:...`
    let begin_resp = c.post("/v1/tx/begin", &json!({})).await;
    assert_eq!(begin_resp.status().as_u16(), 200);
    let begin_json: Value = begin_resp.json().await.unwrap();
    let tx_id = begin_json["tx_id"].as_str().unwrap().to_string();
    assert!(
        tx_id.starts_with("gtx:"),
        "expected gtx: prefix, got {tx_id}"
    );

    // 2. Stage cross-shard UPDATEs across cell-2 (id=1) & cell-3 (id=2)
    let u1 = c
        .post(
            "/v1/query",
            &json!({"tx_id": tx_id, "sql": "UPDATE wallets SET bal = 60 WHERE id = 1"}),
        )
        .await;
    assert_eq!(u1.status().as_u16(), 200);
    let u2 = c
        .post(
            "/v1/query",
            &json!({"tx_id": tx_id, "sql": "UPDATE wallets SET bal = 140 WHERE id = 2"}),
        )
        .await;
    assert_eq!(u2.status().as_u16(), 200);

    // 3. Outside reader MUST still see pre-commit snapshot (100, 100) — Snapshot Isolation!
    let pre1 = c.query("SELECT bal FROM wallets WHERE id = 1").await;
    let pre2 = c.query("SELECT bal FROM wallets WHERE id = 2").await;
    assert_eq!(datum_i64(&pre1["rows"][0][0]), 100);
    assert_eq!(datum_i64(&pre2["rows"][0][0]), 100);

    // 4. Commit -> atomically visible across both shards!
    let cm = c.post("/v1/tx/commit", &json!({"tx_id": tx_id})).await;
    assert_eq!(cm.status().as_u16(), 200);

    let post1 = c.query("SELECT bal FROM wallets WHERE id = 1").await;
    let post2 = c.query("SELECT bal FROM wallets WHERE id = 2").await;
    assert_eq!(datum_i64(&post1["rows"][0][0]), 60);
    assert_eq!(datum_i64(&post2["rows"][0][0]), 140);

    // 5. Second interactive global tx -> stage writes, then ROLLBACK -> 0 mutations!
    let b2: Value = c
        .post("/v1/tx/begin", &json!({}))
        .await
        .json()
        .await
        .unwrap();
    let tx2 = b2["tx_id"].as_str().unwrap().to_string();
    let _ = c
        .post(
            "/v1/query",
            &json!({"tx_id": tx2, "sql": "UPDATE wallets SET bal = 0 WHERE id = 1"}),
        )
        .await;
    let _ = c
        .post(
            "/v1/query",
            &json!({"tx_id": tx2, "sql": "INSERT INTO wallets (id, bal) VALUES (99, 999)"}),
        )
        .await;
    let rb = c.post("/v1/tx/rollback", &json!({"tx_id": tx2})).await;
    assert_eq!(rb.status().as_u16(), 200);

    let after_rb = c.query("SELECT COUNT(*), SUM(bal) FROM wallets").await;
    assert_eq!(datum_i64(&after_rb["rows"][0][0]), 3);
    assert_eq!(datum_i64(&after_rb["rows"][0][1]), 300);

    c.shutdown().await;
}

// ---------------------------------------------------------------------------
// T4: Chaos Test — Router Crash Mid-2PC (Async Commit Roll-Forward & Roll-Back)
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_v20_chaos_router_crash_async_commit_roll_forward_and_rollback() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query(
        "CREATE TABLE ledger (id BIGINT PRIMARY KEY, val BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
    )
    .await;
    c.query("INSERT INTO ledger (id, val) VALUES (1, 100), (2, 200), (3, 300), (4, 400)")
        .await;
    // Allow background Async Commit Phase-2 of the seed INSERT to finish before injecting raw cell RPCs.
    tokio::time::sleep(Duration::from_millis(40)).await;

    let dist = c.router.state.dist.as_ref().unwrap().clone();
    let meta = dist
        .catalog
        .get_cached("default", "default", "ledger")
        .expect("ledger in global catalog");
    let spec = meta.schema.partition.as_ref().unwrap();

    // Helper: route id -> (partition_id, cell_url, logical_key)
    let locate = |id: i64| -> (u32, String, Bytes) {
        let pid = spec.route_values(&[Datum::Int64(id)]).unwrap();
        let cid = spec.placement_for(pid).unwrap().cell_id.clone();
        let url = dist
            .directory
            .get_cell(&cid)
            .unwrap()
            .snapshot()
            .primary
            .url
            .clone();
        let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)]));
        (pid, url, lk)
    };

    // --- Case 4a: Router SIGKILL AFTER all Async Commit Prewrites succeeded, BEFORE Phase-2 Commit! ---
    // Key 1 (primary) and Key 2 (secondary) are on different Cells.
    let (p1, url1, lk1) = locate(1);
    let (p2, url2, lk2) = locate(2);
    assert_ne!(url1, url2);

    let start_ts = dist.tso.allocate().await.unwrap().as_u64();
    let min_commit_ts = start_ts + 2;

    // Directly prewrite Primary Lock on Cell A with short TTL (30ms) & use_async_commit=true
    let req_p = DistRpcReq::ExecPrewrite(ExecPrewriteReq {
        target: TableTarget::new("default", "default", "ledger"),
        expected_epoch: spec.epoch,
        start_ts,
        primary_key: lk1.clone(),
        primary_partition: p1,
        ttl_ms: 30,
        use_async_commit: true,
        secondaries: vec![(p2, lk2.clone())],
        min_commit_ts,
        is_1pc: false,
        op: DistWriteOp::SqlStatements(vec![(
            "UPDATE ledger SET val = 111 WHERE id = 1".into(),
            vec![],
        )]),
    });
    let req_s = DistRpcReq::ExecPrewrite(ExecPrewriteReq {
        target: TableTarget::new("default", "default", "ledger"),
        expected_epoch: spec.epoch,
        start_ts,
        primary_key: lk1.clone(),
        primary_partition: p1,
        ttl_ms: 30,
        use_async_commit: true,
        secondaries: vec![],
        min_commit_ts,
        is_1pc: false,
        op: DistWriteOp::SqlStatements(vec![(
            "UPDATE ledger SET val = 222 WHERE id = 2".into(),
            vec![],
        )]),
    });

    for (u, req) in [(&url1, &req_p), (&url2, &req_s)] {
        let body = bincode::serialize(req).unwrap();
        let resp = c
            .client
            .post(format!("{u}{INTERNAL_DIST_RPC_PATH}"))
            .header("content-type", "application/octet-stream")
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 200);
        let parsed: simpledb_common::DbResult<DistRpcResp> =
            bincode::deserialize(&resp.bytes().await.unwrap()).unwrap();
        assert!(matches!(parsed.unwrap(), DistRpcResp::Prewritten(m, ..) if m > 0));
    }

    // Notice: WE NEVER SENT Phase-2 `/internal/2pc/commit`! Simulate Router crash + TTL expiry.
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Normal client SELECT via Router MUST auto-resolve and ROLL FORWARD BOTH keys!
    let r1 = c.query("SELECT val FROM ledger WHERE id = 1").await;
    let r2 = c.query("SELECT val FROM ledger WHERE id = 2").await;
    assert_eq!(
        datum_i64(&r1["rows"][0][0]),
        111,
        "Async Commit crash recovery MUST roll forward Primary Key 1!"
    );
    assert_eq!(
        datum_i64(&r2["rows"][0][0]),
        222,
        "Async Commit crash recovery MUST roll forward Secondary Key 2!"
    );
    assert!(
        dist.locks_resolved_total
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 1,
        "expected lock resolver counter to increment"
    );

    // --- Case 4b: Router SIGKILL MID-Prewrite (Primary prewritten, Secondary MISSING!) ---
    let (p3, url3, lk3) = locate(3);
    let (p4, url4, lk4) = locate(4);
    assert_ne!(url3, url4);

    let start_ts2 = dist.tso.allocate().await.unwrap().as_u64();
    let req_p_only = DistRpcReq::ExecPrewrite(ExecPrewriteReq {
        target: TableTarget::new("default", "default", "ledger"),
        expected_epoch: spec.epoch,
        start_ts: start_ts2,
        primary_key: lk3.clone(),
        primary_partition: p3,
        ttl_ms: 30,
        use_async_commit: true,
        secondaries: vec![(p4, lk4.clone())],
        min_commit_ts: start_ts2 + 2,
        is_1pc: false,
        op: DistWriteOp::RawMutations(vec![PercolatorMutation {
            logical_key: lk3.clone(),
            kind: MutationKind::Delete,
        }]),
    });
    let body = bincode::serialize(&req_p_only).unwrap();
    let resp = c
        .client
        .post(format!("{url3}{INTERNAL_DIST_RPC_PATH}"))
        .header("content-type", "application/octet-stream")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 200);

    // Secondary Key 4 was NEVER prewritten! Wait past TTL, then read Key 3 via Router.
    tokio::time::sleep(Duration::from_millis(60)).await;
    let r3 = c.query("SELECT val FROM ledger WHERE id = 3").await;
    assert_eq!(
        datum_i64(&r3["rows"][0][0]),
        300,
        "Partial-Prewrite crash recovery MUST roll back Primary Key 3 and preserve val=300!"
    );

    c.shutdown().await;
}

// ---------------------------------------------------------------------------
// T5: Transparent Global SQL Two-Stage Agg, Pruning, Top-K, Co-located & Shuffle Joins
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_v20_transparent_global_sql_agg_pruning_topk_and_joins() {
    let c = ThreeCellCluster::start(true, false).await;

    // 1. Global Two-Stage Aggregations on 180 rows across 3 Cells
    c.query(
        "CREATE TABLE sbtest (id BIGINT PRIMARY KEY, k BIGINT NOT NULL, grp BIGINT NOT NULL, pad VARCHAR(64)) PARTITION BY HASH(id) PARTITIONS 3",
    )
    .await;

    let mut oracle_rows: Vec<(i64, i64, i64)> = Vec::new();
    for chunk_start in (1..=180i64).step_by(60) {
        let mut vals = Vec::new();
        for id in chunk_start..chunk_start + 60 {
            let k = (id * 37) % 1000 + 1;
            let grp = id % 7;
            oracle_rows.push((id, k, grp));
            vals.push(format!("({id}, {k}, {grp}, 'p_{id:04}')"));
        }
        c.query(&format!(
            "INSERT INTO sbtest (id, k, grp, pad) VALUES {}",
            vals.join(", ")
        ))
        .await;
    }

    // 5-Agg global query (no GROUP BY)
    let g5 = c
        .query("SELECT COUNT(*), SUM(k), AVG(k), MIN(k), MAX(k), COUNT(DISTINCT grp) FROM sbtest")
        .await;
    let r = g5["rows"][0].as_array().unwrap();
    let exp_cnt = oracle_rows.len() as i64;
    let exp_sum: i64 = oracle_rows.iter().map(|x| x.1).sum();
    let exp_min: i64 = oracle_rows.iter().map(|x| x.1).min().unwrap();
    let exp_max: i64 = oracle_rows.iter().map(|x| x.1).max().unwrap();
    assert_eq!(datum_i64(&r[0]), exp_cnt);
    assert_eq!(datum_i64(&r[1]), exp_sum);
    let got_avg = datum_f64(&r[2]);
    assert!((got_avg - (exp_sum as f64 / exp_cnt as f64)).abs() < 1e-3);
    assert_eq!(datum_i64(&r[3]), exp_min);
    assert_eq!(datum_i64(&r[4]), exp_max);
    assert_eq!(datum_i64(&r[5]), 7);

    // Filtered GROUP BY + HAVING + ORDER BY + LIMIT/OFFSET
    let gb = c
        .query(
            "SELECT grp, COUNT(*), SUM(k) FROM sbtest WHERE k > 200 GROUP BY grp HAVING COUNT(*) > 5 ORDER BY grp ASC LIMIT 4 OFFSET 1",
        )
        .await;
    let mut exp_groups: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
    for &(_, k, grp) in &oracle_rows {
        if k > 200 {
            let e = exp_groups.entry(grp).or_insert((0, 0));
            e.0 += 1;
            e.1 += k;
        }
    }
    let exp_filtered: Vec<(i64, i64, i64)> = exp_groups
        .into_iter()
        .filter(|(_, (cnt, _))| *cnt > 5)
        .map(|(g, (cnt, sum))| (g, cnt, sum))
        .skip(1)
        .take(4)
        .collect();
    let got_gb = gb["rows"].as_array().unwrap();
    assert_eq!(got_gb.len(), exp_filtered.len());
    for (got, &(eg, ecnt, esum)) in got_gb.iter().zip(&exp_filtered) {
        assert_eq!(datum_i64(&got[0]), eg);
        assert_eq!(datum_i64(&got[1]), ecnt);
        assert_eq!(datum_i64(&got[2]), esum);
    }

    // Scatter-Gather Top-K ORDER BY + LIMIT
    let topk = c
        .query("SELECT id, k FROM sbtest ORDER BY k DESC, id ASC LIMIT 5")
        .await;
    let mut sorted = oracle_rows.clone();
    sorted.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    for (got, &(eid, ek, _)) in topk["rows"].as_array().unwrap().iter().zip(&sorted[..5]) {
        assert_eq!(datum_i64(&got[0]), eid);
        assert_eq!(datum_i64(&got[1]), ek);
    }

    // 2. Co-located Join (`PARTITION GROUP pg_shop`)
    c.query(
        "CREATE TABLE orders (user_id BIGINT, order_id BIGINT, merchant_id BIGINT, amt BIGINT, PRIMARY KEY (user_id, order_id)) PARTITION BY HASH(user_id) PARTITIONS 3 PARTITION GROUP 'pg_shop'",
    )
    .await;
    c.query(
        "CREATE TABLE order_items (user_id BIGINT, item_id BIGINT, order_id BIGINT, qty BIGINT, PRIMARY KEY (user_id, item_id)) PARTITION BY HASH(user_id) PARTITIONS 3 PARTITION GROUP 'pg_shop'",
    )
    .await;
    // Differently partitioned table for P3 Hash-Shuffle Join!
    c.query(
        "CREATE TABLE merchants (mid BIGINT PRIMARY KEY, mname VARCHAR(32)) PARTITION BY HASH(mid) PARTITIONS 3",
    )
    .await;

    c.query(
        "INSERT INTO orders (user_id, order_id, merchant_id, amt) VALUES (1, 10, 101, 50), (2, 20, 102, 75), (3, 30, 103, 120), (4, 40, 101, 90)",
    )
    .await;
    c.query(
        "INSERT INTO order_items (user_id, item_id, order_id, qty) VALUES (1, 1, 10, 2), (2, 2, 20, 5), (3, 3, 30, 1), (4, 4, 40, 3)",
    )
    .await;
    c.query(
        "INSERT INTO merchants (mid, mname) VALUES (101, 'alpha'), (102, 'beta'), (103, 'gamma')",
    )
    .await;

    // Verify EXPLAIN DISTRIBUTED picks ColocatedPartitionWiseJoin vs ShuffleJoin!
    let exp_coloc = c
        .query("EXPLAIN DISTRIBUTED SELECT o.user_id, o.amt, oi.qty FROM orders o JOIN order_items oi ON o.user_id = oi.user_id")
        .await;
    assert!(
        exp_coloc["rows"][0][1]
            .as_str()
            .unwrap()
            .to_ascii_lowercase()
            .contains("colocated"),
        "unexpected explain: {exp_coloc}"
    );

    let exp_shuf = c
        .query("EXPLAIN DISTRIBUTED SELECT o.order_id, m.mname, o.amt FROM orders o JOIN merchants m ON o.merchant_id = m.mid")
        .await;
    assert!(
        exp_shuf["rows"][0][1]
            .as_str()
            .unwrap()
            .to_ascii_lowercase()
            .contains("shuffle"),
        "unexpected explain: {exp_shuf}"
    );

    // Execute Co-located Join
    let coloc = c
        .query("SELECT o.user_id, o.amt, oi.qty FROM orders o JOIN order_items oi ON o.user_id = oi.user_id")
        .await;
    let mut coloc_map: HashMap<i64, (i64, i64)> = HashMap::new();
    for r in coloc["rows"].as_array().unwrap() {
        coloc_map.insert(datum_i64(&r[0]), (datum_i64(&r[1]), datum_i64(&r[2])));
    }
    assert_eq!(coloc_map.len(), 4);
    assert_eq!(coloc_map[&1], (50, 2));
    assert_eq!(coloc_map[&2], (75, 5));
    assert_eq!(coloc_map[&3], (120, 1));
    assert_eq!(coloc_map[&4], (90, 3));

    // Execute P3 Hash-Shuffle Join (orders partitioned by user_id JOIN merchants partitioned by mid!)
    let shuf = c
        .query("SELECT o.order_id, m.mname, o.amt FROM orders o JOIN merchants m ON o.merchant_id = m.mid")
        .await;
    let mut shuf_map: HashMap<i64, (String, i64)> = HashMap::new();
    for r in shuf["rows"].as_array().unwrap() {
        shuf_map.insert(
            datum_i64(&r[0]),
            (r[1].as_str().unwrap().to_string(), datum_i64(&r[2])),
        );
    }
    assert_eq!(shuf_map.len(), 4);
    assert_eq!(shuf_map[&10], ("alpha".into(), 50));
    assert_eq!(shuf_map[&20], ("beta".into(), 75));
    assert_eq!(shuf_map[&30], ("gamma".into(), 120));
    assert_eq!(shuf_map[&40], ("alpha".into(), 90));

    c.shutdown().await;
}

// ---------------------------------------------------------------------------
// T6: P3 Cloud-Native Generation-based Partition Split (including large >256B rows!)
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_v20_p3_generation_partition_split() {
    let c = ThreeCellCluster::start(true, false).await;

    c.query(
        "CREATE TABLE events (id BIGINT PRIMARY KEY, amt BIGINT NOT NULL, payload VARCHAR(8192)) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (1000), PARTITION p1 VALUES LESS THAN MAXVALUE)",
    )
    .await;

    // Insert 100 rows in [1, 499], 100 rows in [500, 999] with out-of-line values,
    // and 40 rows in [1000, 1039].
    let big_pad = "X".repeat(5000);
    let mut expected_sum = 0i64;
    let mut expected_count = 0i64;

    let mut batch_vals = Vec::new();
    for id in 1..=100i64 {
        let amt = id * 3;
        expected_sum += amt;
        expected_count += 1;
        batch_vals.push(format!("({id}, {amt}, 'small_{id}')"));
    }
    for id in 500..600i64 {
        let amt = id * 2;
        expected_sum += amt;
        expected_count += 1;
        let pay = if id % 5 == 0 {
            format!("{big_pad}_{id}")
        } else {
            format!("mid_{id}")
        };
        batch_vals.push(format!("({id}, {amt}, '{pay}')"));
    }
    for id in 1000..1040i64 {
        let amt = id;
        expected_sum += amt;
        expected_count += 1;
        batch_vals.push(format!("({id}, {amt}, 'hi_{id}')"));
    }
    for chunk in batch_vals.chunks(60) {
        c.query(&format!(
            "INSERT INTO events (id, amt, payload) VALUES {}",
            chunk.join(", ")
        ))
        .await;
    }

    // Verify pre-split total
    let pre = c.query("SELECT COUNT(*), SUM(amt) FROM events").await;
    assert_eq!(datum_i64(&pre["rows"][0][0]), expected_count);
    assert_eq!(datum_i64(&pre["rows"][0][1]), expected_sum);

    // Execute partition split moving [500, 1000) to cell-3!
    c.query(
        "ALTER TABLE events SPLIT PARTITION p0 AT (500) INTO (PARTITION p0_a, PARTITION p0_b ON CELL 'cell-3')",
    )
    .await;

    // Verify SHOW PARTITIONS reflects 3 partitions with p0_b on cell-3
    let sp = c.query("SHOW PARTITIONS FROM events").await;
    let parts = sp["rows"].as_array().unwrap();
    assert_eq!(parts.len(), 3, "expected 3 partitions after split: {sp}");
    assert!(parts.iter().any(|r| r[1] == "p0_a"));
    assert!(parts.iter().any(|r| r[1] == "p0_b" && r[2] == "cell-3"));

    // Verify ZERO double-counting & ZERO missing rows (including large >400B rows!)
    let post = c.query("SELECT COUNT(*), SUM(amt) FROM events").await;
    assert_eq!(
        datum_i64(&post["rows"][0][0]),
        expected_count,
        "row count mismatch after generation split!"
    );
    assert_eq!(
        datum_i64(&post["rows"][0][1]),
        expected_sum,
        "SUM(amt) mismatch after generation split!"
    );

    // Point-read a large (>400B) row that moved to cell-3!
    let big_row = c
        .query("SELECT id, amt, payload FROM events WHERE id = 505")
        .await;
    assert_eq!(big_row["rows"].as_array().unwrap().len(), 1);
    assert_eq!(datum_i64(&big_row["rows"][0][1]), 1010);
    assert!(
        big_row["rows"][0][2]
            .as_str()
            .unwrap()
            .starts_with(&big_pad)
    );

    // Post-split writes to BOTH halves (id=250 -> p0_a, id=750 -> p0_b on cell-3)
    c.query("INSERT INTO events (id, amt, payload) VALUES (250, 100, 'new_left'), (750, 200, 'new_right')")
        .await;
    let post2 = c.query("SELECT COUNT(*), SUM(amt) FROM events").await;
    assert_eq!(datum_i64(&post2["rows"][0][0]), expected_count + 2);
    assert_eq!(datum_i64(&post2["rows"][0][1]), expected_sum + 300);

    c.shutdown().await;
}

// ---------------------------------------------------------------------------
// T7: P3 Global Secondary Index (`CREATE GLOBAL UNIQUE INDEX`)
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_v20_p3_global_unique_secondary_index() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query(
        "CREATE TABLE users (id BIGINT PRIMARY KEY, email VARCHAR(64) NOT NULL, tag VARCHAR(32)) PARTITION BY HASH(id) PARTITIONS 3",
    )
    .await;

    let vals: Vec<String> = (1..=30i64)
        .map(|i| format!("({i}, 'user{i}@example.com', 'grp{}')", i % 3))
        .collect();
    c.query(&format!(
        "INSERT INTO users (id, email, tag) VALUES {}",
        vals.join(", ")
    ))
    .await;

    // 1. Creating a GLOBAL UNIQUE INDEX on a non-unique column (`tag`) MUST fail cleanly during backfill!
    let (st_dup_ddl, _) = c
        .query_raw("CREATE GLOBAL UNIQUE INDEX idx_bad_tag ON users (tag)")
        .await;
    assert_ne!(
        st_dup_ddl, 200,
        "creating GLOBAL UNIQUE INDEX over existing duplicates must fail"
    );

    // 2. Create GLOBAL UNIQUE INDEX on distinct `email` -> succeeds & backfills all 30 rows!
    c.query("CREATE GLOBAL UNIQUE INDEX idx_email ON users (email)")
        .await;

    // 3. Inserting a new unique email succeeds across partitions
    c.query("INSERT INTO users (id, email, tag) VALUES (31, 'user31@example.com', 'grp1')")
        .await;
    assert_eq!(
        datum_i64(&c.query("SELECT COUNT(*) FROM users").await["rows"][0][0]),
        31
    );

    // 4. Inserting a DUPLICATE email on a DIFFERENT partition (id=32 vs id=1) MUST fail AND roll back base row!
    let (st_dup_ins, body_dup_ins) = c
        .query_raw("INSERT INTO users (id, email, tag) VALUES (32, 'user1@example.com', 'grp2')")
        .await;
    assert_ne!(
        st_dup_ins, 200,
        "cross-shard duplicate global unique email must be rejected: {body_dup_ins}"
    );
    let check_32 = c.query("SELECT id FROM users WHERE id = 32").await;
    assert!(
        check_32["rows"].as_array().unwrap().is_empty(),
        "base row id=32 MUST be rolled back atomically when global unique index rejects!"
    );
    assert_eq!(
        datum_i64(&c.query("SELECT COUNT(*) FROM users").await["rows"][0][0]),
        31
    );

    c.shutdown().await;
}

// ---------------------------------------------------------------------------
// T8: Single-Cell Non-Partitioned Zero-Regression Fast-Path
// ---------------------------------------------------------------------------
#[tokio::test]
async fn router_keeps_local_script_results_and_rejects_mixed_scripts_before_writing() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE spread_script (id INT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 3")
        .await;
    let result = c.query("CREATE TABLE local_script (id INT PRIMARY KEY); INSERT INTO local_script VALUES (7); SELECT id, 'a;b' FROM local_script").await;
    assert_eq!(result["results"][2]["rows"], json!([[7, "a;b"]]));
    for sql in [
        "INSERT INTO local_script VALUES (8); SELECT * FROM spread_script",
        "INSERT INTO spread_script VALUES (1); SELECT * FROM local_script",
        "INSERT INTO local_script VALUES (9); SHOW PARTITIONS FROM spread_script",
    ] {
        assert_eq!(c.query_raw(sql).await.0, 400, "{sql}");
    }
    assert_eq!(
        c.query("SELECT id FROM local_script").await["rows"],
        json!([[7]])
    );
    assert_eq!(
        c.query("SELECT id FROM spread_script").await["rows"],
        json!([])
    );
    c.shutdown().await;
}

#[tokio::test]
async fn test_v20_single_cell_non_partitioned_zero_regression() {
    let c = ThreeCellCluster::start(true, false).await;

    c.query("CREATE TABLE legacy_kv (id BIGINT PRIMARY KEY, v VARCHAR(64))")
        .await;
    c.query("INSERT INTO legacy_kv (id, v) VALUES (1, 'a'), (2, 'b')")
        .await;
    let (st_b, _) = c
        .tx_batch(json!([
            {"sql": "UPDATE legacy_kv SET v = 'a2' WHERE id = 1"},
            {"sql": "UPDATE legacy_kv SET v = 'b2' WHERE id = 2"}
        ]))
        .await;
    assert_eq!(st_b, 200);

    let sel = c.query("SELECT id, v FROM legacy_kv ORDER BY id ASC").await;
    assert_eq!(sel["rows"].as_array().unwrap().len(), 2);
    assert_eq!(sel["rows"][0][1], "a2");
    assert_eq!(sel["rows"][1][1], "b2");

    // Non-partitioned table MUST bypass Percolator 2PC entirely!
    let dist = c.router.state.dist.as_ref().unwrap();
    assert_eq!(
        dist.tx_2pc_async_total
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    assert_eq!(
        dist.tx_1pc_total.load(std::sync::atomic::Ordering::Relaxed),
        0
    );

    c.shutdown().await;
}

// ---------------------------------------------------------------------------
// T9: Proptest — Randomized Cross-Shard 2PC Linearizability & SUM Conservation
// ---------------------------------------------------------------------------
proptest! {
    #![proptest_config(ProptestConfig::with_cases(4))]
    #[test]
    fn prop_v20_concurrent_2pc_linearizability_and_conservation(
        transfers in prop::collection::vec((1i64..=18, 1i64..=18, 1i64..=25), 24..40)
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let c = Arc::new(ThreeCellCluster::start(true, false).await);
            c.query(
                "CREATE TABLE prop_accts (id BIGINT PRIMARY KEY, bal BIGINT NOT NULL CHECK (bal >= 0)) PARTITION BY HASH(id) PARTITIONS 3",
            )
            .await;
            let vals: Vec<String> = (1..=18i64).map(|i| format!("({i}, 1000)")).collect();
            c.query(&format!(
                "INSERT INTO prop_accts (id, bal) VALUES {}",
                vals.join(", ")
            ))
            .await;

            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let stop_r = stop.clone();
            let cr = c.clone();
            // Concurrent global snapshot reader checking Invariant I3/I4: EVERY snapshot must read exact SUM(bal) == 18000!
            let reader = tokio::spawn(async move {
                let mut snapshots = 0usize;
                while !stop_r.load(std::sync::atomic::Ordering::Acquire) {
                    let res = cr.query("SELECT SUM(bal) FROM prop_accts").await;
                    let sum = datum_i64(&res["rows"][0][0]);
                    if sum != 18_000 {
                        let rlsn = res["lsn"].as_u64().unwrap();
                        let as_of_resp = cr
                            .client
                            .post(format!("{}/v1/query", cr.url()))
                            .header("x-db-as-of-lsn", rlsn.to_string())
                            .json(&json!({"sql": "SELECT id, bal FROM prop_accts ORDER BY id ASC"}))
                            .send()
                            .await
                            .unwrap()
                            .json::<Value>()
                            .await
                            .unwrap();
                        let as_of_sum: i64 = as_of_resp["rows"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|r| datum_i64(&r[1]))
                            .sum();
                        let dump = cr.query("SELECT id, bal FROM prop_accts ORDER BY id ASC").await;
                        let cur_sum: i64 = dump["rows"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|r| datum_i64(&r[1]))
                            .sum();
                        panic!(
                            "SNAPSHOT ISOLATION VIOLATION: initial_sum={sum} at read_lsn={rlsn}, re-read_at_same_as_of_sum={as_of_sum}, cur_sum={cur_sum}, as_of_rows={}, cur_rows={}",
                            as_of_resp["rows"], dump["rows"]
                        );
                    }
                    snapshots += 1;
                }
                snapshots
            });

            // Concurrent cross-shard transfers across 4 workers
            let chunk_size = transfers.len().div_ceil(4);
            let mut writers = Vec::new();
            for chunk in transfers.chunks(chunk_size.max(1)) {
                let ops = chunk.to_vec();
                let cw = c.clone();
                writers.push(tokio::spawn(async move {
                    for (src, mut dst, amt) in ops {
                        if src == dst {
                            dst = (src % 18) + 1;
                        }
                        let (st, body) = cw
                            .tx_batch(json!([
                                {"sql": "UPDATE prop_accts SET bal = bal - ? WHERE id = ?", "params": [amt, src]},
                                {"sql": "UPDATE prop_accts SET bal = bal + ? WHERE id = ?", "params": [amt, dst]}
                            ]))
                            .await;
                        if st == 200 {
                            let a0 = body["results"][0]["rows_affected"].as_u64().unwrap_or(99);
                            let a1 = body["results"][1]["rows_affected"].as_u64().unwrap_or(99);
                            if a0 != 1 || a1 != 1 {
                                eprintln!(
                                    "[PROP-DIAG] PARTIAL rows_affected! src={src} dst={dst} amt={amt} a0={a0} a1={a1} body={body}"
                                );
                            }
                        }
                    }
                }));
            }
            for w in writers {
                w.await.unwrap();
            }
            stop.store(true, std::sync::atomic::Ordering::Release);
            let snaps = reader.await.unwrap();
            assert!(snaps >= 1);

            let final_sum = datum_i64(
                &c.query("SELECT SUM(bal) FROM prop_accts").await["rows"][0][0],
            );
            assert_eq!(final_sum, 18_000);

            Arc::try_unwrap(c).ok().unwrap().shutdown().await;
        });
    }
}

#[path = "distributed_v20_e2e/architecture.rs"]
mod architecture;
#[path = "distributed_v20_e2e/performance.rs"]
mod performance;

#[path = "distributed_v20_e2e/query.rs"]
mod query;
