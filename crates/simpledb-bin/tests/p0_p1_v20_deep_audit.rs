//! Phase-4 Regression & Property Test Suite for Deep-Audit v2.0 P0/P1 Fixes.
//!
//! Covers:
//! - SQL-P0-1: Lossless MySQL string escaping (`quote_mysql_string` / `format_mysql_node`) + zero SQLi
//! - SQL-P0-2: Positional `$N`/`?` placeholder ordering + volatile expressions (`UUID()`) never frozen
//! - SQL-P0-3: `TwoStageAgg` with `VIRTUAL` generated cols, table alias, nested `HAVING`, unprojected `GROUP BY`, `DECIMAL(30,4)`
//! - SQL-P1-1 + SRV-P1-1: `/*!50000 ... */` live SQL in multi-statement scripts + `USE db` on ReadOnly Replica
//! - STOR-P0-1/2/3: Concurrent Percolator key latches (foreign-lock survival + zero ghost locks) & fail-closed read-only `check_secondary_locks`
//! - STOR-P0-4: Compaction MVCC GC never resurrects deleted keys when L0 tombstone overlays L1 older version
//! - STOR-P0-6: PITR enforces `sst_clips` isolation (zero sibling partition/table/tenant resurrection)
//! - RTR-P0-1/2/3/4/5: `/v1/query/batch` `USE db` + `DROP TABLE` routing, Cell direct `PREPARE`/`EXECUTE` block on partitioned table, fenced Primary rejects `CheckTxnStatus`/`SafeTs`, `PRIMARY_V1` resolution with `CREATE GLOBAL INDEX`
//! - SRV-P0-1: Multi-statement script `Idempotency-Key` replays exact original `SELECT` rows + payload mismatch rejection

use bytes::Bytes;
use proptest::prelude::*;
use reqwest::Client;
use serde_json::{Value, json};
use simpledb_common::codec::{
    decode_datum_memcomparable, encode_mvcc_data_table_prefix, encode_mvcc_index_logical_key,
    encode_mvcc_lock_key, encode_mvcc_row_logical_key, encode_mvcc_write_key_prefix,
    encode_mvcc_write_table_prefix, encode_pk_suffix, prefix_end,
};
use simpledb_common::config::{
    AuthConfig, DistributedConfig, ObjectStoreConfig, StorageConfig, TsoMode, TxnConfig,
};
use simpledb_common::{
    Datum, DbError, DbResult, Durability, IsolationLevel, TableId, TenantContext, TenantId,
    TenantQuota,
};
use simpledb_router::{
    CellPool, RouterDirectory, RouterOptions, RunningRouter, start_router_node_with_options,
};
use simpledb_server::auth_quota::QuotaEnforcer;
use simpledb_server::internal_dist::INTERNAL_DIST_RPC_PATH;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp, TableTarget};
use simpledb_server::{RunningNode, start_primary_node, start_replica_node};
use simpledb_sql::dist_cell::logical_bounds;
use simpledb_sql::parser::{format_mysql_node, parse_mysql_sql, quote_mysql_string};
use simpledb_storage::{
    CellLockTable, LockKind, Manifest, MutationKind, MvccLock, PercolatorMutation,
    PercolatorStorage, PitrTarget, PrewriteRequest, PrimaryStorage, ReplicaStorage, StorageEngine,
    WriteOp, restore_pitr,
};
use simpledb_txn::TxnManager;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

fn open_cfg(dir: &TempDir) -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 1,
        gc_grace_period_secs: 0,
        replica_poll_interval_ms: 20,
        replica_lsn_wait_timeout_ms: 1_000,
        blob_inline_threshold_bytes: 256,
        ..StorageConfig::default()
    }
}

struct AuditCluster {
    _dirs: Vec<TempDir>,
    primaries: Vec<RunningNode>,
    router: RunningRouter,
    client: Client,
}

impl AuditCluster {
    async fn start() -> Self {
        let (mut dirs, mut primaries, mut specs) = (Vec::new(), Vec::new(), Vec::new());
        for i in 1..=3 {
            let cid = format!("cell-{i}");
            let dir = tempfile::tempdir().unwrap();
            let p = start_primary_node(
                "127.0.0.1:0".parse().unwrap(),
                &cid,
                open_cfg(&dir),
                TxnConfig::default(),
                AuthConfig::default(),
            )
            .await
            .unwrap();
            specs.push((cid, p.url()));
            primaries.push(p);
            dirs.push(dir);
        }
        let dcfg = DistributedConfig {
            enabled: true,
            tso_mode: TsoMode::Embedded,
            async_commit: true,
            lock_ttl_ms: 3_000,
            ..DistributedConfig::default()
        };
        let router = start_router_node_with_options(
            "127.0.0.1:0".parse().unwrap(),
            specs[0].1.clone(),
            vec![],
            RouterOptions {
                default_cell_id: Some(specs[0].0.clone()),
                distributed: Some(dcfg),
                ..RouterOptions::default()
            },
        )
        .await
        .unwrap();
        for (cid, url) in specs.into_iter().skip(1) {
            router.state.directory.upsert_cell(cid, url, vec![]);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        Self {
            _dirs: dirs,
            primaries,
            router,
            client: Client::builder().no_gzip().no_zstd().build().unwrap(),
        }
    }

    async fn query(&self, sql: &str, params: Value) -> Value {
        let r = self
            .client
            .post(format!("{}/v1/query", self.router.url()))
            .json(&json!({"sql": sql, "params": params}))
            .send()
            .await
            .unwrap();
        let st = r.status().as_u16();
        let txt = r.text().await.unwrap();
        assert_eq!(st, 200, "SQL `{sql}` failed ({st}): {txt}");
        serde_json::from_str(&txt).unwrap()
    }

    async fn shutdown(self) {
        self.router.shutdown().await;
        for p in self.primaries {
            p.shutdown().await;
        }
    }
}

// ===========================================================================
// 1. SQL-P0-1: Lossless MySQL string escaping round-trip & zero SQLi
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_sql_p0_1_mysql_literal_escape_roundtrip_and_zero_sqli(
        s in prop::collection::vec(
            prop_oneof![
                Just('\\'), Just('\''), Just('"'), Just('\0'), Just('\n'), Just('\r'),
                Just(';'), Just('-'), Just('*'), Just('/'), Just('a'), Just('中'), Just('😀'),
            ],
            0..48
        ).prop_map(|cs| cs.into_iter().collect::<String>())
    ) {
        let lit = quote_mysql_string(&s, '\'');
        let parsed = parse_mysql_sql(&format!("SELECT {lit}")).expect("quoted literal must parse");
        assert_eq!(parsed.statements.len(), 1);
        let reformatted = format_mysql_node(&parsed.statements[0]);
        let reparsed = parse_mysql_sql(&reformatted).expect("format_mysql_node output must parse");
        assert_eq!(reparsed.statements.len(), 1, "SQLi split detected in: {reformatted}");
        assert_eq!(
            format_mysql_node(&reparsed.statements[0]),
            reformatted,
            "format_mysql_node lost escaping on second round-trip: {reformatted}"
        );
        // Verify AST equality across round-trip!
        assert_eq!(reparsed.statements[0], parsed.statements[0]);
    }
}

#[tokio::test]
async fn test_sql_p0_1_distributed_zero_sqli_literal_roundtrip() {
    let c = AuditCluster::start().await;
    // Verify lossless literal round-trip through live SQL execution for adversarial strings
    for s in [
        r"foo\'; DROP TABLE sqli_t; -- \0 'bar'",
        "a\\b'c\"d\0e\nf\rg;h/*i*/j--k",
        "中文\\'😀\\\\",
    ] {
        let lit = quote_mysql_string(s, '\'');
        let p = parse_mysql_sql(&format!("SELECT {lit}")).unwrap();
        let sql2 = format_mysql_node(&p.statements[0]);
        let res = c.query(&sql2, json!([])).await;
        assert_eq!(
            res["rows"][0][0].as_str(),
            Some(s),
            "SQL execution round-trip failed for {s:?}"
        );
    }
    c.query(
        "CREATE TABLE sqli_t (id BIGINT PRIMARY KEY, grp INT, note TEXT) PARTITION BY HASH(id) PARTITIONS 3",
        json!([]),
    )
    .await;
    let evil = r"foo\'; DROP TABLE sqli_t; -- \0 'bar'";
    c.query(
        "INSERT INTO sqli_t (id, grp, note) VALUES (1, 1, ?), (2, 1, 'safe')",
        json!([evil]),
    )
    .await;
    // Distributed TwoStageAgg with backslash/quote literal pushed into partial agg WHERE
    let agg = c
        .query(
            "SELECT grp, COUNT(*) FROM sqli_t WHERE note = ? GROUP BY grp",
            json!([evil]),
        )
        .await;
    assert_eq!(agg["rows"].as_array().unwrap().len(), 1);
    assert_eq!(agg["rows"][0][1].as_i64(), Some(1));
    // Distributed point UPDATE with adversarial literal
    let evil2 = r"updated\' OR 1=1 -- \\";
    c.query("UPDATE sqli_t SET note = ? WHERE id = 1", json!([evil2]))
        .await;
    let sel = c
        .query("SELECT note FROM sqli_t WHERE id = 1", json!([]))
        .await;
    assert_eq!(sel["rows"][0][0].as_str(), Some(evil2));
    c.shutdown().await;
}

// ===========================================================================
// 2. SQL-P0-2: Positional $N/? placeholder swap & volatile expr never frozen
// ===========================================================================
#[tokio::test]
async fn test_sql_p0_2_positional_placeholder_swap_and_volatile_not_frozen() {
    let c = AuditCluster::start().await;
    c.query(
        "CREATE TABLE ph_t (id BIGINT PRIMARY KEY, v BIGINT, tag TEXT) PARTITION BY HASH(id) PARTITIONS 3",
        json!([]),
    )
    .await;
    c.query(
        "INSERT INTO ph_t VALUES (10, 1, 'a'), (20, 2, 'b')",
        json!([]),
    )
    .await;

    // Swapped positional placeholders: $2 is new value, $1 is PK!
    c.query("UPDATE ph_t SET v = $2 WHERE id = $1", json!([10, 999]))
        .await;
    let r1 = c
        .query("SELECT id, v FROM ph_t ORDER BY id", json!([]))
        .await;
    assert_eq!(r1["rows"], json!([[10, 999], [20, 2]]));

    // Mixed expression with positional `?`
    c.query(
        "UPDATE ph_t SET tag = CONCAT(?, '_suf') WHERE id = ?",
        json!(["pre", 20]),
    )
    .await;
    let r2 = c
        .query("SELECT tag FROM ph_t WHERE id = 20", json!([]))
        .await;
    assert_eq!(r2["rows"][0][0].as_str(), Some("pre_suf"));

    // Volatile NOW(6) must NOT be frozen across repeated parameterized UPDATE calls
    c.query(
        "UPDATE ph_t SET tag = CAST(NOW(6) AS CHAR) WHERE id = ?",
        json!([10]),
    )
    .await;
    let u1 = c
        .query("SELECT tag FROM ph_t WHERE id = 10", json!([]))
        .await["rows"][0][0]
        .as_str()
        .unwrap()
        .to_string();
    tokio::time::sleep(Duration::from_millis(5)).await;
    c.query(
        "UPDATE ph_t SET tag = CAST(NOW(6) AS CHAR) WHERE id = ?",
        json!([10]),
    )
    .await;
    let u2 = c
        .query("SELECT tag FROM ph_t WHERE id = 10", json!([]))
        .await["rows"][0][0]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(u1, u2, "volatile NOW(6) was frozen in compiled point SQL!");
    c.shutdown().await;
}

// ===========================================================================
// 3. SQL-P0-3: TwoStageAgg virtual col, alias, nested HAVING, unprojected GB, high-prec Decimal
// ===========================================================================
#[tokio::test]
async fn test_sql_p0_3_two_stage_agg_virtual_col_alias_nested_having_unprojected_gb() {
    let c = AuditCluster::start().await;
    c.query(
        "CREATE TABLE agg_t (
            id BIGINT PRIMARY KEY,
            grp INT NOT NULL,
            v BIGINT NOT NULL,
            v2 BIGINT GENERATED ALWAYS AS (v * 2) VIRTUAL,
            amt DECIMAL(30, 4) NOT NULL
        ) PARTITION BY HASH(id) PARTITIONS 3",
        json!([]),
    )
    .await;
    c.query(
        "INSERT INTO agg_t (id, grp, v, amt) VALUES
         (1, 1, 5,  '10000000000000000000.0001'),
         (2, 1, 10, '20000000000000000000.0002'),
         (3, 2, 15, '30000000000000000000.0003'),
         (4, 2, 20, '40000000000000000000.0004'),
         (5, 3, 2,  '0.0005')",
        json!([]),
    )
    .await;

    // Table alias `p`, virtual generated column `p.v2`, nested `COALESCE(SUM(p.v2), 0) > 20`
    let r1 = c
        .query(
            "SELECT p.grp, SUM(p.v2), COUNT(*) FROM agg_t AS p GROUP BY p.grp HAVING COALESCE(SUM(p.v2), 0) > 20 ORDER BY p.grp",
            json!([]),
        )
        .await;
    assert_eq!(r1["rows"], json!([[1, 30, 2], [2, 70, 2]]));

    // Unprojected GROUP BY column referenced in HAVING
    let r2 = c
        .query(
            "SELECT SUM(v) FROM agg_t GROUP BY grp HAVING grp >= 2 ORDER BY SUM(v)",
            json!([]),
        )
        .await;
    assert_eq!(r2["rows"], json!([[2], [35]]));

    // High-precision DECIMAL(30,4) exceeding i64::MAX without f64 precision loss
    let r3 = c
        .query("SELECT SUM(amt) FROM agg_t WHERE grp <= 2", json!([]))
        .await;
    assert_eq!(
        r3["rows"][0][0].as_str(),
        Some("100000000000000000000.0010")
    );
    c.shutdown().await;
}

// ===========================================================================
// 4. SQL-P1-1 + SRV-P1-1: Conditional comment /*!50000 ... */ & Replica USE db
// ===========================================================================
#[tokio::test]
async fn test_sql_p1_1_and_srv_p1_1_conditional_comment_and_replica_use_db() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = open_cfg(&dir);
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "p-cell",
        cfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let replica = start_replica_node(
        "127.0.0.1:0".parse().unwrap(),
        "p-cell",
        cfg,
        TxnConfig::default(),
        AuthConfig::default(),
        Some(primary.url()),
    )
    .await
    .unwrap();
    let cli = Client::builder().no_gzip().no_zstd().build().unwrap();

    // SQL-P1-1: conditional comment inside multi-statement script must execute live SQL
    let r = cli
        .post(format!("{}/v1/query", primary.url()))
        .json(&json!({
            "sql": "CREATE TABLE t_cmt (id INT PRIMARY KEY); /*!50000 INSERT INTO t_cmt VALUES (42) */; SELECT id FROM t_cmt"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let body: Value = r.json().await.unwrap();
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[2]["rows"], json!([[42]]));

    // Create db2 + table on primary, wait for replica sync
    let r2 = cli
        .post(format!("{}/v1/query", primary.url()))
        .json(&json!({
            "sql": "CREATE DATABASE db2; USE db2; CREATE TABLE t_rep (id INT PRIMARY KEY, v INT); INSERT INTO t_rep VALUES (1, 777)"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let min_lsn = r2.json::<Value>().await.unwrap()["lsn"].as_u64().unwrap();

    // SRV-P1-1: `USE db2; SELECT v FROM t_rep` must succeed on ReadOnly Replica!
    let rep_r = cli
        .post(format!("{}/v1/query", replica.url()))
        .header("x-db-min-lsn", min_lsn.to_string())
        .json(&json!({"sql": "USE db2; SELECT v FROM t_rep"}))
        .send()
        .await
        .unwrap();
    let st = rep_r.status().as_u16();
    let txt = rep_r.text().await.unwrap();
    assert_eq!(st, 200, "Replica rejected `USE db2; SELECT`: {txt}");
    let rep_body: Value = serde_json::from_str(&txt).unwrap();
    assert_eq!(rep_body["results"][1]["rows"], json!([[777]]));

    replica.shutdown().await;
    primary.shutdown().await;
}

// ===========================================================================
// 5. STOR-P0-1/2/3: Concurrent Percolator latch + fail-closed read-only check_secondary_locks
// ===========================================================================
#[tokio::test]
async fn test_stor_p0_1_2_3_concurrent_percolator_latch_and_readonly_check_secondaries() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = open_cfg(&dir);
    let (tid, tbl): (TenantId, TableId) = (1, 901);
    let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)]));
    let lock_key = encode_mvcc_lock_key(tid, tbl, &lk);

    {
        let st = PrimaryStorage::open(cfg.clone()).await.unwrap();
        let eng: Arc<dyn StorageEngine> = st.clone();
        let perc = PercolatorStorage::new(eng.clone());

        // 5a. Foreign lock must survive stale rollback_2pc racing with a newer prewrite
        perc.prewrite(PrewriteRequest {
            tenant_id: tid,
            table_id: tbl,
            start_ts: 100,
            primary_key: lk.clone(),
            primary_partition: 0,
            ttl_ms: 60_000,
            use_async_commit: false,
            secondaries: Vec::new(),
            min_commit_ts: 101,
            mutations: vec![PercolatorMutation {
                logical_key: lk.clone(),
                kind: MutationKind::Put(Bytes::from_static(b"v100")),
            }],
        })
        .await
        .unwrap();
        // Rollback 100 then prewrite 200, racing stale rollback_2pc(100) against prewrite(200)
        perc.rollback_2pc(tid, tbl, 100, std::slice::from_ref(&lk))
            .await
            .unwrap();
        perc.prewrite(PrewriteRequest {
            tenant_id: tid,
            table_id: tbl,
            start_ts: 200,
            primary_key: lk.clone(),
            primary_partition: 0,
            ttl_ms: 60_000,
            use_async_commit: false,
            secondaries: Vec::new(),
            min_commit_ts: 201,
            mutations: vec![PercolatorMutation {
                logical_key: lk.clone(),
                kind: MutationKind::Put(Bytes::from_static(b"v200")),
            }],
        })
        .await
        .unwrap();
        // Stale rollback of ts=100 MUST NOT delete ts=200's lock!
        perc.rollback_2pc(tid, tbl, 100, std::slice::from_ref(&lk))
            .await
            .unwrap();
        let live = st
            .lock_table()
            .unwrap()
            .get_lock(&lock_key)
            .expect("foreign lock ts=200 was deleted by stale rollback ts=100!");
        assert_eq!(live.start_ts, 200);
        perc.commit_2pc(
            tid,
            tbl,
            200,
            210,
            std::slice::from_ref(&lk),
            Durability::Sync,
        )
        .await
        .unwrap();

        // 5b. Concurrent commit_local vs check_txn_status: zero ghost lock after flush + reopen
        for iter in 0..16u64 {
            let sts = 400 + iter * 20;
            let k =
                encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(100 + iter as i64)]));
            let p1 = perc.clone();
            let p2 = perc.clone();
            let k1 = k.clone();
            let k2 = k.clone();
            let (cl_res, chk_res) = tokio::join!(
                p1.commit_local(
                    tid,
                    sts,
                    vec![(
                        tbl,
                        0,
                        vec![PercolatorMutation {
                            logical_key: k1,
                            kind: MutationKind::Put(Bytes::from_static(b"local")),
                        }],
                    )],
                ),
                p2.check_txn_status(tid, tbl, &k2, sts, sts + 10, 0, true),
            );
            let _ = chk_res.unwrap();
            let got = perc.mvcc_get(tid, tbl, &k, sts + 15).await.unwrap();
            if cl_res.is_ok() {
                assert_eq!(got, Some(Bytes::from_static(b"local")));
            } else {
                assert_eq!(got, None);
            }
        }
        st.flush_memtable().await.unwrap();

        // 5c. STOR-P0-3: check_secondary_locks on read-only ReplicaStorage MUST fail closed with Err(ReadOnly)
        let rep = ReplicaStorage::open(cfg.clone()).await.unwrap();
        let rep_perc = PercolatorStorage::new(rep);
        let err = rep_perc
            .check_secondary_locks(tid, tbl, 200, std::slice::from_ref(&lk))
            .await
            .unwrap_err();
        assert!(
            matches!(err, DbError::ReadOnly),
            "expected Err(ReadOnly) on read-only check_secondary_locks, got {err:?}"
        );
    }

    // Reopen primary: ZERO ghost locks across all keys
    let st2 = PrimaryStorage::open(cfg).await.unwrap();
    for iter in 0..16u64 {
        let k = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(100 + iter as i64)]));
        assert!(
            st2.lock_table()
                .unwrap()
                .get_lock(&encode_mvcc_lock_key(tid, tbl, &k))
                .is_none()
        );
    }
}

// ===========================================================================
// 6. STOR-P0-4: Compaction MVCC GC never resurrects deleted key across L0/L1
// ===========================================================================
#[tokio::test]
async fn test_stor_p0_4_compaction_mvcc_gc_never_resurrects_deleted_key() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = open_cfg(&dir);
    let st = PrimaryStorage::open(cfg).await.unwrap();
    let eng: Arc<dyn StorageEngine> = st.clone();
    let perc = PercolatorStorage::new(eng.clone());
    let (tid, tbl): (TenantId, TableId) = (1, 902);
    let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(77)]));

    // Write K@20 Put("old") -> flush -> compact to L1
    let cts1 = perc
        .commit_local(
            tid,
            18,
            vec![(
                tbl,
                0,
                vec![PercolatorMutation {
                    logical_key: lk.clone(),
                    kind: MutationKind::Put(Bytes::from_static(b"old_zombie")),
                }],
            )],
        )
        .await
        .unwrap();
    st.flush_memtable().await.unwrap();
    st.compact_now(0).await.unwrap();

    // Write K@50 Delete -> flush to L0 (now L0 has Delete, L1 has older Put)
    let del_sts = cts1 + 20;
    let cts2 = perc
        .commit_local(
            tid,
            del_sts,
            vec![(
                tbl,
                0,
                vec![PercolatorMutation {
                    logical_key: lk.clone(),
                    kind: MutationKind::Delete,
                }],
            )],
        )
        .await
        .unwrap();
    st.flush_memtable().await.unwrap();

    // Compact with GC watermark > cts2 -> MUST NOT drop Delete above older Put!
    st.compact_now(cts2 + 10).await.unwrap();
    let val = perc.mvcc_get(tid, tbl, &lk, cts2 + 20).await.unwrap();
    assert_eq!(val, None, "ZOMBIE RESURRECTION after compaction MVCC GC!");
}

// ===========================================================================
// 7. STOR-P0-6: PITR enforces sst_clips isolation (zero sibling/other-tenant leak)
// ===========================================================================
#[tokio::test]
async fn test_stor_p0_6_pitr_enforces_sst_clips_isolation() {
    let src_dir = tempfile::tempdir().unwrap();
    let split_dir = tempfile::tempdir().unwrap();
    let pitr_dir = tempfile::tempdir().unwrap();

    let src = PrimaryStorage::open(open_cfg(&src_dir)).await.unwrap();
    let src_perc = PercolatorStorage::new(src.clone());
    let lo_pk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(10)]));
    let hi_pk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(500)]));

    for (tid, tbl, ts, val) in [
        (1u64, 100u32, 100u64, Bytes::from(vec![b'A'; 512])),
        (1u64, 200u32, 200u64, Bytes::from(vec![b'B'; 512])),
        (2u64, 100u32, 300u64, Bytes::from(vec![b'C'; 512])),
    ] {
        src_perc
            .commit_local(
                tid,
                ts,
                vec![(
                    tbl,
                    0,
                    vec![
                        PercolatorMutation {
                            logical_key: lo_pk.clone(),
                            kind: MutationKind::Put(Bytes::from_static(b"lo")),
                        },
                        PercolatorMutation {
                            logical_key: hi_pk.clone(),
                            kind: MutationKind::Put(val),
                        },
                    ],
                )],
            )
            .await
            .unwrap();
    }
    src.flush_memtable().await.unwrap();

    // Clip to tenant=1, table=100, pk >= 100 (excludes lo_pk=10, table=200, and tenant=2!)
    let split_key = encode_mvcc_write_key_prefix(
        1,
        100,
        &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(100)])),
    );
    let desc = src
        .export_zero_copy_split_snapshot(
            "sp_pitr".into(),
            "cell-1".into(),
            1,
            100,
            Some(split_key),
            None,
        )
        .await
        .unwrap();

    let split_cfg = open_cfg(&split_dir);
    let target_lsn = {
        let cell = PrimaryStorage::open(split_cfg.clone()).await.unwrap();
        cell.install_zero_copy_split_ssts(&desc).await.unwrap();
        // Write one additional post-split row so WAL also advances
        let cell_perc = PercolatorStorage::new(cell.clone());
        let extra_pk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(600)]));
        cell_perc
            .commit_local(
                1,
                400,
                vec![(
                    100,
                    0,
                    vec![PercolatorMutation {
                        logical_key: extra_pk,
                        kind: MutationKind::Put(Bytes::from_static(b"post_split")),
                    }],
                )],
            )
            .await
            .unwrap();
        cell.visible_lsn()
    };

    // Run PITR from split_dir -> pitr_dir
    let pitr_cfg = open_cfg(&pitr_dir);
    restore_pitr(
        &split_cfg.object_store,
        &pitr_cfg.object_store,
        PitrTarget::Lsn(target_lsn),
    )
    .await
    .unwrap();

    let restored = PrimaryStorage::open(pitr_cfg).await.unwrap();
    let r_perc = PercolatorStorage::new(restored.clone());
    let snap = restored.visible_lsn().max(500);

    // Target hi_pk=500 & post-split extra_pk=600 MUST exist; clipped lo_pk=10 MUST NOT exist!
    assert_eq!(
        r_perc.mvcc_get(1, 100, &hi_pk, 500).await.unwrap(),
        Some(Bytes::from(vec![b'A'; 512]))
    );
    assert_eq!(r_perc.mvcc_get(1, 100, &lo_pk, 500).await.unwrap(), None);

    // Sibling table (1, 200) and other tenant (2, 100) MUST have ZERO keys!
    for (tid, tbl) in [(1u64, 200u32), (2u64, 100u32)] {
        for pfx in [
            encode_mvcc_write_table_prefix(tid, tbl),
            encode_mvcc_data_table_prefix(tid, tbl),
        ] {
            let end = prefix_end(&pfx).unwrap();
            let rows = restored.scan_raw(&pfx, &end, snap).await.unwrap();
            assert!(
                rows.is_empty(),
                "PITR leaked clipped sibling/tenant ({tid},{tbl}): {} keys",
                rows.len()
            );
        }
    }
}

// ===========================================================================
// 8. RTR-P0-1/2/3/4/5: Batch USE+DROP, Cell direct PREPARE block, Fenced Primary RPCs, Global Index PRIMARY_V1
// ===========================================================================
#[tokio::test]
async fn test_rtr_p0_1_2_3_4_5_batch_use_drop_fenced_primary_and_gidx_primary_v1() {
    let c = AuditCluster::start().await;

    // Create db2 + partitioned table + global secondary index
    c.query("CREATE DATABASE db2", json!([])).await;
    let r = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-database", "db2")
        .json(&json!({
            "sql": "CREATE TABLE p_tbl (id BIGINT PRIMARY KEY, email VARCHAR(64), v BIGINT) PARTITION BY HASH(id) PARTITIONS 3"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let r_gi = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-database", "db2")
        .json(&json!({"sql": "CREATE GLOBAL UNIQUE INDEX idx_email ON p_tbl (email)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_gi.status(), 200);

    // Insert cross-partition rows via router (2PC + GIDX) and query via global index
    let r_ins = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-database", "db2")
        .json(&json!({"sql": "INSERT INTO p_tbl VALUES (1, 'a@x.io', 10), (2, 'b@x.io', 20), (3, 'c@x.io', 30)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ins.status(), 200);
    let r_lk = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-database", "db2")
        .json(&json!({"sql": "SELECT id, v FROM p_tbl WHERE email = 'b@x.io'"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_lk.status(), 200);
    let lk_body: Value = r_lk.json().await.unwrap();
    assert_eq!(lk_body["rows"], json!([[2, 20]]));

    // RTR-P0-1: Direct Cell PREPARE/EXECUTE against a partitioned table MUST be rejected!
    let prep_r = c
        .client
        .post(format!("{}/v1/prepare", c.primaries[0].url()))
        .header("x-db-database", "db2")
        .json(&json!({"name": "p1", "sql": "SELECT * FROM p_tbl WHERE id = ?"}))
        .send()
        .await
        .unwrap();
    if prep_r.status().is_success() {
        let ex_r = c
            .client
            .post(format!("{}/v1/execute", c.primaries[0].url()))
            .header("x-db-database", "db2")
            .json(&json!({"stmt_id": "p1", "params": [1]}))
            .send()
            .await
            .unwrap();
        assert!(
            !ex_r.status().is_success(),
            "Cell allowed direct EXECUTE on partitioned table!"
        );
    }

    // RTR-P0-1: `/v1/query/batch` with `USE db2` then `DROP TABLE p_tbl` MUST NOT bypass distributed DDL!
    let batch_r = c
        .client
        .post(format!("{}/v1/query/batch", c.router.url()))
        .json(&json!({
            "queries": [
                {"sql": "USE db2"},
                {"sql": "DROP TABLE p_tbl"}
            ]
        }))
        .send()
        .await
        .unwrap();
    // Either router rejects partitioned DROP in batch or handles it cleanly — either way, table must NOT be silently orphaned!
    if batch_r.status().is_success() {
        let after = c
            .client
            .post(format!("{}/v1/query", c.router.url()))
            .header("x-db-database", "db2")
            .json(&json!({"sql": "SELECT * FROM p_tbl"}))
            .send()
            .await
            .unwrap();
        assert!(!after.status().is_success());
    }

    // RTR-P0-2: Fenced primary MUST reject CheckTxnStatus and SafeTs internal RPCs!
    let p2_prim = c.primaries[2]
        .state
        .current_runtime()
        .primary_storage
        .clone()
        .unwrap();
    p2_prim.mark_fenced();
    let rpc_res = |req: DistRpcReq| {
        let cli = c.client.clone();
        let url = format!("{}{INTERNAL_DIST_RPC_PATH}", c.primaries[2].url());
        async move {
            let raw = bincode::serialize(&req).unwrap();
            let bytes = cli
                .post(&url)
                .body(raw)
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            bincode::deserialize::<DbResult<DistRpcResp>>(&bytes).unwrap()
        }
    };
    let r1 = rpc_res(DistRpcReq::SafeTs(0, 100, 0)).await;
    assert!(
        matches!(r1, Err(DbError::ServerBusy(_))),
        "fenced primary accepted SafeTs: {r1:?}"
    );
    let r2 = rpc_res(DistRpcReq::CheckTxnStatus(
        TableTarget::new("default", "default", "t"),
        Bytes::from_static(b"k"),
        10,
        20,
        false,
    ))
    .await;
    assert!(
        matches!(r2, Err(DbError::ServerBusy(_))),
        "fenced primary accepted CheckTxnStatus: {r2:?}"
    );

    c.shutdown().await;
}

// ===========================================================================
// 9. SRV-P0-1: Multi-statement script Idempotency-Key replays exact SELECT rows
// ===========================================================================
#[tokio::test]
async fn test_srv_p0_1_multistmt_script_idempotency_replay() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "idem-cell",
        open_cfg(&dir),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let cli = Client::builder().no_gzip().no_zstd().build().unwrap();
    let url = format!("{}/v1/query", node.url());

    cli.post(&url)
        .json(&json!({"sql": "CREATE TABLE t_idem (id INT PRIMARY KEY, v TEXT); INSERT INTO t_idem VALUES (1, 'alpha'), (2, 'beta')"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let script = "SELECT v FROM t_idem ORDER BY id; DROP TABLE t_idem";
    let r1 = cli
        .post(&url)
        .header("idempotency-key", "script-idem-001")
        .json(&json!({"sql": script}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let b1: Value = r1.json().await.unwrap();
    assert_eq!(b1["results"][0]["rows"], json!([["alpha"], ["beta"]]));

    // Exact replay after table has already been dropped MUST return original SELECT rows with replay header!
    let r2 = cli
        .post(&url)
        .header("idempotency-key", "script-idem-001")
        .json(&json!({"sql": script}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    assert_eq!(
        r2.headers()
            .get("x-idempotency-replayed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    let b2: Value = r2.json().await.unwrap();
    assert_eq!(b2["results"][0]["rows"], json!([["alpha"], ["beta"]]));

    // Reusing the same key with a different write payload MUST fail (400 semantic error)!
    let r3 = cli
        .post(&url)
        .header("idempotency-key", "script-idem-001")
        .json(&json!({"sql": "SELECT 1; CREATE TABLE t_other (id INT PRIMARY KEY)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), 400);

    node.shutdown().await;
}

// ===========================================================================
// ROUND-2 HIGH-FREQUENCY P0/P1 REGRESSION TESTS
// ===========================================================================

// R2-A2 [P0]: CellLockTable::record_range_read_and_check_overlap must detect locks when >=2 locks exist
#[test]
fn test_r2_a2_mvcc_lock_range_overlap_multi_locks_secondary_index() {
    let lt = CellLockTable::new();
    let (tid, tbl, idx_id): (TenantId, TableId, u32) = (1, 700, 1);
    let idx_val_1 = encode_pk_suffix(&[Datum::Int64(1)]);
    let idx_val_2 = encode_pk_suffix(&[Datum::Int64(2)]);
    let idx_val_3 = encode_pk_suffix(&[Datum::Int64(3)]);
    let pk1 = encode_pk_suffix(&[Datum::Int64(10)]);
    let pk2 = encode_pk_suffix(&[Datum::Int64(20)]);

    let lk1 = encode_mvcc_index_logical_key(idx_id, &[idx_val_1.as_ref(), pk1.as_ref()].concat());
    let lk2 = encode_mvcc_index_logical_key(idx_id, &[idx_val_2.as_ref(), pk2.as_ref()].concat());
    let k1 = encode_mvcc_lock_key(tid, tbl, &lk1);
    let k2 = encode_mvcc_lock_key(tid, tbl, &lk2);

    let mk_lock = |lk: Bytes| MvccLock {
        lock_type: LockKind::Put,
        start_ts: 10,
        primary_key: lk,
        primary_partition: 0,
        ttl_ms: 60_000,
        created_unix_ms: 1,
        min_commit_ts: 11,
        use_async_commit: false,
        secondaries: Vec::new(),
        short_value: None,
    };
    lt.try_insert_tentative(k1, mk_lock(lk1.clone())).unwrap();
    lt.try_insert_tentative(k2, mk_lock(lk2.clone())).unwrap();

    // Scan c = 1: previously missed lk1 because encode_bytes_ascending pushed lo past both lk1 & lk2!
    let pfx1 = encode_mvcc_index_logical_key(idx_id, &idx_val_1);
    let (swk1, ewk1) = logical_bounds(tid, tbl, &pfx1).unwrap();
    let hit1 = lt.record_range_read_and_check_overlap(tid, tbl, &swk1, &ewk1, 20);
    assert!(
        hit1.is_some(),
        "range scan c=1 bypassed Percolator lock lk1 when >=2 locks existed!"
    );

    // Scan c = 2: must hit lk2
    let pfx2 = encode_mvcc_index_logical_key(idx_id, &idx_val_2);
    let (swk2, ewk2) = logical_bounds(tid, tbl, &pfx2).unwrap();
    assert!(
        lt.record_range_read_and_check_overlap(tid, tbl, &swk2, &ewk2, 20)
            .is_some()
    );

    // Scan c = 3: must NOT hit unrelated locks
    let pfx3 = encode_mvcc_index_logical_key(idx_id, &idx_val_3);
    let (swk3, ewk3) = logical_bounds(tid, tbl, &pfx3).unwrap();
    assert!(
        lt.record_range_read_and_check_overlap(tid, tbl, &swk3, &ewk3, 20)
            .is_none()
    );
}

// R2-A3 [P1]: Compaction physically reclaims overwritten >4KiB MVCC_DATA entries (no double-encoding leak)
#[tokio::test]
async fn test_r2_a3_compaction_reclaims_overwritten_large_mvcc_data() {
    let dir = tempfile::tempdir().unwrap();
    let st = PrimaryStorage::open(open_cfg(&dir)).await.unwrap();
    let perc = PercolatorStorage::new(st.clone());
    let (tid, tbl): (TenantId, TableId) = (1, 701);
    let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)]));

    let big1 = Bytes::from(vec![b'X'; 8 * 1024]);
    let big2 = Bytes::from(vec![b'Y'; 8 * 1024]);
    let cts1 = perc
        .commit_local(
            tid,
            10,
            vec![(
                tbl,
                0,
                vec![PercolatorMutation {
                    logical_key: lk.clone(),
                    kind: MutationKind::Put(big1),
                }],
            )],
        )
        .await
        .unwrap();
    let cts2 = perc
        .commit_local(
            tid,
            cts1 + 10,
            vec![(
                tbl,
                0,
                vec![PercolatorMutation {
                    logical_key: lk.clone(),
                    kind: MutationKind::Put(big2.clone()),
                }],
            )],
        )
        .await
        .unwrap();
    st.flush_memtable().await.unwrap();
    st.set_global_gc_safepoint(cts2 + 10);
    st.compact_now(cts2 + 20).await.unwrap();

    let pfx = encode_mvcc_data_table_prefix(tid, tbl);
    let end = prefix_end(&pfx).unwrap();
    let data_keys = st.scan_raw(&pfx, &end, st.visible_lsn()).await.unwrap();
    assert_eq!(
        data_keys.len(),
        1,
        "expected exactly 1 live MVCC_DATA entry after compaction GC, got {}",
        data_keys.len()
    );
    assert_eq!(
        perc.mvcc_get(tid, tbl, &lk, cts2 + 30).await.unwrap(),
        Some(big2)
    );
}

// R2-A4 [P1]: TxnManager default-tenant quota strictly caps active txns (no ~2x shard fast-path bypass)
#[tokio::test]
async fn test_r2_a4_txn_manager_default_tenant_quota_strict_cap() {
    let dir = tempfile::tempdir().unwrap();
    let st = PrimaryStorage::open(open_cfg(&dir)).await.unwrap();
    let mgr = TxnManager::new("c1", TxnConfig::default(), st);
    let mut ten = TenantContext::default_tenant();
    ten.quota = TenantQuota {
        max_active_txns: 128,
        ..TenantQuota::default()
    };

    let mut handles = Vec::new();
    for _ in 0..8 {
        let m = mgr.clone();
        let t = ten.clone();
        handles.push(std::thread::spawn(move || {
            let mut toks = Vec::new();
            for _ in 0..64 {
                if let Ok((tok, _)) = m.begin(&t, IsolationLevel::RepeatableRead, false) {
                    toks.push(tok);
                }
            }
            toks
        }));
    }
    let mut all = Vec::new();
    for h in handles {
        all.extend(h.join().unwrap());
    }
    assert!(
        all.len() <= 128,
        "DEFAULT_TENANT_ID exceeded max_active_txns=128: admitted {}",
        all.len()
    );
    assert_eq!(all.len(), 128, "expected full quota utilization of 128");
    for tok in all {
        mgr.rollback(ten.tenant_id, tok.tx_id).await.unwrap();
    }
}

// R2-A6 [P1]: Cascaded zero-copy split preserves unclipped sibling SST rows & transfers pre-cutover locks
#[tokio::test]
async fn test_r2_a6_cascaded_zero_copy_split_and_pre_cutover_locks() {
    let dir0 = tempfile::tempdir().unwrap();
    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let (tid, tbl): (TenantId, TableId) = (1, 702);

    let pk = |n: i64| encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(n)]));
    let wkey = |n: i64| encode_mvcc_write_key_prefix(tid, tbl, &pk(n));

    // Step 1: Cell 0 writes pk=150 (in [100,200)), exports clipped [100,200) SST S1 to Cell 1
    let c0 = PrimaryStorage::open(open_cfg(&dir0)).await.unwrap();
    let p0 = PercolatorStorage::new(c0.clone());
    p0.commit_local(
        tid,
        10,
        vec![(
            tbl,
            0,
            vec![
                PercolatorMutation {
                    logical_key: pk(10),
                    kind: MutationKind::Put(Bytes::from_static(b"outside")),
                },
                PercolatorMutation {
                    logical_key: pk(150),
                    kind: MutationKind::Put(Bytes::from_static(b"from_s1")),
                },
            ],
        )],
    )
    .await
    .unwrap();
    c0.flush_memtable().await.unwrap();
    let d1 = c0
        .export_zero_copy_split_snapshot(
            "sp1".into(),
            "c0".into(),
            tid,
            tbl,
            Some(wkey(100)),
            Some(wkey(200)),
        )
        .await
        .unwrap();

    // Step 2: Cell 1 installs S1 ([100,200)), writes & flushes unclipped S2 with pk=60, plus a live lock on pk=160!
    let c1 = PrimaryStorage::open(open_cfg(&dir1)).await.unwrap();
    c1.install_zero_copy_split_ssts(&d1).await.unwrap();
    let p1 = PercolatorStorage::new(c1.clone());
    p1.commit_local(
        tid,
        40,
        vec![(
            tbl,
            0,
            vec![PercolatorMutation {
                logical_key: pk(60),
                kind: MutationKind::Put(Bytes::from_static(b"from_s2")),
            }],
        )],
    )
    .await
    .unwrap();
    c1.flush_memtable().await.unwrap();
    p1.prewrite(PrewriteRequest {
        tenant_id: tid,
        table_id: tbl,
        start_ts: 80,
        primary_key: pk(160),
        primary_partition: 0,
        ttl_ms: 60_000,
        use_async_commit: false,
        secondaries: Vec::new(),
        min_commit_ts: 81,
        mutations: vec![PercolatorMutation {
            logical_key: pk(160),
            kind: MutationKind::Put(Bytes::from_static(b"locked_val")),
        }],
    })
    .await
    .unwrap();

    // Step 3: Cascaded split [50,200) from Cell 1 -> Cell 2 (with cutover delta at up_to_lsn == cutover_lsn)
    let d2 = c1
        .export_zero_copy_split_snapshot(
            "sp2".into(),
            "c1".into(),
            tid,
            tbl,
            Some(wkey(50)),
            Some(wkey(200)),
        )
        .await
        .unwrap();
    let (w50, w200) = (wkey(50), wkey(200));
    let delta = c1
        .export_split_delta(
            "sp2".into(),
            tid,
            tbl,
            d2.cutover_lsn,
            Some(w50.as_ref()),
            Some(w200.as_ref()),
        )
        .await
        .unwrap();

    let c2 = PrimaryStorage::open(open_cfg(&dir2)).await.unwrap();
    c2.install_zero_copy_split_ssts(&d2).await.unwrap();
    c2.apply_split_delta(delta).await.unwrap();
    let p2 = PercolatorStorage::new(c2.clone());

    assert_eq!(
        p2.mvcc_get(tid, tbl, &pk(60), 200).await.unwrap(),
        Some(Bytes::from_static(b"from_s2")),
        "cascaded split lost unclipped SST row pk=60!"
    );
    assert_eq!(
        p2.mvcc_get(tid, tbl, &pk(150), 200).await.unwrap(),
        Some(Bytes::from_static(b"from_s1"))
    );
    assert_eq!(p2.mvcc_get(tid, tbl, &pk(10), 200).await.unwrap(), None);
    let transferred_lock =
        c2.lock_table()
            .unwrap()
            .get_lock(&encode_mvcc_lock_key(tid, tbl, &pk(160)));
    assert!(
        transferred_lock.is_some_and(|l| l.start_ts == 80),
        "pre-cutover Percolator lock on pk=160 was dropped by export_split_delta!"
    );
}

// R2-B1..B6 & R2-C2..C8: Comprehensive distributed SQL, 2PC, GIDX, Collated RANGE & Replica Fallback Matrix
#[tokio::test]
async fn test_r2_distributed_sql_2pc_gidx_range_and_replica_matrix() {
    let c = AuditCluster::start().await;
    let raw_post = |path: &str, hdrs: &[(&str, &str)], body: Value| {
        let cli = c.client.clone();
        let url = format!("{}{path}", c.router.url());
        let hs: Vec<(String, String)> = hdrs
            .iter()
            .map(|(k, v)| ((*k).into(), (*v).into()))
            .collect();
        async move {
            let mut req = cli.post(&url).json(&body);
            for (k, v) in hs {
                req = req.header(k, v);
            }
            let r = req.send().await.unwrap();
            let st = r.status().as_u16();
            let txt = r.text().await.unwrap();
            (
                st,
                serde_json::from_str::<Value>(&txt).unwrap_or_else(|_| json!({"raw": txt})),
            )
        }
    };

    // --- B1: HAVING / FETCH / WITH CTE guards on partitioned SELECT ---
    c.query(
        "CREATE TABLE b1_t (id BIGINT PRIMARY KEY, bal BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
        json!([]),
    )
    .await;
    c.query("INSERT INTO b1_t VALUES (1, 50), (2, 100)", json!([]))
        .await;
    let (st_hav, v_hav) = raw_post(
        "/v1/query",
        &[],
        json!({"sql": "SELECT id, bal FROM b1_t WHERE id = 1 HAVING bal > 1000"}),
    )
    .await;
    assert!(
        st_hav == 400 || v_hav["rows"] == json!([]),
        "HAVING bal > 1000 silently returned wrong row: st={st_hav}, body={v_hav}"
    );
    let (st_hav_c, v_hav_c) = raw_post(
        "/v1/query",
        &[],
        json!({"sql": "SELECT 1 FROM b1_t HAVING COUNT(*) > 1000"}),
    )
    .await;
    assert!(
        st_hav_c == 400 || v_hav_c["rows"] == json!([]),
        "SELECT 1 ... HAVING COUNT(*) > 1000 returned wrong rows: st={st_hav_c}, body={v_hav_c}"
    );
    let r_hav_agg = c
        .query(
            "SELECT COUNT(*) FROM b1_t HAVING COUNT(*) > 1000",
            json!([]),
        )
        .await;
    assert_eq!(r_hav_agg["rows"], json!([]));
    let (st_fetch, _) = raw_post(
        "/v1/query",
        &[],
        json!({"sql": "SELECT id FROM b1_t FETCH FIRST 1 ROW ONLY"}),
    )
    .await;
    assert_eq!(st_fetch, 400, "FETCH clause must not be silently ignored");
    let (st_cte, v_cte) = raw_post(
        "/v1/query",
        &[],
        json!({"sql": "WITH b1_t AS (SELECT 999 AS id) SELECT id FROM b1_t WHERE id = ?", "params": [1]}),
    )
    .await;
    assert!(
        st_cte == 400 || v_cte["rows"] == json!([]),
        "parameterized WITH CTE bypassed CTE and returned real table row: st={st_cte}, body={v_cte}"
    );

    // --- B2: Collated RANGE bounds validated AFTER normalization ---
    let (st_bad_rng, _) = raw_post(
        "/v1/query",
        &[],
        json!({
            "sql": "CREATE TABLE bad_rng (k VARCHAR(32) COLLATE utf8mb4_general_ci PRIMARY KEY, v INT) PARTITION BY RANGE (k) (PARTITION p0 VALUES LESS THAN ('M'), PARTITION p1 VALUES LESS THAN ('b'), PARTITION p2 VALUES LESS THAN (MAXVALUE))"
        }),
    )
    .await;
    assert_eq!(
        st_bad_rng, 400,
        "unsorted post-collation RANGE bounds ('M','b') must be rejected!"
    );
    c.query(
        "CREATE TABLE good_rng (k VARCHAR(32) COLLATE utf8mb4_general_ci PRIMARY KEY, v INT) PARTITION BY RANGE (k) (PARTITION p0 VALUES LESS THAN ('b'), PARTITION p1 VALUES LESS THAN ('M'), PARTITION p2 VALUES LESS THAN (MAXVALUE))",
        json!([]),
    )
    .await;
    c.query(
        "INSERT INTO good_rng VALUES ('a', 1), ('c', 2), ('z', 3)",
        json!([]),
    )
    .await;
    assert_eq!(
        c.query("SELECT k, v FROM good_rng WHERE k = 'C'", json!([]))
            .await["rows"],
        json!([["c", 2]])
    );

    // --- B3 & B5: Aliased UPDATE/DELETE & TwoStageAgg qualified HAVING + ORDER BY COUNT(*)/2 ---
    c.query(
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, region VARCHAR(32), amt BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
        json!([]),
    )
    .await;
    c.query(
        "INSERT INTO orders VALUES (1, 'US', 100), (2, 'US', 200), (3, 'EU', 50)",
        json!([]),
    )
    .await;
    c.query(
        "UPDATE orders AS o SET o.amt = o.amt + 10 WHERE o.id = 1",
        json!([]),
    )
    .await;
    c.query("DELETE FROM orders AS o WHERE o.id = 3", json!([]))
        .await;
    assert_eq!(
        c.query("SELECT id, amt FROM orders ORDER BY id", json!([]))
            .await["rows"],
        json!([[1, 110], [2, 200]])
    );
    c.query("INSERT INTO orders VALUES (3, 'EU', 50), (4, 'APAC', 300), (5, 'APAC', 400), (6, 'APAC', 500)", json!([]))
        .await;
    assert_eq!(
        c.query(
            "SELECT orders.region, COUNT(*) FROM orders GROUP BY orders.region HAVING orders.region = 'US'",
            json!([])
        )
        .await["rows"],
        json!([["US", 2]])
    );
    assert_eq!(
        c.query(
            "SELECT region, COUNT(*) AS cnt FROM orders GROUP BY region ORDER BY COUNT(*) DESC",
            json!([])
        )
        .await["rows"],
        json!([["APAC", 3], ["US", 2], ["EU", 1]])
    );
    assert_eq!(
        c.query(
            "SELECT region, COUNT(*) AS cnt FROM orders GROUP BY region ORDER BY 2 DESC",
            json!([])
        )
        .await["rows"],
        json!([["APAC", 3], ["US", 2], ["EU", 1]])
    );

    // --- B4: Multi-row UPDATE shifting local UNIQUE key on partitioned table ---
    c.query(
        "CREATE TABLE items (tid INT, id INT, seq INT, PRIMARY KEY (tid, id), UNIQUE KEY uk_seq (tid, seq)) PARTITION BY HASH(tid) PARTITIONS 3",
        json!([]),
    )
    .await;
    c.query("INSERT INTO items VALUES (1, 1, 10), (1, 2, 11)", json!([]))
        .await;
    c.query("UPDATE items SET seq = seq + 1 WHERE tid = 1", json!([]))
        .await;
    assert_eq!(
        c.query(
            "SELECT id, seq FROM items WHERE tid = 1 ORDER BY id",
            json!([])
        )
        .await["rows"],
        json!([[1, 11], [2, 12]])
    );

    // --- B6: Distributed JOIN with unpartitioned right table preserves collation ---
    c.query(
        "CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR(32))",
        json!([]),
    )
    .await;
    c.query(
        "INSERT INTO customers VALUES (1, 'Alice'), (2, 'bob')",
        json!([]),
    )
    .await;
    c.query(
        "CREATE TABLE j_ord (id BIGINT PRIMARY KEY, cid BIGINT, region VARCHAR(32)) PARTITION BY HASH(id) PARTITIONS 3",
        json!([]),
    )
    .await;
    c.query(
        "INSERT INTO j_ord VALUES (1, 1, 'Zebra'), (2, 2, 'apple')",
        json!([]),
    )
    .await;
    assert_eq!(
        c.query(
            "SELECT o.id, c.name FROM j_ord o JOIN customers c ON o.cid = c.id WHERE c.name = 'alice'",
            json!([])
        )
        .await["rows"],
        json!([[1, "Alice"]])
    );
    assert_eq!(
        c.query(
            "SELECT * FROM j_ord o JOIN customers c ON o.cid = c.id ORDER BY o.region",
            json!([])
        )
        .await["rows"][0][2],
        json!("apple")
    );

    // --- C2: READ COMMITTED interactive tx detects write-write conflict across earlier staged stmt ---
    let (_, beg) = raw_post("/v1/tx/begin", &[], json!({"isolation": "read_committed"})).await;
    let tx1 = beg["tx_id"].as_str().unwrap().to_string();
    assert_eq!(
        raw_post(
            "/v1/query",
            &[("x-tx-id", &tx1)],
            json!({"sql": "UPDATE b1_t SET bal = bal - 10 WHERE id = 1"}),
        )
        .await
        .0,
        200
    );
    // Concurrent Tx2 modifies id=1 and commits
    c.query("UPDATE b1_t SET bal = bal + 200 WHERE id = 1", json!([]))
        .await;
    // Tx1 executes a second write on id=2 (must NOT erase conflict check for id=1!)
    assert_eq!(
        raw_post(
            "/v1/query",
            &[("x-tx-id", &tx1)],
            json!({"sql": "UPDATE b1_t SET bal = bal + 10 WHERE id = 2"}),
        )
        .await
        .0,
        200
    );
    let (st_cmt, _) = raw_post("/v1/tx/commit", &[("x-tx-id", &tx1)], json!({})).await;
    assert_ne!(
        st_cmt, 200,
        "READ COMMITTED tx committed despite concurrent update to id=1 (lost update)!"
    );
    assert_eq!(
        c.query("SELECT bal FROM b1_t WHERE id = 1", json!([]))
            .await["rows"],
        json!([[250]])
    );

    // --- C3: Non-unique GLOBAL INDEX allows NULL values on INSERT, UPDATE, and CREATE GLOBAL INDEX ---
    c.query(
        "CREATE TABLE users_null (id BIGINT PRIMARY KEY, email VARCHAR(64)) PARTITION BY HASH(id) PARTITIONS 3",
        json!([]),
    )
    .await;
    c.query(
        "INSERT INTO users_null VALUES (1, NULL), (2, 'a@b.com')",
        json!([]),
    )
    .await;
    c.query(
        "CREATE GLOBAL INDEX idx_u_email ON users_null (email)",
        json!([]),
    )
    .await;
    c.query("INSERT INTO users_null VALUES (3, NULL)", json!([]))
        .await;
    c.query("UPDATE users_null SET email = NULL WHERE id = 2", json!([]))
        .await;
    assert_eq!(
        c.query(
            "SELECT COUNT(*) FROM users_null WHERE email IS NULL",
            json!([])
        )
        .await["rows"],
        json!([[3]])
    );

    // --- C4: Local unpartitioned table as_of_lsn read works even when global GC floor is far ahead ---
    c.query(
        "CREATE TABLE local_hist (id INT PRIMARY KEY, v INT)",
        json!([]),
    )
    .await;
    let ins_local = c
        .query("INSERT INTO local_hist VALUES (1, 42)", json!([]))
        .await;
    let local_lsn = ins_local["lsn"].as_u64().unwrap();
    c.query("UPDATE local_hist SET v = 99 WHERE id = 1", json!([]))
        .await;
    let (st_asof, v_asof) = raw_post(
        "/v1/query",
        &[],
        json!({"sql": "SELECT v FROM local_hist WHERE id = 1", "as_of_lsn": local_lsn}),
    )
    .await;
    assert_eq!(
        st_asof, 200,
        "local as_of_lsn failed in distributed mode: {v_asof}"
    );
    assert_eq!(v_asof["rows"], json!([[42]]));

    // --- C8: Strict ReadPreference::Replica rejects when no replica exists (never silently hits primary) ---
    let (st_rep, _) = raw_post(
        "/v1/query",
        &[("x-db-read-preference", "replica")],
        json!({"sql": "SELECT id FROM b1_t WHERE id = 1"}),
    )
    .await;
    assert_eq!(
        st_rep, 503,
        "strict ReadPreference::Replica silently fell back to primary!"
    );

    c.shutdown().await;
}

// R2-C8b [P1]: Distributed read under default ReplicaPrefer seamlessly falls back to Primary when Replica dies
#[tokio::test]
async fn test_r2_c8_distributed_replica_crash_falls_back_to_primary() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = open_cfg(&dir);
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "cell-1",
        cfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let replica = start_replica_node(
        "127.0.0.1:0".parse().unwrap(),
        "cell-1",
        cfg,
        TxnConfig::default(),
        AuthConfig::default(),
        Some(primary.url()),
    )
    .await
    .unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![replica.url()],
        RouterOptions {
            default_cell_id: Some("cell-1".into()),
            distributed: Some(DistributedConfig {
                enabled: true,
                tso_mode: TsoMode::Embedded,
                async_commit: true,
                ..DistributedConfig::default()
            }),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();
    let cli = Client::builder().no_gzip().no_zstd().build().unwrap();
    let url = format!("{}/v1/query", router.url());
    cli.post(&url)
        .json(&json!({"sql": "CREATE TABLE rep_fb (id BIGINT PRIMARY KEY, v INT) PARTITION BY HASH(id) PARTITIONS 2"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    cli.post(&url)
        .json(&json!({"sql": "INSERT INTO rep_fb VALUES (1, 10), (2, 20)"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Shut down replica immediately (while router still thinks it's healthy!)
    replica.shutdown().await;

    // Default ReplicaPrefer MUST transparently fall back to primary instead of returning 503!
    let r = cli
        .post(&url)
        .json(&json!({"sql": "SELECT v FROM rep_fb ORDER BY id"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        200,
        "distributed read failed on dead replica instead of falling back to primary"
    );
    let body: Value = r.json().await.unwrap();
    assert_eq!(body["rows"], json!([[10], [20]]));

    router.shutdown().await;
    primary.shutdown().await;
}

// ===========================================================================
// ROUND-3 STABILITY & CHAOS REGRESSION TESTS (S2, S3, S5, S7, S8, Q1, Q2, Q4, R7, V11)
// ===========================================================================

// S2 + S8 [P0/P1]: Corrupt unframed manifest & extreme decimal exponent / i64::MIN never OOM or panic
#[test]
fn test_stab_s2_s8_corrupt_manifest_and_decimal_oom_overflow_guards() {
    // S2: crafted unframed manifest with huge bincode length prefix must fail with Corruption, not OOM
    let mut bomb = vec![0u8; 64];
    bomb[0..8].copy_from_slice(&0xFFFF_FFFF_FFFF_FFFFu64.to_le_bytes());
    bomb[8..16].copy_from_slice(&0x0000_0000_FFFF_FFFFu64.to_le_bytes());
    assert!(
        matches!(Manifest::decode(&bomb), Err(DbError::Corruption(_))),
        "corrupt manifest did not return Corruption cleanly"
    );

    // S8a: crafted MC_DECIMAL (tag 0x07) with huge exponent (10^9) must fail with Corruption
    let mut dec_bomb = vec![0x07u8, 0x02u8]; // MC_DECIMAL + positive sign
    let big_exp = (1_000_000_000i64 as u64) ^ (1u64 << 63);
    dec_bomb.extend_from_slice(&big_exp.to_be_bytes());
    dec_bomb.extend_from_slice(&[b'1', 0x00]);
    assert!(
        decode_datum_memcomparable(&dec_bomb).is_err(),
        "extreme decimal exponent decoded without bounds check!"
    );

    // S8b: wire WideDecimal with i64::MIN exponent must NOT panic on .abs() overflow!
    // Tag for Datum::WideDecimal in bincode enum or serde: verify via serde_json / bincode roundtrip helper
    let raw_i64_min_json = "\"1e-9223372036854775808\"";
    let _ = serde_json::from_str::<Datum>(raw_i64_min_json); // must never panic!
}

// S3 + S7 [P0/P1]: mvcc_visit_puts paginates large PutDataRef rows for LIMIT 1 & u64::MAX never overflows
#[tokio::test]
async fn test_stab_s3_s7_percolator_chunked_large_scan_and_u64_max_guard() {
    let dir = tempfile::tempdir().unwrap();
    let st = PrimaryStorage::open(open_cfg(&dir)).await.unwrap();
    let perc = PercolatorStorage::new(st.clone());
    let (tid, tbl): (TenantId, TableId) = (1, 750);
    let big = Bytes::from(vec![b'Z'; 6 * 1024]); // > 4 KiB -> PutDataRef

    for i in 0..160i64 {
        let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(i)]));
        perc.commit_local(
            tid,
            (i as u64) * 10 + 10,
            vec![(
                tbl,
                0,
                vec![PercolatorMutation {
                    logical_key: lk,
                    kind: MutationKind::Put(big.clone()),
                }],
            )],
        )
        .await
        .unwrap();
    }

    let pfx = encode_mvcc_write_table_prefix(tid, tbl);
    let end = prefix_end(&pfx).unwrap();
    // 1. Callback stops after row #1 -> must deliver exactly 1 row (no full-table buffering)
    let mut seen = 0usize;
    perc.mvcc_visit_puts(tid, tbl, &pfx, &end, 10_000, |_lk, v| {
        assert_eq!(v.len(), big.len());
        seen += 1;
        Ok(false)
    })
    .await
    .unwrap();
    assert_eq!(seen, 1);

    // 2. Full scan across multiple 64-row chunks must deliver ALL 160 rows with zero skips or duplicates
    let mut all = 0usize;
    perc.mvcc_visit_puts(tid, tbl, &pfx, &end, 10_000, |_lk, v| {
        assert_eq!(v.len(), big.len());
        all += 1;
        Ok(true)
    })
    .await
    .unwrap();
    assert_eq!(all, 160);

    // 3. S7: read at ts = u64::MAX must NOT poison max_read_ts or overflow subsequent commits!
    let lk0 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(0)]));
    assert!(
        perc.mvcc_get(tid, tbl, &lk0, u64::MAX)
            .await
            .unwrap()
            .is_some()
    );
    let err = perc
        .commit_local(
            tid,
            u64::MAX,
            vec![(
                tbl,
                0,
                vec![PercolatorMutation {
                    logical_key: lk0.clone(),
                    kind: MutationKind::Put(Bytes::from_static(b"bad")),
                }],
            )],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, DbError::SemanticError(_)),
        "expected SemanticError on start_ts=u64::MAX, got {err:?}"
    );
    // Normal commit after u64::MAX read still works cleanly with zero overflow!
    let lk_ok = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(999)]));
    assert!(
        perc.commit_local(
            tid,
            20_000,
            vec![(
                tbl,
                0,
                vec![PercolatorMutation {
                    logical_key: lk_ok,
                    kind: MutationKind::Put(Bytes::from_static(b"ok")),
                }],
            )],
        )
        .await
        .is_ok()
    );
}

// S5 [P1]: commit_batch_elr invokes ELR release callback even when primary is fenced before enqueue
#[tokio::test]
async fn test_stab_s5_elr_guard_invoked_on_fenced_commit_error() {
    let dir = tempfile::tempdir().unwrap();
    let st = PrimaryStorage::open(open_cfg(&dir)).await.unwrap();
    st.mark_fenced();
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let f2 = fired.clone();
    let res = st
        .commit_batch_elr(
            1,
            vec![WriteOp::Put {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
            }],
            Durability::Sync,
            Some(Box::new(move || {
                f2.store(true, std::sync::atomic::Ordering::Release);
            })),
        )
        .await;
    assert!(res.is_err());
    assert!(
        fired.load(std::sync::atomic::Ordering::Acquire),
        "ELR release callback was leaked on pre-enqueue error!"
    );
}

// Q1 + Q4 [P0]: Deep cross-view subquery nesting hits MAX_QUERY_DEPTH (no stack overflow) & JSON_ARRAYAGG/window respect QoS
#[tokio::test]
async fn test_stab_q1_q4_nested_views_and_json_arrayagg_window_qos() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "stab-cell",
        open_cfg(&dir),
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: true,
            admin_token: Some("adm-stab".into()),
            ..AuthConfig::default()
        },
    )
    .await
    .unwrap();
    let cli = Client::builder().no_gzip().no_zstd().build().unwrap();
    let base = node.url();

    let qt: Value = cli
        .post(format!("{base}/v1/admin/tenants"))
        .bearer_auth("adm-stab")
        .json(&json!({
            "slug": "stab_t",
            "quota": TenantQuota {
                max_query_memory_bytes: 512 * 1024,
                max_tenant_memory_bytes: 2 * 1024 * 1024,
                ..TenantQuota::default()
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let key = qt["initial_api_key"].as_str().unwrap().to_string();
    let run_q = |sql: String| {
        let cli = cli.clone();
        let url = format!("{base}/v1/query");
        let key = key.clone();
        async move {
            let r = cli
                .post(&url)
                .bearer_auth(&key)
                .header("x-db-tenant", "stab_t")
                .json(&json!({"sql": sql}))
                .send()
                .await
                .unwrap();
            (r.status().as_u16(), r.text().await.unwrap())
        }
    };

    // Q1: 8 views each wrapping 10 nested derived tables => depth 80 > MAX_QUERY_DEPTH (64), cleanly rejected!
    let wrap = |inner: &str, depth: usize| -> String {
        let mut s = inner.to_string();
        for i in 0..depth {
            s = format!("SELECT * FROM ({s}) AS d{i}");
        }
        s
    };
    let (st0, t0) = run_q(format!("CREATE VIEW v0 AS {}", wrap("SELECT 1 AS x", 10))).await;
    assert_eq!(st0, 200, "v0 failed: {t0}");
    for k in 1..=7 {
        let (st, txt) = run_q(format!(
            "CREATE VIEW v{k} AS {}",
            wrap(&format!("SELECT * FROM v{}", k - 1), 10)
        ))
        .await;
        assert_eq!(st, 200, "v{k} failed: {txt}");
    }
    let (st_deep, txt_deep) = run_q("SELECT * FROM v7".into()).await;
    assert_eq!(
        st_deep, 408,
        "expected 408 QueryLimitExceeded on 80-deep nested views, got {st_deep}: {txt_deep}"
    );

    // Q4: JSON_ARRAYAGG & FIRST_VALUE window on wide strings must trip 512 KiB query memory quota!
    assert_eq!(
        run_q("CREATE TABLE big_q (id INT PRIMARY KEY, pad TEXT)".into())
            .await
            .0,
        200
    );
    let pad = "B".repeat(12_000);
    for i in 0..30 {
        assert_eq!(
            run_q(format!("INSERT INTO big_q VALUES ({i}, '{pad}')"))
                .await
                .0,
            200
        );
    }
    let (st_ja, txt_ja) = run_q("SELECT JSON_ARRAYAGG(CONCAT(pad, pad)) FROM big_q".into()).await;
    assert_eq!(
        st_ja, 408,
        "JSON_ARRAYAGG bypassed 512 KiB memory quota! got {st_ja}: {txt_ja}"
    );
    let (st_win, txt_win) =
        run_q("SELECT FIRST_VALUE(CONCAT(pad, pad)) OVER () FROM big_q".into()).await;
    assert_eq!(
        st_win, 408,
        "window FIRST_VALUE bypassed 512 KiB memory quota! got {st_win}: {txt_win}"
    );

    node.shutdown().await;
}

// Q2 + R7 + V11 [P0/P1]: Incremental PartialAgg DISTINCT, RouterDirectory Weak-ref Drop, QuotaEnforcer pruning
#[tokio::test]
async fn test_stab_q2_r7_v11_dist_distinct_dir_drop_and_quota_prune() {
    // R7: Dropping RouterDirectory::new must break Arc cycle cleanly (Weak::upgrade -> None)
    let weak_dir = {
        let dir = RouterDirectory::new(CellPool::new("c1", "http://127.0.0.1:1".into(), vec![]));
        Arc::downgrade(&dir)
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        weak_dir.upgrade().is_none(),
        "RouterDirectory leaked via Arc reference cycle!"
    );

    // V11: QuotaEnforcer::prune_tenants removes deleted tenants while preserving active ones
    let qe = QuotaEnforcer::new();
    let mut t1 = TenantContext::default_tenant();
    t1.tenant_id = 42;
    let mut t2 = TenantContext::default_tenant();
    t2.tenant_id = 99;
    {
        let _g1 = qe.acquire(&t1, false).unwrap();
        let _g2 = qe.acquire(&t2, false).unwrap();
    }
    let live = std::collections::HashSet::from([42u64]);
    qe.prune_tenants(&live);
    // Re-admitting t1 and t2 after prune still works cleanly
    assert!(qe.acquire(&t1, false).is_ok());

    // Q2: Distributed COUNT(DISTINCT ...) incremental dedup gives exact result across partitions
    let c = AuditCluster::start().await;
    c.query(
        "CREATE TABLE d_dist (id BIGINT PRIMARY KEY, grp INT) PARTITION BY HASH(id) PARTITIONS 3",
        json!([]),
    )
    .await;
    let vals: Vec<String> = (1..=300).map(|i| format!("({i}, {})", i % 7)).collect();
    c.query(
        &format!("INSERT INTO d_dist VALUES {}", vals.join(",")),
        json!([]),
    )
    .await;
    let res = c
        .query("SELECT COUNT(DISTINCT grp) FROM d_dist", json!([]))
        .await;
    assert_eq!(res["rows"], json!([[7]]));
    c.shutdown().await;
}
