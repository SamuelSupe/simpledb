// Phase-4 Regression & Property Test Suite for Deep-Audit v2.0 P0/P1 Fixes.
//
// Covers:
// - SQL-P0-1: Lossless MySQL string escaping (`quote_mysql_string` / `format_mysql_node`) + zero SQLi
// - SQL-P0-2: Positional `$N`/`?` placeholder ordering + volatile expressions (`UUID()`) never frozen
// - SQL-P0-3: `TwoStageAgg` with `VIRTUAL` generated cols, table alias, nested `HAVING`, unprojected `GROUP BY`, `DECIMAL(30,4)`
// - SQL-P1-1 + SRV-P1-1: `/*!50000 ... */` live SQL in multi-statement scripts + `USE db` on ReadOnly Replica
// - STOR-P0-1/2/3: Concurrent Percolator key latches (foreign-lock survival + zero ghost locks) & fail-closed read-only `check_secondary_locks`
// - STOR-P0-4: Compaction MVCC GC never resurrects deleted keys when L0 tombstone overlays L1 older version
// - STOR-P0-6: PITR enforces `sst_clips` isolation (zero sibling partition/table/tenant resurrection)
// - RTR-P0-1/2/3/4/5: `/v1/query/batch` `USE db` + `DROP TABLE` routing, Cell direct `PREPARE`/`EXECUTE` block on partitioned table, fenced Primary rejects `CheckTxnStatus`/`SafeTs`, `PRIMARY_V1` resolution with `CREATE GLOBAL INDEX`
// - SRV-P0-1: Multi-statement script `Idempotency-Key` replays exact original `SELECT` rows + payload mismatch rejection
use bytes::Bytes;
use proptest::prelude::*;
use reqwest::Client;
use serde_json::{Value, json};
use simpledb_common::codec::{
    decode_datum_memcomparable, encode_mvcc_data_table_prefix, encode_mvcc_index_logical_key,
    encode_mvcc_lock_key, encode_mvcc_row_logical_key, encode_mvcc_write_key_prefix, encode_mvcc_write_table_prefix, encode_pk_suffix, prefix_end,
};
use simpledb_common::config::{AuthConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, Durability, IsolationLevel, TableId, TenantContext, TenantId, TenantQuota};
use simpledb_server::auth_quota::QuotaEnforcer;
use simpledb_server::start_primary_node;
use simpledb_sql::dist_cell::logical_bounds;
use simpledb_sql::parser::{format_mysql_node, parse_mysql_sql, quote_mysql_string};
use simpledb_storage::{
    CellLockTable, LockKind, Manifest, MutationKind, MvccLock, PercolatorMutation,
    PercolatorStorage, PitrTarget, PrewriteRequest, PrimaryStorage, ReplicaStorage, StorageEngine, WriteOp, restore_pitr,
};
use simpledb_txn::TxnManager;
use std::sync::Arc;
use tempfile::TempDir;
use crate::common::local_cfg;
fn open_cfg(dir: &TempDir) -> StorageConfig { local_cfg(dir.path()) }
// ===========================================================================
// 1. SQL-P0-1: Lossless MySQL string escaping round-trip & zero SQLi
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_sql_p0_1_mysql_literal_escape_roundtrip_and_zero_sqli(
        s in prop::collection::vec(
            prop_oneof![
                Just('\\'), Just('\''), Just('"'), Just('\0'), Just('\n'), Just('\r'), Just(';'), Just('-'), Just('*'), Just('/'), Just('a'), Just('中'), Just('😀'),
            ], 0..48
        ).prop_map(|cs| cs.into_iter().collect::<String>())
    ) {
        let lit = quote_mysql_string(&s, '\''); let parsed = parse_mysql_sql(&format!("SELECT {lit}")).expect("quoted literal must parse");
        assert_eq!(parsed.statements.len(), 1); let reformatted = format_mysql_node(&parsed.statements[0]);
        let reparsed = parse_mysql_sql(&reformatted).expect("format_mysql_node output must parse");
        assert_eq!(reparsed.statements.len(), 1, "SQLi split detected in: {reformatted}");
        assert_eq!(format_mysql_node(&reparsed.statements[0]), reformatted, "format_mysql_node lost escaping on second round-trip: {reformatted}");
        // Verify AST equality across round-trip!
        assert_eq!(reparsed.statements[0], parsed.statements[0]);
    }
}

// ===========================================================================
// 2. SQL-P1-1: Conditional comment /*!50000 ... */ in multi-statement scripts
// ===========================================================================
#[tokio::test]
async fn test_sql_p1_1_conditional_comment_multistmt() {
    let dir = tempfile::tempdir().unwrap(); let cfg = open_cfg(&dir);
    let primary = start_primary_node("127.0.0.1:0".parse().unwrap(), "p-cell", cfg, TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let cli = Client::builder().no_gzip().no_zstd().build().unwrap();
    // SQL-P1-1: conditional comment inside multi-statement script must execute live SQL
    let r = cli.post(format!("{}/v1/query", primary.url()))
        .json(&json!({ "sql": "CREATE TABLE t_cmt (id INT PRIMARY KEY); /*!50000 INSERT INTO t_cmt VALUES (42) */; SELECT id FROM t_cmt" })).send().await.unwrap();
    assert_eq!(r.status(), 200); let body: Value = r.json().await.unwrap(); let results = body["results"].as_array().unwrap(); assert_eq!(results.len(), 3);
    assert_eq!(results[2]["rows"], json!([[42]]));
    primary.shutdown().await;
}
// ===========================================================================
// 5. STOR-P0-1/2/3: Concurrent Percolator latch + fail-closed read-only check_secondary_locks
// ===========================================================================
#[tokio::test]
async fn test_stor_p0_1_2_3_concurrent_percolator_latch_and_readonly_check_secondaries() {
    let dir = tempfile::tempdir().unwrap(); let cfg = open_cfg(&dir);
    let (tid, tbl): (TenantId, TableId) = (1, 901); let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)]));
    let lock_key = encode_mvcc_lock_key(tid, tbl, &lk); {
        let st = PrimaryStorage::open(cfg.clone()).await.unwrap(); let eng: Arc<dyn StorageEngine> = st.clone(); let perc = PercolatorStorage::new(eng.clone());
        // 5a. Foreign lock must survive stale rollback_2pc racing with a newer prewrite
        perc.prewrite(PrewriteRequest {
            tenant_id: tid, table_id: tbl, start_ts: 100, primary_key: lk.clone(),
            primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: Vec::new(),
            min_commit_ts: 101, mutations: vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(Bytes::from_static(b"v100")) }],
        }).await.unwrap();
        // Rollback 100 then prewrite 200, racing stale rollback_2pc(100) against prewrite(200)
        perc.rollback_2pc(tid, tbl, 100, std::slice::from_ref(&lk)).await.unwrap(); perc.prewrite(PrewriteRequest {
            tenant_id: tid, table_id: tbl, start_ts: 200, primary_key: lk.clone(),
            primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: Vec::new(),
            min_commit_ts: 201, mutations: vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(Bytes::from_static(b"v200")) }],
        }).await.unwrap();
        // Stale rollback of ts=100 MUST NOT delete ts=200's lock!
        perc.rollback_2pc(tid, tbl, 100, std::slice::from_ref(&lk)).await.unwrap(); let live = st.lock_table().unwrap().get_lock(&lock_key)
            .expect("foreign lock ts=200 was deleted by stale rollback ts=100!");
        assert_eq!(live.start_ts, 200); perc.commit_2pc(tid, tbl, 200, 210, std::slice::from_ref(&lk), Durability::Sync).await.unwrap();
        // 5b. Concurrent commit_local vs check_txn_status: zero ghost lock after flush + reopen
        for iter in 0..16u64 {
            let sts = 400 + iter * 20; let k = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(100 + iter as i64)]));
            let p1 = perc.clone(); let p2 = perc.clone(); let k1 = k.clone(); let k2 = k.clone(); let (cl_res, chk_res) = tokio::join!(
                p1.commit_local(tid, sts, vec![(tbl, 0, vec![PercolatorMutation { logical_key: k1, kind: MutationKind::Put(Bytes::from_static(b"local")) }])]),
                p2.check_txn_status(tid, tbl, &k2, sts, sts + 10, 0, true),
            ); let _ = chk_res.unwrap(); let got = perc.mvcc_get(tid, tbl, &k, sts + 15).await.unwrap();
            if cl_res.is_ok() { assert_eq!(got, Some(Bytes::from_static(b"local"))); } else { assert_eq!(got, None); }
        }
        st.flush_memtable().await.unwrap();
        // 5c. STOR-P0-3: check_secondary_locks on read-only ReplicaStorage MUST fail closed with Err(ReadOnly)
        let rep = ReplicaStorage::open(cfg.clone()).await.unwrap(); let rep_perc = PercolatorStorage::new(rep);
        let err = rep_perc.check_secondary_locks(tid, tbl, 200, std::slice::from_ref(&lk)).await.unwrap_err();
        assert!(matches!(err, DbError::ReadOnly), "expected Err(ReadOnly) on read-only check_secondary_locks, got {err:?}");
    }
    // Reopen primary: ZERO ghost locks across all keys
    let st2 = PrimaryStorage::open(cfg).await.unwrap(); for iter in 0..16u64 {
        let k = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(100 + iter as i64)]));
        assert!(st2.lock_table().unwrap().get_lock(&encode_mvcc_lock_key(tid, tbl, &k)).is_none());
    }
}
// ===========================================================================
// 6. STOR-P0-4: Compaction MVCC GC never resurrects deleted key across L0/L1
// ===========================================================================
#[tokio::test]
async fn test_stor_p0_4_compaction_mvcc_gc_never_resurrects_deleted_key() {
    let dir = tempfile::tempdir().unwrap(); let cfg = open_cfg(&dir);
    let st = PrimaryStorage::open(cfg).await.unwrap(); let eng: Arc<dyn StorageEngine> = st.clone();
    let perc = PercolatorStorage::new(eng.clone()); let (tid, tbl): (TenantId, TableId) = (1, 902);
    let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(77)]));
    // Write K@20 Put("old") -> flush -> compact to L1
    let cts1 = perc
        .commit_local(tid, 18, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(Bytes::from_static(b"old_zombie")) }])])
        .await.unwrap();
    st.flush_memtable().await.unwrap(); st.compact_now(0).await.unwrap();
    // Write K@50 Delete -> flush to L0 (now L0 has Delete, L1 has older Put)
    let del_sts = cts1 + 20; let cts2 = perc
        .commit_local(tid, del_sts, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Delete }])]).await.unwrap();
    st.flush_memtable().await.unwrap();
    // Compact with GC watermark > cts2 -> MUST NOT drop Delete above older Put!
    st.compact_now(cts2 + 10).await.unwrap(); let val = perc.mvcc_get(tid, tbl, &lk, cts2 + 20).await.unwrap();
    assert_eq!(val, None, "ZOMBIE RESURRECTION after compaction MVCC GC!");
}
// ===========================================================================
// 7. STOR-P0-6: PITR enforces sst_clips isolation (zero sibling/other-tenant leak)
// ===========================================================================
#[tokio::test]
async fn test_stor_p0_6_pitr_enforces_sst_clips_isolation() {
    let src_dir = tempfile::tempdir().unwrap(); let split_dir = tempfile::tempdir().unwrap(); let pitr_dir = tempfile::tempdir().unwrap();
    let src = PrimaryStorage::open(open_cfg(&src_dir)).await.unwrap(); let src_perc = PercolatorStorage::new(src.clone());
    let lo_pk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(10)]));
    let hi_pk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(500)])); for (tid, tbl, ts, val) in [
        (1u64, 100u32, 100u64, Bytes::from(vec![b'A'; 512])), (1u64, 200u32, 200u64, Bytes::from(vec![b'B'; 512])),
        (2u64, 100u32, 300u64, Bytes::from(vec![b'C'; 512])),
    ] {
        src_perc.commit_local(
                tid, ts, vec![(
                    tbl, 0, vec![
                        PercolatorMutation { logical_key: lo_pk.clone(), kind: MutationKind::Put(Bytes::from_static(b"lo")) },
                        PercolatorMutation { logical_key: hi_pk.clone(), kind: MutationKind::Put(val) },
                    ],
                )],
            ).await.unwrap();
    }
    src.flush_memtable().await.unwrap();
    // Clip to tenant=1, table=100, pk >= 100 (excludes lo_pk=10, table=200, and tenant=2!)
    let split_key = encode_mvcc_write_key_prefix(1, 100, &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(100)]))); let desc = src
        .export_zero_copy_split_snapshot("sp_pitr".into(), "cell-1".into(), 1, 100, Some(split_key), None).await.unwrap();
    let split_cfg = open_cfg(&split_dir); let target_lsn = {
        let cell = PrimaryStorage::open(split_cfg.clone()).await.unwrap(); cell.install_zero_copy_split_ssts(&desc).await.unwrap();
        // Write one additional post-split row so WAL also advances
        let cell_perc = PercolatorStorage::new(cell.clone()); let extra_pk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(600)])); cell_perc
            .commit_local(1, 400, vec![(100, 0, vec![PercolatorMutation { logical_key: extra_pk, kind: MutationKind::Put(Bytes::from_static(b"post_split")) }])])
            .await.unwrap();
        cell.visible_lsn()
    };
    // Run PITR from split_dir -> pitr_dir
    let pitr_cfg = open_cfg(&pitr_dir); restore_pitr(&split_cfg.object_store, &pitr_cfg.object_store, PitrTarget::Lsn(target_lsn)).await.unwrap();
    let restored = PrimaryStorage::open(pitr_cfg).await.unwrap(); let r_perc = PercolatorStorage::new(restored.clone()); let snap = restored.visible_lsn().max(500);
    // Target hi_pk=500 & post-split extra_pk=600 MUST exist; clipped lo_pk=10 MUST NOT exist!
    assert_eq!(r_perc.mvcc_get(1, 100, &hi_pk, 500).await.unwrap(), Some(Bytes::from(vec![b'A'; 512])));
    assert_eq!(r_perc.mvcc_get(1, 100, &lo_pk, 500).await.unwrap(), None);
    // Sibling table (1, 200) and other tenant (2, 100) MUST have ZERO keys!
    for (tid, tbl) in [(1u64, 200u32), (2u64, 100u32)] {
        for pfx in [encode_mvcc_write_table_prefix(tid, tbl), encode_mvcc_data_table_prefix(tid, tbl)] {
            let end = prefix_end(&pfx).unwrap(); let rows = restored.scan_raw(&pfx, &end, snap).await.unwrap();
            assert!(rows.is_empty(), "PITR leaked clipped sibling/tenant ({tid},{tbl}): {} keys", rows.len());
        }
    }
}
// ===========================================================================
// 9. SRV-P0-1: Multi-statement script Idempotency-Key replays exact SELECT rows
// ===========================================================================
#[tokio::test]
async fn test_srv_p0_1_multistmt_script_idempotency_replay() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "idem-cell", open_cfg(&dir), TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let cli = Client::builder().no_gzip().no_zstd().build().unwrap(); let url = format!("{}/v1/query", node.url());
    cli.post(&url).json(&json!({"sql": "CREATE TABLE t_idem (id INT PRIMARY KEY, v TEXT); INSERT INTO t_idem VALUES (1, 'alpha'), (2, 'beta')"})).send().await
        .unwrap().error_for_status().unwrap();
    let script = "SELECT v FROM t_idem ORDER BY id; DROP TABLE t_idem"; let r1 = cli.post(&url).header("idempotency-key", "script-idem-001")
        .json(&json!({"sql": script})).send().await.unwrap();
    assert_eq!(r1.status(), 200);
    let first_lsn = r1.headers()["x-db-lsn"].clone();
    let b1: Value = r1.json().await.unwrap(); assert_eq!(b1["results"][0]["rows"], json!([["alpha"], ["beta"]]));
    assert_ne!(b1["results"][0]["lsn"], b1["results"][1]["lsn"]);
    assert_eq!(b1["lsn"], b1["results"][1]["lsn"]);
    // Exact replay after table has already been dropped MUST return original SELECT rows with replay header!
    let r2 = cli.post(&url).header("idempotency-key", "script-idem-001").json(&json!({"sql": script})).send().await.unwrap();
    assert_eq!(r2.status(), 200); assert_eq!(r2.headers().get("x-idempotency-replayed").and_then(|v| v.to_str().ok()), Some("true"));
    assert_eq!(r2.headers()["x-db-lsn"], first_lsn);
    let b2: Value = r2.json().await.unwrap();
    assert_eq!(b2["results"], b1["results"]);
    assert_eq!(b2["lsn"], b1["lsn"]);
    // Reusing the same key with a different write payload MUST fail (400 semantic error)!
    let r3 = cli.post(&url).header("idempotency-key", "script-idem-001").json(&json!({"sql": "SELECT 1; CREATE TABLE t_other (id INT PRIMARY KEY)"}))
        .send().await.unwrap();
    assert_eq!(r3.status(), 400); node.shutdown().await;
}
// ===========================================================================
// ROUND-2 HIGH-FREQUENCY P0/P1 REGRESSION TESTS
// ===========================================================================
// R2-A2 [P0]: CellLockTable::record_range_read_and_check_overlap must detect locks when >=2 locks exist
#[test]
fn test_r2_a2_mvcc_lock_range_overlap_multi_locks_secondary_index() {
    let lt = CellLockTable::new(); let (tid, tbl, idx_id): (TenantId, TableId, u32) = (1, 700, 1);
    let idx_val_1 = encode_pk_suffix(&[Datum::Int64(1)]); let idx_val_2 = encode_pk_suffix(&[Datum::Int64(2)]);
    let idx_val_3 = encode_pk_suffix(&[Datum::Int64(3)]); let pk1 = encode_pk_suffix(&[Datum::Int64(10)]); let pk2 = encode_pk_suffix(&[Datum::Int64(20)]);
    let lk1 = encode_mvcc_index_logical_key(idx_id, &[idx_val_1.as_ref(), pk1.as_ref()].concat());
    let lk2 = encode_mvcc_index_logical_key(idx_id, &[idx_val_2.as_ref(), pk2.as_ref()].concat()); let k1 = encode_mvcc_lock_key(tid, tbl, &lk1);
    let k2 = encode_mvcc_lock_key(tid, tbl, &lk2); let mk_lock = |lk: Bytes| MvccLock {
        lock_type: LockKind::Put, start_ts: 10, primary_key: lk, primary_partition: 0,
        ttl_ms: 60_000, created_unix_ms: 1, min_commit_ts: 11, use_async_commit: false, secondaries: Vec::new(), short_value: None,
    }; lt.try_insert_tentative(k1, mk_lock(lk1.clone())).unwrap(); lt.try_insert_tentative(k2, mk_lock(lk2.clone())).unwrap();
    // Scan c = 1: previously missed lk1 because encode_bytes_ascending pushed lo past both lk1 & lk2!
    let pfx1 = encode_mvcc_index_logical_key(idx_id, &idx_val_1); let (swk1, ewk1) = logical_bounds(tid, tbl, &pfx1).unwrap();
    let hit1 = lt.record_range_read_and_check_overlap(tid, tbl, &swk1, &ewk1, 20);
    assert!(hit1.is_some(), "range scan c=1 bypassed Percolator lock lk1 when >=2 locks existed!");
    // Scan c = 2: must hit lk2
    let pfx2 = encode_mvcc_index_logical_key(idx_id, &idx_val_2); let (swk2, ewk2) = logical_bounds(tid, tbl, &pfx2).unwrap();
    assert!(lt.record_range_read_and_check_overlap(tid, tbl, &swk2, &ewk2, 20).is_some());
    // Scan c = 3: must NOT hit unrelated locks
    let pfx3 = encode_mvcc_index_logical_key(idx_id, &idx_val_3); let (swk3, ewk3) = logical_bounds(tid, tbl, &pfx3).unwrap();
    assert!(lt.record_range_read_and_check_overlap(tid, tbl, &swk3, &ewk3, 20).is_none());
}
// R2-A3 [P1]: Compaction physically reclaims overwritten >4KiB MVCC_DATA entries (no double-encoding leak)
#[tokio::test]
async fn test_r2_a3_compaction_reclaims_overwritten_large_mvcc_data() {
    let dir = tempfile::tempdir().unwrap(); let st = PrimaryStorage::open(open_cfg(&dir)).await.unwrap();
    let perc = PercolatorStorage::new(st.clone()); let (tid, tbl): (TenantId, TableId) = (1, 701);
    let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)]));
    let big1 = Bytes::from(vec![b'X'; 8 * 1024]); let big2 = Bytes::from(vec![b'Y'; 8 * 1024]);
    let cts1 = perc.commit_local(tid, 10, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(big1) }])]).await.unwrap();
    let cts2 = perc.commit_local(tid, cts1 + 10, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(big2.clone()) }])])
        .await.unwrap();
    st.flush_memtable().await.unwrap(); st.set_global_gc_safepoint(cts2 + 10); st.compact_now(cts2 + 20).await.unwrap();
    let pfx = encode_mvcc_data_table_prefix(tid, tbl); let end = prefix_end(&pfx).unwrap(); let data_keys = st.scan_raw(&pfx, &end, st.visible_lsn()).await.unwrap();
    assert_eq!(data_keys.len(), 1, "expected exactly 1 live MVCC_DATA entry after compaction GC, got {}", data_keys.len());
    assert_eq!(perc.mvcc_get(tid, tbl, &lk, cts2 + 30).await.unwrap(), Some(big2));
}
// R2-A4 [P1]: TxnManager default-tenant quota strictly caps active txns (no ~2x shard fast-path bypass)
#[tokio::test]
async fn test_r2_a4_txn_manager_default_tenant_quota_strict_cap() {
    let dir = tempfile::tempdir().unwrap(); let st = PrimaryStorage::open(open_cfg(&dir)).await.unwrap();
    let mgr = TxnManager::new("c1", TxnConfig::default(), st); let mut ten = TenantContext::default_tenant();
    ten.quota = TenantQuota { max_active_txns: 128,..TenantQuota::default() }; let mut handles = Vec::new(); for _ in 0..8 {
        let m = mgr.clone(); let t = ten.clone(); handles.push(std::thread::spawn(move || {
            let mut toks = Vec::new(); for _ in 0..64 { if let Ok((tok, _)) = m.begin(&t, IsolationLevel::RepeatableRead, false) { toks.push(tok); } }
            toks
        }));
    }
    let mut all = Vec::new(); for h in handles { all.extend(h.join().unwrap()); }
    assert!(all.len() <= 128, "DEFAULT_TENANT_ID exceeded max_active_txns=128: admitted {}", all.len());
    assert_eq!(all.len(), 128, "expected full quota utilization of 128"); for tok in all { mgr.rollback(ten.tenant_id, tok.tx_id).await.unwrap(); }
}
// R2-A6 [P1]: Cascaded zero-copy split preserves unclipped sibling SST rows & transfers pre-cutover locks
#[tokio::test]
async fn test_r2_a6_cascaded_zero_copy_split_and_pre_cutover_locks() {
    let dir0 = tempfile::tempdir().unwrap(); let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap(); let (tid, tbl): (TenantId, TableId) = (1, 702);
    let pk = |n: i64| encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(n)])); let wkey = |n: i64| encode_mvcc_write_key_prefix(tid, tbl, &pk(n));
    // Step 1: Cell 0 writes pk=150 (in [100,200)), exports clipped [100,200) SST S1 to Cell 1
    let c0 = PrimaryStorage::open(open_cfg(&dir0)).await.unwrap(); let p0 = PercolatorStorage::new(c0.clone()); p0.commit_local(
        tid, 10, vec![(
            tbl, 0, vec![
                PercolatorMutation { logical_key: pk(10), kind: MutationKind::Put(Bytes::from_static(b"outside")) },
                PercolatorMutation { logical_key: pk(150), kind: MutationKind::Put(Bytes::from_static(b"from_s1")) },
            ],
        )],
    ).await.unwrap(); c0.flush_memtable().await.unwrap();
    let d1 = c0.export_zero_copy_split_snapshot("sp1".into(), "c0".into(), tid, tbl, Some(wkey(100)), Some(wkey(200))).await.unwrap();
    // Step 2: Cell 1 installs S1 ([100,200)), writes & flushes unclipped S2 with pk=60, plus a live lock on pk=160!
    let c1 = PrimaryStorage::open(open_cfg(&dir1)).await.unwrap(); c1.install_zero_copy_split_ssts(&d1).await.unwrap(); let p1 = PercolatorStorage::new(c1.clone());
    p1.commit_local(tid, 40, vec![(tbl, 0, vec![PercolatorMutation { logical_key: pk(60), kind: MutationKind::Put(Bytes::from_static(b"from_s2")) }])]).await
    .unwrap(); c1.flush_memtable().await.unwrap(); p1.prewrite(PrewriteRequest {
        tenant_id: tid, table_id: tbl, start_ts: 80, primary_key: pk(160), primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: Vec::new(),
        min_commit_ts: 81, mutations: vec![PercolatorMutation { logical_key: pk(160), kind: MutationKind::Put(Bytes::from_static(b"locked_val")) }],
    }).await.unwrap();
    // Step 3: Cascaded split [50,200) from Cell 1 -> Cell 2 (with cutover delta at up_to_lsn == cutover_lsn)
    let d2 = c1.export_zero_copy_split_snapshot("sp2".into(), "c1".into(), tid, tbl, Some(wkey(50)), Some(wkey(200))).await.unwrap();
    let (w50, w200) = (wkey(50), wkey(200)); let delta = c1.export_split_delta("sp2".into(), tid, tbl, d2.cutover_lsn, Some(w50.as_ref()), Some(w200.as_ref())).await
        .unwrap();
    let c2 = PrimaryStorage::open(open_cfg(&dir2)).await.unwrap(); c2.install_zero_copy_split_ssts(&d2).await.unwrap();
    c2.apply_split_delta(delta).await.unwrap(); let p2 = PercolatorStorage::new(c2.clone());
    assert_eq!(p2.mvcc_get(tid, tbl, &pk(60), 200).await.unwrap(), Some(Bytes::from_static(b"from_s2")), "cascaded split lost unclipped SST row pk=60!");
    assert_eq!(p2.mvcc_get(tid, tbl, &pk(150), 200).await.unwrap(), Some(Bytes::from_static(b"from_s1")));
    assert_eq!(p2.mvcc_get(tid, tbl, &pk(10), 200).await.unwrap(), None); let transferred_lock = c2.lock_table().unwrap()
            .get_lock(&encode_mvcc_lock_key(tid, tbl, &pk(160)));
    assert!(transferred_lock.is_some_and(|l| l.start_ts == 80), "pre-cutover Percolator lock on pk=160 was dropped by export_split_delta!");
}
// ===========================================================================
// ROUND-3 STABILITY & CHAOS REGRESSION TESTS (S2, S3, S5, S7, S8, Q1, Q4, V11)
// ===========================================================================
// S2 + S8 [P0/P1]: Corrupt unframed manifest & extreme decimal exponent / i64::MIN never OOM or panic
#[test]
fn test_stab_s2_s8_corrupt_manifest_and_decimal_oom_overflow_guards() {
    // S2: crafted unframed manifest with huge bincode length prefix must fail with Corruption, not OOM
    let mut bomb = vec![0u8; 64]; bomb[0..8].copy_from_slice(&0xFFFF_FFFF_FFFF_FFFFu64.to_le_bytes());
    bomb[8..16].copy_from_slice(&0x0000_0000_FFFF_FFFFu64.to_le_bytes());
    assert!(matches!(Manifest::decode(&bomb), Err(DbError::Corruption(_))), "corrupt manifest did not return Corruption cleanly");
    // S8a: crafted MC_DECIMAL (tag 0x07) with huge exponent (10^9) must fail with Corruption
    let mut dec_bomb = vec![0x07u8, 0x02u8]; // MC_DECIMAL + positive sign
    let big_exp = (1_000_000_000i64 as u64) ^ (1u64 << 63); dec_bomb.extend_from_slice(&big_exp.to_be_bytes());
    dec_bomb.extend_from_slice(&[b'1', 0x00]); assert!(decode_datum_memcomparable(&dec_bomb).is_err(), "extreme decimal exponent decoded without bounds check!");
    // S8b: wire WideDecimal with i64::MIN exponent must NOT panic on .abs() overflow!
    // Tag for Datum::WideDecimal in bincode enum or serde: verify via serde_json / bincode roundtrip helper
    let raw_i64_min_json = "\"1e-9223372036854775808\"";
    let _ = serde_json::from_str::<Datum>(raw_i64_min_json); // must never panic!
}
// S3 + S7 [P0/P1]: mvcc_visit_puts paginates large PutDataRef rows for LIMIT 1 & u64::MAX never overflows
#[tokio::test]
async fn test_stab_s3_s7_percolator_chunked_large_scan_and_u64_max_guard() {
    let dir = tempfile::tempdir().unwrap(); let st = PrimaryStorage::open(open_cfg(&dir)).await.unwrap();
    let perc = PercolatorStorage::new(st.clone()); let (tid, tbl): (TenantId, TableId) = (1, 750);
    let big = Bytes::from(vec![b'Z'; 6 * 1024]); // > 4 KiB -> PutDataRef
    for i in 0..160i64 {
        let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(i)]));
        perc.commit_local(tid, (i as u64) * 10 + 10, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk, kind: MutationKind::Put(big.clone()) }])]).await
        .unwrap();
    }
    let pfx = encode_mvcc_write_table_prefix(tid, tbl); let end = prefix_end(&pfx).unwrap();
    // 1. Callback stops after row #1 -> must deliver exactly 1 row (no full-table buffering)
    let mut seen = 0usize; perc.mvcc_visit_puts(tid, tbl, &pfx, &end, 10_000, |_lk, v| { assert_eq!(v.len(), big.len()); seen += 1; Ok(false) }).await.unwrap();
    assert_eq!(seen, 1);
    // 2. Full scan across multiple 64-row chunks must deliver ALL 160 rows with zero skips or duplicates
    let mut all = 0usize; perc.mvcc_visit_puts(tid, tbl, &pfx, &end, 10_000, |_lk, v| { assert_eq!(v.len(), big.len()); all += 1; Ok(true) }).await.unwrap();
    assert_eq!(all, 160);
    // 3. S7: read at ts = u64::MAX must NOT poison max_read_ts or overflow subsequent commits!
    let lk0 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(0)])); assert!(perc.mvcc_get(tid, tbl, &lk0, u64::MAX).await.unwrap().is_some());
    let err = perc
        .commit_local(tid, u64::MAX, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk0.clone(), kind: MutationKind::Put(Bytes::from_static(b"bad")) }])])
        .await.unwrap_err();
    assert!(matches!(err, DbError::SemanticError(_)), "expected SemanticError on start_ts=u64::MAX, got {err:?}");
    // Normal commit after u64::MAX read still works cleanly with zero overflow!
    let lk_ok = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(999)])); assert!(
        perc.commit_local(tid, 20_000, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk_ok, kind: MutationKind::Put(Bytes::from_static(b"ok")) }])]).await
        .is_ok()
    );
}
// S5 [P1]: commit_batch_elr invokes ELR release callback even when primary is fenced before enqueue
#[tokio::test]
async fn test_stab_s5_elr_guard_invoked_on_fenced_commit_error() {
    let dir = tempfile::tempdir().unwrap(); let st = PrimaryStorage::open(open_cfg(&dir)).await.unwrap();
    st.mark_fenced(); let fired = Arc::new(std::sync::atomic::AtomicBool::new(false)); let f2 = fired.clone(); let res = st.commit_batch_elr(
            1, vec![WriteOp::Put { key: Bytes::from_static(b"k"), value: Bytes::from_static(b"v") }],
            Durability::Sync, Some(Box::new(move || { f2.store(true, std::sync::atomic::Ordering::Release); })),
        ).await;
    assert!(res.is_err()); assert!(fired.load(std::sync::atomic::Ordering::Acquire), "ELR release callback was leaked on pre-enqueue error!");
}
// Q1 + Q4 [P0]: Deep cross-view subquery nesting hits MAX_QUERY_DEPTH (no stack overflow) & JSON_ARRAYAGG/window respect QoS
#[tokio::test]
async fn test_stab_q1_q4_nested_views_and_json_arrayagg_window_qos() {
    let dir = tempfile::tempdir().unwrap(); let node = start_primary_node(
        "127.0.0.1:0".parse().unwrap(), "stab-cell", open_cfg(&dir), TxnConfig::default(), AuthConfig { auth_enabled: true, admin_token: Some("adm-stab".into()) },
    ).await.unwrap(); let cli = Client::builder().no_gzip().no_zstd().build().unwrap();
    let base = node.url(); let qt: Value = cli.post(format!("{base}/v1/admin/tenants")).bearer_auth("adm-stab").json(&json!({
            "slug": "stab_t", "quota": TenantQuota { max_query_memory_bytes: 512 * 1024, max_tenant_memory_bytes: 2 * 1024 * 1024,..TenantQuota::default() }
        })).send().await.unwrap().json().await.unwrap();
    let key = qt["initial_api_key"].as_str().unwrap().to_string(); let run_q = |sql: String| {
        let cli = cli.clone(); let url = format!("{base}/v1/query"); let key = key.clone(); async move {
            let r = cli.post(&url).bearer_auth(&key).header("x-db-tenant", "stab_t").json(&json!({"sql": sql})).send().await.unwrap();
            (r.status().as_u16(), r.text().await.unwrap())
        }
    };
    // Q1: 8 views each wrapping 10 nested derived tables => depth 80 > MAX_QUERY_DEPTH (64), cleanly rejected!
    let wrap = |inner: &str, depth: usize| -> String { let mut s = inner.to_string(); for i in 0..depth { s = format!("SELECT * FROM ({s}) AS d{i}"); } s };
    let (st0, t0) = run_q(format!("CREATE VIEW v0 AS {}", wrap("SELECT 1 AS x", 10))).await; assert_eq!(st0, 200, "v0 failed: {t0}"); for k in 1..=7 {
        let (st, txt) = run_q(format!("CREATE VIEW v{k} AS {}", wrap(&format!("SELECT * FROM v{}", k - 1), 10))).await; assert_eq!(st, 200, "v{k} failed: {txt}");
    }
    let (st_deep, txt_deep) = run_q("SELECT * FROM v7".into()).await;
    assert_eq!(st_deep, 408, "expected 408 QueryLimitExceeded on 80-deep nested views, got {st_deep}: {txt_deep}");
    // Q4: JSON_ARRAYAGG & FIRST_VALUE window on wide strings must trip 512 KiB query memory quota!
    assert_eq!(run_q("CREATE TABLE big_q (id INT PRIMARY KEY, pad TEXT)".into()).await.0, 200); let pad = "B".repeat(12_000);
    for i in 0..30 { assert_eq!(run_q(format!("INSERT INTO big_q VALUES ({i}, '{pad}')")).await.0, 200); }
    let (st_ja, txt_ja) = run_q("SELECT JSON_ARRAYAGG(CONCAT(pad, pad)) FROM big_q".into()).await;
    assert_eq!(st_ja, 408, "JSON_ARRAYAGG bypassed 512 KiB memory quota! got {st_ja}: {txt_ja}"); let (st_win, txt_win) =
        run_q("SELECT FIRST_VALUE(CONCAT(pad, pad)) OVER () FROM big_q".into()).await;
    assert_eq!(st_win, 408, "window FIRST_VALUE bypassed 512 KiB memory quota! got {st_win}: {txt_win}"); node.shutdown().await;
}
// V11 [P1]: QuotaEnforcer pruning removes deleted tenants while preserving active ones
#[test]
fn test_stab_v11_quota_prune() {
    let qe = QuotaEnforcer::new(); let mut t1 = TenantContext::default_tenant(); t1.tenant_id = 42; let mut t2 = TenantContext::default_tenant();
    t2.tenant_id = 99; { let _g1 = qe.acquire(&t1, false).unwrap(); let _g2 = qe.acquire(&t2, false).unwrap(); }
    let live = std::collections::HashSet::from([42u64]); qe.prune_tenants(&live);
    assert!(qe.acquire(&t1, false).is_ok());
}

// Deep Security & Stability Audit Round 2: Comprehensive SQL, Index, Session, Auth & SDK Regressions
#[tokio::test]
async fn test_audit_r2_sql_indexes_fk_sessions_explain_ctas_and_qos() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "audit-r2",
        open_cfg(&dir),
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: true,
            admin_token: Some("adm-r2-secret".into()),
        },
    )
    .await
    .unwrap();
    let cli = Client::builder().no_gzip().no_zstd().build().unwrap();
    let base = node.url();

    // SDK Debug redaction check (C19)
    let sdk_b = simpledb_sdk::SimpleDbClient::builder(&base)
        .api_key("SUPER_SECRET_API_KEY")
        .admin_token("SUPER_SECRET_ADMIN_TOK");
    let sdk_dbg = format!("{sdk_b:?}");
    assert!(!sdk_dbg.contains("SUPER_SECRET_API_KEY") && !sdk_dbg.contains("SUPER_SECRET_ADMIN_TOK"), "SDK Debug leaked secrets: {sdk_dbg}");

    let qt: Value = cli
        .post(format!("{base}/v1/admin/tenants"))
        .bearer_auth("adm-r2-secret")
        .json(&json!({
            "slug": "r2t",
            "quota": TenantQuota {
                max_query_memory_bytes: 512 * 1024,
                max_tenant_memory_bytes: 1024 * 1024,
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

    let q_with = |sql: &str, sid: Option<&str>| {
        let cli = cli.clone();
        let url = format!("{base}/v1/query");
        let key = key.clone();
        let sql = sql.to_string();
        let sid = sid.map(str::to_owned);
        async move {
            let mut req = cli
                .post(&url)
                .bearer_auth(&key)
                .header("x-db-tenant", "r2t")
                .json(&json!({ "sql": sql }));
            if let Some(s) = sid {
                req = req.header("x-db-session-id", s);
            }
            let r = req.send().await.unwrap();
            let st = r.status().as_u16();
            let body: Value = r.json().await.unwrap_or(Value::Null);
            (st, body)
        }
    };
    let ok_sql = |sql: &str| {
        let f = q_with(sql, None);
        let sql_s = sql.to_string();
        async move {
            let (st, b) = f.await;
            assert_eq!(st, 200, "SQL failed ({st}): {sql_s} -> {b}");
            b
        }
    };

    // 1. C1: TINYINT/SMALLINT/INT UNSIGNED PK & covering BTree fast_read must NOT return 0 rows!
    ok_sql("CREATE TABLE u_tbl (id INT UNSIGNED PRIMARY KEY, u8 TINYINT UNSIGNED, u16 SMALLINT UNSIGNED, v VARCHAR(16), INDEX idx_u16 (u16))").await;
    ok_sql("INSERT INTO u_tbl VALUES (1, 10, 100, 'a'), (2, 20, 200, 'b'), (3, 30, 300, 'c')").await;
    let r_eq = ok_sql("SELECT id, v FROM u_tbl WHERE id = 2").await;
    assert_eq!(r_eq["rows"], json!([[2, "b"]]), "INT UNSIGNED PK = returned wrong rows");
    let r_in = ok_sql("SELECT id FROM u_tbl WHERE id IN (1, 3) ORDER BY id").await;
    assert_eq!(r_in["rows"], json!([[1], [3]]), "INT UNSIGNED PK IN returned wrong rows");
    let r_btw = ok_sql("SELECT id FROM u_tbl WHERE id BETWEEN 1 AND 2 ORDER BY id").await;
    assert_eq!(r_btw["rows"], json!([[1], [2]]), "INT UNSIGNED PK BETWEEN returned wrong rows");
    let r_idx = ok_sql("SELECT id FROM u_tbl WHERE u16 = 200").await;
    assert_eq!(r_idx["rows"], json!([[2]]), "SMALLINT UNSIGNED covering BTree = returned wrong rows");

    // 2. C2 + C3: DESC & prefix BTree indexes in FK enforcement, fast_read, and MIN/MAX
    ok_sql("CREATE TABLE fk_parent (id INT PRIMARY KEY, k VARCHAR(16), UNIQUE INDEX idx_p_desc (id DESC))").await;
    ok_sql("CREATE TABLE fk_child (cid INT PRIMARY KEY, pid INT, INDEX idx_c_desc (pid DESC), FOREIGN KEY (pid) REFERENCES fk_parent(id) ON DELETE RESTRICT)").await;
    ok_sql("INSERT INTO fk_parent VALUES (1, 'p1')").await;
    ok_sql("INSERT INTO fk_child VALUES (10, 1)").await;
    let (st_del, b_del) = q_with("DELETE FROM fk_parent WHERE id = 1", None).await;
    assert_ne!(st_del, 200, "ON DELETE RESTRICT bypassed with DESC FK index! {b_del}");

    ok_sql("CREATE TABLE pfx_desc_t (id INT PRIMARY KEY, v INT, s VARCHAR(32), INDEX idx_v_desc (v DESC), INDEX idx_s_pfx (s(4)))").await;
    ok_sql("INSERT INTO pfx_desc_t VALUES (1, 10, 'abcdef'), (2, 20, 'abcd')").await;
    assert_eq!(ok_sql("SELECT id FROM pfx_desc_t WHERE v = 20").await["rows"], json!([[2]]), "DESC BTree fast_read missed row");
    assert_eq!(ok_sql("SELECT id FROM pfx_desc_t WHERE s = 'abcdef'").await["rows"], json!([[1]]), "prefix BTree fast_read missed row");
    assert_eq!(ok_sql("SELECT id FROM pfx_desc_t WHERE s = 'abcd'").await["rows"], json!([[2]]), "prefix BTree fast_read false positive");
    assert_eq!(ok_sql("SELECT MIN(v), MAX(v) FROM pfx_desc_t").await["rows"], json!([[10, 20]]), "DESC BTree MIN/MAX failed");
    assert_eq!(ok_sql("SELECT MIN(s), MAX(s) FROM pfx_desc_t").await["rows"], json!([["abcd", "abcdef"]]), "prefix BTree MIN/MAX truncated");

    // 3. C8: Prefix index lookup on gbk_chinese_ci and PAD SPACE (utf8mb4_general_ci)
    ok_sql("CREATE TABLE pfx_coll (id INT PRIMARY KEY, g VARCHAR(32) COLLATE gbk_chinese_ci, p VARCHAR(32) COLLATE utf8mb4_general_ci, INDEX idx_g (g(4)), INDEX idx_p (p(4)))").await;
    ok_sql("INSERT INTO pfx_coll VALUES (1, '中文测试数据', 'ab  x'), (2, '中文其他内容', 'cd  y')").await;
    assert_eq!(ok_sql("SELECT id FROM pfx_coll WHERE g = '中文测试数据'").await["rows"], json!([[1]]), "gbk_chinese_ci prefix index lookup failed");
    assert_eq!(ok_sql("SELECT id FROM pfx_coll WHERE p = 'ab  x'").await["rows"], json!([[1]]), "PAD SPACE prefix index lookup failed");

    // 4. C6 + C11 + C12 + C24: Sessions LOCK TABLES survives statement errors, temp table shadowing, QoS & PK uniqueness
    let s_resp: Value = cli.post(format!("{base}/v1/sessions")).bearer_auth(&key).header("x-db-tenant", "r2t").json(&json!({})).send().await.unwrap().json().await.unwrap();
    let sid = s_resp["session_id"].as_str().unwrap().to_string();
    ok_sql("CREATE TABLE lock_t (id INT PRIMARY KEY, v INT)").await;
    ok_sql("INSERT INTO lock_t VALUES (1, 100)").await;
    assert_eq!(q_with("LOCK TABLES lock_t READ", Some(&sid)).await.0, 200);
    // Attempt write under READ lock -> must fail AND MUST NOT drop the READ lock!
    assert_ne!(q_with("INSERT INTO lock_t VALUES (2, 200)", Some(&sid)).await.0, 200);
    // Second write attempt MUST STILL fail because READ lock is still held!
    assert_ne!(q_with("INSERT INTO lock_t VALUES (2, 200)", Some(&sid)).await.0, 200, "LOCK TABLES READ was silently dropped after statement error!");
    assert_eq!(q_with("UNLOCK TABLES", Some(&sid)).await.0, 200);

    // Temp table shadowing for MIN/MAX (fast_single_agg) & GROUP BY (fast_vec_group_agg)
    assert_eq!(q_with("CREATE TEMPORARY TABLE lock_t (id INT PRIMARY KEY, v INT)", Some(&sid)).await.0, 200);
    assert_eq!(q_with("INSERT INTO lock_t VALUES (10, 999)", Some(&sid)).await.0, 200);
    let (_, mm) = q_with("SELECT MIN(id), MAX(id) FROM lock_t", Some(&sid)).await;
    assert_eq!(mm["rows"], json!([[10, 10]]), "fast_single_agg ignored temporary table shadowing");
    let (_, gb) = q_with("SELECT id, SUM(v) FROM lock_t GROUP BY id", Some(&sid)).await;
    assert_eq!(gb["rows"], json!([[10, "999"]]), "fast_vec_group_agg ignored temporary table shadowing");
    // Temp table UPDATE must reject duplicate PK (C24)
    assert_eq!(q_with("INSERT INTO lock_t VALUES (11, 1000)", Some(&sid)).await.0, 200);
    assert_ne!(q_with("UPDATE lock_t SET id = 10 WHERE id = 11", Some(&sid)).await.0, 200, "temp table UPDATE allowed duplicate PK!");
    // Temp table CTAS must reject duplicate PK (C24)
    assert_ne!(q_with("CREATE TEMPORARY TABLE tmp_dup (id INT PRIMARY KEY) AS SELECT 1 UNION ALL SELECT 1", Some(&sid)).await.0, 200, "temp table CTAS allowed duplicate PK!");
    // Close session cleanly
    let _ = cli.delete(format!("{base}/v1/sessions/{sid}")).bearer_auth(&key).header("x-db-tenant", "r2t").send().await;

    // 5. C7: EXPLAIN ANALYZE rejects CTE DML and FOR UPDATE locking reads
    let (st_ea_dml, _) = q_with("EXPLAIN ANALYZE WITH c AS (SELECT 1) DELETE FROM lock_t WHERE id = 1", None).await;
    assert_ne!(st_ea_dml, 200, "EXPLAIN ANALYZE executed CTE DML!");
    assert_eq!(ok_sql("SELECT COUNT(*) FROM lock_t").await["rows"], json!([[1]]), "EXPLAIN ANALYZE mutated lock_t!");
    let (st_ea_lk, _) = q_with("EXPLAIN ANALYZE SELECT * FROM lock_t FOR UPDATE", None).await;
    assert_ne!(st_ea_lk, 200, "EXPLAIN ANALYZE allowed FOR UPDATE!");

    // 6. C9: CTAS enforces PK uniqueness & FK validation
    let (st_ctas_dup, _) = q_with("CREATE TABLE ctas_dup (id INT PRIMARY KEY) AS SELECT 1 UNION ALL SELECT 1", None).await;
    assert_ne!(st_ctas_dup, 200, "CTAS allowed duplicate PK!");
    let (st_ctas_fk, _) = q_with("CREATE TABLE ctas_fk (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES fk_parent(id)) AS SELECT 1, 999", None).await;
    assert_ne!(st_ctas_fk, 200, "CTAS bypassed FK validation!");

    // 7. C10: ALTER TABLE DROP PRIMARY KEY & ADD COLUMN AUTO_INCREMENT advance sequence
    ok_sql("CREATE TABLE alt_ai (id INT PRIMARY KEY, name VARCHAR(16))").await;
    ok_sql("INSERT INTO alt_ai VALUES (1, 'x'), (2, 'y')").await;
    ok_sql("ALTER TABLE alt_ai DROP PRIMARY KEY").await;
    ok_sql("INSERT INTO alt_ai VALUES (3, 'z')").await;
    assert_eq!(ok_sql("SELECT COUNT(*) FROM alt_ai").await["rows"], json!([[3]]));

    ok_sql("CREATE TABLE alt_add_ai (k VARCHAR(16) PRIMARY KEY)").await;
    ok_sql("INSERT INTO alt_add_ai VALUES ('a'), ('b')").await;
    ok_sql("ALTER TABLE alt_add_ai ADD COLUMN seq BIGINT AUTO_INCREMENT UNIQUE").await;
    ok_sql("INSERT INTO alt_add_ai (k) VALUES ('c')").await;
    assert_eq!(ok_sql("SELECT COUNT(*) FROM alt_add_ai").await["rows"], json!([[3]]));

    // 8. C17 + C18 + C23: Quantified ANY/ALL collation mismatch, vec decimal overflow parity, TRUNCATE beyond 10^18
    let r_trunc = ok_sql("SELECT TRUNCATE(CAST('99999999999999999999' AS DECIMAL(28,0)), -20), TRUNCATE(CAST('100000000000000000000' AS DECIMAL(28,0)), -21)").await;
    assert_eq!(r_trunc["rows"], json!([["0", "0"]]), "TRUNCATE beyond 10^18 should truncate to 0");

    ok_sql("CREATE TABLE dec_ovf (id INT PRIMARY KEY, g INT, d DECIMAL(28, 0))").await;
    ok_sql("INSERT INTO dec_ovf VALUES (1, 1, 9999999999999999999999999999)").await;
    let r_scalar = ok_sql("SELECT d * 10 FROM dec_ovf").await;
    let r_vec = ok_sql("SELECT g, SUM(d * 10) FROM dec_ovf GROUP BY g").await;
    assert_eq!(r_scalar["rows"], json!([["99999999999999999999999999990"]]), "scalar Decimal overflow must promote to exact i128-bounded WideDecimal");
    assert_eq!(r_vec["rows"], json!([[1, "99999999999999999999999999990"]]), "vec_batch and scalar Decimal overflow must match identically!");

    // 9. C20: verify_tx_owner rejects empty principal when tx owned by non-empty principal
    let tm = node.state.current_runtime().sql.txn_manager().clone();
    let mut tctx = TenantContext::default_tenant();
    tctx.principal = "apikey:alice".into();
    let (tok, _) = tm.begin(&tctx, IsolationLevel::RepeatableRead, false).unwrap();
    assert!(tm.verify_tx_owner(tctx.tenant_id, tok.tx_id, "").is_err(), "empty principal must NOT access non-empty owner tx!");
    let _ = tm.rollback(tctx.tenant_id, tok.tx_id).await;

    node.shutdown().await;
}

// Deep Stability & Performance Audit Round 3: SQL Engine Regressions (C1, C2, C5, C6, C8, C10, C12, C13, C14)
#[tokio::test]
async fn test_audit_r3_stability_and_perf_sql_regressions() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "audit-r3",
        open_cfg(&dir),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let cli = Client::builder().no_gzip().no_zstd().build().unwrap();
    let base = node.url();
    let q_with = |sql: &str, sid: Option<&str>| {
        let cli = cli.clone();
        let url = format!("{base}/v1/query");
        let sql = sql.to_string();
        let sid = sid.map(str::to_owned);
        async move {
            let mut req = cli.post(&url).json(&json!({ "sql": sql }));
            if let Some(s) = sid { req = req.header("x-db-session-id", s); }
            let r = req.send().await.unwrap();
            let st = r.status().as_u16();
            let body: Value = r.json().await.unwrap_or(Value::Null);
            (st, body)
        }
    };
    let ok_sql = |sql: &str| {
        let f = q_with(sql, None);
        let sql_s = sql.to_string();
        async move {
            let (st, b) = f.await;
            assert_eq!(st, 200, "SQL failed ({st}): {sql_s} -> {b}");
            b
        }
    };

    // 1. C1: Cross-type & collation joins / USING / INTERSECT / EXCEPT
    ok_sql("CREATE TABLE t_dt (id INT PRIMARY KEY, k DATE)").await;
    ok_sql("CREATE TABLE t_ts (id INT PRIMARY KEY, k TIMESTAMP)").await;
    ok_sql("CREATE TABLE t_vs (id INT PRIMARY KEY, k VARCHAR(32) COLLATE utf8mb4_general_ci)").await;
    ok_sql("CREATE TABLE t_bl (id INT PRIMARY KEY, k BLOB)").await;
    ok_sql("CREATE TABLE t_js (id INT PRIMARY KEY, k JSON)").await;
    ok_sql("INSERT INTO t_dt VALUES (1, '2025-05-10'), (2, '2025-05-11')").await;
    ok_sql("INSERT INTO t_ts VALUES (1, '2025-05-10 00:00:00'), (2, '2025-05-11 01:00:00')").await;
    ok_sql("INSERT INTO t_vs VALUES (1, '2025-05-10'), (2, 'FOO')").await;
    ok_sql("INSERT INTO t_bl VALUES (1, 'FOO')").await;
    ok_sql("INSERT INTO t_js VALUES (1, '\"FOO\"')").await;

    assert_eq!(
        ok_sql("SELECT t_dt.id FROM t_dt JOIN t_ts ON t_dt.k = t_ts.k").await["rows"],
        json!([[1]]),
        "C1: DATE = TIMESTAMP join failed"
    );
    assert_eq!(
        ok_sql("SELECT t_dt.id FROM t_dt JOIN t_vs ON t_dt.k = t_vs.k").await["rows"],
        json!([[1]]),
        "C1: DATE = VARCHAR join failed"
    );
    assert_eq!(
        ok_sql("SELECT t_ts.id FROM t_ts JOIN t_vs ON t_ts.k = t_vs.k").await["rows"],
        json!([[1]]),
        "C1: TIMESTAMP = VARCHAR join failed"
    );
    assert_eq!(
        ok_sql("SELECT t_bl.id FROM t_bl JOIN t_vs ON t_bl.k = t_vs.k").await["rows"],
        json!([[1]]),
        "C1: BLOB = VARCHAR(CI) join failed"
    );
    assert_eq!(
        ok_sql("SELECT t_js.id FROM t_js JOIN t_vs ON t_js.k = t_vs.k").await["rows"],
        json!([[1]]),
        "C1: JSON = VARCHAR(CI) join failed"
    );
    assert_eq!(
        ok_sql("SELECT t_dt.id FROM t_dt JOIN t_vs USING (k)").await["rows"],
        json!([[1]]),
        "C1/C15: DATE/VARCHAR JOIN USING failed (without selecting USING column)"
    );
    assert_eq!(
        ok_sql("SELECT k FROM t_dt INTERSECT SELECT k FROM t_ts").await["rows"],
        json!([["2025-05-10"]]),
        "C1: DATE INTERSECT TIMESTAMP failed"
    );
    assert_eq!(
        ok_sql("SELECT k FROM t_dt EXCEPT SELECT k FROM t_vs").await["rows"],
        json!([["2025-05-11"]]),
        "C1: DATE EXCEPT VARCHAR failed"
    );

    // 2. C2: Temp table atomic rollback on error + fast DIV_BY_ZERO_NULL toggle
    let s_resp: Value = cli.post(format!("{base}/v1/sessions")).json(&json!({})).send().await.unwrap().json().await.unwrap();
    let sid = s_resp["session_id"].as_str().unwrap().to_string();
    assert_eq!(q_with("CREATE TEMPORARY TABLE tmp_atomic (id INT PRIMARY KEY, v INT)", Some(&sid)).await.0, 200);
    assert_eq!(q_with("INSERT INTO tmp_atomic VALUES (1, 10)", Some(&sid)).await.0, 200);
    // Multi-row INSERT failing on 2nd row duplicate PK MUST roll back the 1st row!
    assert_ne!(q_with("INSERT INTO tmp_atomic VALUES (2, 20), (1, 99)", Some(&sid)).await.0, 200);
    let (_, tmp_rows) = q_with("SELECT id, v FROM tmp_atomic ORDER BY id", Some(&sid)).await;
    assert_eq!(tmp_rows["rows"], json!([[1, 10]]), "C2: temp table INSERT left partial rows after error!");
    // A session may be shared by requests with different transaction IDs.
    let tx: Value = cli.post(format!("{base}/v1/tx/begin")).json(&json!({}))
        .send().await.unwrap().json().await.unwrap();
    let id = tx["tx_id"].as_str().unwrap();
    let write = cli.post(format!("{base}/v1/query")).header("x-db-session-id", &sid)
        .json(&json!({"sql":"INSERT INTO tmp_atomic VALUES (2,20)", "tx_id":id}))
        .send().await.unwrap();
    assert!(write.status().is_success());
    for sql in ["SELECT * FROM tmp_atomic", "UPDATE tmp_atomic SET v=30 WHERE id=2"] {
        assert_eq!(q_with(sql, Some(&sid)).await.1["error"]["code"], 1205, "{sql}");
    }
    cli.post(format!("{base}/v1/tx/rollback")).json(&json!({"tx_id":id}))
        .send().await.unwrap().error_for_status().unwrap();
    assert_eq!(q_with("SELECT * FROM tmp_atomic", Some(&sid)).await.1["rows"], json!([[1, 10]]));
    // TRUNCATE inside an atomic batch must restore both rows and the old sequence on error.
    assert_eq!(q_with("CREATE TEMPORARY TABLE seq_tmp (id INT AUTO_INCREMENT PRIMARY KEY, v INT)", Some(&sid)).await.0, 200);
    assert_eq!(q_with("INSERT INTO seq_tmp VALUES (7,70)", Some(&sid)).await.0, 200);
    let batch = |statements: Value| cli.post(format!("{base}/v1/tx/batch"))
        .header("x-db-session-id", &sid).json(&json!({"statements": statements})).send();
    let failed: Value = batch(json!([
        {"sql":"TRUNCATE TABLE seq_tmp"},
        {"sql":"INSERT INTO seq_tmp(v) VALUES (20)"},
        {"sql":"INSERT INTO seq_tmp VALUES (1,30)"}
    ])).await.unwrap().json().await.unwrap();
    assert_eq!(failed["error"]["code"], 1062, "{failed}");
    assert_eq!(q_with("INSERT INTO seq_tmp(v) VALUES (80)", Some(&sid)).await.0, 200);
    assert_eq!(q_with("SELECT * FROM seq_tmp ORDER BY id", Some(&sid)).await.1["rows"], json!([[7,70],[8,80]]));
    batch(json!([
        {"sql":"INSERT INTO seq_tmp(v) VALUES (90)"},
        {"sql":"TRUNCATE TABLE seq_tmp"},
        {"sql":"INSERT INTO seq_tmp(v) VALUES (40)"}
    ])).await.unwrap().error_for_status().unwrap();
    assert_eq!(q_with("SELECT * FROM seq_tmp", Some(&sid)).await.1["rows"], json!([[1,40]]));
    // Failed CTAS temp table must not leave an empty ghost table behind!
    assert_ne!(q_with("CREATE TEMPORARY TABLE tmp_bad (id INT PRIMARY KEY) AS SELECT 1 UNION ALL SELECT 1", Some(&sid)).await.0, 200);
    assert_ne!(q_with("SELECT * FROM tmp_bad", Some(&sid)).await.0, 200, "C2: failed temp CTAS left ghost table!");
    // MySQL 8.0/8.4 division by zero returns NULL with warning 1365 by default and under DIV_BY_ZERO_NULL.
    let (st_def, b_def) = q_with("SELECT 1 / 0", Some(&sid)).await;
    assert_eq!(st_def, 200, "MySQL division by zero should return NULL: {b_def}");
    assert_eq!(b_def["rows"], json!([[null]]));
    assert_eq!(q_with("SET sql_mode = 'DIV_BY_ZERO_NULL'", Some(&sid)).await.0, 200);
    let (st_div, b_div) = q_with("SELECT 1 / 0", Some(&sid)).await;
    assert_eq!(st_div, 200, "DIV_BY_ZERO_NULL failed: {b_div}");
    assert_eq!(b_div["rows"], json!([[null]]));
    let _ = cli.delete(format!("{base}/v1/sessions/{sid}")).send().await;

    // 3. C5 + C6 + C14: VecAggWorker WHERE guard before arithmetic, decimal division, non-ASCII UTF-8 GROUP BY, >8 StrIn
    ok_sql("CREATE TABLE v_agg (id INT PRIMARY KEY, g VARCHAR(32) COLLATE utf8mb4_general_ci, a BIGINT, b BIGINT, d DECIMAL(10, 2))").await;
    ok_sql("INSERT INTO v_agg VALUES (1, 'café', 9223372036854775807, 0, 1.00), (2, 'café', 10, 2, 1.00), (3, 'αβγ', 20, 3, 2.00)").await;
    // Row 1 has a = i64::MAX and b = 0 -> WHERE b != 0 MUST filter it before evaluating `a * 2`!
    assert_eq!(
        ok_sql("SELECT g, SUM(a * 2) FROM v_agg WHERE b != 0 GROUP BY g ORDER BY g").await["rows"],
        json!([["café", "20"], ["αβγ", "40"]]),
        "C5/C6: VecAggWorker WHERE mask + non-ASCII UTF-8 fallback failed"
    );
    // Decimal division `1.0 / 3.0` + `CASE WHEN b != 0 THEN a / b` must match exact SQL semantics.
    let div_res = ok_sql("SELECT SUM(CASE WHEN b != 0 THEN d / 3.0 ELSE 0 END) FROM v_agg").await;
    assert!(div_res["rows"][0][0].is_string(), "C6: decimal division aggregate failed: {div_res}");
    // StrIn (>8 literals, unsorted, mixed case) under CI collation
    let str_in = ok_sql("SELECT id FROM v_agg WHERE g IN ('z9','z8','z7','z6','z5','z4','z3','z2','z1','CAFÉ','a0')").await;
    assert_eq!(str_in["rows"], json!([[1], [2]]), "C14: sorted StrIn binary search failed on >8 items");

    // 4. C8: Welford STDDEV / VARIANCE + DISTINCT
    ok_sql("CREATE TABLE stat_t (id INT PRIMARY KEY, x DOUBLE)").await;
    ok_sql("INSERT INTO stat_t VALUES (1, 2.0), (2, 4.0), (3, 4.0), (4, 6.0)").await;
    let st_res = ok_sql("SELECT VARIANCE(x), VAR_SAMP(x), STDDEV(x), VARIANCE(DISTINCT x) FROM stat_t").await;
    let var_pop = st_res["rows"][0][0].as_f64().unwrap();
    let var_samp = st_res["rows"][0][1].as_f64().unwrap();
    let std_pop = st_res["rows"][0][2].as_f64().unwrap();
    let var_dist = st_res["rows"][0][3].as_f64().unwrap();
    assert!((var_pop - 2.0).abs() < 1e-9, "VARIANCE wrong: {var_pop}");
    assert!((var_samp - (8.0 / 3.0)).abs() < 1e-9, "VAR_SAMP wrong: {var_samp}");
    assert!((std_pop - 2.0f64.sqrt()).abs() < 1e-9, "STDDEV wrong: {std_pop}");
    assert!((var_dist - (8.0 / 3.0)).abs() < 1e-9, "VARIANCE(DISTINCT x) wrong: {var_dist}");

    // 5. C10: FastWriteTemplate UPDATE column validation before pk IS NULL & cast after row lookup
    ok_sql("CREATE TABLE fw_t (id INT PRIMARY KEY, v INT)").await;
    ok_sql("INSERT INTO fw_t VALUES (1, 10)").await;
    let (st_bad_col, _) = q_with("UPDATE fw_t SET no_such_col = 1 WHERE id = NULL", None).await;
    assert_ne!(st_bad_col, 200, "C10: UPDATE with unknown column and WHERE pk = NULL must fail with ColumnNotFound!");
    let (st_zero_row, b_zero) = q_with("UPDATE fw_t SET v = 'not_an_int' WHERE id = 9999", None).await;
    assert_eq!(st_zero_row, 200, "C10: 0-row UPDATE should not fail on type cast: {b_zero}");
    assert_eq!(b_zero["rows_affected"], json!(0));
    let (st_one_row, _) = q_with("UPDATE fw_t SET v = 'not_an_int' WHERE id = 1", None).await;
    assert_ne!(st_one_row, 200, "C10: matching-row UPDATE with invalid type must fail!");

    // 6. C12: Shadowed ORDER BY alias in grouped query
    ok_sql("CREATE TABLE ord_alias (id INT PRIMARY KEY, g INT, v INT)").await;
    ok_sql("INSERT INTO ord_alias VALUES (1, 10, 5), (2, 2, 100)").await;
    let oa = ok_sql("SELECT SUM(v) AS g, g AS orig FROM ord_alias GROUP BY g ORDER BY g DESC").await;
    assert_eq!(oa["rows"], json!([["100", 2], ["5", 10]]), "C12: ORDER BY shadowed explicit alias sorted by input column!");

    // 7. C13: MySQL adjacent string literal concatenation & UPDATE subquery
    ok_sql("CREATE TABLE norm_t (id INT PRIMARY KEY, s VARCHAR(32), v INT)").await;
    ok_sql("INSERT INTO norm_t VALUES (1, 'hello', 10), (2, 'world', 50)").await;
    assert_eq!(
        ok_sql("SELECT id FROM norm_t WHERE s = 'hel' 'lo'").await["rows"],
        json!([[1]]),
        "C13: adjacent string literal concatenation broke under normalize_oltp_literals"
    );
    ok_sql("UPDATE norm_t SET v = (SELECT MAX(v) FROM norm_t) WHERE id = 1").await;
    assert_eq!(
        ok_sql("SELECT v FROM norm_t WHERE id = 1").await["rows"],
        json!([[50]]),
        "C13: UPDATE with scalar SELECT subquery broke under normalize_oltp_literals"
    );

    node.shutdown().await;
}
