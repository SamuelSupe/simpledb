//! Reproducing regression tests for SimpleDB v3.0 critical bug audit fixes.
use bytes::Bytes;
use serde_json::{Value, json};
use simpledb_catalog::{CatalogManager, ColumnDef, HashAlgo, PartitionSpec, TableSchema, TenantRegistry};
use simpledb_common::codec::{
    encode_mvcc_data_key, encode_mvcc_lock_key, encode_mvcc_row_logical_key, encode_mvcc_write_key, encode_mvcc_write_table_prefix, encode_pk_suffix, prefix_end,
};
use simpledb_common::config::{AuthConfig, DistributedConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{ApiKeyRole, Collation, DataType, Datum, DbError, Durability, Privilege, RbacGrant, RbacRole, TenantContext};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_server::start_primary_node;
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::manifest::{ColumnFamily, classify_cf};
use simpledb_storage::wal_voter::multi_ls::MultiLsLogService;
use simpledb_storage::{MutationKind, PercolatorMutation, PercolatorStorage, PrewriteRequest, PrimaryStorage, ReplicaStorage, StorageEngine};
use simpledb_txn::TxnManager;
use std::time::Duration;
fn local_cfg(root: &std::path::Path) -> StorageConfig {
    StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: root.to_string_lossy().into() }, group_commit_interval_ms: 1,..StorageConfig::default() }
}

#[tokio::test]
async fn bug_a1_3cf_classify_and_range_pruning_uses_ns_tenant() {
    let tid = 7u64; let tbl = 42u32; let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)])); let wk = encode_mvcc_write_key(tid, tbl, &lk, 100);
    let dk = encode_mvcc_data_key(tid, tbl, &lk, 99); let lock_k = encode_mvcc_lock_key(tid, tbl, &lk);
    assert_eq!(classify_cf(&wk), ColumnFamily::Write); assert_eq!(classify_cf(&dk), ColumnFamily::Default); assert_eq!(classify_cf(&lock_k), ColumnFamily::Lock);
    let dir = tempfile::tempdir().unwrap(); let storage = PrimaryStorage::open(local_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(storage.clone()); let big = Bytes::from(vec![b'Z'; 8 * 1024]);
    perc.commit_local(tid, 10, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk, kind: MutationKind::Put(big) }])]).await
    .unwrap(); storage.flush_memtable().await.unwrap(); let mf = storage.current_manifest_snapshot(); let data_ssts: Vec<_> = mf
        .l0_ssts.iter().filter(|s| s.cf_filter() == Some(ColumnFamily::Default)).collect();
    assert!(
        !data_ssts.is_empty(), "3-CF flush must create sst/l0/data_*.sst for >4KiB MVCC_DATA values: {:?}", mf.l0_ssts.iter().map(|s| &s.path).collect::<Vec<_>>()
    ); let ws = encode_mvcc_write_table_prefix(tid, tbl);
    let we = prefix_end(&ws).unwrap(); for ds in &data_ssts { assert!(!ds.matches_range_cf(&ws, &we), "CF_WRITE range scan must prune data_*.sst ({})", ds.path); }
    storage.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn bug_a2_l1_non_lock_ssts_allow_lock_cf_tombstone_purge() {
    let dir = tempfile::tempdir().unwrap(); let storage = PrimaryStorage::open(local_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(storage.clone()); let (tid, tbl) = (1u64, 55u32);
    let lk1 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)])); let lk2 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(2)]));
    // Flush non-lock write data and compact into L1 -> must produce `sst/compacted/nl_*.sst`.
    perc.commit_local(tid, 10, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk1.clone(), kind: MutationKind::Put(Bytes::from_static(b"row1")) }])]).await
    .unwrap(); storage.flush_memtable().await.unwrap(); storage.compact_now(0).await.unwrap(); let mf1 = storage.current_manifest_snapshot();
    assert!(!mf1.levels.is_empty() && !mf1.levels[0].is_empty(), "L1 must contain compacted non-lock SST");
    for s in &mf1.levels[0] { assert!(s.is_non_lock_sst(), "L1 non-lock SST must have nl_ prefix: {}", s.path); assert!(!s.matches_cf(ColumnFamily::Lock)); }
    // Now prewrite + commit a 2PC lock across two flushes so lock tombstones exist in L0.
    perc.prewrite(PrewriteRequest {
        tenant_id: tid, table_id: tbl, start_ts: 20, primary_key: lk2.clone(), primary_partition: 0, ttl_ms: 5_000, min_commit_ts: 21, use_async_commit: false,
        secondaries: vec![], mutations: vec![PercolatorMutation { logical_key: lk2.clone(), kind: MutationKind::Put(Bytes::from_static(b"row2")) }],
    }).await.unwrap(); storage.flush_memtable().await.unwrap(); perc.commit_2pc(tid, tbl, 20, 25, std::slice::from_ref(&lk2), Durability::Sync).await.unwrap();
    storage.flush_memtable().await.unwrap(); storage.compact_now(0).await.unwrap();
    // Because L1 is tagged `nl_`, compact_lock_cf runs with is_bot=true and purges all lock tombstones!
    let mf2 = storage.current_manifest_snapshot(); let rem_locks: Vec<_> = mf2.l0_ssts.iter().filter(|s| s.cf_filter() == Some(ColumnFamily::Lock)).collect();
    assert!(rem_locks.is_empty(), "compact_lock_cf must purge committed lock tombstones even when L1 is non-empty: {rem_locks:?}");
    storage.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn bug_a3_and_a4_pessimistic_1pc_delete_and_prewrite_lockonly_wal() {
    let dir = tempfile::tempdir().unwrap(); let (tid, tbl) = (1u64, 77u32);
    let lk_a = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(10)])); let lk_b = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(20)]));
    let lk_c = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(30)])); {
        let storage = PrimaryStorage::open(local_cfg(dir.path())).await.unwrap(); let perc = PercolatorStorage::new(storage.clone());
        // A3-part1: Persisted pessimistic lock committed via 1PC must persist Delete to WAL (no zombie on restart).
        perc.prewrite(PrewriteRequest {
            tenant_id: tid, table_id: tbl, start_ts: 100, primary_key: lk_a.clone(),
            primary_partition: 0, ttl_ms: 60_000, min_commit_ts: 101, use_async_commit: false,
            secondaries: vec![], mutations: vec![PercolatorMutation { logical_key: lk_a.clone(), kind: MutationKind::LockOnly }],
        }).await.unwrap(); let lock_key_a = encode_mvcc_lock_key(tid, tbl, &lk_a); assert!(storage.lock_table().unwrap().is_lock_persisted(&lock_key_a, 100));
        perc.commit_local(tid, 100, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk_a.clone(), kind: MutationKind::Put(Bytes::from_static(b"v_a")) }])])
        .await.unwrap(); assert!(storage.lock_table().unwrap().get_lock(&lock_key_a).is_none());
        // A3-part2: In-memory pessimistic lock committed via 1PC must not be reverted back by ELR drop.
        perc.acquire_pessimistic_locks(tid, tbl, 200, 200, lk_b.clone(), 0, 60_000, std::slice::from_ref(&lk_b), Duration::from_secs(1)).await
        .unwrap(); let lock_key_b = encode_mvcc_lock_key(tid, tbl, &lk_b); assert!(storage.lock_table().unwrap().get_lock(&lock_key_b).is_some());
        perc.commit_local(tid, 200, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk_b.clone(), kind: MutationKind::Put(Bytes::from_static(b"v_b")) }])])
        .await.unwrap();
        assert!(storage.lock_table().unwrap().get_lock(&lock_key_b).is_none(), "in-memory pessimistic lock must be removed atomically on 1PC commit");
        // A4: Prewrite(LockOnly) over in-memory pessimistic lock must persist to WAL & push min_commit_ts > max_read_ts.
        perc.acquire_pessimistic_locks(tid, tbl, 300, 300, lk_c.clone(), 0, 60_000, std::slice::from_ref(&lk_c), Duration::from_secs(1)).await
        .unwrap(); let _ = perc.mvcc_get(tid, tbl, &lk_a, 5_000).await.unwrap(); let pw = perc.prewrite(PrewriteRequest {
                tenant_id: tid, table_id: tbl, start_ts: 300, primary_key: lk_c.clone(),
                primary_partition: 0, ttl_ms: 60_000, min_commit_ts: 301, use_async_commit: false,
                secondaries: vec![], mutations: vec![PercolatorMutation { logical_key: lk_c.clone(), kind: MutationKind::LockOnly }],
            }).await.unwrap();
        let lock_key_c = encode_mvcc_lock_key(tid, tbl, &lk_c);
        assert!(pw.min_commit_ts > 5_000, "LockOnly prewrite over in-memory pessimistic lock must respect max_read_ts=5000, got {}", pw.min_commit_ts);
        assert!(storage.lock_table().unwrap().is_lock_persisted(&lock_key_c, 300), "LockOnly prewrite over in-memory pessimistic lock must persist lock to WAL");
        storage.graceful_shutdown().await.unwrap();
    }
    // Reopen from disk: lk_a must NOT resurrect, while lk_c MUST survive restart!
    let reopened = PrimaryStorage::open(local_cfg(dir.path())).await.unwrap(); let lt = reopened.lock_table().unwrap();
    assert!(lt.get_lock(&encode_mvcc_lock_key(tid, tbl, &lk_a)).is_none(), "1PC-committed persisted pessimistic lock resurrected after restart!");
    assert!(lt.get_lock(&encode_mvcc_lock_key(tid, tbl, &lk_c)).is_some(), "LockOnly prewritten lock was lost across restart!");
    reopened.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn bug_a5_pessimistic_wait_cancel_cleans_wait_for_and_releases_partial_keys() {
    let storage = PrimaryStorage::open(StorageConfig { object_store: ObjectStoreConfig::Memory,..StorageConfig::default() }).await
    .unwrap(); let perc = PercolatorStorage::new(storage.clone());
    let (tid, tbl) = (1u64, 88u32); let k1 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)]));
    let k2 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(2)])); let k3 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(3)]));
    // TxA (100) locks k1, TxB (200) locks k2.
    perc.acquire_pessimistic_locks(tid, tbl, 100, 100, k1.clone(), 0, 10_000, std::slice::from_ref(&k1), Duration::from_secs(1)).await.unwrap();
    perc.acquire_pessimistic_locks(tid, tbl, 200, 200, k2.clone(), 0, 10_000, std::slice::from_ref(&k2), Duration::from_secs(1)).await.unwrap();
    // TxB starts acquiring [k3, k1]: k3 succeeds, k1 blocks on TxA, then future is CANCELLED mid-wait.
    let cancel_res = tokio::time::timeout(
        Duration::from_millis(40), perc.acquire_pessimistic_locks(tid, tbl, 200, 200, k2.clone(), 0, 10_000, &[k3.clone(), k1.clone()], Duration::from_secs(5)),
    ).await; assert!(cancel_res.is_err(), "expected cancellation timeout while waiting on k1");
    // Verify k3 was automatically released on cancellation (AcqGuard).
    assert!(storage.lock_table().unwrap().get_lock(&encode_mvcc_lock_key(tid, tbl, &k3)).is_none(), "partially acquired key k3 leaked after cancellation!");
    // Now TxA waits briefly on k2 (held by TxB): must return LockWaitTimeout, NOT phantom Deadlock!
    let err = perc.acquire_pessimistic_locks(tid, tbl, 100, 100, k1.clone(), 0, 10_000, std::slice::from_ref(&k2), Duration::from_millis(60)).await.unwrap_err();
    assert!(matches!(err, DbError::LockWaitTimeout), "expected LockWaitTimeout (not phantom Deadlock from cancelled wait), got: {err:?}");
}

#[test]
fn bug_a8_multi_ls_shard_count_mismatch_rejected() {
    let dir = tempfile::tempdir().unwrap(); { let svc = MultiLsLogService::open(dir.path(), 4).unwrap(); assert_eq!(svc.shard_count(), 4); }
    let err = MultiLsLogService::open(dir.path(), 8).err().expect("shard_count change must fail"); assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    let ok = MultiLsLogService::open(dir.path(), 4).unwrap(); assert_eq!(ok.shard_count(), 4);
}

#[tokio::test]
async fn bug_a9_warm_promote_preserves_live_replica_until_explicit_stop() {
    let dir = tempfile::tempdir().unwrap(); let primary = PrimaryStorage::open(local_cfg(dir.path())).await.unwrap();
    let tenants = TenantRegistry::new(primary.clone()); tenants.bootstrap().await.unwrap();
    let replica = ReplicaStorage::open(local_cfg(dir.path())).await.unwrap(); let vis_before = replica.visible_lsn();
    // Promote warm replica, then abort promoted primary (simulating preempted failover).
    let promoted = replica.promote_in_place(local_cfg(dir.path()), 2, None).await.unwrap(); promoted.mark_fenced(); promoted.graceful_shutdown().await.unwrap();
    // Original replica must still be readable and uncorrupted.
    assert!(replica.visible_lsn() >= vis_before); replica.stop_background_sync(); primary.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn bug_a15_stream_scan_aliased_query_and_partitioned_rejection() {
    let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory,..StorageConfig::default() }; let storage = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone()); tenants.bootstrap().await.unwrap();
    let catalog = CatalogManager::new(storage.clone()); let txns = TxnManager::new("a15", TxnConfig::default(), storage.clone());
    let sql = SqlEngine::new(storage.clone(), txns.clone(), catalog.clone(), tenants.clone(), 256, 500); let tc = TenantContext::default_tenant();
    let opts = QueryRequestOpts::default(); sql.execute(&tc, opts.clone(), "CREATE TABLE items (id BIGINT PRIMARY KEY, v BIGINT)", &[]).await.unwrap();
    sql.execute(&tc, opts.clone(), "INSERT INTO items VALUES (1, 10), (2, 20), (3, 30)", &[]).await.unwrap();
    // Aliased query must work instead of returning `ambiguous column 'id'`.
    let mut handle = sql.try_execute_stream(&tc, &opts, "SELECT id, v FROM items it WHERE id >= 2", &[]).await.unwrap()
        .expect("aliased single-table query must stream");
    let mut rows = handle.first_batch.take().map_or_else(Vec::new, |b| b.rows); while let Some(b) = handle.rx.recv().await { rows.extend(b.unwrap().rows); }
    assert_eq!(rows.len(), 2); assert_eq!(rows[0], vec![Datum::Int64(2), Datum::Int64(20)]); assert_eq!(rows[1], vec![Datum::Int64(3), Datum::Int64(30)]);
    // Partitioned table must return Unsupported instead of silently returning 0 rows!
    let mut tx = txns.begin_ephemeral(&tc, simpledb_common::IsolationLevel::RepeatableRead, false).unwrap(); let part_schema = TableSchema {
        default_collation: Collation::Utf8mb4Bin, table_id: 999, db_id: 1, name: "part_t".into(), columns: vec![ColumnDef {
            col_id: 1, name: "id".into(), data_type: DataType::BigInt, declared_type: None,
            nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None, collation: Collation::Utf8mb4Bin,
        }], primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![],
        foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false, next_col_id: 2, next_index_id: 1,
        blob_inline_threshold_bytes: 256, partition: Some(PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 2, &["c1".into()]).unwrap()),
        schema_version: 1, partition_group: None,
    }; catalog.create_table(tc.tenant_id, "default", part_schema, false, &mut tx, txns.lock_manager()).await.unwrap();
    txns.commit_ephemeral(tx, Durability::Sync, None).await.unwrap(); let err = sql.try_execute_stream(&tc, &opts, "SELECT id FROM part_t", &[])
        .await.err().expect("partitioned table on stream_scan must return Unsupported");
    assert!(matches!(err, DbError::Unsupported(_)), "unexpected error: {err:?}");
}

#[tokio::test]
async fn bug_a16b_signed_tenant_revalidates_live_rbac_role_downgrade() {
    let storage = PrimaryStorage::open(StorageConfig { object_store: ObjectStoreConfig::Memory,..StorageConfig::default() }).await
    .unwrap(); let reg = TenantRegistry::new(storage); reg.bootstrap().await.unwrap(); reg.create_tenant("acme".into(), None).await.unwrap(); reg.upsert_rbac_role(
        "acme", RbacRole {
            name: "editor".into(), grants: vec![RbacGrant { database: "*".into(), table: "*".into(), privileges: vec![Privilege::Select, Privilege::Insert] }],
        },
    ).await.unwrap(); let (_rec, raw_key) = reg.issue_api_key_scoped("acme", ApiKeyRole::ReadWrite, vec!["editor".into()], vec![]).await.unwrap();
    let cached_ctx = reg.authenticate("acme", Some(&raw_key), true).await.unwrap();
    assert!(cached_ctx.check_privilege("default", Some("t"), Privilege::Insert).is_ok());
    // Downgrade `editor` role to Select-only.
    reg.upsert_rbac_role(
        "acme", RbacRole { name: "editor".into(), grants: vec![RbacGrant { database: "*".into(), table: "*".into(), privileges: vec![Privilege::Select] }] },
    ).await.unwrap(); let live_meta = reg.get_tenant("acme").await.unwrap().unwrap();
    let revalidated = reg.revalidate_signed_context(&live_meta, &cached_ctx).expect("valid apikey must revalidate"); assert!(
        revalidated.check_privilege("default", Some("t"), Privilege::Insert).is_err(), "signed tenant context retained stale Insert privilege after RBAC downgrade!"
    ); assert!(revalidated.check_privilege("default", Some("t"), Privilege::Select).is_ok());
}

#[tokio::test]
async fn bug_a14_distributed_for_update_preserves_repeatable_read_and_conflict_on_unlocked_rows() {
    let dir = tempfile::tempdir().unwrap();
    let c1 = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-1", local_cfg(&dir.path().join("c1")), TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let c2 = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-2", local_cfg(&dir.path().join("c2")), TxnConfig::default(), AuthConfig::default())
    .await.unwrap(); let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), c1.url(), vec![], RouterOptions {
            default_cell_id: Some("cell-1".into()), distributed: Some(DistributedConfig { enabled: true,..DistributedConfig::default() }),..RouterOptions::default()
        },
    ).await.unwrap(); router.state.directory.upsert_cell("cell-2".into(), c2.url(), vec![]); let cli = reqwest::Client::new(); let base = router.url(); for ddl in [
        "CREATE TABLE acct (id BIGINT PRIMARY KEY, bal BIGINT) PARTITION BY HASH(id) PARTITIONS 2",
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 2", "INSERT INTO acct VALUES (1, 100)",
        "INSERT INTO orders VALUES (2, 10)",
    ] { let r = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": ddl })).send().await.unwrap(); assert_eq!(r.status(), 200, "setup failed ({ddl})"); }
    // Begin Tx1 (REPEATABLE READ) and read orders.id=2 -> 10.
    let tx1: Value = cli.post(format!("{base}/v1/tx/begin")).json(&json!({})).send().await.unwrap().json().await.unwrap();
    let tx1_id = tx1["tx_id"].as_str().unwrap().to_string(); let r1: Value = cli
        .post(format!("{base}/v1/query")).json(&json!({ "sql": "SELECT v FROM orders WHERE id = 2", "tx_id": tx1_id })).send().await.unwrap().json().await.unwrap();
    assert_eq!(r1["rows"][0][0], json!(10));
    // Tx2 updates orders.id=2 -> 50 and commits.
    let r2 = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": "UPDATE orders SET v = 50 WHERE id = 2" })).send().await.unwrap();
    assert_eq!(r2.status(), 200);
    // Tx1 executes SELECT ... FOR UPDATE on a DIFFERENT table/row (`acct.id=1`).
    let rf = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": "SELECT bal FROM acct WHERE id = 1 FOR UPDATE", "tx_id": tx1_id })).send().await.unwrap();
    assert_eq!(rf.status(), 200);
    // Plain SELECT on unlocked orders.id=2 MUST STILL see 10 (REPEATABLE READ!).
    let r3: Value = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": "SELECT v FROM orders WHERE id = 2", "tx_id": tx1_id })).send()
        .await.unwrap().json().await.unwrap();
    assert_eq!(r3["rows"][0][0], json!(10), "SELECT ... FOR UPDATE broke REPEATABLE READ on unlocked row!");
    // Updating unlocked orders.id=2 and committing MUST conflict with Tx2 (not silently overwrite 50!).
    let _ = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": "UPDATE orders SET v = 20 WHERE id = 2", "tx_id": tx1_id })).send().await.unwrap();
    let commit_r = cli.post(format!("{base}/v1/tx/commit")).json(&json!({ "tx_id": tx1_id })).send().await.unwrap();
    assert_ne!(commit_r.status(), 200, "unlocked row UPDATE after FOR UPDATE silently overwrote concurrent Tx2 commit!"); let check: Value = cli
        .post(format!("{base}/v1/query")).json(&json!({ "sql": "SELECT v FROM orders WHERE id = 2" })).send().await.unwrap().json().await.unwrap();
    assert_eq!(check["rows"][0][0], json!(50)); router.shutdown().await; c1.shutdown().await; c2.shutdown().await;
}
