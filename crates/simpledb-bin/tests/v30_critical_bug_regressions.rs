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

#[tokio::test]
async fn review_p0_1_multi_ls_grpc_routing_isolation_and_fail_closed() {
    use simpledb_common::NodeRole;
    use simpledb_router::grpc_client::GrpcPool;
    use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
    use simpledb_server::{DataNodeOptions, LsMountConfig, ServerOptions, start_datanode};
    let root = tempfile::tempdir().unwrap();
    let d1 = root.path().join("first"); let d2 = root.path().join("second");
    std::fs::create_dir_all(&d1).unwrap(); std::fs::create_dir_all(&d2).unwrap();
    let mounts = vec![
        LsMountConfig { ls_id: "first".into(), role: NodeRole::Primary, storage: local_cfg(&d1), primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default() },
        LsMountConfig { ls_id: "second".into(), role: NodeRole::Primary, storage: local_cfg(&d2), primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default() },
    ];
    let dn = start_datanode("127.0.0.1:0".parse().unwrap(), mounts, DataNodeOptions::default()).await.unwrap();
    let http = reqwest::Client::new();
    // Write ONLY to `second` so `first` and `second` have distinct visible LSNs.
    let r = http.post(format!("{}/v1/query", dn.ls_url("second"))).json(&json!({ "sql": "CREATE TABLE only_second (id BIGINT PRIMARY KEY, v BIGINT)" })).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let r = http.post(format!("{}/v1/query", dn.ls_url("second"))).json(&json!({ "sql": "INSERT INTO only_second VALUES (1, 999)" })).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let lsn_first = dn.state.resolve_ls(Some("first")).unwrap().visible_lsn();
    let lsn_second = dn.state.resolve_ls(Some("second")).unwrap().visible_lsn();
    assert!(lsn_second > lsn_first, "expected second LSN ({lsn_second}) > first LSN ({lsn_first})");
    // Real Router GrpcPool must route `/ls/first` and `/ls/second` to their distinct LS instances!
    let pool = GrpcPool::new(None);
    let resp_first = pool.try_unary(&dn.ls_url("first"), None, &DistRpcReq::SafeTs(0, 0, 0), Duration::from_secs(3)).await.unwrap().unwrap();
    let resp_second = pool.try_unary(&dn.ls_url("second"), None, &DistRpcReq::SafeTs(0, 0, 0), Duration::from_secs(3)).await.unwrap().unwrap();
    let DistRpcResp::Ok(_, got_first) = resp_first else { panic!("unexpected resp_first: {resp_first:?}"); };
    let DistRpcResp::Ok(_, got_second) = resp_second else { panic!("unexpected resp_second: {resp_second:?}"); };
    assert_eq!(got_first, lsn_first, "gRPC /ls/first returned wrong visible_lsn");
    assert_eq!(got_second, lsn_second, "gRPC /ls/second routed to wrong LS (expected {lsn_second}, got {got_second})");
    // Omitting `/ls/{id}` against a multi-LS DataNode MUST fail closed instead of silently routing to default_ls!
    let missing_ls_err = pool.try_unary(&dn.url(), None, &DistRpcReq::SafeTs(0, 0, 0), Duration::from_secs(3)).await.unwrap_err();
    assert!(matches!(missing_ls_err, DbError::SemanticError(_)), "expected InvalidArgument/SemanticError when x-db-ls-id omitted on multi-LS DataNode, got: {missing_ls_err:?}");
    // Non-existent LS must fail closed.
    let bogus_err = pool.try_unary(&dn.ls_url("no-such-ls"), None, &DistRpcReq::SafeTs(0, 0, 0), Duration::from_secs(3)).await.unwrap_err();
    assert!(matches!(bogus_err, DbError::ServerBusy(_)), "expected error for unmounted LS, got: {bogus_err:?}");
    dn.shutdown().await;
}

#[tokio::test]
async fn review_p0_2_multi_ls_cloud_prefix_isolation_and_duplicate_root_guard() {
    use simpledb_common::NodeRole;
    use simpledb_server::{DataNodeOptions, LsMountConfig, ServerOptions, start_datanode};
    // Verify with_sub_prefix isolates every cloud backend cleanly.
    for uri in [
        "s3://my-bucket/cluster-a?endpoint=http://127.0.0.1:9000",
        "gs://my-bucket/cluster-a",
        "azblob://my-container/cluster-a?account_name=dev",
        "oss://my-bucket/cluster-a?endpoint=https://oss.example.com",
        "r2://my-bucket/cluster-a?account_id=acct1",
    ] {
        let base = ObjectStoreConfig::from_uri(uri).unwrap();
        let a = base.with_sub_prefix("ls-a");
        let b = base.with_sub_prefix("ls-b");
        assert_ne!(a.canonical_root_key(), b.canonical_root_key(), "with_sub_prefix failed to isolate {uri}");
        assert!(a.canonical_root_key().unwrap().ends_with("/cluster-a/ls-a"));
        assert!(b.canonical_root_key().unwrap().ends_with("/cluster-a/ls-b"));
    }
    // Verify DataNode rejects mounting two Primary LSs on the exact same storage root,
    // while allowing a Replica standby on the same root.
    let dir = tempfile::tempdir().unwrap();
    let dn = start_datanode("127.0.0.1:0".parse().unwrap(), vec![], DataNodeOptions::default()).await.unwrap();
    dn.mount_ls(LsMountConfig { ls_id: "p1".into(), role: NodeRole::Primary, storage: local_cfg(dir.path()), primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default() }).await.unwrap();
    let dup = dn.mount_ls(LsMountConfig { ls_id: "p2".into(), role: NodeRole::Primary, storage: local_cfg(dir.path()), primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default() }).await;
    assert!(matches!(dup, Err(DbError::SemanticError(_))), "duplicate Primary mount on same root must be rejected");
    dn.mount_ls(LsMountConfig { ls_id: "r1".into(), role: NodeRole::Replica, storage: local_cfg(dir.path()), primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default() }).await.unwrap();
    dn.shutdown().await;
}

#[tokio::test]
async fn review_p0_3_schema_lease_dekker_barrier_drains_inflight_before_ack() {
    use simpledb_catalog::SchemaLeaseTracker;
    let tracker = SchemaLeaseTracker::new("router-b", Duration::from_secs(15));
    // Must fail closed before node lease is registered in etcd.
    tracker.record_sync(1);
    assert!(tracker.try_enter_lease_fast().is_none(), "lease_fast must fail closed before node lease registration");
    tracker.set_node_lease_registered(true);
    let g1 = tracker.try_enter_lease_fast().expect("registered & synced lease must allow lease_fast");
    assert_eq!(tracker.inflight_lease_fast(), 1);
    // Exclusive barrier arrives at rev=42 while g1 is in flight!
    let notified = tracker.notified_barrier();
    tokio::pin!(notified);
    notified.as_mut().enable();
    tracker.set_exclusive_state(true, 42);
    // New lease_fast requests must be rejected immediately, AND barrier cannot be acked while g1 is alive!
    assert!(tracker.try_enter_lease_fast().is_none(), "exclusive state must block new lease_fast");
    assert_eq!(tracker.ackable_barrier_rev(), None, "barrier must not be ackable while inflight_lease_fast > 0");
    // Drop g1 -> inflight drops to 0 -> barrier_notify fires -> ackable_barrier_rev becomes Some(42)!
    drop(g1);
    tokio::time::timeout(Duration::from_millis(200), notified).await.expect("barrier_notify must wake on drain");
    assert_eq!(tracker.ackable_barrier_rev(), Some(42));
    // Once exclusive clears, lease_fast works again.
    tracker.set_exclusive_state(false, 43);
    assert!(tracker.try_enter_lease_fast().is_some());
}

#[tokio::test]
async fn review_p1_1_incremental_mnf4_history_decode_for_coord_bootstrap() {
    use simpledb_storage::manifest::{load_manifest_history_from_store, parse_manifest_id};
    use simpledb_storage::{ObjectStoreClient, WriteOp};
    let dir = tempfile::tempdir().unwrap();
    let cfg = local_cfg(dir.path());
    {
        let st = PrimaryStorage::open(cfg.clone()).await.unwrap();
        for i in 1u64..=4 {
            let k = encode_mvcc_write_key(1, 10, &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(i as i64)])), i * 10);
            st.commit_batch(1, vec![WriteOp::Put { key: k, value: Bytes::from(format!("v{i}")) }], Durability::Sync).await.unwrap();
            st.flush_memtable().await.unwrap();
        }
        st.graceful_shutdown().await.unwrap();
    }
    let osc = ObjectStoreClient::new(&cfg.object_store).unwrap();
    let mut mp: Vec<(u64, String)> = osc.list_prefix("manifest/").await.unwrap().into_iter()
        .filter_map(|p| parse_manifest_id(&p).map(|id| (id, p))).collect();
    mp.sort_by_key(|(id, _)| *id);
    assert!(mp.len() >= 4, "expected checkpoint + incremental SMDBMNF4 manifests, got {}", mp.len());
    // Confirm at least one manifest file is actually an incremental SMDBMNF4 frame!
    let mut saw_mnf4 = false;
    for (_, p) in &mp {
        if let Some(raw) = osc.get(p).await.unwrap() && raw.starts_with(b"SMDBMNF4") { saw_mnf4 = true; }
    }
    assert!(saw_mnf4, "expected SMDBMNF4 incremental manifest frames on disk");
    let history = load_manifest_history_from_store(&osc, &mp).await.unwrap();
    assert_eq!(history.len(), mp.len());
    assert!(history.last().unwrap().2.l0_ssts.len() >= 4, "decoded final manifest must accumulate all L0 SSTs");
    // Corrupting the last delta frame's CRC must still fail closed!
    let (_, last_path) = mp.last().unwrap();
    let mut corrupted = osc.get(last_path).await.unwrap().unwrap().to_vec();
    *corrupted.last_mut().unwrap() ^= 0xFF;
    osc.put(last_path, Bytes::from(corrupted)).await.unwrap();
    assert!(load_manifest_history_from_store(&osc, &mp).await.is_err(), "corrupted SMDBMNF4 CRC must fail decode");
}

#[tokio::test]
async fn review_p1_2_hot_single_row_32_way_concurrent_update_and_snapshot_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let c1 = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-1", local_cfg(dir.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), c1.url(), vec![], RouterOptions {
            default_cell_id: Some("cell-1".into()), distributed: Some(DistributedConfig { enabled: true,..DistributedConfig::default() }),..RouterOptions::default()
        },
    ).await.unwrap();
    let cli = reqwest::Client::new(); let base = router.url();
    for sql in [
        "CREATE TABLE turns (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
        "INSERT INTO turns VALUES (1, 0)",
    ] {
        let r = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": sql })).send().await.unwrap();
        assert_eq!(r.status(), 200, "setup failed ({sql})");
    }
    let tx: Value = cli.post(format!("{base}/v1/tx/begin")).json(&json!({ "read_only": true })).send().await.unwrap().json().await.unwrap();
    let tx_id = tx["tx_id"].as_str().unwrap().to_string();
    let snap: Value = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": "SELECT v FROM turns WHERE id = 1", "tx_id": tx_id })).send().await.unwrap().json().await.unwrap();
    assert_eq!(snap["rows"], json!([[0]]));
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let cli = cli.clone(); let base = base.clone();
        set.spawn(async move {
            let r = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": "UPDATE turns SET v = v + 1 WHERE id = 1" })).send().await.unwrap();
            let st = r.status(); let body: Value = r.json().await.unwrap(); (st, body)
        });
    }
    while let Some(res) = set.join_next().await {
        let (st, body) = res.unwrap();
        assert_eq!(st, 200, "hot 32-way concurrent update failed: {body}");
        assert_eq!(body["rows_affected"], 1);
    }
    let after: Value = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": "SELECT v FROM turns WHERE id = 1" })).send().await.unwrap().json().await.unwrap();
    assert_eq!(after["rows"], json!([[32]]));
    let snap2: Value = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": "SELECT v FROM turns WHERE id = 1", "tx_id": tx_id })).send().await.unwrap().json().await.unwrap();
    assert_eq!(snap2["rows"], json!([[0]]));
    let _ = cli.post(format!("{base}/v1/tx/rollback")).json(&json!({ "tx_id": tx_id })).send().await.unwrap();
    router.shutdown().await; c1.shutdown().await;
}

#[tokio::test]
async fn review_b1_datanode_global_memory_budget_enforces_memtable_and_sql_limits_with_bg_runtime() {
    use simpledb_common::{NodeRole, TenantQuota};
    use simpledb_server::{DataNodeOptions, LsMountConfig, ServerOptions, start_datanode};
    use simpledb_sql::qos::QueryQos;
    let bg_rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).thread_name("test-dn-bg").enable_all().build().unwrap();
    let root = tempfile::tempdir().unwrap();
    let d1 = root.path().join("ls-m1"); let d2 = root.path().join("ls-m2");
    std::fs::create_dir_all(&d1).unwrap(); std::fs::create_dir_all(&d2).unwrap();
    let mounts = vec![
        LsMountConfig { ls_id: "ls-m1".into(), role: NodeRole::Primary, storage: local_cfg(&d1), primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default() },
        LsMountConfig { ls_id: "ls-m2".into(), role: NodeRole::Primary, storage: local_cfg(&d2), primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default() },
    ];
    let dn = start_datanode("127.0.0.1:0".parse().unwrap(), mounts, DataNodeOptions {
        node_id: "dn-b1-mem".into(), memory_limit_bytes: Some(64 << 20), bg_runtime: Some(bg_rt.handle().clone()), ..DataNodeOptions::default()
    }).await.unwrap();
    let http = reqwest::Client::new();
    for (ls, tbl) in [("ls-m1", "t1"), ("ls-m2", "t2")] {
        let r = http.post(format!("{}/v1/query", dn.ls_url(ls))).json(&json!({ "sql": format!("CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, pad VARCHAR(512))") })).send().await.unwrap();
        assert_eq!(r.status(), 200);
        let pad = "X".repeat(256);
        let r = http.post(format!("{}/v1/query", dn.ls_url(ls))).json(&json!({ "sql": format!("INSERT INTO {tbl} VALUES (1, '{pad}'), (2, '{pad}')") })).send().await.unwrap();
        assert_eq!(r.status(), 200);
    }
    let snap_before_flush = dn.state.mem_arbiter.snapshot();
    assert!(snap_before_flush.memtable_in_use_bytes > 0, "GlobalMemoryArbiter must track live MemTable bytes across all LSs: {snap_before_flush:?}");
    // Flush both LSs -> tracked MemTable memory must drop cleanly.
    for ls in ["ls-m1", "ls-m2"] {
        let h = dn.state.resolve_ls(Some(ls)).unwrap();
        h.state.current_runtime().primary_storage.as_ref().unwrap().flush_memtable().await.unwrap();
    }
    assert_eq!(dn.state.mem_arbiter.snapshot().memtable_in_use_bytes, 0, "flushing all LS MemTables must release tracked global MemTable budget");
    // Enforce global SQL memory budget across queries even when per-tenant quota is higher!
    let mut big_tenant = TenantContext::default_tenant();
    big_tenant.quota = TenantQuota { max_query_memory_bytes: 128 << 20, max_tenant_memory_bytes: 128 << 20, ..Default::default() };
    let sql_limit = dn.state.mem_arbiter.sql_qos_budget_bytes();
    let tcounter = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    {
        let qos = QueryQos::new_with_global(&big_tenant, Duration::from_secs(5), tcounter.clone(), Some(dn.state.mem_arbiter.clone()));
        qos.try_alloc(sql_limit / 2).unwrap();
        assert!(dn.state.mem_arbiter.sql_qos_in_use_bytes() >= sql_limit / 2);
        let err = qos.try_alloc(sql_limit).unwrap_err();
        assert!(matches!(err, DbError::QueryLimitExceeded(ref m) if m.contains("global SQL memory budget")), "expected global SQL budget error, got {err:?}");
    }
    assert_eq!(dn.state.mem_arbiter.sql_qos_in_use_bytes(), 0, "global SQL budget must release cleanly on QueryQos drop");
    dn.shutdown().await;
    bg_rt.shutdown_background();
}

#[test]
fn review_b2_wal_voters_ls_id_serde_compat() {
    use simpledb_common::config::WalVoters;
    let legacy = r#"{"endpoints":["127.0.0.1:7001","127.0.0.1:7002","127.0.0.1:7003"],"tls":{}}"#;
    let parsed: WalVoters = serde_json::from_str(legacy).unwrap();
    assert_eq!(parsed.ls_id, None);
    let mls = r#"{"endpoints":["127.0.0.1:7001","127.0.0.1:7002","127.0.0.1:7003"],"tls":{},"ls_id":"ls-0"}"#;
    let parsed_mls: WalVoters = serde_json::from_str(mls).unwrap();
    assert_eq!(parsed_mls.ls_id.as_deref(), Some("ls-0"));
}

#[tokio::test]
async fn review_b3_durable_object_store_sst_ref_pins_survive_process_restart() {
    use simpledb_storage::{ObjectStoreClient, ObjectStoreSstRefTracker, SstRefTracker, WriteOp};
    let shared_dir = tempfile::tempdir().unwrap();
    let mut cfg = local_cfg(shared_dir.path());
    cfg.gc_grace_period_secs = 0;
    let osc = ObjectStoreClient::new(&cfg.object_store).unwrap();
    let src = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let dst_dir = tempfile::tempdir().unwrap();
    let mut dst_cfg = local_cfg(dst_dir.path());
    dst_cfg.gc_grace_period_secs = 0;
    let dst = PrimaryStorage::open(dst_cfg).await.unwrap();
    // Two independent ObjectStoreSstRefTracker instances pointing at the shared object store
    // (simulating two separate DataNode processes with zero shared RAM!).
    src.set_sst_ref_tracker("ls-src", ObjectStoreSstRefTracker::new(osc.clone()));
    dst.set_sst_ref_tracker("ls-dst", ObjectStoreSstRefTracker::new(osc.clone()));
    let k1 = encode_mvcc_write_key(1, 700, &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)])), 10);
    src.commit_batch(1, vec![WriteOp::Put { key: k1, value: Bytes::from_static(b"durable-pin-val") }], Durability::Sync).await.unwrap();
    let desc = src.export_zero_copy_split_snapshot("sp-durable-1".into(), "ls-src".into(), 1, 700, None, None).await.unwrap();
    let shared_path = desc.shared_ssts[0].path.clone();
    dst.install_zero_copy_split_ssts(&desc).await.unwrap();
    // Simulate full process restart: replace trackers with brand-new instances reading only disk/object store!
    let fresh_src_tracker = ObjectStoreSstRefTracker::new(ObjectStoreClient::new(&cfg.object_store).unwrap());
    let fresh_dst_tracker = ObjectStoreSstRefTracker::new(ObjectStoreClient::new(&cfg.object_store).unwrap());
    assert!(fresh_src_tracker.has_active_ref(&shared_path).await.unwrap(), "durable .pin must survive restart");
    src.set_sst_ref_tracker("ls-src", fresh_src_tracker.clone());
    dst.set_sst_ref_tracker("ls-dst", fresh_dst_tracker.clone());
    // Source compacts & runs GC -> dst's durable .pin MUST protect the physical SST!
    src.compact_now(0).await.unwrap();
    src.gc_now_with_sst_grace(0, 0).await.unwrap();
    assert!(fresh_src_tracker.has_active_ref(&shared_path).await.unwrap(), "dst durable .pin must keep ref active after src compaction");
    assert!(shared_dir.path().join(&shared_path).exists(), "shared SST must remain intact while dst holds durable .pin");
    // Target compacts -> removes dst's durable .pin -> refcount reaches 0 -> safe to reclaim!
    dst.compact_now(0).await.unwrap();
    assert!(!fresh_src_tracker.has_active_ref(&shared_path).await.unwrap(), "durable .pin must be cleared once dst compacts away shared SST");
    src.graceful_shutdown().await.unwrap();
    dst.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn review_c2_f1_table_scoped_lease_fast_isolates_unrelated_tables() {
    use simpledb_catalog::{SchemaLeaseTracker, SchemaState, TableDdlJob, TableDdlKind};
    let tracker = SchemaLeaseTracker::new("router-f1", Duration::from_secs(15));
    tracker.set_node_lease_registered(true);
    tracker.record_sync(10);
    // Active F1 table DDL job on `default.default.orders` must block `orders` & empty-table
    // `try_enter_lease_fast()`, while letting unrelated `default.default.users` stay on `lease_fast`.
    tracker.set_table_job(TableDdlJob {
        job_id: 77, tenant_slug: "default".into(), db_name: "default".into(), table_name: "orders".into(),
        table_id: 100, action: TableDdlKind::CreateTable, state: SchemaState::WriteOnly, schema_version: 11,
        target_cells: vec!["cell-1".into()], owner_node: "router-f1".into(), updated_at_ms: 0,
    });
    assert!(tracker.try_enter_lease_fast().is_none(), "unscoped lease_fast must fail closed during active F1 DDL");
    assert!(
        tracker.try_enter_lease_fast_for_tables(&[("default".into(), "default".into(), "orders".into())]).is_none(),
        "target table of active F1 DDL must not bypass etcd"
    );
    let g_unrelated = tracker
        .try_enter_lease_fast_for_tables(&[("default".into(), "default".into(), "users".into())])
        .expect("unrelated table must stay on zero-etcd lease_fast during F1 table DDL");
    assert_eq!(tracker.inflight_lease_fast(), 1);
    drop(g_unrelated);
    assert_eq!(tracker.inflight_lease_fast(), 0);
    // Advancing schema_version via `record_sync` must wake waiting heartbeat/barrier listeners immediately.
    let notified = tracker.notified_barrier();
    tokio::pin!(notified);
    notified.as_mut().enable();
    tracker.record_sync(12);
    tokio::time::timeout(Duration::from_millis(50), notified)
        .await
        .expect("record_sync version bump must wake heartbeat immediately for F1 wait_schema_synced");
    tracker.remove_table_job("default", "default", "orders");
    assert!(tracker.try_enter_lease_fast().is_some());
}
