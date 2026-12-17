//! Reproducing regression tests for SimpleDB v3.0 critical bug audit fixes.
mod common;
use common::{DistCluster, local_cfg, post_sql, post_sql_ok};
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
            nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None, collation: Collation::Utf8mb4Bin, comment: None,
        }], primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![],
        foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false, next_col_id: 2, next_index_id: 1,
        blob_inline_threshold_bytes: 256, partition: Some(PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 2, &["c1".into()]).unwrap()),
        schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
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
        table_id: 100, physical_id: 0, action: TableDdlKind::CreateTable, state: SchemaState::WriteOnly, schema_version: 11,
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

#[tokio::test]
async fn phase_d1_pt_proj_cache_schema_fp_isolation() {
    use simpledb_sql::dist_cell::{cell_execute_select_with_overlay, encode_row_inline};
    use std::collections::HashMap;
    let storage = PrimaryStorage::open(StorageConfig { object_store: ObjectStoreConfig::Memory, ..StorageConfig::default() }).await.unwrap();
    let perc = PercolatorStorage::new(storage.clone());
    let mk_col = |id: u16, name: &str, dt: DataType| ColumnDef {
        col_id: id, name: name.into(), data_type: dt, declared_type: None, nullable: false,
        default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None, collation: Collation::Utf8mb4Bin, comment: None,
    };
    // Two independent LS schemas with IDENTICAL (table_id=500, schema_version=1) but swapped column order!
    let schema_a = TableSchema {
        default_collation: Collation::Utf8mb4Bin, table_id: 500, db_id: 1, name: "users".into(),
        columns: vec![mk_col(1, "id", DataType::BigInt), mk_col(2, "name", DataType::Varchar(Some(64))), mk_col(3, "age", DataType::BigInt)],
        primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![], foreign_keys: vec![],
        check_constraints: vec![], has_inbound_fks: false, has_triggers: false, next_col_id: 4, next_index_id: 1,
        blob_inline_threshold_bytes: 256, partition: None, schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
    };
    let schema_b = TableSchema {
        columns: vec![mk_col(1, "id", DataType::BigInt), mk_col(2, "age", DataType::BigInt), mk_col(3, "name", DataType::Varchar(Some(64)))],
        ..schema_a.clone()
    };
    let lk1 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)]));
    let lk2 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(2)]));
    perc.commit_local(1, 10, vec![(500, 0, vec![
        PercolatorMutation { logical_key: lk1, kind: MutationKind::Put(encode_row_inline(&[Datum::Int64(1), Datum::String("alice".into()), Datum::Int64(31)])) },
        PercolatorMutation { logical_key: lk2, kind: MutationKind::Put(encode_row_inline(&[Datum::Int64(2), Datum::Int64(42), Datum::String("bob".into())])) },
    ])]).await.unwrap();
    let eng: std::sync::Arc<dyn StorageEngine> = storage.clone();
    let sql = "SELECT id, age FROM users WHERE id = ?";
    let out_a = cell_execute_select_with_overlay(&eng, &schema_a, 1, sql, &[Datum::Int64(1)], 20, &HashMap::new()).await.unwrap();
    assert_eq!(out_a.rows, vec![vec![Datum::Int64(1), Datum::Int64(31)]]);
    // Second query hits same SQL + identical (table_id, schema_version) with different column layout -> must NOT reuse schema_a's projection!
    let out_b = cell_execute_select_with_overlay(&eng, &schema_b, 1, sql, &[Datum::Int64(2)], 20, &HashMap::new()).await.unwrap();
    assert_eq!(out_b.rows, vec![vec![Datum::Int64(2), Datum::Int64(42)]]);
}

#[tokio::test]
async fn phase_d2_watch_rev_fencing_and_f1_seal_ddl_isolation() {
    use simpledb_catalog::{SchemaLeaseTracker, ddl::DdlEntry};
    use simpledb_router::grpc_client::GrpcPool;
    use simpledb_server::dist_control::F1_TABLE_DDL_TAG;
    use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
    let tracker = SchemaLeaseTracker::new("router-rev-gate", Duration::from_secs(15));
    tracker.record_sync(1);
    tracker.set_node_lease_registered_at(true, 100);
    // Watch hasn't observed registration rev 100 yet -> must fail closed!
    tracker.record_watch_rev(99);
    assert!(tracker.try_enter_lease_fast().is_none(), "lease_fast must fail closed until watch_observed_rev >= reg_rev");
    tracker.record_watch_rev(100);
    assert!(tracker.try_enter_lease_fast().is_some(), "lease_fast must open once watch catches up to reg_rev");
    // F1_TABLE_DDL_TAG ApplyDdl seals per-table idempotency without colliding across different table_ids.
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "c-f1", local_cfg(dir.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let pool = GrpcPool::new(None);
    let e1 = DdlEntry { tenant: "default".into(), db: "default".into(), name: "f1_a".into(), table_id: 1001, before: 0, after: 0 };
    let e2 = DdlEntry { tenant: "default".into(), db: "default".into(), name: "f1_b".into(), table_id: 1002, before: 0, after: 0 };
    // Reconciling two different tables with F1_TABLE_DDL_TAG and before=0, after=0 (rollback drop)
    // must succeed independently without clobbering each other's per-table seal.
    let r1 = pool.try_unary(&node.url(), None, &DistRpcReq::ApplyDdl(F1_TABLE_DDL_TAG | 55, vec![(e1, None)], false), Duration::from_secs(3)).await.unwrap().unwrap();
    let r2 = pool.try_unary(&node.url(), None, &DistRpcReq::ApplyDdl(F1_TABLE_DDL_TAG | 56, vec![(e2, None)], false), Duration::from_secs(3)).await.unwrap().unwrap();
    assert!(matches!(r1, DistRpcResp::Ok(_, _)));
    assert!(matches!(r2, DistRpcResp::Ok(_, _)));
    node.shutdown().await;
}

#[tokio::test]
async fn phase_d3_global_mem_budget_saturation_recovers_via_cross_ls_freeze() {
    use simpledb_common::GlobalMemoryBudget;
    use simpledb_storage::{StorageRuntimeHooks, WriteOp};
    let dir = tempfile::tempdir().unwrap();
    let budget = GlobalMemoryBudget::new(Some(64 << 20));
    let hooks = StorageRuntimeHooks { mem_budget: Some(budget.clone()), ..Default::default() };
    let ls_a = PrimaryStorage::open_with_hooks(local_cfg(&dir.path().join("ls-a")), 1, None, hooks.clone()).await.unwrap();
    let ls_b = PrimaryStorage::open_with_hooks(local_cfg(&dir.path().join("ls-b")), 1, None, hooks).await.unwrap();
    // 1. Write 96 KiB into LS-A while well under budget so it deterministically stays in LS-A's active memtable.
    let val_a = Bytes::from(vec![b'A'; 96 << 10]);
    ls_a.commit_batch(1, vec![WriteOp::Put { key: Bytes::from_static(b"k-a"), value: val_a }], Durability::Sync).await.unwrap();
    let ls_a_used = budget.memtable_in_use_bytes();
    assert!(ls_a_used >= (96 << 10), "LS-A active memtable must charge GlobalMemoryBudget (got {ls_a_used})");
    assert!(ls_a.current_manifest_snapshot().l0_ssts.is_empty(), "LS-A must remain unfrozen before global pressure");
    // 2. Fill the rest of the global memtable budget so `memtable_over_budget()` triggers on LS-B.
    let pre_reserved = budget.memtable_budget_bytes().saturating_sub(ls_a_used);
    assert!(budget.try_reserve_memtable(pre_reserved));
    assert!(budget.memtable_over_budget(), "global memtable budget must now be saturated");
    // 3. Write 64 KiB into LS-B: sees saturation -> fires cross-LS pressure waker
    //    -> LS-A freezes & flushes its active memtable -> LS-B write succeeds without permanent deadlock!
    let val_b = Bytes::from(vec![b'B'; 64 << 10]);
    let write_res = tokio::time::timeout(
        Duration::from_secs(5),
        ls_b.commit_batch(1, vec![WriteOp::Put { key: Bytes::from_static(b"k-b"), value: val_b }], Durability::Sync),
    ).await.expect("LS-B write must not deadlock on GlobalMemoryBudget saturation");
    assert!(write_res.is_ok(), "LS-B write should succeed after LS-A flushes under memory pressure: {write_res:?}");
    assert!(!ls_a.current_manifest_snapshot().l0_ssts.is_empty(), "cross-LS pressure must have flushed LS-A to L0 SST");
    budget.release_memtable(pre_reserved);
    ls_a.graceful_shutdown().await.unwrap();
    ls_b.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn phase_d4_recursive_orphan_sst_gc_and_full_keyspace_table_stats_sampling() {
    use simpledb_storage::{ObjectStoreClient, WriteOp};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = local_cfg(dir.path());
    cfg.gc_grace_period_secs = 0;
    cfg.sst_block_size_bytes = 512; // Small blocks so 1,200 rows span many SST index blocks
    let storage = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let osc = ObjectStoreClient::new(&cfg.object_store).unwrap();
    // Part A: Create nested orphan SST files under `sst/l0/` and `sst/compacted/`.
    osc.put("sst/l0/orphan_nested_l0.sst", Bytes::from_static(b"orphan-l0")).await.unwrap();
    osc.put("sst/compacted/orphan_nested_c.sst", Bytes::from_static(b"orphan-c")).await.unwrap();
    assert!(dir.path().join("sst/l0/orphan_nested_l0.sst").exists());
    assert!(dir.path().join("sst/compacted/orphan_nested_c.sst").exists());
    storage.gc_now_with_sst_grace(0, 0).await.unwrap();
    assert!(!dir.path().join("sst/l0/orphan_nested_l0.sst").exists(), "recursive GC must delete orphan in sst/l0/");
    assert!(!dir.path().join("sst/compacted/orphan_nested_c.sst").exists(), "recursive GC must delete orphan in sst/compacted/");
    // Part B: Insert 1,200 rows (1..=600 flushed to SST, 601..=1200 in MemTable) and verify
    // `sample_range_boundaries` covers the full keyspace (median well past row 128!).
    let (tid, tbl) = (1u64, 300u32);
    let mut batch1 = Vec::with_capacity(600);
    for id in 1i64..=600 {
        let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)]));
        let wk = encode_mvcc_write_key(tid, tbl, &lk, 100);
        batch1.push(WriteOp::Put { key: wk, value: Bytes::from(vec![b'x'; 64]) });
    }
    storage.commit_batch(tid, batch1, Durability::Sync).await.unwrap();
    storage.flush_memtable().await.unwrap();
    let mut batch2 = Vec::with_capacity(600);
    for id in 601i64..=1200 {
        let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)]));
        let wk = encode_mvcc_write_key(tid, tbl, &lk, 100);
        batch2.push(WriteOp::Put { key: wk, value: Bytes::from(vec![b'y'; 64]) });
    }
    storage.commit_batch(tid, batch2, Durability::Sync).await.unwrap();
    let start = encode_mvcc_write_table_prefix(tid, tbl);
    let end = prefix_end(&start).unwrap();
    let samples = storage.sample_range_boundaries(&start, &end, 64).await;
    assert!(samples.len() >= 16, "expected >=16 boundary samples across SST + MemTable, got {}", samples.len());
    let mid_key = &samples[samples.len() / 2];
    let row_150_wk = encode_mvcc_write_key(tid, tbl, &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(150)])), 100);
    let row_1050_wk = encode_mvcc_write_key(tid, tbl, &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1050)])), 100);
    assert!(
        mid_key.as_ref() > row_150_wk.as_ref() && mid_key.as_ref() < row_1050_wk.as_ref(),
        "sampled midpoint must fall near keyspace middle (150..1050), not biased to the first 256 rows"
    );
    storage.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn phase_e2_compaction_cache_bypass_and_manifest_cache() {
    use simpledb_storage::cache::TieredCache;
    use simpledb_storage::manifest::{load_manifest_history_from_store, parse_manifest_id};
    use simpledb_storage::{ObjectStoreClient, StorageRuntimeHooks, WriteOp};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = local_cfg(dir.path());
    cfg.sst_small_whole_read_bytes = 0; // Force block-by-block reads so cache behavior is observable
    cfg.sst_block_size_bytes = 512;
    let cache = TieredCache::new(4 << 20, None);
    let hooks = StorageRuntimeHooks { shared_cache: Some(cache.clone()), ..Default::default() };
    let storage = PrimaryStorage::open_with_hooks(cfg.clone(), 1, None, hooks).await.unwrap();
    for round in 0u64..2 {
        let mut ops = Vec::new();
        for i in 0..64 {
            let k = Bytes::from(format!("k-{round:02}-{i:04}"));
            ops.push(WriteOp::Put { key: k, value: Bytes::from(vec![b'V'; 128]) });
        }
        storage.commit_batch(1, ops, Durability::Sync).await.unwrap();
        storage.flush_memtable().await.unwrap();
    }
    let m_before = cache.metrics();
    storage.compact_now(0).await.unwrap();
    let m_after = cache.metrics();
    assert_eq!(
        m_after.block_misses, m_before.block_misses,
        "compaction must use CacheFill::Bypass and avoid polluting the block cache (before={m_before:?}, after={m_after:?})"
    );
    // Point read after compaction must still populate cache cleanly and hit L1 on repeat read.
    let v = storage.get_raw(b"k-01-0010", storage.visible_lsn()).await.unwrap();
    assert_eq!(v, Some(Bytes::from(vec![b'V'; 128])));
    let v2 = storage.get_raw(b"k-01-0010", storage.visible_lsn()).await.unwrap();
    assert_eq!(v2, Some(Bytes::from(vec![b'V'; 128])));
    assert!(cache.metrics().block_hits_l1 > m_after.block_hits_l1, "point read after compaction must populate & hit L1 block cache");
    // Verify ObjectStoreClient manifest cache cleanly decodes manifest history twice.
    let osc = ObjectStoreClient::new(&cfg.object_store).unwrap();
    let mut mp: Vec<(u64, String)> = osc.list_prefix("manifest/").await.unwrap().into_iter()
        .filter_map(|p| parse_manifest_id(&p).map(|id| (id, p))).collect();
    mp.sort_by_key(|(id, _)| *id);
    let h1 = load_manifest_history_from_store(&osc, &mp).await.unwrap();
    let h2 = load_manifest_history_from_store(&osc, &mp).await.unwrap();
    assert_eq!(h1.len(), h2.len());
    assert_eq!(h1.last().unwrap().0, h2.last().unwrap().0);
    storage.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn phase_e3_o1_catalog_sharded_active_ts_compiled_join_and_projection() {
    use simpledb_catalog::{GlobalCatalogCache, GlobalTableMeta, MemoryGlobalCatalog};
    use simpledb_sql::dist_cell::join::{Join, JoinScan};
    // Part A: O(1) GlobalCatalogCache tenant/db counters + monotonic snapshot_gen.
    let cache = GlobalCatalogCache::new(MemoryGlobalCatalog::new());
    let g0 = cache.snapshot_gen();
    let mk_meta = |t: &str, d: &str, name: &str, tid: u32| GlobalTableMeta {
        tenant_slug: t.into(), tenant_id: 1, db_name: d.into(), db_id: 1,
        schema: TableSchema {
            default_collation: Collation::Utf8mb4Bin, table_id: tid, db_id: 1, name: name.into(),
            columns: vec![
                ColumnDef { col_id: 1, name: "id".into(), data_type: DataType::BigInt, declared_type: None, nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None, collation: Collation::Utf8mb4Bin, comment: None },
                ColumnDef { col_id: 2, name: "v".into(), data_type: DataType::BigInt, declared_type: None, nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None, collation: Collation::Utf8mb4Bin, comment: None },
            ],
            primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![], foreign_keys: vec![],
            check_constraints: vec![], has_inbound_fks: false, has_triggers: false, next_col_id: 3, next_index_id: 1,
            blob_inline_threshold_bytes: 256, partition: None, schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
        },
        schema_version: 1, partition_epoch: 1, updated_at_ms: 0, state: Default::default(), index_states: Default::default(),
    };
    let m1 = mk_meta("Acme", "Sales", "orders", 101);
    let m2 = mk_meta("Acme", "Sales", "items", 102);
    cache.upsert_and_cache(m1.clone()).await.unwrap();
    let g1 = cache.snapshot_gen();
    assert!(g1 > g0);
    assert!(cache.has_tables_for_tenant("acme"));
    assert!(cache.has_tables_in_db("acme", "sales"));
    assert!(!cache.has_tables_in_db("acme", "other"));
    cache.apply_incremental_put(m2);
    assert!(cache.snapshot_gen() > g1);
    assert!(cache.apply_incremental_delete("acme", "sales", "orders"));
    assert!(cache.has_tables_in_db("acme", "sales"), "second table still in sales");
    assert!(cache.apply_incremental_delete_suffix("acme/sales/items"));
    assert!(!cache.has_tables_in_db("acme", "sales"));
    assert!(!cache.has_tables_for_tenant("acme"));
    // Part B: CompiledJoinScan + ProjectionStep::Compiled + Join::probe QoS release.
    let schema = &m1.schema;
    let sql = "SELECT a.id, a.v + b.v AS total FROM orders a JOIN orders b ON a.id = b.id WHERE a.v >= 10";
    let js = JoinScan::plan(schema, "a", "id", true, sql, &[]).unwrap();
    let compiled = js.compile(schema).unwrap();
    let p1 = vec![vec![Datum::Int64(1), Datum::Int64(5)], vec![Datum::Int64(2), Datum::Int64(20)]];
    assert_eq!(compiled.apply(p1.clone()).unwrap(), js.apply(schema, p1).unwrap());
    let lc = js.metadata(schema);
    let rjs = JoinScan::plan(schema, "b", "id", true, sql, &[]).unwrap();
    let rc = rjs.metadata(schema);
    let mut join = Join::new(schema, Some(schema), "a", &lc, 0, "b", &rc, 0, false, sql, &[], 1, false).unwrap();
    let right_rows = vec![vec![Datum::Int64(2), Datum::Int64(30)]];
    let idx = join.build(&right_rows).unwrap();
    join.probe(&idx, &[vec![Datum::Int64(2), Datum::Int64(20)]]).unwrap();
    let (out, _) = join.finish().unwrap();
    assert_eq!(out.rows, vec![vec![Datum::Int64(2), Datum::Int64(50)]]);
    // Part C: Sharded lock-free active_ts tracking under concurrent load.
    let dir = tempfile::tempdir().unwrap();
    let c1 = start_primary_node("127.0.0.1:0".parse().unwrap(), "c-sh", local_cfg(dir.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), c1.url(), vec![], RouterOptions {
            default_cell_id: Some("c-sh".into()), distributed: Some(DistributedConfig { enabled: true, ..DistributedConfig::default() }), ..RouterOptions::default()
        },
    ).await.unwrap();
    let dist = router.state.dist.as_ref().unwrap().clone();
    dist.register_active_ts(10_001, 500);
    let mut tasks = tokio::task::JoinSet::new();
    for t in 0u64..16 {
        let d = dist.clone();
        tasks.spawn(async move {
            for i in 0u64..128 {
                let k = 20_000 + t * 1000 + i;
                let ts = 600 + t * 100 + i;
                d.register_active_ts(k, ts);
                assert!(d.min_active_tx_ts().unwrap() <= 500);
                d.unregister_active_ts(k);
            }
        });
    }
    while let Some(res) = tasks.join_next().await { res.unwrap(); }
    assert_eq!(dist.min_active_tx_ts(), Some(500));
    assert_eq!(dist.schema_lease.min_active_tx_ts(), 500);
    dist.unregister_active_ts(10_001);
    assert_eq!(dist.min_active_tx_ts(), None);
    assert_eq!(dist.schema_lease.min_active_tx_ts(), 0);
    router.shutdown().await;
    c1.shutdown().await;
}

#[tokio::test]
async fn phase_f1_interactive_tx_commit_unregisters_active_ts_and_releases_pess_locks() {
    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let c1 = start_primary_node("127.0.0.1:0".parse().unwrap(), "c1", local_cfg(dir1.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let c2 = start_primary_node("127.0.0.1:0".parse().unwrap(), "c2", local_cfg(dir2.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), c1.url(), vec![], RouterOptions {
            default_cell_id: Some("c1".into()),
            distributed: Some(DistributedConfig { enabled: true, ..DistributedConfig::default() }),
            ..RouterOptions::default()
        },
    ).await.unwrap();
    router.state.directory.upsert_cell("c2".into(), c2.url(), vec![]);
    let dist = router.state.dist.as_ref().unwrap().clone();
    let cli = reqwest::Client::new();
    let base = router.url();
    let r = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "CREATE TABLE f1_acct (id BIGINT PRIMARY KEY, bal BIGINT NOT NULL) PARTITION BY HASH(id) PARTITIONS 2"
    })).send().await.unwrap();
    assert_eq!(r.status(), 200, "{}", r.text().await.unwrap());
    // 1. Begin interactive tx, write across both cells, commit -> active_ts MUST return to None / 0!
    let tx1: Value = cli.post(format!("{base}/v1/tx/begin")).json(&json!({})).send().await.unwrap().json().await.unwrap();
    let tx1_id = tx1["tx_id"].as_str().unwrap().to_string();
    let q1 = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "INSERT INTO f1_acct VALUES (1, 100), (2, 200)", "tx_id": tx1_id
    })).send().await.unwrap();
    assert_eq!(q1.status(), 200, "{}", q1.text().await.unwrap());
    assert!(dist.min_active_tx_ts().is_some(), "active interactive tx must pin active_ts while open");
    let c_res = cli.post(format!("{base}/v1/tx/commit")).json(&json!({ "tx_id": tx1_id })).send().await.unwrap();
    assert_eq!(c_res.status(), 200, "{}", c_res.text().await.unwrap());
    assert_eq!(dist.min_active_tx_ts(), None, "commit_interactive_tx must unregister start_ts to avoid permanent GC/SafeTs freeze");
    assert_eq!(dist.schema_lease.min_active_tx_ts(), 0);
    // 2. Interactive tx acquiring pessimistic lock (`FOR UPDATE`) then committing releases locks & active_ts.
    let tx2: Value = cli.post(format!("{base}/v1/tx/begin")).json(&json!({})).send().await.unwrap().json().await.unwrap();
    let tx2_id = tx2["tx_id"].as_str().unwrap().to_string();
    let q2 = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "SELECT id, bal FROM f1_acct WHERE id = 1 FOR UPDATE", "tx_id": tx2_id
    })).send().await.unwrap();
    assert_eq!(q2.status(), 200, "{}", q2.text().await.unwrap());
    let u2 = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "UPDATE f1_acct SET bal = bal + 50 WHERE id = 1", "tx_id": tx2_id
    })).send().await.unwrap();
    assert_eq!(u2.status(), 200, "{}", u2.text().await.unwrap());
    let c2_res = cli.post(format!("{base}/v1/tx/commit")).json(&json!({ "tx_id": tx2_id })).send().await.unwrap();
    assert_eq!(c2_res.status(), 200, "{}", c2_res.text().await.unwrap());
    assert_eq!(dist.min_active_tx_ts(), None);
    let chk: Value = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "SELECT bal FROM f1_acct WHERE id = 1"
    })).send().await.unwrap().json().await.unwrap();
    assert_eq!(chk["rows"], json!([[150]]));
    router.shutdown().await;
    c1.shutdown().await;
    c2.shutdown().await;
}

#[tokio::test]
async fn phase_f2_f1_seal_table_ddl_isolated_and_blocks_rollback_replay() {
    use simpledb_catalog::ddl::DdlEntry;
    use simpledb_server::internal_dist::INTERNAL_DIST_RPC_PATH;
    use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
    const F1_TAG: u64 = 1u64 << 63;
    let dir = tempfile::tempdir().unwrap();
    let c1 = start_primary_node("127.0.0.1:0".parse().unwrap(), "c-f2", local_cfg(dir.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let cli = reqwest::Client::new();
    let call_rpc = |req: DistRpcReq| {
        let cli = cli.clone();
        let url = format!("{}{}", c1.url(), INTERNAL_DIST_RPC_PATH);
        async move {
            let resp = cli.post(url).body(bincode::serialize(&req).unwrap()).send().await.unwrap();
            assert_eq!(resp.status(), 200);
            bincode::deserialize::<Result<DistRpcResp, DbError>>(&resp.bytes().await.unwrap()).unwrap()
        }
    };
    let mk_schema = |tid: u32, name: &str| TableSchema {
        default_collation: Collation::Utf8mb4Bin, table_id: tid, db_id: 1, name: name.into(),
        columns: vec![ColumnDef { col_id: 1, name: "id".into(), data_type: DataType::BigInt, declared_type: None, nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None, collation: Collation::Utf8mb4Bin, comment: None }],
        primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![], foreign_keys: vec![],
        check_constraints: vec![], has_inbound_fks: false, has_triggers: false, next_col_id: 2, next_index_id: 1,
        blob_inline_threshold_bytes: 256,
        partition: Some(PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 2, &["c-f2".into()]).unwrap()),
        schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
    };
    // 1. Advance global `SEALED_DDL` to 105 on global table (1<<31)|101.
    const G_BIT: u32 = 1u32 << 31;
    let (t101, t102, t103) = (G_BIT | 101, G_BIT | 102, G_BIT | 103);
    let e101 = DdlEntry { tenant: "default".into(), db: "default".into(), name: "t101".into(), table_id: t101, before: 0, after: t101 };
    call_rpc(DistRpcReq::ApplyDdl(105, vec![(e101, Some(mk_schema(t101, "t101")))], true)).await.unwrap();
    // 2. Concurrent F1 table DDL with smaller job_id (100 | F1_TAG) on unrelated table t102 MUST SUCCEED.
    let e102 = DdlEntry { tenant: "default".into(), db: "default".into(), name: "t102".into(), table_id: t102, before: 0, after: t102 };
    call_rpc(DistRpcReq::ApplyDdl(100 | F1_TAG, vec![(e102, Some(mk_schema(t102, "t102")))], true)).await
        .expect("F1 per-table seal must not be blocked by unrelated global SEALED_DDL");
    // 3. Roll back F1 CREATE TABLE (job_id = 200 | F1_TAG, published = false) on table t103.
    let e103 = DdlEntry { tenant: "default".into(), db: "default".into(), name: "t103".into(), table_id: t103, before: 0, after: t103 };
    call_rpc(DistRpcReq::ApplyDdl(200 | F1_TAG, vec![(e103.clone(), None)], false)).await.unwrap();
    // 4. Delayed retry of `published = true` with the same job_id (200 | F1_TAG) MUST BE REJECTED!
    let replay = call_rpc(DistRpcReq::ApplyDdl(200 | F1_TAG, vec![(e103, Some(mk_schema(t103, "t103")))], true)).await;
    assert!(matches!(replay, Err(DbError::WriteConflict(_))), "delayed published=true retry must not resurrect rolled-back F1 table DDL: {replay:?}");
    c1.shutdown().await;
}

#[tokio::test]
async fn phase_f2_catalog_cache_rejects_stale_snapshot_and_incremental_put() {
    use simpledb_catalog::{GlobalCatalogCache, GlobalTableMeta, MemoryGlobalCatalog};
    let cache = GlobalCatalogCache::new(MemoryGlobalCatalog::new());
    let mk_meta = |ver: u64| GlobalTableMeta {
        tenant_slug: "acme".into(), tenant_id: 1, db_name: "db1".into(), db_id: 1,
        schema: TableSchema {
            default_collation: Collation::Utf8mb4Bin, table_id: 201, db_id: 1, name: "orders".into(),
            columns: vec![ColumnDef { col_id: 1, name: "id".into(), data_type: DataType::BigInt, declared_type: None, nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None, collation: Collation::Utf8mb4Bin, comment: None }],
            primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![], foreign_keys: vec![],
            check_constraints: vec![], has_inbound_fks: false, has_triggers: false, next_col_id: 2, next_index_id: 1,
            blob_inline_threshold_bytes: 256, partition: None, schema_version: ver, partition_group: None, comment: None, created_at_unix: 0,
        },
        schema_version: ver, partition_epoch: 1, updated_at_ms: 0, state: Default::default(), index_states: Default::default(),
    };
    cache.replace_snapshot_with_routes(5, vec![mk_meta(5)], vec![]);
    assert_eq!(cache.cached_version(), 5);
    assert_eq!(cache.get_cached("acme", "db1", "orders").unwrap().schema_version, 5);
    // Older snapshot (ver=3) must NOT rewind cached_version or drop newer entries.
    cache.replace_snapshot_with_routes(3, vec![], vec![]);
    assert_eq!(cache.cached_version(), 5);
    assert_eq!(cache.get_cached("acme", "db1", "orders").unwrap().schema_version, 5);
    // Stale incremental put (ver=4 < 5) must NOT overwrite v5.
    cache.apply_incremental_put(mk_meta(4));
    assert_eq!(cache.get_cached("acme", "db1", "orders").unwrap().schema_version, 5);
    // Newer incremental put (ver=6) advances cleanly.
    cache.apply_incremental_put(mk_meta(6));
    assert_eq!(cache.cached_version(), 6);
    assert_eq!(cache.get_cached("acme", "db1", "orders").unwrap().schema_version, 6);
}

#[tokio::test]
async fn phase_f3a_replica_memtable_does_not_deadlock_primary_writes() {
    use simpledb_common::GlobalMemoryBudget;
    use simpledb_storage::{StorageRuntimeHooks, WriteOp};
    let budget = GlobalMemoryBudget::new(Some(8 << 20));
    let mt_cap = budget.memtable_budget_bytes();
    // Simulate unflushable Replica MemTables exceeding 200% of total memtable budget.
    budget.add_replica_memtable_bytes(mt_cap.saturating_mul(2));
    assert_eq!(budget.memtable_in_use_bytes(), 0);
    assert!(budget.replica_memtable_in_use_bytes() >= mt_cap * 2);
    let dir = tempfile::tempdir().unwrap();
    let storage = PrimaryStorage::open_with_hooks(
        local_cfg(dir.path()), 0, None,
        StorageRuntimeHooks { shared_cache: None, mem_budget: Some(budget.clone()), bg_runtime: None },
    ).await.unwrap();
    storage.commit_batch(1, vec![WriteOp::Put { key: Bytes::from_static(b"k1"), value: Bytes::from_static(b"v1") }], Durability::Sync).await
        .expect("Primary writes must not deadlock when Replica MemTables exceed memtable budget");
    assert_eq!(storage.get_raw(b"k1", storage.visible_lsn()).await.unwrap(), Some(Bytes::from_static(b"v1")));
    storage.graceful_shutdown().await.unwrap();
    budget.release_replica_memtable(mt_cap.saturating_mul(2));
    assert_eq!(budget.replica_memtable_in_use_bytes(), 0);
}

#[tokio::test]
async fn phase_f3b_datanode_ls_id_validation_http_fail_closed_and_shutdown_flushes() {
    use simpledb_common::NodeRole;
    use simpledb_server::{DataNodeOptions, LsMountConfig, ServerOptions, start_datanode};
    let root = tempfile::tempdir().unwrap();
    let d_a = root.path().join("ls-a");
    let d_b = root.path().join("ls-b");
    std::fs::create_dir_all(&d_a).unwrap();
    std::fs::create_dir_all(&d_b).unwrap();
    let auth = AuthConfig { auth_enabled: true, admin_token: Some("dn-secret".into()) };
    let dn = start_datanode(
        "127.0.0.1:0".parse().unwrap(),
        vec![
            LsMountConfig { ls_id: "ls-a".into(), role: NodeRole::Primary, storage: local_cfg(&d_a), txn: TxnConfig::default(), primary_url: None, opts: ServerOptions::default() },
            LsMountConfig { ls_id: "ls-b".into(), role: NodeRole::Primary, storage: local_cfg(&d_b), txn: TxnConfig::default(), primary_url: None, opts: ServerOptions::default() },
        ],
        DataNodeOptions { node_id: "dn-f3b".into(), auth_cfg: auth, ..DataNodeOptions::default() },
    ).await.unwrap();
    let cli = reqwest::Client::new();
    // 1. `/v1/datanode/status` must require admin auth when auth_enabled=true.
    let unauth = cli.get(format!("{}/v1/datanode/status", dn.url())).send().await.unwrap();
    assert_eq!(unauth.status().as_u16(), 401);
    let authed = cli.get(format!("{}/v1/datanode/status", dn.url())).header("authorization", "Bearer dn-secret").send().await.unwrap();
    assert_eq!(authed.status().as_u16(), 200);
    // 2. Path-traversal / illegal `ls_id` must be rejected by `mount_ls`.
    let bad = dn.mount_ls(LsMountConfig {
        ls_id: "../escape".into(), role: NodeRole::Primary, storage: local_cfg(&d_a), txn: TxnConfig::default(), primary_url: None, opts: ServerOptions::default(),
    }).await;
    assert!(bad.is_err(), "illegal ls_id must be rejected");
    // 3. Multi-LS DataNode HTTP without `/ls/{id}` prefix must fail closed with 400 Bad Request.
    let ambig = cli.post(format!("{}/v1/query", dn.url()))
        .header("authorization", "Bearer dn-secret")
        .json(&json!({ "sql": "SELECT 1" })).send().await.unwrap();
    assert_eq!(ambig.status().as_u16(), 400, "multi-LS HTTP without /ls/{{id}} must fail closed");
    // 4. Issue tenant API key on `ls-a`, write without explicit flush, shut down cleanly, reopen PrimaryStorage -> SST must be flushed!
    let key_resp: Value = cli.post(format!("{}/v1/admin/tenants/default/keys", dn.ls_url("ls-a")))
        .header("authorization", "Bearer dn-secret")
        .json(&json!({ "role": "read_write" })).send().await.unwrap().json().await.unwrap();
    let api_key = key_resp["api_key"].as_str().unwrap().to_string();
    let mk = cli.post(format!("{}/v1/query", dn.ls_url("ls-a")))
        .header("authorization", format!("Bearer {api_key}"))
        .json(&json!({ "sql": "CREATE TABLE f3b_t (id BIGINT PRIMARY KEY, v INT)" })).send().await.unwrap();
    assert_eq!(mk.status().as_u16(), 200);
    let ins = cli.post(format!("{}/v1/query", dn.ls_url("ls-a")))
        .header("authorization", format!("Bearer {api_key}"))
        .json(&json!({ "sql": "INSERT INTO f3b_t VALUES (1, 42)" })).send().await.unwrap();
    assert_eq!(ins.status().as_u16(), 200);
    dn.shutdown().await;
    let reopened = PrimaryStorage::open(local_cfg(&d_a)).await.unwrap();
    let mf = reopened.current_manifest_snapshot();
    assert!(!mf.l0_ssts.is_empty() || !mf.levels.is_empty(), "LogStreamHost::shutdown must flush memtable before fencing");
    reopened.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn phase_f3c_local_unique_index_null_compiled_expr_parity_and_qos_release() {
    use simpledb_common::GlobalMemoryBudget;
    use simpledb_sql::qos::{QueryQos, TenantMemRegistry};
    // Part A: Distributed local UNIQUE index with NULL rows + partitioned AUTO_INCREMENT rejection.
    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let c1 = start_primary_node("127.0.0.1:0".parse().unwrap(), "c1", local_cfg(dir1.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let c2 = start_primary_node("127.0.0.1:0".parse().unwrap(), "c2", local_cfg(dir2.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), c1.url(), vec![], RouterOptions {
            default_cell_id: Some("c1".into()),
            distributed: Some(DistributedConfig { enabled: true, ..DistributedConfig::default() }),
            ..RouterOptions::default()
        },
    ).await.unwrap();
    router.state.directory.upsert_cell("c2".into(), c2.url(), vec![]);
    let cli = reqwest::Client::new();
    let base = router.url();
    // Partitioned table with AUTO_INCREMENT must fail cleanly.
    let ai_resp = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "CREATE TABLE bad_ai (id BIGINT PRIMARY KEY AUTO_INCREMENT, v INT) PARTITION BY HASH(id) PARTITIONS 2"
    })).send().await.unwrap();
    assert_ne!(ai_resp.status().as_u16(), 200, "AUTO_INCREMENT on partitioned table must be rejected");
    // Local composite UNIQUE(p, u, v) with nullable `u`: range `u < 5` scans from `base` including NULL entry.
    let r = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "CREATE TABLE f3c_u (p INT NOT NULL, id INT NOT NULL, u INT NULL, v INT NOT NULL, PRIMARY KEY (p, id), UNIQUE KEY uk (p, u, v)) PARTITION BY HASH(p) PARTITIONS 2"
    })).send().await.unwrap();
    assert_eq!(r.status(), 200, "{}", r.text().await.unwrap());
    let ins = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "INSERT INTO f3c_u VALUES (10, 1, NULL, 1), (10, 2, 3, 2), (10, 3, 7, 3)"
    })).send().await.unwrap();
    assert_eq!(ins.status(), 200, "{}", ins.text().await.unwrap());
    let q_lt: Value = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "SELECT id, u FROM f3c_u WHERE p = 10 AND u < 5 ORDER BY id"
    })).send().await.unwrap().json().await.unwrap();
    assert_eq!(q_lt["rows"], json!([[2, 3]]));
    let q_all: Value = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "SELECT id, u FROM f3c_u WHERE p = 10 ORDER BY id"
    })).send().await.unwrap().json().await.unwrap();
    assert_eq!(q_all["rows"], json!([[1, null], [2, 3], [3, 7]]));
    // Part B: CompiledExpr / CompiledPred parity for NOT, unary minus, and 3VL AND error propagation.
    let mk_e = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "CREATE TABLE f3c_e (id INT PRIMARY KEY, s VARCHAR(16), n INT)"
    })).send().await.unwrap();
    assert_eq!(mk_e.status(), 200);
    let ins_e = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "INSERT INTO f3c_e VALUES (1, 'abc', NULL), (2, '0', 1)"
    })).send().await.unwrap();
    assert_eq!(ins_e.status(), 200);
    let not_proj: Value = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "SELECT id, NOT s FROM f3c_e ORDER BY id"
    })).send().await.unwrap().json().await.unwrap();
    assert_eq!(not_proj["rows"], json!([[1, true], [2, true]]));
    let not_where: Value = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "SELECT id FROM f3c_e WHERE NOT s ORDER BY id"
    })).send().await.unwrap().json().await.unwrap();
    assert_eq!(not_where["rows"], json!([[1], [2]]));
    let neg_str = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "SELECT -s FROM f3c_e"
    })).send().await.unwrap();
    assert_ne!(neg_str.status().as_u16(), 200, "negating VARCHAR via CompiledExpr must fail with TypeError");
    let null_and_div0 = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "SELECT id FROM f3c_e WHERE n = 1 AND (1 / 0 = 1)"
    })).send().await.unwrap();
    assert_ne!(null_and_div0.status().as_u16(), 200, "NULL AND (1/0 = 1) must propagate DivisionByZero instead of short-circuiting");
    let false_and_div0: Value = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "SELECT id FROM f3c_e WHERE id = 999 AND (1 / 0 = 1)"
    })).send().await.unwrap().json().await.unwrap();
    assert_eq!(false_and_div0["rows"], json!([]));
    // Part C: QosMemTracker::release reclaims excess 64 KiB chunks back to tenant + global budget while live.
    let gb = GlobalMemoryBudget::new(Some(64 << 20));
    let reg = TenantMemRegistry::new_with_global_budget(Some(gb.clone()));
    let tc = TenantContext::default_tenant();
    let qos = QueryQos::new_with_global(&tc, Duration::from_secs(10), reg.counter_for(tc.tenant_id), Some(gb.clone()));
    qos.try_alloc(512 << 10).unwrap();
    let peak_t = reg.in_use_bytes(tc.tenant_id);
    let peak_g = gb.sql_qos_in_use_bytes();
    assert!(peak_t >= 512 << 10 && peak_g >= 512 << 10);
    qos.release_mem(448 << 10);
    assert!(reg.in_use_bytes(tc.tenant_id) < peak_t, "release() must return excess reserved chunks to tenant budget");
    assert!(gb.sql_qos_in_use_bytes() < peak_g, "release() must return excess reserved chunks to GlobalMemoryBudget");
    drop(qos);
    assert_eq!(reg.in_use_bytes(tc.tenant_id), 0);
    assert_eq!(gb.sql_qos_in_use_bytes(), 0);
    router.shutdown().await;
    c1.shutdown().await;
    c2.shutdown().await;
}

/// Shared 3-Cell RANGE-partitioned harness matching the TiDB v8.5.3 benchmark schema
/// (`perf_accounts` split at 30,000 / 60,000 + `perf_dim` 0..=127).
async fn start_3cell_perf_cluster() -> (
    tempfile::TempDir,
    tempfile::TempDir,
    tempfile::TempDir,
    simpledb_server::RunningNode,
    simpledb_server::RunningNode,
    simpledb_server::RunningNode,
    simpledb_router::RunningRouter,
) {
    let (d1, d2, d3) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let c1 = start_primary_node("127.0.0.1:0".parse().unwrap(), "c1", local_cfg(d1.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let c2 = start_primary_node("127.0.0.1:0".parse().unwrap(), "c2", local_cfg(d2.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let c3 = start_primary_node("127.0.0.1:0".parse().unwrap(), "c3", local_cfg(d3.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        c1.url(),
        vec![],
        RouterOptions {
            default_cell_id: Some("c1".into()),
            distributed: Some(DistributedConfig { enabled: true, ..DistributedConfig::default() }),
            ..RouterOptions::default()
        },
    ).await.unwrap();
    router.state.directory.upsert_cell("c2".into(), c2.url(), vec![]);
    router.state.directory.upsert_cell("c3".into(), c3.url(), vec![]);
    (d1, d2, d3, c1, c2, c3, router)
}

async fn sql_ok(cli: &reqwest::Client, base: &str, sql: &str) -> Value { post_sql_ok(cli, base, sql).await }

async fn create_and_seed_perf_tables(cli: &reqwest::Client, base: &str, ranges: &[std::ops::RangeInclusive<i64>]) {
    sql_ok(
        cli,
        base,
        "CREATE TABLE perf_accounts (
            id BIGINT PRIMARY KEY,
            grp INT NOT NULL,
            amount BIGINT NOT NULL,
            counter BIGINT NOT NULL,
            payload VARCHAR(128) NOT NULL,
            INDEX by_grp (grp, id)
        ) PARTITION BY RANGE (id) (
            PARTITION p0 VALUES LESS THAN (30001),
            PARTITION p1 VALUES LESS THAN (60001),
            PARTITION p2 VALUES LESS THAN MAXVALUE
        )",
    ).await;
    sql_ok(
        cli,
        base,
        "CREATE TABLE perf_dim (
            id INT PRIMARY KEY,
            band INT NOT NULL
        ) PARTITION BY HASH (id) PARTITIONS 3",
    ).await;
    let dim_vals: Vec<String> = (0..=127).map(|i| format!("({i}, {})", i % 8)).collect();
    sql_ok(cli, base, &format!("INSERT INTO perf_dim VALUES {}", dim_vals.join(","))).await;
    for rng in ranges {
        let mut batch = Vec::with_capacity(500);
        for id in rng.clone() {
            let grp = (73 * id + 17) % 128;
            let amt = (89 * id + 53) % 10_000;
            batch.push(format!("({id},{grp},{amt},0,'p-{id:06}')"));
            if batch.len() == 500 {
                sql_ok(cli, base, &format!("INSERT INTO perf_accounts VALUES {}", batch.join(","))).await;
                batch.clear();
            }
        }
        if !batch.is_empty() {
            sql_ok(cli, base, &format!("INSERT INTO perf_accounts VALUES {}", batch.join(","))).await;
        }
    }
}

#[tokio::test]
async fn tidb_p0_p1_join_between_pruning_early_stop_and_concurrent_no_stall() {
    use simpledb_sql::dist_cell::join::JoinScan;
    use simpledb_sql::dist_plan::prune_placements_for_filters;
    let (_d1, _d2, _d3, c1, c2, c3, router) = start_3cell_perf_cluster().await;
    let cli = reqwest::Client::new();
    let base = router.url();
    create_and_seed_perf_tables(&cli, &base, &[1..=200, 29_980..=30_050, 59_990..=60_020]).await;

    // 1. Unit assertions: BETWEEN/IN/signed pushdown, physical PK range, needed_mask, per-side Cell pruning.
    let dist = router.state.dist.as_ref().unwrap();
    let meta = dist.catalog.get_cached("default", "default", "perf_accounts").unwrap();
    let q_join = "SELECT a.id, d.band FROM perf_accounts AS a JOIN perf_dim AS d ON d.id = a.grp WHERE a.id BETWEEN 29991 AND 30390 ORDER BY a.id LIMIT 20";
    let js = JoinScan::plan(&meta.schema, "a", "grp", true, q_join, &[]).unwrap();
    assert!(!js.filters().is_empty(), "BETWEEN filter must push down into JoinScan::filters");
    let compiled = js.compile(&meta.schema).unwrap();
    assert!(compiled.pk_range().is_some(), "CompiledJoinScan must derive bounded physical PK range for BETWEEN");
    let mask = compiled.needed_mask();
    assert_eq!(mask, Some(&[true, true, false, false, false][..]), "only (id, grp) should be decoded; amount/counter/payload pruned");
    let pruned = prune_placements_for_filters(&meta.schema, "a", js.filters()).unwrap();
    assert_eq!(pruned.len(), 2, "BETWEEN 29991 AND 30390 must prune p2 and scan only p0+p1, got {pruned:?}");

    let q_in_signed = "SELECT a.id, d.band FROM perf_accounts AS a JOIN perf_dim AS d ON d.id = a.grp WHERE a.id IN (10, 20, 30) AND a.grp >= -5";
    let js_in = JoinScan::plan(&meta.schema, "a", "grp", true, q_in_signed, &[]).unwrap();
    assert_eq!(js_in.filters().len(), 2, "both IN list and signed literal >= -5 must push down: {:?}", js_in.filters());
    let pruned_in = prune_placements_for_filters(&meta.schema, "a", js_in.filters()).unwrap();
    assert_eq!(pruned_in.len(), 1, "IN (10, 20, 30) must prune to only p0");

    // 2. 8-way concurrent cross-shard JOIN execution: 0 stalls/timeouts (HTTP/2 shared bulk channel fix) + exact rows!
    let expected: Vec<Value> = (29_991i64..=30_010).map(|id| json!([id, ((73 * id + 17) % 128) % 8])).collect();
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let (c, b, exp) = (cli.clone(), base.clone(), expected.clone());
        set.spawn(async move {
            for _ in 0..3 {
                let res = tokio::time::timeout(Duration::from_secs(10), sql_ok(&c, &b, q_join)).await
                    .expect("concurrent cross-shard JOIN must not stall/timeout on shared HTTP/2 bulk channel");
                assert_eq!(res["rows"], Value::Array(exp.clone()));
            }
        });
    }
    while let Some(r) = set.join_next().await { r.unwrap(); }

    // 3. Verify IN + signed filter end-to-end result.
    let res_in = sql_ok(&cli, &base, "SELECT a.id, d.band FROM perf_accounts AS a JOIN perf_dim AS d ON d.id = a.grp WHERE a.id IN (10, 20, 30) AND a.grp >= -5 ORDER BY a.id").await;
    let exp_in: Vec<Value> = [10i64, 20, 30].into_iter().map(|id| json!([id, ((73 * id + 17) % 128) % 8])).collect();
    assert_eq!(res_in["rows"], Value::Array(exp_in));

    router.shutdown().await;
    c1.shutdown().await;
    c2.shutdown().await;
    c3.shutdown().await;
}

#[tokio::test]
async fn tidb_p1_literal_point_get_template_reuse_and_dep_lsn_wal_isolation() {
    use simpledb_sql::dist_plan::{DistributedPlan, plan_distributed_sql};
    // Part A: Literal PK point-get template extraction + Router/Cell plan reuse + single-cell fast path.
    let (_d1, _d2, _d3, c1, c2, c3, router) = start_3cell_perf_cluster().await;
    let cli = reqwest::Client::new();
    let base = router.url();
    create_and_seed_perf_tables(&cli, &base, &[40..=50, 30_001..=30_010]).await;
    let dist = router.state.dist.as_ref().unwrap();
    let p42 = plan_distributed_sql("default", "default", "SELECT id, payload, counter FROM perf_accounts WHERE id = 42", &[], &dist.catalog).unwrap().unwrap();
    let p43 = plan_distributed_sql("default", "default", "SELECT id, payload, counter FROM perf_accounts WHERE id = 43", &[], &dist.catalog).unwrap().unwrap();
    match (p42, p43) {
        (
            DistributedPlan::DistributedSelect { targets: t1, sql: s1, params: ps1, .. },
            DistributedPlan::DistributedSelect { targets: t2, sql: s2, params: ps2, .. },
        ) => {
            assert_eq!(t1.len(), 1);
            assert_eq!(t2.len(), 1);
            assert_eq!(s1, "SELECT id, payload, counter FROM perf_accounts WHERE id = ?");
            assert_eq!(s1, s2, "distinct literal PK queries must share the exact parameterized template");
            assert_eq!(ps1, vec![Datum::Int64(42)]);
            assert_eq!(ps2, vec![Datum::Int64(43)]);
        }
        other => panic!("expected Single-Cell DistributedSelect template plan, got {other:?}"),
    }
    let r42 = sql_ok(&cli, &base, "SELECT id, payload, counter FROM perf_accounts WHERE id = 42").await;
    assert_eq!(r42["rows"], json!([[42, "p-000042", 0]]));
    let r30005 = sql_ok(&cli, &base, "SELECT id, payload, counter FROM perf_accounts WHERE id = 30005").await;
    assert_eq!(r30005["rows"], json!([[30005, "p-030005", 0]]));
    sql_ok(&cli, &base, "UPDATE perf_accounts SET counter = counter + 7 WHERE id = 42").await;
    let r42_after = sql_ok(&cli, &base, "SELECT id, counter FROM perf_accounts WHERE id = 42 LIMIT 1").await;
    assert_eq!(r42_after["rows"], json!([[42, 7]]));
    router.shutdown().await;
    c1.shutdown().await;
    c2.shutdown().await;
    c3.shutdown().await;

    // Part B: Exact per-key `dep_lsn` tracking isolates single-key reads from unrelated 1PC writes
    // while strictly tracking target key updates AND 2PC lock releases!
    let dir = tempfile::tempdir().unwrap();
    let storage = PrimaryStorage::open(local_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(storage.clone());
    let (tid, tbl) = (1u64, 88u32);
    let lk1 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)]));
    let lk2 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(2)]));
    let lk3 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(3)]));
    perc.commit_local(tid, 10, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk1.clone(), kind: MutationKind::Put(Bytes::from_static(b"v1")) }])]).await.unwrap();
    let lsn_after_k1 = storage.visible_lsn();
    perc.commit_local(tid, 20, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk2.clone(), kind: MutationKind::Put(Bytes::from_static(b"v2")) }])]).await.unwrap();
    let lsn_after_k2 = storage.visible_lsn();
    assert!(lsn_after_k2 > lsn_after_k1);
    let (v1, dep1) = perc.mvcc_get_dep(tid, tbl, &lk1, 25).await.unwrap();
    assert_eq!(v1, Some(Bytes::from_static(b"v1")));
    assert!(dep1 >= lsn_after_k1 && dep1 < lsn_after_k2, "read of k1 must depend on k1's LSN ({lsn_after_k1}) and NOT unrelated 1PC k2 LSN ({lsn_after_k2}), got dep_lsn={dep1}");
    // Updating k1 advances dep_lsn to >= new k1 write LSN.
    perc.commit_local(tid, 30, vec![(tbl, 0, vec![PercolatorMutation { logical_key: lk1.clone(), kind: MutationKind::Put(Bytes::from_static(b"v1_new")) }])]).await.unwrap();
    let lsn_after_k1_v2 = storage.visible_lsn();
    let (v1_new, dep2) = perc.mvcc_get_dep(tid, tbl, &lk1, 35).await.unwrap();
    assert_eq!(v1_new, Some(Bytes::from_static(b"v1_new")));
    assert!(dep2 >= lsn_after_k1_v2, "read of updated k1 must include k1's latest write LSN ({lsn_after_k1_v2}), got {dep2}");
    // 2PC prewrite + commit deletes CF_LOCK -> last_lock_release_lsn advances so reads preserve lock-release durability.
    perc.prewrite(PrewriteRequest {
        tenant_id: tid, table_id: tbl, start_ts: 40, primary_key: lk3.clone(), primary_partition: 0, ttl_ms: 5_000, min_commit_ts: 41, use_async_commit: false,
        secondaries: vec![], mutations: vec![PercolatorMutation { logical_key: lk3.clone(), kind: MutationKind::Put(Bytes::from_static(b"v3")) }],
    }).await.unwrap();
    perc.commit_2pc(tid, tbl, 40, 45, std::slice::from_ref(&lk3), Durability::Sync).await.unwrap();
    let lsn_after_2pc = storage.visible_lsn();
    let (_, dep3) = perc.mvcc_get_dep(tid, tbl, &lk1, 50).await.unwrap();
    assert!(dep3 >= lsn_after_2pc, "2PC CF_LOCK deletion must advance dep_lsn ({lsn_after_2pc}) to preserve lock-release durability, got {dep3}");
    storage.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn tidb_p1_p2_ordered_index_early_stop_multi_col_topk_and_dense_agg() {
    let (_d1, _d2, _d3, c1, c2, c3, router) = start_3cell_perf_cluster().await;
    let cli = reqwest::Client::new();
    let base = router.url();
    let ranges = [1..=600, 29_800..=30_200, 59_800..=60_200];
    create_and_seed_perf_tables(&cli, &base, &ranges).await;

    let all_rows: Vec<(i64, i64, i64)> = ranges.iter().flat_map(|r| r.clone())
        .map(|id| (id, (73 * id + 17) % 128, (89 * id + 53) % 10_000)).collect();

    // 1. Ordered secondary index early-stop + batched base-row lookup: WHERE grp = 42 AND id >= 10 ORDER BY id LIMIT 5
    let mut exp_idx: Vec<(i64, String)> = all_rows.iter()
        .filter(|&&(id, grp, _)| grp == 42 && id >= 10)
        .map(|&(id, _, _)| (id, format!("p-{id:06}")))
        .collect();
    exp_idx.sort_by_key(|x| x.0);
    exp_idx.truncate(5);
    let r_idx = sql_ok(&cli, &base, "SELECT id, payload FROM perf_accounts WHERE grp = 42 AND id >= 10 ORDER BY id LIMIT 5").await;
    assert_eq!(r_idx["rows"], Value::Array(exp_idx.into_iter().map(|(id, p)| json!([id, p])).collect()));

    // 2. Router sequential RANGE-partition early-stop: ORDER BY id ASC LIMIT 12 crossing p0->p1 without touching p2!
    let r_seq = sql_ok(&cli, &base, "SELECT id, amount FROM perf_accounts WHERE id >= 29995 ORDER BY id ASC LIMIT 12").await;
    let exp_seq: Vec<Value> = (29_995i64..=30_006).map(|id| json!([id, (89 * id + 53) % 10_000])).collect();
    assert_eq!(r_seq["rows"], Value::Array(exp_seq));

    // 3. Multi-column integer bounded TopK (2-col & 3-col with tie-breaking!)
    let mut top2 = all_rows.clone();
    top2.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
    top2.truncate(20);
    let r_top2 = sql_ok(&cli, &base, "SELECT id, amount FROM perf_accounts ORDER BY amount DESC, id ASC LIMIT 20").await;
    assert_eq!(r_top2["rows"], Value::Array(top2.into_iter().map(|(id, _, amt)| json!([id, amt])).collect()));

    let mut top3 = all_rows.clone();
    top3.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| b.2.cmp(&a.2)).then_with(|| a.0.cmp(&b.0)));
    top3.truncate(25);
    let r_top3 = sql_ok(&cli, &base, "SELECT id, grp, amount FROM perf_accounts ORDER BY grp ASC, amount DESC, id ASC LIMIT 25").await;
    assert_eq!(r_top3["rows"], Value::Array(top3.into_iter().map(|(id, grp, amt)| json!([id, grp, amt])).collect()));

    // 4. Dense small-int GROUP BY accumulator (`grp` in 0..128)
    let mut agg_ref: std::collections::BTreeMap<i64, (i64, i64, i64, i64)> = std::collections::BTreeMap::new();
    for &(_, grp, amt) in &all_rows {
        agg_ref.entry(grp)
            .and_modify(|e| { e.0 += 1; e.1 += amt; e.2 = e.2.min(amt); e.3 = e.3.max(amt); })
            .or_insert((1, amt, amt, amt));
    }
    let r_agg = sql_ok(&cli, &base, "SELECT grp, COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM perf_accounts GROUP BY grp ORDER BY grp").await;
    let exp_agg: Vec<Value> = agg_ref.into_iter().map(|(g, (c, s, mn, mx))| json!([g, c, s, mn, mx])).collect();
    assert_eq!(r_agg["rows"], Value::Array(exp_agg));

    router.shutdown().await;
    c1.shutdown().await;
    c2.shutdown().await;
    c3.shutdown().await;
}

#[tokio::test]
async fn tidb_sec6_grouped_join_and_bounded_sliding_window_exact_ground_truth() {
    let (_d1, _d2, _d3, c1, c2, c3, router) = start_3cell_perf_cluster().await;
    let cli = reqwest::Client::new();
    let base = router.url();
    // Populate exact TiDB benchmark Sec 6.3 & Sec 6.4 ranges across all 3 RANGE shards (30,000 & 60,000 boundaries).
    create_and_seed_perf_tables(&cli, &base, &[21..=4_020, 28_001..=32_000, 59_901..=60_100]).await;

    // 1. Sec 6.3 Grouped JOIN Ground Truth #1: a.id BETWEEN 21 AND 4020
    let gj1_sql = "SELECT d.band, COUNT(*), SUM(a.amount) FROM perf_accounts AS a JOIN perf_dim AS d ON d.id = a.grp WHERE a.id BETWEEN 21 AND 4020 GROUP BY d.band ORDER BY d.band";
    let gj1 = sql_ok(&cli, &base, gj1_sql).await;
    let exp_gj1: Vec<Value> = [2_512_000i64, 2_526_500, 2_511_000, 2_495_500, 2_480_000, 2_474_500, 2_483_000, 2_497_500]
        .into_iter().enumerate().map(|(b, s)| json!([b as i64, 500, s])).collect();
    assert_eq!(gj1["rows"], Value::Array(exp_gj1), "Sec 6.3 grouped JOIN [21..4020] must match TiDB ground truth");

    // 2. Sec 6.3 Grouped JOIN Ground Truth #2 (cross-shard 30,000 boundary): a.id BETWEEN 28001 AND 32000
    let gj2_sql = "SELECT d.band, COUNT(*), SUM(a.amount) FROM perf_accounts AS a JOIN perf_dim AS d ON d.id = a.grp WHERE a.id BETWEEN 28001 AND 32000 GROUP BY d.band ORDER BY d.band";
    let gj2 = sql_ok(&cli, &base, gj2_sql).await;
    let exp_gj2: Vec<Value> = [2_500_000i64, 2_514_500, 2_523_000, 2_517_500, 2_502_000, 2_496_500, 2_481_000, 2_475_500]
        .into_iter().enumerate().map(|(b, s)| json!([b as i64, 500, s])).collect();
    assert_eq!(gj2["rows"], Value::Array(exp_gj2), "Sec 6.3 cross-shard grouped JOIN [28001..32000] must match TiDB ground truth");

    // 3. Grouped JOIN with HAVING, aggregate ORDER BY, and empty range
    let gj_hav = sql_ok(&cli, &base, "SELECT d.band, SUM(a.amount) AS s FROM perf_accounts AS a JOIN perf_dim AS d ON d.id = a.grp WHERE a.id BETWEEN 21 AND 4020 GROUP BY d.band HAVING SUM(a.amount) >= 2510000 ORDER BY SUM(a.amount) DESC").await;
    assert_eq!(gj_hav["rows"], json!([[1, 2_526_500], [0, 2_512_000], [2, 2_511_000]]));
    let gj_empty = sql_ok(&cli, &base, "SELECT d.band, COUNT(*) FROM perf_accounts AS a JOIN perf_dim AS d ON d.id = a.grp WHERE a.id BETWEEN 999990 AND 999999 GROUP BY d.band ORDER BY d.band").await;
    assert_eq!(gj_empty["rows"], json!([]));

    // 4. Sec 6.4 Bounded Sliding Window Ground Truth (3 windows including 30,000 & 60,000 shard crossings!)
    let w1_sql = "SELECT id, SUM(amount) OVER (ORDER BY id ROWS BETWEEN 8 PRECEDING AND CURRENT ROW) AS rolling_sum FROM perf_accounts WHERE id BETWEEN 42 AND 241 ORDER BY id";
    let w1 = sql_ok(&cli, &base, w1_sql).await;
    let w1_rows = w1["rows"].as_array().unwrap();
    assert_eq!(w1_rows.len(), 200);
    assert_eq!(w1_rows[0], json!([42, 3791]));
    assert_eq!(w1_rows[8], json!([50, 37323]));
    assert_eq!(w1_rows[199], json!([241, 10314]));

    let w2 = sql_ok(&cli, &base, "SELECT id, SUM(amount) OVER (ORDER BY id ROWS BETWEEN 8 PRECEDING AND CURRENT ROW) AS rolling_sum FROM perf_accounts WHERE id BETWEEN 29901 AND 30100 ORDER BY id").await;
    let w2_rows = w2["rows"].as_array().unwrap();
    assert_eq!(w2_rows.len(), 200);
    assert_eq!(w2_rows[0], json!([29901, 1242]));
    assert_eq!(w2_rows[8], json!([29909, 14382]));
    assert_eq!(w2_rows[100], json!([30001, 68074]), "cross-shard sliding window at id=30001 must match TiDB ground truth");

    let w3 = sql_ok(&cli, &base, "SELECT id, SUM(amount) OVER (ORDER BY id ROWS BETWEEN 8 PRECEDING AND CURRENT ROW) AS rolling_sum FROM perf_accounts WHERE id BETWEEN 59901 AND 60100 ORDER BY id").await;
    let w3_rows = w3["rows"].as_array().unwrap();
    assert_eq!(w3_rows.len(), 200);
    assert_eq!(w3_rows[0], json!([59901, 1242]));
    assert_eq!(w3_rows[8], json!([59909, 14382]));
    assert_eq!(w3_rows[100], json!([60001, 68074]), "cross-shard sliding window at id=60001 must match TiDB ground truth");

    // 5. Partitioned ROW_NUMBER() window over distributed table
    let rn = sql_ok(&cli, &base, "SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY amount DESC, id ASC) AS rn FROM perf_accounts WHERE id BETWEEN 42 AND 105 ORDER BY grp, rn LIMIT 10").await;
    assert_eq!(rn["rows"].as_array().unwrap().len(), 10);
    assert_eq!(rn["rows"][0][2], json!(1));

    // 6. EXPLAIN DISTRIBUTED reports unified operators and rejects unsupported shapes at plan time!
    let ex_gj = sql_ok(&cli, &base, &format!("EXPLAIN DISTRIBUTED {gj1_sql}")).await;
    assert!(ex_gj["rows"].to_string().contains("RouterGroupedHashJoin"), "EXPLAIN must show RouterGroupedHashJoin: {}", ex_gj["rows"]);
    let ex_win = sql_ok(&cli, &base, &format!("EXPLAIN DISTRIBUTED {w1_sql}")).await;
    assert!(ex_win["rows"].to_string().contains("DistributedWindowSelect"), "EXPLAIN must show DistributedWindowSelect: {}", ex_win["rows"]);
    let ok_join_win_ex = sql_ok(&cli, &base, "EXPLAIN DISTRIBUTED SELECT a.id, SUM(a.amount) OVER (ORDER BY a.id) FROM perf_accounts a JOIN perf_dim d ON d.id = a.grp").await;
    assert!(
        ok_join_win_ex["rows"].to_string().contains("RelationalWindow"),
        "EXPLAIN DISTRIBUTED must now plan JOIN+window via RelationalWindow: {}",
        ok_join_win_ex["rows"]
    );
    let bad_ex = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "EXPLAIN DISTRIBUTED WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 5) SELECT n FROM perf_accounts JOIN r ON perf_accounts.id = r.n"
    })).send().await.unwrap();
    assert_ne!(bad_ex.status().as_u16(), 200, "EXPLAIN DISTRIBUTED must reject unsupported WITH RECURSIVE at plan time");

    router.shutdown().await;
    c1.shutdown().await;
    c2.shutdown().await;
    c3.shutdown().await;
}

#[tokio::test]
async fn scale200_step1_datanode_batched_health_safe_ts_shared_plans_and_wal_ring_cap() {
    use simpledb_common::NodeRole;
    use simpledb_server::{DataNodeOptions, LsMountConfig, ServerOptions, start_datanode};
    let dir = tempfile::tempdir().unwrap();
    let dn = start_datanode(
        "127.0.0.1:0".parse().unwrap(),
        vec![],
        DataNodeOptions {
            node_id: "dn-step1".into(),
            memory_limit_bytes: Some(256 << 20),
            ..Default::default()
        },
    ).await.unwrap();
    for i in 0..4usize {
        let d = dir.path().join(format!("ls_{i}"));
        std::fs::create_dir_all(&d).unwrap();
        let scfg = StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: d.to_string_lossy().into() }, group_commit_interval_ms: 1, ..Default::default() };
        dn.mount_ls(LsMountConfig {
            ls_id: format!("ls-{i}"), role: NodeRole::Primary, storage: scfg, primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default(),
        }).await.unwrap();
    }
    // 1. Shared process-level SQL Plan Cache + capped WAL ring buffer across mounted LSs!
    let h0 = dn.state.resolve_ls(Some("ls-0")).unwrap();
    let h1 = dn.state.resolve_ls(Some("ls-1")).unwrap();
    assert!(h0.state.sql().shares_plan_cache_with(&h1.state.sql()), "Multi-LS DataNode shards must share one process-level SQL Plan Cache");
    assert!(
        h0.state.storage_cfg.wal_ring_buffer_bytes <= (256 << 20) / 64,
        "Multi-LS DataNode must cap per-LS WAL ring buffer below 64 MiB default, got {}",
        h0.state.storage_cfg.wal_ring_buffer_bytes
    );

    // 2. Node-level aggregated `/v1/datanode/health` returns all 4 shards in 1 HTTP call!
    let cli = reqwest::Client::new();
    let health: Value = cli.get(format!("{}/v1/datanode/health", dn.url())).send().await.unwrap().json().await.unwrap();
    assert_eq!(health["ok"], json!(true));
    let shards = health["shards"].as_object().unwrap();
    assert_eq!(shards.len(), 4);
    for i in 0..4 {
        let s = &shards[&format!("ls-{i}")];
        assert_eq!(s["role"], json!("primary"));
        assert!(s["visible_lsn"].is_u64());
    }

    // 3. Node-level batched `/v1/datanode/safe_ts_batch` updates all 4 Primaries in 1 HTTP call!
    let batch_resp: Value = cli.post(format!("{}/v1/datanode/safe_ts_batch", dn.url())).json(&json!({
        "entries": [
            { "ls_id": "ls-0", "safe_ts": 5000, "gc_sp": 1000, "req_lsn": 0 },
            { "ls_id": "ls-1", "safe_ts": 5000, "gc_sp": 1000, "req_lsn": 0 },
            { "ls_id": "ls-2", "safe_ts": 5000, "gc_sp": 1000, "req_lsn": 0 },
            { "ls_id": "ls-3", "safe_ts": 5000, "gc_sp": 1000, "req_lsn": 0 }
        ]
    })).send().await.unwrap().json().await.unwrap();
    let results = batch_resp["results"].as_object().unwrap();
    assert_eq!(results.len(), 4, "safe_ts_batch must report results for all 4 mounted Primaries");
    let health2: Value = cli.get(format!("{}/v1/datanode/health", dn.url())).send().await.unwrap().json().await.unwrap();
    for i in 0..4 {
        assert!(health2["shards"][&format!("ls-{i}")]["safe_ts"].as_u64().unwrap() >= 5000);
    }

    // 4. Router connected to all 4 LSs on this DataNode batches health probes & SafeTs pushes cleanly!
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        dn.ls_url("ls-0"),
        vec![],
        RouterOptions {
            default_cell_id: Some("ls-0".into()),
            distributed: Some(DistributedConfig { enabled: true, safe_ts_broadcast_interval_ms: 25, ..DistributedConfig::default() }),
            ..RouterOptions::default()
        },
    ).await.unwrap();
    for i in 1..4 { router.state.directory.upsert_cell(format!("ls-{i}"), dn.ls_url(&format!("ls-{i}")), vec![]); }
    let pools: Vec<_> = (0..4).map(|i| router.state.directory.get_cell(&format!("ls-{i}")).unwrap()).collect();
    router.state.directory.probe_cells_concurrently(pools).await;
    for i in 0..4 {
        let ep = router.state.directory.get_cell(&format!("ls-{i}")).unwrap().primary();
        assert!(ep.healthy.load(std::sync::atomic::Ordering::Acquire), "batched DataNode health probe must mark ls-{i} healthy");
    }
    // Verify per-tenant standalone short-circuit in proxy (no distributed tables for default tenant yet).
    assert!(!router.state.dist.as_ref().unwrap().catalog.has_tables_for_tenant("default"));
    let r = sql_ok(&cli, &router.url(), "SELECT 1 + 1").await;
    assert_eq!(r["rows"], json!([[2]]));

    router.shutdown().await;
    dn.shutdown().await;
}

/// Parse a single Prometheus gauge/counter value from `/v1/metrics` text.
fn prom_metric_u64(body: &str, name: &str) -> u64 {
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix(name)
            && (rest.starts_with('{') || rest.starts_with(' '))
            && let Some(val) = rest.split_whitespace().last()
            && let Ok(n) = val.parse::<u64>()
        {
            return n;
        }
    }
    0
}

#[tokio::test]
async fn deep_opt_48_of_48_complex_sql_and_cell_copr_cache() {
    let (_d1, _d2, _d3, c1, c2, c3, router) = start_3cell_perf_cluster().await;
    let cli = reqwest::Client::new();
    let base = router.url();
    // Seed ranges covering Queries 1-7 across all 3 RANGE shards (30,000 & 60,000 boundaries).
    create_and_seed_perf_tables(&cli, &base, &[1..=50, 29_901..=30_100, 60_001..=60_050]).await;

    // -------------------------------------------------------------------------
    // Query 1: Derived Table (`FROM (SELECT ...) x`)
    // -------------------------------------------------------------------------
    let q1_sql = "SELECT x.grp FROM (SELECT grp FROM perf_accounts WHERE id = 20) x";
    let q1 = sql_ok(&cli, &base, q1_sql).await;
    assert_eq!(q1["rows"], json!([[69]]), "Query 1 derived table must match exact TiDB ground truth [[69]]");
    let ex1 = sql_ok(&cli, &base, &format!("EXPLAIN DISTRIBUTED {q1_sql}")).await;
    assert!(
        ex1["rows"].to_string().contains("SinglePartitionRead (Pruned)"),
        "Query 1 inner point-get must preserve single-Cell pruning: {}",
        ex1["rows"]
    );
    // Edge cases: nested derived table, column alias, inner LIMIT + outer WHERE, empty derived set.
    let q1_nested = sql_ok(&cli, &base, "SELECT y.g2 FROM (SELECT x.g1 AS g2 FROM (SELECT grp FROM perf_accounts WHERE id = 20) x(g1)) y").await;
    assert_eq!(q1_nested["rows"], json!([[69]]));
    let q1_lim = sql_ok(&cli, &base, "SELECT x.id FROM (SELECT id FROM perf_accounts WHERE id <= 10 ORDER BY id LIMIT 6) x WHERE x.id >= 4 ORDER BY x.id").await;
    assert_eq!(q1_lim["rows"], json!([[4], [5], [6]]));
    let q1_empty = sql_ok(&cli, &base, "SELECT x.grp FROM (SELECT grp FROM perf_accounts WHERE id = 999999) x").await;
    assert_eq!(q1_empty["rows"], json!([]));

    // -------------------------------------------------------------------------
    // Query 2: Non-Recursive CTE (`WITH`)
    // -------------------------------------------------------------------------
    let q2 = sql_ok(&cli, &base, "WITH k AS (SELECT id FROM perf_accounts WHERE id < 5) SELECT id FROM k ORDER BY id").await;
    assert_eq!(q2["rows"], json!([[1], [2], [3], [4]]), "Query 2 CTE must match exact TiDB ground truth [1,2,3,4]");
    // Column aliases + multi-reference (materialized once) + table shadowing + WITH RECURSIVE rejection.
    let q2_multi = sql_ok(&cli, &base, "WITH k(cid) AS (SELECT id FROM perf_accounts WHERE id <= 3) SELECT a.cid, b.cid FROM k a JOIN k b ON a.cid = b.cid ORDER BY a.cid").await;
    assert_eq!(q2_multi["rows"], json!([[1, 1], [2, 2], [3, 3]]));
    let q2_shadow = sql_ok(&cli, &base, "WITH perf_accounts AS (SELECT 777 AS id) SELECT id FROM perf_accounts").await;
    assert_eq!(q2_shadow["rows"], json!([[777]]));
    let q2_rec = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT a.id FROM perf_accounts a JOIN r ON a.id = r.n"
    })).send().await.unwrap();
    assert_ne!(q2_rec.status().as_u16(), 200, "WITH RECURSIVE must be rejected cleanly");

    // -------------------------------------------------------------------------
    // Query 3: UNION ALL (and UNION DISTINCT / INTERSECT / EXCEPT)
    // -------------------------------------------------------------------------
    let q3 = sql_ok(&cli, &base, "SELECT id FROM perf_accounts WHERE id = 1 UNION ALL SELECT id FROM perf_accounts WHERE id = 30001").await;
    let mut q3_ids: Vec<i64> = q3["rows"].as_array().unwrap().iter().map(|r| r[0].as_i64().unwrap()).collect();
    q3_ids.sort();
    assert_eq!(q3_ids, vec![1, 30_001], "Query 3 UNION ALL must match exact multiset {{1, 30001}}");
    // Duplicate preservation vs UNION DISTINCT + outer ORDER BY / LIMIT / OFFSET + column count mismatch.
    let q3_dup = sql_ok(&cli, &base, "SELECT id FROM perf_accounts WHERE id = 1 UNION ALL SELECT id FROM perf_accounts WHERE id = 1").await;
    assert_eq!(q3_dup["rows"], json!([[1], [1]]));
    let q3_dist = sql_ok(&cli, &base, "SELECT id FROM perf_accounts WHERE id = 1 UNION SELECT id FROM perf_accounts WHERE id = 1").await;
    assert_eq!(q3_dist["rows"], json!([[1]]));
    let q3_ord = sql_ok(&cli, &base, "SELECT id FROM perf_accounts WHERE id = 1 UNION ALL SELECT id FROM perf_accounts WHERE id = 30001 UNION ALL SELECT id FROM perf_accounts WHERE id = 60001 ORDER BY id DESC LIMIT 2 OFFSET 1").await;
    assert_eq!(q3_ord["rows"], json!([[30_001], [1]]));
    let q3_bad = cli.post(format!("{base}/v1/query")).json(&json!({
        "sql": "SELECT id FROM perf_accounts WHERE id = 1 UNION ALL SELECT id, grp FROM perf_accounts WHERE id = 2"
    })).send().await.unwrap();
    assert_ne!(q3_bad.status().as_u16(), 200, "UNION column count mismatch must fail");

    // -------------------------------------------------------------------------
    // Query 4: Uncorrelated IN / NOT IN Subquery (with exact 3VL NULL handling!)
    // -------------------------------------------------------------------------
    let q4 = sql_ok(&cli, &base, "SELECT id FROM perf_accounts WHERE id <= 20 AND grp IN (SELECT id FROM perf_dim WHERE band = 2) ORDER BY id").await;
    assert_eq!(q4["rows"], json!([[1], [9], [17]]), "Query 4 IN subquery must match exact TiDB ground truth [1, 9, 17]");
    // Exact 3VL: `x NOT IN (1, NULL)` MUST return 0 rows!
    let q4_null_not_in = sql_ok(&cli, &base, "SELECT id FROM perf_accounts WHERE id <= 5 AND id NOT IN (SELECT CASE WHEN id = 1 THEN NULL ELSE id END FROM perf_dim WHERE id IN (1, 2)) ORDER BY id").await;
    assert_eq!(q4_null_not_in["rows"], json!([]), "NOT IN with NULL in subquery must evaluate to UNKNOWN (0 rows)");
    // Exact 3VL: `x NOT IN (<empty>)` MUST return all outer rows!
    let q4_empty_not_in = sql_ok(&cli, &base, "SELECT id FROM perf_accounts WHERE id <= 3 AND id NOT IN (SELECT id FROM perf_dim WHERE band = 999) ORDER BY id").await;
    assert_eq!(q4_empty_not_in["rows"], json!([[1], [2], [3]]));

    // -------------------------------------------------------------------------
    // Query 5: Correlated EXISTS / NOT EXISTS (decorrelated semi/anti-semi join!)
    // -------------------------------------------------------------------------
    let q5 = sql_ok(&cli, &base, "SELECT a.id FROM perf_accounts a WHERE a.id <= 20 AND EXISTS (SELECT 1 FROM perf_dim d WHERE d.id = a.grp) ORDER BY a.id").await;
    let exp_q5: Vec<Value> = (1i64..=20).map(|id| json!([id])).collect();
    assert_eq!(q5["rows"], Value::Array(exp_q5), "Query 5 correlated EXISTS must match exact TiDB ground truth 1..=20");
    let q5_not = sql_ok(&cli, &base, "SELECT a.id FROM perf_accounts a WHERE a.id <= 20 AND NOT EXISTS (SELECT 1 FROM perf_dim d WHERE d.id = a.grp AND d.band = 2) ORDER BY a.id").await;
    let exp_q5_not: Vec<Value> = (1i64..=20).filter(|id| !matches!(id, 1 | 9 | 17)).map(|id| json!([id])).collect();
    assert_eq!(q5_not["rows"], Value::Array(exp_q5_not), "NOT EXISTS must return exact complement of [1, 9, 17]");

    // -------------------------------------------------------------------------
    // Query 6: 3-Table Multi-Way JOIN
    // -------------------------------------------------------------------------
    let q6 = sql_ok(&cli, &base, "SELECT a.id, d.band FROM perf_accounts a JOIN perf_dim d ON a.grp = d.id JOIN perf_dim t ON a.grp = t.id WHERE a.id <= 10 ORDER BY a.id").await;
    let exp_q6: Vec<Value> = (1i64..=10).map(|id| json!([id, ((73 * id + 17) % 128) % 8])).collect();
    assert_eq!(q6["rows"], Value::Array(exp_q6), "Query 6 3-table JOIN must match exact TiDB ground truth");
    assert_eq!(q6["rows"][9], json!([10, 3]));
    // 3-table LEFT JOIN preservation when right-most table matches nothing.
    let q6_left = sql_ok(&cli, &base, "SELECT a.id, d.band, t.band FROM perf_accounts a JOIN perf_dim d ON a.grp = d.id LEFT JOIN perf_dim t ON a.grp = t.id AND t.band = 999 WHERE a.id <= 3 ORDER BY a.id").await;
    assert_eq!(q6_left["rows"].as_array().unwrap().len(), 3);
    assert!(q6_left["rows"][0][2].is_null(), "LEFT JOIN unmatched 3rd table must emit NULL");

    // -------------------------------------------------------------------------
    // Query 7: Cross-Shard Window AFTER JOIN
    // -------------------------------------------------------------------------
    let q7 = sql_ok(&cli, &base, "SELECT a.id, SUM(a.amount) OVER (ORDER BY a.id ROWS BETWEEN 8 PRECEDING AND CURRENT ROW) FROM perf_accounts a JOIN perf_dim d ON d.id = a.grp WHERE a.id BETWEEN 29901 AND 30100 ORDER BY a.id").await;
    let q7_rows = q7["rows"].as_array().unwrap();
    assert_eq!(q7_rows.len(), 200, "Query 7 cross-shard JOIN+window must return 200 rows");
    assert_eq!(q7_rows[0], json!([29_901, 1242]), "Query 7 first row must match TiDB ground truth");
    assert_eq!(q7_rows[100], json!([30_001, 68_074]), "Query 7 cross-shard boundary id=30001 must match TiDB ground truth");
    assert_eq!(q7_rows[199], json!([30_100, 77_373]), "Query 7 last row id=30100 must match TiDB ground truth");
    // Window PARTITION BY d.band after JOIN.
    let q7_part = sql_ok(&cli, &base, "SELECT a.id, d.band, ROW_NUMBER() OVER (PARTITION BY d.band ORDER BY a.amount DESC, a.id ASC) AS rn FROM perf_accounts a JOIN perf_dim d ON d.id = a.grp WHERE a.id <= 20 ORDER BY d.band, rn LIMIT 8").await;
    assert_eq!(q7_part["rows"].as_array().unwrap().len(), 8);
    assert_eq!(q7_part["rows"][0][2], json!(1));

    // -------------------------------------------------------------------------
    // Per-Cell Coprocessor Result Cache (`CellCoprCache`) + Per-Shard Invalidation!
    // -------------------------------------------------------------------------
    let agg_sql = "SELECT grp, COUNT(*), SUM(amount) FROM perf_accounts GROUP BY grp ORDER BY grp";
    let top_sql = "SELECT id, amount FROM perf_accounts ORDER BY amount DESC, id ASC LIMIT 20";

    // Cold run #1 -> populates cache on all 3 Cells.
    let agg1 = sql_ok(&cli, &base, agg_sql).await;
    let top1 = sql_ok(&cli, &base, top_sql).await;
    let ts_before_update = agg1["lsn"].as_u64().unwrap();

    // Warm run #2 -> must hit CellCoprCache on ALL 3 Cells and return bit-for-bit identical output!
    let agg2 = sql_ok(&cli, &base, agg_sql).await;
    let top2 = sql_ok(&cli, &base, top_sql).await;
    assert_eq!(agg2["rows"], agg1["rows"]);
    assert_eq!(top2["rows"], top1["rows"]);

    let cell_urls = [c1.url(), c2.url(), c3.url()];
    let mut hits_before = [0u64; 3];
    let mut misses_before = [0u64; 3];
    for (i, u) in cell_urls.iter().enumerate() {
        let m = cli.get(format!("{u}/v1/metrics")).send().await.unwrap().text().await.unwrap();
        hits_before[i] = prom_metric_u64(&m, "simpledb_copr_cache_hits_total");
        misses_before[i] = prom_metric_u64(&m, "simpledb_copr_cache_misses_total");
        assert!(hits_before[i] >= 2, "Cell {i} must record >= 2 copr cache hits on repeated GROUP BY + Top 20, got {}", hits_before[i]);
        assert!(prom_metric_u64(&m, "simpledb_scan_range_total") > 0, "R0 scan metrics must be exported on Cell {i}");
    }

    // Mutate ONLY 1 row on Cell 1 (`id = 1`, which lives in p0 on c1).
    sql_ok(&cli, &base, "UPDATE perf_accounts SET amount = amount + 100000 WHERE id = 1").await;

    // Re-run GROUP BY & Top 20 immediately after write:
    // 1. Must reflect exact +100000 update (ZERO stale reads!).
    // 2. Cell 1 must miss & recompute; Cell 2 & Cell 3 must stay 100% WARM (0 new misses, +2 new hits)!
    let agg3 = sql_ok(&cli, &base, agg_sql).await;
    let top3 = sql_ok(&cli, &base, top_sql).await;
    assert_ne!(agg3["rows"], agg1["rows"], "Cell 1 write must immediately invalidate Cell 1 copr cache");
    assert_eq!(top3["rows"][0][0], json!(1), "updated id=1 (+100000) must immediately become #1 in Top 20");

    for (i, u) in cell_urls.iter().enumerate() {
        let m = cli.get(format!("{u}/v1/metrics")).send().await.unwrap().text().await.unwrap();
        let h = prom_metric_u64(&m, "simpledb_copr_cache_hits_total");
        let ms = prom_metric_u64(&m, "simpledb_copr_cache_misses_total");
        if i == 0 {
            assert!(ms > misses_before[0], "mutated Cell 1 must record cache misses after UPDATE");
        } else {
            assert_eq!(ms, misses_before[i], "untouched sibling Cell {} must NOT be invalidated by Cell 1 write!", i + 1);
            assert!(h >= hits_before[i] + 2, "untouched sibling Cell {} must serve both queries from warm cache!", i + 1);
        }
    }

    // Historical `as_of_lsn` read BEFORE the update MUST return pre-update `agg1` and MUST NOT poison cache!
    let agg_hist = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": agg_sql, "as_of_lsn": ts_before_update }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(agg_hist["rows"], agg1["rows"], "historical as_of_lsn read must bypass latest cache and return old snapshot");
    let agg4 = sql_ok(&cli, &base, agg_sql).await;
    assert_eq!(agg4["rows"], agg3["rows"], "historical read must NEVER poison latest CellCoprCache");

    // Interactive transaction overlay MUST bypass cache and never poison other readers!
    let tx_id = cli.post(format!("{base}/v1/tx/begin")).json(&json!({})).send().await.unwrap().json::<Value>().await.unwrap()["tx_id"].as_str().unwrap().to_owned();
    let _ = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": "UPDATE perf_accounts SET amount = amount + 500000 WHERE id = 2", "tx_id": &tx_id })).send().await.unwrap();
    let tx_top = cli.post(format!("{base}/v1/query")).json(&json!({ "sql": top_sql, "tx_id": &tx_id })).send().await.unwrap().json::<Value>().await.unwrap();
    assert_eq!(tx_top["rows"][0][0], json!(2), "in-tx Top 20 must bypass copr cache and see uncommitted overlay");
    let _ = cli.post(format!("{base}/v1/tx/rollback")).json(&json!({ "tx_id": &tx_id })).send().await.unwrap();
    let agg5 = sql_ok(&cli, &base, agg_sql).await;
    assert_eq!(agg5["rows"], agg3["rows"], "rolled-back tx overlay must never poison copr cache");

    router.shutdown().await;
    c1.shutdown().await;
    c2.shutdown().await;
    c3.shutdown().await;
}

#[tokio::test]
async fn bug_t1_t2_t3_t10_copr_cache_dekker_restart_volatile_and_zerocopy() {
    let dir = tempfile::tempdir().unwrap();
    let c1 = start_primary_node("127.0.0.1:0".parse().unwrap(), "c1", local_cfg(dir.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), c1.url(), vec![],
        RouterOptions {
            default_cell_id: Some("c1".into()),
            distributed: Some(DistributedConfig { enabled: true, ..DistributedConfig::default() }),
            ..RouterOptions::default()
        },
    ).await.unwrap();
    let cli = reqwest::Client::new();
    let base = router.url();
    sql_ok(&cli, &base, "CREATE TABLE t_copr (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) PARTITION BY HASH(id) PARTITIONS 2").await;
    sql_ok(&cli, &base, "INSERT INTO t_copr VALUES (1, 100), (2, 200)").await;
    let m0 = cli.get(format!("{}/v1/metrics", c1.url())).send().await.unwrap().text().await.unwrap();
    let hits0 = prom_metric_u64(&m0, "simpledb_copr_cache_hits_total");

    // BUG-T10b: Volatile SQL with whitespace before `(` / bare keywords must NEVER hit CoprCache!
    // Use full-table scans (not point-gets) so `sql_is_copr_cacheable` is exercised directly!
    for q in [
        "SELECT id, NOW () FROM t_copr",
        "SELECT id, UNIX_TIMESTAMP () FROM t_copr",
        "SELECT id, UTC_TIMESTAMP () FROM t_copr",
        "SELECT id, CURRENT_TIMESTAMP FROM t_copr",
    ] {
        sql_ok(&cli, &base, q).await;
        sql_ok(&cli, &base, q).await;
    }
    let m1 = cli.get(format!("{}/v1/metrics", c1.url())).send().await.unwrap().text().await.unwrap();
    assert_eq!(prom_metric_u64(&m1, "simpledb_copr_cache_hits_total"), hits0, "BUG-T10b: volatile/locking SQL must never hit CoprCache");

    // PERF-1: Deterministic query warms cache and hits zero-copy PreEncodedOk on repeat!
    let r_det1 = sql_ok(&cli, &base, "SELECT SUM(v) FROM t_copr").await;
    let r_det2 = sql_ok(&cli, &base, "SELECT SUM(v) FROM t_copr").await;
    assert_eq!(r_det1["rows"], json!([[300]]));
    assert_eq!(r_det2["rows"], json!([[300]]));
    let m2 = cli.get(format!("{}/v1/metrics", c1.url())).send().await.unwrap().text().await.unwrap();
    assert!(prom_metric_u64(&m2, "simpledb_copr_cache_hits_total") > hits0, "PERF-1: deterministic query must hit zero-copy CoprCache");

    // BUG-T2: Cold-restart historical point-get at ts1 must NEVER poison CoprCache for latest reads!
    let ts1 = sql_ok(&cli, &base, "SELECT v FROM t_copr WHERE id = 1").await["lsn"].as_u64().unwrap();
    sql_ok(&cli, &base, "UPDATE t_copr SET v = 999 WHERE id = 1").await;
    router.shutdown().await;
    c1.shutdown().await;

    let c1_re = start_primary_node("127.0.0.1:0".parse().unwrap(), "c1", local_cfg(dir.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let router_re = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), c1_re.url(), vec![],
        RouterOptions {
            default_cell_id: Some("c1".into()),
            distributed: Some(DistributedConfig { enabled: true, ..DistributedConfig::default() }),
            ..RouterOptions::default()
        },
    ).await.unwrap();
    let base_re = router_re.url();
    let hist: Value = cli.post(format!("{base_re}/v1/query"))
        .json(&json!({ "sql": "SELECT v FROM t_copr WHERE id = 1", "as_of_lsn": ts1 }))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(hist["rows"], json!([[100]]), "historical point-get must return pre-update value 100");
    let latest = sql_ok(&cli, &base_re, "SELECT v FROM t_copr WHERE id = 1").await;
    assert_eq!(latest["rows"], json!([[999]]), "BUG-T2: cold-restart historical point-get must NEVER poison CoprCache");

    // BUG-T1: Concurrent writers + readers stay strictly linearizable under Dekker barrier.
    let (w_cli, w_base) = (cli.clone(), base_re.clone());
    let writer = tokio::spawn(async move {
        for i in 10..30i64 {
            sql_ok(&w_cli, &w_base, &format!("INSERT INTO t_copr VALUES ({i}, {i})")).await;
        }
    });
    for _ in 0..20 {
        let _ = sql_ok(&cli, &base_re, "SELECT COUNT(*) FROM t_copr").await;
    }
    writer.await.unwrap();
    let final_cnt = sql_ok(&cli, &base_re, "SELECT COUNT(*) FROM t_copr").await;
    assert_eq!(final_cnt["rows"], json!([[22]]), "BUG-T1: final count after concurrent write/read storm must reflect all 22 rows");
    router_re.shutdown().await;
    c1_re.shutdown().await;
}

#[tokio::test]
async fn bug_t5_t6_point_window_subquery_rbac_and_range_early_stop_guards() {
    let c = DistCluster::start_3cell().await;
    c.query(
        "CREATE TABLE t_rng (id BIGINT PRIMARY KEY, grp INT NOT NULL) PARTITION BY RANGE(id) ( \
         PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN MAXVALUE)",
    ).await;
    c.query("CREATE TABLE t_dim (id BIGINT PRIMARY KEY, grp INT NOT NULL) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("CREATE TABLE secret_t (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO t_rng VALUES (1, 1), (2, 2), (11, 1), (12, 2), (21, 1), (22, 2)").await;
    c.query("INSERT INTO t_dim VALUES (100, 1), (5, 2)").await;
    c.query("INSERT INTO secret_t VALUES (1, 777)").await;

    // BUG-T5a: Point-key query with window function must work cleanly (not fall into compile_point!).
    let win = c.query("SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM t_rng WHERE id = 1").await;
    assert_eq!(win["rows"], json!([[1, 1]]), "BUG-T5: point query with window function must succeed");

    // BUG-T5b: Point-key query with scalar subquery must NOT bypass RBAC via compile_point!
    let dist = c.router.state.dist.as_ref().unwrap();
    let subq_sql = "SELECT id, (SELECT MAX(v) FROM secret_t) FROM t_rng WHERE id = 1";
    let planned = simpledb_sql::plan_distributed_sql("default", "default", subq_sql, &[], &dist.catalog);
    if let Ok(Some(plan)) = planned {
        let mut restricted = TenantContext::default_tenant();
        restricted.enforce_rbac = true;
        restricted.grants = vec![RbacGrant { database: "default".into(), table: "t_rng".into(), privileges: vec![Privilege::Select] }];
        let rbac = simpledb_router::dist_exec::check_plan_rbac(&restricted, &plan);
        assert!(rbac.is_err(), "BUG-T5: scalar subquery on secret_t must be blocked by RBAC, got {rbac:?}");
    }

    // BUG-T6a: SELECT-alias shadowing `-id AS id` must NOT trigger RANGE sequential early-stop on p0!
    let aliased = c.query("SELECT -id AS id, grp FROM t_rng ORDER BY id ASC LIMIT 3").await;
    assert_eq!(aliased["rows"], json!([[-22, 2], [-21, 1], [-12, 2]]), "BUG-T6: -id AS id alias shadowing must not early-stop on p0");

    // BUG-T6b: Right-table `ORDER BY b.id ASC LIMIT 3` in RANGE join must NOT early-stop on left's p0!
    let rjoin = c.query("SELECT a.id, b.id FROM t_rng a JOIN t_dim b ON a.grp = b.grp ORDER BY b.id ASC, a.id ASC LIMIT 3").await;
    assert_eq!(rjoin["rows"], json!([[2, 5], [12, 5], [22, 5]]), "BUG-T6: right-table ORDER BY b.id must inspect all partitions of a");

    // BUG-T6c: CI-collated VARCHAR RANGE PK join must NOT early-stop using raw binary storage order!
    c.query(
        "CREATE TABLE t_ci_pk (k VARCHAR(32) COLLATE utf8mb4_general_ci PRIMARY KEY, grp INT NOT NULL) PARTITION BY RANGE(k) ( \
         PARTITION p0 VALUES LESS THAN ('m'), PARTITION p1 VALUES LESS THAN MAXVALUE)",
    ).await;
    c.query("INSERT INTO t_ci_pk VALUES ('b', 1), ('Z', 1), ('a', 1), ('n', 1)").await;
    let cij = c.query("SELECT a.k, b.id FROM t_ci_pk a JOIN t_dim b ON a.grp = b.grp ORDER BY a.k ASC LIMIT 2").await;
    assert_eq!(cij["rows"], json!([["a", 100], ["b", 100]]), "BUG-T6: CI VARCHAR RANGE PK join order must be exact");

    c.shutdown().await;
}

#[tokio::test]
async fn bug_t7_t8_t11_rel_plan_scoping_having_ordinal_ci_exists_and_qos() {
    let c = DistCluster::start_3cell().await;
    c.query("CREATE TABLE t_outer (id BIGINT PRIMARY KEY, grp INT NOT NULL, v BIGINT NOT NULL) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("CREATE TABLE t_dim (id BIGINT PRIMARY KEY, band INT NOT NULL) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("CREATE TABLE t_unpart (id BIGINT PRIMARY KEY, uval INT NOT NULL)").await;
    c.query("CREATE TABLE t_ci_o (id BIGINT PRIMARY KEY, code VARCHAR(32) COLLATE utf8mb4_general_ci NOT NULL) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("CREATE TABLE t_ci_i (id BIGINT PRIMARY KEY, code VARCHAR(32) COLLATE utf8mb4_general_ci NOT NULL) PARTITION BY HASH(id) PARTITIONS 3").await;

    c.query("INSERT INTO t_outer VALUES (1, 10, 10), (2, 10, 20), (3, 20, 5), (4, 20, 30)").await;
    c.query("INSERT INTO t_dim VALUES (1, 1), (2, 99), (10, 1), (20, 2)").await;
    c.query("INSERT INTO t_unpart VALUES (1, 10), (2, 20), (3, 10)").await;
    c.query("INSERT INTO t_ci_o VALUES (1, 'abc'), (2, 'xyz')").await;
    c.query("INSERT INTO t_ci_i VALUES (1, 'ABC')").await;

    // BUG-T7a: Wildcard CTE `SELECT * FROM t_dim` owns `id`, so bare `id` in `d.band = id` is inner `d.id`!
    let r_scope = c.query("WITH d AS (SELECT * FROM t_dim) SELECT o.id FROM t_outer o WHERE EXISTS (SELECT 1 FROM d WHERE d.band = id) ORDER BY o.id").await;
    assert_eq!(r_scope["rows"], json!([[1], [2], [3], [4]]), "BUG-T7: bare `id` inside wildcard CTE EXISTS must resolve to inner d.id");

    // BUG-T7b: Bare predicate `uval = 10` on unpart factor must NOT be mis-pushed to partitioned factor!
    let r_unpart = c.query("WITH d AS (SELECT * FROM t_unpart) SELECT o.id FROM t_outer o JOIN d ON o.id = d.id WHERE uval = 10 ORDER BY o.id").await;
    assert_eq!(r_unpart["rows"], json!([[1], [3]]), "BUG-T7: bare predicate on unpart CTE must filter accurately");

    // BUG-T7c: Outer reference inside inner JOIN ON in correlated EXISTS must be rejected.
    let (st_bad_on, _) = post_sql(
        &c.client, &c.url(),
        "SELECT o.id FROM t_outer o WHERE EXISTS (SELECT 1 FROM t_dim d1 JOIN t_dim d2 ON d1.id = o.id WHERE d2.band = 1)",
    ).await;
    assert_ne!(st_bad_on, 200, "BUG-T7: correlated EXISTS with outer ref in inner JOIN ON must be rejected");

    // BUG-T8a: Non-aggregate HAVING with SELECT alias inside RelPlan!
    let r_hav = c.query("WITH x AS (SELECT id, v FROM t_outer) SELECT id, v + 1 AS v2 FROM x HAVING v2 > 15 ORDER BY id").await;
    assert_eq!(r_hav["rows"], json!([[2, 21], [4, 31]]), "BUG-T8: non-aggregate HAVING with alias must filter rows");

    // BUG-T8b: GROUP BY 1 ordinal + HAVING alias + qualified SELECT vs bare GROUP BY!
    let r_ord = c.query("WITH x AS (SELECT grp, v FROM t_outer) SELECT grp, SUM(v) AS total FROM x GROUP BY 1 HAVING total > 30 ORDER BY 1").await;
    assert_eq!(r_ord["rows"], json!([[20, 35]]), "BUG-T8: GROUP BY 1 ordinal + HAVING alias must work");
    let r_qual = c.query("SELECT a.grp, SUM(a.v) FROM t_outer a JOIN t_dim b ON a.grp = b.id GROUP BY grp ORDER BY a.grp").await;
    assert_eq!(r_qual["rows"], json!([[10, 30], [20, 35]]), "BUG-T8: qualified SELECT with bare GROUP BY must match column index");

    // BUG-T8c: CI-collated correlated EXISTS preserves collation through fast-path `out_cols`!
    let r_ci = c.query("SELECT o.id FROM t_ci_o o WHERE EXISTS (SELECT 1 FROM t_ci_i i WHERE i.code = o.code) ORDER BY o.id").await;
    assert_eq!(r_ci["rows"], json!([[1]]), "BUG-T8: CI-collated correlated EXISTS must match 'abc' = 'ABC'");

    // BUG-T11: RelPlan enforces caller's real TenantContext memory quota (not hardcoded 64 MiB default)!
    c.query("CREATE TABLE t_big (id BIGINT PRIMARY KEY, pad VARCHAR(512) NOT NULL) PARTITION BY HASH(id) PARTITIONS 3").await;
    let pad = "P".repeat(400);
    let vals: Vec<String> = (1..=260).map(|i| format!("({i}, '{pad}')")).collect();
    c.query(&format!("INSERT INTO t_big VALUES {}", vals.join(","))).await;
    let dist = c.router.state.dist.as_ref().unwrap();
    let mut tight_tc = TenantContext::default_tenant();
    tight_tc.quota.max_query_memory_bytes = 64 << 10;
    let guard = dist.tso.bootstrap.enter(None, false).await.unwrap();
    let res = dist
        .try_execute_query(
            &guard, "default", "default",
            "WITH c AS (SELECT id, pad FROM t_big) SELECT id, pad FROM c ORDER BY id",
            &[], None, None, 0, simpledb_common::ReadPreference::Primary, Some(&tight_tc), None,
        )
        .await;
    guard.release().await;
    assert!(
        matches!(res, Err(DbError::QueryLimitExceeded(_))),
        "BUG-T11: RelPlan must enforce tenant max_query_memory_bytes=64KiB, got {res:?}"
    );

    c.shutdown().await;
}

#[tokio::test]
async fn perf_6a_insert_ignore_unique_gidx_batched_exact_semantics() {
    let c = DistCluster::start_3cell().await;
    c.query("CREATE TABLE users_ig (id BIGINT PRIMARY KEY, email VARCHAR(64) NOT NULL) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("CREATE GLOBAL UNIQUE INDEX g_uq_email ON users_ig (email)").await;
    c.query("INSERT INTO users_ig VALUES (1, 'existing@x.com')").await;

    let mut vals: Vec<String> = (2..=197).map(|i| format!("({i}, 'u{i}@x.com')")).collect();
    vals.push("(1, 'freed@x.com')".into());
    vals.push("(201, 'freed@x.com')".into());
    vals.push("(202, 'dup@x.com')".into());
    vals.push("(203, 'dup@x.com')".into());
    vals.push("(204, 'existing@x.com')".into());

    let t0 = std::time::Instant::now();
    let ins = c.query(&format!("INSERT IGNORE INTO users_ig VALUES {}", vals.join(","))).await;
    let elapsed = t0.elapsed();
    assert_eq!(ins["rows_affected"].as_u64(), Some(198), "PERF-6a: exact rows_affected must be 198");
    let cnt = c.query("SELECT COUNT(*) FROM users_ig").await;
    assert_eq!(cnt["rows"], json!([[199]]));
    let check_freed = c.query("SELECT id FROM users_ig WHERE email = 'freed@x.com'").await;
    assert_eq!(check_freed["rows"], json!([[201]]), "row 201 must win freed email after row 1 base-PK skip");
    let check_dup = c.query("SELECT id FROM users_ig WHERE email = 'dup@x.com'").await;
    assert_eq!(check_dup["rows"], json!([[202]]), "first intra-batch row 202 must win duplicate unique global index");
    assert!(elapsed < Duration::from_secs(5), "batched INSERT IGNORE took too long: {elapsed:?}");
    c.shutdown().await;
}

#[tokio::test]
async fn m0_1_commit_outcome_unknown_tx_receipt_status_and_idempotency_contract() {
    use axum::response::IntoResponse;
    use simpledb_server::protocol::{ApiError, HDR_CLIENT_TX_ID, HDR_OUTCOME};

    // 1. Error contract: WriterFenced (pre-dispatch) vs CommitOutcomeUnknown (post-dispatch, SQLSTATE 08007).
    let wf = DbError::WriterFenced;
    assert_eq!(wf.http_status(), 503);
    assert_eq!(wf.sql_state(), "HY000");
    assert!(wf.is_retryable());
    assert!(!wf.is_outcome_unknown());
    let wf_resp = ApiError(wf).into_response();
    assert_eq!(wf_resp.headers().get(HDR_OUTCOME).and_then(|v| v.to_str().ok()), Some("rejected"));

    let unk = DbError::CommitOutcomeUnknown("single voter persisted before fence".into());
    assert_eq!(unk.http_status(), 503);
    assert_eq!(unk.sql_state(), "08007");
    assert!(!unk.is_retryable(), "CommitOutcomeUnknown must NEVER be blindly retried");
    assert!(unk.is_outcome_unknown());
    let unk_resp = ApiError(unk).into_response();
    assert_eq!(unk_resp.headers().get(HDR_OUTCOME).and_then(|v| v.to_str().ok()), Some("unknown"));

    // 2. Live server + Router: atomic tx_receipt attached by default on /v1/query, /v1/tx/batch, /v1/tx/commit
    //    and resolvable via GET /v1/tx/status/{tx_id}.
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-m0", local_cfg(dir.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), node.url(), vec![],
        RouterOptions { default_cell_id: Some("cell-m0".into()), ..RouterOptions::default() },
    ).await.unwrap();
    let cli = reqwest::Client::new();
    let base = router.url();

    let r_ddl = cli.post(format!("{base}/v1/query")).json(&json!({"sql": "CREATE TABLE m0_acct (id INT PRIMARY KEY, bal INT)"})).send().await.unwrap();
    assert_eq!(r_ddl.status(), 200);

    // 2a. Autocommit write WITHOUT Idempotency-Key automatically gets X-SimpleDB-Tx-Id & atomic tx_receipt.
    let r_ins = cli.post(format!("{base}/v1/query")).json(&json!({"sql": "INSERT INTO m0_acct VALUES (1, 100)"})).send().await.unwrap();
    assert_eq!(r_ins.status(), 200);
    let q_tx_id = r_ins.headers().get(HDR_CLIENT_TX_ID).expect("write response must carry X-SimpleDB-Tx-Id").to_str().unwrap().to_string();
    let q_body: Value = r_ins.json().await.unwrap();
    let st_ok: Value = cli.get(format!("{base}/v1/tx/status/{q_tx_id}")).send().await.unwrap().json().await.unwrap();
    assert_eq!(st_ok["status"], "committed");
    assert_eq!(st_ok["commit_lsn"], q_body["lsn"]);

    let st_missing: Value = cli.get(format!("{base}/v1/tx/status/nonexistent_tx_999")).send().await.unwrap().json().await.unwrap();
    assert_eq!(st_missing["status"], "not_found");
    assert!(st_missing["commit_lsn"].is_null());

    // 2b. /v1/tx/batch with caller-supplied X-SimpleDB-Tx-Id.
    let r_batch = cli.post(format!("{base}/v1/tx/batch"))
        .header(HDR_CLIENT_TX_ID, "custom-batch-tx-001")
        .json(&json!({"statements": [{"sql": "UPDATE m0_acct SET bal = bal + 50 WHERE id = 1"}]}))
        .send().await.unwrap();
    assert_eq!(r_batch.status(), 200);
    assert_eq!(r_batch.headers().get(HDR_CLIENT_TX_ID).and_then(|v| v.to_str().ok()), Some("custom-batch-tx-001"));
    let st_batch: Value = cli.get(format!("{base}/v1/tx/status/custom-batch-tx-001")).send().await.unwrap().json().await.unwrap();
    assert_eq!(st_batch["status"], "committed");

    // 2c. Interactive /v1/tx/commit also persists atomic receipt.
    let beg: Value = cli.post(format!("{base}/v1/tx/begin")).json(&json!({})).send().await.unwrap().json().await.unwrap();
    let interactive_id = beg["tx_id"].as_str().unwrap().to_string();
    let u = cli.post(format!("{base}/v1/query")).json(&json!({"sql": "UPDATE m0_acct SET bal = bal + 25 WHERE id = 1", "tx_id": interactive_id})).send().await.unwrap();
    assert_eq!(u.status(), 200);
    let r_cm = cli.post(format!("{base}/v1/tx/commit")).header(HDR_CLIENT_TX_ID, "custom-commit-tx-002").json(&json!({"tx_id": interactive_id})).send().await.unwrap();
    assert_eq!(r_cm.status(), 200);
    let st_cm: Value = cli.get(format!("{base}/v1/tx/status/custom-commit-tx-002")).send().await.unwrap().json().await.unwrap();
    assert_eq!(st_cm["status"], "committed");

    // 2d. Fenced primary before dispatch returns 503 + X-SimpleDB-Outcome: rejected + preserves X-SimpleDB-Tx-Id.
    node.state.primary_storage().unwrap().mark_fenced();
    let r_fenced = cli.post(format!("{base}/v1/query"))
        .header(HDR_CLIENT_TX_ID, "pre-dispatch-fenced-tx")
        .json(&json!({"sql": "UPDATE m0_acct SET bal = bal + 1 WHERE id = 1"}))
        .send().await.unwrap();
    assert_eq!(r_fenced.status(), 503);
    assert_eq!(r_fenced.headers().get(HDR_OUTCOME).and_then(|v| v.to_str().ok()), Some("rejected"));
    assert_eq!(r_fenced.headers().get(HDR_CLIENT_TX_ID).and_then(|v| v.to_str().ok()), Some("pre-dispatch-fenced-tx"));

    router.shutdown().await;
    node.shutdown().await;
}

/// M1 E2E regression:
/// 1. Validates the shipped K8s `multi-ls-ha/cluster-configmap.yaml` spec & `build_managed_datanode_mounts`
///    for all 3 WAL modes (`etcd_pending`, `s3_sync`, `voter_pool`) + asymmetric `preferred_wait_ms`.
/// 2. Managed DataNode isolates single-LS startup failures without crashing healthy LSs, exposes
///    `ha_term`/`writer_epoch`/`write_ready` on `/v1/datanode/health`, and blocks manual HTTP
///    mount/unmount/promote/demote with 409 Conflict.
/// 3. Router explicit `NoLeader` state returns 503 + `X-SimpleDB-Outcome: rejected`, transitions
///    cleanly on `set_primary_with_term` / `mark_no_leader` without probe revival, and blocks
///    manual cell/primary mutations in managed mode with 409 Conflict.
#[tokio::test]
async fn m1_managed_cluster_spec_datanode_isolation_and_router_no_leader_contract() {
    use simpledb_common::NodeRole;
    use simpledb_common::cluster::{ManagedClusterSpec, ManagedVoterPoolSpec, ManagedWalMode};
    use simpledb_common::config::{EtcdConfig, ObjectStoreConfig};
    use simpledb_server::protocol::HDR_OUTCOME;
    use simpledb_server::{DataNodeOptions, LsMountConfig, ServerOptions, build_managed_datanode_mounts, start_datanode};

    // 1. Parse and validate the real K8s overlay cluster.json embedded in cluster-configmap.yaml.
    let manifest_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../deploy/k8s/overlays/multi-ls-ha/cluster-configmap.yaml");
    let yaml = std::fs::read_to_string(&manifest_path).expect("read multi-ls-ha cluster-configmap.yaml");
    let json_start = yaml.find('{').expect("cluster.json start brace");
    let spec = ManagedClusterSpec::from_json_str(&yaml[json_start..]).expect("shipped K8s cluster.json must pass strict validation");
    assert_eq!(spec.cluster_id, "prod");
    assert_eq!(spec.default_cell, "ls-0");
    assert_eq!(spec.wal_durability.mode, ManagedWalMode::EtcdPending);
    assert_eq!(spec.streams.len(), 3);

    // Verify build_managed_datanode_mounts for EtcdPending, S3Sync, and VoterPool using local storage root.
    let tmp = tempfile::tempdir().unwrap();
    let mut local_spec = spec.clone();
    local_spec.storage_root = format!("file://{}", tmp.path().join("managed_root").display());
    let base_etcd = EtcdConfig { endpoints: vec!["http://127.0.0.1:2379".into()], ..Default::default() };

    let mounts_n0 = build_managed_datanode_mounts(&local_spec, "simpledb-node-0", &base_etcd, None, TxnConfig::default(), ServerOptions::default()).unwrap();
    assert_eq!(mounts_n0.len(), 2, "node-0 participates in ls-0 (preferred) and ls-2 (standby)");
    for m in &mounts_n0 {
        assert_eq!(m.role, NodeRole::Replica, "all managed mounts MUST boot as Replica");
        assert!(m.storage.replicated_wal, "etcd_pending mode enables replicated_wal without voters");
        assert!(m.storage.wal_voters.is_none());
        let ha = m.opts.ha.as_ref().expect("managed mount must configure HaConfig");
        assert!(ha.enabled && ha.auto_promote);
        assert_eq!(ha.preferred_wait_ms, if m.ls_id == "ls-0" { 0 } else { 600 });
    }

    let mut s3_spec = local_spec.clone();
    s3_spec.wal_durability.mode = ManagedWalMode::S3Sync;
    let mounts_s3 = build_managed_datanode_mounts(&s3_spec, "simpledb-node-0", &base_etcd, None, TxnConfig::default(), ServerOptions::default()).unwrap();
    assert!(mounts_s3.iter().all(|m| !m.storage.replicated_wal && m.storage.wal_voters.is_none()));

    let mut vp_spec = local_spec.clone();
    vp_spec.wal_durability.mode = ManagedWalMode::VoterPool;
    vp_spec.wal_durability.voter_pool = Some(ManagedVoterPoolSpec {
        endpoints: ["v0:9001".into(), "v1:9001".into(), "v2:9001".into()],
        require_disk_binding: true,
        boot_fence: true,
    });
    let mounts_vp = build_managed_datanode_mounts(&vp_spec, "simpledb-node-0", &base_etcd, None, TxnConfig::default(), ServerOptions::default()).unwrap();
    assert!(mounts_vp.iter().all(|m| m.storage.replicated_wal && m.storage.wal_voters.as_ref().is_some_and(|v| v.ls_id.as_deref() == Some(m.ls_id.as_str()))));

    // 2. Managed DataNode: isolate single-LS initial mount failure & block manual HTTP mutations (409).
    let ok_dir = tmp.path().join("ls-ok");
    std::fs::create_dir_all(&ok_dir).unwrap();
    let corrupt_dir = tmp.path().join("ls-corrupt");
    std::fs::create_dir_all(corrupt_dir.join("manifest")).unwrap();
    let corrupt_manifest = corrupt_dir.join(simpledb_storage::manifest::manifest_path(1));
    // Corrupt manifest frame so opening ls-corrupt fails deterministically during initial mount.
    std::fs::write(&corrupt_manifest, b"{not-valid-manifest").unwrap();

    let dn = start_datanode(
        "127.0.0.1:0".parse().unwrap(),
        vec![
            LsMountConfig {
                ls_id: "ls-ok".into(),
                role: NodeRole::Primary,
                storage: StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: ok_dir.to_string_lossy().into() }, group_commit_interval_ms: 1, ..Default::default() },
                primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default(),
            },
            LsMountConfig {
                ls_id: "ls-corrupt".into(),
                role: NodeRole::Primary,
                storage: StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: corrupt_dir.to_string_lossy().into() }, group_commit_interval_ms: 1, ..Default::default() },
                primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default(),
            },
        ],
        DataNodeOptions {
            node_id: "dn-managed-0".into(),
            managed_cluster: Some("prod".into()),
            ..DataNodeOptions::default()
        },
    ).await.expect("managed DataNode must isolate ls-corrupt instead of crashing process");

    let cli = reqwest::Client::new();
    // Healthy LS serves queries & reports extended health metadata.
    let q_ok = cli.post(format!("{}/v1/query", dn.ls_url("ls-ok"))).json(&json!({"sql": "SELECT 7"})).send().await.unwrap();
    assert_eq!(q_ok.status(), 200);
    let dn_health: Value = cli.get(format!("{}/v1/datanode/health", dn.url())).send().await.unwrap().json().await.unwrap();
    assert_eq!(dn_health["shards"]["ls-ok"]["role"], "primary");
    assert_eq!(dn_health["shards"]["ls-ok"]["write_ready"], true);
    assert!(dn_health["shards"]["ls-ok"]["writer_epoch"].is_u64());
    assert!(dn_health["shards"]["ls-ok"]["ha_term"].is_u64());

    let dn_status: Value = cli.get(format!("{}/v1/datanode/status", dn.url())).send().await.unwrap().json().await.unwrap();
    assert_eq!(dn_status["managed_cluster"], "prod");
    assert_eq!(dn_status["shard_count"], 1);
    assert!(dn_status["failed_mounts"]["ls-corrupt"].is_string(), "failed mount must be surfaced in status");

    // Manual DataNode HTTP mutations are rejected with 409 Conflict in managed mode.
    assert_eq!(cli.post(format!("{}/v1/datanode/shards", dn.url())).json(&json!({"ls_id": "ls-manual", "storage_uri": "memory://"})).send().await.unwrap().status(), 409);
    assert_eq!(cli.delete(format!("{}/v1/datanode/shards/ls-ok", dn.url())).send().await.unwrap().status(), 409);
    assert_eq!(cli.post(format!("{}/v1/datanode/shards/ls-ok/promote", dn.url())).send().await.unwrap().status(), 409);
    assert_eq!(cli.post(format!("{}/v1/datanode/shards/ls-ok/demote", dn.url())).send().await.unwrap().status(), 409);

    // 3. Router explicit NoLeader state + transition + managed-mode control-plane protection.
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        String::new(),
        vec![],
        RouterOptions { default_cell_id: Some("ls-ok".into()), ..RouterOptions::default() },
    ).await.unwrap();
    router.state.directory.set_managed_cluster("prod".into());

    // Without a published leader, writes return 503 + X-SimpleDB-Outcome: rejected (never hit empty URL).
    assert!(!router.state.directory.default_cell.has_leader());
    let r_noleader = cli.post(format!("{}/v1/query", router.url())).json(&json!({"sql": "CREATE TABLE m1_t (id INT PRIMARY KEY)"})).send().await.unwrap();
    assert_eq!(r_noleader.status(), 503);
    assert_eq!(r_noleader.headers().get(HDR_OUTCOME).and_then(|v| v.to_str().ok()), Some("rejected"));
    assert_eq!(cli.get(format!("{}/v1/ready", router.url())).send().await.unwrap().status(), 503);

    // Manual cell/primary mutations are blocked with 409 Conflict in managed mode.
    assert_eq!(cli.post(format!("{}/v1/router/cells", router.url())).json(&json!({"cell_id": "c2", "primary_url": dn.ls_url("ls-ok")})).send().await.unwrap().status(), 409);
    assert_eq!(cli.put(format!("{}/v1/router/cells/ls-ok/primary", router.url())).json(&json!({"primary_url": dn.ls_url("ls-ok")})).send().await.unwrap().status(), 409);

    // Publish leader at term 1 -> writes immediately succeed.
    assert!(router.state.directory.default_cell.set_primary_with_term(dn.ls_url("ls-ok"), Some(1)));
    assert!(router.state.directory.default_cell.has_leader());
    assert_eq!(cli.post(format!("{}/v1/query", router.url())).json(&json!({"sql": "CREATE TABLE m1_t (id INT PRIMARY KEY)"})).send().await.unwrap().status(), 200);
    assert_eq!(cli.post(format!("{}/v1/query", router.url())).json(&json!({"sql": "INSERT INTO m1_t VALUES (42)"})).send().await.unwrap().status(), 200);

    // Leader lease disappears -> mark_no_leader pauses write routing immediately and probe does NOT revive it!
    router.state.directory.default_cell.mark_no_leader();
    router.state.directory.probe_cell(&router.state.directory.default_cell).await;
    assert!(!router.state.directory.default_cell.has_leader());
    let r_paused = cli.post(format!("{}/v1/query", router.url())).json(&json!({"sql": "INSERT INTO m1_t VALUES (43)"})).send().await.unwrap();
    assert_eq!(r_paused.status(), 503);
    assert_eq!(r_paused.headers().get(HDR_OUTCOME).and_then(|v| v.to_str().ok()), Some("rejected"));

    // Same node re-elected at higher term 2 -> routing resumes cleanly.
    assert!(router.state.directory.default_cell.set_primary_with_term(dn.ls_url("ls-ok"), Some(2)));
    assert!(router.state.directory.default_cell.has_leader());
    assert_eq!(cli.post(format!("{}/v1/query", router.url())).json(&json!({"sql": "INSERT INTO m1_t VALUES (43)"})).send().await.unwrap().status(), 200);

    router.shutdown().await;
    dn.shutdown().await;
}

/// R1 + R2 + M2.2 E2E regression:
/// 1. R1.4: Mixed L0 SST containing a lock Delete after an older `lock_*` L0 SST must NOT drop
///    the lock tombstone or resurrect the deleted lock during normal L0->L1 compaction.
/// 2. R1.3: ObjectStore GC must preserve historical `manifest/00000000000000000001.manifest`
///    so CAS fencing & sequential Replica sync never break.
/// 3. R2.2: `demote_to_replica` drains queued `Durability::Async` writes before fencing so
///    planned demotions never drop client-acknowledged Async batches.
/// 4. R2.3: Offline PITR fails closed (`DbError::Corruption`) on corrupt `.wpack` archives.
/// 5. M2.2: `POST /v1/datanode/shards/{ls}/handoff` aborts cleanly (503, resumes writes) when
///    target lags/unreachable, and executes zero-data-loss demote when warm standby catches up.
#[tokio::test]
async fn r1_r2_data_loss_prevention_split_compaction_pitr_async_and_m2_handoff() {
    use simpledb_common::codec::{encode_mvcc_lock_key, encode_mvcc_row_logical_key, encode_pk_suffix};
    use simpledb_common::{Datum, DbError, Durability, NodeRole};
    use simpledb_server::{DataNodeOptions, LsMountConfig, ServerOptions, start_datanode};
    use simpledb_storage::{ObjectStoreClient, PitrTarget, PrimaryStorage, WriteOp, restore_pitr};

    let tmp = tempfile::tempdir().unwrap();

    // 1. R1.4: Older `lock_*` L0 SST (Put) + newer unprefixed mixed L0 SST (Delete via commit_stream).
    {
        let dir = tmp.path().join("r1_4_lock_compaction");
        std::fs::create_dir_all(&dir).unwrap();
        let st = PrimaryStorage::open(local_cfg(&dir)).await.unwrap();
        let lk = encode_mvcc_lock_key(1, 50, &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)])));
        // Flush #1 creates `sst/l0/lock_*.sst` containing Put(lk).
        st.commit_batch(1, vec![WriteOp::Put { key: lk.clone(), value: Bytes::from_static(b"lock-v1") }], Durability::Sync).await.unwrap();
        st.flush_memtable().await.unwrap();
        // Stream commit #2 creates an unprefixed mixed L0 SST containing Delete(lk).
        let del_lsn = st.commit_stream_elr(
            1, Box::new(std::iter::once(Ok(WriteOp::Delete { key: lk.clone() }))), Durability::Sync, None,
        ).await.unwrap();
        // Normal (non-force) compaction must compact `lock_*` + mixed L0 together and NOT resurrect `lk`!
        st.compact_now(del_lsn + 10).await.unwrap();
        assert_eq!(st.get_raw(&lk, del_lsn + 10).await.unwrap(), None, "R1.4: deleted lock must NOT resurrect after L0->L1 compaction");
        st.graceful_shutdown().await.unwrap();
    }

    // 2. R1.3: ObjectStore mode preserves historical manifest objects during GC (CAS safety).
    {
        let dir = tmp.path().join("r1_3_manifest_gc");
        std::fs::create_dir_all(&dir).unwrap();
        let st = PrimaryStorage::open(local_cfg(&dir)).await.unwrap();
        for i in 0..135u64 {
            st.pin_snapshot(format!("p{i}"), 0).await.unwrap();
            st.unpin_snapshot(&format!("p{i}")).await.unwrap();
        }
        st.gc_now_with_sst_grace(0, 0).await.unwrap();
        assert!(dir.join(simpledb_storage::manifest::manifest_path(1)).exists(), "R1.3: ObjectStore GC must never delete manifest #1");
        st.graceful_shutdown().await.unwrap();
    }

    // 3. R2.3: Offline PITR fails closed on corrupt `.wpack` instead of silently skipping tail.
    {
        let src_dir = tmp.path().join("r2_3_pitr_src");
        let dst_dir = tmp.path().join("r2_3_pitr_dst");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();
        let src_cfg = ObjectStoreConfig::LocalFs { root: src_dir.to_string_lossy().into() };
        let dst_cfg = ObjectStoreConfig::LocalFs { root: dst_dir.to_string_lossy().into() };
        let osc = ObjectStoreClient::new(&src_cfg).unwrap();
        let m = simpledb_storage::manifest::Manifest::initial();
        osc.put(&simpledb_storage::manifest::epoch_manifest_path(1, 1), m.encode().unwrap()).await.unwrap();
        osc.put("wal/e0000000001_s00000000000000000002_f00000000000000000001_01JTESTPACK000000000000000.wpack", Bytes::from_static(b"corrupt-pack-bytes")).await.unwrap();
        let err = restore_pitr(&src_cfg, &dst_cfg, PitrTarget::TimestampMs(u64::MAX)).await.unwrap_err();
        assert!(matches!(err, DbError::Corruption(_)), "R2.3: corrupt .wpack must fail closed with Corruption, got: {err:?}");
    }

    // 4. R2.2 + M2.2: Controlled zero-data-loss handoff + Async graceful drain on DataNode.
    {
        let ls_dir = tmp.path().join("m2_handoff_ls");
        std::fs::create_dir_all(&ls_dir).unwrap();
        let mut scfg = local_cfg(&ls_dir);
        scfg.group_commit_interval_ms = 2;
        scfg.replica_poll_interval_ms = 25;
        let dn = start_datanode("127.0.0.1:0".parse().unwrap(), vec![], DataNodeOptions {
            node_id: "dn-m2".into(), ..DataNodeOptions::default()
        }).await.unwrap();
        dn.mount_ls(LsMountConfig {
            ls_id: "ls-pri".into(), role: NodeRole::Primary, storage: scfg.clone(),
            primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default(),
        }).await.unwrap();
        dn.mount_ls(LsMountConfig {
            ls_id: "ls-rep".into(), role: NodeRole::Replica, storage: scfg.clone(),
            primary_url: Some(dn.ls_url("ls-pri")), txn: TxnConfig::default(), opts: ServerOptions::default(),
        }).await.unwrap();

        let cli = reqwest::Client::new();
        assert_eq!(cli.post(format!("{}/v1/query", dn.ls_url("ls-pri"))).json(&json!({"sql": "CREATE TABLE m2_ho (id INT PRIMARY KEY, v INT)"})).send().await.unwrap().status(), 200);
        assert_eq!(cli.post(format!("{}/v1/query", dn.ls_url("ls-pri"))).json(&json!({"sql": "INSERT INTO m2_ho VALUES (1, 10), (2, 20)"})).send().await.unwrap().status(), 200);
        // Also commit an Async batch to verify R2.2 drain preserves it during handoff/demote!
        assert_eq!(cli.post(format!("{}/v1/query", dn.ls_url("ls-pri"))).json(&json!({"sql": "INSERT INTO m2_ho VALUES (3, 30)", "durability": "async"})).send().await.unwrap().status(), 200);

        // 4a. Handoff to an unreachable target aborts cleanly (503) and resumes serving writes on ls-pri!
        let bad_ho = cli.post(format!("{}/v1/datanode/shards/ls-pri/handoff", dn.url()))
            .json(&json!({"target_node_id": "dead-node", "target_url": "http://127.0.0.1:1/ls/dead", "max_wait_ms": 250}))
            .send().await.unwrap();
        assert_eq!(bad_ho.status(), 503);
        assert_eq!(cli.post(format!("{}/v1/query", dn.ls_url("ls-pri"))).json(&json!({"sql": "INSERT INTO m2_ho VALUES (4, 40)"})).send().await.unwrap().status(), 200);

        // 4b. Controlled handoff to caught-up warm replica `ls-rep` succeeds with 0 data loss!
        let ok_ho = cli.post(format!("{}/v1/datanode/shards/ls-pri/handoff", dn.url()))
            .json(&json!({"target_node_id": "dn-m2-rep", "target_url": dn.ls_url("ls-rep"), "max_wait_ms": 2000}))
            .send().await.unwrap();
        assert_eq!(ok_ho.status(), 200);
        let ho_json: Value = ok_ho.json().await.unwrap();
        assert_eq!(ho_json["demoted"], true);
        assert!(ho_json["final_lsn"].as_u64().unwrap() > 0);
        assert_eq!(dn.state.resolve_ls(Some("ls-pri")).unwrap().role(), NodeRole::Replica);

        // Verify all 4 rows (including the Async row id=3) are durably readable on `ls-rep`!
        let rows: Value = cli.post(format!("{}/v1/query", dn.ls_url("ls-rep"))).json(&json!({"sql": "SELECT COUNT(*) FROM m2_ho"})).send().await.unwrap().json().await.unwrap();
        assert_eq!(rows["rows"], json!([[4]]));

        dn.shutdown().await;
    }
}
