//! Reproducing regression tests for SimpleDB v3.0 critical bug audit fixes.
mod common;
use common::local_cfg;
use bytes::Bytes;
use serde_json::{Value, json};
use simpledb_catalog::{CatalogManager, ColumnDef, HashAlgo, PartitionSpec, TableSchema, TenantRegistry};
use simpledb_common::codec::{
    encode_mvcc_data_key, encode_mvcc_lock_key, encode_mvcc_row_logical_key, encode_mvcc_write_key, encode_mvcc_write_table_prefix, encode_pk_suffix, prefix_end,
};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{ApiKeyRole, Collation, DataType, Datum, DbError, Durability, Privilege, RbacGrant, RbacRole, TenantContext};
use simpledb_server::start_primary_node;
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::manifest::{ColumnFamily, classify_cf};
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

#[test]
fn review_p0_2_cloud_prefix_isolation() {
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
}

#[tokio::test]
async fn review_p1_1_incremental_mnf4_history_decode() {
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
async fn phase_d1_pt_proj_cache_schema_fp_isolation() {
    use simpledb_sql::dist_cell::{cell_execute_select_with_overlay, encode_row_inline};
    use std::collections::HashMap;
    let storage = PrimaryStorage::open(StorageConfig { object_store: ObjectStoreConfig::Memory, ..StorageConfig::default() }).await.unwrap();
    let perc = PercolatorStorage::new(storage.clone());
    let mk_col = |id: u16, name: &str, dt: DataType| ColumnDef {
        col_id: id, name: name.into(), data_type: dt, declared_type: None, nullable: false,
        default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None, collation: Collation::Utf8mb4Bin, comment: None,
    };
    // Two independent schemas with IDENTICAL (table_id=500, schema_version=1) but swapped column order!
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
async fn phase_e3_o1_catalog_compiled_join_and_projection() {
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
    assert!(cache.apply_incremental_delete("acme", "sales", "items"));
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
    cache.replace_snapshot(5, vec![mk_meta(5)]);
    assert_eq!(cache.cached_version(), 5);
    assert_eq!(cache.get_cached("acme", "db1", "orders").unwrap().schema_version, 5);
    // Older snapshot (ver=3) must NOT rewind cached_version or drop newer entries.
    cache.replace_snapshot(3, vec![]);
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
async fn phase_f3c_compiled_expr_parity_and_qos_release() {
    use simpledb_common::GlobalMemoryBudget;
    use simpledb_sql::qos::{QueryQos, TenantMemRegistry};
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "c1", local_cfg(dir.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let cli = reqwest::Client::new();
    let base = node.url();
    // CompiledExpr / CompiledPred parity for NOT, unary minus, and 3VL AND error propagation.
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
    // QosMemTracker::release reclaims excess 64 KiB chunks back to tenant + global budget while live.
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
    node.shutdown().await;
}

#[tokio::test]
async fn tidb_p1_dep_lsn_wal_isolation() {
    // Exact per-key `dep_lsn` tracking isolates single-key reads from unrelated 1PC writes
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

    let unk = DbError::CommitOutcomeUnknown("post-dispatch outcome unknown".into());
    assert_eq!(unk.http_status(), 503);
    assert_eq!(unk.sql_state(), "08007");
    assert!(!unk.is_retryable(), "CommitOutcomeUnknown must NEVER be blindly retried");
    assert!(unk.is_outcome_unknown());
    let unk_resp = ApiError(unk).into_response();
    assert_eq!(unk_resp.headers().get(HDR_OUTCOME).and_then(|v| v.to_str().ok()), Some("unknown"));

    // 2. Live primary server: atomic tx_receipt attached by default on /v1/query, /v1/tx/batch, /v1/tx/commit
    //    and resolvable via GET /v1/tx/status/{tx_id}.
    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-m0", local_cfg(dir.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let cli = reqwest::Client::new();
    let base = node.url();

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

    node.shutdown().await;
}

#[tokio::test]
async fn idempotent_retry_returns_the_original_status_receipt() {
    use simpledb_server::protocol::HDR_CLIENT_TX_ID;

    let dir = tempfile::tempdir().unwrap();
    let node = start_primary_node("127.0.0.1:0".parse().unwrap(), "receipts", local_cfg(dir.path()), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let cli = reqwest::Client::new();
    let base = format!("{}/v1", node.url());
    let post = async |path: &str, body: Value| {
        cli.post(format!("{base}/{path}")).json(&body).send().await.unwrap()
            .error_for_status().unwrap().json::<Value>().await.unwrap()
    };
    post("query", json!({"sql":"CREATE TABLE counts (id INT PRIMARY KEY, n INT)"})).await;
    post("query", json!({"sql":"INSERT INTO counts VALUES (1,0)"})).await;
    let tx = post("tx/begin", json!({})).await;
    let update = "UPDATE counts SET n=n+1 WHERE id=1";
    post("query", json!({"sql":update, "tx_id":tx["tx_id"]})).await;
    let prepared = post("prepare", json!({"sql":update})).await;
    for (key, path, body) in [
        ("commit", "tx/commit", json!({"tx_id":tx["tx_id"]})),
        ("prepared", "execute", json!({"stmt_id":prepared["stmt_id"]})),
        ("write", "query", json!({"sql":update})),
        ("zero", "query", json!({"sql":"DELETE FROM counts WHERE id=99"})),
        ("batch", "tx/batch", json!({"statements":[{"sql":update},{"sql":"SELECT n FROM counts"}]})),
        ("index", "query", json!({"sql":"CREATE INDEX idx_n ON counts(n)"})),
        ("existing", "query", json!({"sql":"CREATE INDEX IF NOT EXISTS idx_n ON counts(n)"})),
    ] {
        let request = || cli.post(format!("{base}/{path}")).header("idempotency-key", key).json(&body);
        let first = if key == "batch" { request().header(HDR_CLIENT_TX_ID, "original") } else { request() };
        let first = first.send().await.unwrap().error_for_status().unwrap();
        let id = first.headers()[HDR_CLIENT_TX_ID].to_str().unwrap().to_owned();
        if key == "batch" { assert_eq!(id, "original"); }
        let lsn = first.headers()["x-db-lsn"].to_str().unwrap().parse::<u64>().unwrap();
        let status: Value = cli.get(format!("{base}/tx/status/{id}")).send().await.unwrap().json().await.unwrap();
        assert_eq!(status["status"], "committed", "{key}");
        assert_eq!(status["commit_lsn"], lsn, "{key}");
        let first: Value = first.json().await.unwrap();
        let field = if path.starts_with("tx/") { "commit_lsn" } else { "lsn" };
        assert_eq!(first[field], lsn, "{key}");
        for retry in [request(), request().header(HDR_CLIENT_TX_ID, "unrelated")] {
            let r = retry.send().await.unwrap().error_for_status().unwrap();
            assert_eq!(r.headers()["x-idempotency-replayed"], "true");
            assert_eq!(r.headers()[HDR_CLIENT_TX_ID], id, "{key}");
            let replay: Value = r.json().await.unwrap();
            assert_eq!(replay[field], lsn, "{key}");
            if key == "batch" {
                assert_eq!(replay["results"][0]["lsn"], lsn);
                assert_eq!(replay["results"][1]["lsn"], lsn);
                assert_eq!(replay["results"][1]["rows"], json!([[4]]));
            }
        }
    }
    let rows = post("query", json!({"sql":"SELECT n FROM counts"})).await;
    assert_eq!(rows["rows"], json!([[4]]));
    node.shutdown().await;
}

#[tokio::test]
async fn r1_r2_data_loss_prevention_split_compaction_pitr() {
    use simpledb_common::codec::{encode_mvcc_lock_key, encode_mvcc_row_logical_key, encode_pk_suffix};
    use simpledb_common::{Datum, DbError, Durability};
    use simpledb_storage::{ObjectStoreClient, PitrTarget, PrimaryStorage, WriteOp, restore_pitr};

    let tmp = tempfile::tempdir().unwrap();

    // 1. R1.4: Older `lock_*` L0 SST (Put) + newer unprefixed mixed L0 SST (Delete via commit_stream).
    {
        let dir = tmp.path().join("r1_4_lock_compaction");
        std::fs::create_dir_all(&dir).unwrap();
        let st = PrimaryStorage::open(local_cfg(&dir)).await.unwrap();
        let lk = encode_mvcc_lock_key(1, 50, &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)])));
        st.commit_batch(1, vec![WriteOp::Put { key: lk.clone(), value: Bytes::from_static(b"lock-v1") }], Durability::Sync).await.unwrap();
        st.flush_memtable().await.unwrap();
        let del_lsn = st.commit_stream_elr(
            1, Box::new(std::iter::once(Ok(WriteOp::Delete { key: lk.clone() }))), Durability::Sync, None,
        ).await.unwrap();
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

    // 3. R2.3: Offline PITR fails closed on corrupt WAL segment instead of silently skipping tail.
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
        osc.put(&simpledb_storage::wal::epoch_wal_path(1, 1), Bytes::from_static(b"corrupt-wal-bytes")).await.unwrap();
        let err = restore_pitr(&src_cfg, &dst_cfg, PitrTarget::TimestampMs(u64::MAX)).await.unwrap_err();
        assert!(matches!(err, DbError::Corruption(_)), "R2.3: corrupt WAL must fail closed with Corruption, got: {err:?}");
    }
}
