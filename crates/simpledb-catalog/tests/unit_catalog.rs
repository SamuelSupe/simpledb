use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{ApiKeyRole, DbError, IsolationLevel};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;

#[tokio::test]
async fn tenant_lifecycle_auth_and_path_dict_isolation() {
    let tmp = tempfile::tempdir().unwrap(); let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }, group_commit_interval_ms: 2,..Default::default()
    }; let engine = PrimaryStorage::open(scfg).await.unwrap(); let tenants = TenantRegistry::new(engine.clone()); tenants.bootstrap().await.unwrap();
    let (t_acme, rw_key) = tenants.create_tenant("acme".into(), None).await.unwrap(); let (_, ro_key) = tenants.issue_api_key("acme", ApiKeyRole::ReadOnly).await
        .unwrap();
    let ctx_rw = tenants.authenticate("acme", Some(&rw_key), true).await.unwrap();
    assert_eq!((ctx_rw.tenant_id, ctx_rw.role), (t_acme.tenant_id, ApiKeyRole::ReadWrite));
    assert_eq!(tenants.authenticate("acme", Some(&ro_key), true).await.unwrap().role, ApiKeyRole::ReadOnly);
    assert!(matches!(tenants.authenticate("acme", Some("wrong"), true).await, Err(DbError::Unauthorized(_))));
    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone()); let catalog = CatalogManager::new(engine.clone());
    let mut tx = txn_mgr.begin_ephemeral(&ctx_rw, IsolationLevel::RepeatableRead, false).unwrap();
    let pid = catalog.get_or_alloc_path_id(ctx_rw.tenant_id, 10, 1, "$.user.city", &mut tx, txn_mgr.lock_manager()).await.unwrap();
    txn_mgr.rollback_ephemeral(tx); let replica_catalog = CatalogManager::new(engine);
    assert_eq!(replica_catalog.lookup_path_id(ctx_rw.tenant_id, 10, 1, "$.user.city", None).await.unwrap(), Some(pid));
    assert_eq!(replica_catalog.lookup_path_id(1, 10, 1, "$.user.city", None).await.unwrap(), None);
}

#[tokio::test]
async fn audit_round4_deleted_tenant_reimport_default_db_and_slug_validation_regressions() {
    let tmp = tempfile::tempdir().unwrap(); let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }, group_commit_interval_ms: 2,..Default::default()
    }; let engine = PrimaryStorage::open(scfg).await.unwrap(); let tenants = TenantRegistry::new(engine.clone()); tenants.bootstrap().await.unwrap();
    // R4-CAT1: Deleting a tenant and later importing/re-creating the same slug MUST allocate a fresh tenant_id
    // (never reusing the permanently tombstoned tenant_id in manifest.dropped_tenants!)
    let (orig, _) = tenants.create_tenant("reborn".into(), None).await.unwrap(); let deleted_tid = tenants.delete_tenant("reborn").await.unwrap();
    assert_eq!(deleted_tid, orig.tenant_id); assert!(tenants.get_tenant("reborn").await.unwrap().is_none(), "deleted tenant slug must be removed");
    let imported = tenants.ensure_imported_tenant(orig.clone()).await.unwrap();
    assert_ne!(imported.tenant_id, orig.tenant_id, "R4-CAT1: imported tenant MUST get a fresh tenant_id!");
    // Data written to the new tenant_id MUST be visible (not black-holed by dropped_tenants!)
    let scoped = simpledb_storage::TenantScopedStorage::new(engine.clone(), imported.tenant_id);
    let k = simpledb_common::codec::encode_row_key(imported.tenant_id, 1, &[simpledb_common::Datum::Int64(1)]); let lsn = scoped
        .commit_ops(vec![simpledb_storage::WriteOp::Put { key: k.clone(), value: bytes::Bytes::from_static(b"alive") }], simpledb_common::Durability::Sync).await
        .unwrap();
    assert_eq!(scoped.get(&k, lsn).await.unwrap(), Some(bytes::Bytes::from_static(b"alive")));
    // R4-N2: Oversized/invalid tenant slugs are rejected immediately without touching storage or caching
    let huge_slug = "x".repeat(200); assert!(tenants.get_tenant_arc(&huge_slug).await.unwrap().is_none());
    assert!(tenants.get_tenant_arc("bad/slug").await.unwrap().is_none());
    // R4-CAT4: DROP DATABASE default MUST be forbidden!
    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone()); let catalog = CatalogManager::new(engine.clone());
    let def_ctx = simpledb_common::TenantContext::default_tenant(); let mut tx = txn_mgr.begin_ephemeral(&def_ctx, IsolationLevel::RepeatableRead, false).unwrap();
    assert!(matches!(catalog.drop_database(1, "default", false, &mut tx, txn_mgr.lock_manager()).await, Err(DbError::Forbidden(_)))); txn_mgr.rollback_ephemeral(tx);
}

#[tokio::test]
async fn cat1_corrupt_partition_json_propagates_corruption_and_stats_timeout_configurable() {
    use async_trait::async_trait;
    use bytes::Bytes;
    use simpledb_catalog::{ColumnDef, TableSchema, TableStats};
    use simpledb_common::{Collation, DataType, Durability, Lsn, TenantContext, TenantId};
    use simpledb_storage::{StorageEngine, StorageMetricsSnapshot, WriteOp};
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    struct CorruptPartitionWrapper {
        inner: Arc<PrimaryStorage>,
        corrupt_table_id: u32,
    }

    #[async_trait]
    impl StorageEngine for CorruptPartitionWrapper {
        fn table_partition_meta_json(&self, _tid: TenantId, tbl: u32) -> Option<String> {
            (tbl == self.corrupt_table_id).then(|| "{not valid partition json".into())
        }
        fn visible_lsn(&self) -> Lsn { self.inner.visible_lsn() }
        fn writer_epoch(&self) -> u64 { self.inner.writer_epoch() }
        fn is_read_only(&self) -> bool { self.inner.is_read_only() }
        fn cluster_meta_epoch(&self) -> u64 { self.inner.cluster_meta_epoch() }
        fn catalog_meta_epoch(&self) -> u64 { self.inner.catalog_meta_epoch() }
        fn catalog_meta_lsn(&self) -> Lsn { self.inner.catalog_meta_lsn() }
        fn tenant_catalog_meta(&self, tid: TenantId) -> (u64, Lsn) { self.inner.tenant_catalog_meta(tid) }
        async fn commit_batch(&self, tid: TenantId, ops: Vec<WriteOp>, dur: Durability) -> simpledb_common::DbResult<Lsn> {
            self.inner.commit_batch(tid, ops, dur).await
        }
        async fn get_raw_with_ts(&self, uk: &[u8], ts: Lsn) -> simpledb_common::DbResult<Option<(Lsn, Bytes)>> {
            self.inner.get_raw_with_ts(uk, ts).await
        }
        async fn get_latest_commit_ts(&self, uk: &[u8], ts: Lsn) -> simpledb_common::DbResult<Option<Lsn>> {
            self.inner.get_latest_commit_ts(uk, ts).await
        }
        async fn scan_raw(&self, s: &[u8], e: &[u8], ts: Lsn) -> simpledb_common::DbResult<Vec<(Bytes, Bytes)>> {
            self.inner.scan_raw(s, e, ts).await
        }
        async fn scan_changes_since(&self, s: &[u8], e: &[u8], a: Lsn, u: Lsn) -> simpledb_common::DbResult<Vec<(Bytes, Option<Bytes>)>> {
            self.inner.scan_changes_since(s, e, a, u).await
        }
        async fn scan_changes_since_page(&self, s: &[u8], e: &[u8], a: Lsn, u: Lsn, n: usize, b: usize) -> simpledb_common::DbResult<(Vec<(Bytes, Option<Bytes>)>, bool)> {
            self.inner.scan_changes_since_page(s, e, a, u, n, b).await
        }
        async fn wait_for_lsn(&self, min_lsn: Lsn, timeout: Duration) -> simpledb_common::DbResult<Lsn> {
            self.inner.wait_for_lsn(min_lsn, timeout).await
        }
        fn metrics_snapshot(&self) -> StorageMetricsSnapshot {
            self.inner.metrics_snapshot()
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let inner = PrimaryStorage::open(StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() },
        group_commit_interval_ms: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    let wrapped: Arc<dyn StorageEngine> = Arc::new(CorruptPartitionWrapper {
        inner: inner.clone(),
        corrupt_table_id: 77,
    });
    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), wrapped.clone());
    let catalog = CatalogManager::new(wrapped.clone());
    let tc = TenantContext::default_tenant();
    let mut tx = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap();
    let schema = TableSchema {
        default_collation: Collation::Utf8mb4Bin,
        table_id: 77,
        db_id: 1,
        name: "bad_part_tbl".into(),
        columns: vec![ColumnDef {
            col_id: 1,
            name: "id".into(),
            data_type: DataType::BigInt,
            declared_type: None,
            nullable: false,
            default_expr_sql: None,
            on_update_precision: None,
            auto_increment: false,
            generated: None,
            collation: Collation::Utf8mb4Bin,
            comment: None,
        }],
        primary_key: vec!["id".into()],
        has_implicit_rowid: false,
        indexes: vec![],
        foreign_keys: vec![],
        check_constraints: vec![],
        has_inbound_fks: false,
        has_triggers: false,
        next_col_id: 2,
        next_index_id: 1,
        blob_inline_threshold_bytes: 4096,
        partition: None,
        schema_version: 1,
        partition_group: None,
        comment: None,
        created_at_unix: 0,
    };
    catalog.create_table(1, "default", schema, false, &mut tx, txn_mgr.lock_manager()).await.unwrap();
    txn_mgr.commit_ephemeral(tx, Durability::Sync, None).await.unwrap();

    // Malformed partition metadata JSON MUST return DbError::Corruption (never silently downgrade to unpartitioned).
    let err = catalog
        .get_table_with_partition_at(1, "default", "bad_part_tbl", None, None)
        .await
        .unwrap_err();
    assert!(matches!(err, DbError::Corruption(_)), "expected Corruption, got {err:?}");
    let list_err = catalog
        .list_tables_with_partition_at(1, "default", None, None)
        .await
        .unwrap_err();
    assert!(matches!(list_err, DbError::Corruption(_)), "expected Corruption on list, got {list_err:?}");

    // Configurable stats lock timeout is respected (fails quickly under contention instead of waiting 5s!).
    catalog.set_stats_lock_timeout(Duration::from_millis(40));
    let tkey = simpledb_common::codec::encode_table_key(1, 1, "bad_part_tbl");
    let holder = uuid::Uuid::new_v4();
    txn_mgr
        .lock_manager()
        .lock(holder, tkey.clone(), simpledb_txn::LockMode::Exclusive, Duration::from_secs(2))
        .await
        .unwrap();
    let t0 = std::time::Instant::now();
    let stats_res = catalog
        .save_table_stats_checked(
            1,
            "bad_part_tbl",
            &[1],
            TableStats {
                db_id: 1,
                table_id: 77,
                row_count: 10,
                sample_rows: 10,
                updated_at_unix: 1,
                analyzed_lsn: 1,
                columns: HashMap::new(),
            },
            txn_mgr.lock_manager(),
        )
        .await;
    let elapsed = t0.elapsed();
    txn_mgr.lock_manager().release_all(holder, &[tkey]);
    assert!(matches!(stats_res, Err(DbError::LockWaitTimeout)));
    assert!(elapsed < Duration::from_secs(1), "must honor configured 40ms timeout, took {elapsed:?}");
}
