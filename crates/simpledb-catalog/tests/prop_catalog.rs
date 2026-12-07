use std::collections::HashSet;
use std::sync::Arc;

use proptest::prelude::*;
use simpledb_catalog::{CatalogManager, ColumnDef, TableSchema, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{DataType, Durability, IsolationLevel, TenantContext};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]

    // C-5.1, C-5.2, C-5.3, C-5.4: Catalog snapshot isolation, PathDictionary rollback safety,
    // concurrent AUTO_INCREMENT uniqueness, and concurrent tenant_id allocation uniqueness!
    #[test]
    fn prop_catalog_isolation_path_dict_seq_and_tenant_alloc(n_tasks in 3usize..=6, path_suffix in "[a-z]{2,8}") {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        rt.block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, ..StorageConfig::default() };
            let storage = PrimaryStorage::open(cfg).await.unwrap();
            let tenants = Arc::new(TenantRegistry::new(storage.clone()));
            tenants.bootstrap().await.unwrap();
            let catalog = Arc::new(CatalogManager::new(storage.clone()));
            let txn_mgr = Arc::new(TxnManager::new("c", TxnConfig::default(), storage.clone()));
            let tc = TenantContext::default_tenant();

            // C-5.1: Old snapshot tx_old started BEFORE create_table MUST NOT see newly created table via cache!
            let tx_old = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, true).unwrap();
            let mut tx_ddl = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            let schema = TableSchema {
                table_id: 0, db_id: 0, name: "snap_tbl".into(),
                columns: vec![ColumnDef { col_id: 1, name: "id".into(), data_type: DataType::BigInt, nullable: false, default_expr_sql: None, auto_increment: true, generated: None, collation: simpledb_common::Collation::Utf8mb4Bin }],
                primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![],
                foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false,
                next_col_id: 2, next_index_id: 1, blob_inline_threshold_bytes: 1024,
            };
            catalog.create_table(tc.tenant_id, "default", schema, false, &mut tx_ddl, txn_mgr.lock_manager()).await.unwrap();
            txn_mgr.commit_ephemeral(tx_ddl, Durability::Sync, None).await.unwrap();
            assert!(catalog.get_table(tc.tenant_id, "default", "snap_tbl", None).await.unwrap().is_some());
            assert!(catalog.get_table(tc.tenant_id, "default", "snap_tbl", Some(&tx_old)).await.unwrap().is_none());
            txn_mgr.rollback_ephemeral(tx_old);

            // C-5.2: PathDictionary allocation persists independently and stays valid even if caller tx rolls back!
            let path = format!("$.{path_suffix}");
            let mut tx_rb = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            let pid = catalog.get_or_alloc_path_id(tc.tenant_id, 1, 1, &path, &mut tx_rb, txn_mgr.lock_manager()).await.unwrap();
            txn_mgr.rollback_ephemeral(tx_rb);
            assert_eq!(catalog.lookup_path_id(tc.tenant_id, 1, 1, &path, None).await.unwrap(), Some(pid));

            // C-5.3 & C-5.4: Concurrent AUTO_INCREMENT and concurrent create_tenant produce strictly unique IDs!
            let (mut seq_h, mut ten_h) = (Vec::new(), Vec::new());
            for i in 0..n_tasks {
                let c = catalog.clone();
                seq_h.push(tokio::spawn(async move { c.next_auto_increment(1, 1, None).await.unwrap() }));
                let t = tenants.clone();
                ten_h.push(tokio::spawn(async move { t.create_tenant(format!("ten_{i}"), None).await.unwrap().0.tenant_id }));
            }
            let mut seqs = HashSet::new();
            for h in seq_h { assert!(seqs.insert(h.await.unwrap())); }
            let mut tids = HashSet::new();
            for h in ten_h { assert!(tids.insert(h.await.unwrap())); }
        });
    }
}
