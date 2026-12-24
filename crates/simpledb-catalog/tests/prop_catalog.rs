use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use bytes::Bytes;
use proptest::prelude::*;
use rust_decimal::Decimal;
use simpledb_catalog::{
    CatalogManager, ColumnDef, ColumnStats, ForeignKeyDef, HistBucket, ReferentialAction, TableSchema, TableStats, TenantRegistry, resolve_tenant_grants,
};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{DataType, Datum, Durability, IsolationLevel, Privilege, RbacGrant, RbacRole, TenantContext};
use simpledb_storage::{PrimaryStorage, StorageEngine};
use simpledb_txn::TxnManager;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]
    // C-5.1, C-5.2, C-5.3, C-5.4: Catalog snapshot isolation, PathDictionary rollback safety,
    // concurrent AUTO_INCREMENT uniqueness, and concurrent tenant_id allocation uniqueness!
    #[test]
    fn prop_catalog_isolation_path_dict_seq_and_tenant_alloc(n_tasks in 3usize..=6, path_suffix in "[a-z]{2,8}") {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap(); rt.block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, ..StorageConfig::default() };
            let storage = PrimaryStorage::open(cfg).await.unwrap(); let tenants = Arc::new(TenantRegistry::new(storage.clone()));
            tenants.bootstrap().await.unwrap(); let catalog = Arc::new(CatalogManager::new(storage.clone()));
            let txn_mgr = Arc::new(TxnManager::new("c", TxnConfig::default(), storage.clone())); let tc = TenantContext::default_tenant();
            // C-5.1: Old snapshot tx_old started BEFORE create_table MUST NOT see newly created table via cache!
            let tx_old = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, true).unwrap();
            let mut tx_ddl = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap(); let schema = TableSchema {
                default_collation: Default::default(), table_id: 0, db_id: 0, name: "snap_tbl".into(),
                columns: vec![ColumnDef { col_id: 1, name: "id".into(), data_type: DataType::BigInt, declared_type: None, nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: true, generated: None, collation: simpledb_common::Collation::Utf8mb4Bin, comment: None }],
                primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![],
                foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false,
                next_col_id: 2, next_index_id: 1, blob_inline_threshold_bytes: 1024, partition: None, schema_version: 0, partition_group: None, comment: None, created_at_unix: 0,
            }; catalog.create_table(tc.tenant_id, "default", schema, false, &mut tx_ddl, txn_mgr.lock_manager()).await.unwrap();
            txn_mgr.commit_ephemeral(tx_ddl, Durability::Sync, None).await.unwrap();
            assert!(catalog.get_table(tc.tenant_id, "default", "snap_tbl", None).await.unwrap().is_some());
            assert!(catalog.get_table(tc.tenant_id, "default", "snap_tbl", Some(&tx_old)).await.unwrap().is_none()); txn_mgr.rollback_ephemeral(tx_old);
            // C-5.2: PathDictionary allocation persists independently and stays valid even if caller tx rolls back!
            let path = format!("$.{path_suffix}"); let mut tx_rb = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            let pid = catalog.get_or_alloc_path_id(tc.tenant_id, 1, 1, &path, &mut tx_rb, txn_mgr.lock_manager()).await.unwrap(); txn_mgr.rollback_ephemeral(tx_rb);
            assert_eq!(catalog.lookup_path_id(tc.tenant_id, 1, 1, &path, None).await.unwrap(), Some(pid));
            // C-5.3 & C-5.4: Concurrent AUTO_INCREMENT and concurrent create_tenant produce strictly unique IDs!
            let (mut seq_h, mut ten_h) = (Vec::new(), Vec::new()); for i in 0..n_tasks {
                let c = catalog.clone(); seq_h.push(tokio::spawn(async move { c.next_auto_increment(1, 1, None).await.unwrap() }));
                let t = tenants.clone(); ten_h.push(tokio::spawn(async move { t.create_tenant(format!("ten_{i}"), None).await.unwrap().0.tenant_id }));
            }
            let mut seqs = HashSet::new(); for h in seq_h { assert!(seqs.insert(h.await.unwrap())); }
            let mut tids = HashSet::new(); for h in ten_h { assert!(tids.insert(h.await.unwrap())); }
        });
    }
    // Bug fixes: Lossless typed_datum TableStats serde across all Datum variants, as_of ignores uncommitted tx.write_buffer,
    // rename_table updates self & child FKs, builtin RBAC role shadowing blocked, role trimming, negative stats_cache invalidation!
    #[test]
    fn prop_table_stats_typed_datum_as_of_rename_fk_and_rbac_invariants(
        m in -1_000_000i64..1_000_000, sc in 0u32..=4, days in -10_000i32..10_000, ts_us in -1_000_000_000i64..1_000_000_000,
        raw in prop::collection::vec(any::<u8>(), 0..16), role_pad in "[ ]{0,3}",
    ) {
        // 1. Lossless TableStats JSON round-trip preserves exact Datum discriminant & value!
        let vals = vec![
            Datum::Decimal(Decimal::new(m, sc)), Datum::Date(days), Datum::Timestamp(ts_us), Datum::Bytes(Bytes::from(raw.clone())),
            Datum::Jsonb(Jsonb::from_json_str(r#"{"k":[1,2]}"#).unwrap()), Datum::Int64(m), Datum::Bool(m % 2 == 0),
        ]; for v in &vals {
            let mut cols = HashMap::new(); cols.insert("c".into(), ColumnStats {
                ndv: 5, null_count: 1, min_val: Some(v.clone()), max_val: Some(v.clone()), mcv: vec![(v.clone(), 3)],
                histogram: vec![HistBucket { lower: v.clone(), upper: v.clone(), count: 10, ndv: 1 }],
            }); let st = TableStats { db_id: 1, table_id: 2, row_count: 10, sample_rows: 10, updated_at_unix: 100, analyzed_lsn: 5, columns: cols };
            let json = serde_json::to_vec(&st).unwrap(); let back: TableStats = serde_json::from_slice(&json).unwrap();
            let cs = &back.columns["c"]; prop_assert_eq!(std::mem::discriminant(cs.min_val.as_ref().unwrap()), std::mem::discriminant(v));
            prop_assert_eq!(cs.min_val.as_ref().unwrap(), v); prop_assert_eq!(std::mem::discriminant(&cs.mcv[0].0), std::mem::discriminant(v));
            prop_assert_eq!(&cs.mcv[0].0, v); prop_assert_eq!(std::mem::discriminant(&cs.histogram[0].lower), std::mem::discriminant(v));
            prop_assert_eq!(&cs.histogram[0].lower, v);
        }
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, ..StorageConfig::default() };
            let storage = PrimaryStorage::open(cfg).await.unwrap(); let tenants = TenantRegistry::new(storage.clone());
            tenants.bootstrap().await.unwrap(); let catalog = CatalogManager::new(storage.clone());
            let txn_mgr = TxnManager::new("c", TxnConfig::default(), storage.clone()); let tc = TenantContext::default_tenant();
            // 2. Builtin RBAC role shadowing blocked; custom role trimmed in resolve_tenant_grants!
            for builtin in ["readonly", "read_write", "ddl", "admin"] {
                let res = tenants.upsert_rbac_role("default", RbacRole { name: builtin.into(), grants: vec![] }).await;
                assert!(res.is_err(), "shadowing builtin role '{builtin}' must fail");
            }
            let meta = tenants.upsert_rbac_role("default", RbacRole {
                name: format!("{role_pad}analyst{role_pad}"),
                grants: vec![RbacGrant { database: "*".into(), table: "*".into(), privileges: vec![Privilege::Select] }],
            }).await.unwrap(); let resolved = resolve_tenant_grants(&meta, &["  analyst  ".to_string()], &[]); assert_eq!(resolved.len(), 1);
            // 3. as_of ignores uncommitted tx.write_buffer, rename_table updates self & child FKs, negative stats_cache invalidates!
            let mk_schema = |name: &str, fks: Vec<ForeignKeyDef>| TableSchema {
                default_collation: Default::default(), table_id: 0, db_id: 0, name: name.into(),
                columns: vec![ColumnDef { col_id: 1, name: "id".into(), data_type: DataType::BigInt, declared_type: None, nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None, collation: simpledb_common::Collation::Utf8mb4Bin, comment: None }],
                primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![],
                foreign_keys: fks, check_constraints: vec![], has_inbound_fks: false, has_triggers: false,
                next_col_id: 2, next_index_id: 1, blob_inline_threshold_bytes: 1024, partition: None, schema_version: 0, partition_group: None, comment: None, created_at_unix: 0,
            }; let base_lsn = storage.visible_lsn(); let mut tx = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            let p_schema = catalog.create_table(tc.tenant_id, "default", mk_schema("parent_t", vec![ForeignKeyDef {
                name: "fk_self".into(), columns: vec!["id".into()], ref_table: "parent_t".into(), ref_columns: vec!["id".into()],
                on_delete: ReferentialAction::Restrict, on_update: ReferentialAction::Restrict,
            }]), false, &mut tx, txn_mgr.lock_manager()).await.unwrap();
            // While tx is UNCOMMITTED, as_of = Some(base_lsn) MUST NOT see parent_t even if tx is passed!
            assert!(catalog.get_table_at(tc.tenant_id, "default", "parent_t", Some(&tx), Some(base_lsn)).await.unwrap().is_none());
            catalog.create_table(tc.tenant_id, "default", mk_schema("child_t", vec![ForeignKeyDef {
                name: "fk_c".into(), columns: vec!["id".into()], ref_table: "parent_t".into(), ref_columns: vec!["id".into()],
                on_delete: ReferentialAction::Cascade, on_update: ReferentialAction::Restrict,
            }]), false, &mut tx, txn_mgr.lock_manager()).await.unwrap(); txn_mgr.commit_ephemeral(tx, Durability::Sync, None).await.unwrap();
            // Negative stats_cache hit then save_table_stats invalidates cleanly
            assert!(catalog.get_table_stats(tc.tenant_id, p_schema.db_id, p_schema.table_id).await.unwrap().is_none());
            assert!(catalog.get_table_stats(tc.tenant_id, p_schema.db_id, p_schema.table_id).await.unwrap().is_none());
            catalog.save_table_stats(tc.tenant_id, TableStats {
                db_id: p_schema.db_id, table_id: p_schema.table_id, row_count: 42, sample_rows: 42, updated_at_unix: 1, analyzed_lsn: 1, columns: HashMap::new(),
            }).await.unwrap(); assert_eq!(catalog.get_table_stats(tc.tenant_id, p_schema.db_id, p_schema.table_id).await.unwrap().unwrap().row_count, 42);
            // rename_table updates both self-FK and child-FK references!
            let mut rtx = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            catalog.rename_table(tc.tenant_id, "default", "parent_t", "parent_v2", &mut rtx, txn_mgr.lock_manager()).await.unwrap();
            txn_mgr.commit_ephemeral(rtx, Durability::Sync, None).await.unwrap();
            let p2 = catalog.get_table(tc.tenant_id, "default", "parent_v2", None).await.unwrap().unwrap();
            let ch = catalog.get_table(tc.tenant_id, "default", "child_t", None).await.unwrap().unwrap(); assert_eq!(p2.foreign_keys[0].ref_table, "parent_v2");
            assert_eq!(ch.foreign_keys[0].ref_table, "parent_v2");
        });
    }
    // BUG-Q11e: `show_partition_clause()` preserves `CONSISTENT` for `HashAlgo::ConsistentFmix`
    // and omits it for `HashAlgo::ModInt`, preserving exact partition routing on DDL round-trip.
    #[test]
    fn prop_show_partition_clause_preserves_consistent_hash_algo(
        col in "[a-z][a-z0-9_]{0,12}",
        parts in 1u32..=64,
        consistent in any::<bool>(),
    ) {
        use simpledb_catalog::{HashAlgo, PartitionSpec};
        let algo = if consistent { HashAlgo::ConsistentFmix } else { HashAlgo::ModInt };
        let spec = PartitionSpec::new_hash(vec![col.clone()], algo, parts, &["c0".into()]).unwrap();
        let clause = spec.show_partition_clause();
        let expected_part = format!("PARTITIONS {parts}");
        prop_assert_eq!(clause.contains("CONSISTENT"), consistent, "clause={}", clause);
        prop_assert!(clause.contains(&expected_part));
    }
}
