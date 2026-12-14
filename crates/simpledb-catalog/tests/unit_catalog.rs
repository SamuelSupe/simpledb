use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{ApiKeyRole, DbError, IsolationLevel};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;

#[tokio::test]
async fn tenant_lifecycle_auth_and_path_dict_isolation() {
    let tmp = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: tmp.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        ..Default::default()
    };
    let engine = PrimaryStorage::open(scfg).await.unwrap();
    let tenants = TenantRegistry::new(engine.clone());
    tenants.bootstrap().await.unwrap();
    let (t_acme, rw_key) = tenants.create_tenant("acme".into(), None).await.unwrap();
    let (_, ro_key) = tenants
        .issue_api_key("acme", ApiKeyRole::ReadOnly)
        .await
        .unwrap();
    let ctx_rw = tenants
        .authenticate("acme", Some(&rw_key), true)
        .await
        .unwrap();
    assert_eq!(
        (ctx_rw.tenant_id, ctx_rw.role),
        (t_acme.tenant_id, ApiKeyRole::ReadWrite)
    );
    assert_eq!(
        tenants
            .authenticate("acme", Some(&ro_key), true)
            .await
            .unwrap()
            .role,
        ApiKeyRole::ReadOnly
    );
    assert!(matches!(
        tenants.authenticate("acme", Some("wrong"), true).await,
        Err(DbError::Unauthorized(_))
    ));

    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone());
    let catalog = CatalogManager::new(engine.clone());
    let mut tx = txn_mgr
        .begin_ephemeral(&ctx_rw, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let pid = catalog
        .get_or_alloc_path_id(
            ctx_rw.tenant_id,
            10,
            1,
            "$.user.city",
            &mut tx,
            txn_mgr.lock_manager(),
        )
        .await
        .unwrap();
    txn_mgr.rollback_ephemeral(tx);
    let replica_catalog = CatalogManager::new(engine);
    assert_eq!(
        replica_catalog
            .lookup_path_id(ctx_rw.tenant_id, 10, 1, "$.user.city", None)
            .await
            .unwrap(),
        Some(pid)
    );
    assert_eq!(
        replica_catalog
            .lookup_path_id(1, 10, 1, "$.user.city", None)
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn audit_round4_deleted_tenant_reimport_default_db_and_slug_validation_regressions() {
    let tmp = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: tmp.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        ..Default::default()
    };
    let engine = PrimaryStorage::open(scfg).await.unwrap();
    let tenants = TenantRegistry::new(engine.clone());
    tenants.bootstrap().await.unwrap();

    // R4-CAT1: Deleting a tenant and later importing/re-creating the same slug MUST allocate a fresh tenant_id
    // (never reusing the permanently tombstoned tenant_id in manifest.dropped_tenants!)
    let (orig, _) = tenants.create_tenant("reborn".into(), None).await.unwrap();
    let deleted_tid = tenants.delete_tenant("reborn").await.unwrap();
    assert_eq!(deleted_tid, orig.tenant_id);
    assert!(
        tenants.get_tenant("reborn").await.unwrap().is_none(),
        "deleted tenant slug must be removed"
    );
    let imported = tenants.ensure_imported_tenant(orig.clone()).await.unwrap();
    assert_ne!(
        imported.tenant_id, orig.tenant_id,
        "R4-CAT1: imported tenant MUST get a fresh tenant_id!"
    );
    // Data written to the new tenant_id MUST be visible (not black-holed by dropped_tenants!)
    let scoped = simpledb_storage::TenantScopedStorage::new(engine.clone(), imported.tenant_id);
    let k = simpledb_common::codec::encode_row_key(
        imported.tenant_id,
        1,
        &[simpledb_common::Datum::Int64(1)],
    );
    let lsn = scoped
        .commit_ops(
            vec![simpledb_storage::WriteOp::Put {
                key: k.clone(),
                value: bytes::Bytes::from_static(b"alive"),
            }],
            simpledb_common::Durability::Sync,
        )
        .await
        .unwrap();
    assert_eq!(
        scoped.get(&k, lsn).await.unwrap(),
        Some(bytes::Bytes::from_static(b"alive"))
    );

    // R4-N2: Oversized/invalid tenant slugs are rejected immediately without touching storage or caching
    let huge_slug = "x".repeat(200);
    assert!(tenants.get_tenant_arc(&huge_slug).await.unwrap().is_none());
    assert!(tenants.get_tenant_arc("bad/slug").await.unwrap().is_none());

    // R4-CAT4: DROP DATABASE default MUST be forbidden!
    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone());
    let catalog = CatalogManager::new(engine.clone());
    let def_ctx = simpledb_common::TenantContext::default_tenant();
    let mut tx = txn_mgr
        .begin_ephemeral(&def_ctx, IsolationLevel::RepeatableRead, false)
        .unwrap();
    assert!(matches!(
        catalog
            .drop_database(1, "default", false, &mut tx, txn_mgr.lock_manager())
            .await,
        Err(DbError::Forbidden(_))
    ));
    txn_mgr.rollback_ephemeral(tx);
}
