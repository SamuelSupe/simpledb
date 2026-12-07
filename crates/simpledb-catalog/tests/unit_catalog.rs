use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{ApiKeyRole, DbError, IsolationLevel};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;

#[tokio::test]
async fn tenant_lifecycle_auth_and_path_dict_isolation() {
    let tmp = tempfile::tempdir().unwrap();
    let scfg = StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }, group_commit_interval_ms: 2, ..Default::default() };
    let engine = PrimaryStorage::open(scfg).await.unwrap();
    let tenants = TenantRegistry::new(engine.clone());
    tenants.bootstrap().await.unwrap();
    let (t_acme, rw_key) = tenants.create_tenant("acme".into(), None).await.unwrap();
    let (_, ro_key) = tenants.issue_api_key("acme", ApiKeyRole::ReadOnly).await.unwrap();
    let ctx_rw = tenants.authenticate("acme", Some(&rw_key), true).await.unwrap();
    assert_eq!((ctx_rw.tenant_id, ctx_rw.role), (t_acme.tenant_id, ApiKeyRole::ReadWrite));
    assert_eq!(tenants.authenticate("acme", Some(&ro_key), true).await.unwrap().role, ApiKeyRole::ReadOnly);
    assert!(matches!(tenants.authenticate("acme", Some("wrong"), true).await, Err(DbError::Unauthorized(_))));

    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone());
    let catalog = CatalogManager::new(engine.clone());
    let mut tx = txn_mgr.begin_ephemeral(&ctx_rw, IsolationLevel::RepeatableRead, false).unwrap();
    let pid = catalog.get_or_alloc_path_id(ctx_rw.tenant_id, 10, 1, "$.user.city", &mut tx, txn_mgr.lock_manager()).await.unwrap();
    txn_mgr.rollback_ephemeral(tx);
    let replica_catalog = CatalogManager::new(engine);
    assert_eq!(replica_catalog.lookup_path_id(ctx_rw.tenant_id, 10, 1, "$.user.city", None).await.unwrap(), Some(pid));
    assert_eq!(replica_catalog.lookup_path_id(1, 10, 1, "$.user.city", None).await.unwrap(), None);
}
