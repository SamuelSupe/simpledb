use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::{Router, routing::get, routing::post};
use bytes::Bytes;
use chrono::Datelike;
use serde_json::{Value, json};
use simpledb_catalog::{CatalogManager, TableStats, TenantRegistry};
use simpledb_common::config::{
    AuthConfig, CoordinatorConfig, ObjectStoreConfig, OidcConfig, StorageConfig, TxnConfig,
};
use simpledb_common::json_schema::CompiledSchema;
use simpledb_common::{
    DataType, Datum, DbError, Durability, IsolationLevel, TenantContext, TenantStatus,
};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_sdk::{SimpleDbClient, Statement};
use simpledb_server::oidc::OidcVerifier;
use simpledb_server::{ServerOptions, start_primary_node_with_options};
use simpledb_sql::parser::{StatementKind, classify_sql};
use simpledb_storage::compaction::run_gc;
use simpledb_storage::manifest::ManifestCoordinator;
use simpledb_storage::{
    ObjectStoreClient, PitrTarget, PrimaryStorage, StorageEngine, TenantScopedStorage, WriteOp,
    build_lease_backend, restore_pitr,
};
use simpledb_txn::{LockMode, TxnManager};
use tokio::net::TcpListener;

fn mem_cfg() -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    }
}

fn rows_to_json(rows: &[Vec<Datum>]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|r| r.iter().map(|d| serde_json::to_value(d).unwrap()).collect())
        .collect()
}

fn dec_datum(s: &str) -> Datum {
    Datum::from_json_param(&json!({ "$smdb_decimal": s }))
}

#[test]
fn test_v17_common_decimal_precision_json_schema_depth_and_typed_envelopes() {
    // 1. Decimal(p, s) precision enforcement & scientific notation fallback
    let dt = DataType::Decimal {
        precision: 5,
        scale: 2,
    };
    let ok_pos = Datum::String("999.99".into()).cast_to(&dt).unwrap();
    assert_eq!(ok_pos.to_string_lossy().as_deref(), Some("999.99"));
    let ok_neg = Datum::String("-999.99".into()).cast_to(&dt).unwrap();
    assert_eq!(ok_neg.to_string_lossy().as_deref(), Some("-999.99"));
    let overflow = Datum::String("1000.00".into()).cast_to(&dt);
    assert!(
        matches!(overflow, Err(DbError::DataOutOfRange(_))),
        "expected overflow, got {overflow:?}"
    );
    let sci = Datum::String("1.5e2".into()).cast_to(&dt).unwrap();
    assert_eq!(sci.cmp_sql(&dec_datum("150.00")), std::cmp::Ordering::Equal);

    // 29-digit decimal round-trip via datum_to_ast_expr -> eval_expr
    let big_dec = dec_datum("79228162514264337593543950335");
    assert!(matches!(big_dec, Datum::Decimal(_)));
    let ast_expr = simpledb_sql::expr::datum_to_ast_expr(&big_dec);
    let evaluated =
        simpledb_sql::expr::eval_expr(&ast_expr, &[], &simpledb_sql::expr::RowScope::default())
            .unwrap();
    assert_eq!(evaluated, big_dec);

    // 2. JSON Schema maxDepth fail-closed inside `not`, `oneOf`, `anyOf`
    let mut deep = json!(1);
    let mut deep_subschema = json!({ "type": "integer" });
    for _ in 0..70 {
        deep = json!({ "a": deep });
        deep_subschema = json!({ "properties": { "a": deep_subschema } });
    }
    for schema_json in [
        json!({ "not": deep_subschema }),
        json!({ "oneOf": [deep_subschema, { "type": "object" }] }),
        json!({ "anyOf": [deep_subschema, { "type": "object" }] }),
    ] {
        let compiled = CompiledSchema::compile(&schema_json);
        let res = compiled.validate_value(&deep);
        assert!(
            res.is_err(),
            "schema {schema_json} must fail closed on maxDepth"
        );
        assert_eq!(res.unwrap_err().keyword, "maxDepth");
    }

    // 3. Typed JSON parameter envelopes
    assert_eq!(
        Datum::from_json_param(&json!({ "$smdb_i64": "9007199254740993" })),
        Datum::Int64(9007199254740993)
    );
    assert!(matches!(
        Datum::from_json_param(&json!({ "$smdb_decimal": "123.45" })),
        Datum::Decimal(_)
    ));
    assert!(matches!(
        Datum::from_json_param(&json!({ "$smdb_date": "2026-05-01" })),
        Datum::Date(_)
    ));
    assert!(matches!(
        Datum::from_json_param(&json!({ "$smdb_timestamp": "2026-05-01 10:20:30" })),
        Datum::Timestamp(_)
    ));
    // Malformed envelopes do not parse as numeric/date/timestamp
    assert!(matches!(
        Datum::from_json_param(&json!({ "$smdb_i64": "not-a-number" })),
        Datum::Jsonb(_)
    ));
    assert!(matches!(
        Datum::from_json_param(&json!({ "$smdb_decimal": "NaN" })),
        Datum::Jsonb(_)
    ));
}

#[tokio::test]
async fn test_v17_storage_pitr_missing_wal_gc_fenced_advance_lsn_and_lease_publish() {
    let tmp = tempfile::tempdir().unwrap();
    let local_store = ObjectStoreConfig::LocalFs {
        root: tmp.path().join("obj").to_string_lossy().into_owned(),
    };
    let cfg = StorageConfig {
        object_store: local_store.clone(),
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    };

    // 1. PITR TimestampMs fails closed if older manifest's next WAL is missing
    let p1 = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let lsn1 = p1
        .commit_batch(
            0,
            vec![WriteOp::Put {
                key: Bytes::from_static(b"k1"),
                value: Bytes::from_static(b"v1"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    p1.flush_memtable().await.unwrap();
    let ts_after_m1 = simpledb_common::now_unix_ms();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let _lsn2 = p1
        .commit_batch(
            0,
            vec![WriteOp::Put {
                key: Bytes::from_static(b"k2"),
                value: Bytes::from_static(b"v2"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    p1.flush_memtable().await.unwrap();
    let ts_between = ts_after_m1 + 5;

    // Advance LSN fast-path verifies durability
    p1.advance_lsn_at_least(lsn1 + 5).await.unwrap();
    assert!(p1.durable_lsn() >= lsn1 + 5);
    p1.graceful_shutdown().await.unwrap();

    // Delete WAL seq 2 from object store so manifest 1's subsequent WAL is missing
    let client = ObjectStoreClient::new(&local_store).unwrap();
    let mut wals = client.list_prefix("wal/").await.unwrap();
    wals.sort();
    assert!(
        wals.len() >= 2,
        "expected at least 2 WAL segments, got {wals:?}"
    );
    client.delete(&wals[1]).await.unwrap();

    let dst_cfg = ObjectStoreConfig::LocalFs {
        root: tmp.path().join("pitr_dst").to_string_lossy().into_owned(),
    };
    let pitr_res = restore_pitr(&local_store, &dst_cfg, PitrTarget::TimestampMs(ts_between)).await;
    assert!(
        pitr_res.is_err(),
        "PITR TimestampMs must fail closed when WAL seq after target is missing"
    );

    // Also delete all remaining WALs so only manifests remain -> older manifest fallback must ALSO fail closed
    for w in &wals {
        let _ = client.delete(w).await;
    }
    let dst_cfg2 = ObjectStoreConfig::LocalFs {
        root: tmp.path().join("pitr_dst2").to_string_lossy().into_owned(),
    };
    let pitr_res2 =
        restore_pitr(&local_store, &dst_cfg2, PitrTarget::TimestampMs(ts_between)).await;
    assert!(
        pitr_res2.is_err(),
        "PITR TimestampMs must fail closed when older manifest's next WAL is GC'd"
    );

    // 2. Fenced ManifestCoordinator run_gc propagates WriterFenced instead of swallowing it
    let gc_store_cfg = ObjectStoreConfig::LocalFs {
        root: tmp.path().join("gc_obj").to_string_lossy().into_owned(),
    };
    let gc_store = ObjectStoreClient::new(&gc_store_cfg).unwrap();
    let mc1 =
        ManifestCoordinator::open_and_fence(gc_store.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .unwrap();
    // Create a retired object so run_gc must commit a manifest update
    mc1.update(|m| {
        m.retired_objects
            .push(simpledb_storage::manifest::RetiredObject {
                path: "sst/ghost.sst".into(),
                retired_at_unix_secs: 0,
            });
    })
    .await
    .unwrap();
    // Second primary opens and fences mc1
    let _mc2 =
        ManifestCoordinator::open_and_fence(gc_store.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .unwrap();
    let gc_res = run_gc(&gc_store, &mc1, 0).await;
    assert!(
        matches!(gc_res, Err(DbError::WriterFenced)),
        "fenced GC must return WriterFenced, got {gc_res:?}"
    );

    // 3. ObjectStoreLeaseBackend::publish_lease refreshes claimed_at and advances lease_seq
    let lease_store = ObjectStoreConfig::LocalFs {
        root: tmp.path().join("lease_obj").to_string_lossy().into_owned(),
    };
    let backend = build_lease_backend(&CoordinatorConfig::ObjectStore, Some(&lease_store))
        .await
        .unwrap();
    let mut claimed = backend
        .try_claim_term_only("node-a".into(), "http://127.0.0.1:9999".into(), 1, 5_000)
        .await
        .unwrap()
        .expect("claim");
    // Simulate a slow startup taking 4.5s (past 80% of 5s TTL)
    claimed.claimed_at = Instant::now() - Duration::from_millis(4_500);
    let ok = backend.publish_lease(&mut claimed).await.unwrap();
    assert!(ok);
    assert!(
        claimed.claimed_at.elapsed() < Duration::from_secs(1),
        "publish_lease must refresh claimed_at"
    );
    assert!(
        claimed.record.lease_seq >= 2,
        "object-store publish_lease must bump lease_seq"
    );
}

#[tokio::test]
async fn test_v17_catalog_tenant_bootstrap_next_id_deleting_guard_and_stats_invalidation() {
    let storage: Arc<dyn StorageEngine> = PrimaryStorage::open(mem_cfg()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();

    // Create additional tenants (id=2, id=3)
    let (t2, _) = tenants.create_tenant("beta".into(), None).await.unwrap();
    assert_eq!(t2.tenant_id, 2);
    let (t3, _) = tenants.create_tenant("gamma".into(), None).await.unwrap();
    assert_eq!(t3.tenant_id, 3);

    // Reject TenantStatus::Deleting on create_tenant_with_status and update_tenant
    let del_create = tenants
        .create_tenant_with_status("bad_del".into(), None, TenantStatus::Deleting)
        .await;
    assert!(
        del_create.is_err(),
        "create_tenant_with_status must reject Deleting"
    );
    let del_upd = tenants
        .update_tenant("beta", Some(TenantStatus::Deleting), None)
        .await;
    assert!(del_upd.is_err(), "update_tenant must reject Deleting");

    // Delete `tenant/by_slug/default` raw metadata and re-run bootstrap() on a fresh registry
    storage
        .commit_batch(
            0,
            vec![WriteOp::Delete {
                key: simpledb_common::codec::encode_tenant_slug_key("default"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    let tenants2 = TenantRegistry::new(storage.clone());
    tenants2.bootstrap().await.unwrap();
    // Creating a new tenant MUST get tenant_id >= 4 (NOT 2, which would collide with `beta`!)
    let (t4, _) = tenants2.create_tenant("delta".into(), None).await.unwrap();
    assert!(
        t4.tenant_id >= 4,
        "bootstrap must never rewind tenant/next_id; got {}",
        t4.tenant_id
    );

    // CatalogManager::save_table_stats invalidates stats_cache rather than stamping stale stats
    let catalog = CatalogManager::new(storage.clone());
    let tc = TenantContext::default_tenant();
    let stats1 = TableStats {
        db_id: 1,
        table_id: 42,
        row_count: 100,
        sample_rows: 100,
        updated_at_unix: 1000,
        analyzed_lsn: 1,
        columns: Default::default(),
    };
    catalog
        .save_table_stats(tc.tenant_id, stats1.clone())
        .await
        .unwrap();
    assert_eq!(
        catalog
            .get_table_stats(tc.tenant_id, 1, 42)
            .await
            .unwrap()
            .unwrap()
            .row_count,
        100
    );
    let stats2 = TableStats {
        row_count: 250,
        ..stats1
    };
    catalog
        .save_table_stats(tc.tenant_id, stats2)
        .await
        .unwrap();
    assert_eq!(
        catalog
            .get_table_stats(tc.tenant_id, 1, 42)
            .await
            .unwrap()
            .unwrap()
            .row_count,
        250
    );
}

#[tokio::test]
async fn test_v17_txn_release_res_underflow_rollback_race_concurrent_abort_and_savepoints() {
    let storage: Arc<dyn StorageEngine> = PrimaryStorage::open(mem_cfg()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let txn_mgr = Arc::new(TxnManager::new(
        "v17-txn",
        TxnConfig::default(),
        storage.clone(),
    ));
    let tc = TenantContext::default_tenant();

    // 1. remove_tenant while RO tx is open does NOT underflow active_txns to u32::MAX
    let (ro_tok, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, true)
        .unwrap();
    txn_mgr.remove_tenant(tc.tenant_id);
    txn_mgr.rollback(tc.tenant_id, ro_tok.tx_id).await.unwrap();
    let (after_tok, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    txn_mgr
        .rollback(tc.tenant_id, after_tok.tx_id)
        .await
        .unwrap();

    // 2. rollback after commit returns TransactionNotFound (not Ok(()))
    let (tok_c, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    txn_mgr
        .commit(tc.tenant_id, tok_c.tx_id, Durability::Sync, None)
        .await
        .unwrap();
    let rb_after = txn_mgr.rollback(tc.tenant_id, tok_c.tx_id).await;
    assert!(
        matches!(rb_after, Err(DbError::TransactionNotFound(_))),
        "rollback after commit must fail, got {rb_after:?}"
    );

    // 3. abort_tenant_txns wakes multiple lock-waiting transactions concurrently (completes in < 2s)
    let sc = TenantScopedStorage::new(storage.clone(), tc.tenant_id);
    let key = simpledb_common::codec::encode_row_key(tc.tenant_id, 1, &[Datum::Int64(1)]);
    let (holder_tok, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    {
        let mut htx = txn_mgr
            .lock_tx(tc.tenant_id, holder_tok.tx_id)
            .await
            .unwrap();
        htx.acquire_lock(txn_mgr.lock_manager(), key.clone(), LockMode::Exclusive)
            .await
            .unwrap();
    }
    let mut waiters = Vec::new();
    for _ in 0..4 {
        let (wtok, _) = txn_mgr
            .begin(&tc, IsolationLevel::RepeatableRead, false)
            .unwrap();
        let mgr_c = txn_mgr.clone();
        let key_c = key.clone();
        let sc_c = sc.clone();
        let st_c = storage.clone();
        waiters.push(tokio::spawn(async move {
            let mut wtx = mgr_c.lock_tx(tc.tenant_id, wtok.tx_id).await.unwrap();
            let _ = wtx
                .put(
                    &st_c,
                    &sc_c,
                    mgr_c.lock_manager(),
                    key_c,
                    Bytes::from_static(b"x"),
                )
                .await;
        }));
    }
    tokio::time::sleep(Duration::from_millis(40)).await;
    let start = Instant::now();
    txn_mgr.abort_tenant_txns(tc.tenant_id).await;
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "concurrent abort_tenant_txns must not stall"
    );
    for w in waiters {
        let _ = w.await;
    }
    assert!(
        txn_mgr.list_active_txns().await.is_empty(),
        "all tenant txns must be aborted"
    );

    // 4. Shadowed SQL SAVEPOINTs preserve outer savepoint after RELEASE SAVEPOINT
    let node = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-v17-sp",
        mem_cfg(),
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let cli = SimpleDbClient::builder(node.url()).build().unwrap();
    cli.query("CREATE TABLE sp_t (id INT PRIMARY KEY)", vec![])
        .await
        .unwrap();
    let mut tx = cli.begin_tx(Default::default()).await.unwrap();
    tx.query("INSERT INTO sp_t VALUES (1)", vec![])
        .await
        .unwrap();
    tx.query("SAVEPOINT sp1", vec![]).await.unwrap();
    tx.query("INSERT INTO sp_t VALUES (2)", vec![])
        .await
        .unwrap();
    tx.query("SAVEPOINT sp1", vec![]).await.unwrap();
    tx.query("INSERT INTO sp_t VALUES (3)", vec![])
        .await
        .unwrap();
    tx.query("ROLLBACK TO SAVEPOINT sp1", vec![]).await.unwrap();
    // Row 3 undone, row 2 kept
    assert_eq!(
        rows_to_json(
            &tx.query("SELECT id FROM sp_t ORDER BY id", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(1)], vec![json!(2)]]
    );
    // Release inner sp1 -> outer sp1 is STILL valid and rolls back row 2!
    tx.query("RELEASE SAVEPOINT sp1", vec![]).await.unwrap();
    tx.query("ROLLBACK TO SAVEPOINT sp1", vec![]).await.unwrap();
    assert_eq!(
        rows_to_json(
            &tx.query("SELECT id FROM sp_t ORDER BY id", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(1)]]
    );
    tx.commit().await.unwrap();
    node.shutdown().await;
}

#[tokio::test]
async fn test_v17_sql_suite_1_generated_pk_ctas_cross_join_cross_db_multi_fk_and_update_join() {
    let node = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-v17-sql1",
        mem_cfg(),
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let cli = SimpleDbClient::builder(node.url()).build().unwrap();

    // 1. FastPlan::PkPointUpdate must NOT corrupt generated PK columns
    cli.query("CREATE TABLE gen_pk (a INT NOT NULL, b INT NOT NULL, k INT GENERATED ALWAYS AS (a + b) STORED PRIMARY KEY)", vec![]).await.unwrap();
    cli.query("INSERT INTO gen_pk (a, b) VALUES (1, 2)", vec![])
        .await
        .unwrap();
    cli.query("UPDATE gen_pk SET a = 10 WHERE k = 3", vec![])
        .await
        .unwrap();
    let g_rows = cli
        .query("SELECT a, b, k FROM gen_pk", vec![])
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&g_rows.rows),
        vec![vec![json!(10), json!(2), json!(12)]]
    );
    // Point lookup at old PK 3 must return 0 rows; new PK 12 returns 1 row
    assert!(
        cli.query("SELECT k FROM gen_pk WHERE k = 3", vec![])
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    assert_eq!(
        rows_to_json(
            &cli.query("SELECT k FROM gen_pk WHERE k = 12", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(12)]]
    );
    // Modifying base column type of a generated PK must be rejected cleanly
    assert!(
        cli.query(
            "ALTER TABLE gen_pk MODIFY COLUMN a VARCHAR(32) NOT NULL",
            vec![]
        )
        .await
        .is_err()
    );

    // 2. CREATE TABLE AS SELECT / LIKE / empty columns fail closed
    assert!(
        cli.query("CREATE TABLE ct_copy AS SELECT * FROM gen_pk", vec![])
            .await
            .is_err()
    );
    assert!(
        cli.query("CREATE TABLE ct_like LIKE gen_pk", vec![])
            .await
            .is_err()
    );
    assert!(cli.query("CREATE TABLE ct_empty ()", vec![]).await.is_err());

    // 3. CROSS JOIN ... ON must apply the ON predicate!
    cli.query("CREATE TABLE cj_a (id INT PRIMARY KEY, v INT)", vec![])
        .await
        .unwrap();
    cli.query("CREATE TABLE cj_b (id INT PRIMARY KEY, v INT)", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO cj_a VALUES (1, 10), (2, 20)", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO cj_b VALUES (1, 100), (2, 200)", vec![])
        .await
        .unwrap();
    let cj = cli
        .query(
            "SELECT a.id, b.v FROM cj_a a CROSS JOIN cj_b b ON a.id = b.id ORDER BY a.id",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&cj.rows),
        vec![vec![json!(1), json!(100)], vec![json!(2), json!(200)]]
    );

    // 4. Cross-database INSERT SELECT / UPDATE / DELETE resolves subqueries in session DB
    cli.query("CREATE DATABASE db1", vec![]).await.unwrap();
    cli.query("CREATE DATABASE db2", vec![]).await.unwrap();
    let db1_cli = SimpleDbClient::builder(node.url())
        .database("db1")
        .build()
        .unwrap();
    db1_cli
        .query("CREATE TABLE src (id INT PRIMARY KEY, v INT)", vec![])
        .await
        .unwrap();
    db1_cli
        .query("INSERT INTO src VALUES (1, 10), (2, 20)", vec![])
        .await
        .unwrap();
    db1_cli
        .query("CREATE TABLE db2.dst (id INT PRIMARY KEY, v INT)", vec![])
        .await
        .unwrap();
    db1_cli
        .query("INSERT INTO db2.dst SELECT id, v FROM src", vec![])
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(
            &db1_cli
                .query("SELECT id, v FROM db2.dst ORDER BY id", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(1), json!(10)], vec![json!(2), json!(20)]]
    );
    db1_cli.query("UPDATE db2.dst SET v = (SELECT MAX(v) FROM src) WHERE id IN (SELECT id FROM src WHERE id = 1)", vec![]).await.unwrap();
    assert_eq!(
        rows_to_json(
            &db1_cli
                .query("SELECT id, v FROM db2.dst ORDER BY id", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(1), json!(20)], vec![json!(2), json!(20)]]
    );
    db1_cli
        .query(
            "DELETE FROM db2.dst WHERE id IN (SELECT id FROM src WHERE id = 2)",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(
            &db1_cli
                .query("SELECT id, v FROM db2.dst ORDER BY id", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(1), json!(20)]]
    );

    // 5. Multiple FKs on DELETE: CASCADE + RESTRICT must reject; SET NULL + SET NULL must null both!
    cli.query("CREATE TABLE fk_p (id INT PRIMARY KEY)", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO fk_p VALUES (1)", vec![])
        .await
        .unwrap();
    cli.query("CREATE TABLE fk_c_res (id INT PRIMARY KEY, p1 INT REFERENCES fk_p(id) ON DELETE CASCADE, p2 INT REFERENCES fk_p(id) ON DELETE RESTRICT)", vec![]).await.unwrap();
    cli.query("INSERT INTO fk_c_res VALUES (10, 1, 1)", vec![])
        .await
        .unwrap();
    assert!(
        cli.query("DELETE FROM fk_p WHERE id = 1", vec![])
            .await
            .is_err(),
        "second RESTRICT FK must block DELETE even if first FK is CASCADE"
    );
    assert_eq!(
        rows_to_json(
            &cli.query("SELECT id FROM fk_c_res", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(10)]]
    );
    cli.query("DROP TABLE fk_c_res", vec![]).await.unwrap();

    cli.query("CREATE TABLE fk_c_sn (id INT PRIMARY KEY, p1 INT REFERENCES fk_p(id) ON DELETE SET NULL, p2 INT REFERENCES fk_p(id) ON DELETE SET NULL)", vec![]).await.unwrap();
    cli.query("INSERT INTO fk_c_sn VALUES (10, 1, 1)", vec![])
        .await
        .unwrap();
    cli.query("DELETE FROM fk_p WHERE id = 1", vec![])
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(
            &cli.query("SELECT id, p1, p2 FROM fk_c_sn", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(10), Value::Null, Value::Null]]
    );

    // 6. Multi-table UPDATE JOIN: mutating join key in 1:N join updates parent ONCE and ALL matching siblings ONCE!
    cli.query(
        "CREATE TABLE uj_a (id INT PRIMARY KEY, k INT, bal INT)",
        vec![],
    )
    .await
    .unwrap();
    cli.query(
        "CREATE TABLE uj_b (id INT PRIMARY KEY, k INT, w INT)",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO uj_a VALUES (1, 10, 100)", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO uj_b VALUES (1, 10, 5), (2, 10, 6)", vec![])
        .await
        .unwrap();
    cli.query(
        "UPDATE uj_a a JOIN uj_b b ON a.k = b.k SET a.k = 99, b.w = b.w + 1, a.bal = a.bal + b.w",
        vec![],
    )
    .await
    .unwrap();
    assert_eq!(
        rows_to_json(
            &cli.query("SELECT id, k, bal FROM uj_a", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(1), json!(99), json!(105)]]
    );
    assert_eq!(
        rows_to_json(
            &cli.query("SELECT id, w FROM uj_b ORDER BY id", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(1), json!(6)], vec![json!(2), json!(7)]]
    );

    // 7. ALTER TABLE MODIFY column type on FK parent stages schema before FK validation/cascade
    cli.query(
        "CREATE TABLE alt_p (id INT PRIMARY KEY, code VARCHAR(16) UNIQUE)",
        vec![],
    )
    .await
    .unwrap();
    cli.query("CREATE TABLE alt_c (id INT PRIMARY KEY, pcode VARCHAR(16) REFERENCES alt_p(code) ON UPDATE CASCADE)", vec![]).await.unwrap();
    cli.query("INSERT INTO alt_p VALUES (1, '10')", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO alt_c VALUES (1, '10')", vec![])
        .await
        .unwrap();
    // Incompatible type change (parent VARCHAR -> INT while child stays VARCHAR) MUST be caught instead of silently leaving a broken FK!
    assert!(
        cli.query("ALTER TABLE alt_p MODIFY COLUMN code INT", vec![])
            .await
            .is_err()
    );
    // Compatible widening (parent INT -> BIGINT while child is INT) succeeds cleanly
    cli.query(
        "CREATE TABLE alt_p2 (id INT PRIMARY KEY, code INT UNIQUE)",
        vec![],
    )
    .await
    .unwrap();
    cli.query("CREATE TABLE alt_c2 (id INT PRIMARY KEY, pcode INT REFERENCES alt_p2(code) ON UPDATE CASCADE)", vec![]).await.unwrap();
    cli.query("INSERT INTO alt_p2 VALUES (1, 10)", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO alt_c2 VALUES (1, 10)", vec![])
        .await
        .unwrap();
    cli.query("ALTER TABLE alt_p2 MODIFY COLUMN code BIGINT", vec![])
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(
            &cli.query("SELECT code FROM alt_p2", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(10)]]
    );

    node.shutdown().await;
}

#[tokio::test]
async fn test_v17_sql_suite_2_unsupported_clauses_collation_unnest_view_spaceship_pk_swap_and_locks()
 {
    // 1. Parenthesized SELECT ... FOR UPDATE classifies as Write
    assert_eq!(
        classify_sql("(SELECT * FROM t FOR UPDATE)"),
        StatementKind::Write
    );
    assert_eq!(
        classify_sql("(SELECT * FROM t FOR SHARE)"),
        StatementKind::Write
    );

    let node = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-v17-sql2",
        mem_cfg(),
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let cli = SimpleDbClient::builder(node.url()).build().unwrap();

    cli.query(
        "CREATE TABLE t_misc (id INT PRIMARY KEY, grp INT, v INT)",
        vec![],
    )
    .await
    .unwrap();
    cli.query(
        "INSERT INTO t_misc VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30)",
        vec![],
    )
    .await
    .unwrap();

    // 2. Unsupported clauses fail closed (never silently ignored!)
    assert!(
        cli.query(
            "SELECT grp, COUNT(*) FROM t_misc GROUP BY grp WITH ROLLUP",
            vec![]
        )
        .await
        .is_err()
    );
    assert!(
        cli.query("SELECT grp, COUNT(*) FROM t_misc GROUP BY ALL", vec![])
            .await
            .is_err()
    );
    assert!(
        cli.query("SELECT id, v FROM t_misc QUALIFY id > 1", vec![])
            .await
            .is_err()
    );

    // Parenthesized SELECT ... FOR UPDATE rejected in read-only tx
    let mut ro_tx = cli
        .begin_tx(simpledb_sdk::TxOptions {
            read_only: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        ro_tx
            .query("(SELECT * FROM t_misc FOR UPDATE)", vec![])
            .await
            .is_err()
    );
    ro_tx.rollback().await.unwrap();

    // 3. Explicit COLLATE utf8mb4_bin in IN, correlated IN/MIN unnest, and scalar subqueries on CI columns
    cli.query("CREATE TABLE ci_a (id INT PRIMARY KEY, gid INT, name VARCHAR(32) COLLATE utf8mb4_general_ci)", vec![]).await.unwrap();
    cli.query(
        "CREATE TABLE ci_b (id INT PRIMARY KEY, gid INT, k VARCHAR(32) COLLATE utf8mb4_general_ci)",
        vec![],
    )
    .await
    .unwrap();
    cli.query("CREATE INDEX idx_ci_a_name ON ci_a(name)", vec![])
        .await
        .unwrap();
    cli.query(
        "INSERT INTO ci_a VALUES (1, 1, 'Alice'), (2, 1, 'alice')",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO ci_b VALUES (1, 1, 'Alice')", vec![])
        .await
        .unwrap();

    let r_in = cli
        .query(
            "SELECT id FROM ci_a WHERE name IN (SELECT k COLLATE utf8mb4_bin FROM ci_b)",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(rows_to_json(&r_in.rows), vec![vec![json!(1)]]);

    let r_cin = cli.query("SELECT id FROM ci_a a WHERE a.name IN (SELECT b.k COLLATE utf8mb4_bin FROM ci_b b WHERE b.gid = a.gid)", vec![]).await.unwrap();
    assert_eq!(rows_to_json(&r_cin.rows), vec![vec![json!(1)]]);

    let r_cmin = cli.query("SELECT id FROM ci_a a WHERE a.name = (SELECT MIN(b.k COLLATE utf8mb4_bin) FROM ci_b b WHERE b.gid = a.gid)", vec![]).await.unwrap();
    assert_eq!(rows_to_json(&r_cmin.rows), vec![vec![json!(1)]]);

    let r_sc = cli
        .query(
            "SELECT id FROM ci_a WHERE name = (SELECT k COLLATE utf8mb4_bin FROM ci_b LIMIT 1)",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(rows_to_json(&r_sc.rows), vec![vec![json!(1)]]);

    // 4. Unnest ScalarAggAcc precision when mixing DECIMAL + BIGINT (no f64 degradation!)
    cli.query("CREATE TABLE dec_p (id INT PRIMARY KEY)", vec![])
        .await
        .unwrap();
    cli.query(
        "CREATE TABLE dec_c (id INT PRIMARY KEY, pid INT, kind INT, d DECIMAL(22, 2), i BIGINT)",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO dec_p VALUES (1)", vec![])
        .await
        .unwrap();
    cli.query(
        "INSERT INTO dec_c VALUES (1, 1, 1, 100000000000000000.01, 0), (2, 1, 2, 0.00, 1)",
        vec![],
    )
    .await
    .unwrap();
    let r_sum = cli.query(
        "SELECT p.id, (SELECT SUM(CASE WHEN c.kind = 1 THEN c.d ELSE c.i END) FROM dec_c c WHERE c.pid = p.id) AS total FROM dec_p p",
        vec![],
    ).await.unwrap();
    assert_eq!(
        r_sum.rows[0][1].to_string_lossy().as_deref(),
        Some("100000000000000001.01")
    );

    // 5. Cross-DB SELECT * view referenced in a correlated subquery
    cli.query("CREATE DATABASE vdb_outer", vec![])
        .await
        .unwrap();
    cli.query("CREATE DATABASE vdb_inner", vec![])
        .await
        .unwrap();
    cli.query(
        "CREATE TABLE vdb_outer.ot (id INT PRIMARY KEY, shared_col INT)",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO vdb_outer.ot VALUES (1, 100), (2, 200)", vec![])
        .await
        .unwrap();
    cli.query(
        "CREATE TABLE vdb_inner.it (id INT PRIMARY KEY, shared_col INT)",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO vdb_inner.it VALUES (1, 999)", vec![])
        .await
        .unwrap();
    let vdb_inner_cli = SimpleDbClient::builder(node.url())
        .database("vdb_inner")
        .build()
        .unwrap();
    vdb_inner_cli
        .query("CREATE VIEW v_all AS SELECT * FROM it", vec![])
        .await
        .unwrap();
    let vdb_outer_cli = SimpleDbClient::builder(node.url())
        .database("vdb_outer")
        .build()
        .unwrap();
    let r_view = vdb_outer_cli.query(
        "SELECT id FROM ot WHERE EXISTS (SELECT 1 FROM vdb_inner.v_all v WHERE v.id = ot.id AND shared_col = 999)",
        vec![],
    ).await.unwrap();
    assert_eq!(rows_to_json(&r_view.rows), vec![vec![json!(1)]]);

    // 6. Null-safe equality operator `<=>`
    let r_sp = cli
        .query(
            "SELECT NULL <=> NULL, NULL <=> 1, 1 <=> NULL, 1 <=> 1, 1 <=> 2",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&r_sp.rows),
        vec![vec![
            json!(true),
            json!(false),
            json!(false),
            json!(true),
            json!(false)
        ]]
    );
    cli.query(
        "CREATE TABLE sp_ci (id INT PRIMARY KEY, s VARCHAR(16) COLLATE utf8mb4_general_ci)",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO sp_ci VALUES (1, 'abc'), (2, NULL)", vec![])
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(
            &cli.query("SELECT id FROM sp_ci WHERE s <=> NULL", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(2)]]
    );
    assert_eq!(
        rows_to_json(
            &cli.query("SELECT id FROM sp_ci WHERE s <=> 'ABC'", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![vec![json!(1)]]
    );

    // 7. Multi-row PK shift (`id = id + 1`) and UNIQUE swap (`u = 4 - u`) succeed atomically, while true duplicate still fails!
    cli.query(
        "CREATE TABLE swap_t (id INT PRIMARY KEY, u INT UNIQUE)",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO swap_t VALUES (1, 1), (2, 2), (3, 3)", vec![])
        .await
        .unwrap();
    cli.query("UPDATE swap_t SET id = id + 1", vec![])
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(
            &cli.query("SELECT id, u FROM swap_t ORDER BY id", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![
            vec![json!(2), json!(1)],
            vec![json!(3), json!(2)],
            vec![json!(4), json!(3)]
        ]
    );
    cli.query("UPDATE swap_t SET u = 4 - u", vec![])
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(
            &cli.query("SELECT id, u FROM swap_t ORDER BY id", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![
            vec![json!(2), json!(3)],
            vec![json!(3), json!(2)],
            vec![json!(4), json!(1)]
        ]
    );
    assert!(
        cli.query("UPDATE swap_t SET id = 10", vec![])
            .await
            .is_err()
    );
    assert_eq!(
        rows_to_json(
            &cli.query("SELECT id, u FROM swap_t ORDER BY id", vec![])
                .await
                .unwrap()
                .rows
        ),
        vec![
            vec![json!(2), json!(3)],
            vec![json!(3), json!(2)],
            vec![json!(4), json!(1)]
        ]
    );

    node.shutdown().await;
}

#[tokio::test]
async fn test_v17_server_router_oidc_and_sdk_typed_params() {
    let tmp = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();

    // 1. Rust SDK typed Decimal/Date/Timestamp query parameters compare properly (do NOT coerce to String & wipe table!)
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm-v17".into()),
    };
    let cell1 = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-v17-1",
        mem_cfg(),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let cell2 = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-v17-2",
        mem_cfg(),
        TxnConfig::default(),
        auth,
        ServerOptions::default(),
    )
    .await
    .unwrap();

    let tenant_resp: Value = http
        .post(format!("{}/v1/admin/tenants", cell1.url()))
        .bearer_auth("adm-v17")
        .json(&json!({ "slug": "sdk_t" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let api_key = tenant_resp["initial_api_key"].as_str().unwrap().to_string();
    let sdk = SimpleDbClient::builder(cell1.url())
        .tenant("sdk_t")
        .api_key(api_key)
        .build()
        .unwrap();
    sdk.query(
        "CREATE TABLE orders_t (id INT PRIMARY KEY, amount DECIMAL(12, 2), d DATE)",
        vec![],
    )
    .await
    .unwrap();
    sdk.query(
        "INSERT INTO orders_t VALUES (1, ?, ?), (2, ?, ?)",
        vec![
            dec_datum("9.99"),
            Datum::Date(
                chrono::NaiveDate::from_ymd_opt(2026, 1, 10)
                    .unwrap()
                    .num_days_from_ce()
                    - 719_163,
            ),
            dec_datum("250.00"),
            Datum::Date(
                chrono::NaiveDate::from_ymd_opt(2026, 6, 15)
                    .unwrap()
                    .num_days_from_ce()
                    - 719_163,
            ),
        ],
    )
    .await
    .unwrap();
    let eq_r = sdk
        .query(
            "SELECT id FROM orders_t WHERE amount = ?",
            vec![dec_datum("9.99")],
        )
        .await
        .unwrap();
    assert_eq!(rows_to_json(&eq_r.rows), vec![vec![json!(1)]]);
    // DELETE WHERE amount < 50.00 must ONLY delete row 1 (9.99), NOT row 2 (250.00)!
    let del_r = sdk
        .query(
            "DELETE FROM orders_t WHERE amount < ?",
            vec![dec_datum("50.00")],
        )
        .await
        .unwrap();
    assert_eq!(del_r.rows_affected, 1);
    let rem_r = sdk
        .query(
            "SELECT id FROM orders_t WHERE d > ?",
            vec![Datum::Date(
                chrono::NaiveDate::from_ymd_opt(2026, 3, 1)
                    .unwrap()
                    .num_days_from_ce()
                    - 719_163,
            )],
        )
        .await
        .unwrap();
    assert_eq!(rows_to_json(&rem_r.rows), vec![vec![json!(2)]]);

    // 2. Router GET /v1/router/topology immediately syncs from shared topology store
    let topo_store = ObjectStoreConfig::LocalFs {
        root: tmp
            .path()
            .join("router_topo")
            .to_string_lossy()
            .into_owned(),
    };
    let r_opts = RouterOptions {
        admin_token: Some("radm-v17".into()),
        auth_enabled: true,
        topology_storage: Some(topo_store),
        ..RouterOptions::default()
    };
    let router_a = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        cell1.url(),
        vec![],
        r_opts.clone(),
    )
    .await
    .unwrap();
    let router_b =
        start_router_node_with_options("127.0.0.1:0".parse().unwrap(), cell1.url(), vec![], r_opts)
            .await
            .unwrap();

    let add_c2 = http
        .post(format!("{}/v1/router/cells", router_a.url()))
        .bearer_auth("radm-v17")
        .json(&json!({ "cell_id": "cell-2", "primary_url": cell2.url(), "replica_urls": [] }))
        .send()
        .await
        .unwrap();
    assert_eq!(add_c2.status(), 201);

    let topo_b: Value = http
        .get(format!("{}/v1/router/topology", router_b.url()))
        .bearer_auth("radm-v17")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cells_b = topo_b["cells"].as_array().unwrap();
    assert!(
        cells_b.iter().any(|c| c["cell_id"] == "cell-2"),
        "router_b GET /v1/router/topology must sync from shared store immediately; got {topo_b}"
    );

    // 3. Router must NOT unsafely retry non-idempotent write returning 503 onto another cell!
    let mock_c1_hits = Arc::new(AtomicUsize::new(0));
    let mock_c2_hits = Arc::new(AtomicUsize::new(0));
    let h1 = mock_c1_hits.clone();
    let h2 = mock_c2_hits.clone();
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a1 = l1.local_addr().unwrap();
    let s1 = tokio::spawn(async move {
        let app = Router::new()
            .route("/v1/query", post(move || {
                let h = h1.clone();
                async move { h.fetch_add(1, Ordering::SeqCst); (axum::http::StatusCode::SERVICE_UNAVAILABLE, "{\"error\":{\"code\":1205,\"sql_state\":\"HY000\",\"message\":\"busy\",\"retryable\":true}}") }
            }))
            .route("/v1/health", get(|| async { "{\"status\":\"ok\",\"visible_lsn\":1}" }));
        let _ = axum::serve(l1, app).await;
    });
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a2 = l2.local_addr().unwrap();
    let s2 = tokio::spawn(async move {
        let app = Router::new()
            .route("/v1/query", post(move || {
                let h = h2.clone();
                async move { h.fetch_add(1, Ordering::SeqCst); (axum::http::StatusCode::OK, "{\"columns\":[],\"rows\":[],\"rows_affected\":1,\"lsn\":1,\"node_role\":\"primary\",\"execution_ms\":0.1}") }
            }))
            .route("/v1/health", get(|| async { "{\"status\":\"ok\",\"visible_lsn\":1}" }));
        let _ = axum::serve(l2, app).await;
    });

    let topo_store2 = ObjectStoreConfig::LocalFs {
        root: tmp
            .path()
            .join("router_topo2")
            .to_string_lossy()
            .into_owned(),
    };
    let r2_opts = RouterOptions {
        admin_token: Some("radm-v17".into()),
        auth_enabled: true,
        topology_storage: Some(topo_store2),
        ..RouterOptions::default()
    };
    let ra = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        format!("http://{a1}"),
        vec![],
        r2_opts.clone(),
    )
    .await
    .unwrap();
    let rb = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        format!("http://{a1}"),
        vec![],
        r2_opts,
    )
    .await
    .unwrap();
    assert_eq!(
        http.post(format!("{}/v1/router/cells", ra.url())).bearer_auth("radm-v17")
            .json(&json!({ "cell_id": "cell-2", "primary_url": format!("http://{a2}"), "replica_urls": [] }))
            .send().await.unwrap().status(),
        201
    );
    assert_eq!(
        http.put(format!("{}/v1/router/tenants/migt/cell", ra.url()))
            .bearer_auth("radm-v17")
            .json(&json!({ "cell_id": "cell-2" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let w_resp = http
        .post(format!("{}/v1/query", rb.url()))
        .header("x-db-tenant", "migt")
        .json(&json!({ "sql": "INSERT INTO t VALUES (1)", "params": [] }))
        .send()
        .await
        .unwrap();
    assert_eq!(w_resp.status(), 503);
    assert_eq!(mock_c1_hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        mock_c2_hits.load(Ordering::SeqCst),
        0,
        "non-idempotent 503 write must NOT retry across cells!"
    );
    let w_idem_resp = http
        .post(format!("{}/v1/query", rb.url()))
        .header("x-db-tenant", "migt")
        .header("idempotency-key", "idem-safe-1")
        .json(&json!({ "sql": "INSERT INTO t VALUES (1)", "params": [] }))
        .send()
        .await
        .unwrap();
    assert_eq!(w_idem_resp.status(), 200);
    assert_eq!(mock_c2_hits.load(Ordering::SeqCst), 1);

    // 4. OIDC JWKS negative caching & skip forced refresh when `kid` is already known
    let jwks_hits = Arc::new(AtomicUsize::new(0));
    let jh = jwks_hits.clone();
    let jl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ja = jl.local_addr().unwrap();
    let js = tokio::spawn(async move {
        let app = Router::new().route(
            "/jwks-err",
            get(move || {
                let h = jh.clone();
                async move {
                    h.fetch_add(1, Ordering::SeqCst);
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR
                }
            }),
        );
        let _ = axum::serve(jl, app).await;
    });
    let verifier = OidcVerifier::new(
        OidcConfig {
            enabled: true,
            jwks_uri: Some(format!("http://{ja}/jwks-err")),
            ..OidcConfig::default()
        },
        http.clone(),
    );
    let fake_jwt =
        "eyJhbGciOiJSUzI1NiIsImtpZCI6ImstMSJ9.eyJzdWIiOiJ1MSIsImV4cCI6OTk5OTk5OTk5OX0.AAAA";
    assert!(verifier.verify_jwt(fake_jwt).await.is_err());
    assert!(verifier.verify_jwt(fake_jwt).await.is_err());
    assert_eq!(
        jwks_hits.load(Ordering::SeqCst),
        1,
        "OIDC JWKS failure must enter negative cooldown instead of hammering JWKS"
    );

    let jwks_ok_hits = Arc::new(AtomicUsize::new(0));
    let joh = jwks_ok_hits.clone();
    let jlo = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let jao = jlo.local_addr().unwrap();
    let jwk_body = json!({
        "keys": [{
            "kty": "EC",
            "crv": "P-256",
            "kid": "k-1",
            "use": "sig",
            "x": "a29f0r9W_6k2x0V0z7bR_7J3W0r8X7F5vM8M_8J3W0o",
            "y": "b29f0r9W_6k2x0V0z7bR_7J3W0r8X7F5vM8M_8J3W0o"
        }]
    })
    .to_string();
    let jso = tokio::spawn(async move {
        let app = Router::new().route(
            "/jwks-ok",
            get(move || {
                let h = joh.clone();
                let b = jwk_body.clone();
                async move {
                    h.fetch_add(1, Ordering::SeqCst);
                    (axum::http::StatusCode::OK, b)
                }
            }),
        );
        let _ = axum::serve(jlo, app).await;
    });
    let verifier2 = OidcVerifier::new(
        OidcConfig {
            enabled: true,
            jwks_uri: Some(format!("http://{jao}/jwks-ok")),
            ..OidcConfig::default()
        },
        http.clone(),
    );
    let fake_es256 =
        "eyJhbGciOiJFUzI1NiIsImtpZCI6ImstMSJ9.eyJzdWIiOiJ1MSIsImV4cCI6OTk5OTk5OTk5OX0.AAAA";
    assert!(verifier2.verify_jwt(fake_es256).await.is_err());
    assert_eq!(
        jwks_ok_hits.load(Ordering::SeqCst),
        1,
        "bad signature for known kid must NOT trigger a second JWKS fetch"
    );

    let _ = Statement::new("SELECT 1", vec![]);
    jso.abort();
    js.abort();
    s2.abort();
    s1.abort();
    rb.shutdown().await;
    ra.shutdown().await;
    router_b.shutdown().await;
    router_a.shutdown().await;
    cell2.shutdown().await;
    cell1.shutdown().await;
}
