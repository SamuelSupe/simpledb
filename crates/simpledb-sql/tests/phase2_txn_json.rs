use std::sync::Arc;
use std::time::Duration;

use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, Durability, IsolationLevel, TenantContext};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;

async fn setup_engine(
    spill_threshold: usize,
    spill_dir: Option<String>,
) -> (tempfile::TempDir, Arc<SqlEngine>) {
    let tmp = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: tmp.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let storage = PrimaryStorage::open(scfg).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let catalog = CatalogManager::new(storage.clone());
    let txn_cfg = TxnConfig {
        write_buffer_spill_threshold_bytes: spill_threshold,
        spill_dir,
        ..TxnConfig::default()
    };
    let txn_mgr = TxnManager::new("p2", txn_cfg, storage.clone());
    let engine = SqlEngine::new(storage, txn_mgr, catalog, tenants, 4096, 500);
    (tmp, engine)
}

fn opts(tx_id: Option<simpledb_common::TxId>) -> QueryRequestOpts {
    QueryRequestOpts {
        tx_id,
        ..QueryRequestOpts::default()
    }
}

#[tokio::test]
async fn test_spill_to_disk_and_sql_nested_savepoints() {
    let spill_dir = tempfile::tempdir().unwrap();
    let (_tmp, sql) = setup_engine(1024, Some(spill_dir.path().to_string_lossy().into())).await;
    let tc = TenantContext::default_tenant();

    sql.execute(
        &tc,
        opts(None),
        "CREATE TABLE big_kv (id BIGINT PRIMARY KEY, body TEXT)",
        &[],
    )
    .await
    .unwrap();

    // Begin interactive transaction, stage > 30KB (> 1KB threshold -> triggers Spill-to-Disk!)
    let (tok, _) = sql
        .txn_manager()
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let tx_id = tok.tx_id;
    let chunk = "A".repeat(400);
    for i in 1..=30i64 {
        sql.execute(
            &tc,
            opts(Some(tx_id)),
            "INSERT INTO big_kv (id, body) VALUES (?, ?)",
            &[Datum::Int64(i), Datum::String(chunk.clone())],
        )
        .await
        .unwrap();
    }

    // Verify spill file actually exists on disk and RAM inline_bytes stayed bounded!
    {
        let arc = sql.txn_manager().get_tx(tc.tenant_id, tx_id).await.unwrap();
        let tx = arc.lock().await;
        assert!(
            tx.write_buffer.is_spilled(),
            "expected large transaction to spill to disk"
        );
        assert!(tx.write_buffer.inline_bytes() <= 1024);
        assert!(tx.write_buffer.spill_file_path().unwrap().exists());
    }

    // Explicit SQL SAVEPOINT sp1 -> insert 31..35 -> SAVEPOINT sp2 -> insert 36..40 -> ROLLBACK TO sp2 -> RELEASE sp1!
    sql.execute(&tc, opts(Some(tx_id)), "SAVEPOINT sp1", &[])
        .await
        .unwrap();
    for i in 31..=35i64 {
        sql.execute(
            &tc,
            opts(Some(tx_id)),
            "INSERT INTO big_kv (id, body) VALUES (?, ?)",
            &[Datum::Int64(i), Datum::String(chunk.clone())],
        )
        .await
        .unwrap();
    }
    sql.execute(&tc, opts(Some(tx_id)), "SAVEPOINT sp2", &[])
        .await
        .unwrap();
    for i in 36..=40i64 {
        sql.execute(
            &tc,
            opts(Some(tx_id)),
            "INSERT INTO big_kv (id, body) VALUES (?, ?)",
            &[Datum::Int64(i), Datum::String(chunk.clone())],
        )
        .await
        .unwrap();
    }
    sql.execute(&tc, opts(Some(tx_id)), "ROLLBACK TO SAVEPOINT sp2", &[])
        .await
        .unwrap();
    // Rows 36..40 gone, 1..35 still visible inside spilled tx!
    let mid = sql
        .execute(&tc, opts(Some(tx_id)), "SELECT COUNT(*) FROM big_kv", &[])
        .await
        .unwrap();
    assert_eq!(mid.rows[0][0], Datum::Int64(35));

    sql.execute(&tc, opts(Some(tx_id)), "RELEASE SAVEPOINT sp1", &[])
        .await
        .unwrap();
    // sp2 was nested inside sp1 so rolling back to sp2 now MUST fail with SavepointNotFound (1305)!
    let err = sql
        .execute(&tc, opts(Some(tx_id)), "ROLLBACK TO SAVEPOINT sp2", &[])
        .await
        .unwrap_err();
    assert!(matches!(err, DbError::SavepointNotFound(_)));

    sql.txn_manager()
        .commit(tc.tenant_id, tx_id, Durability::Sync, None)
        .await
        .unwrap();

    // Verify all 35 spilled rows committed intact AND spill file was cleaned up!
    let final_cnt = sql
        .execute(&tc, opts(None), "SELECT COUNT(*) FROM big_kv", &[])
        .await
        .unwrap();
    assert_eq!(final_cnt.rows[0][0], Datum::Int64(35));
    let leftover: Vec<_> = std::fs::read_dir(spill_dir.path()).unwrap().collect();
    assert!(
        leftover.is_empty(),
        "expected 0 leaked spill files after commit, found {}",
        leftover.len()
    );
}

#[tokio::test]
async fn test_foreign_key_constraints_and_cascades() {
    let (_tmp, sql) = setup_engine(16 * 1024 * 1024, None).await;
    let tc = TenantContext::default_tenant();

    sql.execute(
        &tc,
        opts(None),
        "CREATE TABLE depts (id BIGINT PRIMARY KEY, name VARCHAR(64))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, opts(None), "CREATE TABLE emps (id BIGINT PRIMARY KEY, dept_id BIGINT, FOREIGN KEY (dept_id) REFERENCES depts(id) ON DELETE CASCADE ON UPDATE CASCADE)", &[]).await.unwrap();
    sql.execute(&tc, opts(None), "CREATE TABLE logs (id BIGINT PRIMARY KEY, emp_id BIGINT, FOREIGN KEY (emp_id) REFERENCES emps(id) ON DELETE SET NULL)", &[]).await.unwrap();
    sql.execute(&tc, opts(None), "CREATE TABLE locks_ref (id BIGINT PRIMARY KEY, dept_id BIGINT, FOREIGN KEY (dept_id) REFERENCES depts(id) ON DELETE RESTRICT)", &[]).await.unwrap();

    sql.execute(
        &tc,
        opts(None),
        "INSERT INTO depts (id, name) VALUES (1, 'Eng'), (2, 'Sales')",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        opts(None),
        "INSERT INTO emps (id, dept_id) VALUES (10, 1), (11, 1), (12, 2)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        opts(None),
        "INSERT INTO logs (id, emp_id) VALUES (100, 10)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        opts(None),
        "INSERT INTO locks_ref (id, dept_id) VALUES (200, 2)",
        &[],
    )
    .await
    .unwrap();

    // 1. Insert child with missing parent -> 1452 ForeignKeyViolation!
    let err = sql
        .execute(
            &tc,
            opts(None),
            "INSERT INTO emps (id, dept_id) VALUES (99, 999)",
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DbError::ForeignKeyViolation(_)));

    // 2. Delete dept 2 blocked by RESTRICT in locks_ref -> 1451 ForeignKeyReferenced (and dept 2 still exists!)
    let err2 = sql
        .execute(&tc, opts(None), "DELETE FROM depts WHERE id = 2", &[])
        .await
        .unwrap_err();
    assert!(matches!(err2, DbError::ForeignKeyReferenced(_)));
    let chk2 = sql
        .execute(
            &tc,
            opts(None),
            "SELECT COUNT(*) FROM depts WHERE id = 2",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(chk2.rows[0][0], Datum::Int64(1));

    // 3. UPDATE parent PK (dept 1 -> 101) cascades to emps!
    sql.execute(
        &tc,
        opts(None),
        "UPDATE depts SET id = 101 WHERE id = 1",
        &[],
    )
    .await
    .unwrap();
    let e_after_upd = sql
        .execute(
            &tc,
            opts(None),
            "SELECT dept_id FROM emps WHERE id = 10",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(e_after_upd.rows[0][0], Datum::Int64(101));

    // 4. DELETE dept 101 -> cascades DELETE to emps (10, 11) -> cascades SET NULL to logs (100)!
    sql.execute(&tc, opts(None), "DELETE FROM depts WHERE id = 101", &[])
        .await
        .unwrap();
    assert_eq!(
        sql.execute(
            &tc,
            opts(None),
            "SELECT COUNT(*) FROM emps WHERE dept_id = 101",
            &[]
        )
        .await
        .unwrap()
        .rows[0][0],
        Datum::Int64(0)
    );
    assert_eq!(
        sql.execute(
            &tc,
            opts(None),
            "SELECT emp_id FROM logs WHERE id = 100",
            &[]
        )
        .await
        .unwrap()
        .rows[0][0],
        Datum::Null
    );
}

#[tokio::test]
async fn test_json_wildcard_range_index_and_json_schema_check() {
    let (_tmp, sql) = setup_engine(16 * 1024 * 1024, None).await;
    let tc = TenantContext::default_tenant();

    let schema_json = r#"{"type":"object","required":["items"],"properties":{"items":{"type":"array","minItems":1,"items":{"type":"object","required":["tag","price"],"properties":{"tag":{"type":"string"},"price":{"type":"number","minimum":0}}}}}}"#;
    let ddl = format!(
        "CREATE TABLE carts (id BIGINT PRIMARY KEY, doc JSON NOT NULL, CONSTRAINT chk_cart CHECK (JSON_SCHEMA_VALID('{schema_json}', doc)))"
    );
    sql.execute(&tc, opts(None), &ddl, &[]).await.unwrap();
    sql.execute(
        &tc,
        opts(None),
        "CREATE TABLE carts_plain (id BIGINT PRIMARY KEY, doc JSON NOT NULL)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        opts(None),
        "CREATE INDEX idx_cart_inv ON carts (doc) USING INVERTED",
        &[],
    )
    .await
    .unwrap();

    // Invalid JSON documents rejected by CHECK (JSON_SCHEMA_VALID(...)) with 3819!
    let bad_empty = sql
        .execute(
            &tc,
            opts(None),
            r#"INSERT INTO carts (id, doc) VALUES (99, '{"items":[]}')"#,
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(bad_empty, DbError::CheckConstraintViolation(_)));
    let bad_neg = sql
        .execute(
            &tc,
            opts(None),
            r#"INSERT INTO carts (id, doc) VALUES (98, '{"items":[{"tag":"x","price":-5}]}')"#,
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(bad_neg, DbError::CheckConstraintViolation(_)));

    // JSON_SCHEMA_VALIDATION_REPORT returns structured report
    let rep = sql.execute(&tc, opts(None), &format!(r#"SELECT JSON_SCHEMA_VALIDATION_REPORT('{schema_json}', '{{"items":[]}}')->>'$.valid'"#), &[]).await.unwrap();
    assert_eq!(rep.rows[0][0], Datum::String("false".into()));

    // Insert valid carts into both indexed `carts` and unindexed `carts_plain`
    let docs = [
        (
            1,
            r#"{"items":[{"tag":"rust","price":50},{"tag":"db","price":180}],"tags":["rust","oltp"]}"#,
        ),
        (
            2,
            r#"{"items":[{"tag":"go","price":120},{"tag":"web","price":260}],"tags":["go","edge"]}"#,
        ),
        (
            3,
            r#"{"items":[{"tag":"rust","price":300}],"tags":["rust","ai"]}"#,
        ),
        (
            4,
            r#"{"items":[{"tag":"py","price":40}],"tags":["python"]}"#,
        ),
    ];
    for (id, d) in docs {
        sql.execute(
            &tc,
            opts(None),
            "INSERT INTO carts (id, doc) VALUES (?, ?)",
            &[Datum::Int64(id), Datum::String(d.into())],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            opts(None),
            "INSERT INTO carts_plain (id, doc) VALUES (?, ?)",
            &[Datum::Int64(id), Datum::String(d.into())],
        )
        .await
        .unwrap();
    }

    // Wildcard array range query: $.items[*].price >= 100 AND <= 200 -> matches rows 1 (180) and 2 (120)!
    let q_range = "SELECT id FROM carts WHERE doc->'$.items[*].price' >= 100 AND doc->'$.items[*].price' <= 200 ORDER BY id ASC";
    let q_range_plain = "SELECT id FROM carts_plain WHERE doc->'$.items[*].price' >= 100 AND doc->'$.items[*].price' <= 200 ORDER BY id ASC";
    let r_idx = sql.execute(&tc, opts(None), q_range, &[]).await.unwrap();
    let r_pln = sql
        .execute(&tc, opts(None), q_range_plain, &[])
        .await
        .unwrap();
    assert_eq!(
        r_idx.rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]
    );
    assert_eq!(r_idx.rows, r_pln.rows);

    // Wildcard array equality query: $.items[*].tag = '"rust"' -> matches rows 1 and 3!
    let r_tag = sql
        .execute(
            &tc,
            opts(None),
            r#"SELECT id FROM carts WHERE doc->'$.items[*].tag' = '"rust"' ORDER BY id ASC"#,
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        r_tag.rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(3)]]
    );

    // JSON_OVERLAPS
    let r_ov = sql.execute(&tc, opts(None), r#"SELECT id FROM carts WHERE JSON_OVERLAPS(doc->'$.tags', '["edge","ai"]') ORDER BY id ASC"#, &[]).await.unwrap();
    assert_eq!(
        r_ov.rows,
        vec![vec![Datum::Int64(2)], vec![Datum::Int64(3)]]
    );
}

#[tokio::test]
async fn test_online_create_index_concurrent_backfill_and_unique_rollback() {
    let (_tmp, sql) = setup_engine(16 * 1024 * 1024, None).await;
    let tc = TenantContext::default_tenant();

    sql.execute(
        &tc,
        opts(None),
        "CREATE TABLE users (id BIGINT PRIMARY KEY, email VARCHAR(64), score BIGINT)",
        &[],
    )
    .await
    .unwrap();
    for i in 1..=350i64 {
        sql.execute(
            &tc,
            opts(None),
            "INSERT INTO users (id, email, score) VALUES (?, ?, ?)",
            &[
                Datum::Int64(i),
                Datum::String(format!("u{i}@ex.com")),
                Datum::Int64(i % 20),
            ],
        )
        .await
        .unwrap();
    }

    // Launch online async CREATE INDEX while concurrently mutating rows (update, insert, delete)!
    let job_out = sql
        .execute_create_index_online(
            &tc,
            "default",
            "CREATE INDEX idx_score ON users (score)",
            true,
        )
        .await
        .unwrap();
    let job_id = job_out.rows[0][0].as_str().unwrap().to_string();

    // Concurrent DML during WriteOnly / Backfilling!
    sql.execute(
        &tc,
        opts(None),
        "UPDATE users SET score = 999 WHERE id = 10",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, opts(None), "DELETE FROM users WHERE id = 20", &[])
        .await
        .unwrap();
    sql.execute(
        &tc,
        opts(None),
        "INSERT INTO users (id, email, score) VALUES (500, 'new@ex.com', 999)",
        &[],
    )
    .await
    .unwrap();

    // Wait for background online index build to complete!
    let mut ready = false;
    for _ in 0..40 {
        if sql
            .list_index_jobs()
            .into_iter()
            .any(|j| j.job_id == job_id && j.state == "ready")
        {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(ready, "online index build did not reach ready state");

    // Verify zero ghost entries and exact match for both updated and inserted rows!
    let r_999 = sql
        .execute(
            &tc,
            opts(None),
            "SELECT id FROM users WHERE score = 999 ORDER BY id ASC",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        r_999.rows,
        vec![vec![Datum::Int64(10)], vec![Datum::Int64(500)]]
    );
    // Deleted row 20 (originally score=0) must NOT appear via index!
    let r_0 = sql
        .execute(
            &tc,
            opts(None),
            "SELECT id FROM users WHERE score = 0 ORDER BY id ASC",
            &[],
        )
        .await
        .unwrap();
    assert!(!r_0.rows.contains(&vec![Datum::Int64(20)]));

    // Online UNIQUE index on duplicate values MUST fail cleanly & roll back WriteOnly metadata!
    let dup_err = sql
        .execute_create_index_online(
            &tc,
            "default",
            "CREATE UNIQUE INDEX uk_score ON users (score)",
            false,
        )
        .await;
    assert!(matches!(dup_err, Err(DbError::DuplicateKey(_))));
    let schema = sql
        .catalog()
        .get_table(tc.tenant_id, "default", "users", None)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !schema.indexes.iter().any(|i| i.name == "uk_score"),
        "failed UNIQUE index must be cleaned up from catalog"
    );
}

#[tokio::test]
async fn test_rc_atomic_statement_snapshot_strict_lock_rollback_and_streaming_spill_commit() {
    use simpledb_storage::{ReplicaStorage, StorageEngine};

    let tmp = tempfile::tempdir().unwrap();
    let spill_dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: tmp.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        memtable_size_bytes: 256 * 1024, // 256 KiB chunk cap -> multi-SST streaming ingest!
        // Inspect the ingested files before background compaction can replace them.
        l0_compaction_trigger: 64,
        ..StorageConfig::default()
    };
    let storage = PrimaryStorage::open(scfg.clone()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let catalog = CatalogManager::new(storage.clone());
    let txn_cfg = TxnConfig {
        lock_wait_timeout_ms: 300,
        write_buffer_spill_threshold_bytes: 1024,
        spill_dir: Some(spill_dir.path().to_string_lossy().into()),
        ..TxnConfig::default()
    };
    let txn_mgr = TxnManager::new("p2-fix", txn_cfg, storage.clone());
    let sql = SqlEngine::new(
        storage.clone(),
        txn_mgr.clone(),
        catalog,
        tenants,
        4096,
        500,
    );
    let tc = TenantContext::default_tenant();

    // 1. ReadCommitted atomic statement-level snapshot: pinning keeps effective_read_ts invariant across concurrent commits
    sql.execute(
        &tc,
        opts(None),
        "CREATE TABLE rc_t (id BIGINT PRIMARY KEY, v BIGINT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, opts(None), "INSERT INTO rc_t VALUES (1, 10)", &[])
        .await
        .unwrap();
    let (tok_rc, _) = txn_mgr
        .begin(&tc, IsolationLevel::ReadCommitted, true)
        .unwrap();
    {
        let arc = txn_mgr.get_tx(tc.tenant_id, tok_rc.tx_id).await.unwrap();
        let mut tx = arc.lock().await;
        let pinned = tx.begin_statement_snapshot(sql.storage());
        // Concurrent commit advances visible_lsn while statement snapshot is pinned
        sql.execute(&tc, opts(None), "UPDATE rc_t SET v = 20 WHERE id = 1", &[])
            .await
            .unwrap();
        assert!(sql.storage().visible_lsn() > pinned);
        assert_eq!(
            tx.effective_read_ts(sql.storage()),
            pinned,
            "ReadCommitted must stay pinned within one statement"
        );
        tx.clear_statement_snapshot();
        assert_eq!(
            tx.effective_read_ts(sql.storage()),
            sql.storage().visible_lsn(),
            "next statement must advance snapshot"
        );
    }
    txn_mgr.rollback(tc.tenant_id, tok_rc.tx_id).await.unwrap();

    // 2. StrictSnapshot interactive multi-row UPDATE hitting WriteConflict on row 2 releases newly acquired lock on row 1
    sql.execute(
        &tc,
        opts(None),
        "CREATE TABLE ss_t (id BIGINT PRIMARY KEY, v BIGINT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        opts(None),
        "INSERT INTO ss_t VALUES (1, 10), (2, 20)",
        &[],
    )
    .await
    .unwrap();
    let (tok_ss, _) = txn_mgr
        .begin(&tc, IsolationLevel::StrictSnapshot, false)
        .unwrap();
    // Concurrent writer commits update to row 2 (lsn > tok_ss.read_ts)
    sql.execute(&tc, opts(None), "UPDATE ss_t SET v = 22 WHERE id = 2", &[])
        .await
        .unwrap();
    // Interactive StrictSnapshot UPDATE touches row 1 (locks & stages) then hits WriteConflict on row 2
    let conflict_err = sql
        .execute(
            &tc,
            opts(Some(tok_ss.tx_id)),
            "UPDATE ss_t SET v = 99 WHERE id IN (1, 2)",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(conflict_err, DbError::WriteConflict(_)),
        "expected WriteConflict, got {conflict_err:?}"
    );
    // Verify row 1's newly acquired lock was released on statement rollback so another writer succeeds immediately!
    {
        let arc = txn_mgr.get_tx(tc.tenant_id, tok_ss.tx_id).await.unwrap();
        assert!(
            arc.lock().await.held_locks.is_empty(),
            "aborted statement must release newly acquired locks"
        );
    }
    sql.execute(&tc, opts(None), "UPDATE ss_t SET v = 111 WHERE id = 1", &[])
        .await
        .unwrap();
    txn_mgr.rollback(tc.tenant_id, tok_ss.tx_id).await.unwrap();

    // 2b. Pre-existing locks acquired by an earlier statement MUST still be preserved when a later statement aborts
    let (tok_keep, _) = txn_mgr
        .begin(&tc, IsolationLevel::StrictSnapshot, false)
        .unwrap();
    sql.execute(
        &tc,
        opts(Some(tok_keep.tx_id)),
        "SELECT v FROM ss_t WHERE id = 1 FOR UPDATE",
        &[],
    )
    .await
    .unwrap();
    let locks_before = {
        let arc = txn_mgr.get_tx(tc.tenant_id, tok_keep.tx_id).await.unwrap();
        let held = arc.lock().await.held_locks.clone();
        assert_eq!(
            held.len(),
            2,
            "FOR UPDATE must hold both table Shared schema lock and row 1 Exclusive lock"
        );
        held
    };
    sql.execute(&tc, opts(None), "UPDATE ss_t SET v = 23 WHERE id = 2", &[])
        .await
        .unwrap();
    let err_keep = sql
        .execute(
            &tc,
            opts(Some(tok_keep.tx_id)),
            "UPDATE ss_t SET v = 88 WHERE id IN (1, 2)",
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(err_keep, DbError::WriteConflict(_)));
    {
        let arc = txn_mgr.get_tx(tc.tenant_id, tok_keep.tx_id).await.unwrap();
        assert_eq!(
            arc.lock().await.held_locks,
            locks_before,
            "pre-existing FOR UPDATE locks on schema & row 1 must be preserved"
        );
    }
    txn_mgr
        .rollback(tc.tenant_id, tok_keep.tx_id)
        .await
        .unwrap();

    // 3. Large spilled transaction commits via bounded-RAM streaming SST direct-ingest (multi-SST + idempotency + replica + restart)
    sql.execute(
        &tc,
        opts(None),
        "CREATE TABLE bulk_t (id BIGINT PRIMARY KEY, payload TEXT)",
        &[],
    )
    .await
    .unwrap();
    let (tok_big, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let big_val = "Z".repeat(8192);
    for i in 1..=90i64 {
        sql.execute(
            &tc,
            opts(Some(tok_big.tx_id)),
            "INSERT INTO bulk_t VALUES (?, ?)",
            &[Datum::Int64(i), Datum::String(format!("{i:04}-{big_val}"))],
        )
        .await
        .unwrap();
    }
    let spill_path = {
        let arc = txn_mgr.get_tx(tc.tenant_id, tok_big.tx_id).await.unwrap();
        let tx = arc.lock().await;
        assert!(tx.write_buffer.is_spilled());
        tx.write_buffer.spill_file_path().unwrap().to_path_buf()
    };
    let idem_payload = bytes::Bytes::from_static(br#"{"committed":true,"rows":90}"#);
    let commit_lsn = txn_mgr
        .commit(
            tc.tenant_id,
            tok_big.tx_id,
            Durability::Sync,
            Some(("big-spill-idem".into(), idem_payload.clone())),
        )
        .await
        .unwrap();
    assert!(
        !spill_path.exists(),
        "spill file must be unlinked immediately on streaming commit"
    );
    assert!(
        storage.metrics_snapshot().l0_sst_count >= 2,
        "streaming commit > 700 KiB with 256 KiB chunk cap must produce >= 2 L0 SSTs"
    );
    assert_eq!(
        txn_mgr
            .lookup_idempotency(tc.tenant_id, "big-spill-idem")
            .await
            .unwrap(),
        Some(idem_payload.clone())
    );

    // Verify ReplicaStorage atomically observes the entire streamed commit via manifest pull
    let replica = ReplicaStorage::open(scfg.clone()).await.unwrap();
    assert!(replica.visible_lsn() >= commit_lsn);
    let rep_tenants = TenantRegistry::new(replica.clone());
    let rep_cat = CatalogManager::new(replica.clone());
    let rep_tm = TxnManager::new("p2-rep", TxnConfig::default(), replica.clone());
    let rep_sql = SqlEngine::new(replica, rep_tm, rep_cat, rep_tenants, 4096, 500);
    let rep_cnt = rep_sql
        .execute(&tc, opts(None), "SELECT COUNT(*) FROM bulk_t", &[])
        .await
        .unwrap();
    assert_eq!(rep_cnt.rows[0][0], Datum::Int64(90));

    // Verify cold Primary restart recovers all 90 rows + idempotency key with RPO=0
    storage.graceful_shutdown().await.unwrap();
    drop(sql);
    drop(txn_mgr);
    drop(storage);
    let rec = PrimaryStorage::open(scfg).await.unwrap();
    let rec_tenants = TenantRegistry::new(rec.clone());
    let rec_cat = CatalogManager::new(rec.clone());
    let rec_tm = TxnManager::new("p2-rec", TxnConfig::default(), rec.clone());
    let rec_sql = SqlEngine::new(rec, rec_tm.clone(), rec_cat, rec_tenants, 4096, 500);
    assert_eq!(
        rec_sql
            .execute(&tc, opts(None), "SELECT COUNT(*) FROM bulk_t", &[])
            .await
            .unwrap()
            .rows[0][0],
        Datum::Int64(90)
    );
    assert_eq!(
        rec_tm
            .lookup_idempotency(tc.tenant_id, "big-spill-idem")
            .await
            .unwrap(),
        Some(idem_payload)
    );
}
