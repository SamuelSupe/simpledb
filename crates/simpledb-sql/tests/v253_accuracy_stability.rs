use proptest::prelude::*;
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::codec;
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, Durability, IsolationLevel, TenantContext};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PrimaryStorage, StorageEngine};
use simpledb_txn::TxnManager;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

async fn open_sql_with_inline(
    dir: &std::path::Path,
    blob_inline: usize,
) -> (Arc<PrimaryStorage>, Arc<SqlEngine>, Arc<TenantRegistry>) {
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        blob_inline_threshold_bytes: blob_inline,
        ..Default::default()
    };
    let storage = PrimaryStorage::open(scfg.clone()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let sql = SqlEngine::new(
        storage.clone(),
        TxnManager::new("c1", TxnConfig::default(), storage.clone()),
        CatalogManager::new(storage.clone()),
        tenants.clone(),
        scfg.blob_inline_threshold_bytes,
        500,
    );
    (storage, sql, tenants)
}

async fn setup_sql() -> (tempfile::TempDir, Arc<PrimaryStorage>, Arc<SqlEngine>, TenantContext) {
    let tmp = tempfile::tempdir().unwrap();
    let (storage, sql, _) = open_sql_with_inline(tmp.path(), 128).await;
    (tmp, storage, sql, TenantContext::default_tenant())
}

async fn exec(sql: &SqlEngine, tenant: &TenantContext, q: &str) -> Vec<Vec<Datum>> {
    sql.execute(tenant, QueryRequestOpts::default(), q, &[])
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {q}\nerror: {e}"))
        .rows
}

fn sort_rows(rows: &mut [Vec<Datum>]) {
    rows.sort();
}

// ============================================================================
// BUG-1: Cross-type temporal <-> VARCHAR FK referential integrity (unindexed,
// indexed, PK, DATETIME(6), DATE, reverse direction, multi-level & self-ref)
// ============================================================================

#[tokio::test]
async fn fk_cross_type_temporal_varchar_enforces_restrict_cascade_set_null() {
    let (_tmp, _st, sql, tenant) = setup_sql().await;

    // 1a. Parent TIMESTAMP PK -> unindexed VARCHAR child (ON DELETE RESTRICT / CASCADE / SET NULL)
    exec(&sql, &tenant, "CREATE TABLE p_ts (t TIMESTAMP PRIMARY KEY, v INT)").await;
    exec(
        &sql,
        &tenant,
        "CREATE TABLE c_unidx_restrict (id INT PRIMARY KEY, t VARCHAR(40), FOREIGN KEY (t) REFERENCES p_ts(t) ON DELETE RESTRICT)",
    )
    .await;
    exec(&sql, &tenant, "INSERT INTO p_ts VALUES ('2026-01-01 00:00:00', 1), ('2026-01-02 00:00:00', 2)").await;
    exec(&sql, &tenant, "INSERT INTO c_unidx_restrict VALUES (1, '2026-01-01')").await;

    // Deleting referenced parent MUST fail with ForeignKeyReferenced even when child string differs in format!
    let err = sql
        .execute(&tenant, QueryRequestOpts::default(), "DELETE FROM p_ts WHERE v = 1", &[])
        .await
        .unwrap_err();
    assert!(
        matches!(err, DbError::ForeignKeyReferenced(_)),
        "unindexed VARCHAR child referencing TIMESTAMP parent must block DELETE: {err:?}"
    );

    // 1b. Parent TIMESTAMP PK -> INDEXED VARCHAR child & PK VARCHAR child (ON DELETE CASCADE & SET NULL)
    exec(&sql, &tenant, "DROP TABLE c_unidx_restrict").await;
    exec(
        &sql,
        &tenant,
        "CREATE TABLE c_idx_cascade (id INT PRIMARY KEY, t VARCHAR(40), INDEX idx_t (t), FOREIGN KEY (t) REFERENCES p_ts(t) ON DELETE CASCADE ON UPDATE CASCADE)",
    )
    .await;
    exec(
        &sql,
        &tenant,
        "CREATE TABLE c_pk_setnull (t VARCHAR(40), id INT, PRIMARY KEY (t, id), FOREIGN KEY (t) REFERENCES p_ts(t) ON DELETE RESTRICT)",
    )
    .await;
    exec(&sql, &tenant, "INSERT INTO c_idx_cascade VALUES (10, '2026-01-01'), (11, '2026-01-01T00:00:00Z'), (12, '2026-01-02')").await;
    exec(&sql, &tenant, "INSERT INTO c_pk_setnull VALUES ('2026-01-02 00:00:00', 1)").await;

    // PK VARCHAR child must block deleting v=2!
    let err = sql
        .execute(&tenant, QueryRequestOpts::default(), "DELETE FROM p_ts WHERE v = 2", &[])
        .await
        .unwrap_err();
    assert!(
        matches!(err, DbError::ForeignKeyReferenced(_)),
        "PK VARCHAR child referencing TIMESTAMP parent must block DELETE: {err:?}"
    );

    // Deleting v=1 must cascade-delete BOTH differently-formatted indexed VARCHAR child rows!
    exec(&sql, &tenant, "DELETE FROM p_ts WHERE v = 1").await;
    let rem = exec(&sql, &tenant, "SELECT id FROM c_idx_cascade ORDER BY id").await;
    assert_eq!(rem, vec![vec![Datum::Int64(12)]]);

    // 1c. Parent DATETIME(6) PK -> VARCHAR child (ON DELETE CASCADE + ON UPDATE CASCADE)
    exec(&sql, &tenant, "CREATE TABLE p_dt6 (t DATETIME(6) PRIMARY KEY)").await;
    exec(
        &sql,
        &tenant,
        "CREATE TABLE c_dt6 (id INT PRIMARY KEY, t VARCHAR(40), FOREIGN KEY (t) REFERENCES p_dt6(t) ON DELETE CASCADE ON UPDATE CASCADE)",
    )
    .await;
    exec(&sql, &tenant, "INSERT INTO p_dt6 VALUES ('2026-03-04 00:00:00.000000'), ('2026-03-05 00:00:00.000000')").await;
    exec(&sql, &tenant, "INSERT INTO c_dt6 VALUES (1, '2026-03-04'), (2, '2026-03-05')").await;
    exec(&sql, &tenant, "UPDATE p_dt6 SET t = '2026-03-06 00:00:00.000000' WHERE t = '2026-03-04 00:00:00.000000'").await;
    let updated = exec(&sql, &tenant, "SELECT id, t FROM c_dt6 ORDER BY id").await;
    assert_eq!(updated.len(), 2);
    assert!(updated[0][1].as_str().unwrap().starts_with("2026-03-06"));
    exec(&sql, &tenant, "DELETE FROM p_dt6 WHERE t = '2026-03-05 00:00:00.000000'").await;
    let after_del = exec(&sql, &tenant, "SELECT id FROM c_dt6 ORDER BY id").await;
    assert_eq!(after_del, vec![vec![Datum::Int64(1)]]);

    // 1d. Parent DATE PK <-> VARCHAR child with midnight timestamp string + reverse VARCHAR PK <-> DATE child
    exec(&sql, &tenant, "CREATE TABLE p_date (d DATE PRIMARY KEY)").await;
    exec(
        &sql,
        &tenant,
        "CREATE TABLE c_date_str (id INT PRIMARY KEY, d VARCHAR(40), FOREIGN KEY (d) REFERENCES p_date(d) ON DELETE SET NULL)",
    )
    .await;
    exec(&sql, &tenant, "INSERT INTO p_date VALUES ('2026-05-01')").await;
    exec(&sql, &tenant, "INSERT INTO c_date_str VALUES (1, '2026-05-01 00:00:00')").await;
    // Non-midnight string must NOT match parent DATE!
    let err = sql
        .execute(
            &tenant,
            QueryRequestOpts::default(),
            "INSERT INTO c_date_str VALUES (2, '2026-05-01 12:00:00')",
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DbError::ForeignKeyViolation(_)), "expected FK violation: {err:?}");
    exec(&sql, &tenant, "DELETE FROM p_date WHERE d = '2026-05-01'").await;
    assert_eq!(
        exec(&sql, &tenant, "SELECT id, d FROM c_date_str").await,
        vec![vec![Datum::Int64(1), Datum::Null]]
    );

    // Reverse direction: VARCHAR PK parent with '2026-06-01 00:00:00' <-> DATE child
    exec(&sql, &tenant, "CREATE TABLE p_str (s VARCHAR(40) PRIMARY KEY)").await;
    exec(&sql, &tenant, "INSERT INTO p_str VALUES ('2026-06-01 00:00:00')").await;
    exec(
        &sql,
        &tenant,
        "CREATE TABLE c_date (id INT PRIMARY KEY, d DATE, FOREIGN KEY (d) REFERENCES p_str(s) ON DELETE RESTRICT)",
    )
    .await;
    exec(&sql, &tenant, "INSERT INTO c_date VALUES (1, '2026-06-01')").await;
    let err = sql
        .execute(&tenant, QueryRequestOpts::default(), "DELETE FROM p_str WHERE s = '2026-06-01 00:00:00'", &[])
        .await
        .unwrap_err();
    assert!(
        matches!(err, DbError::ForeignKeyReferenced(_)),
        "DATE child referencing VARCHAR parent must block DELETE: {err:?}"
    );
    // Validate ALTER TABLE ADD FOREIGN KEY on existing rows in reverse direction
    exec(&sql, &tenant, "CREATE TABLE c_date_alter (id INT PRIMARY KEY, d DATE)").await;
    exec(&sql, &tenant, "INSERT INTO c_date_alter VALUES (1, '2026-06-01')").await;
    exec(
        &sql,
        &tenant,
        "ALTER TABLE c_date_alter ADD CONSTRAINT fk_da FOREIGN KEY (d) REFERENCES p_str(s) ON DELETE CASCADE",
    )
    .await;

    // 1e. Multi-level cascade + self-referencing hierarchy + RESTRICT interaction
    exec(
        &sql,
        &tenant,
        "CREATE TABLE tree (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES tree(id) ON DELETE CASCADE)",
    )
    .await;
    exec(
        &sql,
        &tenant,
        "CREATE TABLE leaf (id INT PRIMARY KEY, tid INT, FOREIGN KEY (tid) REFERENCES tree(id) ON DELETE RESTRICT)",
    )
    .await;
    exec(&sql, &tenant, "INSERT INTO tree VALUES (1, NULL), (2, 1), (3, 2), (4, 1)").await;
    exec(&sql, &tenant, "INSERT INTO leaf VALUES (100, 3)").await;
    // Deleting root 1 cascades to 2 -> 3, which is blocked by leaf(100 -> 3) RESTRICT!
    let err = sql
        .execute(&tenant, QueryRequestOpts::default(), "DELETE FROM tree WHERE id = 1", &[])
        .await
        .unwrap_err();
    assert!(matches!(err, DbError::ForeignKeyReferenced(_)));
    // Tree must remain completely intact (atomic rollback of cascade)!
    assert_eq!(
        exec(&sql, &tenant, "SELECT COUNT(*) FROM tree").await,
        vec![vec![Datum::Int64(4)]]
    );
    exec(&sql, &tenant, "DELETE FROM leaf WHERE id = 100").await;
    exec(&sql, &tenant, "DELETE FROM tree WHERE id = 1").await;
    assert_eq!(
        exec(&sql, &tenant, "SELECT COUNT(*) FROM tree").await,
        vec![vec![Datum::Int64(0)]]
    );
}

// ============================================================================
// BUG-2: Planner cross-type temporal index pushdown differential oracle + proptest
// ============================================================================

#[tokio::test]
async fn planner_temporal_varchar_index_pushdown_matches_unindexed_oracle() {
    let (_tmp, _st, sql, tenant) = setup_sql().await;

    exec(&sql, &tenant, "CREATE TABLE t_str_idx (s VARCHAR(40) PRIMARY KEY, id INT)").await;
    exec(&sql, &tenant, "CREATE TABLE t_str_raw (s VARCHAR(40), id INT)").await;
    let str_rows = "VALUES ('2026-01-01', 1), ('2026-01-01 00:00:00', 2), ('2026-01-01T00:00:00Z', 3), (' 2026-01-01 ', 4), ('2026-01-02', 5), ('other', 6)";
    exec(&sql, &tenant, &format!("INSERT INTO t_str_idx {str_rows}")).await;
    exec(&sql, &tenant, &format!("INSERT INTO t_str_raw {str_rows}")).await;

    let str_preds = [
        "s = DATE '2026-01-01'",
        "s = TIMESTAMP '2026-01-01 00:00:00'",
        "s IN ('other', DATE '2026-01-01')",
        "s IN ('other', TIMESTAMP '2026-01-01 00:00:00')",
        "s = DATE '2026-01-01' OR s = 'other'",
    ];
    for pred in str_preds {
        let mut got = exec(&sql, &tenant, &format!("SELECT s, id FROM t_str_idx WHERE {pred}")).await;
        let mut exp = exec(&sql, &tenant, &format!("SELECT s, id FROM t_str_raw WHERE {pred}")).await;
        sort_rows(&mut got);
        sort_rows(&mut exp);
        assert_eq!(got, exp, "VARCHAR PK mismatch for WHERE {pred}");
        assert!(got.len() >= 4, "expected >=4 matching rows for {pred}, got {got:?}");
    }

    // Composite PK (s VARCHAR, id INT) with tuple IN & DNF OR
    exec(&sql, &tenant, "CREATE TABLE t_comp_idx (s VARCHAR(40), id INT, PRIMARY KEY (s, id))").await;
    exec(&sql, &tenant, "CREATE TABLE t_comp_raw (s VARCHAR(40), id INT)").await;
    exec(&sql, &tenant, &format!("INSERT INTO t_comp_idx {str_rows}")).await;
    exec(&sql, &tenant, &format!("INSERT INTO t_comp_raw {str_rows}")).await;

    let comp_preds = [
        "(s, id) IN ((DATE '2026-01-01', 2), ('other', 6))",
        "(s, id) IN ((TIMESTAMP '2026-01-01 00:00:00', 1), (DATE '2026-01-01', 3))",
        "(s = DATE '2026-01-01' AND id = 2) OR (s = 'other' AND id = 6)",
    ];
    for pred in comp_preds {
        let mut got = exec(&sql, &tenant, &format!("SELECT s, id FROM t_comp_idx WHERE {pred}")).await;
        let mut exp = exec(&sql, &tenant, &format!("SELECT s, id FROM t_comp_raw WHERE {pred}")).await;
        sort_rows(&mut got);
        sort_rows(&mut exp);
        assert_eq!(got, exp, "composite VARCHAR PK mismatch for WHERE {pred}");
    }

    // DATE PK & composite (DATE, INT) PK with midnight timestamp strings (including >32 entries for CompiledTupleInSet)
    exec(&sql, &tenant, "CREATE TABLE t_date_idx (d DATE, id INT, PRIMARY KEY (d, id))").await;
    exec(&sql, &tenant, "CREATE TABLE t_date_raw (d DATE, id INT)").await;
    let date_rows = "VALUES ('2026-01-01', 1), ('2026-01-02', 2), ('2026-01-03', 3), ('2026-01-04', 4)";
    exec(&sql, &tenant, &format!("INSERT INTO t_date_idx {date_rows}")).await;
    exec(&sql, &tenant, &format!("INSERT INTO t_date_raw {date_rows}")).await;

    let mut big_list = vec!["('2026-01-02 00:00:00', 2)".to_string(), "('2026-01-03 12:00:00', 3)".to_string()];
    for i in 10..46 {
        big_list.push(format!("('2026-02-01', {i})"));
    }
    let big_in = format!("(d, id) IN ({})", big_list.join(", "));
    let date_preds = [
        "d = '2026-01-02 00:00:00'".to_string(),
        "d IN ('2026-01-01', '2026-01-02 00:00:00', '2026-01-03 12:00:00')".to_string(),
        "(d, id) IN (('2026-01-01', 1), ('2026-01-02 00:00:00', 2), ('2026-01-03 12:00:00', 3))".to_string(),
        big_in,
    ];
    for pred in &date_preds {
        let mut got = exec(&sql, &tenant, &format!("SELECT d, id FROM t_date_idx WHERE {pred}")).await;
        let mut exp = exec(&sql, &tenant, &format!("SELECT d, id FROM t_date_raw WHERE {pred}")).await;
        sort_rows(&mut got);
        sort_rows(&mut exp);
        assert_eq!(got, exp, "DATE PK mismatch for WHERE {pred}");
    }
}

// ============================================================================
// BUG-3: utf8mb4_general_ci & gbk_chinese_ci GROUP BY / JOIN AGG equivalence
// ============================================================================

#[tokio::test]
async fn general_ci_and_gbk_group_by_join_agg_match_exact_collation() {
    let (_tmp, _st, sql, tenant) = setup_sql().await;

    // utf8mb4_general_ci: 'cafe', 'CAFE', 'café', 'café   ' all compare EQUAL!
    exec(
        &sql,
        &tenant,
        "CREATE TABLE dim_g (id INT PRIMARY KEY, k VARCHAR(32) COLLATE utf8mb4_general_ci)",
    )
    .await;
    exec(
        &sql,
        &tenant,
        "CREATE TABLE fact_g (id INT PRIMARY KEY, did INT, v BIGINT, grp VARCHAR(32) COLLATE utf8mb4_general_ci)",
    )
    .await;
    exec(&sql, &tenant, "INSERT INTO dim_g VALUES (1, 'cafe'), (2, 'CAFE'), (3, 'café'), (4, 'tea')").await;
    exec(
        &sql,
        &tenant,
        "INSERT INTO fact_g VALUES (1, 1, 10, 'cafe'), (2, 2, 20, 'café'), (3, 3, 30, 'CAFE  '), (4, 4, 5, 'tea')",
    )
    .await;

    let grp_rows = exec(
        &sql,
        &tenant,
        "SELECT grp, SUM(v), COUNT(*) FROM fact_g GROUP BY grp ORDER BY SUM(v)",
    )
    .await;
    assert_eq!(grp_rows.len(), 2, "cafe/CAFE/café must merge into 1 group: {grp_rows:?}");
    assert_eq!(grp_rows[0][1], Datum::Int64(5));
    assert_eq!(grp_rows[1][1], Datum::Int64(60));
    assert_eq!(grp_rows[1][2], Datum::Int64(3));

    let join_rows = exec(
        &sql,
        &tenant,
        "SELECT d.k, SUM(f.v), COUNT(*) FROM fact_g f JOIN dim_g d ON f.did = d.id GROUP BY d.k ORDER BY SUM(f.v)",
    )
    .await;
    assert_eq!(join_rows.len(), 2, "join agg must merge cafe/CAFE/café: {join_rows:?}");
    assert_eq!(join_rows[0][1], Datum::Int64(5));
    assert_eq!(join_rows[1][1], Datum::Int64(60));

    // gbk_chinese_ci: 'a?', 'A?', 'a€' all map to b"A?"
    exec(
        &sql,
        &tenant,
        "CREATE TABLE fact_gbk (id INT PRIMARY KEY, grp VARCHAR(32) COLLATE gbk_chinese_ci, v BIGINT)",
    )
    .await;
    exec(
        &sql,
        &tenant,
        "INSERT INTO fact_gbk VALUES (1, 'a?', 10), (2, 'A?', 20), (3, 'a€', 30), (4, 'b', 5)",
    )
    .await;
    let gbk_rows = exec(
        &sql,
        &tenant,
        "SELECT grp, SUM(v), COUNT(*) FROM fact_gbk GROUP BY grp ORDER BY SUM(v)",
    )
    .await;
    assert_eq!(gbk_rows.len(), 2, "a?/A?/a€ must merge under gbk_chinese_ci: {gbk_rows:?}");
    assert_eq!(gbk_rows[1][1], Datum::Int64(60));
}

// ============================================================================
// BUG-4: Standalone FastWrite tx_receipt_id, storage quota delta, batch insert
// write-buffer + final-row quota, and fast-write bypass invariants
// ============================================================================

#[tokio::test]
async fn standalone_fast_write_receipt_quota_and_invariants() {
    let (_tmp, storage, sql, mut tenant) = setup_sql().await;

    exec(&sql, &tenant, "CREATE TABLE fw (id BIGINT PRIMARY KEY, s VARCHAR(256), n BIGINT)").await;
    exec(&sql, &tenant, "INSERT INTO fw VALUES (1, 'a', 10), (2, 'b', 20)").await;

    // Warm the standalone fast-write template cache (2 executions)
    exec(&sql, &tenant, "UPDATE fw SET n = 11 WHERE id = 1").await;
    exec(&sql, &tenant, "UPDATE fw SET n = 12 WHERE id = 1").await;

    // 4a. Execute warmed UPDATE with tx_receipt_id -> MUST record durable commit receipt!
    let rcpt = "rcpt-standalone-fw-001";
    let opts = QueryRequestOpts {
        tx_receipt_id: Some(rcpt.into()),
        ..Default::default()
    };
    let out = sql
        .execute(&tenant, opts, "UPDATE fw SET n = 13 WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(out.rows_affected, 1);
    let rkey = codec::encode_idem_key(tenant.tenant_id, &codec::tx_receipt_idem_key(rcpt));
    let stored = storage.get_raw(&rkey, storage.visible_lsn()).await.unwrap();
    assert!(
        stored.is_some(),
        "standalone fast-write MUST bypass and persist tx_receipt_id"
    );

    // 4b. Storage quota delta check on standalone fast-write UPDATE
    let used = storage.tenant_storage_bytes(tenant.tenant_id);
    tenant.quota.max_storage_bytes = used + 32; // room for current bytes, NOT +200 byte VARCHAR growth!
    let big = "x".repeat(200);
    let err = sql
        .execute(
            &tenant,
            QueryRequestOpts::default(),
            &format!("UPDATE fw SET s = '{big}' WHERE id = 1"),
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, DbError::StorageQuotaExceeded(_)),
        "standalone fast-write growing row past max_storage_bytes must fail with StorageQuotaExceeded: {err:?}"
    );
    // And max_storage_bytes = 0 must also fail
    tenant.quota.max_storage_bytes = 0;
    let err0 = sql
        .execute(&tenant, QueryRequestOpts::default(), "UPDATE fw SET n = 14 WHERE id = 1", &[])
        .await
        .unwrap_err();
    assert!(matches!(err0, DbError::StorageQuotaExceeded(_)));
    tenant.quota.max_storage_bytes = 100 << 30;

    // 4c. execute_fast_batch_insert write-buffer visibility inside multi-statement tx
    let (tok, _) = sql
        .txn_manager()
        .begin(&tenant, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let tx_id = tok.tx_id;
    let tx_opts = QueryRequestOpts {
        tx_id: Some(tx_id),
        ..Default::default()
    };
    sql.execute(&tenant, tx_opts.clone(), "DELETE FROM fw WHERE id = 2", &[])
        .await
        .unwrap();
    // Multi-row literal INSERT reinserting id=2 (deleted in write_buffer) + id=3 MUST succeed!
    sql.execute(
        &tenant,
        tx_opts.clone(),
        "INSERT INTO fw VALUES (2, 'reborn', 22), (3, 'new', 33)",
        &[],
    )
    .await
    .unwrap();
    // Re-inserting id=3 (present only in write_buffer!) in same tx MUST fail DuplicateKey!
    let dup = sql
        .execute(
            &tenant,
            tx_opts.clone(),
            "INSERT INTO fw VALUES (3, 'dup', 34), (4, 'ok', 44)",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(dup, DbError::DuplicateKey(_)),
        "batch insert must detect duplicate in tx.write_buffer: {dup:?}"
    );
    sql.txn_manager()
        .commit(tenant.tenant_id, tx_id, Durability::Sync, None)
        .await
        .unwrap();
    assert_eq!(
        exec(&sql, &tenant, "SELECT id, s, n FROM fw ORDER BY id").await,
        vec![
            vec![Datum::Int64(1), Datum::String("a".into()), Datum::Int64(13)],
            vec![Datum::Int64(2), Datum::String("reborn".into()), Datum::Int64(22)],
            vec![Datum::Int64(3), Datum::String("new".into()), Datum::Int64(33)],
        ]
    );

    // 4c (quota on final row of multi-row batch insert)
    let used_now = storage.tenant_storage_bytes(tenant.tenant_id);
    tenant.quota.max_storage_bytes = used_now + 120;
    let p100 = "z".repeat(100);
    let q_err = sql
        .execute(
            &tenant,
            QueryRequestOpts::default(),
            &format!("INSERT INTO fw VALUES (10, '{p100}', 1), (11, '{p100}', 2)"),
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(q_err, DbError::StorageQuotaExceeded(_)),
        "batch insert must enforce storage quota on final row: {q_err:?}"
    );
    tenant.quota.max_storage_bytes = 100 << 30;

    // 4d. Standalone fast-write safety against triggers, generated columns, CHECK, secondary indexes, ON UPDATE, overflow
    exec(
        &sql,
        &tenant,
        "CREATE TABLE fw_guard (
            id BIGINT PRIMARY KEY,
            a INT CHECK (a >= 0),
            b INT GENERATED ALWAYS AS (a * 2) STORED,
            s VARCHAR(4),
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
            INDEX idx_a (a)
        )",
    )
    .await;
    exec(&sql, &tenant, "INSERT INTO fw_guard (id, a, s) VALUES (1, 5, 'ok')").await;
    // CHECK violation
    assert!(matches!(
        sql.execute(&tenant, QueryRequestOpts::default(), "UPDATE fw_guard SET a = -1 WHERE id = 1", &[]).await,
        Err(DbError::CheckConstraintViolation(_))
    ));
    // VARCHAR(4) overflow in strict mode
    assert!(matches!(
        sql.execute(&tenant, QueryRequestOpts::default(), "UPDATE fw_guard SET s = 'toolong' WHERE id = 1", &[]).await,
        Err(DbError::DataOutOfRange(_))
    ));
    // Valid update must update generated column + secondary index
    exec(&sql, &tenant, "UPDATE fw_guard SET a = 7 WHERE id = 1").await;
    assert_eq!(
        exec(&sql, &tenant, "SELECT id, a, b FROM fw_guard WHERE a = 7").await,
        vec![vec![Datum::Int64(1), Datum::Int64(7), Datum::Int64(14)]]
    );
    assert!(exec(&sql, &tenant, "SELECT id FROM fw_guard WHERE a = 5").await.is_empty());

    // Trigger bypass check
    exec(&sql, &tenant, "CREATE TABLE fw_trig (id BIGINT PRIMARY KEY, v INT)").await;
    exec(&sql, &tenant, "CREATE TABLE fw_log (v INT)").await;
    exec(&sql, &tenant, "INSERT INTO fw_trig VALUES (1, 10)").await;
    // Warm fast write BEFORE adding trigger
    exec(&sql, &tenant, "UPDATE fw_trig SET v = 11 WHERE id = 1").await;
    exec(&sql, &tenant, "UPDATE fw_trig SET v = 12 WHERE id = 1").await;
    exec(
        &sql,
        &tenant,
        "CREATE TRIGGER tr_fw AFTER UPDATE ON fw_trig FOR EACH ROW INSERT INTO fw_log VALUES (NEW.v)",
    )
    .await;
    exec(&sql, &tenant, "UPDATE fw_trig SET v = 13 WHERE id = 1").await;
    assert_eq!(
        exec(&sql, &tenant, "SELECT v FROM fw_log").await,
        vec![vec![Datum::Int64(13)]]
    );
}

// ============================================================================
// BUG-5: OLTP literal normalizer preserves WINDOW / OVER / FETCH SQL
// ============================================================================

#[tokio::test]
async fn oltp_literal_normalizer_executes_window_over_and_fetch_cleanly() {
    let (_tmp, _st, sql, tenant) = setup_sql().await;
    exec(&sql, &tenant, "CREATE TABLE win_t (id INT PRIMARY KEY, k INT, g INT, v INT)").await;
    exec(&sql, &tenant, "INSERT INTO win_t VALUES (1, 1, 10, 5), (2, 1, 10, 7), (3, 1, 10, 9), (4, 2, 10, 100)").await;

    let rows = exec(
        &sql,
        &tenant,
        "SELECT id, SUM(v) OVER w FROM win_t WHERE k = 1 WINDOW w AS (PARTITION BY g ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
    )
    .await;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][1], Datum::Int64(12));
    assert_eq!(rows[1][1], Datum::Int64(21));
    assert_eq!(rows[2][1], Datum::Int64(16));

    let fetch_rows = exec(
        &sql,
        &tenant,
        "SELECT id FROM win_t WHERE k = 1 FETCH FIRST 1 ROWS ONLY",
    )
    .await;
    assert_eq!(fetch_rows.len(), 1);
}

// ============================================================================
// BUG-6 & BUG-7: fast_vec_group_agg out-of-line JSONB fallback + zero mem leak
// ============================================================================

#[tokio::test]
async fn fast_vec_group_agg_handles_out_of_line_jsonb_fallback_with_zero_mem_leak() {
    let tmp = tempfile::tempdir().unwrap();
    // Use small inline threshold (128 bytes) so JSONB > 128 bytes is stored out-of-line as BlobRef!
    let (_st, sql, _tenants) = open_sql_with_inline(tmp.path(), 128).await;
    let tenant = TenantContext::default_tenant();

    exec(
        &sql,
        &tenant,
        "CREATE TABLE j_agg (id INT PRIMARY KEY, name VARCHAR(32) COLLATE utf8mb4_general_ci, doc JSON)",
    )
    .await;
    let big_payload = format!(r#"{{"blob":"{}"}}"#, "a".repeat(600));
    exec(
        &sql,
        &tenant,
        &format!(
            "INSERT INTO j_agg VALUES (1, 'cafe', '{big_payload}'), (2, 'café', '{big_payload}'), (3, 'tea', NULL)"
        ),
    )
    .await;

    // Non-ASCII 'café' triggers FallbackAggExec inside fast_vec_group_agg while `doc IS NOT NULL`
    // is a raw_pred referencing an out-of-line JSONB blob! Must fall back cleanly (no Unsupported error).
    let rows = exec(
        &sql,
        &tenant,
        "SELECT name, COUNT(*) FROM j_agg WHERE doc IS NOT NULL GROUP BY name",
    )
    .await;
    assert_eq!(rows.len(), 1, "cafe and café must collapse under utf8mb4_general_ci: {rows:?}");
    assert_eq!(rows[0][1], Datum::Int64(2));

    // Also run normal fast_vec_group_agg (without fallback) and assert zero tenant memory leak!
    let rows2 = exec(
        &sql,
        &tenant,
        "SELECT id, COUNT(*) FROM j_agg GROUP BY id ORDER BY id",
    )
    .await;
    assert_eq!(rows2.len(), 3);
    assert_eq!(
        sql.tenant_memory_in_use(tenant.tenant_id),
        0,
        "tenant memory accounting must return to 0 after fast_vec_group_agg"
    );
}

// ============================================================================
// Stability: panic-freedom on malformed SQL, deep nesting, JSON, CTEs, overflow
// ============================================================================

#[tokio::test]
async fn stability_panic_freedom_on_malformed_deep_and_overflow_inputs() {
    let (_tmp, _st, sql, tenant) = setup_sql().await;
    exec(&sql, &tenant, "CREATE TABLE ov (id INT PRIMARY KEY, u BIGINT UNSIGNED, s BIGINT, d DECIMAL(38, 10), f DOUBLE)").await;

    let deep_parens = format!("SELECT {}1{}", "(".repeat(220), ")".repeat(220));
    let deep_adds = format!("SELECT 1{}", " + 1".repeat(220));
    let deep_json_arr = format!("SELECT CAST('{}1{}' AS JSON)", "[".repeat(160), "]".repeat(160));
    let deep_json_obj = format!(
        "SELECT JSON_VALID('{}1{}')",
        "{\"a\":".repeat(160),
        "}".repeat(160)
    );
    let deep_cte = {
        let mut s = String::from("WITH c0 AS (SELECT 1 AS x)");
        for i in 1..40 {
            s.push_str(&format!(", c{i} AS (SELECT x + 1 AS x FROM c{})", i - 1));
        }
        s.push_str(" SELECT x FROM c39");
        s
    };

    let adversarial_queries = vec![
        "".to_string(),
        ";;;".to_string(),
        "SELECT FROM WHERE".to_string(),
        "SELECT 1 +".to_string(),
        "INSERT INTO".to_string(),
        "SELECT (1, 2) IN ((1))".to_string(),
        "SELECT 18446744073709551615 + 1".to_string(),
        "SELECT CAST(0 AS UNSIGNED) - 1".to_string(),
        "SELECT -(-9223372036854775808)".to_string(),
        "SELECT -9223372036854775808 / -1".to_string(),
        "SELECT 1 / 0".to_string(),
        "SELECT CAST('9999999999999999999999999999999999999999' AS DECIMAL(10, 2))".to_string(),
        "SELECT CAST('1e400' AS DOUBLE)".to_string(),
        "SELECT POWER(10, 400)".to_string(),
        "INSERT INTO ov (id, u) VALUES (1, -1)".to_string(),
        "INSERT INTO ov (id, u) VALUES (2, 18446744073709551616)".to_string(),
        "INSERT INTO ov (id, s) VALUES (3, 9223372036854775808)".to_string(),
        "INSERT INTO ov (id, d) VALUES (4, '99999999999999999999999999999.9999999999')".to_string(),
        "CREATE TABLE ov_bad (d DECIMAL(65, 30))".to_string(),
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 200000) SELECT COUNT(*) FROM r".to_string(),
        deep_parens,
        deep_adds,
        deep_json_arr,
        deep_json_obj,
        deep_cte,
    ];

    for q in &adversarial_queries {
        // Must NEVER panic or stack-overflow; either Ok or clean DbError is acceptable.
        let _ = sql.execute(&tenant, QueryRequestOpts::default(), q, &[]).await;
    }
    // BUG-8 regression: flat operator chains and 200-predicate OR chains evaluate accurately
    // in O(1) stack depth without overflowing 2 MiB stacks, while over-deep chains (flat or
    // cumulative across parens > MAX_SQL_EXPR_OP_CHAIN = 224) are cleanly rejected at parse time!
    let adds_200 = format!("SELECT 1{}", " + 1".repeat(200));
    assert_eq!(exec(&sql, &tenant, &adds_200).await, vec![vec![Datum::Int64(201)]]);
    let adds_300 = format!("SELECT 1{}", " + 1".repeat(300));
    assert!(matches!(
        sql.execute(&tenant, QueryRequestOpts::default(), &adds_300, &[]).await,
        Err(DbError::SyntaxError(_))
    ));
    // Wide 200-clause `OR` predicate (401 total tokens, true AST depth 201 <= 224) must succeed!
    let ors_200 = (0..200)
        .map(|i| format!("1 = {i}"))
        .collect::<Vec<_>>()
        .join(" OR ");
    assert_eq!(
        exec(&sql, &tenant, &format!("SELECT ({ors_200})")).await,
        vec![vec![Datum::Bool(true)]]
    );
    // Cumulative depth across nested parens (20 levels x 14 adds = 300 > 224) must be rejected!
    let mut nested_adds = String::from("SELECT ");
    for _ in 0..20 {
        nested_adds.push_str(&format!("(1{} + ", " + 1".repeat(13)));
    }
    nested_adds.push('1');
    for _ in 0..20 {
        nested_adds.push(')');
    }
    assert!(matches!(
        sql.execute(&tenant, QueryRequestOpts::default(), &nested_adds, &[]).await,
        Err(DbError::SyntaxError(_))
    ));
    let nots_50 = format!("SELECT {}TRUE", "NOT ".repeat(50));
    assert_eq!(exec(&sql, &tenant, &nots_50).await, vec![vec![Datum::Bool(true)]]);
    let negs_50 = format!("SELECT {}7", "- ".repeat(50));
    assert_eq!(exec(&sql, &tenant, &negs_50).await, vec![vec![Datum::Int64(7)]]);
    let nots_220 = format!("SELECT {}TRUE", "NOT ".repeat(220));
    assert!(sql.execute(&tenant, QueryRequestOpts::default(), &nots_220, &[]).await.is_err());
    let negs_220 = format!("SELECT {}7", "- ".repeat(220));
    assert!(sql.execute(&tenant, QueryRequestOpts::default(), &negs_220, &[]).await.is_err());
    let short_ands = format!("SELECT FALSE{}", " AND (1 / 0 = 1)".repeat(100));
    assert_eq!(exec(&sql, &tenant, &short_ands).await, vec![vec![Datum::Bool(false)]]);

    // Engine remains healthy after all adversarial inputs
    assert_eq!(exec(&sql, &tenant, "SELECT 42").await, vec![vec![Datum::Int64(42)]]);
}

// ============================================================================
// Concurrent MVCC / ACID / Deadlock / Savepoint / Abort stress test
// ============================================================================

#[tokio::test]
async fn concurrent_mvcc_acid_deadlock_savepoint_and_abort_preserves_conservation() {
    let (_tmp, _st, sql, tenant) = setup_sql().await;
    exec(&sql, &tenant, "CREATE TABLE accts (id INT PRIMARY KEY, bal BIGINT NOT NULL)").await;
    for i in 1..=6 {
        exec(&sql, &tenant, &format!("INSERT INTO accts VALUES ({i}, 1000)")).await;
    }
    let share_ok = sql
        .execute(&tenant, QueryRequestOpts::default(), "SELECT bal FROM accts WHERE id = 1 LOCK IN SHARE MODE", &[])
        .await;
    assert!(share_ok.is_ok(), "LOCK IN SHARE MODE must return Ok: {share_ok:?}");
    assert_eq!(share_ok.unwrap().rows, vec![vec![Datum::Int64(1000)]]);

    let mut handles = Vec::new();
    for worker in 0..8usize {
        let sql = sql.clone();
        let tenant = tenant.clone();
        handles.push(tokio::spawn(async move {
            let iso = match worker % 3 {
                0 => IsolationLevel::ReadCommitted,
                1 => IsolationLevel::RepeatableRead,
                _ => IsolationLevel::StrictSnapshot,
            };
            for step in 0..20usize {
                // Intentionally acquire locks in opposing orders across workers to exercise deadlock detection!
                let a = ((worker + step) % 6) + 1;
                let b = ((worker * 2 + step + 1) % 6) + 1;
                if a == b {
                    continue;
                }
                let Ok((tok, _)) = sql.txn_manager().begin(&tenant, iso, false) else {
                    continue;
                };
                let tx_id = tok.tx_id;
                let opts = QueryRequestOpts {
                    tx_id: Some(tx_id),
                    timeout_ms: Some(3_000),
                    ..Default::default()
                };
                let r1 = sql
                    .execute(&tenant, opts.clone(), &format!("SELECT bal FROM accts WHERE id = {a} FOR UPDATE"), &[])
                    .await;
                if r1.is_err() {
                    let _ = sql.txn_manager().rollback(tenant.tenant_id, tx_id).await;
                    continue;
                }
                let _ = sql.execute(&tenant, opts.clone(), "SAVEPOINT sp1", &[]).await;
                let r2 = sql
                    .execute(&tenant, opts.clone(), &format!("UPDATE accts SET bal = bal - 10 WHERE id = {a}"), &[])
                    .await;
                if r2.is_err() {
                    let _ = sql.txn_manager().rollback(tenant.tenant_id, tx_id).await;
                    continue;
                }
                // Exercise SAVEPOINT partial rollback every 4th iteration
                if step % 4 == 0 {
                    let _ = sql.execute(&tenant, opts.clone(), "ROLLBACK TO SAVEPOINT sp1", &[]).await;
                    let _ = sql.txn_manager().commit(tenant.tenant_id, tx_id, Durability::Async, None).await;
                    continue;
                }
                let r3 = sql
                    .execute(&tenant, opts.clone(), &format!("SELECT bal FROM accts WHERE id = {b} LOCK IN SHARE MODE"), &[])
                    .await;
                assert!(
                    !matches!(r3, Err(DbError::SyntaxError(_))),
                    "LOCK IN SHARE MODE must parse without SyntaxError: {r3:?}"
                );
                let r4 = if r3.is_ok() {
                    sql.execute(&tenant, opts.clone(), &format!("UPDATE accts SET bal = bal + 10 WHERE id = {b}"), &[])
                        .await
                } else {
                    r3
                };
                if r4.is_err() || step % 5 == 0 {
                    let _ = sql.txn_manager().rollback(tenant.tenant_id, tx_id).await;
                } else {
                    let _ = sql.txn_manager().commit(tenant.tenant_id, tx_id, Durability::Async, None).await;
                }
            }
        }));
    }

    tokio::time::timeout(Duration::from_secs(30), async {
        for h in handles {
            h.await.unwrap();
        }
    })
    .await
    .expect("concurrent ACID stress test must not hang or deadlock");

    // Conservation invariant: total sum across all 6 accounts MUST remain exactly 6000!
    let sum = exec(&sql, &tenant, "SELECT SUM(bal) FROM accts").await;
    assert_eq!(
        sum,
        vec![vec![Datum::Int64(6000)]],
        "concurrent ACID/deadlock/savepoint/abort violated conservation"
    );
}

// ============================================================================
// Proptest Differential Oracles:
// 1. LEFT JOIN smaller-left hash build vs pure-Rust nested-loop oracle
// 2. Composite tuple IN index pushdown vs unindexed table scan oracle
// ============================================================================

fn opt_i64_sql(v: Option<i64>) -> String {
    match v {
        Some(n) => n.to_string(),
        None => "NULL".into(),
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, failure_persistence: None, ..ProptestConfig::default() })]

    #[test]
    fn prop_left_join_smaller_left_matches_nested_loop_oracle(
        left_rows in prop::collection::vec((prop::option::of(-4i64..=4), -5i64..=5), 0..=8),
        right_rows in prop::collection::vec((prop::option::of(-4i64..=4), -5i64..=5), 0..=28),
        use_residual in any::<bool>(),
        outer_filter_null in any::<bool>(),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let (_tmp, _st, sql, tenant) = setup_sql().await;
            exec(&sql, &tenant, "CREATE TABLE jl (id INT PRIMARY KEY, k INT, v INT)").await;
            exec(&sql, &tenant, "CREATE TABLE jr (id INT PRIMARY KEY, k INT, v INT)").await;
            for (i, &(k, v)) in left_rows.iter().enumerate() {
                exec(&sql, &tenant, &format!("INSERT INTO jl VALUES ({i}, {}, {v})", opt_i64_sql(k))).await;
            }
            for (i, &(k, v)) in right_rows.iter().enumerate() {
                exec(&sql, &tenant, &format!("INSERT INTO jr VALUES ({i}, {}, {v})", opt_i64_sql(k))).await;
            }

            let on_clause = if use_residual { "jl.k = jr.k AND jl.v < jr.v" } else { "jl.k = jr.k" };
            let where_clause = if outer_filter_null { " WHERE jr.id IS NULL" } else { "" };
            let query = format!("SELECT jl.id, jl.k, jr.id, jr.v FROM jl LEFT JOIN jr ON {on_clause}{where_clause}");
            let mut got = exec(&sql, &tenant, &query).await;
            sort_rows(&mut got);

            // Pure-Rust nested-loop LEFT JOIN oracle
            let mut expected: Vec<Vec<Datum>> = Vec::new();
            for (li, &(lk, lv)) in left_rows.iter().enumerate() {
                let mut matched = false;
                for (ri, &(rk, rv)) in right_rows.iter().enumerate() {
                    let eq = lk.is_some() && lk == rk;
                    let res_ok = !use_residual || lv < rv;
                    if eq && res_ok {
                        matched = true;
                        if !outer_filter_null {
                            expected.push(vec![
                                Datum::Int64(li as i64),
                                lk.map_or(Datum::Null, Datum::Int64),
                                Datum::Int64(ri as i64),
                                Datum::Int64(rv),
                            ]);
                        }
                    }
                }
                if !matched {
                    expected.push(vec![
                        Datum::Int64(li as i64),
                        lk.map_or(Datum::Null, Datum::Int64),
                        Datum::Null,
                        Datum::Null,
                    ]);
                }
            }
            sort_rows(&mut expected);
            prop_assert_eq!(got, expected);
            Ok(())
        })?;
    }

    #[test]
    fn prop_composite_tuple_in_pushdown_matches_unindexed_oracle(
        rows in prop::collection::vec((-3i64..=3, 0u8..=4, -3i64..=3), 1..=20),
        probes in prop::collection::vec((prop::option::of(-4i64..=4), prop::option::of(0u8..=5)), 1..=8),
        swap_cols in any::<bool>(),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let (_tmp, _st, sql, tenant) = setup_sql().await;
            exec(&sql, &tenant, "CREATE TABLE ci_idx (a INT, b VARCHAR(8), c INT, PRIMARY KEY (a, b), INDEX idx_bc (b, c))").await;
            exec(&sql, &tenant, "CREATE TABLE ci_raw (a INT, b VARCHAR(8), c INT)").await;
            let mut dedup = BTreeMap::new();
            for (a, b, c) in rows {
                dedup.insert((a, b), c);
            }
            for ((a, b), c) in dedup {
                let bs = format!("k{b}");
                exec(&sql, &tenant, &format!("INSERT INTO ci_idx VALUES ({a}, '{bs}', {c})")).await;
                exec(&sql, &tenant, &format!("INSERT INTO ci_raw VALUES ({a}, '{bs}', {c})")).await;
            }
            let tuples: Vec<String> = probes
                .iter()
                .map(|&(a, b)| {
                    let a_s = opt_i64_sql(a);
                    let b_s = b.map_or_else(|| "NULL".into(), |x| format!("'k{x}'"));
                    if swap_cols { format!("({b_s}, {a_s})") } else { format!("({a_s}, {b_s})") }
                })
                .collect();
            let lhs = if swap_cols { "(b, a)" } else { "(a, b)" };
            let pred = format!("{lhs} IN ({})", tuples.join(", "));
            let mut got = exec(&sql, &tenant, &format!("SELECT a, b, c FROM ci_idx WHERE {pred}")).await;
            let mut exp = exec(&sql, &tenant, &format!("SELECT a, b, c FROM ci_raw WHERE {pred}")).await;
            sort_rows(&mut got);
            sort_rows(&mut exp);
            prop_assert_eq!(got, exp);
            Ok(())
        })?;
    }
}
