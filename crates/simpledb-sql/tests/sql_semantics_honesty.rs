//! Focused tests for Phase 1 Track 1: SQL Semantics Honesty & Cleanup.
//! - `div_precision_increment` runtime/metadata parity (`Decimal` + `BigDecimal` + `UInt64`, scale <= 30)
//! - `ERROR_FOR_DIVISION_BY_ZERO` honesty across `SELECT`, strict/non-strict DML, `IGNORE`, `DIV_BY_ZERO_NULL`
//! - Honest `Note(1235)` warnings on non-default stored-only session variables and `sql_mode` flags
//! - `lock_wait_timeout` wiring into DDL & `LOCK TABLES` metadata lock waits

use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, IsolationLevel, TenantContext};
use simpledb_sql::{ExecutionOutput, QueryRequestOpts, SqlEngine};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;
use std::sync::Arc;
use std::time::{Duration, Instant};

async fn setup_with_txn_cfg(
    txn_cfg: TxnConfig,
) -> (tempfile::TempDir, Arc<SqlEngine>, TenantContext) {
    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        blob_inline_threshold_bytes: 128,
        ..Default::default()
    };
    let storage = PrimaryStorage::open(scfg.clone()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let sql = SqlEngine::new(
        storage.clone(),
        TxnManager::new("cell-sem", txn_cfg, storage.clone()),
        CatalogManager::new(storage.clone()),
        tenants,
        scfg.blob_inline_threshold_bytes,
        500,
    );
    (dir, sql, TenantContext::default_tenant())
}

fn s_opts(sid: uuid::Uuid) -> QueryRequestOpts {
    QueryRequestOpts {
        session_id: Some(sid),
        ..Default::default()
    }
}

async fn exec_s(sql: &SqlEngine, t: &TenantContext, sid: uuid::Uuid, q: &str) -> ExecutionOutput {
    sql.execute(t, s_opts(sid), q, &[]).await.unwrap()
}

#[tokio::test]
async fn div_precision_increment_runtime_and_describe_parity() {
    let (_dir, sql, t) = setup_with_txn_cfg(TxnConfig::default()).await;
    let sid = sql.sessions.open(&t).unwrap();

    // Default div_precision_increment = 4
    let r = exec_s(&sql, &t, sid, "SELECT 1 / 2, 1 / 3, 5.05 / 0.014, CAST(1 AS UNSIGNED) / 3").await;
    assert_eq!(r.rows[0][0].to_string_lossy().as_deref(), Some("0.5000"));
    assert_eq!(r.rows[0][1].to_string_lossy().as_deref(), Some("0.3333"));
    assert_eq!(r.rows[0][2].to_string_lossy().as_deref(), Some("360.714286"));
    assert_eq!(r.rows[0][3].to_string_lossy().as_deref(), Some("0.3333"));
    let (_, cols4) = sql
        .describe_prepared_sql(&t, "default", "SELECT 1 / 2", Some(sid))
        .await
        .unwrap();
    assert_eq!(cols4[0].data_type, "DECIMAL(23,4)");

    // SET div_precision_increment = 2 -> runtime & describe both use scale 2
    let set2 = exec_s(&sql, &t, sid, "SET div_precision_increment = 2").await;
    assert!(set2.warnings.is_empty());
    let r2 = exec_s(&sql, &t, sid, "SELECT 1 / 2, 1 / 3, 1.00 / 3, CAST(2 AS UNSIGNED) / 3").await;
    assert_eq!(r2.rows[0][0].to_string_lossy().as_deref(), Some("0.50"));
    assert_eq!(r2.rows[0][1].to_string_lossy().as_deref(), Some("0.33"));
    assert_eq!(r2.rows[0][2].to_string_lossy().as_deref(), Some("0.3333"));
    assert_eq!(r2.rows[0][3].to_string_lossy().as_deref(), Some("0.67"));
    let (_, cols2) = sql
        .describe_prepared_sql(&t, "default", "SELECT 1 / 2", Some(sid))
        .await
        .unwrap();
    assert_eq!(cols2[0].data_type, "DECIMAL(21,2)");

    // SET div_precision_increment = 0 -> half-away-from-zero rounding
    exec_s(&sql, &t, sid, "SET div_precision_increment = 0").await;
    let r0 = exec_s(&sql, &t, sid, "SELECT 1 / 2, -1 / 2, 1 / 3").await;
    assert_eq!(r0.rows[0][0].to_string_lossy().as_deref(), Some("1"));
    assert_eq!(r0.rows[0][1].to_string_lossy().as_deref(), Some("-1"));
    assert_eq!(r0.rows[0][2].to_string_lossy().as_deref(), Some("0"));

    // SET div_precision_increment = 30 -> WideDecimal branch (scale 30, clamped <= 30)
    exec_s(&sql, &t, sid, "SET div_precision_increment = 30").await;
    let r30 = exec_s(&sql, &t, sid, "SELECT 1 / 3, 1.00 / 3").await;
    assert_eq!(
        r30.rows[0][0].to_string_lossy().as_deref(),
        Some("0.333333333333333333333333333333")
    );
    assert_eq!(
        r30.rows[0][1].to_string_lossy().as_deref(),
        Some("0.333333333333333333333333333333")
    );
    let (_, cols30) = sql
        .describe_prepared_sql(&t, "default", "SELECT 1 / 3", Some(sid))
        .await
        .unwrap();
    assert_eq!(cols30[0].data_type, "DECIMAL(49,30)");

    // Reset to DEFAULT restores scale 4
    exec_s(&sql, &t, sid, "SET div_precision_increment = DEFAULT").await;
    let rd = exec_s(&sql, &t, sid, "SELECT 1 / 2").await;
    assert_eq!(rd.rows[0][0].to_string_lossy().as_deref(), Some("0.5000"));
    sql.close_session(&t, sid).unwrap();
}

#[tokio::test]
async fn error_for_division_by_zero_strict_dml_vs_select_and_ignore() {
    let (_dir, sql, t) = setup_with_txn_cfg(TxnConfig::default()).await;
    let sid = sql.sessions.open(&t).unwrap();

    exec_s(&sql, &t, sid, "CREATE TABLE div_t (id INT PRIMARY KEY, v DECIMAL(10, 4))").await;
    exec_s(&sql, &t, sid, "INSERT INTO div_t VALUES (1, 10.0)").await;

    // 1. Default sql_mode (STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION — no ERROR_FOR_DIVISION_BY_ZERO):
    //    both SELECT and DML return NULL + warning 1365.
    let ins_def = exec_s(&sql, &t, sid, "INSERT INTO div_t VALUES (2, 1 / 0)").await;
    assert!(ins_def.warnings.iter().any(|w| w.code == 1365));
    assert_eq!(
        exec_s(&sql, &t, sid, "SELECT v FROM div_t WHERE id = 2").await.rows,
        vec![vec![Datum::Null]]
    );

    // 2. Strict + ERROR_FOR_DIVISION_BY_ZERO (and TRADITIONAL):
    //    - SELECT still returns NULL + warning 1365 (MySQL 8.0/8.4 semantics)
    //    - INSERT / INSERT..SELECT / CTE INSERT / UPDATE error with 1365 (DivisionByZero)
    //    - INSERT IGNORE / UPDATE IGNORE downgrade back to NULL + warning 1365
    for mode in [
        "STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO",
        "STRICT_ALL_TABLES,ERROR_FOR_DIVISION_BY_ZERO",
        "TRADITIONAL",
    ] {
        let sm = exec_s(&sql, &t, sid, &format!("SET sql_mode = '{mode}'")).await;
        assert!(sm.warnings.is_empty(), "unexpected warnings for {mode}: {:?}", sm.warnings);

        let sel = exec_s(&sql, &t, sid, "SELECT 1 / 0, 1 % 0, 10 DIV 0, MOD(5, 0)").await;
        assert_eq!(
            sel.rows,
            vec![vec![Datum::Null, Datum::Null, Datum::Null, Datum::Null]]
        );
        assert!(sel.warnings.iter().any(|w| w.code == 1365));

        for bad_dml in [
            "INSERT INTO div_t VALUES (10, 1 / 0)",
            "INSERT INTO div_t VALUES (10, 1 % 0)",
            "INSERT INTO div_t VALUES (10, 10 DIV 0)",
            "INSERT INTO div_t VALUES (10, MOD(5, 0))",
            "INSERT INTO div_t SELECT 10, 1 / 0",
            "WITH c AS (SELECT 10 AS id) INSERT INTO div_t SELECT id, 1 / 0 FROM c",
            "UPDATE div_t SET v = 1 / 0 WHERE id = 1",
            "UPDATE div_t SET v = 10 DIV 0 WHERE id = 1",
        ] {
            let err = sql
                .execute(&t, s_opts(sid), bad_dml, &[])
                .await
                .expect_err(&format!("expected DivisionByZero for `{bad_dml}` under {mode}"));
            assert!(
                matches!(err, DbError::DivisionByZero),
                "expected DivisionByZero for `{bad_dml}` under {mode}, got {err:?}"
            );
            assert_eq!(err.mysql_errno(), 1365);
        }
    }

    // INSERT IGNORE and UPDATE IGNORE succeed with NULL + warning 1365 even under TRADITIONAL!
    let ins_ign = exec_s(&sql, &t, sid, "INSERT IGNORE INTO div_t VALUES (20, 1 / 0)").await;
    assert!(ins_ign.warnings.iter().any(|w| w.code == 1365));
    assert_eq!(
        exec_s(&sql, &t, sid, "SELECT v FROM div_t WHERE id = 20").await.rows,
        vec![vec![Datum::Null]]
    );
    let upd_ign = exec_s(&sql, &t, sid, "UPDATE IGNORE div_t SET v = 1 / 0 WHERE id = 1").await;
    assert!(upd_ign.warnings.iter().any(|w| w.code == 1365));
    assert_eq!(
        exec_s(&sql, &t, sid, "SELECT v FROM div_t WHERE id = 1").await.rows,
        vec![vec![Datum::Null]]
    );

    // 3. Non-strict ERROR_FOR_DIVISION_BY_ZERO and DIV_BY_ZERO_NULL override return NULL + warning 1365
    for (i, mode) in [
        "ERROR_FOR_DIVISION_BY_ZERO",
        "STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,DIV_BY_ZERO_NULL",
        "",
    ]
    .into_iter()
    .enumerate()
    {
        exec_s(&sql, &t, sid, &format!("SET sql_mode = '{mode}'")).await;
        let id = 30 + i as i64;
        let ok = exec_s(&sql, &t, sid, &format!("INSERT INTO div_t VALUES ({id}, 1 / 0)")).await;
        assert!(ok.warnings.iter().any(|w| w.code == 1365));
        assert_eq!(
            exec_s(&sql, &t, sid, &format!("SELECT v FROM div_t WHERE id = {id}")).await.rows,
            vec![vec![Datum::Null]]
        );
    }

    sql.close_session(&t, sid).unwrap();
}

#[tokio::test]
async fn stored_only_session_vars_and_sql_modes_emit_honest_note_1235() {
    let (_dir, sql, t) = setup_with_txn_cfg(TxnConfig::default()).await;
    let sid = sql.sessions.open(&t).unwrap();

    // Non-default unsupported session vars emit Note(1235) while persisting value for SHOW VARIABLES.
    let w_lc = exec_s(&sql, &t, sid, "SET lc_time_names = 'de_DE'").await;
    assert!(
        w_lc.warnings.iter().any(|w| w.level == "Note" && w.code == 1235),
        "expected Note(1235) for lc_time_names='de_DE', got {:?}",
        w_lc.warnings
    );
    assert_eq!(
        exec_s(&sql, &t, sid, "SHOW VARIABLES LIKE 'lc_time_names'").await.rows[0][1].as_str(),
        Some("de_DE")
    );
    assert!(exec_s(&sql, &t, sid, "SET lc_time_names = 'en_US'").await.warnings.is_empty());
    assert!(exec_s(&sql, &t, sid, "SET lc_time_names = DEFAULT").await.warnings.is_empty());

    let w_auto = exec_s(&sql, &t, sid, "SET sql_auto_is_null = 1").await;
    assert!(w_auto.warnings.iter().any(|w| w.level == "Note" && w.code == 1235));
    assert_eq!(
        exec_s(&sql, &t, sid, "SHOW VARIABLES LIKE 'sql_auto_is_null'").await.rows[0][1].as_str(),
        Some("ON")
    );
    assert!(exec_s(&sql, &t, sid, "SET sql_auto_is_null = 0").await.warnings.is_empty());
    assert!(exec_s(&sql, &t, sid, "SET sql_auto_is_null = DEFAULT").await.warnings.is_empty());

    let w_exp = exec_s(&sql, &t, sid, "SET information_schema_stats_expiry = 0").await;
    assert!(w_exp.warnings.iter().any(|w| w.level == "Note" && w.code == 1235));
    assert_eq!(
        exec_s(&sql, &t, sid, "SHOW VARIABLES LIKE 'information_schema_stats_expiry'")
            .await
            .rows[0][1]
            .as_str(),
        Some("0")
    );
    assert!(
        exec_s(&sql, &t, sid, "SET information_schema_stats_expiry = 86400")
            .await
            .warnings
            .is_empty()
    );
    assert!(
        exec_s(&sql, &t, sid, "SET information_schema_stats_expiry = DEFAULT")
            .await
            .warnings
            .is_empty()
    );

    let w_safe = exec_s(&sql, &t, sid, "SET sql_safe_updates = 1").await;
    assert!(w_safe.warnings.iter().any(|w| w.level == "Note" && w.code == 1235));
    assert!(exec_s(&sql, &t, sid, "SET sql_safe_updates = 0").await.warnings.is_empty());

    let w_pk = exec_s(&sql, &t, sid, "SET sql_require_primary_key = 1").await;
    assert!(w_pk.warnings.iter().any(|w| w.level == "Note" && w.code == 1235));
    assert!(exec_s(&sql, &t, sid, "SET sql_require_primary_key = 0").await.warnings.is_empty());

    // Stored-only sql_mode flags emit Note(1235); enforced modes emit zero warnings.
    let w_inv = exec_s(&sql, &t, sid, "SET sql_mode = 'ALLOW_INVALID_DATES'").await;
    assert!(
        w_inv
            .warnings
            .iter()
            .any(|w| w.level == "Note" && w.code == 1235 && w.message.contains("ALLOW_INVALID_DATES")),
        "got {:?}",
        w_inv.warnings
    );
    let w_ansi = exec_s(&sql, &t, sid, "SET sql_mode = 'ANSI'").await;
    assert!(
        w_ansi
            .warnings
            .iter()
            .any(|w| w.level == "Note" && w.code == 1235 && w.message.contains("ANSI_QUOTES")),
        "got {:?}",
        w_ansi.warnings
    );
    assert!(
        exec_s(
            &sql,
            &t,
            sid,
            "SET sql_mode = 'STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,ONLY_FULL_GROUP_BY'"
        )
        .await
        .warnings
        .is_empty()
    );
    assert!(exec_s(&sql, &t, sid, "SET sql_mode = DEFAULT").await.warnings.is_empty());

    sql.close_session(&t, sid).unwrap();
}

#[tokio::test]
async fn lock_wait_timeout_wires_into_ddl_and_lock_tables() {
    // Engine default lock_wait_timeout_ms = 5_000ms so a 1s session `lock_wait_timeout`
    // is clearly distinguishable from the 5s default.
    let (_dir, sql, t) = setup_with_txn_cfg(TxnConfig {
        lock_wait_timeout_ms: 5_000,
        ..TxnConfig::default()
    })
    .await;
    let s1 = sql.sessions.open(&t).unwrap();
    let s2 = sql.sessions.open(&t).unwrap();

    exec_s(&sql, &t, s1, "CREATE TABLE mdl_t (id INT PRIMARY KEY, v INT)").await;
    exec_s(&sql, &t, s1, "INSERT INTO mdl_t VALUES (1, 10)").await;

    // Session 1 holds a shared schema lock on `mdl_t` via an open interactive write transaction.
    let (tok, _) = sql
        .txn_manager()
        .begin(&t, IsolationLevel::RepeatableRead, false)
        .unwrap();
    sql.execute(
        &t,
        QueryRequestOpts {
            session_id: Some(s1),
            tx_id: Some(tok.tx_id),
            ..Default::default()
        },
        "INSERT INTO mdl_t VALUES (2, 20)",
        &[],
    )
    .await
    .unwrap();

    // Session 2 sets lock_wait_timeout = 1 (and innodb_lock_wait_timeout = 10 to prove
    // metadata locks honor lock_wait_timeout rather than innodb_lock_wait_timeout!).
    exec_s(&sql, &t, s2, "SET innodb_lock_wait_timeout = 10").await;
    exec_s(&sql, &t, s2, "SET lock_wait_timeout = 1").await;

    let t0 = Instant::now();
    let alter_err = sql
        .execute(&t, s_opts(s2), "ALTER TABLE mdl_t ADD COLUMN extra INT", &[])
        .await
        .expect_err("ALTER TABLE must time out while s1 holds schema lock");
    let alter_elapsed = t0.elapsed();
    assert!(matches!(alter_err, DbError::LockWaitTimeout), "got {alter_err:?}");
    assert!(
        alter_elapsed < Duration::from_secs(4),
        "ALTER TABLE waited {alter_elapsed:?} instead of honoring lock_wait_timeout=1s"
    );

    let t1 = Instant::now();
    let lock_err = sql
        .execute(&t, s_opts(s2), "LOCK TABLES mdl_t WRITE", &[])
        .await
        .expect_err("LOCK TABLES must time out while s1 holds schema lock");
    let lock_elapsed = t1.elapsed();
    assert!(matches!(lock_err, DbError::LockWaitTimeout), "got {lock_err:?}");
    assert!(
        lock_elapsed < Duration::from_secs(4),
        "LOCK TABLES waited {lock_elapsed:?} instead of honoring lock_wait_timeout=1s"
    );

    // Resetting lock_wait_timeout to DEFAULT restores 31536000 in SHOW VARIABLES.
    exec_s(&sql, &t, s2, "SET lock_wait_timeout = DEFAULT").await;
    assert_eq!(
        exec_s(&sql, &t, s2, "SHOW VARIABLES LIKE 'lock_wait_timeout'").await.rows[0][1].as_str(),
        Some("31536000")
    );

    sql.txn_manager().rollback(t.tenant_id, tok.tx_id).await.unwrap();
    // After s1 rolls back, DDL succeeds cleanly.
    exec_s(&sql, &t, s2, "ALTER TABLE mdl_t ADD COLUMN extra INT").await;

    sql.close_session(&t, s1).unwrap();
    sql.close_session(&t, s2).unwrap();
}
