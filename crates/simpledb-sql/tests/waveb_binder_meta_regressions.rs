//! Wave B comprehensive regression tests covering:
//! - H1: Real AST + Schema Binder `SqlEngine::describe_prepared_sql` (with RBAC, CTEs,
//!   parenthesized JOINs, PARTITION alias, multiplication, I_S 25 tables, views, temp tables,
//!   1/2/3-part names, column existence 1054, UNION/subquery/DML validation, expression typing,
//!   SHOW/EXPLAIN/DESCRIBE/TABLE/VALUES/DUAL)
//! - H1-8, H1-9, H1-11, H1-12: `WITH\nCHECK\nOPTION`, trigger SIGNAL catalog hygiene,
//!   leading-zero >64-char `b'...'`, fallback `ADD PARTITION` rejection
//! - H2-1..H2-8: `SHOW GRANTS FOR` validation/RBAC, split `character_set_*` & mutable session vars,
//!   unified `utf8mb4_general_ci` default collation, unified real storage/partition stats,
//!   view columns in `I_S.COLUMNS` & RBAC `PRIVILEGES`, `DESCRIBE <view>` real types, CTAS precision
//! - H3-2, H3-5, H4-1, H4-2, H12: `RAND(seed)` under `EXECUTE`, `USER()` vs `CURRENT_USER()`,
//!   `DEFAULT_SQL_MODE` / `SET sql_mode = DEFAULT`, non-blocking `GET_LOCK`, `SessionExpired` & `UnknownThreadId`.

use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{
    ApiKeyRole, Collation, ColumnFlags, Datum, DbError, Privilege, RbacGrant, RbacRole,
    TenantContext,
};
use simpledb_sql::executor::check_view_no_check_option;
use simpledb_sql::session::DEFAULT_SQL_MODE;
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;
use std::sync::Arc;

async fn setup_engine() -> (tempfile::TempDir, Arc<SqlEngine>, TenantContext) {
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
        TxnManager::new("cell-0", TxnConfig::default(), storage.clone()),
        CatalogManager::new(storage.clone()),
        tenants,
        scfg.blob_inline_threshold_bytes,
        500,
    );
    (dir, sql, TenantContext::default_tenant())
}

fn opts(sid: Option<uuid::Uuid>) -> QueryRequestOpts {
    QueryRequestOpts {
        database: "default".into(),
        session_id: sid,
        ..Default::default()
    }
}

async fn exec(sql: &SqlEngine, t: &TenantContext, sid: Option<uuid::Uuid>, q: &str) -> simpledb_sql::ExecutionOutput {
    sql.execute(t, opts(sid), q, &[]).await.unwrap_or_else(|e| panic!("SQL failed `{q}`: {e}"))
}

#[tokio::test]
async fn h1_describe_prepared_sql_ast_binder_and_rbac() {
    let (_dir, sql, admin) = setup_engine().await;
    let sid = sql.sessions.open(&admin).unwrap();

    exec(
        &sql,
        &admin,
        Some(sid),
        "CREATE TABLE users (id BIGINT PRIMARY KEY, name VARCHAR(32) NOT NULL)",
    )
    .await;
    exec(
        &sql,
        &admin,
        Some(sid),
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, amount DECIMAL(12, 4) NOT NULL)",
    )
    .await;
    exec(
        &sql,
        &admin,
        Some(sid),
        "CREATE TABLE items (id INT PRIMARY KEY, price DECIMAL(10, 2) NOT NULL, qty INT NOT NULL, dval DOUBLE)",
    )
    .await;
    exec(
        &sql,
        &admin,
        Some(sid),
        "CREATE TABLE secret_tbl (id INT PRIMARY KEY, secret VARCHAR(64))",
    )
    .await;
    exec(&sql, &admin, Some(sid), "CREATE DATABASE other_db").await;
    exec(
        &sql,
        &admin,
        Some(sid),
        "CREATE VIEW v_items AS SELECT id, price * qty AS total FROM items",
    )
    .await;
    exec(
        &sql,
        &admin,
        Some(sid),
        "CREATE VIEW v_items_nested AS SELECT id, total FROM v_items",
    )
    .await;
    exec(
        &sql,
        &admin,
        Some(sid),
        "CREATE TEMPORARY TABLE tmp_cart (id BIGINT PRIMARY KEY, label VARCHAR(20) NOT NULL)",
    )
    .await;

    // 1. CTE expansion & column alias list & recursive CTE & missing table inside CTE.
    let (pc, cols) = sql
        .describe_prepared_sql(
            &admin,
            "default",
            "WITH c AS (SELECT id, amount FROM orders) SELECT * FROM c",
            Some(sid),
        )
        .await
        .unwrap();
    assert_eq!(pc, 0);
    assert_eq!(cols.len(), 2);
    assert_eq!(cols[0].name, "id");
    assert_eq!(cols[0].data_type, "BIGINT");
    assert_eq!(cols[1].name, "amount");
    assert_eq!(cols[1].data_type, "DECIMAL(12,4)");

    let (_, rcols) = sql
        .describe_prepared_sql(
            &admin,
            "default",
            "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 5) SELECT * FROM seq",
            Some(sid),
        )
        .await
        .unwrap();
    assert_eq!(rcols.len(), 1);
    assert_eq!(rcols[0].name, "n");
    assert_eq!(rcols[0].data_type, "BIGINT");

    let err_cte = sql
        .describe_prepared_sql(
            &admin,
            "default",
            "WITH c AS (SELECT id FROM no_such_cte_tbl) SELECT * FROM c",
            Some(sid),
        )
        .await
        .unwrap_err();
    assert_eq!(err_cte.mysql_errno(), 1146);

    // 2. Multiplication must NOT treat RHS `qty` as a bare column alias!
    let (_, mcols) = sql
        .describe_prepared_sql(&admin, "default", "SELECT price * qty FROM items", Some(sid))
        .await
        .unwrap();
    assert_eq!(mcols.len(), 1);
    assert_ne!(mcols[0].name, "qty");
    assert!(mcols[0].name.contains("price") && mcols[0].name.contains("qty"), "{}", mcols[0].name);
    assert!(mcols[0].data_type.starts_with("DECIMAL"), "{}", mcols[0].data_type);

    // 3. Parenthesized JOIN & PARTITION (p0) AS a.
    let (_, jcols) = sql
        .describe_prepared_sql(
            &admin,
            "default",
            "SELECT * FROM (users JOIN orders ON users.id = orders.user_id)",
            Some(sid),
        )
        .await
        .unwrap();
    assert_eq!(jcols.len(), 5);
    assert_eq!(jcols[0].name, "id");
    assert_eq!(jcols[1].name, "name");
    assert_eq!(jcols[4].name, "amount");

    let (_, pcols) = sql
        .describe_prepared_sql(
            &admin,
            "default",
            "SELECT a.id FROM users PARTITION (p0) AS a",
            Some(sid),
        )
        .await
        .unwrap();
    assert_eq!(pcols.len(), 1);
    assert_eq!(pcols[0].name, "id");
    assert_eq!(pcols[0].table.as_deref(), Some("a"));
    assert_eq!(pcols[0].org_table.as_deref(), Some("users"));
    assert_eq!(pcols[0].data_type, "BIGINT");
    assert_ne!(pcols[0].flags & ColumnFlags::PRI_KEY, 0);

    // 4. information_schema exact column expansion & missing I_S table 1146.
    let (_, is_tbl) = sql
        .describe_prepared_sql(&admin, "default", "SELECT * FROM information_schema.tables", Some(sid))
        .await
        .unwrap();
    assert_eq!(is_tbl.len(), 21);
    assert_eq!(is_tbl[0].name, "TABLE_CATALOG");
    let err_is = sql
        .describe_prepared_sql(&admin, "default", "SELECT * FROM information_schema.no_such_table", Some(sid))
        .await
        .unwrap_err();
    assert_eq!(err_is.mysql_errno(), 1146);

    // 5. 3-part qualified names, 2-part qualified wildcard, and 1054 on bogus columns.
    let (_, q3) = sql
        .describe_prepared_sql(
            &admin,
            "default",
            "SELECT default.users.id, default.users.* FROM users",
            Some(sid),
        )
        .await
        .unwrap();
    assert_eq!(q3.len(), 3);
    assert_eq!(q3[0].name, "id");
    assert_eq!(q3[0].data_type, "BIGINT");
    assert_eq!(q3[1].name, "id");
    assert_eq!(q3[2].name, "name");

    let err_col = sql
        .describe_prepared_sql(&admin, "default", "SELECT bogus_col FROM users", Some(sid))
        .await
        .unwrap_err();
    assert_eq!(err_col.mysql_errno(), 1054);

    // 6. Recursive view expansion & temporary table full flags.
    let (_, vcols) = sql
        .describe_prepared_sql(&admin, "default", "SELECT * FROM v_items_nested", Some(sid))
        .await
        .unwrap();
    assert_eq!(vcols.len(), 2);
    assert_eq!(vcols[0].name, "id");
    assert_eq!(vcols[0].data_type, "INT");
    assert_eq!(vcols[1].name, "total");
    assert!(vcols[1].data_type.starts_with("DECIMAL"), "{}", vcols[1].data_type);

    let (_, tcols) = sql
        .describe_prepared_sql(&admin, "default", "SELECT * FROM tmp_cart", Some(sid))
        .await
        .unwrap();
    assert_eq!(tcols.len(), 2);
    assert_ne!(tcols[0].flags & ColumnFlags::PRI_KEY, 0);
    assert_ne!(tcols[1].flags & ColumnFlags::NOT_NULL, 0);
    assert_ne!(tcols[1].collation_id, 0);

    // 7. Expression type inference (+, -, *, /, CAST, CASE, COALESCE, IF, IFNULL, SUM(double/int), COUNT, JSON_*, X'...', cmp).
    let (pc_expr, ecols) = sql
        .describe_prepared_sql(
            &admin,
            "default",
            "SELECT \
                id + 1, \
                id / 2, \
                CAST(id AS SIGNED), \
                CAST('x' AS VARCHAR(10)), \
                CASE WHEN id > 0 THEN 1 ELSE 2.5 END, \
                COALESCE(NULL, id, 0), \
                IF(id > 0, 1, 2), \
                IFNULL(NULL, 3.14), \
                SUM(dval), \
                SUM(id), \
                COUNT(*), \
                JSON_OBJECT('k', 1), \
                X'deadbeef', \
                id > ? \
             FROM items WHERE id = ? AND '?' = '?'",
            Some(sid),
        )
        .await
        .unwrap();
    assert_eq!(pc_expr, 2, "must not count '?' inside string literals");
    assert_eq!(ecols[0].data_type, "BIGINT");
    assert!(ecols[1].data_type.starts_with("DECIMAL"), "{}", ecols[1].data_type);
    assert_eq!(ecols[2].data_type, "BIGINT");
    assert_eq!(ecols[3].data_type, "VARCHAR(10)");
    assert!(ecols[4].data_type.starts_with("DECIMAL"), "{}", ecols[4].data_type);
    assert_eq!(ecols[5].data_type, "BIGINT");
    assert_eq!(ecols[6].data_type, "BIGINT");
    assert!(ecols[7].data_type.starts_with("DECIMAL"), "{}", ecols[7].data_type);
    assert_eq!(ecols[8].data_type, "DOUBLE");
    assert!(ecols[9].data_type.starts_with("DECIMAL"), "{}", ecols[9].data_type);
    assert_eq!(ecols[10].data_type, "BIGINT");
    assert_eq!(ecols[11].data_type, "JSON");
    assert_eq!(ecols[12].data_type, "BLOB");
    assert_eq!(ecols[13].data_type, "BOOLEAN");

    // 8. UNION, WHERE/HAVING subqueries, INSERT ... SELECT, multi-table UPDATE/DELETE missing table -> 1146.
    for bad_sql in [
        "SELECT id FROM users UNION SELECT id FROM missing_u",
        "SELECT id FROM users WHERE id IN (SELECT id FROM missing_sub)",
        "SELECT id FROM users GROUP BY id HAVING COUNT(*) > (SELECT COUNT(*) FROM missing_hav)",
        "INSERT INTO users (id, name) SELECT id, name FROM missing_src",
        "UPDATE users JOIN missing_upd ON users.id = missing_upd.id SET users.name = 'x'",
        "DELETE users FROM users JOIN missing_del ON users.id = missing_del.id",
    ] {
        let e = sql.describe_prepared_sql(&admin, "default", bad_sql, Some(sid)).await.unwrap_err();
        assert_eq!(e.mysql_errno(), 1146, "expected 1146 for `{bad_sql}`, got {e:?}");
    }

    // 9. SHOW, EXPLAIN, DESCRIBE, TABLE t, VALUES ROW(...), DUAL.
    let (_, st_other) = sql
        .describe_prepared_sql(&admin, "default", "SHOW TABLES FROM other_db", Some(sid))
        .await
        .unwrap();
    assert_eq!(st_other[0].name, "Tables_in_other_db");
    let (_, st_full) = sql
        .describe_prepared_sql(&admin, "default", "SHOW FULL TABLES", Some(sid))
        .await
        .unwrap();
    assert_eq!(st_full.len(), 2);
    let (_, exp_cols) = sql
        .describe_prepared_sql(&admin, "default", "EXPLAIN SELECT * FROM users", Some(sid))
        .await
        .unwrap();
    assert_eq!(exp_cols.len(), 12);
    let (_, desc_cols) = sql
        .describe_prepared_sql(&admin, "default", "DESCRIBE users", Some(sid))
        .await
        .unwrap();
    assert_eq!(desc_cols.len(), 6);
    let (_, tbl_cols) = sql
        .describe_prepared_sql(&admin, "default", "TABLE users", Some(sid))
        .await
        .unwrap();
    assert_eq!(tbl_cols.len(), 2);
    assert_eq!(tbl_cols[0].name, "id");
    let (_, val_cols) = sql
        .describe_prepared_sql(&admin, "default", "VALUES ROW(1, 'hi'), ROW(2, 'hello')", Some(sid))
        .await
        .unwrap();
    assert_eq!(val_cols.len(), 2);
    assert_eq!(val_cols[0].data_type, "BIGINT");
    assert_eq!(val_cols[1].data_type, "VARCHAR(5)");

    let (_, dual_ok) = sql
        .describe_prepared_sql(&admin, "default", "SELECT 1 AS one FROM DUAL", Some(sid))
        .await
        .unwrap();
    assert_eq!(dual_ok.len(), 1);
    assert_eq!(dual_ok[0].data_type, "BIGINT");
    let dual_star_err = sql
        .describe_prepared_sql(&admin, "default", "SELECT * FROM DUAL", Some(sid))
        .await
        .unwrap_err();
    assert_eq!(dual_star_err.mysql_errno(), 1096);

    // 10. RBAC enforcement: unauthorized principal CANNOT probe secret_tbl via PREPARE!
    let mut restricted = TenantContext::default_tenant();
    restricted.principal = "reader_only".into();
    restricted.enforce_rbac = true;
    restricted.grants = vec![RbacGrant {
        database: "default".into(),
        table: "users".into(),
        privileges: vec![Privilege::Select],
    }];
    assert!(
        sql.describe_prepared_sql(&restricted, "default", "SELECT * FROM users", None)
            .await
            .is_ok()
    );
    for forbidden_sql in [
        "SELECT * FROM secret_tbl",
        "SELECT id FROM users WHERE id IN (SELECT id FROM secret_tbl)",
        "DESCRIBE secret_tbl",
        "EXPLAIN SELECT * FROM secret_tbl",
        "TABLE secret_tbl",
        "INSERT INTO users (id, name) VALUES (1, 'a')",
    ] {
        let e = sql
            .describe_prepared_sql(&restricted, "default", forbidden_sql, None)
            .await
            .unwrap_err();
        assert!(
            matches!(e, DbError::Forbidden(_)),
            "expected Forbidden for `{forbidden_sql}`, got {e:?}"
        );
    }
}

#[tokio::test]
async fn h1_8_h1_9_h1_12_h2_7_h2_8_ddl_view_trigger_and_ctas_fixes() {
    let (_dir, sql, t) = setup_engine().await;
    let sid = sql.sessions.open(&t).unwrap();

    // H1-8: multiline WITH\nCHECK\nOPTION rejected, string/comment false positives avoided.
    assert!(check_view_no_check_option("CREATE VIEW v AS SELECT 1 WITH\nCHECK\nOPTION").is_err());
    assert!(check_view_no_check_option("CREATE VIEW v AS SELECT 1 WITH CASCADED\tCHECK  OPTION").is_err());
    assert!(check_view_no_check_option("CREATE VIEW v AS SELECT 'CHECK OPTION' AS s").is_ok());
    assert!(check_view_no_check_option("CREATE VIEW v AS SELECT 1 /* CHECK OPTION */").is_ok());
    let err_v = sql
        .execute(&t, opts(Some(sid)), "CREATE VIEW bad_ml AS SELECT 1 WITH\nCHECK\nOPTION", &[])
        .await
        .unwrap_err();
    assert!(matches!(err_v, DbError::Unsupported(_)), "got {err_v:?}");

    // H2-7: DESCRIBE <view> & SHOW FULL COLUMNS FROM <view> infer real types (NOT VARCHAR(255)!).
    exec(&sql, &t, Some(sid), "CREATE TABLE metrics (id INT PRIMARY KEY, d DOUBLE, p DECIMAL(10, 3))").await;
    exec(
        &sql,
        &t,
        Some(sid),
        "CREATE VIEW v_metrics AS SELECT 1 + 1 AS total, COUNT(*) AS cnt, SUM(d) AS dsum, SUM(p) AS psum FROM metrics",
    )
    .await;
    let desc_v = exec(&sql, &t, Some(sid), "DESCRIBE v_metrics").await;
    assert_eq!(desc_v.rows[0][1].as_str(), Some("BIGINT"));
    assert_eq!(desc_v.rows[1][1].as_str(), Some("BIGINT"));
    assert_eq!(desc_v.rows[2][1].as_str(), Some("DOUBLE"));
    assert!(
        desc_v.rows[3][1].as_str().unwrap().starts_with("DECIMAL("),
        "{:?}",
        desc_v.rows[3][1]
    );

    // H2-8: CTAS preserves DECIMAL(12,9) precision (no 38,6 truncation!) & VARCHAR(10) on empty result.
    exec(
        &sql,
        &t,
        Some(sid),
        "CREATE TABLE ctas_dec AS SELECT CAST('0.123456789' AS DECIMAL(12, 9)) AS rate",
    )
    .await;
    let desc_dec = exec(&sql, &t, Some(sid), "DESCRIBE ctas_dec").await;
    assert_eq!(desc_dec.rows[0][1].as_str(), Some("DECIMAL(12,9)"));
    let rate_row = exec(&sql, &t, Some(sid), "SELECT rate FROM ctas_dec").await;
    assert_eq!(rate_row.rows[0][0].to_string_lossy().as_deref(), Some("0.123456789"));

    exec(
        &sql,
        &t,
        Some(sid),
        "CREATE TABLE ctas_vc AS SELECT CAST('abc' AS VARCHAR(10)) AS s WHERE 1 = 0",
    )
    .await;
    let desc_vc = exec(&sql, &t, Some(sid), "DESCRIBE ctas_vc").await;
    assert_eq!(desc_vc.rows[0][1].as_str(), Some("VARCHAR(10)"));

    // H1-9: Trigger SIGNAL must NEVER leak `CALL __trigger_signal` into catalog or SHOW/I_S outputs.
    exec(&sql, &t, Some(sid), "CREATE TABLE guarded (id INT PRIMARY KEY, v INT)").await;
    exec(
        &sql,
        &t,
        Some(sid),
        "CREATE TRIGGER tr_pos BEFORE INSERT ON guarded FOR EACH ROW \
         IF NEW.v < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'must be non-negative'; END IF",
    )
    .await;
    let sct = exec(&sql, &t, Some(sid), "SHOW CREATE TRIGGER tr_pos").await;
    let sct_sql = sct.rows[0][2].as_str().unwrap();
    assert!(!sct_sql.contains("__trigger_signal"), "leaked internal signal: {sct_sql}");
    assert!(sct_sql.contains("SIGNAL SQLSTATE '45000'"), "{sct_sql}");
    let st = exec(&sql, &t, Some(sid), "SHOW TRIGGERS").await;
    assert!(!st.rows[0][3].as_str().unwrap().contains("__trigger_signal"));
    let is_tr = exec(&sql, &t, Some(sid), "SELECT ACTION_STATEMENT FROM information_schema.triggers WHERE TRIGGER_NAME = 'tr_pos'").await;
    assert!(!is_tr.rows[0][0].as_str().unwrap().contains("__trigger_signal"));
    // Trigger still fires cleanly!
    let fire_err = sql
        .execute(&t, opts(Some(sid)), "INSERT INTO guarded VALUES (1, -5)", &[])
        .await
        .unwrap_err();
    assert_eq!(fire_err.mysql_errno(), 1644);
    assert_eq!(fire_err.sql_state(), "45000");

    // H1-12: Fallback `ALTER TABLE ... ADD PARTITION` without explicit bounds returns Unsupported (never MAXVALUE).
    let raw_add_err = sql
        .execute(
            &t,
            opts(Some(sid)),
            "ALTER TABLE guarded ADD PARTITION (PARTITION p_bad)",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(raw_add_err, DbError::Unsupported(_) | DbError::SyntaxError(_)),
        "must reject bound-less ADD PARTITION, got {raw_add_err:?}"
    );
}

#[tokio::test]
async fn h2_1_to_h2_6_grants_vars_charset_collation_stats_and_privileges() {
    let (_dir, sql, admin) = setup_engine().await;
    let sid = sql.sessions.open(&admin).unwrap();

    // H2-1: SHOW GRANTS FOR nonexistent user errors instead of fabricating caller's grants!
    let err_no_user = sql
        .execute(&admin, opts(Some(sid)), "SHOW GRANTS FOR 'nonexistent_user'@'localhost'", &[])
        .await
        .unwrap_err();
    assert!(
        err_no_user.to_string().contains("no such grant"),
        "expected 'no such grant' error, got {err_no_user}"
    );

    // Create an actual API key + RBAC role and inspect its real grants as admin vs non-admin.
    sql.tenants()
        .upsert_rbac_role(
            "default",
            RbacRole {
                name: "analyst_role".into(),
                grants: vec![RbacGrant {
                    database: "default".into(),
                    table: "public_*".into(),
                    privileges: vec![Privilege::Select],
                }],
            },
        )
        .await
        .unwrap();
    let (key_rec, _) = sql
        .tenants()
        .issue_api_key_scoped("default", ApiKeyRole::ReadOnly, vec!["analyst_role".into()], vec![])
        .await
        .unwrap();

    let key_grants = exec(
        &sql,
        &admin,
        Some(sid),
        &format!("SHOW GRANTS FOR '{}'@'%'", key_rec.key_id),
    )
    .await;
    assert_eq!(key_grants.rows.len(), 1);
    let g_str = key_grants.rows[0][0].as_str().unwrap();
    assert!(g_str.contains("GRANT SELECT ON `default`.`public_*`"), "{g_str}");
    assert!(!g_str.contains("ALL PRIVILEGES"), "{g_str}");

    let mut non_admin = TenantContext::default_tenant();
    non_admin.principal = "alice".into();
    non_admin.enforce_rbac = true;
    non_admin.grants = vec![RbacGrant::read_only()];
    let err_forbid = sql
        .execute(&non_admin, opts(None), "SHOW GRANTS FOR 'analyst_role'@'%'", &[])
        .await
        .unwrap_err();
    assert!(matches!(err_forbid, DbError::Forbidden(_)));

    // H2-2: Independent character_set_{client,connection,results} + Sessions::set_charset_vars + mutable session vars.
    exec(&sql, &admin, Some(sid), "SET character_set_results = 'latin1'").await;
    let cs_vars = exec(
        &sql,
        &admin,
        Some(sid),
        "SELECT @@character_set_client, @@character_set_connection, @@character_set_results",
    )
    .await;
    assert_eq!(cs_vars.rows[0][0].as_str(), Some("utf8mb4"));
    assert_eq!(cs_vars.rows[0][1].as_str(), Some("utf8mb4"));
    assert_eq!(cs_vars.rows[0][2].as_str(), Some("latin1"));

    sql.sessions
        .set_charset_vars(
            &admin,
            sid,
            Some("ascii"),
            Some("utf8mb4"),
            Some("gbk"),
            Some(Collation::MysqlBin),
        )
        .unwrap();
    let v_client = exec(&sql, &admin, Some(sid), "SHOW VARIABLES LIKE 'character_set_client'").await;
    let v_conn = exec(&sql, &admin, Some(sid), "SHOW VARIABLES LIKE 'character_set_connection'").await;
    let v_res = exec(&sql, &admin, Some(sid), "SHOW VARIABLES LIKE 'character_set_results'").await;
    let v_coll = exec(&sql, &admin, Some(sid), "SHOW VARIABLES LIKE 'collation_connection'").await;
    assert_eq!(v_client.rows[0][1].as_str(), Some("ascii"));
    assert_eq!(v_conn.rows[0][1].as_str(), Some("utf8mb4"));
    assert_eq!(v_res.rows[0][1].as_str(), Some("gbk"));
    assert_eq!(v_coll.rows[0][1].as_str(), Some("utf8mb4_bin"));

    // Mutable session variables reflect in SHOW VARIABLES.
    exec(
        &sql,
        &admin,
        Some(sid),
        "SET autocommit = 0, transaction_read_only = 1, max_execution_time = 2500, \
         information_schema_stats_expiry = 120, lc_time_names = 'de_DE', \
         wait_timeout = 1234, interactive_timeout = 4321, net_read_timeout = 15, net_write_timeout = 45",
    )
    .await;
    for (k, expected) in [
        ("autocommit", "OFF"),
        ("transaction_read_only", "ON"),
        ("max_execution_time", "2500"),
        ("information_schema_stats_expiry", "120"),
        ("lc_time_names", "de_DE"),
        ("wait_timeout", "1234"),
        ("interactive_timeout", "4321"),
        ("net_read_timeout", "15"),
        ("net_write_timeout", "45"),
    ] {
        let out = exec(&sql, &admin, Some(sid), &format!("SHOW VARIABLES LIKE '{k}'")).await;
        assert_eq!(out.rows[0][1].as_str(), Some(expected), "SHOW VARIABLES {k}");
    }

    // H2-3: Unified default collation `utf8mb4_general_ci` everywhere.
    exec(&sql, &admin, Some(sid), "SET NAMES DEFAULT").await;
    assert_eq!(
        exec(&sql, &admin, Some(sid), "SHOW VARIABLES LIKE 'collation_connection'").await.rows[0][1].as_str(),
        Some("utf8mb4_general_ci")
    );
    let sc = exec(&sql, &admin, Some(sid), "SHOW CHARSET WHERE Charset = 'utf8mb4'").await;
    assert_eq!(sc.rows[0][2].as_str(), Some("utf8mb4_general_ci"));

    // H2-5 & H2-6: Unified real DATA_LENGTH between I_S.TABLES, I_S.PARTITIONS, and SHOW TABLE STATUS;
    // views exposed in I_S.COLUMNS; real RBAC PRIVILEGES for read-only users!
    exec(&sql, &admin, Some(sid), "CREATE TABLE big_rows (id INT PRIMARY KEY, payload TEXT)").await;
    let payload = "x".repeat(4000);
    exec(&sql, &admin, Some(sid), &format!("INSERT INTO big_rows VALUES (1, '{payload}'), (2, '{payload}')")).await;
    exec(&sql, &admin, Some(sid), "CREATE VIEW v_big AS SELECT id, payload FROM big_rows").await;

    let sts = exec(&sql, &admin, Some(sid), "SHOW TABLE STATUS LIKE 'big_rows'").await;
    let is_t = exec(
        &sql,
        &admin,
        Some(sid),
        "SELECT TABLE_ROWS, DATA_LENGTH, AVG_ROW_LENGTH FROM information_schema.tables WHERE TABLE_NAME = 'big_rows'",
    )
    .await;
    let is_p = exec(
        &sql,
        &admin,
        Some(sid),
        "SELECT TABLE_ROWS, DATA_LENGTH FROM information_schema.partitions WHERE TABLE_NAME = 'big_rows'",
    )
    .await;
    // SHOW TABLE STATUS: Rows=col 4, Avg_row_length=col 5, Data_length=col 6
    assert_eq!(is_t.rows[0][0], sts.rows[0][4]);
    assert_eq!(is_t.rows[0][1], sts.rows[0][6]);
    assert_eq!(is_t.rows[0][2], sts.rows[0][5]);
    assert_eq!(is_p.rows[0][0], sts.rows[0][4]);
    assert_eq!(is_p.rows[0][1], sts.rows[0][6]);
    assert!(is_t.rows[0][1].as_i64().unwrap() > 1000, "must report real bytes, not rows*128");

    // Views appear in INFORMATION_SCHEMA.COLUMNS.
    let v_is_cols = exec(
        &sql,
        &admin,
        Some(sid),
        "SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.columns WHERE TABLE_NAME = 'v_big' ORDER BY ORDINAL_POSITION",
    )
    .await;
    assert_eq!(v_is_cols.rows.len(), 2);
    assert_eq!(v_is_cols.rows[0][0].as_str(), Some("id"));
    assert_eq!(v_is_cols.rows[0][1].as_str(), Some("int"));
    assert_eq!(v_is_cols.rows[1][0].as_str(), Some("payload"));

    // Read-only user sees "select" (NOT "select,insert,update,references") in I_S.COLUMNS & SHOW FULL COLUMNS!
    let mut ro = TenantContext::default_tenant();
    ro.role = ApiKeyRole::ReadOnly;
    ro.principal = "ro_user".into();
    let ro_is = exec(
        &sql,
        &ro,
        None,
        "SELECT PRIVILEGES FROM information_schema.columns WHERE TABLE_NAME = 'big_rows' LIMIT 1",
    )
    .await;
    assert_eq!(ro_is.rows[0][0].as_str(), Some("select"));
    let ro_full = exec(&sql, &ro, None, "SHOW FULL COLUMNS FROM big_rows").await;
    assert_eq!(ro_full.rows[0][7].as_str(), Some("select"));
}

#[tokio::test]
async fn h1_11_h3_2_h3_5_h4_1_h4_2_h12_session_engine_expr_fixes() {
    let (_dir, sql, t) = setup_engine().await;
    let sid = sql.sessions.open(&t).unwrap();

    // H4-1: DEFAULT_SQL_MODE constant + SET sql_mode = DEFAULT restores DEFAULT_SQL_MODE (not "").
    assert_eq!(DEFAULT_SQL_MODE, "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION");
    exec(&sql, &t, Some(sid), "SET sql_mode = ''").await;
    assert_eq!(
        exec(&sql, &t, Some(sid), "SHOW VARIABLES LIKE 'sql_mode'").await.rows[0][1].as_str(),
        Some("")
    );
    exec(&sql, &t, Some(sid), "SET sql_mode = DEFAULT").await;
    assert_eq!(
        exec(&sql, &t, Some(sid), "SHOW VARIABLES LIKE 'sql_mode'").await.rows[0][1].as_str(),
        Some(DEFAULT_SQL_MODE)
    );
    sql.sessions.set_mode(&t, sid, "ANSI").unwrap();
    assert_eq!(
        exec(&sql, &t, Some(sid), "SHOW VARIABLES LIKE 'sql_mode'").await.rows[0][1].as_str(),
        Some("ANSI")
    );

    // H3-2: RAND(seed) under PREPARE/EXECUTE produces identical sequences across back-to-back calls.
    exec(&sql, &t, Some(sid), "CREATE TABLE r_tbl (id INT PRIMARY KEY)").await;
    exec(&sql, &t, Some(sid), "INSERT INTO r_tbl VALUES (1), (2), (3)").await;
    exec(&sql, &t, Some(sid), "PREPARE p_rand FROM 'SELECT id, RAND(42) FROM r_tbl ORDER BY id'").await;
    let r1 = exec(&sql, &t, Some(sid), "EXECUTE p_rand").await.rows;
    let r2 = exec(&sql, &t, Some(sid), "EXECUTE p_rand").await.rows;
    assert_eq!(r1, r2, "back-to-back EXECUTE RAND(42) must not collide");
    assert_ne!(r1[0][1], r1[1][1]);
    assert_ne!(r1[1][1], r1[2][1]);

    // H3-5: Distinguish USER() (<user>@<client_host>) from CURRENT_USER() (<principal>@%).
    sql.sessions.set_client_host(&t, sid, Some("10.0.0.5".into())).unwrap();
    let u_row = exec(&sql, &t, Some(sid), "SELECT USER(), CURRENT_USER()").await.rows;
    assert_eq!(u_row[0][0].as_str(), Some("default@10.0.0.5"));
    assert_eq!(u_row[0][1].as_str(), Some("default@%"));

    // H1-11: Bit literals > 64 chars with leading zeros succeed; > 64 significant bits fail.
    let bit_ok = exec(
        &sql,
        &t,
        Some(sid),
        "SELECT b'00000000000000000000000000000000000000000000000000000000000000001'",
    )
    .await;
    assert_eq!(bit_ok.rows[0][0], Datum::UInt64(1));
    let bit_bad = sql
        .execute(
            &t,
            opts(Some(sid)),
            "SELECT b'10000000000000000000000000000000000000000000000000000000000000000'",
            &[],
        )
        .await;
    assert!(bit_bad.is_err());

    // H4-2: Configurable negative-timeout upper bound & async GET_LOCK wait without blocking sleep.
    sql.sessions.set_max_get_lock_wait_secs(7200);
    assert_eq!(sql.sessions.max_get_lock_wait_secs(), 7200);
    let sid2 = sql.sessions.open(&t).unwrap();
    assert_eq!(
        exec(&sql, &t, Some(sid), "SELECT GET_LOCK('waveb_lk', 1)").await.rows[0][0],
        Datum::Int64(1)
    );
    // Async timeout works cleanly via Notify without blocking worker thread.
    assert_eq!(
        exec(&sql, &t, Some(sid2), "SELECT GET_LOCK('waveb_lk', 0.05)").await.rows[0][0],
        Datum::Int64(0)
    );
    exec(&sql, &t, Some(sid), "SELECT RELEASE_LOCK('waveb_lk')").await;

    // H12: Structured DbError::SessionExpired & DbError::UnknownThreadId!
    let bogus_sid = uuid::Uuid::new_v4();
    let exp_err = sql
        .execute(&t, opts(Some(bogus_sid)), "SELECT 1", &[])
        .await
        .unwrap_err();
    assert!(
        matches!(exp_err, DbError::SessionExpired(_)),
        "expected DbError::SessionExpired, got {exp_err:?}"
    );
    assert_eq!(exp_err.error_kind(), "session_expired");
    assert_eq!(exp_err.http_status(), 410);

    let kill_err = sql
        .execute(&t, opts(Some(sid)), "KILL 999999", &[])
        .await
        .unwrap_err();
    assert!(
        matches!(kill_err, DbError::UnknownThreadId(999999)),
        "expected DbError::UnknownThreadId(999999), got {kill_err:?}"
    );
    assert_eq!(kill_err.mysql_errno(), 1094);
    assert_eq!(kill_err.error_kind(), "unknown_thread_id");

    let kill_q_err = sql
        .execute(&t, opts(Some(sid)), "KILL QUERY 888888", &[])
        .await
        .unwrap_err();
    assert!(
        matches!(kill_q_err, DbError::UnknownThreadId(888888)),
        "expected DbError::UnknownThreadId(888888), got {kill_q_err:?}"
    );
    assert_eq!(kill_q_err.mysql_errno(), 1094);
}
