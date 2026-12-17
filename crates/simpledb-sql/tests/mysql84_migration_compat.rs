//! Comprehensive MySQL 8.4 Business-Migration Compatibility Test Suite (P0 + P1 + P2).
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, IsolationLevel, TenantContext};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;
use std::sync::Arc;

async fn setup_engine() -> (tempfile::TempDir, Arc<SqlEngine>, TenantContext) {
    let tmp = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() },
        group_commit_interval_ms: 2,
        ..Default::default()
    };
    let engine = PrimaryStorage::open(scfg).await.unwrap();
    let tenants = TenantRegistry::new(engine.clone());
    tenants.bootstrap().await.unwrap();
    let (_, key) = tenants.create_tenant("m84".into(), None).await.unwrap();
    let tenant = tenants.authenticate("m84", Some(&key), true).await.unwrap();
    let catalog = CatalogManager::new(engine.clone());
    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone());
    let sql = SqlEngine::new(engine, txn_mgr, catalog, tenants, 8192, 500);
    (tmp, sql, tenant)
}

async fn exec(sql: &SqlEngine, tenant: &TenantContext, q: &str) -> simpledb_sql::ExecutionOutput {
    sql.execute(tenant, QueryRequestOpts::default(), q, &[])
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {q}\nerr: {e}"))
}

async fn exec_sess(sql: &SqlEngine, tenant: &TenantContext, sid: uuid::Uuid, q: &str) -> simpledb_sql::ExecutionOutput {
    let opts = QueryRequestOpts { session_id: Some(sid), ..Default::default() };
    sql.execute(tenant, opts, q, &[])
        .await
        .unwrap_or_else(|e| panic!("Session SQL failed: {q}\nerr: {e}"))
}

// =========================================================================
// P0: Temporal Comparisons, UNSIGNED AUTO_INCREMENT, NOWAIT/SKIP LOCKED/OF,
//     INSERT SET, UPDATE/DELETE IGNORE, NTH_VALUE, Explicit Rejections
// =========================================================================
#[tokio::test]
async fn p0_temporal_comparisons_and_index_pushdown() {
    let (_tmp, sql, t) = setup_engine().await;
    exec(&sql, &t, "CREATE TABLE events (id INT PRIMARY KEY, d DATE, ts DATETIME, KEY idx_d (d), KEY idx_ts (ts))").await;
    exec(
        &sql,
        &t,
        "INSERT INTO events VALUES (1, '2025-01-01', '2025-01-01 10:00:00'), (2, '2025-06-15', '2025-06-15 12:30:00'), (3, '2025-12-31', '2025-12-31 23:59:59')",
    )
    .await;

    // String literal comparisons on DATE and DATETIME
    let r = exec(&sql, &t, "SELECT id FROM events WHERE d >= '2025-06-01' AND d < '2025-12-31' ORDER BY id").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(2)]]);
    let r = exec(&sql, &t, "SELECT id FROM events WHERE d IN ('2025-01-01', '2025-12-31') ORDER BY id").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(3)]]);
    let r = exec(&sql, &t, "SELECT id FROM events WHERE ts BETWEEN '2025-06-15 00:00:00' AND '2025-06-15 23:59:59'").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(2)]]);
    // Cross-temporal DATE vs DATETIME comparison
    let r = exec(&sql, &t, "SELECT id FROM events WHERE ts > d ORDER BY id").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)], vec![Datum::Int64(3)]]);
    // Verify index pushdown on DATE string literal
    let exp = exec(&sql, &t, "EXPLAIN SELECT id FROM events WHERE d = '2025-06-15'").await;
    assert_eq!(exp.rows[0][5], Datum::String("idx_d".into()));
}

#[tokio::test]
async fn p0_unsigned_auto_increment_insert_set_and_ignore() {
    let (_tmp, sql, t) = setup_engine().await;
    exec(&sql, &t, "CREATE TABLE u_tiny (id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, v VARCHAR(32) UNIQUE)").await;
    exec(&sql, &t, "CREATE TABLE u_small (id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, v INT)").await;
    exec(&sql, &t, "CREATE TABLE u_int (id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY, v INT CHECK (v > 0))").await;

    // INSERT ... SET
    let o1 = exec(&sql, &t, "INSERT INTO u_tiny SET v = 'alpha'").await;
    assert_eq!(o1.last_insert_id, Some(1));
    let o2 = exec(&sql, &t, "INSERT INTO u_tiny SET v = 'beta'").await;
    assert_eq!(o2.last_insert_id, Some(2));
    exec(&sql, &t, "INSERT INTO u_small SET v = 10").await;
    exec(&sql, &t, "INSERT INTO u_int SET v = 100").await;
    exec(&sql, &t, "INSERT INTO u_int SET v = 200").await;

    // UPDATE IGNORE skips duplicate unique & CHECK violations while updating valid rows
    let u = exec(&sql, &t, "UPDATE IGNORE u_tiny SET v = 'alpha' ORDER BY id").await;
    assert_eq!(u.rows_affected, 1); // id=1 stays 'alpha', id=2 conflicts and is skipped!
    let r = exec(&sql, &t, "SELECT id, v FROM u_tiny ORDER BY id").await;
    assert_eq!(r.rows, vec![
        vec![Datum::UInt64(1), Datum::String("alpha".into())],
        vec![Datum::UInt64(2), Datum::String("beta".into())],
    ]);

    let u2 = exec(&sql, &t, "UPDATE IGNORE u_int SET v = v - 150").await;
    assert_eq!(u2.rows_affected, 1); // 100-150=-50 violates CHECK -> skipped; 200-150=50 -> updated!
    let r2 = exec(&sql, &t, "SELECT id, v FROM u_int ORDER BY id").await;
    assert_eq!(r2.rows, vec![
        vec![Datum::UInt64(1), Datum::Int64(100)],
        vec![Datum::UInt64(2), Datum::Int64(50)],
    ]);

    // DELETE IGNORE skips FK-referenced parent rows
    exec(&sql, &t, "CREATE TABLE p_ign (id INT PRIMARY KEY)").await;
    exec(&sql, &t, "CREATE TABLE c_ign (id INT PRIMARY KEY, pid INT REFERENCES p_ign(id))").await;
    exec(&sql, &t, "INSERT INTO p_ign VALUES (1), (2)").await;
    exec(&sql, &t, "INSERT INTO c_ign VALUES (10, 1)").await;
    let d = exec(&sql, &t, "DELETE IGNORE FROM p_ign").await;
    assert_eq!(d.rows_affected, 1);
    let r3 = exec(&sql, &t, "SELECT id FROM p_ign").await;
    assert_eq!(r3.rows, vec![vec![Datum::Int64(1)]]);
}

#[tokio::test]
async fn p0_for_update_nowait_skip_locked_of_and_rejections() {
    let (_tmp, sql, t) = setup_engine().await;
    exec(&sql, &t, "CREATE TABLE jobs (id INT PRIMARY KEY, state VARCHAR(16))").await;
    exec(&sql, &t, "INSERT INTO jobs VALUES (1, 'queued'), (2, 'queued'), (3, 'queued')").await;
    exec(&sql, &t, "CREATE TABLE job_meta (id INT PRIMARY KEY, tag VARCHAR(16))").await;
    exec(&sql, &t, "INSERT INTO job_meta VALUES (2, 'fast'), (3, 'slow')").await;

    let (tx1, _) = sql.txn_manager().begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    let (tx2, _) = sql.txn_manager().begin(&t, IsolationLevel::RepeatableRead, false).unwrap();

    // tx1 locks row 1 exclusively
    let r1 = sql.execute(&t, QueryRequestOpts { tx_id: Some(tx1.tx_id), ..Default::default() }, "SELECT id FROM jobs WHERE id = 1 FOR UPDATE", &[]).await.unwrap();
    assert_eq!(r1.rows, vec![vec![Datum::Int64(1)]]);

    // tx2 FOR UPDATE NOWAIT on row 1 must fail immediately with LockNoWait (errno 3572)
    let err = sql.execute(&t, QueryRequestOpts { tx_id: Some(tx2.tx_id), ..Default::default() }, "SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT", &[]).await.unwrap_err();
    assert!(matches!(err, DbError::LockNoWait), "expected LockNoWait, got {err:?}");
    assert_eq!(err.mysql_errno(), 3572);

    // tx2 FOR UPDATE SKIP LOCKED skips row 1 and returns row 2!
    let r2 = sql.execute(&t, QueryRequestOpts { tx_id: Some(tx2.tx_id), ..Default::default() }, "SELECT id FROM jobs ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED", &[]).await.unwrap();
    assert_eq!(r2.rows, vec![vec![Datum::Int64(2)]]);

    // FOR UPDATE OF tbl in join
    let r3 = sql.execute(
        &t,
        QueryRequestOpts { tx_id: Some(tx2.tx_id), ..Default::default() },
        "SELECT j.id, m.tag FROM jobs j JOIN job_meta m ON j.id = m.id WHERE j.id = 3 FOR UPDATE OF j NOWAIT",
        &[],
    ).await.unwrap();
    assert_eq!(r3.rows, vec![vec![Datum::Int64(3), Datum::String("slow".into())]]);

    sql.txn_manager().rollback(t.tenant_id, tx1.tx_id).await.unwrap();
    sql.txn_manager().rollback(t.tenant_id, tx2.tx_id).await.unwrap();

    // NTH_VALUE window function
    let nw = exec(&sql, &t, "SELECT id, NTH_VALUE(id, 2) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM jobs ORDER BY id").await;
    assert_eq!(nw.rows, vec![
        vec![Datum::Int64(1), Datum::Int64(2)],
        vec![Datum::Int64(2), Datum::Int64(2)],
        vec![Datum::Int64(3), Datum::Int64(2)],
    ]);

    // Explicit rejections for SELECT ... INTO and single-cell PARTITION BY
    let e_into = sql.execute(&t, QueryRequestOpts::default(), "SELECT id INTO OUTFILE '/tmp/x' FROM jobs", &[]).await;
    assert!(e_into.is_err());
    let e_part = sql.execute(&t, QueryRequestOpts::default(), "CREATE TABLE bad_p (id INT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 2", &[]).await;
    assert!(e_part.is_err());
}

// =========================================================================
// P1: Operators, Functions, INTERVAL, JOIN USING, Row Alias, DDL, Types, I_S
// =========================================================================
#[tokio::test]
async fn p1_operators_functions_interval_and_div_by_zero_mode() {
    let (_tmp, sql, t) = setup_engine().await;
    let r = exec(
        &sql,
        &t,
        "SELECT !0, !1, (NULL IS NOT TRUE), (NULL IS UNKNOWN), (10 MOD 3), POSITION('bc' IN 'abcd'), b'1010', ((1, 2) < (1, 5)), ((1, NULL) <=> (1, NULL))",
    )
    .await;
    assert_eq!(r.rows[0], vec![
        Datum::Bool(true),
        Datum::Bool(false),
        Datum::Bool(true),
        Datum::Bool(true),
        Datum::Int64(1),
        Datum::Int64(2),
        Datum::UInt64(10),
        Datum::Bool(true),
        Datum::Bool(true),
    ]);

    // INTERVAL & Date/Time functions
    let r = exec(
        &sql,
        &t,
        "SELECT DATE_ADD('2025-01-31', INTERVAL 1 MONTH), DATE_SUB('2025-03-01', INTERVAL 1 DAY), \
                EXTRACT(YEAR FROM DATE '2025-07-04'), DATEDIFF('2025-01-10', '2025-01-01'), \
                TIMESTAMPDIFF(HOUR, '2025-01-01 00:00:00', '2025-01-02 06:00:00'), \
                DATE_FORMAT('2025-07-04 09:05:03', '%Y/%m/%d %H:%i:%s'), \
                LAST_DAY('2024-02-10'), TIME_TO_SEC('01:02:03'), SEC_TO_TIME(3723)",
    )
    .await;
    assert_eq!(r.rows[0][0].to_string_lossy().unwrap(), "2025-02-28");
    assert_eq!(r.rows[0][1].to_string_lossy().unwrap(), "2025-02-28");
    assert_eq!(r.rows[0][2], Datum::Int64(2025));
    assert_eq!(r.rows[0][3], Datum::Int64(9));
    assert_eq!(r.rows[0][4], Datum::Int64(30));
    assert_eq!(r.rows[0][5], Datum::String("2025/07/04 09:05:03".into()));
    assert_eq!(r.rows[0][6].to_string_lossy().unwrap(), "2024-02-29");
    assert_eq!(r.rows[0][7], Datum::Int64(3723));
    assert_eq!(r.rows[0][8], Datum::String("01:02:03".into()));

    // String, Regexp, Math, Hash, Context functions
    let r = exec(
        &sql,
        &t,
        "SELECT REPLACE('foo bar foo', 'foo', 'baz'), LEFT('abcdef', 3), RIGHT('abcdef', 2), \
                LPAD('7', 3, '0'), SUBSTRING_INDEX('a.b.c', '.', 2), REVERSE('abc'), \
                FIND_IN_SET('b', 'a,b,c'), FIELD('b', 'a', 'b', 'c'), ELT(2, 'x', 'y', 'z'), \
                TO_BASE64('hello'), FROM_BASE64('aGVsbG8='), \
                REGEXP_LIKE('abc123', '^[a-z]+[0-9]+$'), REGEXP_REPLACE('a1b2', '[0-9]', 'X'), \
                REGEXP_SUBSTR('id=42;', '[0-9]+'), REGEXP_INSTR('abc123', '[0-9]+')",
    )
    .await;
    assert_eq!(r.rows[0][0], Datum::String("baz bar baz".into()));
    assert_eq!(r.rows[0][1], Datum::String("abc".into()));
    assert_eq!(r.rows[0][2], Datum::String("ef".into()));
    assert_eq!(r.rows[0][3], Datum::String("007".into()));
    assert_eq!(r.rows[0][4], Datum::String("a.b".into()));
    assert_eq!(r.rows[0][5], Datum::String("cba".into()));
    assert_eq!(r.rows[0][6], Datum::Int64(2));
    assert_eq!(r.rows[0][7], Datum::Int64(2));
    assert_eq!(r.rows[0][8], Datum::String("y".into()));
    assert_eq!(r.rows[0][9], Datum::String("aGVsbG8=".into()));
    assert_eq!(r.rows[0][10], Datum::Bytes(bytes::Bytes::from_static(b"hello")));
    assert_eq!(r.rows[0][11], Datum::Bool(true));
    assert_eq!(r.rows[0][12], Datum::String("aXbX".into()));
    assert_eq!(r.rows[0][13], Datum::String("42".into()));
    assert_eq!(r.rows[0][14], Datum::Int64(4));

    let r = exec(
        &sql,
        &t,
        "SELECT MD5('hello'), SHA1('hello'), SHA2('hello', 256), CRC32('hello'), POW(2, 10), SQRT(81), TRUNCATE(12.3456, 2), DATABASE(), LENGTH(UUID())",
    )
    .await;
    assert_eq!(r.rows[0][0], Datum::String("5d41402abc4b2a76b9719d911017c592".into()));
    assert_eq!(r.rows[0][1], Datum::String("aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d".into()));
    assert_eq!(r.rows[0][2], Datum::String("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824".into()));
    assert_eq!(r.rows[0][3], Datum::UInt64(907060870));
    assert_eq!(r.rows[0][4], Datum::Float64(1024.0));
    assert_eq!(r.rows[0][5], Datum::Float64(9.0));
    assert_eq!(r.rows[0][7], Datum::String("default".into()));
    assert_eq!(r.rows[0][8], Datum::Int64(36));

    // DIV_BY_ZERO_NULL session mode
    let sid = sql.sessions.open(&t).unwrap();
    let e_def = sql.execute(&t, QueryRequestOpts { session_id: Some(sid), ..Default::default() }, "SELECT 1 / 0", &[]).await;
    assert!(matches!(e_def, Err(DbError::DivisionByZero)));
    exec_sess(&sql, &t, sid, "SET sql_mode = 'STRICT_TRANS_TABLES,DIV_BY_ZERO_NULL'").await;
    let r_null = exec_sess(&sql, &t, sid, "SELECT 1 / 0, 10 DIV 0").await;
    assert_eq!(r_null.rows, vec![vec![Datum::Null, Datum::Null]]);
    sql.sessions.close(&t, sid).unwrap();
}

#[tokio::test]
async fn p1_join_using_nested_join_upsert_alias_show_where_and_ddl() {
    let (_tmp, sql, t) = setup_engine().await;
    // MySQL 8.4 ON DUPLICATE KEY UPDATE AS new row alias
    exec(&sql, &t, "CREATE TABLE kv (k INT PRIMARY KEY, v INT) COMMENT='kv table'").await;
    exec(&sql, &t, "INSERT INTO kv VALUES (1, 10)").await;
    exec(&sql, &t, "INSERT INTO kv VALUES (1, 25), (2, 5) AS new_row ON DUPLICATE KEY UPDATE v = kv.v + new_row.v").await;
    let r = exec(&sql, &t, "SELECT k, v FROM kv ORDER BY k").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(1), Datum::Int64(35)], vec![Datum::Int64(2), Datum::Int64(5)]]);

    // Column aliases in AS new (c1, c2)
    exec(&sql, &t, "INSERT INTO kv VALUES (2, 7) AS nr (ck, cv) ON DUPLICATE KEY UPDATE v = nr.cv * 2").await;
    let r = exec(&sql, &t, "SELECT v FROM kv WHERE k = 2").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(14)]]);

    // JOIN ... USING + nested join
    exec(&sql, &t, "CREATE TABLE a (id INT PRIMARY KEY, av VARCHAR(16))").await;
    exec(&sql, &t, "CREATE TABLE b (id INT PRIMARY KEY, bv VARCHAR(16))").await;
    exec(&sql, &t, "CREATE TABLE c (id INT PRIMARY KEY, cv VARCHAR(16))").await;
    exec(&sql, &t, "INSERT INTO a VALUES (1, 'a1'), (2, 'a2')").await;
    exec(&sql, &t, "INSERT INTO b VALUES (1, 'b1'), (3, 'b3')").await;
    exec(&sql, &t, "INSERT INTO c VALUES (1, 'c1')").await;
    let r = exec(&sql, &t, "SELECT id, av, bv FROM a LEFT JOIN b USING (id) ORDER BY id").await;
    assert_eq!(r.rows, vec![
        vec![Datum::Int64(1), Datum::String("a1".into()), Datum::String("b1".into())],
        vec![Datum::Int64(2), Datum::String("a2".into()), Datum::Null],
    ]);
    let r = exec(&sql, &t, "SELECT a.id, a.av, c.cv FROM a JOIN (b JOIN c ON b.id = c.id) ON a.id = b.id").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(1), Datum::String("a1".into()), Datum::String("c1".into())]]);

    // SHOW ... WHERE
    let st = exec(&sql, &t, "SHOW TABLES WHERE Tables_in_default = 'kv'").await;
    assert_eq!(st.rows.len(), 1);
    let sc = exec(&sql, &t, "SHOW COLLATION WHERE Collation = 'utf8mb4_0900_ai_ci'").await;
    assert_eq!(sc.rows.len(), 1);

    // TIME, YEAR, BIT types + CREATE TABLE LIKE / CTAS + prefix/DESC index + ALTER TABLE
    exec(
        &sql,
        &t,
        "CREATE TABLE typed (id INT PRIMARY KEY, t TIME, y YEAR, b BIT(8), tag VARCHAR(64) COMMENT 'tag col', \
         INDEX idx_pfx (tag(4)), INDEX idx_desc (y ASC, id DESC), CONSTRAINT chk_y CHECK (y >= 2000)) COMMENT='typed tbl'",
    )
    .await;
    exec(&sql, &t, "INSERT INTO typed VALUES (1, '09:30:15', 2025, b'00001111', 'hello_world'), (2, '14:00:00', 2025, b'00000011', 'hello_there')").await;
    let r = exec(&sql, &t, "SELECT id, t, y, b FROM typed WHERE tag = 'hello_world'").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(1), Datum::String("09:30:15".into()), Datum::Int64(2025), Datum::UInt64(15)]]);

    // DESC index order satisfaction
    let r = exec(&sql, &t, "SELECT id FROM typed ORDER BY y ASC, id DESC").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(2)], vec![Datum::Int64(1)]]);

    // CREATE TABLE LIKE & CTAS
    exec(&sql, &t, "CREATE TABLE typed_like LIKE typed").await;
    let dl = exec(&sql, &t, "SHOW CREATE TABLE typed_like").await;
    let ddl_str = dl.rows[0][1].to_string_lossy().unwrap();
    assert!(ddl_str.contains("COMMENT 'tag col'") && ddl_str.contains("`tag`(4)") && ddl_str.contains("DESC"), "ddl: {ddl_str}");

    exec(&sql, &t, "CREATE TABLE kv_copy AS SELECT k, v * 2 AS v2 FROM kv ORDER BY k").await;
    let r = exec(&sql, &t, "SELECT k, v2 FROM kv_copy ORDER BY k").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(1), Datum::Int64(70)], vec![Datum::Int64(2), Datum::Int64(28)]]);

    // INFORMATION_SCHEMA extended metadata & CHECK_CONSTRAINTS
    let is_t = exec(&sql, &t, "SELECT TABLE_COMMENT FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'typed'").await;
    assert_eq!(is_t.rows, vec![vec![Datum::String("typed tbl".into())]]);
    let is_c = exec(&sql, &t, "SELECT COLUMN_COMMENT, CHARACTER_MAXIMUM_LENGTH FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'typed' AND COLUMN_NAME = 'tag'").await;
    assert_eq!(is_c.rows, vec![vec![Datum::String("tag col".into()), Datum::Int64(64)]]);
    let is_s = exec(&sql, &t, "SELECT SUB_PART FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_NAME = 'typed' AND INDEX_NAME = 'idx_pfx'").await;
    assert_eq!(is_s.rows, vec![vec![Datum::Int64(4)]]);
    let is_ck = exec(&sql, &t, "SELECT CONSTRAINT_NAME FROM INFORMATION_SCHEMA.CHECK_CONSTRAINTS WHERE CONSTRAINT_NAME = 'chk_y'").await;
    assert_eq!(is_ck.rows.len(), 2); // copied to typed_like via CREATE TABLE ... LIKE!

    // ALTER TABLE DROP CHECK / ADD PRIMARY KEY / DROP PRIMARY KEY
    exec(&sql, &t, "ALTER TABLE typed DROP CHECK chk_y").await;
    exec(&sql, &t, "CREATE TABLE no_pk (a INT, b INT)").await;
    exec(&sql, &t, "INSERT INTO no_pk VALUES (1, 10), (2, 20)").await;
    exec(&sql, &t, "ALTER TABLE no_pk ADD PRIMARY KEY (a)").await;
    assert!(sql.execute(&t, QueryRequestOpts::default(), "INSERT INTO no_pk VALUES (1, 99)", &[]).await.is_err());
    exec(&sql, &t, "ALTER TABLE no_pk DROP PRIMARY KEY").await;
    exec(&sql, &t, "INSERT INTO no_pk VALUES (1, 99)").await;
    let r = exec(&sql, &t, "SELECT COUNT(*) FROM no_pk").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(3)]]);
}

// =========================================================================
// P2: JSON Path last/**, Aggregates, ROLLUP, Windows, ANY/ALL, CTE-DML,
//     EXPLAIN ANALYZE/TREE, Session Temporary Tables
// =========================================================================
#[tokio::test]
async fn p2_json_aggregates_rollup_windows_quantifiers_cte_dml_explain_and_temp_tables() {
    let (_tmp, sql, t) = setup_engine().await;

    // 1. JSON path [last], [last - 1], **, JSON_MERGE_PRESERVE, JSON_PRETTY, JSON_VALUE
    let r = exec(
        &sql,
        &t,
        r#"SELECT JSON_EXTRACT('[10, 20, 30]', '$[last]'),
                  JSON_EXTRACT('[10, 20, 30]', '$[last - 1]'),
                  JSON_EXTRACT('{"a":{"x":1},"b":[{"x":2}]}', '$**.x'),
                  JSON_VALUE('{"u":{"age":33}}', '$.u.age' RETURNING SIGNED),
                  JSON_MERGE_PRESERVE('{"a":[1]}', '{"a":[2],"b":3}'),
                  LENGTH(JSON_PRETTY('{"a":1}')) > 7"#,
    )
    .await;
    assert_eq!(r.rows[0][0].to_string_lossy().unwrap(), "30");
    assert_eq!(r.rows[0][1].to_string_lossy().unwrap(), "20");
    assert_eq!(r.rows[0][2].to_string_lossy().unwrap(), "[1,2]");
    assert_eq!(r.rows[0][3], Datum::Int64(33));
    assert_eq!(r.rows[0][4].to_string_lossy().unwrap(), r#"{"a":[1,2],"b":3}"#);
    assert_eq!(r.rows[0][5], Datum::Bool(true));

    // 2. Aggregates (GROUP_CONCAT, JSON_OBJECTAGG, ANY_VALUE, STDDEV/VARIANCE) + WITH ROLLUP + GROUPING
    exec(&sql, &t, "CREATE TABLE sales (id INT PRIMARY KEY, dept VARCHAR(16), city VARCHAR(16), amt INT)").await;
    exec(
        &sql,
        &t,
        "INSERT INTO sales VALUES (1,'eng','nyc',10), (2,'eng','nyc',20), (3,'eng','sf',30), (4,'ops','sf',40)",
    )
    .await;
    let r = exec(
        &sql,
        &t,
        "SELECT dept, GROUP_CONCAT(DISTINCT city ORDER BY city DESC SEPARATOR '|'), JSON_OBJECTAGG(id, amt), ANY_VALUE(city), VAR_POP(amt), STDDEV_SAMP(amt) \
         FROM sales GROUP BY dept ORDER BY dept",
    )
    .await;
    assert_eq!(r.rows[0][0], Datum::String("eng".into()));
    assert_eq!(r.rows[0][1], Datum::String("sf|nyc".into()));
    assert_eq!(r.rows[0][2].to_string_lossy().unwrap(), r#"{"1":10,"2":20,"3":30}"#);
    assert!((r.rows[0][4].as_f64().unwrap() - 66.66666666666667).abs() < 1e-6);
    assert!((r.rows[0][5].as_f64().unwrap() - 10.0).abs() < 1e-6);
    assert_eq!(r.rows[1][5], Datum::Null); // single-row sample stddev is NULL

    let ru = exec(
        &sql,
        &t,
        "SELECT dept, city, SUM(amt), GROUPING(dept, city) FROM sales GROUP BY dept, city WITH ROLLUP",
    )
    .await;
    assert_eq!(ru.rows, vec![
        vec![Datum::String("eng".into()), Datum::String("nyc".into()), Datum::Decimal(30.into()), Datum::Int64(0)],
        vec![Datum::String("eng".into()), Datum::String("sf".into()), Datum::Decimal(30.into()), Datum::Int64(0)],
        vec![Datum::String("eng".into()), Datum::Null, Datum::Decimal(60.into()), Datum::Int64(1)],
        vec![Datum::String("ops".into()), Datum::String("sf".into()), Datum::Decimal(40.into()), Datum::Int64(0)],
        vec![Datum::String("ops".into()), Datum::Null, Datum::Decimal(40.into()), Datum::Int64(1)],
        vec![Datum::Null, Datum::Null, Datum::Decimal(100.into()), Datum::Int64(3)],
    ]);

    // 3. PERCENT_RANK, CUME_DIST, Named WINDOW + Inheritance
    let rw = exec(
        &sql,
        &t,
        "SELECT id, PERCENT_RANK() OVER w, CUME_DIST() OVER w, SUM(amt) OVER (w ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
         FROM sales WINDOW w AS (ORDER BY amt) ORDER BY id",
    )
    .await;
    assert_eq!(rw.rows.len(), 4);
    assert!((rw.rows[0][1].as_f64().unwrap() - 0.0).abs() < 1e-9);
    assert!((rw.rows[0][2].as_f64().unwrap() - 0.25).abs() < 1e-9);
    assert!((rw.rows[3][1].as_f64().unwrap() - 1.0).abs() < 1e-9);
    assert!((rw.rows[3][2].as_f64().unwrap() - 1.0).abs() < 1e-9);

    // 4. ANY / SOME / ALL quantified subqueries (including empty & NULL 3VL)
    let rq = exec(&sql, &t, "SELECT id FROM sales WHERE amt >= ALL (SELECT amt FROM sales) ORDER BY id").await;
    assert_eq!(rq.rows, vec![vec![Datum::Int64(4)]]);
    let rq2 = exec(&sql, &t, "SELECT id FROM sales WHERE amt < ANY (SELECT amt FROM sales WHERE dept = 'eng') ORDER BY id").await;
    assert_eq!(rq2.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]);
    let rq_empty = exec(&sql, &t, "SELECT (1 = ALL (SELECT amt FROM sales WHERE 1 = 0)), (1 = ANY (SELECT amt FROM sales WHERE 1 = 0))").await;
    assert_eq!(rq_empty.rows, vec![vec![Datum::Bool(true), Datum::Bool(false)]]);

    // 5. Top-level WITH CTE + UPDATE / DELETE / INSERT
    exec(&sql, &t, "WITH high AS (SELECT id FROM sales WHERE amt >= 30) UPDATE sales SET amt = amt + 5 WHERE id IN (SELECT id FROM high)").await;
    let r = exec(&sql, &t, "SELECT id, amt FROM sales WHERE id >= 3 ORDER BY id").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(3), Datum::Int64(35)], vec![Datum::Int64(4), Datum::Int64(45)]]);
    exec(&sql, &t, "WITH target AS (SELECT id FROM sales WHERE amt = 10) DELETE FROM sales WHERE id IN (SELECT id FROM target)").await;
    let r = exec(&sql, &t, "SELECT COUNT(*) FROM sales").await;
    assert_eq!(r.rows, vec![vec![Datum::Int64(3)]]);

    // 6. EXPLAIN FORMAT=TREE and EXPLAIN ANALYZE
    let tr = exec(&sql, &t, "EXPLAIN FORMAT=TREE SELECT * FROM sales WHERE amt > 20 ORDER BY id").await;
    assert_eq!(tr.columns[0].name, "EXPLAIN");
    assert!(tr.rows[0][0].to_string_lossy().unwrap().contains("-> "));
    let an = exec(&sql, &t, "EXPLAIN ANALYZE SELECT * FROM sales WHERE amt > 20").await;
    let an_txt = an.rows[0][0].to_string_lossy().unwrap();
    assert!(an_txt.contains("actual time=") && an_txt.contains("rows=2 loops=1"), "analyze: {an_txt}");

    // 7. Session-scoped CREATE TEMPORARY TABLE full lifecycle & isolation
    let s1 = sql.sessions.open(&t).unwrap();
    let s2 = sql.sessions.open(&t).unwrap();
    exec_sess(&sql, &t, s1, "CREATE TEMPORARY TABLE tmp_cart (id INT AUTO_INCREMENT PRIMARY KEY, item VARCHAR(32), qty INT)").await;
    exec_sess(&sql, &t, s1, "INSERT INTO tmp_cart (item, qty) VALUES ('book', 2), ('pen', 5)").await;
    exec_sess(&sql, &t, s1, "UPDATE tmp_cart SET qty = qty + 1 WHERE item = 'book'").await;
    exec_sess(&sql, &t, s1, "DELETE FROM tmp_cart WHERE item = 'pen'").await;
    let rt = exec_sess(&sql, &t, s1, "SELECT id, item, qty FROM tmp_cart").await;
    assert_eq!(rt.rows, vec![vec![Datum::Int64(1), Datum::String("book".into()), Datum::Int64(3)]]);
    // Session 2 must NOT see Session 1's temp table!
    assert!(sql.execute(&t, QueryRequestOpts { session_id: Some(s2), ..Default::default() }, "SELECT * FROM tmp_cart", &[]).await.is_err());
    // DESCRIBE, SHOW CREATE, TRUNCATE, DROP TEMPORARY TABLE
    let dsc = exec_sess(&sql, &t, s1, "DESCRIBE tmp_cart").await;
    assert_eq!(dsc.rows.len(), 3);
    let sc = exec_sess(&sql, &t, s1, "SHOW CREATE TABLE tmp_cart").await;
    assert!(sc.rows[0][1].to_string_lossy().unwrap().starts_with("CREATE TEMPORARY TABLE"));
    exec_sess(&sql, &t, s1, "TRUNCATE TABLE tmp_cart").await;
    assert_eq!(exec_sess(&sql, &t, s1, "SELECT COUNT(*) FROM tmp_cart").await.rows, vec![vec![Datum::Int64(0)]]);
    exec_sess(&sql, &t, s1, "DROP TEMPORARY TABLE tmp_cart").await;
    assert!(sql.execute(&t, QueryRequestOpts { session_id: Some(s1), ..Default::default() }, "SELECT * FROM tmp_cart", &[]).await.is_err());
    sql.sessions.close(&t, s1).unwrap();
    sql.sessions.close(&t, s2).unwrap();
}

#[tokio::test]
async fn security_and_stability_dos_overflow_guards() {
    let (_tmp, sql, t) = setup_engine().await;

    // 1. REGEXP_REPLACE streaming OOM DoS guard: 100 MB expansion MUST abort cleanly at 16 MiB!
    let err = sql.execute(&t, QueryRequestOpts::default(), "SELECT REGEXP_REPLACE(REPEAT('a', 10000), 'a', REPEAT('b', 10000))", &[]).await;
    assert!(matches!(err, Err(simpledb_common::DbError::QueryLimitExceeded(_))), "expected QueryLimitExceeded, got {err:?}");

    // 2. DATE_FORMAT expansion OOM bypass guard: 4.5x expansion of '%W' must abort cleanly!
    let err = sql.execute(&t, QueryRequestOpts::default(), "SELECT DATE_FORMAT('2026-01-01', REPEAT('%W', 2500000))", &[]).await;
    assert!(matches!(err, Err(simpledb_common::DbError::QueryLimitExceeded(_))), "expected QueryLimitExceeded, got {err:?}");

    // 3. TO_BASE64 upfront length guard before encoding!
    let err = sql.execute(&t, QueryRequestOpts::default(), "SELECT TO_BASE64(REPEAT('a', 13000000))", &[]).await;
    assert!(matches!(err, Err(simpledb_common::DbError::QueryLimitExceeded(_))), "expected QueryLimitExceeded, got {err:?}");

    // 4. REGEXP pattern length cap (prevents CPU DoS via gigantic pattern)
    let err = sql.execute(&t, QueryRequestOpts::default(), "SELECT REGEXP_LIKE('abc', REPEAT('a', 70000))", &[]).await;
    assert!(matches!(err, Err(simpledb_common::DbError::QueryLimitExceeded(_))), "expected QueryLimitExceeded, got {err:?}");

    // 5. TRUNCATE with i64::MIN digits must NOT panic on `-i64::MIN`!
    let r = exec(&sql, &t, "SELECT TRUNCATE(123.45, -9223372036854775808)").await;
    assert_eq!(r.rows[0][0].to_string_lossy().unwrap(), "0");

    // 6. TIME rejects malformed negative fractional seconds!
    let err = sql.execute(&t, QueryRequestOpts::default(), "SELECT TIME('10:00:00.-5')", &[]).await;
    assert!(err.is_err(), "negative fractional seconds must be rejected");

    // 7. SEC_TO_TIME rejects out-of-range values instead of wrapping/clamping silently!
    let err = sql.execute(&t, QueryRequestOpts::default(), "SELECT SEC_TO_TIME(1e100)", &[]).await;
    assert!(matches!(err, Err(simpledb_common::DbError::DataOutOfRange(_))), "expected DataOutOfRange, got {err:?}");

    // 8. JSON_MERGE_PRESERVE rejects node explosion before OOM!
    let arr = format!("[{}]", (0..20_000).map(|i| i.to_string()).collect::<Vec<_>>().join(","));
    let q = format!("SELECT JSON_MERGE_PRESERVE('{arr}', '{arr}', '{arr}', '{arr}', '{arr}', '{arr}')");
    let err = sql.execute(&t, QueryRequestOpts::default(), &q, &[]).await;
    assert!(matches!(err, Err(simpledb_common::DbError::QueryLimitExceeded(_))), "expected QueryLimitExceeded, got {err:?}");
}
