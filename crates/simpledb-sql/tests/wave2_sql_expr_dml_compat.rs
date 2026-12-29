use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{ColumnFlags, Datum, DbError, Durability, IsolationLevel, TenantContext};
use simpledb_sql::parser::{
    ExtendedPartitionKind, StatementKind, classify_sql, extract_partition_clause_extended,
    is_kill_connection, parse_mysql_sql,
};
use simpledb_sql::{ExecutionOutput, QueryRequestOpts, SqlEngine};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;
use std::sync::Arc;
use uuid::Uuid;

async fn setup() -> (tempfile::TempDir, Arc<SqlEngine>, TenantContext) {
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
    let (_, key) = tenants.create_tenant("wave2".into(), None).await.unwrap();
    let tenant = tenants.authenticate("wave2", Some(&key), true).await.unwrap();
    let catalog = CatalogManager::new(engine.clone());
    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone());
    let sql = SqlEngine::new(engine, txn_mgr, catalog, tenants, 8192, 500);
    (tmp, sql, tenant)
}

async fn exec(sql: &SqlEngine, t: &TenantContext, q: &str) -> ExecutionOutput {
    sql.execute(t, QueryRequestOpts::default(), q, &[])
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {q}\nerr: {e}"))
}

async fn exec_sess(sql: &SqlEngine, t: &TenantContext, sid: Uuid, q: &str) -> ExecutionOutput {
    sql.execute(
        t,
        QueryRequestOpts {
            session_id: Some(sid),
            ..Default::default()
        },
        q,
        &[],
    )
    .await
    .unwrap_or_else(|e| panic!("SQL(sess) failed: {q}\nerr: {e}"))
}

#[tokio::test]
async fn wave2_parser_commands_rewrites_and_partitions() {
    let (_tmp, sql, t) = setup().await;

    // 1. SHOW CHARSET / SHOW CHARACTER SET classified ReadOnly and executes cleanly
    assert_eq!(classify_sql("SHOW CHARSET"), StatementKind::ReadOnly);
    assert_eq!(classify_sql("SHOW CHARACTER SET LIKE 'utf8%'"), StatementKind::ReadOnly);
    let cs_all = exec(&sql, &t, "SHOW CHARSET").await;
    assert_eq!(cs_all.columns.len(), 4);
    assert!(cs_all.rows.iter().any(|r| r[0] == Datum::String("utf8mb4".into())));
    let cs_like = exec(&sql, &t, "SHOW CHARACTER SET LIKE 'utf8%'").await;
    assert!(cs_like.rows.len() >= 2);
    let cs_where = exec(&sql, &t, "SHOW CHARSET WHERE Maxlen = 4").await;
    assert_eq!(cs_where.rows.len(), 1);
    assert_eq!(cs_where.rows[0][0], Datum::String("utf8mb4".into()));

    // 2. LOCK IN SHARE MODE rewrites cleanly to FOR SHARE
    assert_eq!(
        classify_sql("SELECT id FROM t1 WHERE id = 1 LOCK IN SHARE MODE"),
        StatementKind::Write
    );
    exec(&sql, &t, "CREATE TABLE t1 (id INT PRIMARY KEY, v INT, INDEX idx_v (v))").await;
    exec(&sql, &t, "CREATE TABLE t2 (id INT PRIMARY KEY, v INT)").await;
    exec(&sql, &t, "INSERT INTO t1 VALUES (1, 10), (2, 20)").await;
    exec(&sql, &t, "INSERT INTO t2 VALUES (1, 100), (2, 200)").await;
    let lsm = exec(&sql, &t, "SELECT v FROM t1 WHERE id = 1 LOCK IN SHARE MODE").await;
    assert_eq!(lsm.rows, vec![vec![Datum::Int64(10)]]);

    // 3. SHOW CREATE DATABASE [IF NOT EXISTS] + versioned conditional comment
    let scd1 = exec(&sql, &t, "SHOW CREATE DATABASE default").await;
    let scd2 = exec(&sql, &t, "SHOW CREATE DATABASE IF NOT EXISTS default").await;
    let scd3 = exec(&sql, &t, "SHOW CREATE DATABASE /*!32312 IF NOT EXISTS*/ default").await;
    assert_eq!(scd1.rows, scd2.rows);
    assert_eq!(scd1.rows, scd3.rows);

    // 4. SHOW INDEX / SHOW TABLE STATUS / SHOW TRIGGERS with WHERE
    let si = exec(&sql, &t, "SHOW INDEX FROM t1 WHERE Key_name = 'idx_v'").await;
    assert_eq!(si.rows.len(), 1);
    let sts = exec(&sql, &t, "SHOW TABLE STATUS WHERE Name = 't1'").await;
    assert_eq!(sts.rows.len(), 1);
    exec(&sql, &t, "CREATE TRIGGER trg_t1_ins AFTER INSERT ON t1 FOR EACH ROW INSERT INTO t2 VALUES (NEW.id + 100, NEW.v)").await;
    let stg = exec(&sql, &t, "SHOW TRIGGERS WHERE Event = 'INSERT'").await;
    assert_eq!(stg.rows.len(), 1);
    let sct = exec(&sql, &t, "SHOW CREATE TRIGGER trg_t1_ins").await;
    assert_eq!(sct.columns.len(), 7);
    assert_eq!(sct.rows[0][0], Datum::String("trg_t1_ins".into()));
    assert!(sct.rows[0][2].as_str().unwrap().contains("CREATE DEFINER="));
    assert!(sct.rows[0][2].as_str().unwrap().contains("TRIGGER `trg_t1_ins`"));

    // 5. Multi-action DROP CHECK rewrite
    exec(&sql, &t, "CREATE TABLE chk_t (id INT PRIMARY KEY, a INT, b INT, CONSTRAINT c1 CHECK (a > 0), CONSTRAINT c2 CHECK (b > 0))").await;
    exec(&sql, &t, "ALTER TABLE chk_t DROP CHECK c1, DROP CHECK c2").await;
    exec(&sql, &t, "INSERT INTO chk_t VALUES (1, -5, -9)").await;

    // 6. Comma-join multi-table UPDATE t1, t2 SET ...
    exec(&sql, &t, "UPDATE t1, t2 SET t1.v = t2.v WHERE t1.id = t2.id").await;
    assert_eq!(
        exec(&sql, &t, "SELECT id, v FROM t1 ORDER BY id").await.rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(100)],
            vec![Datum::Int64(2), Datum::Int64(200)],
        ]
    );

    // 7. WITH cte AS (...) UPDATE IGNORE / DELETE IGNORE
    exec(&sql, &t, "WITH c AS (SELECT 1 AS k) UPDATE IGNORE t1 SET v = 777 WHERE id IN (SELECT k FROM c)").await;
    assert_eq!(exec(&sql, &t, "SELECT v FROM t1 WHERE id = 1").await.rows, vec![vec![Datum::Int64(777)]]);
    exec(&sql, &t, "WITH c AS (SELECT 2 AS k) DELETE IGNORE FROM t1 WHERE id IN (SELECT k FROM c)").await;
    assert_eq!(exec(&sql, &t, "SELECT id FROM t1").await.rows, vec![vec![Datum::Int64(1)]]);

    // 8. 0b... bit literals (lowercase 0b only per MySQL 8.0/8.4; uppercase 0B... is an identifier, strings preserved untouched)
    let bits = exec(&sql, &t, "SELECT 0b1010, 0b11111111, '0b1010', 1 AS 0B10").await;
    assert_eq!(
        bits.rows,
        vec![vec![
            Datum::UInt64(10),
            Datum::UInt64(255),
            Datum::String("0b1010".into()),
            Datum::Int64(1),
        ]]
    );
    assert_eq!(bits.columns[3].name, "0B10");

    // 9. ALTER TABLE DISABLE/ENABLE KEYS & SHOW GRANTS/PROCEDURE/FUNCTION/EVENTS/WARNINGS/ERRORS
    exec(&sql, &t, "ALTER TABLE t1 DISABLE KEYS").await;
    exec(&sql, &t, "ALTER TABLE t1 ENABLE KEYS").await;
    let grants = exec(&sql, &t, "SHOW GRANTS").await;
    assert_eq!(grants.rows.len(), 1);
    assert!(grants.rows[0][0].as_str().unwrap().contains("GRANT"));
    assert_eq!(exec(&sql, &t, "SHOW PROCEDURE STATUS").await.columns.len(), 11);
    assert_eq!(exec(&sql, &t, "SHOW FUNCTION STATUS").await.columns.len(), 11);
    assert_eq!(exec(&sql, &t, "SHOW EVENTS").await.columns.len(), 15);
    assert_eq!(exec(&sql, &t, "SHOW WARNINGS").await.columns.len(), 3);
    assert_eq!(exec(&sql, &t, "SHOW ERRORS").await.columns.len(), 3);
    assert_eq!(exec(&sql, &t, "SHOW COUNT(*) WARNINGS").await.rows, vec![vec![Datum::Int64(0)]]);
    assert_eq!(exec(&sql, &t, "SHOW COUNT(*) ERRORS").await.rows, vec![vec![Datum::Int64(0)]]);

    // 10. KILL CONNECTION vs KILL QUERY preservation
    assert!(is_kill_connection("KILL 42"));
    assert!(is_kill_connection("KILL CONNECTION 42"));
    assert!(!is_kill_connection("KILL QUERY 42"));
    assert!(parse_mysql_sql("KILL CONNECTION 42").unwrap().kill_connection);
    assert!(!parse_mysql_sql("KILL QUERY 42").unwrap().kill_connection);

    // 11. Extended partition parsing: LIST, LIST COLUMNS, multi-col RANGE COLUMNS, RANGE(YEAR/TO_DAYS/UNIX_TIMESTAMP)
    let (_, pc_yr, _) = extract_partition_clause_extended(
        "CREATE TABLE p_yr (id INT, dt DATE) PARTITION BY RANGE (YEAR(dt)) (PARTITION p2024 VALUES LESS THAN (2025), PARTITION pmax VALUES LESS THAN MAXVALUE)",
    ).unwrap();
    assert!(format!("{pc_yr:?}").contains("YEAR(dt)"));

    let (_, _, epc_rc) = extract_partition_clause_extended(
        "CREATE TABLE p_rc (a INT, b INT) PARTITION BY RANGE COLUMNS (a, b) (PARTITION p0 VALUES LESS THAN (10, 20), PARTITION p1 VALUES LESS THAN (MAXVALUE, MAXVALUE))",
    ).unwrap();
    assert!(matches!(epc_rc.unwrap().kind, ExtendedPartitionKind::RangeColumns { .. }));

    let (_, _, epc_list) = extract_partition_clause_extended(
        "CREATE TABLE p_l (r INT) PARTITION BY LIST (r) (PARTITION p1 VALUES IN (1, 2), PARTITION p2 VALUES IN (3, 4))",
    ).unwrap();
    assert!(matches!(epc_list.unwrap().kind, ExtendedPartitionKind::List { is_columns: false, .. }));

    let (_, _, epc_lc) = extract_partition_clause_extended(
        "CREATE TABLE p_lc (a VARCHAR(8), b INT) PARTITION BY LIST COLUMNS (a, b) (PARTITION p1 VALUES IN (('us', 1), ('eu', 2)))",
    ).unwrap();
    assert!(matches!(epc_lc.unwrap().kind, ExtendedPartitionKind::List { is_columns: true, .. }));
}

#[tokio::test]
async fn wave2_expr_coercion_collation_and_wave1_funcs() {
    let (_tmp, sql, t) = setup().await;
    let sid = sql.sessions.open(&t).unwrap();

    // 1. || operator: logical OR by default, string concat only with PIPES_AS_CONCAT or ANSI
    let r = exec_sess(&sql, &t, sid, "SELECT 0 || 1, 0 || 0, 1 || NULL, 0 || NULL").await;
    assert_eq!(
        r.rows,
        vec![vec![Datum::Bool(true), Datum::Bool(false), Datum::Bool(true), Datum::Null]]
    );
    exec_sess(&sql, &t, sid, "SET sql_mode = 'PIPES_AS_CONCAT'").await;
    assert_eq!(
        exec_sess(&sql, &t, sid, "SELECT 'foo' || 'bar'").await.rows,
        vec![vec![Datum::String("foobar".into())]]
    );
    exec_sess(&sql, &t, sid, "SET sql_mode = 'ANSI'").await;
    assert_eq!(
        exec_sess(&sql, &t, sid, "SELECT 'a' || 'b'").await.rows,
        vec![vec![Datum::String("ab".into())]]
    );

    // 2. Div/Mod by zero returns NULL even when sql_mode = '', integer `/` -> exact Decimal 4dp, i64::MIN % -1 -> 0
    exec_sess(&sql, &t, sid, "SET sql_mode = ''").await;
    let dz = exec_sess(&sql, &t, sid, "SELECT 1 / 0, 1 % 0, 1 DIV 0, 1 / 2, (-9223372036854775807 - 1) % -1").await;
    assert_eq!(dz.rows[0][0], Datum::Null);
    assert_eq!(dz.rows[0][1], Datum::Null);
    assert_eq!(dz.rows[0][2], Datum::Null);
    assert_eq!(dz.rows[0][3], Datum::Decimal("0.5000".parse().unwrap()));
    assert_eq!(dz.rows[0][4], Datum::Int64(0));

    // 3. TRIM strips ONLY ASCII space 0x20 (preserves \t, \n, \r)
    let tr = exec(&sql, &t, "SELECT TRIM('  hi  '), TRIM('\t hi \n'), LTRIM('\thi'), RTRIM('hi\n')").await;
    assert_eq!(
        tr.rows,
        vec![vec![
            Datum::String("hi".into()),
            Datum::String("\t hi \n".into()),
            Datum::String("\thi".into()),
            Datum::String("hi\n".into()),
        ]]
    );

    // 4. Types: bare DECIMAL -> (10,0), DECIMAL(65,30), MEDIUMINT, ZEROFILL, BINARY/VARBINARY, bare CHAR, CAST CHAR(N) truncation, CONVERT
    let cast_r = exec(
        &sql,
        &t,
        "SELECT CAST(12.7 AS DECIMAL), CAST('abcdef' AS CHAR(3)), CONVERT('123', SIGNED), CONVERT('abcdef', CHAR(4)), CONVERT('abc' USING utf8mb4), CONVERT('abc' USING ascii)",
    )
    .await;
    assert_eq!(cast_r.rows[0][0], Datum::Decimal("13".parse().unwrap()));
    assert_eq!(cast_r.rows[0][1], Datum::String("abc".into()));
    assert_eq!(cast_r.rows[0][2], Datum::Int64(123));
    assert_eq!(cast_r.rows[0][3], Datum::String("abcd".into()));
    assert_eq!(cast_r.rows[0][4], Datum::String("abc".into()));
    assert_eq!(cast_r.rows[0][5], Datum::String("abc".into()));
    assert!(matches!(exec(&sql, &t, "SELECT CONVERT('abc' USING binary)").await.rows[0][0], Datum::Bytes(_)));

    exec(
        &sql,
        &t,
        "CREATE TABLE types_t (id INT PRIMARY KEY, m MEDIUMINT, mu MEDIUMINT UNSIGNED, z INT ZEROFILL, d DECIMAL, d65 DECIMAL(65, 30), b BINARY(4), vb VARBINARY(8), c CHAR)",
    )
    .await;
    exec(&sql, &t, "INSERT INTO types_t VALUES (1, -8388608, 16777215, 7, 42, 12345.6789, 'ab', 'xyz', 'k')").await;
    let tr2 = exec(&sql, &t, "SELECT m, mu, z, d, c FROM types_t WHERE id = 1").await;
    assert_eq!(tr2.rows[0][0], Datum::Int64(-8_388_608));
    assert_eq!(tr2.rows[0][1], Datum::Int64(16_777_215));
    assert_eq!(tr2.rows[0][2], Datum::Int64(7));
    assert_eq!(tr2.rows[0][3], Datum::Decimal("42".parse().unwrap()));
    assert_eq!(tr2.rows[0][4], Datum::String("k".into()));

    // 5. Wave 1 functions wired end-to-end
    let f1 = exec(
        &sql,
        &t,
        "SELECT TIMESTAMPADD(DAY, 5, '2025-01-01'), CONVERT_TZ('2025-01-01 12:00:00', '+00:00', '+08:00'), \
         TO_DAYS('2025-01-01'), FROM_DAYS(TO_DAYS('2025-01-01')), TO_SECONDS('2025-01-01 00:00:00'), \
         ADDTIME('01:00:00', '02:30:00'), SUBTIME('03:30:00', '01:00:00'), TIMEDIFF('03:30:00', '01:00:00'), \
         TIMESTAMP('2025-01-01', '12:00:00'), YEARWEEK('2025-01-01'), WEEKOFYEAR('2025-01-01'), \
         DAYNAME('2025-01-01'), MONTHNAME('2025-01-01'), MAKEDATE(2025, 32), MAKETIME(12, 30, 45), \
         TIME_FORMAT('14:05:09', '%H:%i:%s')",
    )
    .await;
    assert_eq!(f1.rows[0].len(), 16);
    assert_eq!(f1.rows[0][11], Datum::String("Wednesday".into()));
    assert_eq!(f1.rows[0][12], Datum::String("January".into()));
    assert_eq!(f1.rows[0][15], Datum::String("14:05:09".into()));

    let f2 = exec(
        &sql,
        &t,
        "SELECT IS_UUID('6ccd780c-baba-1026-9564-5b8c656024db'), \
         BIN_TO_UUID(UUID_TO_BIN('6ccd780c-baba-1026-9564-5b8c656024db')), \
         CAST(AES_DECRYPT(AES_ENCRYPT('secret', 'key123'), 'key123') AS CHAR), \
         OCTET_LENGTH(RANDOM_BYTES(16)), MID('abcdef', 2, 3), FORMAT(12345.678, 2), \
         OCTET_LENGTH('中'), BIT_LENGTH('a'), INSERT('Quadratic', 3, 4, 'What'), \
         BIN(10), OCT(10), CONV('FF', 16, 10), BIT_COUNT(7), \
         INET_ATON('127.0.0.1'), INET_NTOA(2130706433), \
         INET6_NTOA(INET6_ATON('::1')), IS_IPV4('1.2.3.4'), IS_IPV6('::1'), \
         IS_IPV4_COMPAT(INET6_ATON('::10.0.0.1')), IS_IPV4_MAPPED(INET6_ATON('::ffff:10.0.0.1')), \
         JSON_ARRAY_INSERT('[1, 2]', '$[1]', 99), JSON_STORAGE_SIZE('{\"a\":1}'), \
         UNIX_TIMESTAMP('2025-01-01 00:00:00.500')",
    )
    .await;
    assert_eq!(f2.rows[0][0], Datum::Int64(1));
    assert_eq!(f2.rows[0][1], Datum::String("6ccd780c-baba-1026-9564-5b8c656024db".into()));
    assert_eq!(f2.rows[0][2], Datum::String("secret".into()));
    assert_eq!(f2.rows[0][3], Datum::Int64(16));
    assert_eq!(f2.rows[0][4], Datum::String("bcd".into()));
    assert_eq!(f2.rows[0][5], Datum::String("12,345.68".into()));
    assert_eq!(f2.rows[0][6], Datum::Int64(3));
    assert_eq!(f2.rows[0][7], Datum::Int64(8));
    assert_eq!(f2.rows[0][8], Datum::String("QuWhattic".into()));
    assert_eq!(f2.rows[0][9], Datum::String("1010".into()));
    assert_eq!(f2.rows[0][10], Datum::String("12".into()));
    assert_eq!(f2.rows[0][11], Datum::String("255".into()));
    assert_eq!(f2.rows[0][12], Datum::Int64(3));
    assert_eq!(f2.rows[0][13], Datum::UInt64(2130706433));
    assert_eq!(f2.rows[0][14], Datum::String("127.0.0.1".into()));
    assert_eq!(f2.rows[0][15], Datum::String("::1".into()));
    assert_eq!(f2.rows[0][16], Datum::Int64(1));
    assert_eq!(f2.rows[0][17], Datum::Int64(1));
    assert_eq!(f2.rows[0][18], Datum::Int64(1));
    assert_eq!(f2.rows[0][19], Datum::Int64(1));
    assert_eq!(f2.rows[0][20].to_string_lossy().as_deref(), Some("[1,99,2]"));
    assert!(f2.rows[0][21].as_i64().unwrap() > 0);
    assert_eq!(f2.rows[0][22].to_string_lossy().as_deref(), Some("1735689600.5"));

    // 6. CHARSET / COLLATION / COERCIBILITY + USER / CURRENT_USER / CONNECTION_ID / ROW_COUNT
    let info = exec_sess(
        &sql,
        &t,
        sid,
        "SELECT CHARSET('abc'), COLLATION('abc'), COERCIBILITY('abc'), COERCIBILITY('abc' COLLATE utf8mb4_bin), USER(), CURRENT_USER(), CONNECTION_ID()",
    )
    .await;
    assert_eq!(info.rows[0][0], Datum::String("utf8mb4".into()));
    assert_eq!(info.rows[0][2], Datum::Int64(4));
    assert_eq!(info.rows[0][3], Datum::Int64(0));
    assert!(info.rows[0][4].as_str().unwrap().contains('@'));
    assert!(matches!(info.rows[0][6], Datum::UInt64(id) if id >= 1));

    exec_sess(&sql, &t, sid, "CREATE TABLE rc_t (id INT PRIMARY KEY)").await;
    exec_sess(&sql, &t, sid, "INSERT INTO rc_t VALUES (1), (2), (3)").await;
    assert_eq!(exec_sess(&sql, &t, sid, "SELECT ROW_COUNT()").await.rows, vec![vec![Datum::Int64(3)]]);
    assert_eq!(exec_sess(&sql, &t, sid, "SELECT ROW_COUNT()").await.rows, vec![vec![Datum::Int64(-1)]]);

    // 7. RAND(seed) per-statement PRNG: distinct per row & deterministic across executions
    let r1 = exec(&sql, &t, "SELECT id, RAND(42) FROM rc_t ORDER BY id").await.rows;
    let r2 = exec(&sql, &t, "SELECT id, RAND(42) FROM rc_t ORDER BY id").await.rows;
    assert_eq!(r1, r2);
    assert_ne!(r1[0][1], r1[1][1]);
    assert_ne!(r1[1][1], r1[2][1]);

    // 8. Collation mix (1267) and unknown collation (1273)
    let mix_err = sql
        .execute(&t, QueryRequestOpts::default(), "SELECT 'a' COLLATE utf8mb4_bin = 'a' COLLATE utf8mb4_general_ci", &[])
        .await
        .unwrap_err();
    assert_eq!(mix_err.mysql_errno(), 1267);
    let unk_err = sql
        .execute(&t, QueryRequestOpts::default(), "SELECT 'a' COLLATE nonexistent_collation_xyz", &[])
        .await
        .unwrap_err();
    assert_eq!(unk_err.mysql_errno(), 1273);

    // 9. NO_BACKSLASH_ESCAPES in LIKE
    exec_sess(&sql, &t, sid, "SET sql_mode = ''").await;
    assert_eq!(
        exec_sess(&sql, &t, sid, r"SELECT 'a_b' LIKE 'a\\_b', 'a\\xb' LIKE 'a\\_b'").await.rows,
        vec![vec![Datum::Bool(true), Datum::Bool(false)]]
    );
    exec_sess(&sql, &t, sid, "SET sql_mode = 'NO_BACKSLASH_ESCAPES'").await;
    assert_eq!(
        exec_sess(&sql, &t, sid, r"SELECT 'a\\xb' LIKE 'a\\_b', 'a_b' LIKE 'a\\_b'").await.rows,
        vec![vec![Datum::Bool(true), Datum::Bool(false)]]
    );

    // 10. NO_UNSIGNED_SUBTRACTION
    exec_sess(&sql, &t, sid, "SET sql_mode = ''").await;
    let usub_err = sql
        .execute(
            &t,
            QueryRequestOpts { session_id: Some(sid), ..Default::default() },
            "SELECT CAST(1 AS UNSIGNED) - CAST(2 AS UNSIGNED)",
            &[],
        )
        .await;
    assert!(matches!(usub_err, Err(DbError::DataOutOfRange(_))));
    exec_sess(&sql, &t, sid, "SET sql_mode = 'NO_UNSIGNED_SUBTRACTION'").await;
    assert_eq!(
        exec_sess(&sql, &t, sid, "SELECT CAST(1 AS UNSIGNED) - CAST(2 AS UNSIGNED)").await.rows,
        vec![vec![Datum::Int64(-1)]]
    );
    sql.close_session(&t, sid).unwrap();
}

#[tokio::test]
async fn wave2_dml_left_to_right_odku_autoinc_default_and_char() {
    let (_tmp, sql, t) = setup().await;
    let sid = sql.sessions.open(&t).unwrap();

    // 1. Left-to-right UPDATE SET evaluation (general + fast_write PK + repeated col + INSERT SET)
    exec(&sql, &t, "CREATE TABLE l2r (id INT PRIMARY KEY, a INT, b INT)").await;
    exec(&sql, &t, "INSERT INTO l2r VALUES (1, 10, 0), (2, 10, 0)").await;
    exec(&sql, &t, "UPDATE l2r SET a = a + 1, b = a WHERE id = 1").await;
    assert_eq!(
        exec(&sql, &t, "SELECT a, b FROM l2r WHERE id = 1").await.rows,
        vec![vec![Datum::Int64(11), Datum::Int64(11)]]
    );
    exec(&sql, &t, "UPDATE l2r SET a = a + 1, a = a + 2 WHERE id = 2").await;
    assert_eq!(exec(&sql, &t, "SELECT a FROM l2r WHERE id = 2").await.rows, vec![vec![Datum::Int64(13)]]);
    exec(&sql, &t, "INSERT INTO l2r SET id = 3, a = 5, b = a + 1").await;
    assert_eq!(
        exec(&sql, &t, "SELECT a, b FROM l2r WHERE id = 3").await.rows,
        vec![vec![Datum::Int64(5), Datum::Int64(6)]]
    );

    // 2. ODKU AS new(x,y,z) positional alias indexing against INSERT target column list + unchanged affected rows = 0
    exec(&sql, &t, "CREATE TABLE tu (id INT PRIMARY KEY, a INT, b INT)").await;
    exec(&sql, &t, "INSERT INTO tu VALUES (1, 1, 2)").await;
    let upd = exec(&sql, &t, "INSERT INTO tu (b, a, id) VALUES (20, 10, 1) AS new_r(x, y, z) ON DUPLICATE KEY UPDATE a = new_r.x").await;
    assert_eq!(upd.rows_affected, 2);
    assert_eq!(exec(&sql, &t, "SELECT a, b FROM tu WHERE id = 1").await.rows, vec![vec![Datum::Int64(20), Datum::Int64(2)]]);
    let nochg = exec(&sql, &t, "INSERT INTO tu (id, a, b) VALUES (1, 20, 2) ON DUPLICATE KEY UPDATE a = 20").await;
    assert_eq!(nochg.rows_affected, 0);

    // 3. AUTO_INCREMENT on explicit 0 (default generates next ID; NO_AUTO_VALUE_ON_ZERO stores 0)
    exec_sess(&sql, &t, sid, "CREATE TABLE ai_t (id INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(16))").await;
    exec_sess(&sql, &t, sid, "INSERT INTO ai_t VALUES (0, 'first'), (0, 'second')").await;
    assert_eq!(
        exec_sess(&sql, &t, sid, "SELECT id, v FROM ai_t ORDER BY id").await.rows,
        vec![
            vec![Datum::Int64(1), Datum::String("first".into())],
            vec![Datum::Int64(2), Datum::String("second".into())],
        ]
    );
    exec_sess(&sql, &t, sid, "SET sql_mode = 'NO_AUTO_VALUE_ON_ZERO'").await;
    exec_sess(&sql, &t, sid, "INSERT INTO ai_t VALUES (0, 'zero')").await;
    assert_eq!(
        exec_sess(&sql, &t, sid, "SELECT id FROM ai_t WHERE v = 'zero'").await.rows,
        vec![vec![Datum::Int64(0)]]
    );

    // 4. DEFAULT keyword in VALUES, UPDATE, DEFAULT(col), INSERT INTO t () VALUES ()
    exec_sess(&sql, &t, sid, "SET sql_mode = 'STRICT_TRANS_TABLES'").await;
    exec(&sql, &t, "CREATE TABLE def_t (id INT PRIMARY KEY AUTO_INCREMENT, n INT DEFAULT 42, s VARCHAR(16) DEFAULT 'hi')").await;
    exec(&sql, &t, "INSERT INTO def_t () VALUES ()").await;
    exec(&sql, &t, "INSERT INTO def_t VALUES (DEFAULT, DEFAULT, 'custom')").await;
    assert_eq!(
        exec(&sql, &t, "SELECT id, n, s, DEFAULT(n), DEFAULT(s) FROM def_t ORDER BY id").await.rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(42), Datum::String("hi".into()), Datum::Int64(42), Datum::String("hi".into())],
            vec![Datum::Int64(2), Datum::Int64(42), Datum::String("custom".into()), Datum::Int64(42), Datum::String("hi".into())],
        ]
    );
    exec(&sql, &t, "UPDATE def_t SET n = 99, s = DEFAULT WHERE id = 2").await;
    assert_eq!(exec(&sql, &t, "SELECT n, s FROM def_t WHERE id = 2").await.rows, vec![vec![Datum::Int64(99), Datum::String("hi".into())]]);
    exec(&sql, &t, "UPDATE def_t SET n = DEFAULT(n) WHERE id = 2").await;
    assert_eq!(exec(&sql, &t, "SELECT n FROM def_t WHERE id = 2").await.rows, vec![vec![Datum::Int64(42)]]);

    // 5. CHAR(N) trailing-space strip vs PAD_CHAR_TO_FULL_LENGTH
    exec_sess(&sql, &t, sid, "CREATE TABLE ch_t (id INT PRIMARY KEY, c CHAR(6))").await;
    exec_sess(&sql, &t, sid, "INSERT INTO ch_t VALUES (1, 'ab   ')").await;
    assert_eq!(exec_sess(&sql, &t, sid, "SELECT c FROM ch_t WHERE id = 1").await.rows, vec![vec![Datum::String("ab".into())]]);
    exec_sess(&sql, &t, sid, "SET sql_mode = 'PAD_CHAR_TO_FULL_LENGTH'").await;
    assert_eq!(exec_sess(&sql, &t, sid, "SELECT c FROM ch_t WHERE id = 1").await.rows, vec![vec![Datum::String("ab    ".into())]]);
    sql.close_session(&t, sid).unwrap();
}

#[tokio::test]
async fn wave2_query_join_lateral_jsontable_explain_and_engine() {
    let (_tmp, sql, t) = setup().await;
    let sid = sql.sessions.open(&t).unwrap();

    // 1. DUAL virtual table (and real table shadowing)
    assert_eq!(exec(&sql, &t, "SELECT 1 + 2 FROM DUAL").await.rows, vec![vec![Datum::Int64(3)]]);
    assert_eq!(exec(&sql, &t, "SELECT 'ok' FROM dual").await.rows, vec![vec![Datum::String("ok".into())]]);

    // 2. JSON_ARRAYAGG preserves NULL; GROUP_CONCAT(DISTINCT) uses collation; BIT_AND/BIT_OR/BIT_XOR
    exec(&sql, &t, "CREATE TABLE ag (id INT PRIMARY KEY, v INT, s VARCHAR(16) COLLATE utf8mb4_general_ci, bits BIGINT UNSIGNED)").await;
    exec(&sql, &t, "INSERT INTO ag VALUES (1, 10, 'Alpha', 3), (2, NULL, 'alpha', 5), (3, 20, 'Beta', 6)").await;
    let ja = exec(&sql, &t, "SELECT JSON_ARRAYAGG(v) FROM (SELECT v FROM ag ORDER BY id) sub").await;
    assert_eq!(ja.rows[0][0].to_string_lossy().as_deref(), Some("[10,null,20]"));
    let ja_empty = exec(&sql, &t, "SELECT JSON_ARRAYAGG(v) FROM ag WHERE id = 999").await;
    assert_eq!(ja_empty.rows, vec![vec![Datum::Null]]);
    let gc = exec(&sql, &t, "SELECT GROUP_CONCAT(DISTINCT s ORDER BY s SEPARATOR ',') FROM ag").await;
    assert_eq!(gc.rows[0][0].as_str().unwrap().split(',').count(), 2);
    let bit_aggs = exec(&sql, &t, "SELECT BIT_AND(bits), BIT_OR(bits), BIT_XOR(bits) FROM ag").await;
    assert_eq!(bit_aggs.rows, vec![vec![Datum::UInt64(3 & 5 & 6), Datum::UInt64(3 | 5 | 6), Datum::UInt64(3 ^ 5 ^ 6)]]);
    let bit_empty = exec(&sql, &t, "SELECT BIT_AND(bits), BIT_OR(bits), BIT_XOR(bits) FROM ag WHERE id = 999").await;
    assert_eq!(bit_empty.rows, vec![vec![Datum::UInt64(u64::MAX), Datum::UInt64(0), Datum::UInt64(0)]]);

    // 3. JOIN ... USING: coalesced USING col first in SELECT * AND t1.id / t2.id accessible
    exec(&sql, &t, "CREATE TABLE u1 (a VARCHAR(8), id INT PRIMARY KEY)").await;
    exec(&sql, &t, "CREATE TABLE u2 (b VARCHAR(8), id INT PRIMARY KEY)").await;
    exec(&sql, &t, "INSERT INTO u1 VALUES ('x', 1), ('y', 2)").await;
    exec(&sql, &t, "INSERT INTO u2 VALUES ('p', 1)").await;
    let star = exec(&sql, &t, "SELECT * FROM u1 LEFT JOIN u2 USING (id) ORDER BY id").await;
    assert_eq!(star.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(), vec!["id", "a", "b"]);
    let qual = exec(&sql, &t, "SELECT u1.id, u2.id FROM u1 LEFT JOIN u2 USING (id) ORDER BY u1.id").await;
    assert_eq!(qual.rows, vec![vec![Datum::Int64(1), Datum::Int64(1)], vec![Datum::Int64(2), Datum::Null]]);

    // 4. Row-constructor scalar subquery
    let rc_sq = exec(&sql, &t, "SELECT a FROM u1 WHERE (id, a) = (SELECT 1, 'x')").await;
    assert_eq!(rc_sq.rows, vec![vec![Datum::String("x".into())]]);

    // 5. LATERAL derived table
    exec(&sql, &t, "CREATE TABLE depts (id INT PRIMARY KEY, name VARCHAR(16))").await;
    exec(&sql, &t, "CREATE TABLE emps (id INT PRIMARY KEY, did INT, sal INT)").await;
    exec(&sql, &t, "INSERT INTO depts VALUES (1, 'eng'), (2, 'ops')").await;
    exec(&sql, &t, "INSERT INTO emps VALUES (1, 1, 100), (2, 1, 200), (3, 1, 150)").await;
    let lat = exec(
        &sql,
        &t,
        "SELECT d.name, top_e.sal FROM depts d LEFT JOIN LATERAL (SELECT e.sal FROM emps e WHERE e.did = d.id ORDER BY e.sal DESC LIMIT 1) AS top_e ON TRUE ORDER BY d.id",
    )
    .await;
    assert_eq!(
        lat.rows,
        vec![
            vec![Datum::String("eng".into()), Datum::Int64(200)],
            vec![Datum::String("ops".into()), Datum::Null],
        ]
    );

    // 6. JSON_TABLE (FOR ORDINALITY, typed PATH, EXISTS PATH, NESTED PATH, DEFAULT ON EMPTY, correlated)
    let jt = exec(
        &sql,
        &t,
        r#"SELECT * FROM JSON_TABLE(
            '[{"name":"a","tags":["x","y"]},{"name":"b","tags":[]}]',
            '$[*]' COLUMNS (
                rn FOR ORDINALITY,
                name VARCHAR(16) PATH '$.name',
                has_tags INT EXISTS PATH '$.tags[0]',
                miss INT PATH '$.missing' DEFAULT 7 ON EMPTY,
                NESTED PATH '$.tags[*]' COLUMNS (tag VARCHAR(16) PATH '$')
            )
        ) AS jt ORDER BY rn, tag"#,
    )
    .await;
    assert_eq!(jt.rows.len(), 3);
    assert_eq!(jt.rows[0], vec![Datum::Int64(1), Datum::String("a".into()), Datum::Int64(1), Datum::Int64(7), Datum::String("x".into())]);
    assert_eq!(jt.rows[1], vec![Datum::Int64(1), Datum::String("a".into()), Datum::Int64(1), Datum::Int64(7), Datum::String("y".into())]);
    assert_eq!(jt.rows[2], vec![Datum::Int64(2), Datum::String("b".into()), Datum::Int64(0), Datum::Int64(7), Datum::Null]);

    // 7. ONLY_FULL_GROUP_BY enforcement
    exec_sess(&sql, &t, sid, "SET sql_mode = 'ONLY_FULL_GROUP_BY'").await;
    let err_gb = sql
        .execute(
            &t,
            QueryRequestOpts { session_id: Some(sid), ..Default::default() },
            "SELECT did, sal, COUNT(*) FROM emps GROUP BY did",
            &[],
        )
        .await;
    assert!(err_gb.is_err());
    let ok_any = exec_sess(&sql, &t, sid, "SELECT did, ANY_VALUE(sal), COUNT(*) FROM emps GROUP BY did").await;
    assert_eq!(ok_any.rows.len(), 1);
    exec_sess(&sql, &t, sid, "SET sql_mode = ''").await;
    assert_eq!(exec_sess(&sql, &t, sid, "SELECT did, sal, COUNT(*) FROM emps GROUP BY did").await.rows.len(), 1);

    // 8. USE INDEX / FORCE INDEX / IGNORE INDEX + KeyNotFound (1176)
    exec(&sql, &t, "CREATE TABLE h_t (id INT PRIMARY KEY, a INT, b INT, INDEX idx_a (a), INDEX idx_b (b))").await;
    exec(&sql, &t, "INSERT INTO h_t VALUES (1, 10, 20), (2, 10, 30)").await;
    let exp_force = exec(&sql, &t, "EXPLAIN SELECT * FROM h_t FORCE INDEX (idx_b) WHERE a = 10 AND b = 20").await;
    assert_eq!(exp_force.rows[0][6], Datum::String("idx_b".into()));
    let exp_ign = exec(&sql, &t, "EXPLAIN SELECT * FROM h_t IGNORE INDEX (idx_a, idx_b) WHERE a = 10 AND b = 20").await;
    assert_eq!(exp_ign.rows[0][4], Datum::String("ALL".into()));
    let bad_hint = sql
        .execute(&t, QueryRequestOpts::default(), "SELECT * FROM h_t USE INDEX (no_such_idx) WHERE a = 10", &[])
        .await
        .unwrap_err();
    assert_eq!(bad_hint.mysql_errno(), 1176);

    // 9. ENUM index-order pushdown (ordinal order: 'high' < 'med' < 'low', NOT alphabetical!)
    exec(&sql, &t, "CREATE TABLE enum_t (id INT PRIMARY KEY, pri ENUM('high', 'med', 'low') NOT NULL, INDEX idx_pri (pri))").await;
    exec(&sql, &t, "INSERT INTO enum_t VALUES (1, 'low'), (2, 'high'), (3, 'med')").await;
    let e_ord = exec(&sql, &t, "SELECT pri FROM enum_t ORDER BY pri ASC LIMIT 3").await;
    assert_eq!(
        e_ord.rows.iter().map(|r| r[0].to_string_lossy().unwrap()).collect::<Vec<_>>(),
        vec!["high", "med", "low"]
    );
    let e_desc = exec(&sql, &t, "SELECT pri FROM enum_t ORDER BY pri DESC LIMIT 3").await;
    assert_eq!(
        e_desc.rows.iter().map(|r| r[0].to_string_lossy().unwrap()).collect::<Vec<_>>(),
        vec!["low", "med", "high"]
    );
    let e_exp = exec(&sql, &t, "EXPLAIN SELECT pri FROM enum_t ORDER BY pri ASC LIMIT 3").await;
    assert_eq!(e_exp.rows[0][6], Datum::String("idx_pri".into()));
    assert!(!e_exp.rows[0][11].to_string_lossy().unwrap_or_default().contains("Using filesort"));

    // 10. Enriched ColumnMeta + EXPLAIN DML (INSERT/UPDATE/DELETE)
    let cm_res = exec(&sql, &t, "SELECT id AS eid, pri FROM enum_t e WHERE id = 1").await;
    assert_eq!(cm_res.columns[0].name, "eid");
    assert_eq!(cm_res.columns[0].org_name.as_deref(), Some("id"));
    assert_eq!(cm_res.columns[0].org_table.as_deref(), Some("enum_t"));
    assert_eq!(cm_res.columns[0].table.as_deref(), Some("e"));
    assert_ne!(cm_res.columns[0].flags & ColumnFlags::PRI_KEY, 0);
    assert_ne!(cm_res.columns[0].flags & ColumnFlags::NOT_NULL, 0);

    let exp_upd = exec(&sql, &t, "EXPLAIN UPDATE h_t SET b = 99 WHERE a = 10").await;
    assert_eq!(exp_upd.columns.len(), 12);
    assert_eq!(exp_upd.rows[0][1], Datum::String("UPDATE".into()));
    assert_eq!(exp_upd.rows[0][6], Datum::String("idx_a".into()));
    let exp_del = exec(&sql, &t, "EXPLAIN DELETE FROM h_t WHERE id = 1").await;
    assert_eq!(exp_del.rows[0][1], Datum::String("DELETE".into()));
    assert_eq!(exp_del.rows[0][6], Datum::String("PRIMARY".into()));
    let exp_ins = exec(&sql, &t, "EXPLAIN INSERT INTO h_t VALUES (9, 1, 2)").await;
    assert_eq!(exp_ins.rows[0][1], Datum::String("INSERT".into()));

    // 11. Session-scoped PREPARE isolation
    let s1 = sql.sessions.open(&t).unwrap();
    let s2 = sql.sessions.open(&t).unwrap();
    exec_sess(&sql, &t, s1, "PREPARE ps FROM 'SELECT ? + 10'").await;
    exec_sess(&sql, &t, s2, "PREPARE ps FROM 'SELECT ? + 20'").await;
    assert_eq!(exec_sess(&sql, &t, s1, "EXECUTE ps USING 5").await.rows, vec![vec![Datum::Int64(15)]]);
    assert_eq!(exec_sess(&sql, &t, s2, "EXECUTE ps USING 5").await.rows, vec![vec![Datum::Int64(25)]]);
    sql.close_session(&t, s1).unwrap();
    assert_eq!(exec_sess(&sql, &t, s2, "EXECUTE ps USING 5").await.rows, vec![vec![Datum::Int64(25)]]);
    sql.close_session(&t, s2).unwrap();

    // 12. Multi-statement script with BEGIN / COMMIT and BEGIN / ROLLBACK
    exec(&sql, &t, "CREATE TABLE scr (id INT PRIMARY KEY, v INT)").await;
    exec(&sql, &t, "BEGIN; INSERT INTO scr VALUES (1, 10); INSERT INTO scr VALUES (2, 20); COMMIT;").await;
    assert_eq!(exec(&sql, &t, "SELECT COUNT(*) FROM scr").await.rows, vec![vec![Datum::Int64(2)]]);
    exec(&sql, &t, "BEGIN; INSERT INTO scr VALUES (3, 30); ROLLBACK;").await;
    assert_eq!(exec(&sql, &t, "SELECT COUNT(*) FROM scr").await.rows, vec![vec![Datum::Int64(2)]]);

    // 13. Deadlock (1213) aborts and rolls back the ENTIRE interactive transaction!
    exec(&sql, &t, "CREATE TABLE dl (id INT PRIMARY KEY, v INT)").await;
    exec(&sql, &t, "INSERT INTO dl VALUES (1, 100), (2, 200)").await;
    let (tok1, _) = sql.txn_manager().begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    let (tok2, _) = sql.txn_manager().begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    let o1 = QueryRequestOpts { tx_id: Some(tok1.tx_id), ..Default::default() };
    let o2 = QueryRequestOpts { tx_id: Some(tok2.tx_id), ..Default::default() };
    // tx1 writes row 1; tx2 writes row 2
    sql.execute(&t, o1.clone(), "UPDATE dl SET v = 111 WHERE id = 1", &[]).await.unwrap();
    sql.execute(&t, o2.clone(), "UPDATE dl SET v = 222 WHERE id = 2", &[]).await.unwrap();
    // Cross-lock concurrently -> guaranteed deadlock!
    let (s1_arc, t1_c, o1_c) = (sql.clone(), t.clone(), o1.clone());
    let (s2_arc, t2_c, o2_c) = (sql.clone(), t.clone(), o2.clone());
    let h1 = tokio::spawn(async move { s1_arc.execute(&t1_c, o1_c, "UPDATE dl SET v = 122 WHERE id = 2", &[]).await });
    let h2 = tokio::spawn(async move { s2_arc.execute(&t2_c, o2_c, "UPDATE dl SET v = 211 WHERE id = 1", &[]).await });
    let (r1, r2) = tokio::join!(h1, h2);
    let (r1, r2) = (r1.unwrap(), r2.unwrap());
    let (victim_tx, survivor_tx) = match (&r1, &r2) {
        (Err(DbError::Deadlock), Ok(_)) => (tok1.tx_id, tok2.tx_id),
        (Ok(_), Err(DbError::Deadlock)) => (tok2.tx_id, tok1.tx_id),
        other => panic!("expected exactly one Deadlock and one Ok, got {other:?}"),
    };
    // Victim tx MUST be completely aborted/removed (not left alive with its earlier write!)
    let victim_commit = sql.txn_manager().commit(t.tenant_id, victim_tx, Durability::Sync, None).await;
    assert!(matches!(victim_commit, Err(DbError::TransactionNotFound(_))), "victim tx must be aborted: {victim_commit:?}");
    // Survivor commits cleanly!
    sql.txn_manager().commit(t.tenant_id, survivor_tx, Durability::Sync, None).await.unwrap();
    let final_dl = exec(&sql, &t, "SELECT id, v FROM dl ORDER BY id").await.rows;
    if survivor_tx == tok1.tx_id {
        assert_eq!(final_dl, vec![vec![Datum::Int64(1), Datum::Int64(111)], vec![Datum::Int64(2), Datum::Int64(122)]]);
    } else {
        assert_eq!(final_dl, vec![vec![Datum::Int64(1), Datum::Int64(211)], vec![Datum::Int64(2), Datum::Int64(222)]]);
    }

    sql.close_session(&t, sid).unwrap();
}

#[tokio::test]
async fn wave2_merged_hooks_async_locks_user_vars_tz_warnings_and_ddl() {
    let (_tmp, sql, t) = setup().await;
    let s1 = sql.sessions.open(&t).unwrap();
    let s2 = sql.sessions.open(&t).unwrap();

    // 1. Async GET_LOCK(name, timeout > 0) + IS_FREE_LOCK + IS_USED_LOCK + RELEASE_ALL_LOCKS!
    let c1_id = sql.sessions.conn_id(&t, s1).unwrap();
    assert_eq!(exec_sess(&sql, &t, s1, "SELECT CONNECTION_ID()").await.rows, vec![vec![Datum::UInt64(c1_id)]]);
    assert_eq!(exec_sess(&sql, &t, s1, "SELECT IS_FREE_LOCK('prisma_migrate')").await.rows, vec![vec![Datum::Int64(1)]]);
    assert_eq!(exec_sess(&sql, &t, s1, "SELECT GET_LOCK('prisma_migrate', 10)").await.rows, vec![vec![Datum::Int64(1)]]);
    assert_eq!(exec_sess(&sql, &t, s2, "SELECT IS_FREE_LOCK('prisma_migrate')").await.rows, vec![vec![Datum::Int64(0)]]);
    assert_eq!(exec_sess(&sql, &t, s2, "SELECT IS_USED_LOCK('prisma_migrate')").await.rows, vec![vec![Datum::Int64(c1_id as i64)]]);

    let sql_rel = sql.clone();
    let t_rel = t.clone();
    let rel_handle = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let r = exec_sess(&sql_rel, &t_rel, s1, "SELECT RELEASE_ALL_LOCKS()").await;
        assert_eq!(r.rows, vec![vec![Datum::Int64(1)]]);
    });
    // s2 waits asynchronously on current_thread runtime until s1 releases!
    let acquired = exec_sess(&sql, &t, s2, "SELECT GET_LOCK('prisma_migrate', 5)").await;
    rel_handle.await.unwrap();
    assert_eq!(acquired.rows, vec![vec![Datum::Int64(1)]]);
    // s1 times out with short timeout while s2 holds it
    assert_eq!(exec_sess(&sql, &t, s1, "SELECT GET_LOCK('prisma_migrate', 0.05)").await.rows, vec![vec![Datum::Int64(0)]]);
    // KILL CONNECTION <s2_conn_id> closes s2 and frees its lock!
    let c2_id = sql.sessions.conn_id(&t, s2).unwrap();
    exec_sess(&sql, &t, s1, &format!("KILL CONNECTION {c2_id}")).await;
    assert_eq!(exec_sess(&sql, &t, s1, "SELECT IS_FREE_LOCK('prisma_migrate')").await.rows, vec![vec![Datum::Int64(1)]]);

    // 2. User variables `@x` in SET, SELECT, WHERE, and EXECUTE ... USING @x
    exec_sess(&sql, &t, s1, "CREATE TABLE uv_t (id INT PRIMARY KEY, v INT)").await;
    exec_sess(&sql, &t, s1, "INSERT INTO uv_t VALUES (1, 10), (3, 30)").await;
    exec_sess(&sql, &t, s1, "SET @x = 1 + 2").await;
    assert_eq!(exec_sess(&sql, &t, s1, "SELECT @x + 1, @missing").await.rows, vec![vec![Datum::Int64(4), Datum::Null]]);
    assert_eq!(exec_sess(&sql, &t, s1, "SELECT v FROM uv_t WHERE id = @x").await.rows, vec![vec![Datum::Int64(30)]]);
    exec_sess(&sql, &t, s1, "PREPARE ps_uv FROM 'SELECT ? * 10'").await;
    assert_eq!(exec_sess(&sql, &t, s1, "EXECUTE ps_uv USING @x").await.rows, vec![vec![Datum::Int64(30)]]);
    exec_sess(&sql, &t, s1, "DEALLOCATE PREPARE ps_uv").await;

    // 3. Session time_zone: NOW(), CURDATE(), CURTIME(), UNIX_TIMESTAMP(), FROM_UNIXTIME(), TIMESTAMP cast!
    exec_sess(&sql, &t, s1, "SET time_zone = '+08:00'").await;
    let tz_diff = exec_sess(&sql, &t, s1, "SELECT TIMESTAMPDIFF(HOUR, UTC_TIMESTAMP(), NOW())").await;
    assert_eq!(tz_diff.rows, vec![vec![Datum::Int64(8)]]);
    assert_eq!(
        exec_sess(&sql, &t, s1, "SELECT UNIX_TIMESTAMP('2025-01-01 08:00:00')").await.rows,
        vec![vec![Datum::Int64(1_735_689_600)]]
    );
    assert_eq!(
        exec_sess(&sql, &t, s1, "SELECT DATE_FORMAT(FROM_UNIXTIME(1735689600), '%Y-%m-%d %H:%i:%s')").await.rows,
        vec![vec![Datum::String("2025-01-01 08:00:00".into())]]
    );
    let cast_ts = exec_sess(&sql, &t, s1, "SELECT CAST('2025-01-01 08:00:00' AS TIMESTAMP)").await;
    assert_eq!(cast_ts.rows[0][0].to_string_lossy().as_deref(), Some("2025-01-01 00:00:00.000000"));
    exec_sess(&sql, &t, s1, "SET time_zone = 'UTC'").await;

    // 4. GROUP_CONCAT max len + warning 1260 + SHOW WARNINGS / SHOW COUNT(*) WARNINGS + division by zero warning 1365
    exec_sess(&sql, &t, s1, "SET group_concat_max_len = 5").await;
    exec_sess(&sql, &t, s1, "CREATE TABLE gc_t (id INT PRIMARY KEY, s VARCHAR(16))").await;
    exec_sess(&sql, &t, s1, "INSERT INTO gc_t VALUES (1, 'aaa'), (2, 'bbb'), (3, 'ccc')").await;
    let gc_out = exec_sess(&sql, &t, s1, "SELECT GROUP_CONCAT(s ORDER BY id SEPARATOR ',') FROM gc_t").await;
    assert_eq!(gc_out.rows, vec![vec![Datum::String("aaa,b".into())]]);
    assert!(gc_out.warnings.iter().any(|w| w.code == 1260), "expected warning 1260: {:?}", gc_out.warnings);
    let sw = exec_sess(&sql, &t, s1, "SHOW WARNINGS").await;
    assert_eq!(sw.rows.len(), 1);
    assert_eq!(sw.rows[0][1], Datum::Int64(1260));
    assert_eq!(exec_sess(&sql, &t, s1, "SHOW COUNT(*) WARNINGS").await.rows, vec![vec![Datum::Int64(1)]]);
    // Next normal statement clears warnings; SELECT 1/0 produces warning 1365
    let div0 = exec_sess(&sql, &t, s1, "SELECT 1 / 0").await;
    assert_eq!(div0.rows, vec![vec![Datum::Null]]);
    assert_eq!(div0.warnings.len(), 1);
    assert_eq!(div0.warnings[0].code, 1365);
    let sw2 = exec_sess(&sql, &t, s1, "SHOW WARNINGS").await;
    assert_eq!(sw2.rows.len(), 1);
    assert_eq!(sw2.rows[0][1], Datum::Int64(1365));
    // INSERT IGNORE produces warning 1062
    let ins_ig = exec_sess(&sql, &t, s1, "INSERT IGNORE INTO gc_t VALUES (1, 'dup')").await;
    assert_eq!(ins_ig.warnings.len(), 1);
    assert_eq!(ins_ig.warnings[0].code, 1062);

    // 5. rows_changed vs rows_affected on UPDATE + tx_committed_implicitly on DDL inside explicit tx
    let u_same = exec_sess(&sql, &t, s1, "UPDATE gc_t SET s = 'aaa' WHERE id = 1").await;
    assert_eq!(u_same.rows_affected, 1);
    assert_eq!(u_same.rows_changed, Some(0));
    let u_diff = exec_sess(&sql, &t, s1, "UPDATE gc_t SET s = 'zzz' WHERE id = 1").await;
    assert_eq!(u_diff.rows_affected, 1);
    assert_eq!(u_diff.rows_changed, Some(1));
    let (tok, _) = sql.txn_manager().begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    let ddl_in_tx = sql.execute(
        &t,
        QueryRequestOpts { session_id: Some(s1), tx_id: Some(tok.tx_id), ..Default::default() },
        "CREATE TABLE impl_commit_t (id INT PRIMARY KEY)",
        &[],
    ).await.unwrap();
    assert!(ddl_in_tx.tx_committed_implicitly);

    // 6. ALTER TABLE CONVERT TO CHARACTER SET, ALTER INDEX INVISIBLE/VISIBLE, ANALYZE LOCAL TABLE t1, t2,
    //    CREATE VIEW WITH CHECK OPTION rejection, and CREATE TRIGGER with IF/ELSEIF/END IF + SIGNAL via `execute`!
    exec_sess(&sql, &t, s1, "CREATE TABLE ddl_w2 (id INT PRIMARY KEY, name VARCHAR(32), INDEX idx_n (name))").await;
    exec_sess(&sql, &t, s1, "ALTER TABLE ddl_w2 CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin").await;
    exec_sess(&sql, &t, s1, "ALTER TABLE ddl_w2 ALTER INDEX idx_n INVISIBLE").await;
    let idx_vis = exec_sess(&sql, &t, s1, "SHOW INDEX FROM ddl_w2 WHERE Key_name = 'idx_n'").await;
    assert_eq!(idx_vis.rows.len(), 1);
    assert_eq!(idx_vis.rows[0][13].as_str(), Some("NO"));
    exec_sess(&sql, &t, s1, "ALTER TABLE ddl_w2 ALTER INDEX idx_n VISIBLE").await;
    let idx_vis2 = exec_sess(&sql, &t, s1, "SHOW INDEX FROM ddl_w2 WHERE Key_name = 'idx_n'").await;
    assert_eq!(idx_vis2.rows[0][13].as_str(), Some("YES"));
    let an_out = exec_sess(&sql, &t, s1, "ANALYZE LOCAL TABLE ddl_w2, gc_t").await;
    assert_eq!(an_out.rows.len(), 2);
    let view_err = sql.execute(
        &t,
        QueryRequestOpts { session_id: Some(s1), ..Default::default() },
        "CREATE VIEW bad_v AS SELECT id FROM ddl_w2 WITH CHECK OPTION",
        &[],
    ).await.unwrap_err();
    assert!(matches!(view_err, DbError::Unsupported(_)), "expected Unsupported: {view_err:?}");

    sql.close_session(&t, s1).unwrap();
}

#[tokio::test]
async fn wave3_live_verification_11_bug_regressions() {
    let (_tmp, sql, t) = setup().await;
    let sid = sql.sessions.open(&t).unwrap();

    // Bug 1: information_schema_stats_expiry defaults to 86400 and persists session SET updates in SHOW VARIABLES
    let sv_def = exec_sess(&sql, &t, sid, "SHOW VARIABLES LIKE 'information_schema_stats_expiry'").await;
    assert_eq!(sv_def.rows, vec![vec![Datum::String("information_schema_stats_expiry".into()), Datum::String("86400".into())]]);
    exec_sess(&sql, &t, sid, "/*!80000 SET SESSION information_schema_stats_expiry=0 */").await;
    let sv = exec_sess(&sql, &t, sid, "SHOW VARIABLES LIKE 'information_schema_stats_expiry'").await;
    assert_eq!(sv.rows, vec![vec![Datum::String("information_schema_stats_expiry".into()), Datum::String("0".into())]]);

    // Bug 2: SHOW CREATE TABLE <view> delegates to SHOW CREATE VIEW (4 columns)
    exec_sess(&sql, &t, sid, "CREATE TABLE t_src (id INT PRIMARY KEY, a INT NOT NULL, note VARCHAR(5))").await;
    exec_sess(&sql, &t, sid, "INSERT INTO t_src VALUES (1, 10, 'hi'), (2, 20, 'ok')").await;
    exec_sess(&sql, &t, sid, "CREATE VIEW v_src AS SELECT id, a FROM t_src").await;
    let sct_v = exec_sess(&sql, &t, sid, "SHOW CREATE TABLE v_src").await;
    let scv_v = exec_sess(&sql, &t, sid, "SHOW CREATE VIEW v_src").await;
    assert_eq!(sct_v.columns.len(), 4);
    assert_eq!(sct_v.columns[0].name, "View");
    assert_eq!(sct_v.columns[1].name, "Create View");
    assert_eq!(sct_v.rows, scv_v.rows);

    // Bug 3: SET unique_checks=0 emits Note warning while enforcing unique constraints + LOCK TABLES READ LOCAL
    let uc0 = exec_sess(&sql, &t, sid, "SET unique_checks = 0").await;
    assert!(uc0.warnings.iter().any(|w| w.code == 1235), "expected Note(1235), got {:?}", uc0.warnings);
    let dup_err = sql.execute(
        &t,
        QueryRequestOpts { session_id: Some(sid), ..Default::default() },
        "INSERT INTO t_src VALUES (1, 99, 'dup')",
        &[],
    ).await.unwrap_err();
    assert_eq!(dup_err.mysql_errno(), 1062);
    exec_sess(&sql, &t, sid, "SET unique_checks = 1").await;
    exec_sess(&sql, &t, sid, "LOCK TABLES t_src READ LOCAL").await;
    assert_eq!(exec_sess(&sql, &t, sid, "SELECT COUNT(*) FROM t_src").await.rows, vec![vec![Datum::Int64(2)]]);
    exec_sess(&sql, &t, sid, "UNLOCK TABLES").await;

    // Bug 4: SHOW TRIGGERS & SHOW CREATE TRIGGER include trailing `;` before END and restore cleanly
    exec_sess(&sql, &t, sid, "CREATE TABLE t_log (msg VARCHAR(64))").await;
    exec_sess(
        &sql,
        &t,
        sid,
        "CREATE TRIGGER trg_ins AFTER INSERT ON t_src FOR EACH ROW BEGIN INSERT INTO t_log (msg) VALUES (CONCAT('id:', NEW.id)); END",
    ).await;
    let st = exec_sess(&sql, &t, sid, "SHOW TRIGGERS").await;
    let stmt_col = st.rows[0][3].as_str().unwrap();
    assert!(stmt_col.starts_with("BEGIN ") && stmt_col.ends_with("; END"), "bad SHOW TRIGGERS Statement: {stmt_col}");
    let sct = exec_sess(&sql, &t, sid, "SHOW CREATE TRIGGER trg_ins").await;
    let orig_ddl = sct.rows[0][2].as_str().unwrap().to_owned();
    assert!(orig_ddl.ends_with("; END"), "bad SHOW CREATE TRIGGER DDL: {orig_ddl}");
    // Replay dumped DDL after dropping trigger
    exec_sess(&sql, &t, sid, "DROP TRIGGER trg_ins").await;
    exec_sess(&sql, &t, sid, &orig_ddl).await;

    // Bug 6: FROM-less LATERAL evaluating non-projected outer column `s.a` (comma, CROSS JOIN, JOIN ON TRUE)
    for q in [
        "SELECT s.id, d.doubled FROM t_src s, LATERAL (SELECT s.a * 2 AS doubled) d ORDER BY s.id",
        "SELECT s.id, d.doubled FROM t_src s CROSS JOIN LATERAL (SELECT s.a * 2 AS doubled) d ORDER BY s.id",
        "SELECT s.id, d.doubled FROM t_src s JOIN LATERAL (SELECT s.a * 2 AS doubled) d ON TRUE ORDER BY s.id",
    ] {
        let out = exec_sess(&sql, &t, sid, q).await;
        assert_eq!(
            out.rows,
            vec![
                vec![Datum::Int64(1), Datum::Int64(20)],
                vec![Datum::Int64(2), Datum::Int64(40)],
            ],
            "failed for {q}"
        );
    }

    // Bug 7: ALTER TABLE table options (COMMENT, ENGINE, DEFAULT CHARSET, COLLATE, combined + ADD COLUMN)
    exec_sess(&sql, &t, sid, "CREATE TABLE t_opt (id INT PRIMARY KEY)").await;
    exec_sess(&sql, &t, sid, "ALTER TABLE t_opt COMMENT='ok'").await;
    exec_sess(&sql, &t, sid, "ALTER TABLE t_opt ENGINE=InnoDB").await;
    exec_sess(&sql, &t, sid, "ALTER TABLE t_opt DEFAULT CHARSET=utf8mb4").await;
    exec_sess(&sql, &t, sid, "ALTER TABLE t_opt COLLATE=utf8mb4_0900_ai_ci").await;
    exec_sess(&sql, &t, sid, "ALTER TABLE t_opt ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='combo'").await;
    exec_sess(&sql, &t, sid, "ALTER TABLE t_opt ADD COLUMN x INT, COMMENT='with_add'").await;
    let opt_ddl = exec_sess(&sql, &t, sid, "SHOW CREATE TABLE t_opt").await;
    assert!(opt_ddl.rows[0][1].as_str().unwrap().contains("COMMENT='with_add'"));
    let bad_opt = sql.execute(
        &t,
        QueryRequestOpts { session_id: Some(sid), ..Default::default() },
        "ALTER TABLE t_opt NOT_A_REAL_CLAUSE 123",
        &[],
    ).await.unwrap_err();
    assert_eq!(bad_opt.mysql_errno(), 1064);

    // Bug 8: FLOAT UNSIGNED, DOUBLE UNSIGNED, DECIMAL(5,2) UNSIGNED reject negatives with 1264 (22003)
    exec_sess(
        &sql,
        &t,
        sid,
        "CREATE TABLE t_uns (id INT PRIMARY KEY, fu FLOAT UNSIGNED, du DOUBLE UNSIGNED, decu DECIMAL(5,2) UNSIGNED)",
    ).await;
    exec_sess(&sql, &t, sid, "INSERT INTO t_uns VALUES (1, 1.5, 2.5, 999.99), (2, 0, -0.0, 0.00)").await;
    for bad_sql in [
        "INSERT INTO t_uns VALUES (3, -1.5, 1.0, 1.00)",
        "INSERT INTO t_uns VALUES (4, 1.5, -0.1, 1.00)",
        "INSERT INTO t_uns VALUES (5, 1.5, 1.0, -0.01)",
        "UPDATE t_uns SET fu = -2.0 WHERE id = 1",
        "UPDATE t_uns SET decu = -0.01 WHERE id = 1",
    ] {
        let e = sql.execute(
            &t,
            QueryRequestOpts { session_id: Some(sid), ..Default::default() },
            bad_sql,
            &[],
        ).await.unwrap_err();
        assert_eq!((e.mysql_errno(), e.sql_state()), (1264, "22003"), "expected 1264 for {bad_sql}, got {e:?}");
    }

    // Bug 9: Trigger SIGNAL SQLSTATE returns exact errno (1644 default or custom MYSQL_ERRNO) & SQLSTATE
    exec_sess(&sql, &t, sid, "CREATE TABLE t_sig (id INT PRIMARY KEY, v INT)").await;
    exec_sess(
        &sql,
        &t,
        sid,
        "CREATE TRIGGER trg_sig BEFORE INSERT ON t_sig FOR EACH ROW \
         BEGIN \
           IF NEW.v < -10 THEN SIGNAL SQLSTATE '45001' SET MESSAGE_TEXT = 'too_low', MYSQL_ERRNO = 5001; \
           ELSEIF NEW.v < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'neg'; \
           END IF; \
         END",
    ).await;
    let e1 = sql.execute(
        &t,
        QueryRequestOpts { session_id: Some(sid), ..Default::default() },
        "INSERT INTO t_sig VALUES (1, -5)",
        &[],
    ).await.unwrap_err();
    assert_eq!((e1.mysql_errno(), e1.sql_state(), e1.to_string().as_str()), (1644, "45000", "neg"));
    let e2 = sql.execute(
        &t,
        QueryRequestOpts { session_id: Some(sid), ..Default::default() },
        "INSERT INTO t_sig VALUES (2, -50)",
        &[],
    ).await.unwrap_err();
    assert_eq!((e2.mysql_errno(), e2.sql_state(), e2.to_string().as_str()), (5001, "45001", "too_low"));

    // Bug 10: ONLY_FULL_GROUP_BY returns 1055 (42000)
    exec_sess(&sql, &t, sid, "SET sql_mode = 'ONLY_FULL_GROUP_BY'").await;
    let e_ofgb = sql.execute(
        &t,
        QueryRequestOpts { session_id: Some(sid), ..Default::default() },
        "SELECT a, note FROM t_src GROUP BY a",
        &[],
    ).await.unwrap_err();
    assert_eq!((e_ofgb.mysql_errno(), e_ofgb.sql_state()), (1055, "42000"));

    // Bug 11: CHAR(5) metadata, omitted NOT NULL -> 1364, explicit NULL -> 1048, VARCHAR(5) overflow -> 1406,
    //         READ ONLY tx write -> 1792, whole-second DATETIME formatting without .000000
    exec_sess(&sql, &t, sid, "CREATE TABLE t_ch (id INT PRIMARY KEY, ch CHAR(5), vc VARCHAR(5))").await;
    exec_sess(&sql, &t, sid, "INSERT INTO t_ch VALUES (1, 'abc  ', 'hello')").await;
    let r_ch = exec_sess(&sql, &t, sid, "SELECT ch, vc FROM t_ch WHERE id = 1").await;
    assert_eq!(r_ch.columns[0].data_type, "CHAR(5)");
    assert_eq!(r_ch.columns[1].data_type, "VARCHAR(5)");
    assert_eq!(r_ch.rows[0][0], Datum::String("abc".into()));

    let e_nodef = sql.execute(
        &t,
        QueryRequestOpts { session_id: Some(sid), ..Default::default() },
        "INSERT INTO t_src (id) VALUES (99)",
        &[],
    ).await.unwrap_err();
    assert_eq!((e_nodef.mysql_errno(), e_nodef.sql_state()), (1364, "HY000"));

    let e_null = sql.execute(
        &t,
        QueryRequestOpts { session_id: Some(sid), ..Default::default() },
        "INSERT INTO t_src (id, a) VALUES (99, NULL)",
        &[],
    ).await.unwrap_err();
    assert_eq!((e_null.mysql_errno(), e_null.sql_state()), (1048, "23000"));

    let e_long = sql.execute(
        &t,
        QueryRequestOpts { session_id: Some(sid), ..Default::default() },
        "INSERT INTO t_ch VALUES (2, 'ok', '1234567890')",
        &[],
    ).await.unwrap_err();
    assert_eq!((e_long.mysql_errno(), e_long.sql_state()), (1406, "22001"));

    let (ro_tok, _) = sql.txn_manager().begin(&t, IsolationLevel::RepeatableRead, true).unwrap();
    let e_ro = sql.execute(
        &t,
        QueryRequestOpts { session_id: Some(sid), tx_id: Some(ro_tok.tx_id), ..Default::default() },
        "INSERT INTO t_ch VALUES (3, 'x', 'y')",
        &[],
    ).await.unwrap_err();
    assert_eq!((e_ro.mysql_errno(), e_ro.sql_state()), (1792, "25006"));
    sql.txn_manager().rollback(t.tenant_id, ro_tok.tx_id).await.unwrap();

    let r_dt = exec_sess(
        &sql,
        &t,
        sid,
        "SELECT TIMESTAMPADD(HOUR, 2, '2026-01-01 10:00:00'), \
                CONVERT_TZ('2026-01-01 10:00:00', 'UTC', '+08:00'), \
                ADDTIME('2026-01-01 10:00:00', '01:00:00'), \
                SUBTIME('2026-01-01 10:00:00', '01:00:00'), \
                DATE_ADD('2026-01-01 10:00:00', INTERVAL 2 HOUR), \
                DATE_SUB('2026-01-01 10:00:00', INTERVAL 2 HOUR), \
                TIMESTAMPADD(MICROSECOND, 5, '2026-01-01 10:00:00')",
    ).await;
    assert_eq!(r_dt.rows[0][0], Datum::String("2026-01-01 12:00:00".into()));
    assert_eq!(r_dt.rows[0][1], Datum::String("2026-01-01 18:00:00".into()));
    assert_eq!(r_dt.rows[0][2], Datum::String("2026-01-01 11:00:00".into()));
    assert_eq!(r_dt.rows[0][3], Datum::String("2026-01-01 09:00:00".into()));
    assert_eq!(r_dt.rows[0][4], Datum::String("2026-01-01 12:00:00".into()));
    assert_eq!(r_dt.rows[0][5], Datum::String("2026-01-01 08:00:00".into()));
    assert_eq!(r_dt.rows[0][6], Datum::String("2026-01-01 10:00:00.000005".into()));

    // View gaps for unmodified mysqldump 8.4.8 (SHOW [FULL] COLUMNS/FIELDS, DESCRIBE, LOCK TABLES READ LOCAL, view restore)
    let sf = exec_sess(&sql, &t, sid, "SHOW FIELDS FROM v_src").await;
    assert_eq!(sf.columns.len(), 6);
    assert_eq!(sf.rows.len(), 2);
    assert_eq!(sf.rows[0][0], Datum::String("id".into()));
    assert_eq!(sf.rows[1][0], Datum::String("a".into()));
    let sc_full = exec_sess(&sql, &t, sid, "SHOW FULL COLUMNS FROM v_src").await;
    assert_eq!(sc_full.columns.len(), 9);
    assert_eq!(sc_full.rows.len(), 2);
    let desc_v = exec_sess(&sql, &t, sid, "DESCRIBE v_src").await;
    assert_eq!(desc_v.columns.len(), 6);
    assert_eq!(desc_v.rows.len(), 2);
    // View with explicit column alias list + expression column (must not leak "ANY" type)
    exec_sess(&sql, &t, sid, "CREATE VIEW v_expr (k, doubled) AS SELECT id, a * 2 FROM t_src").await;
    let sf_expr = exec_sess(&sql, &t, sid, "SHOW FIELDS FROM v_expr").await;
    assert_eq!(sf_expr.rows.len(), 2);
    assert_eq!(sf_expr.rows[0][0], Datum::String("k".into()));
    assert_eq!(sf_expr.rows[1][0], Datum::String("doubled".into()));
    assert_ne!(sf_expr.rows[1][1].as_str().unwrap_or(""), "ANY");
    // LOCK TABLES <table + view> READ LOCAL (bare mysqldump without --single-transaction)
    exec_sess(&sql, &t, sid, "LOCK TABLES t_src READ LOCAL, v_src READ LOCAL").await;
    assert_eq!(exec_sess(&sql, &t, sid, "SELECT COUNT(*) FROM v_src").await.rows, vec![vec![Datum::Int64(2)]]);
    exec_sess(&sql, &t, sid, "UNLOCK TABLES").await;
    // mysqldump 8.4.8 view restore sequence (stand-in + DROP TABLE/VIEW + conditional comments)
    exec_sess(&sql, &t, sid, "DROP TABLE IF EXISTS v_restored").await;
    exec_sess(&sql, &t, sid, "/*!50001 DROP VIEW IF EXISTS v_restored */").await;
    exec_sess(&sql, &t, sid, "/*!50001 CREATE VIEW v_restored AS SELECT 1 AS id, 1 AS total */").await;
    exec_sess(&sql, &t, sid, "/*!50001 DROP VIEW IF EXISTS v_restored */").await;
    exec_sess(
        &sql,
        &t,
        sid,
        "/*!50001 CREATE ALGORITHM=UNDEFINED */ /*!50013 DEFINER=`root`@`%` SQL SECURITY DEFINER */ /*!50001 VIEW `v_restored` AS SELECT id, a FROM t_src */",
    ).await;
    assert_eq!(exec_sess(&sql, &t, sid, "SELECT COUNT(*) FROM v_restored").await.rows, vec![vec![Datum::Int64(2)]]);

    sql.close_session(&t, sid).unwrap();
}
