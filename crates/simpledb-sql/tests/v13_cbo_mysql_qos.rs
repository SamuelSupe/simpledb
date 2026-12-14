use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, Durability, TenantContext, TenantQuota};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PrimaryStorage, StorageEngine};
use simpledb_txn::TxnManager;
use std::sync::Arc;

async fn setup_engine() -> (Arc<PrimaryStorage>, Arc<SqlEngine>, TenantContext) {
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let primary = PrimaryStorage::open(cfg).await.unwrap();
    let engine: Arc<dyn StorageEngine> = primary.clone();
    let tenants = TenantRegistry::new(engine.clone());
    tenants.bootstrap().await.unwrap();
    let catalog = CatalogManager::new(engine.clone());
    let txn_mgr = TxnManager::new("cbo-test", TxnConfig::default(), engine.clone());
    let sql = SqlEngine::new(engine, txn_mgr, catalog, tenants, 256, 2000);
    (primary, sql, TenantContext::default_tenant())
}

fn opts() -> QueryRequestOpts {
    QueryRequestOpts {
        durability: Durability::Async,
        ..QueryRequestOpts::default()
    }
}

async fn exec(sql: &SqlEngine, t: &TenantContext, q: &str) -> Vec<Vec<Datum>> {
    sql.execute(t, opts(), q, &[]).await.unwrap().rows
}

#[tokio::test]
async fn test_analyze_table_cbo_histograms_and_multi_index_selection() {
    let (primary, sql, t) = setup_engine().await;
    exec(
        &sql,
        &t,
        "CREATE TABLE users (id BIGINT PRIMARY KEY, status VARCHAR(16), email_id BIGINT, score BIGINT, payload VARCHAR(64), INDEX idx_status (status, id), INDEX idx_email (email_id), INDEX idx_score (score))",
    )
    .await;

    // Skewed dataset: 240 rows with status='active', 10 rows with status='vip'; email_id unique; score 1..=250
    let mut vals = Vec::new();
    for i in 1..=250i64 {
        let status = if i <= 10 { "vip" } else { "active" };
        vals.push(format!(
            "({i}, '{status}', {}, {i}, 'user_payload_{i}')",
            i * 100
        ));
    }
    exec(
        &sql,
        &t,
        &format!("INSERT INTO users VALUES {}", vals.join(",")),
    )
    .await;

    // Run ANALYZE TABLE and verify MySQL-compatible status output + persisted TableStats
    let an = sql
        .execute(&t, opts(), "ANALYZE TABLE users", &[])
        .await
        .unwrap();
    assert_eq!(an.rows.len(), 1);
    assert_eq!(an.rows[0][1], Datum::String("analyze".into()));
    assert!(an.rows[0][3].as_str().unwrap().contains("250"));

    let tbl = sql
        .catalog()
        .get_table(t.tenant_id, "default", "users", None)
        .await
        .unwrap()
        .unwrap();
    let stats = sql
        .catalog()
        .get_table_stats(t.tenant_id, tbl.db_id, tbl.table_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stats.row_count, 250);
    let status_st = stats.columns.get("status").unwrap();
    assert_eq!(status_st.ndv, 2);
    assert!(
        status_st
            .mcv
            .iter()
            .any(
                |(d, c)| d.as_str().is_some_and(|s| s.eq_ignore_ascii_case("active")) && *c >= 200
            )
    );
    let score_st = stats.columns.get("score").unwrap();
    assert!(!score_st.histogram.is_empty());

    let parse_qb = |rows: Vec<Vec<Datum>>| -> serde_json::Value {
        let j: serde_json::Value =
            serde_json::from_str(&rows[0][0].to_string_lossy().unwrap()).unwrap();
        j["query_block"].clone()
    };

    // 1. Multi-index choice: status='active' (96%!) AND email_id=4200 (0.4%) -> CBO MUST pick idx_email!
    let qb1 = parse_qb(exec(&sql, &t, "EXPLAIN FORMAT=JSON SELECT payload FROM users WHERE status = 'active' AND email_id = 4200").await);
    assert_eq!(qb1["used_stats"], serde_json::json!(true));
    assert_eq!(qb1["key"], serde_json::json!("idx_email"));

    // 2. Skewed MCV check: status='active' (96% of table) -> CBO picks TableScan (ALL), NOT idx_status!
    let qb2 = parse_qb(
        exec(
            &sql,
            &t,
            "EXPLAIN FORMAT=JSON SELECT payload FROM users WHERE status = 'active'",
        )
        .await,
    );
    assert_eq!(qb2["access_type"], serde_json::json!("ALL"));

    // 3. Rare value check: status='vip' (4% of table) -> CBO picks idx_status!
    let qb3 = parse_qb(
        exec(
            &sql,
            &t,
            "EXPLAIN FORMAT=JSON SELECT payload FROM users WHERE status = 'vip'",
        )
        .await,
    );
    assert_eq!(qb3["key"], serde_json::json!("idx_status"));

    // 4. Histogram range selectivity: narrow range picks idx_score; wide range picks ALL
    let qb4 = parse_qb(
        exec(
            &sql,
            &t,
            "EXPLAIN FORMAT=JSON SELECT payload FROM users WHERE score >= 1 AND score <= 5",
        )
        .await,
    );
    assert_eq!(qb4["key"], serde_json::json!("idx_score"));

    let qb5 = parse_qb(
        exec(
            &sql,
            &t,
            "EXPLAIN FORMAT=JSON SELECT payload FROM users WHERE score >= 1 AND score <= 240",
        )
        .await,
    );
    assert_eq!(qb5["access_type"], serde_json::json!("ALL"));

    // Verify query results match exact expected counts
    let r = exec(&sql, &t, "SELECT COUNT(*) FROM users WHERE status = 'vip'").await;
    assert_eq!(r, vec![vec![Datum::Int64(10)]]);

    // Model an append past the end of a 1% sample. The primary key range
    // would need to test every status, even with a small ordered LIMIT.
    let mut sampled = (*stats).clone();
    sampled.row_count = sampled.sample_rows * 100;
    let filter = simpledb_sql::row_io::parse_single_expr("status = 'vip' AND id >= 251").unwrap();
    let choice = simpledb_sql::cbo::choose_access_path_cbo(
        &tbl,
        None,
        Some(&filter),
        Some(&sampled),
        sampled.row_count,
        |_| false,
    );
    assert!(
        matches!(choice.path, simpledb_sql::planner::AccessPath::IndexScan { index, .. } if index.name == "idx_status")
    );

    primary.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn test_hash_join_and_merge_join_correctness_and_explain() {
    let (primary, sql, t) = setup_engine().await;
    exec(
        &sql,
        &t,
        "CREATE TABLE lhs (id BIGINT PRIMARY KEY, k BIGINT, v VARCHAR(16))",
    )
    .await;
    exec(
        &sql,
        &t,
        "CREATE TABLE rhs (id BIGINT PRIMARY KEY, k BIGINT, tag VARCHAR(16))",
    )
    .await;

    let mut lv = Vec::new();
    let mut rv = Vec::new();
    for i in 1..=60i64 {
        lv.push(format!(
            "({i}, {}, 'L{i}')",
            if i % 10 == 0 {
                "NULL".into()
            } else {
                (i % 15).to_string()
            }
        ));
        if i <= 40 {
            rv.push(format!(
                "({i}, {}, 'R{i}')",
                if i % 10 == 0 {
                    "NULL".into()
                } else {
                    (i % 15).to_string()
                }
            ));
        }
    }
    exec(
        &sql,
        &t,
        &format!("INSERT INTO lhs VALUES {}", lv.join(",")),
    )
    .await;
    exec(
        &sql,
        &t,
        &format!("INSERT INTO rhs VALUES {}", rv.join(",")),
    )
    .await;
    exec(&sql, &t, "ANALYZE TABLE lhs").await;
    exec(&sql, &t, "ANALYZE TABLE rhs").await;

    // 1. PK-to-PK RIGHT JOIN (non-INLJ, both sides PK-sorted) -> MergeJoin!
    let ex_mj = exec(
        &sql,
        &t,
        "EXPLAIN SELECT lhs.id, rhs.tag FROM lhs RIGHT JOIN rhs ON lhs.id = rhs.id",
    )
    .await;
    let plan_txt = ex_mj
        .iter()
        .map(|r| format!("{:?}", r))
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        plan_txt.contains("MergeJoin"),
        "expected MergeJoin in EXPLAIN, got: {plan_txt}"
    );

    let r_right = exec(
        &sql,
        &t,
        "SELECT COUNT(*) FROM lhs RIGHT JOIN rhs ON lhs.id = rhs.id",
    )
    .await;
    assert_eq!(r_right, vec![vec![Datum::Int64(40)]]);

    // 2. Non-PK equi-join with duplicates & NULLs (HashJoin / MergeJoin must match SQL semantics)
    let r_inner = exec(
        &sql,
        &t,
        "SELECT COUNT(*) FROM lhs INNER JOIN rhs ON lhs.k = rhs.k",
    )
    .await;
    // Non-null keys in lhs: 54 rows (1..60 excluding 10,20,30,40,50,60).
    // Verify via nested-loop residual filter oracle (1=1 AND lhs.k = rhs.k)
    let r_oracle = exec(
        &sql,
        &t,
        "SELECT COUNT(*) FROM lhs JOIN rhs ON lhs.k + 0 = rhs.k + 0",
    )
    .await;
    assert_eq!(r_inner, r_oracle);

    let r_left = exec(
        &sql,
        &t,
        "SELECT COUNT(*) FROM lhs LEFT JOIN rhs ON lhs.k = rhs.k",
    )
    .await;
    let r_left_oracle = exec(
        &sql,
        &t,
        "SELECT COUNT(*) FROM lhs LEFT JOIN rhs ON lhs.k + 0 = rhs.k + 0",
    )
    .await;
    assert_eq!(r_left, r_left_oracle);

    // 3. LEFT JOIN with residual non-equi filter on PK-sorted tables
    let r_res = exec(&sql, &t, "SELECT lhs.id, rhs.tag FROM lhs LEFT JOIN rhs ON lhs.id = rhs.id AND rhs.id % 2 = 0 WHERE lhs.id <= 6 ORDER BY lhs.id").await;
    assert_eq!(
        r_res,
        vec![
            vec![Datum::Int64(1), Datum::Null],
            vec![Datum::Int64(2), Datum::String("R2".into())],
            vec![Datum::Int64(3), Datum::Null],
            vec![Datum::Int64(4), Datum::String("R4".into())],
            vec![Datum::Int64(5), Datum::Null],
            vec![Datum::Int64(6), Datum::String("R6".into())],
        ]
    );

    primary.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn test_correlated_subquery_unnesting_exists_in_and_scalar_agg() {
    let (primary, sql, t) = setup_engine().await;
    exec(&sql, &t, "CREATE TABLE cust (id BIGINT PRIMARY KEY, name VARCHAR(32), region VARCHAR(16), budget BIGINT)").await;
    exec(
        &sql,
        &t,
        "CREATE TABLE ord (id BIGINT PRIMARY KEY, cid BIGINT, region VARCHAR(16), amt BIGINT)",
    )
    .await;
    exec(&sql, &t, "INSERT INTO cust VALUES (1, 'Alice', 'US', 50), (2, 'Bob', 'US', 200), (3, 'Carol', 'EU', 100), (4, 'Dave', 'AP', 10)").await;
    exec(&sql, &t, "INSERT INTO ord VALUES (10, 1, 'US', 30), (11, 1, 'US', 40), (12, 2, 'US', 150), (13, 3, NULL, 80)").await;

    // 1. Correlated EXISTS & NOT EXISTS
    let ex = exec(&sql, &t, "SELECT name FROM cust c WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cid = c.id AND o.amt >= 40) ORDER BY c.id").await;
    assert_eq!(
        ex,
        vec![
            vec![Datum::String("Alice".into())],
            vec![Datum::String("Bob".into())],
            vec![Datum::String("Carol".into())]
        ]
    );

    let nex = exec(&sql, &t, "SELECT name FROM cust c WHERE NOT EXISTS (SELECT 1 FROM ord o WHERE o.cid = c.id) ORDER BY c.id").await;
    assert_eq!(nex, vec![vec![Datum::String("Dave".into())]]);

    // 2. Correlated IN & NOT IN with NULL semantics (Carol's order has region=NULL -> NOT IN must yield UNKNOWN = false!)
    let cin = exec(&sql, &t, "SELECT name FROM cust c WHERE c.region IN (SELECT o.region FROM ord o WHERE o.cid = c.id) ORDER BY c.id").await;
    assert_eq!(
        cin,
        vec![
            vec![Datum::String("Alice".into())],
            vec![Datum::String("Bob".into())]
        ]
    );

    let cnin = exec(&sql, &t, "SELECT name FROM cust c WHERE c.region NOT IN (SELECT o.region FROM ord o WHERE o.cid = c.id) ORDER BY c.id").await;
    // Alice & Bob match 'US' -> false; Carol's inner set has NULL -> UNKNOWN (false); Dave's inner set is empty -> TRUE!
    assert_eq!(cnin, vec![vec![Datum::String("Dave".into())]]);

    // 3. Correlated scalar aggregate in WHERE (Alice: 50 < SUM=70; Bob: 200 > SUM=150; Carol: 100 > SUM=80; Dave: SUM=NULL -> false)
    let cagg = exec(&sql, &t, "SELECT name FROM cust c WHERE c.budget > (SELECT SUM(o.amt) FROM ord o WHERE o.cid = c.id) ORDER BY c.id").await;
    assert_eq!(
        cagg,
        vec![
            vec![Datum::String("Bob".into())],
            vec![Datum::String("Carol".into())]
        ]
    );

    // COUNT(*) returns 0 for Dave (empty group!), so 1 > 0 is TRUE for Dave
    let ccnt = exec(&sql, &t, "SELECT name FROM cust c WHERE 1 > (SELECT COUNT(*) FROM ord o WHERE o.cid = c.id) ORDER BY c.id").await;
    assert_eq!(ccnt, vec![vec![Datum::String("Dave".into())]]);

    // 4. Correlated scalar aggregate in SELECT projection (empty group: COUNT -> 0, SUM -> NULL)
    let proj = exec(
        &sql,
        &t,
        "SELECT c.name, (SELECT COUNT(*) FROM ord o WHERE o.cid = c.id) AS cnt, (SELECT SUM(o.amt) FROM ord o WHERE o.cid = c.id) AS total FROM cust c ORDER BY c.id",
    )
    .await;
    assert_eq!(
        proj,
        vec![
            vec![
                Datum::String("Alice".into()),
                Datum::Int64(2),
                Datum::Int64(70)
            ],
            vec![
                Datum::String("Bob".into()),
                Datum::Int64(1),
                Datum::Int64(150)
            ],
            vec![
                Datum::String("Carol".into()),
                Datum::Int64(1),
                Datum::Int64(80)
            ],
            vec![Datum::String("Dave".into()), Datum::Int64(0), Datum::Null],
        ]
    );

    primary.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn test_mysql_multitable_update_delete_join_returning_and_online_alter() {
    let (primary, sql, t) = setup_engine().await;
    exec(&sql, &t, "CREATE TABLE accts (id BIGINT PRIMARY KEY, name VARCHAR(32), bal BIGINT, legacy VARCHAR(16), INDEX idx_name (name))").await;
    exec(
        &sql,
        &t,
        "CREATE TABLE bonus (aid BIGINT PRIMARY KEY, delta BIGINT, flag INT)",
    )
    .await;

    // 1. INSERT ... RETURNING
    let ins_ret = exec(
        &sql,
        &t,
        "INSERT INTO accts (id, name, bal, legacy) VALUES (1, 'Alice', 100, 'x'), (2, 'Bob', 200, 'y'), (3, 'Carol', 300, 'z') RETURNING id, name, bal",
    )
    .await;
    assert_eq!(ins_ret.len(), 3);
    assert_eq!(
        ins_ret[0],
        vec![
            Datum::Int64(1),
            Datum::String("Alice".into()),
            Datum::Int64(100)
        ]
    );

    exec(&sql, &t, "INSERT INTO bonus VALUES (1, 50, 1), (2, 25, 0)").await;

    // 2. Multi-table UPDATE ... JOIN
    let upd_out = sql
        .execute(&t, opts(), "UPDATE accts a JOIN bonus b ON a.id = b.aid SET a.bal = a.bal + b.delta WHERE b.flag = 1", &[])
        .await
        .unwrap();
    assert_eq!(upd_out.rows_affected, 1);
    assert_eq!(
        exec(&sql, &t, "SELECT id, bal FROM accts ORDER BY id").await,
        vec![
            vec![Datum::Int64(1), Datum::Int64(150)],
            vec![Datum::Int64(2), Datum::Int64(200)],
            vec![Datum::Int64(3), Datum::Int64(300)],
        ]
    );

    // 3. UPDATE ... RETURNING
    let upd_ret = exec(
        &sql,
        &t,
        "UPDATE accts SET bal = bal + 10 WHERE id = 2 RETURNING id, bal",
    )
    .await;
    assert_eq!(upd_ret, vec![vec![Datum::Int64(2), Datum::Int64(210)]]);

    // 4. Multi-table DELETE ... JOIN
    let del_out = sql
        .execute(
            &t,
            opts(),
            "DELETE a FROM accts a JOIN bonus b ON a.id = b.aid WHERE b.flag = 0",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(del_out.rows_affected, 1);
    assert_eq!(
        exec(&sql, &t, "SELECT id FROM accts ORDER BY id").await,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(3)]]
    );

    // 5. DELETE ... RETURNING
    let del_ret = exec(
        &sql,
        &t,
        "DELETE FROM accts WHERE id = 3 RETURNING id, name",
    )
    .await;
    assert_eq!(
        del_ret,
        vec![vec![Datum::Int64(3), Datum::String("Carol".into())]]
    );

    // 6. Online ALTER TABLE: MODIFY, CHANGE, RENAME COLUMN, ALTER COLUMN SET DEFAULT, DROP COLUMN, RENAME INDEX, RENAME TABLE
    exec(
        &sql,
        &t,
        "ALTER TABLE accts MODIFY COLUMN name VARCHAR(128) NOT NULL",
    )
    .await;
    exec(
        &sql,
        &t,
        "ALTER TABLE accts CHANGE COLUMN bal balance BIGINT NOT NULL DEFAULT 0",
    )
    .await;
    exec(
        &sql,
        &t,
        "ALTER TABLE accts RENAME COLUMN name TO full_name",
    )
    .await;
    exec(
        &sql,
        &t,
        "ALTER TABLE accts ALTER COLUMN balance SET DEFAULT 42",
    )
    .await;
    exec(&sql, &t, "ALTER TABLE accts DROP COLUMN legacy").await;
    exec(
        &sql,
        &t,
        "ALTER TABLE accts RENAME INDEX idx_name TO idx_full_name",
    )
    .await;
    exec(&sql, &t, "ALTER TABLE accts RENAME TO accounts").await;

    // Insert with new default and query using renamed column & table & index
    exec(
        &sql,
        &t,
        "INSERT INTO accounts (id, full_name) VALUES (9, 'Zoe')",
    )
    .await;
    let rows = exec(
        &sql,
        &t,
        "SELECT id, full_name, balance FROM accounts ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![
                Datum::Int64(1),
                Datum::String("Alice".into()),
                Datum::Int64(150)
            ],
            vec![
                Datum::Int64(9),
                Datum::String("Zoe".into()),
                Datum::Int64(42)
            ],
        ]
    );
    let idxs = exec(&sql, &t, "SHOW INDEX FROM accounts").await;
    assert!(
        idxs.iter()
            .any(|r| r[2] == Datum::String("idx_full_name".into()))
    );

    primary.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn test_information_schema_show_views_and_sql_prepared_statements() {
    let (primary, sql, t) = setup_engine().await;
    exec(
        &sql,
        &t,
        "CREATE TABLE parent (id BIGINT PRIMARY KEY, title VARCHAR(64), INDEX idx_title (title))",
    )
    .await;
    exec(&sql, &t, "CREATE TABLE child (id BIGINT PRIMARY KEY, pid BIGINT, FOREIGN KEY (pid) REFERENCES parent(id))").await;
    exec(
        &sql,
        &t,
        "CREATE VIEW v_parent AS SELECT id, title FROM parent",
    )
    .await;
    exec(
        &sql,
        &t,
        "INSERT INTO parent VALUES (1, 'alpha'), (2, 'beta')",
    )
    .await;
    exec(&sql, &t, "ANALYZE TABLE parent").await;

    // INFORMATION_SCHEMA virtual views
    let sch = exec(
        &sql,
        &t,
        "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA",
    )
    .await;
    assert!(sch.iter().any(|r| r[0] == Datum::String("default".into())));

    let tbls = exec(&sql, &t, "SELECT TABLE_NAME, TABLE_TYPE, TABLE_ROWS FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'default' ORDER BY TABLE_NAME").await;
    assert!(
        tbls.iter()
            .any(|r| r[0] == Datum::String("parent".into()) && r[2] == Datum::Int64(2))
    );
    assert!(
        tbls.iter()
            .any(|r| r[0] == Datum::String("v_parent".into())
                && r[1] == Datum::String("VIEW".into()))
    );

    let cols = exec(&sql, &t, "SELECT COLUMN_NAME, COLUMN_KEY FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'parent' ORDER BY ORDINAL_POSITION").await;
    assert_eq!(
        cols,
        vec![
            vec![Datum::String("id".into()), Datum::String("PRI".into())],
            vec![Datum::String("title".into()), Datum::String("MUL".into())],
        ]
    );

    let stats = exec(&sql, &t, "SELECT INDEX_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_NAME = 'parent'").await;
    assert!(
        stats
            .iter()
            .any(|r| r[0] == Datum::String("idx_title".into()))
    );

    let refs = exec(
        &sql,
        &t,
        "SELECT TABLE_NAME, REFERENCED_TABLE_NAME FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS",
    )
    .await;
    assert_eq!(
        refs,
        vec![vec![
            Datum::String("child".into()),
            Datum::String("parent".into())
        ]]
    );

    let views = exec(&sql, &t, "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.VIEWS").await;
    assert_eq!(views, vec![vec![Datum::String("v_parent".into())]]);

    let engs = exec(&sql, &t, "SELECT ENGINE FROM INFORMATION_SCHEMA.ENGINES").await;
    assert!(!engs.is_empty());

    // SHOW views & DESCRIBE
    assert_eq!(exec(&sql, &t, "DESCRIBE parent").await.len(), 2);
    assert!(
        !exec(&sql, &t, "SHOW TABLE STATUS LIKE 'par%'")
            .await
            .is_empty()
    );
    assert!(!exec(&sql, &t, "SHOW ENGINES").await.is_empty());
    assert!(
        !exec(&sql, &t, "SHOW VARIABLES LIKE '%version%'")
            .await
            .is_empty()
    );
    assert!(!exec(&sql, &t, "SHOW STATUS").await.is_empty());
    assert_eq!(
        exec(&sql, &t, "SHOW CREATE DATABASE default").await.len(),
        1
    );

    // SQL-level PREPARE / EXECUTE / DEALLOCATE
    exec(
        &sql,
        &t,
        "PREPARE find_parent FROM 'SELECT id, title FROM parent WHERE id = ?'",
    )
    .await;
    let r1 = exec(&sql, &t, "EXECUTE find_parent USING 2").await;
    assert_eq!(
        r1,
        vec![vec![Datum::Int64(2), Datum::String("beta".into())]]
    );
    let r2 = sql
        .execute(&t, opts(), "EXECUTE find_parent", &[Datum::Int64(1)])
        .await
        .unwrap()
        .rows;
    assert_eq!(
        r2,
        vec![vec![Datum::Int64(1), Datum::String("alpha".into())]]
    );
    exec(&sql, &t, "DEALLOCATE PREPARE find_parent").await;
    assert!(
        sql.execute(&t, opts(), "EXECUTE find_parent USING 1", &[])
            .await
            .is_err()
    );

    primary.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn test_qos_memory_quota_and_statement_timeout() {
    let (primary, sql, mut t) = setup_engine().await;
    exec(
        &sql,
        &t,
        "CREATE TABLE nums (id BIGINT PRIMARY KEY, pad VARCHAR(256))",
    )
    .await;
    let mut vals = Vec::new();
    for i in 1..=120i64 {
        vals.push(format!("({i}, '{}')", "x".repeat(200)));
    }
    exec(
        &sql,
        &t,
        &format!("INSERT INTO nums VALUES {}", vals.join(",")),
    )
    .await;

    // 1. Tight query memory quota triggers QueryLimitExceeded AND leaks 0 bytes afterward
    t.quota = TenantQuota {
        max_query_memory_bytes: 8 * 1024,
        max_tenant_memory_bytes: 16 * 1024,
        ..TenantQuota::default()
    };
    let err = sql
        .execute(
            &t,
            opts(),
            "SELECT a.id, b.id, a.pad FROM nums a JOIN nums b ON a.id < b.id",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, DbError::QueryLimitExceeded(_)),
        "expected QueryLimitExceeded, got {err:?}"
    );
    assert_eq!(
        sql.tenant_memory_in_use(t.tenant_id),
        0,
        "tenant memory counter must return to 0 on Drop"
    );

    // 2. Statement timeout via QueryRequestOpts.timeout_ms & /*+ MAX_EXECUTION_TIME(1) */ hint
    t.quota = TenantQuota::default();
    let to_opts = QueryRequestOpts {
        timeout_ms: Some(1),
        ..opts()
    };
    let to_err = sql
        .execute(
            &t,
            to_opts,
            "SELECT COUNT(*) FROM nums a CROSS JOIN nums b CROSS JOIN nums c",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(to_err, DbError::QueryLimitExceeded(_)),
        "expected timeout QueryLimitExceeded, got {to_err:?}"
    );

    let hint_err = sql
        .execute(
            &t,
            opts(),
            "SELECT /*+ MAX_EXECUTION_TIME(1) */ COUNT(*) FROM nums a CROSS JOIN nums b CROSS JOIN nums c",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(hint_err, DbError::QueryLimitExceeded(_)),
        "expected hint timeout QueryLimitExceeded, got {hint_err:?}"
    );
    assert_eq!(sql.tenant_memory_in_use(t.tenant_id), 0);

    primary.graceful_shutdown().await.unwrap();
}
