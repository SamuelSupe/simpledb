use std::sync::Arc;

use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, TenantContext};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;

async fn setup_engine() -> (tempfile::TempDir, Arc<SqlEngine>, TenantContext) {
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
    let (_, key) = tenants.create_tenant("phase3".into(), None).await.unwrap();
    let tenant = tenants
        .authenticate("phase3", Some(&key), true)
        .await
        .unwrap();
    let catalog = CatalogManager::new(engine.clone());
    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone());
    let sql = SqlEngine::new(engine, txn_mgr, catalog, tenants, 8192, 500);
    (tmp, sql, tenant)
}

fn default_opts() -> QueryRequestOpts {
    QueryRequestOpts::default()
}

async fn exec(sql: &SqlEngine, tenant: &TenantContext, q: &str) -> simpledb_sql::ExecutionOutput {
    sql.execute(tenant, default_opts(), q, &[])
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {q}\nerr: {e}"))
}

#[tokio::test]
async fn test_explain_tabular_and_json() {
    let (_tmp, sql, t) = setup_engine().await;
    exec(
        &sql,
        &t,
        "CREATE TABLE items (id INT PRIMARY KEY, sku VARCHAR(64), price INT, KEY idx_sku (sku))",
    )
    .await;
    exec(
        &sql,
        &t,
        "INSERT INTO items VALUES (1, 'A-1', 100), (2, 'B-2', 200)",
    )
    .await;

    let tab = exec(&sql, &t, "EXPLAIN SELECT * FROM items WHERE sku = 'A-1'").await;
    assert_eq!(tab.columns[0].name, "Plan");
    assert_eq!(tab.columns.len(), 7);
    assert!(
        tab.rows[0][0]
            .to_string_lossy()
            .unwrap()
            .contains("IndexScan(items USING idx_sku)")
    );
    assert_eq!(tab.rows[0][3], Datum::String("ref".into()));
    assert_eq!(tab.rows[0][5], Datum::String("idx_sku".into()));

    let jout = exec(
        &sql,
        &t,
        "EXPLAIN FORMAT=JSON SELECT id, ROW_NUMBER() OVER (ORDER BY price) FROM items WHERE id = 1",
    )
    .await;
    assert_eq!(jout.columns[0].name, "EXPLAIN");
    let raw_json = jout.rows[0][0].to_string_lossy().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&raw_json).expect("valid EXPLAIN JSON");
    assert_eq!(parsed["query_block"]["table"], "items");
    assert_eq!(parsed["query_block"]["access_type"], "const");
    assert_eq!(parsed["query_block"]["key"], "PRIMARY");
    assert_eq!(parsed["query_block"]["has_window"], true);
}

#[tokio::test]
async fn test_correlated_subqueries_and_set_operations() {
    let (_tmp, sql, t) = setup_engine().await;
    exec(
        &sql,
        &t,
        "CREATE TABLE depts (id INT PRIMARY KEY, name VARCHAR(32))",
    )
    .await;
    exec(
        &sql,
        &t,
        "CREATE TABLE emps (id INT PRIMARY KEY, dept_id INT, name VARCHAR(32), salary INT)",
    )
    .await;
    exec(
        &sql,
        &t,
        "INSERT INTO depts VALUES (1, 'Eng'), (2, 'Sales'), (3, 'Empty')",
    )
    .await;
    exec(
        &sql,
        &t,
        "INSERT INTO emps VALUES (1, 1, 'Alice', 200), (2, 1, 'Bob', 150), (3, 2, 'Cara', 180)",
    )
    .await;

    // Correlated EXISTS
    let r = exec(&sql, &t, "SELECT d.name FROM depts d WHERE EXISTS (SELECT 1 FROM emps e WHERE e.dept_id = d.id) ORDER BY d.id").await;
    assert_eq!(
        r.rows,
        vec![
            vec![Datum::String("Eng".into())],
            vec![Datum::String("Sales".into())]
        ]
    );

    // Correlated NOT EXISTS
    let r = exec(
        &sql,
        &t,
        "SELECT d.name FROM depts d WHERE NOT EXISTS (SELECT 1 FROM emps e WHERE e.dept_id = d.id)",
    )
    .await;
    assert_eq!(r.rows, vec![vec![Datum::String("Empty".into())]]);

    // Correlated scalar subquery in WHERE (employees earning strictly above their dept average)
    let r = exec(&sql, &t, "SELECT e.name FROM emps e WHERE e.salary > (SELECT AVG(e2.salary) FROM emps e2 WHERE e2.dept_id = e.dept_id)").await;
    assert_eq!(r.rows, vec![vec![Datum::String("Alice".into())]]);

    // Correlated scalar subquery in SELECT projection
    let r = exec(&sql, &t, "SELECT d.name, (SELECT COUNT(*) FROM emps e WHERE e.dept_id = d.id) AS cnt FROM depts d ORDER BY d.id").await;
    assert_eq!(
        r.rows,
        vec![
            vec![Datum::String("Eng".into()), Datum::Int64(2)],
            vec![Datum::String("Sales".into()), Datum::Int64(1)],
            vec![Datum::String("Empty".into()), Datum::Int64(0)],
        ]
    );

    // Set operations: UNION, UNION ALL, INTERSECT, EXCEPT
    let u = exec(
        &sql,
        &t,
        "SELECT dept_id FROM emps UNION SELECT id FROM depts ORDER BY 1",
    )
    .await;
    assert_eq!(
        u.rows,
        vec![
            vec![Datum::Int64(1)],
            vec![Datum::Int64(2)],
            vec![Datum::Int64(3)]
        ]
    );

    let ua = exec(
        &sql,
        &t,
        "SELECT dept_id FROM emps UNION ALL SELECT id FROM depts",
    )
    .await;
    assert_eq!(ua.rows.len(), 6);

    let inter = exec(
        &sql,
        &t,
        "SELECT id FROM depts INTERSECT SELECT dept_id FROM emps ORDER BY 1",
    )
    .await;
    assert_eq!(
        inter.rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]
    );

    let exc = exec(
        &sql,
        &t,
        "SELECT id FROM depts EXCEPT SELECT dept_id FROM emps",
    )
    .await;
    assert_eq!(exc.rows, vec![vec![Datum::Int64(3)]]);
}

#[tokio::test]
async fn test_cte_and_recursive_cte() {
    let (_tmp, sql, t) = setup_engine().await;
    exec(
        &sql,
        &t,
        "CREATE TABLE org (id INT PRIMARY KEY, parent_id INT, name VARCHAR(32))",
    )
    .await;
    exec(&sql, &t, "INSERT INTO org VALUES (1, NULL, 'CEO'), (2, 1, 'VP_Eng'), (3, 1, 'VP_Sales'), (4, 2, 'Staff_Eng'), (5, 4, 'Senior_Eng')").await;

    // Non-recursive multi-CTE
    let r = exec(&sql, &t, "WITH vps AS (SELECT id, name FROM org WHERE parent_id = 1), eng_vp AS (SELECT id FROM vps WHERE name = 'VP_Eng') SELECT o.name FROM org o JOIN eng_vp e ON o.parent_id = e.id").await;
    assert_eq!(r.rows, vec![vec![Datum::String("Staff_Eng".into())]]);

    // Recursive counter 1..5
    let cnt = exec(&sql, &t, "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 5) SELECT n FROM seq ORDER BY n").await;
    assert_eq!(
        cnt.rows,
        vec![
            vec![Datum::Int64(1)],
            vec![Datum::Int64(2)],
            vec![Datum::Int64(3)],
            vec![Datum::Int64(4)],
            vec![Datum::Int64(5)],
        ]
    );

    // Recursive hierarchical tree walk under VP_Eng (id=2)
    let tree = exec(&sql, &t, "WITH RECURSIVE sub(id, name, lvl) AS (SELECT id, name, 0 FROM org WHERE id = 2 UNION ALL SELECT o.id, o.name, s.lvl + 1 FROM org o JOIN sub s ON o.parent_id = s.id) SELECT name, lvl FROM sub ORDER BY lvl").await;
    assert_eq!(
        tree.rows,
        vec![
            vec![Datum::String("VP_Eng".into()), Datum::Int64(0)],
            vec![Datum::String("Staff_Eng".into()), Datum::Int64(1)],
            vec![Datum::String("Senior_Eng".into()), Datum::Int64(2)],
        ]
    );
}

#[tokio::test]
async fn test_window_functions() {
    let (_tmp, sql, t) = setup_engine().await;
    exec(
        &sql,
        &t,
        "CREATE TABLE scores (id INT PRIMARY KEY, dept VARCHAR(16), score INT)",
    )
    .await;
    exec(&sql, &t, "INSERT INTO scores VALUES (1, 'A', 100), (2, 'A', 100), (3, 'A', 80), (4, 'B', 90), (5, 'B', 70)").await;

    let r = exec(&sql, &t, "SELECT id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score DESC, id ASC) AS rn, RANK() OVER (PARTITION BY dept ORDER BY score DESC) AS rk, DENSE_RANK() OVER (PARTITION BY dept ORDER BY score DESC) AS drk, SUM(score) OVER (PARTITION BY dept ORDER BY id ASC) AS running_sum, LAG(score, 1, 0) OVER (PARTITION BY dept ORDER BY id ASC) AS prev_score, LEAD(score, 1, -1) OVER (PARTITION BY dept ORDER BY id ASC) AS next_score FROM scores ORDER BY id").await;

    assert_eq!(r.rows.len(), 5);
    // Row id=1 (dept A, 100): rn=1, rk=1, drk=1, running_sum=100, prev=0, next=100
    assert_eq!(r.rows[0][0], Datum::Int64(1));
    assert_eq!(r.rows[0][1], Datum::Int64(1));
    assert_eq!(r.rows[0][2], Datum::Int64(1));
    assert_eq!(r.rows[0][3], Datum::Int64(1));
    assert_eq!(r.rows[0][4].as_i64(), Some(100));
    assert_eq!(r.rows[0][5], Datum::Int64(0));
    assert_eq!(r.rows[0][6], Datum::Int64(100));

    // Row id=2 (dept A, 100): rn=2, rk=1, drk=1, running_sum=200
    assert_eq!(r.rows[1][1], Datum::Int64(2));
    assert_eq!(r.rows[1][2], Datum::Int64(1));
    assert_eq!(r.rows[1][3], Datum::Int64(1));
    assert_eq!(r.rows[1][4].as_i64(), Some(200));

    // Row id=3 (dept A, 80): rn=3, rk=3, drk=2, running_sum=280, next=-1
    assert_eq!(r.rows[2][1], Datum::Int64(3));
    assert_eq!(r.rows[2][2], Datum::Int64(3));
    assert_eq!(r.rows[2][3], Datum::Int64(2));
    assert_eq!(r.rows[2][4].as_i64(), Some(280));
    assert_eq!(r.rows[2][6], Datum::Int64(-1));

    // Sliding window frame ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
    let f = exec(&sql, &t, "SELECT id, SUM(score) OVER (PARTITION BY dept ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS win_sum FROM scores WHERE dept = 'A' ORDER BY id").await;
    assert_eq!(f.rows[0][1].as_i64(), Some(200)); // 100+100
    assert_eq!(f.rows[1][1].as_i64(), Some(280)); // 100+100+80
    assert_eq!(f.rows[2][1].as_i64(), Some(180)); // 100+80
}

#[tokio::test]
async fn test_views_and_triggers() {
    let (_tmp, sql, t) = setup_engine().await;
    exec(
        &sql,
        &t,
        "CREATE TABLE accounts (id INT PRIMARY KEY, owner VARCHAR(64), balance INT)",
    )
    .await;
    exec(&sql, &t, "CREATE TABLE audit_log (id INT PRIMARY KEY AUTO_INCREMENT, action VARCHAR(32), acct_id INT, detail VARCHAR(64))").await;

    // BEFORE INSERT trigger normalizes owner to UPPERCASE
    exec(&sql, &t, "CREATE TRIGGER trg_acct_upper BEFORE INSERT ON accounts FOR EACH ROW SET NEW.owner = UPPER(NEW.owner)").await;
    // AFTER INSERT trigger logs creation
    exec(&sql, &t, "CREATE TRIGGER trg_acct_ins AFTER INSERT ON accounts FOR EACH ROW INSERT INTO audit_log (action, acct_id, detail) VALUES ('INS', NEW.id, NEW.owner)").await;
    // AFTER UPDATE trigger logs balance delta
    exec(&sql, &t, "CREATE TRIGGER trg_acct_upd AFTER UPDATE ON accounts FOR EACH ROW INSERT INTO audit_log (action, acct_id, detail) VALUES ('UPD', NEW.id, CONCAT(OLD.balance, '->', NEW.balance))").await;
    // AFTER DELETE trigger logs deletion
    exec(&sql, &t, "CREATE TRIGGER trg_acct_del AFTER DELETE ON accounts FOR EACH ROW INSERT INTO audit_log (action, acct_id, detail) VALUES ('DEL', OLD.id, OLD.owner)").await;

    exec(
        &sql,
        &t,
        "INSERT INTO accounts VALUES (1, 'alice', 500), (2, 'bob', 50)",
    )
    .await;
    let accts = exec(&sql, &t, "SELECT owner FROM accounts ORDER BY id").await;
    assert_eq!(
        accts.rows,
        vec![
            vec![Datum::String("ALICE".into())],
            vec![Datum::String("BOB".into())]
        ]
    );

    exec(&sql, &t, "UPDATE accounts SET balance = 750 WHERE id = 1").await;
    exec(&sql, &t, "DELETE FROM accounts WHERE id = 2").await;

    let logs = exec(
        &sql,
        &t,
        "SELECT action, acct_id, detail FROM audit_log ORDER BY id",
    )
    .await;
    assert_eq!(
        logs.rows,
        vec![
            vec![
                Datum::String("INS".into()),
                Datum::Int64(1),
                Datum::String("ALICE".into())
            ],
            vec![
                Datum::String("INS".into()),
                Datum::Int64(2),
                Datum::String("BOB".into())
            ],
            vec![
                Datum::String("UPD".into()),
                Datum::Int64(1),
                Datum::String("500->750".into())
            ],
            vec![
                Datum::String("DEL".into()),
                Datum::Int64(2),
                Datum::String("BOB".into())
            ],
        ]
    );

    // Views: CREATE VIEW, SHOW FULL TABLES, query view, CREATE OR REPLACE VIEW, DROP VIEW
    exec(
        &sql,
        &t,
        "CREATE VIEW rich_accounts AS SELECT id, owner, balance FROM accounts WHERE balance >= 500",
    )
    .await;
    let ft = exec(&sql, &t, "SHOW FULL TABLES").await;
    assert!(
        ft.rows
            .iter()
            .any(|r| r[0] == Datum::String("accounts".into())
                && r[1] == Datum::String("BASE TABLE".into()))
    );
    assert!(
        ft.rows
            .iter()
            .any(|r| r[0] == Datum::String("rich_accounts".into())
                && r[1] == Datum::String("VIEW".into()))
    );

    let vr = exec(&sql, &t, "SELECT owner, balance FROM rich_accounts").await;
    assert_eq!(
        vr.rows,
        vec![vec![Datum::String("ALICE".into()), Datum::Int64(750)]]
    );

    let vexp = exec(&sql, &t, "EXPLAIN SELECT * FROM rich_accounts").await;
    assert!(
        vexp.rows[0][0]
            .to_string_lossy()
            .unwrap()
            .contains("ViewScan(rich_accounts)")
    );

    exec(&sql, &t, "CREATE OR REPLACE VIEW rich_accounts(aid, holder) AS SELECT id, owner FROM accounts WHERE balance > 0").await;
    let vr2 = exec(&sql, &t, "SELECT aid, holder FROM rich_accounts").await;
    assert_eq!(
        vr2.rows,
        vec![vec![Datum::Int64(1), Datum::String("ALICE".into())]]
    );

    exec(&sql, &t, "DROP VIEW rich_accounts").await;
    exec(&sql, &t, "DROP TRIGGER trg_acct_ins").await;
    exec(&sql, &t, "INSERT INTO accounts VALUES (3, 'carol', 300)").await;
    // trg_acct_upper still ran (CAROL), trg_acct_ins was dropped so audit_log stays at 4 rows
    let c3 = exec(&sql, &t, "SELECT owner FROM accounts WHERE id = 3").await;
    assert_eq!(c3.rows, vec![vec![Datum::String("CAROL".into())]]);
    let log_cnt = exec(&sql, &t, "SELECT COUNT(*) FROM audit_log").await;
    assert_eq!(log_cnt.rows, vec![vec![Datum::Int64(4)]]);
}

#[tokio::test]
async fn test_case_insensitive_collations() {
    let (_tmp, sql, t) = setup_engine().await;
    exec(&sql, &t, "CREATE TABLE users (id INT PRIMARY KEY, email VARCHAR(128) COLLATE utf8mb4_general_ci UNIQUE, tag VARCHAR(32) COLLATE utf8mb4_general_ci, code VARCHAR(32) COLLATE utf8mb4_bin, KEY idx_tag (tag))").await;
    exec(&sql, &t, "INSERT INTO users VALUES (1, 'Alice@Example.COM', 'Rust', 'AbC'), (2, 'bob@example.com', 'RUST', 'abc')").await;

    // 1. Case-insensitive UNIQUE constraint rejects differing case duplicate
    let dup = sql
        .execute(
            &t,
            default_opts(),
            "INSERT INTO users VALUES (3, 'alice@example.com', 'Go', 'xyz')",
            &[],
        )
        .await;
    assert!(
        dup.is_err(),
        "CI UNIQUE index must reject case-variant duplicate"
    );

    // 2. Indexed lookup matches case-insensitively AND preserves original stored casing
    let exp = exec(
        &sql,
        &t,
        "EXPLAIN SELECT email FROM users WHERE email = 'ALICE@EXAMPLE.COM'",
    )
    .await;
    assert!(
        exp.rows[0][0]
            .to_string_lossy()
            .unwrap()
            .contains("IndexScan(users USING uk_email)")
    );
    let got = exec(
        &sql,
        &t,
        "SELECT id, email FROM users WHERE email = 'ALICE@EXAMPLE.COM'",
    )
    .await;
    assert_eq!(
        got.rows,
        vec![vec![
            Datum::Int64(1),
            Datum::String("Alice@Example.COM".into())
        ]]
    );

    // 3. Secondary non-unique CI index hits both 'Rust' and 'RUST'
    let tagged = exec(
        &sql,
        &t,
        "SELECT id FROM users WHERE tag = 'rust' ORDER BY id",
    )
    .await;
    assert_eq!(
        tagged.rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]
    );

    // 4. GROUP BY on CI column merges 'Rust' and 'RUST' into 1 group
    let grp = exec(&sql, &t, "SELECT COUNT(*) FROM users GROUP BY tag").await;
    assert_eq!(grp.rows, vec![vec![Datum::Int64(2)]]);

    // 5. Binary collation column remains strictly case-sensitive
    let bin = exec(&sql, &t, "SELECT id FROM users WHERE code = 'abc'").await;
    assert_eq!(bin.rows, vec![vec![Datum::Int64(2)]]);

    // 6. Explicit COLLATE expression overrides binary column to CI
    let ovr = exec(
        &sql,
        &t,
        "SELECT id FROM users WHERE code COLLATE utf8mb4_general_ci = 'ABC' ORDER BY id",
    )
    .await;
    assert_eq!(ovr.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]);
}

#[tokio::test]
async fn test_optimization_round_sql_regressions() {
    let (_tmp, sql, t) = setup_engine().await;

    // 1. View + WHERE + LIMIT (FastPlan fallback + filter_applied=false regression!)
    exec(
        &sql,
        &t,
        "CREATE TABLE items (id INT PRIMARY KEY, grp VARCHAR(16), score INT)",
    )
    .await;
    exec(
        &sql,
        &t,
        "INSERT INTO items VALUES (1, 'a', 100), (2, 'a', 100), (3, 'b', 80), (4, 'b', 50)",
    )
    .await;
    exec(
        &sql,
        &t,
        "CREATE VIEW v_items AS SELECT id, grp, score FROM items",
    )
    .await;
    let v_lim = exec(
        &sql,
        &t,
        "SELECT id, score FROM v_items WHERE id = 3 LIMIT 1",
    )
    .await;
    assert_eq!(v_lim.rows, vec![vec![Datum::Int64(3), Datum::Int64(80)]]);
    let cte_lim = exec(
        &sql,
        &t,
        "WITH c AS (SELECT id, score FROM items) SELECT id FROM c WHERE score = 50 LIMIT 1",
    )
    .await;
    assert_eq!(cte_lim.rows, vec![vec![Datum::Int64(4)]]);

    // 2. Checked arithmetic overflow (i64::MIN % -1 and Decimal overflow return Err, never panic!)
    let div_ovf = sql
        .execute(
            &t,
            default_opts(),
            "SELECT (-9223372036854775807 - 1) % -1",
            &[],
        )
        .await;
    assert!(
        div_ovf.is_err(),
        "i64::MIN % -1 must return DataOutOfRange instead of panicking"
    );
    let dec_ovf = sql.execute(&t, default_opts(), "SELECT CAST('9999999999999999999999' AS DECIMAL(28,0)) * CAST('9999999999999999999999' AS DECIMAL(28,0))", &[]).await;
    assert!(
        dec_ovf.is_err(),
        "Decimal multiply overflow must return DataOutOfRange"
    );

    // 3. SQL-standard RANGE peer-group semantics for default window frame + GROUP BY combined with Window!
    let peers = exec(
        &sql,
        &t,
        "SELECT id, SUM(score) OVER (ORDER BY score DESC) FROM items ORDER BY id",
    )
    .await;
    // Rows 1 & 2 tie at score=100 -> both peer sum = 200; row 3 (score=80) -> 280; row 4 (score=50) -> 330.
    assert_eq!(
        peers.rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(200)],
            vec![Datum::Int64(2), Datum::Int64(200)],
            vec![Datum::Int64(3), Datum::Int64(280)],
            vec![Datum::Int64(4), Datum::Int64(330)],
        ]
    );
    let grp_win = exec(&sql, &t, "SELECT grp, SUM(score) AS s, RANK() OVER (ORDER BY SUM(score) DESC) AS rnk FROM items GROUP BY grp ORDER BY rnk").await;
    assert_eq!(
        grp_win.rows,
        vec![
            vec![
                Datum::String("a".into()),
                Datum::Int64(200),
                Datum::Int64(1)
            ],
            vec![
                Datum::String("b".into()),
                Datum::Int64(130),
                Datum::Int64(2)
            ],
        ]
    );

    // 4. Subquery inside CASE + INTERSECT ALL / EXCEPT ALL bag multiplicity + same-side JOIN predicate!
    let sq_case = exec(&sql, &t, "SELECT id, CASE WHEN score = (SELECT MAX(score) FROM items) THEN 'top' ELSE 'rest' END FROM items ORDER BY id").await;
    assert_eq!(sq_case.rows[0][1], Datum::String("top".into()));
    assert_eq!(sq_case.rows[2][1], Datum::String("rest".into()));

    exec(&sql, &t, "CREATE TABLE bag_a (id INT PRIMARY KEY, v INT)").await;
    exec(&sql, &t, "CREATE TABLE bag_b (id INT PRIMARY KEY, v INT)").await;
    exec(
        &sql,
        &t,
        "INSERT INTO bag_a VALUES (1, 10), (2, 10), (3, 10), (4, 20)",
    )
    .await;
    exec(&sql, &t, "INSERT INTO bag_b VALUES (1, 10), (2, 10)").await;
    let isect = exec(
        &sql,
        &t,
        "SELECT v FROM bag_a INTERSECT ALL SELECT v FROM bag_b",
    )
    .await;
    assert_eq!(
        isect.rows.len(),
        2,
        "INTERSECT ALL must preserve min multiplicity (2)"
    );
    let exc = exec(
        &sql,
        &t,
        "SELECT v FROM bag_a EXCEPT ALL SELECT v FROM bag_b ORDER BY v",
    )
    .await;
    assert_eq!(
        exc.rows,
        vec![vec![Datum::Int64(10)], vec![Datum::Int64(20)]]
    );

    exec(&sql, &t, "CREATE TABLE j1 (id INT PRIMARY KEY, x INT)").await;
    exec(&sql, &t, "CREATE TABLE j2 (id INT PRIMARY KEY, y INT)").await;
    exec(&sql, &t, "INSERT INTO j1 VALUES (1, 1), (2, 9)").await;
    exec(&sql, &t, "INSERT INTO j2 VALUES (10, 100)").await;
    let same_side = exec(
        &sql,
        &t,
        "SELECT j1.id, j2.id FROM j1 JOIN j2 ON j1.id = j1.x",
    )
    .await;
    assert_eq!(
        same_side.rows,
        vec![vec![Datum::Int64(1), Datum::Int64(10)]]
    );

    // 5. Reject SET OLD.col = ... in BEFORE UPDATE trigger
    exec(
        &sql,
        &t,
        "CREATE TRIGGER bad_old BEFORE UPDATE ON items FOR EACH ROW SET OLD.score = 0",
    )
    .await;
    let mut_old = sql
        .execute(
            &t,
            default_opts(),
            "UPDATE items SET score = 101 WHERE id = 1",
            &[],
        )
        .await;
    assert!(
        mut_old.is_err(),
        "modifying OLD.col in BEFORE UPDATE trigger must fail cleanly"
    );

    // 6. DROP DATABASE cleans up table data prefixes
    exec(&sql, &t, "CREATE DATABASE temp_drop_db").await;
    let mut db_opts = default_opts();
    db_opts.database = "temp_drop_db".into();
    sql.execute(
        &t,
        db_opts.clone(),
        "CREATE TABLE t_tmp (id INT PRIMARY KEY)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &t,
        db_opts.clone(),
        "INSERT INTO t_tmp VALUES (1), (2)",
        &[],
    )
    .await
    .unwrap();
    exec(&sql, &t, "DROP DATABASE temp_drop_db").await;
    exec(&sql, &t, "CREATE DATABASE temp_drop_db").await;
    sql.execute(
        &t,
        db_opts.clone(),
        "CREATE TABLE t_tmp (id INT PRIMARY KEY)",
        &[],
    )
    .await
    .unwrap();
    let cnt = sql
        .execute(&t, db_opts, "SELECT COUNT(*) FROM t_tmp", &[])
        .await
        .unwrap();
    assert_eq!(cnt.rows, vec![vec![Datum::Int64(0)]]);
}
