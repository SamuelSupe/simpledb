use std::sync::Arc;

use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, Durability, TenantContext};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;

async fn setup_sql() -> (tempfile::TempDir, Arc<SqlEngine>, TenantContext) {
    let tmp = tempfile::tempdir().unwrap();
    let (_, sql) = open_sql(tmp.path()).await;
    (tmp, sql, TenantContext::default_tenant())
}

async fn open_sql(dir: &std::path::Path) -> (Arc<PrimaryStorage>, Arc<SqlEngine>) {
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.to_string_lossy().into(),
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
        TxnManager::new("c1", TxnConfig::default(), storage.clone()),
        CatalogManager::new(storage.clone()),
        tenants,
        scfg.blob_inline_threshold_bytes,
        500,
    );
    (storage, sql)
}
fn default_opts() -> QueryRequestOpts {
    QueryRequestOpts::default()
}

#[tokio::test]
async fn point_literals_and_explicit_binds_keep_their_own_values() {
    let (_tmp, sql, tenant) = setup_sql().await;
    let q = |s: &str| {
        let (sql, tenant, s) = (sql.clone(), tenant.clone(), s.to_owned());
        async move { sql.execute(&tenant, default_opts(), &s, &[]).await }
    };
    q("CREATE TABLE slots (id BIGINT PRIMARY KEY, n BIGINT)")
        .await
        .unwrap();
    let before = q("INSERT INTO slots VALUES (1, 3), (22, 4), (33, 4)")
        .await
        .unwrap()
        .lsn;
    for id in [1, 22, 1] {
        q(&format!("UPDATE slots SET n=n+1 WHERE id={id}"))
            .await
            .unwrap();
    }
    for (id, n) in [(22, 5), (33, 4), (1, 5)] {
        let rows = q(&format!("SELECT n FROM slots WHERE id={id}"))
            .await
            .unwrap()
            .rows;
        assert_eq!(rows, vec![vec![Datum::Int64(n)]]);
    }
    for (n, low, expected) in [(4, 2, 33), (5, 1, 1), (5, 12, 22)] {
        let stmt = format!("SELECT id FROM slots WHERE n={n} AND id>={low} ORDER BY id LIMIT 1");
        assert_eq!(
            q(&stmt).await.unwrap().rows,
            vec![vec![Datum::Int64(expected)]]
        );
    }
    let historical = QueryRequestOpts {
        as_of_lsn: Some(before),
        ..default_opts()
    };
    let old = sql
        .execute(
            &tenant,
            historical,
            "SELECT id FROM slots WHERE n=4 AND id>=2 ORDER BY id LIMIT 1",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(old.rows, vec![vec![Datum::Int64(22)]]);
    let explicit = "SELECT id FROM slots WHERE n=? AND id>=? ORDER BY id LIMIT 1";
    assert!(q(explicit).await.is_err());
    let bound = sql
        .execute(
            &tenant,
            default_opts(),
            explicit,
            &[Datum::Int64(5), Datum::Int64(2)],
        )
        .await
        .unwrap();
    assert_eq!(bound.rows, vec![vec![Datum::Int64(22)]]);
    assert_eq!(
        q("SELECT 'n=5' FROM slots WHERE id>=33")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::String("n=5".into())]]
    );
    assert_eq!(
        q("SELECT id FROM slots WHERE id<=1.5 AND n>=5")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    // Rejected fast plans also have to bind the right literal on fallback.
    assert_eq!(
        q("SELECT id FROM slots WHERE n=5")
            .await
            .unwrap()
            .rows
            .len(),
        2
    );
    assert_eq!(
        q("SELECT id FROM slots WHERE n=4").await.unwrap().rows,
        vec![vec![Datum::Int64(33)]]
    );
    assert!(q("UPDATE slots SET n=? WHERE id=1").await.is_err());
    sql.execute(
        &tenant,
        default_opts(),
        "UPDATE slots SET n=? WHERE id=22",
        &[Datum::Int64(101)],
    )
    .await
    .unwrap();
    assert_eq!(
        q("SELECT n FROM slots WHERE id=22").await.unwrap().rows,
        vec![vec![Datum::Int64(101)]]
    );
    assert_eq!(
        q("SELECT n FROM slots WHERE id=1 -- suffix=22")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(5)]]
    );
    let updates = vec![
        ("UPDATE slots SET n=n+1 WHERE id=1".into(), vec![]),
        ("UPDATE slots SET n=n+1 WHERE id=22".into(), vec![]),
        (
            "SELECT n FROM slots WHERE id=?".into(),
            vec![Datum::Int64(22)],
        ),
        (
            "SELECT id FROM slots WHERE n=102 AND id>=1 ORDER BY id LIMIT 1".into(),
            vec![],
        ),
    ];
    let (results, _) = sql
        .execute_batch_tx(
            &tenant,
            "default",
            simpledb_common::IsolationLevel::RepeatableRead,
            Durability::Sync,
            updates,
            None,
        )
        .await
        .unwrap();
    assert_eq!(results[2].rows, vec![vec![Datum::Int64(102)]]);
    assert_eq!(results[3].rows, vec![vec![Datum::Int64(22)]]);
    assert_eq!(
        q("SELECT n FROM slots WHERE id=1").await.unwrap().rows,
        vec![vec![Datum::Int64(6)]]
    );
    assert_eq!(
        q("DELETE FROM slots WHERE id=22")
            .await
            .unwrap()
            .rows_affected,
        1
    );
    assert_eq!(
        q("DELETE FROM slots WHERE id=33")
            .await
            .unwrap()
            .rows_affected,
        1
    );
    assert_eq!(
        q("SELECT id FROM slots").await.unwrap().rows,
        vec![vec![Datum::Int64(1)]]
    );
}

#[tokio::test]
async fn point_update_rechecks_indexes_after_ddl_and_rolls_back_on_null() {
    use simpledb_common::{DbError, IsolationLevel};
    let (_tmp, sql, tenant) = setup_sql().await;
    let q = |s: &str| {
        let (sql, tenant, s) = (sql.clone(), tenant.clone(), s.to_owned());
        async move { sql.execute(&tenant, default_opts(), &s, &[]).await }
    };
    q("CREATE TABLE stock (id BIGINT PRIMARY KEY, grp INT, qty BIGINT NOT NULL, tag VARCHAR(20), INDEX by_grp(grp,id))").await.unwrap();
    q("INSERT INTO stock VALUES (1,7,10,'first'),(2,8,12,NULL)")
        .await
        .unwrap();
    let increment = "UPDATE stock SET qty=qty+1 WHERE id=1";
    q(increment).await.unwrap();
    let batch = vec![
        ("UPDATE stock SET qty=qty+1 WHERE id=2".into(), vec![]),
        (
            "UPDATE stock SET qty=? WHERE id=1".into(),
            vec![Datum::Null],
        ),
    ];
    let err = sql
        .execute_batch_tx(
            &tenant,
            "default",
            IsolationLevel::RepeatableRead,
            Durability::Sync,
            batch,
            None,
        )
        .await;
    assert!(matches!(err, Err(DbError::NotNullViolation(_))));
    assert_eq!(
        q("SELECT qty,tag FROM stock WHERE grp=8")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(12), Datum::Null]]
    );
    // Reuse exactly the warmed statement after its target becomes a unique key.
    sql.execute_create_index_online(
        &tenant,
        "default",
        "CREATE UNIQUE INDEX uq_qty ON stock (qty)",
        false,
    )
    .await
    .unwrap();
    assert!(matches!(q(increment).await, Err(DbError::DuplicateKey(_))));
    q("UPDATE stock SET qty=qty+1 WHERE id=2").await.unwrap();
    q(increment).await.unwrap();
    assert!(
        q("SELECT id FROM stock WHERE qty=11")
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    assert_eq!(
        q("SELECT id,tag FROM stock WHERE qty=12")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1), Datum::String("first".into())]]
    );
}

#[tokio::test]
async fn mysql_core_ddl_dml_join_agg_and_on_duplicate() {
    let (_tmp, sql, tenant) = setup_sql().await;
    sql.execute(&tenant, default_opts(), "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(64) NOT NULL, dept VARCHAR(32), salary DECIMAL(10,2))", &[]).await.unwrap();
    sql.execute(&tenant, default_opts(), "CREATE TABLE orders (id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, amount DECIMAL(10,2), INDEX idx_uid (user_id))", &[]).await.unwrap();
    let r = sql.execute(&tenant, default_opts(), "INSERT INTO users (name, dept, salary) VALUES ('Alice', 'eng', 120.50), ('Bob', 'eng', 100.00), ('Carol', 'sales', 90.00)", &[]).await.unwrap();
    assert_eq!((r.rows_affected, r.last_insert_id), (3, Some(1)));
    sql.execute(&tenant, default_opts(), "INSERT INTO users (id, name, dept, salary) VALUES (1, 'Alice', 'eng', 150.00) ON DUPLICATE KEY UPDATE salary = 150.00", &[]).await.unwrap();
    sql.execute(&tenant, default_opts(), "INSERT INTO orders (id, user_id, amount) VALUES (10, 1, 50.00), (11, 1, 75.00), (12, 2, 30.00)", &[]).await.unwrap();
    let res = sql.execute(&tenant, default_opts(), "SELECT u.name, COUNT(o.id) AS cnt, SUM(o.amount) AS total FROM users u LEFT JOIN orders o ON u.id = o.user_id GROUP BY u.name ORDER BY u.name ASC", &[]).await.unwrap();
    assert_eq!(
        (
            res.rows.len(),
            res.rows[0].clone(),
            res.rows[2][0].clone(),
            res.rows[2][1].clone()
        ),
        (
            3,
            vec![
                Datum::String("Alice".into()),
                Datum::Int64(2),
                Datum::Decimal("125".parse().unwrap())
            ],
            Datum::String("Carol".into()),
            Datum::Int64(0)
        )
    );
    assert!(
        sql.execute(
            &tenant,
            default_opts(),
            "EXPLAIN SELECT * FROM orders WHERE user_id = 1",
            &[]
        )
        .await
        .unwrap()
        .rows[0][0]
            .to_string_lossy()
            .unwrap()
            .contains("IndexScan(orders USING idx_uid)")
    );
}

#[tokio::test]
async fn high_perf_semistructured_json_indexes_and_blob_pruning() {
    let (_tmp, sql, tenant) = setup_sql().await;
    sql.execute(&tenant, default_opts(), "CREATE TABLE events (id BIGINT PRIMARY KEY, status VARCHAR(16), payload JSON NOT NULL, tier VARCHAR(32) GENERATED ALWAYS AS (payload->>'$.user.tier') STORED, INDEX idx_tier (tier))", &[]).await.unwrap();
    sql.execute(
        &tenant,
        default_opts(),
        "CREATE INDEX idx_payload_inv ON events (payload) USING INVERTED",
        &[],
    )
    .await
    .unwrap();
    let big_pad = "x".repeat(200);
    sql.execute(&tenant, default_opts(), "INSERT INTO events (id, status, payload) VALUES (?, 'ok', ?), (?, 'ok', ?), (?, 'ok', ?)", &[
        Datum::Int64(1), Datum::String(format!(r#"{{"user":{{"tier":"vip","city":"Shanghai"}},"metrics":{{"score":100}},"tags":["rust","oltp"],"blob":"{big_pad}"}}"#)),
        Datum::Int64(2), Datum::String(r#"{"user":{"tier":"vip","city":"Shanghai"},"metrics":{"score":100.5},"tags":["rust","s3"]}"#.into()),
        Datum::Int64(3), Datum::String(r#"{"user":{"tier":"free","city":"Beijing"},"metrics":{"score":45},"tags":["go"]}"#.into()),
    ]).await.unwrap();
    let repeated = sql.execute(&tenant, default_opts(),
        "SELECT status, payload, status AS again, payload->>'$.user.city' AS city FROM events WHERE id=1", &[]).await.unwrap();
    let row = &repeated.rows[0];
    assert_eq!(row[0], Datum::String("ok".into()));
    assert_eq!(row[0], row[2]);
    assert!(matches!(row[1], Datum::Jsonb(_)));
    assert_eq!(row[3], Datum::String("Shanghai".into()));
    assert!(
        sql.execute(
            &tenant,
            default_opts(),
            "EXPLAIN SELECT id FROM events WHERE payload->>'$.user.tier' = 'vip'",
            &[]
        )
        .await
        .unwrap()
        .rows[0][0]
            .to_string_lossy()
            .unwrap()
            .contains("IndexScan(events USING idx_tier)")
    );
    assert!(sql.execute(&tenant, default_opts(), "EXPLAIN SELECT id, payload->>'$.user.city' FROM events WHERE payload->>'$.user.city' = 'Shanghai' AND payload->'$.metrics.score' >= 100", &[]).await.unwrap().rows[0][0].to_string_lossy().unwrap().contains("InvertedIndexIntersect"));
    assert_eq!(sql.execute(&tenant, default_opts(), "SELECT id FROM events WHERE payload->>'$.user.city' = 'Shanghai' AND CAST(payload->'$.metrics.score' AS DOUBLE) >= 100 ORDER BY id", &[]).await.unwrap().rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]);
    sql.execute(
        &tenant,
        default_opts(),
        "UPDATE events SET payload = JSON_SET(payload, '$.user.city', 'Tokyo') WHERE id = 1",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        sql.execute(
            &tenant,
            default_opts(),
            "SELECT id FROM events WHERE payload->>'$.user.city' = 'Shanghai'",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::Int64(2)]]
    );
    assert_eq!(
        sql.execute(
            &tenant,
            default_opts(),
            "SELECT id FROM events WHERE payload->>'$.user.city' = 'Tokyo'",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::Int64(1)]]
    );
    assert_eq!(
        sql.execute(
            &tenant,
            default_opts(),
            "SELECT id FROM events WHERE 'rust' MEMBER OF (payload->'$.tags') ORDER BY id",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]
    );
    assert!(
        sql.execute(
            &tenant,
            default_opts(),
            "EXPLAIN SELECT id, status FROM events",
            &[]
        )
        .await
        .unwrap()
        .rows[0][0]
            .to_string_lossy()
            .unwrap()
            .contains("pruned_blobs=1")
    );
}

#[tokio::test]
async fn audit_round3_all_10_sql_and_catalog_severe_bug_regressions() {
    use simpledb_common::{DbError, IsolationLevel};
    let (_tmp, sql, t) = setup_sql().await;
    // Keep the dozens of query futures in this test off the debug build's thread stack.
    let q = |s: &str| {
        let (sql, t, owned) = (sql.clone(), t.clone(), s.to_owned());
        Box::pin(async move { sql.execute(&t, default_opts(), &owned, &[]).await })
    };

    // BUG-Q5: Multi-byte UTF-8 SQL straddling byte index 22 / MEMBER OF must NEVER panic parser!
    let utf8_r = q("SELECT 'aaaaaaaaaaaa中'").await.unwrap();
    assert_eq!(
        utf8_r.rows,
        vec![vec![Datum::String("aaaaaaaaaaaa中".into())]]
    );
    let utf8_mo = q("SELECT '中文', 'a' MEMBER OF('[\"a\"]')").await.unwrap();
    assert_eq!(utf8_mo.rows[0][1], Datum::Bool(true));

    // BUG-Q2: ALTER TABLE ADD COLUMN DEFAULT after defaultless ADD COLUMN must pad NULLs (no column shift!)
    q("CREATE TABLE alt_t (id INT PRIMARY KEY, a INT)")
        .await
        .unwrap();
    q("INSERT INTO alt_t VALUES (1, 10)").await.unwrap();
    q("ALTER TABLE alt_t ADD COLUMN name VARCHAR(32)")
        .await
        .unwrap();
    q("ALTER TABLE alt_t ADD COLUMN cnt INT NOT NULL DEFAULT 99")
        .await
        .unwrap();
    let ar = q("SELECT id, a, name, cnt FROM alt_t").await.unwrap();
    assert_eq!(
        ar.rows,
        vec![vec![
            Datum::Int64(1),
            Datum::Int64(10),
            Datum::Null,
            Datum::Int64(99)
        ]]
    );

    // BUG-Q3: DATE / TIMESTAMP / JSON subqueries must preserve types via typed CAST
    q("CREATE TABLE ev_dt (id INT PRIMARY KEY, d DATE, ts TIMESTAMP, doc JSON)")
        .await
        .unwrap();
    q(r#"INSERT INTO ev_dt VALUES (1, '2025-01-15', '2025-01-15 10:00:00', '{"k":1}'), (2, '2025-02-20', '2025-02-20 12:00:00', '{"k":2}')"#).await.unwrap();
    assert_eq!(
        q("SELECT id FROM ev_dt WHERE d = (SELECT MAX(d) FROM ev_dt)")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(2)]]
    );
    assert_eq!(
        q("SELECT id FROM ev_dt WHERE d IN (SELECT d FROM ev_dt) ORDER BY id")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]
    );
    assert_eq!(
        q("SELECT id FROM ev_dt WHERE d NOT IN (SELECT d FROM ev_dt)")
            .await
            .unwrap()
            .rows,
        Vec::<Vec<Datum>>::new()
    );
    assert_eq!(
        q("SELECT id FROM ev_dt WHERE ts = (SELECT MAX(ts) FROM ev_dt)")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(2)]]
    );
    assert_eq!(
        q("SELECT id FROM ev_dt WHERE doc = (SELECT doc FROM ev_dt WHERE id = 1)")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );

    // BUG-Q4: FastPlan::InvertedIndexEqLimit on $.tags[0], = NULL 3VL, and numeric ->>
    q("CREATE TABLE jdocs (id INT PRIMARY KEY, doc JSON)")
        .await
        .unwrap();
    q("CREATE INDEX idx_jdocs ON jdocs (doc) USING INVERTED")
        .await
        .unwrap();
    q(r#"INSERT INTO jdocs VALUES (1, '{"tags":["go","rust"],"a":null,"n":42,"zip":"12345","status":true}'), (2, '{"tags":["rust","c"],"a":"ok","n":99,"zip":"99999","status":false}')"#).await.unwrap();
    assert_eq!(
        q("SELECT id, doc->>'$.tags[0]' FROM jdocs WHERE doc->>'$.tags[0]' = 'rust' LIMIT 1")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(2), Datum::String("rust".into())]]
    );
    assert_eq!(
        q("SELECT id FROM jdocs WHERE doc->>'$.a' = NULL")
            .await
            .unwrap()
            .rows,
        Vec::<Vec<Datum>>::new()
    );
    let fast_num = q("SELECT id FROM jdocs WHERE doc->>'$.n' = 42")
        .await
        .unwrap()
        .rows;
    let slow_num = q("SELECT id FROM jdocs WHERE doc->>'$.n' = 42 ORDER BY id")
        .await
        .unwrap()
        .rows;
    assert_eq!(fast_num, slow_num);

    // BUG-Q8: Inverted ->'$.zip'='12345', ->> range, JSON_CONTAINS, Multi-Valued JSON_CONTAINS, Functional indexes
    assert_eq!(
        q("SELECT id FROM jdocs WHERE doc->'$.zip' = '12345'")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    assert_eq!(
        q("SELECT id FROM jdocs WHERE JSON_CONTAINS(doc, '{\"tags\":\"rust\"}') ORDER BY id")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]
    );
    assert_eq!(
        q("SELECT id FROM jdocs WHERE doc->>'$.status' > 'a' ORDER BY id")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]
    );
    q("CREATE TABLE mv_t (id INT PRIMARY KEY, doc JSON, INDEX idx_mv ((CAST(doc->'$.tags' AS CHAR(32) ARRAY))))").await.unwrap();
    q(r#"INSERT INTO mv_t VALUES (1, '{"tags":["rust","db"]}')"#)
        .await
        .unwrap();
    assert_eq!(
        q(r#"SELECT id FROM mv_t WHERE JSON_CONTAINS(doc->'$.tags', '["rust"]')"#)
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    q("CREATE TABLE fn_t (id INT PRIMARY KEY, doc JSON, a INT, b INT)")
        .await
        .unwrap();
    q("CREATE INDEX idx_fc ON fn_t ((doc->'$.city'))")
        .await
        .unwrap();
    q("CREATE INDEX idx_fs ON fn_t ((a + b))").await.unwrap();
    q(r#"INSERT INTO fn_t VALUES (1, '{"city":"tokyo"}', 4, 6)"#)
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id FROM fn_t WHERE doc->'$.city' = 'tokyo'")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    assert_eq!(
        q("SELECT id FROM fn_t WHERE a + b = 10.0")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );

    // BUG-Q6: Correlated subqueries over Views and Derived tables must NOT overwrite inner columns!
    q("CREATE TABLE ct1 (id INT PRIMARY KEY, x INT)")
        .await
        .unwrap();
    q("CREATE TABLE ct2 (id INT PRIMARY KEY, x INT)")
        .await
        .unwrap();
    q("CREATE VIEW cv2 AS SELECT id, x FROM ct2").await.unwrap();
    q("INSERT INTO ct1 VALUES (1, 999)").await.unwrap();
    q("INSERT INTO ct2 VALUES (2, 10)").await.unwrap();
    assert_eq!(q("SELECT ct1.id FROM ct1 WHERE EXISTS (SELECT 1 FROM (SELECT id, x FROM ct2) d WHERE id = ct1.id AND x = 999)").await.unwrap().rows, Vec::<Vec<Datum>>::new());
    assert_eq!(
        q("SELECT ct1.id FROM ct1 WHERE EXISTS (SELECT 1 FROM cv2 WHERE id = ct1.id AND x = 999)")
            .await
            .unwrap()
            .rows,
        Vec::<Vec<Datum>>::new()
    );

    // BUG-Q7: ORDER BY SUM(amount) DESC sorts accurately, and HAVING without GROUP BY is enforced
    q("CREATE TABLE sales (id INT PRIMARY KEY, dept VARCHAR(16), amount INT)")
        .await
        .unwrap();
    q("INSERT INTO sales VALUES (1,'a',10),(2,'a',20),(3,'b',5),(4,'c',100)")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT dept, SUM(amount) FROM sales GROUP BY dept ORDER BY SUM(amount) DESC LIMIT 1")
            .await
            .unwrap()
            .rows,
        vec![vec![
            Datum::String("c".into()),
            Datum::Decimal("100".parse().unwrap())
        ]]
    );
    assert_eq!(
        q("SELECT 'many' FROM sales HAVING COUNT(*) > 100")
            .await
            .unwrap()
            .rows,
        Vec::<Vec<Datum>>::new()
    );
    assert_eq!(
        q("SELECT dept FROM sales HAVING amount > 999")
            .await
            .unwrap()
            .rows,
        Vec::<Vec<Datum>>::new()
    );
    assert_eq!(
        q("SELECT 1 HAVING 1 = 0").await.unwrap().rows,
        Vec::<Vec<Datum>>::new()
    );

    // BUG-Q9: DECIMAL range rounding & cross-type range scan consistency
    q("CREATE TABLE prices (id INT PRIMARY KEY, p DECIMAL(10, 2), INDEX idx_p (p))")
        .await
        .unwrap();
    q("INSERT INTO prices VALUES (1, 1.00), (2, 1.01)")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id FROM prices WHERE p > 1.006")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(2)]]
    );
    assert_eq!(
        q("SELECT id FROM prices WHERE p < 1.004")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    q("CREATE TABLE nums (id INT PRIMARY KEY)").await.unwrap();
    q("INSERT INTO nums VALUES (1), (5), (20)").await.unwrap();
    assert_eq!(
        q("SELECT id FROM nums WHERE id < '5' ORDER BY id")
            .await
            .unwrap()
            .rows,
        q("SELECT id FROM nums WHERE id + 0 < '5' ORDER BY id")
            .await
            .unwrap()
            .rows
    );

    // BUG-Q10: UPDATE/DELETE JOIN with empty right table affects 0 rows (no silent wipe!), window SELECT * hides __win_0, transitive VIRTUAL generated col
    q("CREATE TABLE j_a (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    q("CREATE TABLE j_b (id INT PRIMARY KEY)").await.unwrap();
    q("INSERT INTO j_a VALUES (1, 10), (2, 20)").await.unwrap();
    assert_eq!(
        q("UPDATE j_a JOIN j_b ON j_a.id = j_b.id SET j_a.v = 0")
            .await
            .unwrap()
            .rows_affected,
        0
    );
    assert_eq!(
        q("DELETE j_a FROM j_a JOIN j_b ON j_a.id = j_b.id")
            .await
            .unwrap()
            .rows_affected,
        0
    );
    assert_eq!(
        q("SELECT id, v FROM j_a ORDER BY id").await.unwrap().rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(10)],
            vec![Datum::Int64(2), Datum::Int64(20)]
        ]
    );
    let wr = q("SELECT *, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM j_a")
        .await
        .unwrap();
    assert_eq!(
        wr.columns.len(),
        3,
        "window SELECT * must NOT leak __win_0: {:?}",
        wr.columns
    );
    q("CREATE TABLE gen_t (id INT PRIMARY KEY, a INT, g1 INT GENERATED ALWAYS AS (a + 1) VIRTUAL, g2 INT GENERATED ALWAYS AS (g1 * 2) VIRTUAL)").await.unwrap();
    q("INSERT INTO gen_t (id, a) VALUES (1, 10)").await.unwrap();
    assert_eq!(
        q("SELECT g2 FROM gen_t").await.unwrap().rows,
        vec![vec![Datum::Int64(22)]]
    );

    // BUG-Q1: Stale interactive snapshot DML after concurrent DDL MUST fail with WriteConflict (never corrupt index/cells!)
    q("CREATE TABLE race_t (id INT PRIMARY KEY, a INT, b INT)")
        .await
        .unwrap();
    q("INSERT INTO race_t VALUES (1, 10, 20)").await.unwrap();
    let (tok_stale, _) = sql
        .txn_manager()
        .begin(&t, IsolationLevel::RepeatableRead, false)
        .unwrap();
    q("CREATE INDEX idx_race_a ON race_t (a)").await.unwrap();
    let stale_opts = QueryRequestOpts {
        tx_id: Some(tok_stale.tx_id),
        ..default_opts()
    };
    let stale_ins = sql
        .execute(&t, stale_opts, "INSERT INTO race_t VALUES (2, 10, 30)", &[])
        .await;
    assert!(
        matches!(stale_ins, Err(DbError::WriteConflict(_))),
        "stale DML after concurrent CREATE INDEX must fail with WriteConflict, got: {stale_ins:?}"
    );
    sql.txn_manager()
        .rollback(t.tenant_id, tok_stale.tx_id)
        .await
        .unwrap();
}

#[tokio::test]
async fn audit_round4_all_12_sql_severe_bug_regressions() {
    use simpledb_common::DbError;
    let (_tmp, sql, t) = setup_sql().await;
    let q = |s: &str| {
        let (sql, t, s) = (sql.clone(), t.clone(), s.to_string());
        async move { sql.execute(&t, default_opts(), &s, &[]).await }
    };

    // R4-Q1: Subquery / derived-table FOR UPDATE must be rejected cleanly with zero leaked locks!
    q("CREATE TABLE lock_t (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    q("INSERT INTO lock_t VALUES (1, 10)").await.unwrap();
    assert!(
        q("SELECT * FROM (SELECT * FROM lock_t WHERE id = 1 FOR UPDATE) sub")
            .await
            .is_err()
    );
    assert_eq!(sql.txn_manager().lock_manager().held_entry_count(), 0);
    q("UPDATE lock_t SET v = 20 WHERE id = 1").await.unwrap();

    // R4-Q2: Functional UNIQUE index 1 -> 1.0 update must enforce uniqueness and leave zero orphaned keys on DELETE!
    q("CREATE TABLE fn_u (id INT PRIMARY KEY, doc JSON, UNIQUE KEY uk_x ((doc->'$.x')))")
        .await
        .unwrap();
    q(r#"INSERT INTO fn_u VALUES (1, '{"x": 1}')"#)
        .await
        .unwrap();
    q(r#"UPDATE fn_u SET doc = '{"x": 1.0}' WHERE id = 1"#)
        .await
        .unwrap();
    assert!(matches!(
        q(r#"INSERT INTO fn_u VALUES (2, '{"x": 1.0}')"#).await,
        Err(DbError::DuplicateKey(_))
    ));
    q("DELETE FROM fn_u WHERE id = 1").await.unwrap();
    q(r#"INSERT INTO fn_u VALUES (3, '{"x": 1}')"#)
        .await
        .unwrap();

    // R4-Q3: BEFORE DELETE trigger modifying target row's UNIQUE column must not leave orphaned unique index entries!
    q("CREATE TABLE trig_u (id INT PRIMARY KEY, v INT UNIQUE)")
        .await
        .unwrap();
    q("INSERT INTO trig_u VALUES (1, 10)").await.unwrap();
    q("CREATE TRIGGER tr_bd BEFORE DELETE ON trig_u FOR EACH ROW UPDATE trig_u SET v = 20 WHERE id = OLD.id").await.unwrap();
    q("DELETE FROM trig_u WHERE id = 1").await.unwrap();
    assert!(q("SELECT * FROM trig_u").await.unwrap().rows.is_empty());
    q("INSERT INTO trig_u VALUES (2, 20)").await.unwrap();

    // R4-Q4: Intra-statement DELETE / UPDATE subqueries must see pre-statement snapshot (no Halloween wipeout!)
    q("CREATE TABLE hal (id INT PRIMARY KEY, grp INT, v INT)")
        .await
        .unwrap();
    q("INSERT INTO hal VALUES (1, 1, 30), (2, 1, 20), (3, 1, 10)")
        .await
        .unwrap();
    q("DELETE FROM hal WHERE v = (SELECT MAX(t2.v) FROM hal t2 WHERE t2.grp = hal.grp)")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id FROM hal ORDER BY id").await.unwrap().rows,
        vec![vec![Datum::Int64(2)], vec![Datum::Int64(3)]]
    );
    q("UPDATE hal SET v = (SELECT MAX(v) FROM hal) + 1")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id, v FROM hal ORDER BY id").await.unwrap().rows,
        vec![
            vec![Datum::Int64(2), Datum::Int64(21)],
            vec![Datum::Int64(3), Datum::Int64(21)]
        ]
    );

    // R4-Q6: NTILE(i64::MAX) returns immediately without worker-thread CPU hang!
    assert_eq!(
        q("SELECT NTILE(9223372036854775807) OVER (ORDER BY id) FROM hal LIMIT 1")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );

    // R4-Q7: UPDATE/DELETE ... ORDER BY ... LIMIT, REPLACE INTO, and INSERT IGNORE!
    q("CREATE TABLE dml_t (id INT PRIMARY KEY, u INT UNIQUE, v INT)")
        .await
        .unwrap();
    q("INSERT INTO dml_t VALUES (1, 101, 10), (2, 102, 20), (3, 103, 30)")
        .await
        .unwrap();
    q("UPDATE dml_t SET v = 999 ORDER BY id DESC LIMIT 1")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id, v FROM dml_t ORDER BY id").await.unwrap().rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(10)],
            vec![Datum::Int64(2), Datum::Int64(20)],
            vec![Datum::Int64(3), Datum::Int64(999)]
        ]
    );
    q("DELETE FROM dml_t ORDER BY id DESC LIMIT 1")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id FROM dml_t ORDER BY id").await.unwrap().rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]
    );
    q("REPLACE INTO dml_t VALUES (1, 102, 777)").await.unwrap(); // conflicts with BOTH row 1 (PK) and row 2 (UNIQUE u=102)!
    assert_eq!(
        q("SELECT id, u, v FROM dml_t").await.unwrap().rows,
        vec![vec![Datum::Int64(1), Datum::Int64(102), Datum::Int64(777)]]
    );
    q("INSERT IGNORE INTO dml_t VALUES (1, 999, 1), (4, 104, 40)")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id, v FROM dml_t ORDER BY id").await.unwrap().rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(777)],
            vec![Datum::Int64(4), Datum::Int64(40)]
        ]
    );

    // R4-Q8: AUTO_INCREMENT validates target column type bounds (no TINYINT=128 ghost row!)
    q("CREATE TABLE ai_tiny (id TINYINT AUTO_INCREMENT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    q("INSERT INTO ai_tiny VALUES (127, 1)").await.unwrap();
    assert!(matches!(
        q("INSERT INTO ai_tiny (v) VALUES (2)").await,
        Err(DbError::DataOutOfRange(_))
    ));

    // R4-Q9: SQL 3VL BETWEEN / NOT BETWEEN with NULL bounds + SUBSTRING edge cases
    assert_eq!(
        q("SELECT 1 NOT BETWEEN 5 AND NULL, 10 NOT BETWEEN NULL AND 5, 1 BETWEEN 5 AND NULL")
            .await
            .unwrap()
            .rows,
        vec![vec![
            Datum::Bool(true),
            Datum::Bool(true),
            Datum::Bool(false)
        ]]
    );
    assert_eq!(q("SELECT SUBSTRING('abc', -9223372036854775808), SUBSTRING('abc', -2), SUBSTRING('abc', 1, NULL)").await.unwrap().rows, vec![vec![Datum::String("".into()), Datum::String("bc".into()), Datum::Null]]);

    // R4-Q10: MV index fractional range bound & Inverted index CAST/container unquote accuracy
    q("CREATE TABLE mv_r (id INT PRIMARY KEY, doc JSON, KEY idx_mv ((CAST(doc->'$.nums' AS SIGNED ARRAY))))").await.unwrap();
    q(r#"INSERT INTO mv_r VALUES (1, '{"nums": [1, 2]}')"#)
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id FROM mv_r WHERE doc->'$.nums' > 1.6")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    assert_eq!(
        q("SELECT id FROM mv_r WHERE doc->'$.nums' < 1.4")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    q("CREATE TABLE inv_r (id INT PRIMARY KEY, doc JSON, KEY idx_doc (doc) USING INVERTED)")
        .await
        .unwrap();
    q(r#"INSERT INTO inv_r VALUES (1, '{"price": "10.5", "a": {"x": 1}, "tags": [1, 2]}')"#)
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id FROM inv_r WHERE CAST(doc->'$.price' AS DOUBLE) = 10.5")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    assert_eq!(
        q(r#"SELECT id FROM inv_r WHERE doc->>'$.a' = '{"x":1}'"#)
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    assert_eq!(
        q(r#"SELECT id FROM inv_r WHERE doc->>'$.tags' = '[1,2]'"#)
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );

    // R4-Q11: GROUP BY 1 positional resolution, SELECT ALL, SUM/COUNT(ALL x)
    q("CREATE TABLE grp_t (dept VARCHAR(16), sal INT)")
        .await
        .unwrap();
    q("INSERT INTO grp_t VALUES ('eng', 100), ('eng', 100), ('sales', 300)")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT dept, COUNT(*) FROM grp_t GROUP BY 1 ORDER BY dept")
            .await
            .unwrap()
            .rows,
        vec![
            vec![Datum::String("eng".into()), Datum::Int64(2)],
            vec![Datum::String("sales".into()), Datum::Int64(1)]
        ]
    );
    assert_eq!(
        q("SELECT ALL sal FROM grp_t ORDER BY sal")
            .await
            .unwrap()
            .rows
            .len(),
        3
    );
    assert_eq!(
        q("SELECT SUM(ALL sal), COUNT(ALL sal) FROM grp_t WHERE dept = 'eng'")
            .await
            .unwrap()
            .rows,
        vec![vec![
            Datum::Decimal(rust_decimal::Decimal::from(200)),
            Datum::Int64(2)
        ]]
    );

    // R4-Q12: Comma-join vs RIGHT JOIN precedence, ambiguous join key error, SELECT * dup cols, SELECT DISTINCT ... ORDER BY
    q("CREATE TABLE ja (id INT PRIMARY KEY)").await.unwrap();
    q("CREATE TABLE jb (id INT PRIMARY KEY)").await.unwrap();
    q("CREATE TABLE jc (id INT PRIMARY KEY)").await.unwrap();
    q("INSERT INTO jb VALUES (1)").await.unwrap();
    q("INSERT INTO jc VALUES (2)").await.unwrap();
    assert!(
        q("SELECT ja.id, jb.id, jc.id FROM ja, jb RIGHT JOIN jc ON jb.id = jc.id")
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    assert!(q("SELECT * FROM jb JOIN jc ON id = id").await.is_err());
    q("INSERT INTO ja VALUES (1)").await.unwrap();
    assert_eq!(
        q("SELECT * FROM (SELECT ja.id, jb.id FROM ja JOIN jb ON ja.id = jb.id) sub")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1), Datum::Int64(1)]]
    );
    assert_eq!(
        q("SELECT DISTINCT grp_t.dept FROM grp_t ORDER BY grp_t.dept DESC")
            .await
            .unwrap()
            .rows,
        vec![
            vec![Datum::String("sales".into())],
            vec![Datum::String("eng".into())]
        ]
    );
    assert_eq!(
        q("SELECT DISTINCT dept, SUM(sal) FROM grp_t GROUP BY dept ORDER BY SUM(sal) DESC")
            .await
            .unwrap()
            .rows[0][0],
        Datum::String("sales".into())
    );
}

#[tokio::test]
async fn orthogonal_three_tier_isolation_two_phase_locking_and_scan_quota() {
    use simpledb_common::{DbError, IsolationLevel};
    use std::time::Duration;

    let (_tmp, sql, t) = setup_sql().await;
    let opts_tx = |tx_id| QueryRequestOpts {
        tx_id,
        ..default_opts()
    };

    sql.execute(
        &t,
        opts_tx(None),
        "CREATE TABLE iso_t (id BIGINT PRIMARY KEY, grp BIGINT, tag VARCHAR(32), val BIGINT, INDEX idx_grp (grp))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &t,
        opts_tx(None),
        "INSERT INTO iso_t VALUES (1, 10, 'init', 100), (2, 20, 'other', 200)",
        &[],
    )
    .await
    .unwrap();

    // 1. RepeatableRead: plain SELECT uses Snapshot Read (read_ts), while SELECT FOR UPDATE / UPDATE / DELETE use Current Read!
    let (tok_rr, _) = sql
        .txn_manager()
        .begin(&t, IsolationLevel::RepeatableRead, false)
        .unwrap();
    assert_eq!(
        sql.execute(
            &t,
            opts_tx(Some(tok_rr.tx_id)),
            "SELECT COUNT(*) FROM iso_t",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::Int64(2)]]
    );

    // Concurrent committed writes after tok_rr's read_ts:
    sql.execute(
        &t,
        opts_tx(None),
        "INSERT INTO iso_t VALUES (3, 10, 'target', 300), (4, 10, 'range_hit', 400)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &t,
        opts_tx(None),
        "UPDATE iso_t SET tag = 'target', val = 150 WHERE id = 1",
        &[],
    )
    .await
    .unwrap();

    // Plain SELECT inside tok_rr still sees the consistent read_ts snapshot (no phantom read!)
    assert_eq!(
        sql.execute(
            &t,
            opts_tx(Some(tok_rr.tx_id)),
            "SELECT id, tag, val FROM iso_t ORDER BY id",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![
            vec![
                Datum::Int64(1),
                Datum::String("init".into()),
                Datum::Int64(100)
            ],
            vec![
                Datum::Int64(2),
                Datum::String("other".into()),
                Datum::Int64(200)
            ],
        ]
    );

    // SELECT ... FOR UPDATE (IndexScan) performs Current Read and sees latest committed rows 1, 3, 4!
    assert_eq!(
        sql.execute(
            &t,
            opts_tx(Some(tok_rr.tx_id)),
            "SELECT id, val FROM iso_t WHERE grp = 10 ORDER BY id FOR UPDATE",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(150)],
            vec![Datum::Int64(3), Datum::Int64(300)],
            vec![Datum::Int64(4), Datum::Int64(400)],
        ]
    );

    // Unindexed UPDATE (TableScan Current Read) sees and modifies both updated row 1 and newly inserted row 3!
    let upd_rr = sql
        .execute(
            &t,
            opts_tx(Some(tok_rr.tx_id)),
            "UPDATE iso_t SET val = val + 10 WHERE tag = 'target'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(upd_rr.rows_affected, 2);

    // Range DELETE (PkRangeScan Current Read) sees and deletes newly inserted row 4!
    let del_rr = sql
        .execute(
            &t,
            opts_tx(Some(tok_rr.tx_id)),
            "DELETE FROM iso_t WHERE id >= 4",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(del_rr.rows_affected, 1);
    sql.txn_manager()
        .commit(t.tenant_id, tok_rr.tx_id, Durability::Sync, None)
        .await
        .unwrap();

    assert_eq!(
        sql.execute(
            &t,
            opts_tx(None),
            "SELECT id, val FROM iso_t ORDER BY id",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(160)],
            vec![Datum::Int64(2), Datum::Int64(200)],
            vec![Datum::Int64(3), Datum::Int64(310)],
        ]
    );

    // 2. Two-phase unlocked pre-filtering: unindexed UPDATE must NOT lock non-matching rows,
    //    AND semi-consistent read must release provisional lock if row stops matching WHERE while waiting!
    let (tok_hold, _) = sql
        .txn_manager()
        .begin(&t, IsolationLevel::RepeatableRead, false)
        .unwrap();
    sql.execute(
        &t,
        opts_tx(Some(tok_hold.tx_id)),
        "UPDATE iso_t SET val = val + 1 WHERE tag = 'target'",
        &[],
    )
    .await
    .unwrap();
    // Row 2 (tag = 'other') was skipped during unlocked pre-filtering, so a concurrent tx updates row 2 without blocking!
    sql.execute(
        &t,
        opts_tx(None),
        "UPDATE iso_t SET tag = 'race_me', val = 205 WHERE id = 2",
        &[],
    )
    .await
    .unwrap();
    sql.txn_manager()
        .rollback(t.tenant_id, tok_hold.tx_id)
        .await
        .unwrap();

    // Semi-consistent unlock race: tx_w1 locks id=2 and changes tag 'race_me' -> 'gone';
    // tx_w2 runs unindexed UPDATE WHERE tag = 'race_me', blocks on id=2, wakes after tx_w1 commits,
    // sees tag='gone' (0 rows matched), and MUST release its provisional lock on id=2!
    let (tok_w1, _) = sql
        .txn_manager()
        .begin(&t, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let (tok_w2, _) = sql
        .txn_manager()
        .begin(&t, IsolationLevel::RepeatableRead, false)
        .unwrap();
    sql.execute(
        &t,
        opts_tx(Some(tok_w1.tx_id)),
        "UPDATE iso_t SET tag = 'gone' WHERE id = 2",
        &[],
    )
    .await
    .unwrap();

    let (sql_w2, t_w2, w2_id) = (sql.clone(), t.clone(), tok_w2.tx_id);
    let h_w2 = tokio::spawn(async move {
        sql_w2
            .execute(
                &t_w2,
                QueryRequestOpts {
                    tx_id: Some(w2_id),
                    ..default_opts()
                },
                "UPDATE iso_t SET val = 777 WHERE tag = 'race_me'",
                &[],
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    sql.txn_manager()
        .commit(t.tenant_id, tok_w1.tx_id, Durability::Sync, None)
        .await
        .unwrap();
    let w2_res = h_w2.await.unwrap().unwrap();
    assert_eq!(w2_res.rows_affected, 0);

    // While tok_w2 is STILL open, id=2 must be unlocked so an independent write succeeds immediately!
    sql.execute(
        &t,
        opts_tx(None),
        "UPDATE iso_t SET val = 888 WHERE id = 2",
        &[],
    )
    .await
    .unwrap();
    sql.txn_manager()
        .rollback(t.tenant_id, tok_w2.tx_id)
        .await
        .unwrap();

    // 3. StrictSnapshot precision: unindexed UPDATE skips unrelated modified rows (zero false WriteConflict),
    //    but reliably raises WriteConflict when a matching target row was modified after read_ts!
    let (tok_ss_ok, _) = sql
        .txn_manager()
        .begin(&t, IsolationLevel::StrictSnapshot, false)
        .unwrap();
    // Concurrent modification to unrelated row 2 (tag='gone')
    sql.execute(
        &t,
        opts_tx(None),
        "UPDATE iso_t SET val = 999 WHERE id = 2",
        &[],
    )
    .await
    .unwrap();
    let ss_upd = sql
        .execute(
            &t,
            opts_tx(Some(tok_ss_ok.tx_id)),
            "UPDATE iso_t SET val = val + 5 WHERE tag = 'target'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        ss_upd.rows_affected, 2,
        "StrictSnapshot must not trigger false WriteConflict on non-matching rows"
    );
    sql.txn_manager()
        .commit(t.tenant_id, tok_ss_ok.tx_id, Durability::Sync, None)
        .await
        .unwrap();

    let (tok_ss_conflict, _) = sql
        .txn_manager()
        .begin(&t, IsolationLevel::StrictSnapshot, false)
        .unwrap();
    // Concurrent modification to matching row 1 (tag='target')
    sql.execute(
        &t,
        opts_tx(None),
        "UPDATE iso_t SET val = 5555 WHERE id = 1",
        &[],
    )
    .await
    .unwrap();
    let ss_err = sql
        .execute(
            &t,
            opts_tx(Some(tok_ss_conflict.tx_id)),
            "UPDATE iso_t SET val = val + 5 WHERE tag = 'target'",
            &[],
        )
        .await;
    assert!(
        matches!(ss_err, Err(DbError::WriteConflict(_))),
        "StrictSnapshot must fail with WriteConflict when matching row changed after read_ts, got: {ss_err:?}"
    );
    sql.txn_manager()
        .rollback(t.tenant_id, tok_ss_conflict.tx_id)
        .await
        .unwrap();

    // 4. max_scan_rows quota enforced across TableScan (even with LIMIT 1), IndexScan, and DML pre-filter scans!
    sql.execute(
        &t,
        opts_tx(None),
        "CREATE TABLE quota_t (id BIGINT PRIMARY KEY, k BIGINT, v BIGINT, INDEX idx_k (k))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &t,
        opts_tx(None),
        "INSERT INTO quota_t VALUES (1, 1, 10), (2, 1, 20), (3, 1, 30), (4, 1, 40), (5, 1, 50)",
        &[],
    )
    .await
    .unwrap();

    let mut small_q = t.clone();
    small_q.quota.max_scan_rows = 3;
    for direction in ["ASC", "DESC"] {
        for predicate in ["k = 1 AND v = 30", "id > 0 AND v = 30"] {
            let query =
                format!("SELECT id FROM quota_t WHERE {predicate} ORDER BY id {direction} LIMIT 1");
            assert_eq!(
                sql.execute(&small_q, opts_tx(None), &query, &[])
                    .await
                    .unwrap()
                    .rows,
                vec![vec![Datum::Int64(3)]]
            );
        }
    }
    for predicate in ["k = 1 AND v <> 20", "id > 0 AND v <> 20"] {
        let query =
            format!("SELECT id FROM quota_t WHERE {predicate} ORDER BY id LIMIT 1 OFFSET 1");
        assert_eq!(
            sql.execute(&small_q, opts_tx(None), &query, &[])
                .await
                .unwrap()
                .rows,
            vec![vec![Datum::Int64(3)]]
        );
    }
    assert!(matches!(
        sql.execute(
            &small_q,
            opts_tx(None),
            "SELECT id FROM quota_t WHERE v = 999 LIMIT 1",
            &[]
        )
        .await,
        Err(DbError::QueryLimitExceeded(_))
    ));
    assert!(matches!(
        sql.execute(
            &small_q,
            opts_tx(None),
            "SELECT id FROM quota_t WHERE k = 1 AND v = 999 LIMIT 1",
            &[]
        )
        .await,
        Err(DbError::QueryLimitExceeded(_))
    ));
    assert!(matches!(
        sql.execute(
            &small_q,
            opts_tx(None),
            "UPDATE quota_t SET v = 0 WHERE v = 999",
            &[]
        )
        .await,
        Err(DbError::QueryLimitExceeded(_))
    ));
    assert_eq!(
        sql.execute(
            &small_q,
            opts_tx(None),
            "SELECT id FROM quota_t WHERE id <= 2 ORDER BY id",
            &[]
        )
        .await
        .unwrap()
        .rows
        .len(),
        2
    );
}

#[tokio::test]
async fn round2_multitenant_fastplan_composite_indexes_join_pushdown_and_online_index_recovery() {
    use simpledb_catalog::{IndexKind, IndexState};
    use simpledb_common::{DbError, IsolationLevel};
    use std::time::Duration;

    let (_tmp, sql, t1) = setup_sql().await;
    let (t2_meta, _) = sql
        .tenants()
        .create_tenant("t2_opt".into(), None)
        .await
        .unwrap();
    let t2 = TenantContext {
        tenant_id: t2_meta.tenant_id,
        tenant_slug: t2_meta.slug,
        role: simpledb_common::ApiKeyRole::ReadWrite,
        quota: t2_meta.quota,
        migrating_read_only: false,
        ..TenantContext::default_tenant()
    };
    let opts_tx = |tx_id| QueryRequestOpts {
        tx_id,
        ..default_opts()
    };

    // 1. Multi-tenant FastPlan (PkPointInsert, PkPointSelect, PkPointUpdate, PkPointDelete) + per-tenant DDL isolation!
    for tc in [&t1, &t2] {
        sql.execute(
            tc,
            opts_tx(None),
            "CREATE TABLE items (id BIGINT PRIMARY KEY AUTO_INCREMENT, sku VARCHAR(32) NOT NULL, qty BIGINT NOT NULL DEFAULT 5)",
            &[],
        )
        .await
        .unwrap();
    }

    // Begin an interactive RR transaction on Tenant 1 BEFORE Tenant 2 runs DDL:
    let (tok_t1, _) = sql
        .txn_manager()
        .begin(&t1, IsolationLevel::RepeatableRead, false)
        .unwrap();
    // Tenant 2 runs DDL — must NOT invalidate Tenant 1's catalog epoch or trigger false cross-tenant interference!
    sql.execute(
        &t2,
        opts_tx(None),
        "CREATE TABLE t2_extra (id BIGINT PRIMARY KEY)",
        &[],
    )
    .await
    .unwrap();

    // Interleave identical parameterized SQL across Tenant 1 and Tenant 2 (exercises multi-tenant FastPlan caches + PkPointInsert!)
    let ins_t1 = sql
        .execute(
            &t1,
            opts_tx(Some(tok_t1.tx_id)),
            "INSERT INTO items (sku) VALUES (?)",
            &[Datum::String("t1-sku-a".into())],
        )
        .await
        .unwrap();
    assert_eq!((ins_t1.rows_affected, ins_t1.last_insert_id), (1, Some(1)));
    sql.txn_manager()
        .commit(t1.tenant_id, tok_t1.tx_id, Durability::Sync, None)
        .await
        .unwrap();

    let ins_t2 = sql
        .execute(
            &t2,
            opts_tx(None),
            "INSERT INTO items (sku) VALUES (?)",
            &[Datum::String("t2-sku-b".into())],
        )
        .await
        .unwrap();
    assert_eq!((ins_t2.rows_affected, ins_t2.last_insert_id), (1, Some(1)));
    assert!(matches!(
        sql.execute(
            &t1,
            opts_tx(None),
            "INSERT INTO items (id, sku, qty) VALUES (?, ?, ?)",
            &[
                Datum::Int64(1),
                Datum::String("dup".into()),
                Datum::Int64(1)
            ]
        )
        .await,
        Err(DbError::DuplicateKey(_))
    ));
    assert_eq!(
        sql.execute(
            &t1,
            opts_tx(None),
            "SELECT sku, qty FROM items WHERE id = ?",
            &[Datum::Int64(1)]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::String("t1-sku-a".into()), Datum::Int64(5)]]
    );
    assert_eq!(
        sql.execute(
            &t2,
            opts_tx(None),
            "SELECT sku, qty FROM items WHERE id = ?",
            &[Datum::Int64(1)]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::String("t2-sku-b".into()), Datum::Int64(5)]]
    );
    sql.execute(
        &t1,
        opts_tx(None),
        "UPDATE items SET qty = qty + ? WHERE id = ?",
        &[Datum::Int64(10), Datum::Int64(1)],
    )
    .await
    .unwrap();
    assert_eq!(
        sql.execute(
            &t1,
            opts_tx(None),
            "SELECT qty FROM items WHERE id = ?",
            &[Datum::Int64(1)]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::Int64(15)]]
    );
    assert_eq!(
        sql.execute(
            &t2,
            opts_tx(None),
            "DELETE FROM items WHERE id = ?",
            &[Datum::Int64(1)]
        )
        .await
        .unwrap()
        .rows_affected,
        1
    );
    assert!(
        sql.execute(
            &t2,
            opts_tx(None),
            "SELECT sku FROM items WHERE id = ?",
            &[Datum::Int64(1)]
        )
        .await
        .unwrap()
        .rows
        .is_empty()
    );

    // 2. Composite Primary Key & Composite B-Tree Index multi-column prefix + tightened range intersection!
    sql.execute(
        &t1,
        opts_tx(None),
        "CREATE TABLE ledger (org_id BIGINT, acct_id BIGINT, seq BIGINT, amount DECIMAL(10,2), PRIMARY KEY (org_id, acct_id, seq), INDEX idx_acct_amt (acct_id, amount))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &t1,
        opts_tx(None),
        "INSERT INTO ledger VALUES (1, 100, 1, 10.00), (1, 100, 5, 60.00), (1, 100, 8, 120.00), (1, 100, 25, 300.00), (1, 200, 7, 80.00), (2, 100, 6, 90.00)",
        &[],
    )
    .await
    .unwrap();

    // Composite PK prefix (org_id=1, acct_id=100) + intersecting range bounds (seq > 10 AND seq > 2 AND seq < 25 AND seq <= 8 -> (5..=8] tightened to >10 => empty; >2 AND >5 AND <=20 AND <=10 => [8])!
    let exp_pk = sql
        .execute(&t1, opts_tx(None), "EXPLAIN SELECT seq FROM ledger WHERE org_id = 1 AND acct_id = 100 AND seq > 2 AND seq > 5 AND seq <= 20 AND seq <= 10", &[])
        .await
        .unwrap();
    assert!(
        exp_pk.rows[0][0]
            .to_string_lossy()
            .unwrap()
            .contains("PkRangeScan(ledger)"),
        "expected composite PkRangeScan, got {:?}",
        exp_pk.rows
    );

    // Tight max_scan_rows=2 proves composite PkRangeScan scanned ONLY row (1, 100, 8) (and NOT the 6-row table or wider seq > 2 range!)
    let mut tight_q = t1.clone();
    tight_q.quota.max_scan_rows = 2;
    assert_eq!(
        sql.execute(&tight_q, opts_tx(None), "SELECT seq FROM ledger WHERE org_id = 1 AND acct_id = 100 AND seq > 2 AND seq > 5 AND seq <= 20 AND seq <= 10", &[])
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(8)]]
    );

    // Composite secondary index (acct_id = 100 AND amount >= 50.00 AND amount < 200.00) -> matches seq 5 (60), 6 (90), 8 (120) = 3 entries!
    let exp_sec = sql
        .execute(&t1, opts_tx(None), "EXPLAIN SELECT seq FROM ledger WHERE acct_id = 100 AND amount >= 50.00 AND amount < 200.00", &[])
        .await
        .unwrap();
    assert!(
        exp_sec.rows[0][0]
            .to_string_lossy()
            .unwrap()
            .contains("IndexScan(ledger USING idx_acct_amt)")
    );
    tight_q.quota.max_scan_rows = 3;
    assert_eq!(
        sql.execute(&tight_q, opts_tx(None), "SELECT seq FROM ledger WHERE acct_id = 100 AND amount >= 50.00 AND amount < 200.00 ORDER BY seq", &[])
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(5)], vec![Datum::Int64(6)], vec![Datum::Int64(8)]]
    );

    // 3. JOIN single-table WHERE pushdown + Outer-Join IS NULL preservation + Streaming Aggregates!
    sql.execute(
        &t1,
        opts_tx(None),
        "CREATE TABLE j_users (id BIGINT PRIMARY KEY, name VARCHAR(32), big_doc JSON)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&t1, opts_tx(None), "CREATE TABLE j_orders (id BIGINT PRIMARY KEY, uid BIGINT, amt DOUBLE, INDEX idx_uid (uid))", &[]).await.unwrap();
    let big_json = format!(r#"{{"pad":"{}"}}"#, "z".repeat(250));
    for i in 1..=8i64 {
        sql.execute(
            &t1,
            opts_tx(None),
            "INSERT INTO j_users VALUES (?, ?, ?)",
            &[
                Datum::Int64(i),
                Datum::String(format!("u{i}")),
                Datum::String(big_json.clone()),
            ],
        )
        .await
        .unwrap();
        if i <= 6 {
            sql.execute(
                &t1,
                opts_tx(None),
                "INSERT INTO j_orders VALUES (?, ?, ?)",
                &[
                    Datum::Int64(i * 10),
                    Datum::Int64(i),
                    Datum::Float64(i as f64 * 12.5),
                ],
            )
            .await
            .unwrap();
        }
    }
    // Under max_scan_rows = 2, a full table scan of 8-row j_users or 6-row j_orders would FAIL with QueryLimitExceeded;
    // JOIN WHERE pushdown turns j_users into PkPointGet(id=4) and j_orders into IndexScan(uid=4), scanning 1 row each!
    tight_q.quota.max_scan_rows = 2;
    assert_eq!(
        sql.execute(
            &tight_q,
            opts_tx(None),
            "SELECT u.name, o.amt FROM j_users u JOIN j_orders o ON u.id = o.uid WHERE u.id = 4 AND o.uid = 4",
            &[],
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::String("u4".into()), Datum::Float64(50.0)]]
    );
    // LEFT JOIN ... WHERE o.id IS NULL must NOT push o.id IS NULL into right side before outer join!
    assert_eq!(
        sql.execute(
            &t1,
            opts_tx(None),
            "SELECT u.id FROM j_users u LEFT JOIN j_orders o ON u.id = o.uid WHERE o.id IS NULL ORDER BY u.id",
            &[],
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::Int64(7)], vec![Datum::Int64(8)]]
    );
    // Streaming Float64/Decimal aggregates
    assert_eq!(
        sql.execute(
            &t1,
            opts_tx(None),
            "SELECT COUNT(amt), SUM(amt), AVG(amt), MIN(amt), MAX(amt) FROM j_orders",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![
            Datum::Int64(6),
            Datum::Float64(262.5),
            Datum::Float64(43.75),
            Datum::Float64(12.5),
            Datum::Float64(75.0)
        ]]
    );

    // 4. Online CREATE INDEX is NOT blocked by an active read-only transaction, AND orphan WriteOnly indexes auto-recover!
    let (tok_ro_long, _) = sql
        .txn_manager()
        .begin(&t1, IsolationLevel::RepeatableRead, true)
        .unwrap();
    sql.execute_create_index_online(
        &t1,
        "default",
        "CREATE INDEX idx_uname ON j_users (name)",
        false,
    )
    .await
    .unwrap();
    sql.txn_manager()
        .rollback(t1.tenant_id, tok_ro_long.tx_id)
        .await
        .unwrap();

    // Inject an orphaned WriteOnly index directly into table schema (simulating crash after Phase A before backfill)
    {
        let mut tx = simpledb_txn::EphemeralTxGuard::new(
            sql.txn_manager(),
            sql.txn_manager()
                .begin_ephemeral(&t1, IsolationLevel::RepeatableRead, false)
                .unwrap(),
        );
        let mut schema = sql
            .catalog()
            .get_table_for_update(
                t1.tenant_id,
                "default",
                "j_orders",
                &mut tx,
                sql.txn_manager().lock_manager(),
            )
            .await
            .unwrap()
            .unwrap();
        let orphan_id = schema.next_index_id;
        schema.next_index_id += 1;
        schema.indexes.push(simpledb_catalog::IndexDef {
            index_id: orphan_id,
            name: "idx_orphan_amt".into(),
            columns: vec!["amt".into()],
            is_unique: false,
            is_global: false,
            kind: IndexKind::BTree,
            state: IndexState::WriteOnly,
        });
        sql.catalog()
            .save_table_schema(
                t1.tenant_id,
                &schema,
                &mut tx,
                sql.txn_manager().lock_manager(),
            )
            .await
            .unwrap();
        tx.commit(Durability::Sync, None).await.unwrap();
    }

    assert_eq!(sql.recover_orphan_write_only_indexes().await.unwrap(), 1);
    let mut recovered_ready = false;
    for _ in 0..40 {
        let s = sql
            .catalog()
            .get_table(t1.tenant_id, "default", "j_orders", None)
            .await
            .unwrap()
            .unwrap();
        if s.indexes
            .iter()
            .any(|i| i.name == "idx_orphan_amt" && i.state == IndexState::Ready)
        {
            recovered_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        recovered_ready,
        "orphan WriteOnly index must automatically backfill and transition to Ready"
    );
    assert_eq!(
        sql.execute(
            &tight_q,
            opts_tx(None),
            "SELECT id FROM j_orders WHERE amt = 37.5",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::Int64(30)]]
    );
}

#[tokio::test]
async fn round3_inlj_pk_and_secondary_index_plus_empty_driving_shortcircuit() {
    let (_tmp, sql, tenant) = setup_sql().await;
    sql.execute(
        &tenant,
        default_opts(),
        "CREATE TABLE inlj_users (id INT PRIMARY KEY, name VARCHAR(64))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tenant, default_opts(), "CREATE TABLE inlj_orders (id INT PRIMARY KEY, uid INT NOT NULL, note VARCHAR(64), INDEX idx_uid (uid))", &[]).await.unwrap();
    sql.execute(
        &tenant,
        default_opts(),
        "CREATE TABLE inlj_profiles (uid INT PRIMARY KEY, bio VARCHAR(64))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tenant, default_opts(), "CREATE TABLE inlj_items (order_id INT NOT NULL, seq INT NOT NULL, qty INT NOT NULL, PRIMARY KEY (order_id, seq))", &[]).await.unwrap();

    for i in 1..=20i64 {
        sql.execute(
            &tenant,
            default_opts(),
            "INSERT INTO inlj_users VALUES (?, ?)",
            &[Datum::Int64(i), Datum::String(format!("u{i}"))],
        )
        .await
        .unwrap();
        sql.execute(
            &tenant,
            default_opts(),
            "INSERT INTO inlj_profiles VALUES (?, ?)",
            &[Datum::Int64(i), Datum::String(format!("bio{i}"))],
        )
        .await
        .unwrap();
        if i <= 19 {
            for k in 0..2i64 {
                let oid = i * 10 + k;
                sql.execute(
                    &tenant,
                    default_opts(),
                    "INSERT INTO inlj_orders VALUES (?, ?, ?)",
                    &[
                        Datum::Int64(oid),
                        Datum::Int64(i),
                        Datum::String(format!("n{oid}")),
                    ],
                )
                .await
                .unwrap();
                sql.execute(
                    &tenant,
                    default_opts(),
                    "INSERT INTO inlj_items VALUES (?, 1, ?), (?, 2, ?)",
                    &[
                        Datum::Int64(oid),
                        Datum::Int64(oid),
                        Datum::Int64(oid),
                        Datum::Int64(oid + 1),
                    ],
                )
                .await
                .unwrap();
            }
        }
    }

    // 1. Verify EXPLAIN reports PkLookupJoin / IndexNestedLoopJoin / PkPrefixLookupJoin / HashJoin accurately
    let exp_sec = sql.execute(&tenant, default_opts(), "EXPLAIN SELECT u.name, o.id FROM inlj_users u JOIN inlj_orders o ON u.id = o.uid WHERE u.id = 5", &[]).await.unwrap().rows[0][0].to_string_lossy().unwrap();
    assert!(
        exp_sec.contains("IndexNestedLoopJoin(inlj_orders USING idx_uid)"),
        "expected INLJ in EXPLAIN, got: {exp_sec}"
    );

    let exp_pk = sql.execute(&tenant, default_opts(), "EXPLAIN SELECT u.name, p.bio FROM inlj_users u JOIN inlj_profiles p ON u.id = p.uid WHERE u.id = 5", &[]).await.unwrap().rows[0][0].to_string_lossy().unwrap();
    assert!(
        exp_pk.contains("PkLookupJoin(inlj_profiles)"),
        "expected PkLookupJoin in EXPLAIN, got: {exp_pk}"
    );

    let exp_pfx = sql.execute(&tenant, default_opts(), "EXPLAIN SELECT o.id, i.seq FROM inlj_orders o JOIN inlj_items i ON o.id = i.order_id WHERE o.id = 50", &[]).await.unwrap().rows[0][0].to_string_lossy().unwrap();
    assert!(
        exp_pfx.contains("PkPrefixLookupJoin(inlj_items)"),
        "expected PkPrefixLookupJoin in EXPLAIN, got: {exp_pfx}"
    );

    let exp_hash = sql.execute(&tenant, default_opts(), "EXPLAIN SELECT u.name, o.note FROM inlj_users u JOIN inlj_orders o ON u.name = o.note WHERE u.id = 5", &[]).await.unwrap().rows[0][0].to_string_lossy().unwrap();
    assert!(
        exp_hash.contains("HashJoin(inlj_orders)"),
        "unindexed join must stay HashJoin, got: {exp_hash}"
    );

    // 2. Under tight max_scan_rows=4 (far below 38 orders / 20 profiles / 76 items), INLJ queries WITHOUT right-table WHERE predicates must SUCCEED!
    let mut tight = tenant.clone();
    tight.quota.max_scan_rows = 4;

    assert_eq!(
        sql.execute(&tight, default_opts(), "SELECT u.name, o.id FROM inlj_users u JOIN inlj_orders o ON u.id = o.uid WHERE u.id = 5 ORDER BY o.id", &[]).await.unwrap().rows,
        vec![vec![Datum::String("u5".into()), Datum::Int64(50)], vec![Datum::String("u5".into()), Datum::Int64(51)]]
    );
    assert_eq!(
        sql.execute(&tight, default_opts(), "SELECT u.name, p.bio FROM inlj_users u JOIN inlj_profiles p ON u.id = p.uid WHERE u.id = 5", &[]).await.unwrap().rows,
        vec![vec![Datum::String("u5".into()), Datum::String("bio5".into())]]
    );
    assert_eq!(
        sql.execute(&tight, default_opts(), "SELECT o.id, i.seq, i.qty FROM inlj_orders o JOIN inlj_items i ON o.id = i.order_id WHERE o.id = 50 ORDER BY i.seq", &[]).await.unwrap().rows,
        vec![vec![Datum::Int64(50), Datum::Int64(1), Datum::Int64(50)], vec![Datum::Int64(50), Datum::Int64(2), Datum::Int64(51)]]
    );
    // LEFT JOIN INLJ preserves unmatched driving row (user 20 has 0 orders)
    assert_eq!(
        sql.execute(&tight, default_opts(), "SELECT u.name, o.id FROM inlj_users u LEFT JOIN inlj_orders o ON u.id = o.uid WHERE u.id = 20", &[]).await.unwrap().rows,
        vec![vec![Datum::String("u20".into()), Datum::Null]]
    );

    // 3. Empty-driving-side short-circuit: even with max_scan_rows=1 and an UNINDEXED join predicate, 0 driving rows reads 0 rows from 38-row right table!
    let mut ultra_tight = tenant.clone();
    ultra_tight.quota.max_scan_rows = 1;
    assert!(sql.execute(&ultra_tight, default_opts(), "SELECT u.name, o.note FROM inlj_users u JOIN inlj_orders o ON u.name = o.note WHERE u.id = 9999", &[]).await.unwrap().rows.is_empty());
    assert!(sql.execute(&ultra_tight, default_opts(), "SELECT u.name, o.note FROM inlj_users u LEFT JOIN inlj_orders o ON u.name = o.note WHERE u.id = 9999", &[]).await.unwrap().rows.is_empty());
}

#[tokio::test]
async fn round4_covering_index_reverse_order_by_limit_and_cbo_join_reordering() {
    use bytes::Bytes;
    use simpledb_common::IsolationLevel;
    use simpledb_common::codec::encode_row_key;
    use simpledb_storage::WriteOp;

    let (_tmp, sql, tenant) = setup_sql().await;
    sql.execute(
        &tenant,
        default_opts(),
        "CREATE TABLE r4_users (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        default_opts(),
        "CREATE TABLE r4_orders (id INT PRIMARY KEY, uid INT NOT NULL, status VARCHAR(16) COLLATE utf8mb4_bin NOT NULL, payload TEXT, INDEX idx_uid_status (uid, status))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        default_opts(),
        "CREATE TABLE r4_items (oid INT NOT NULL, seq INT NOT NULL, price INT NOT NULL, PRIMARY KEY (oid, seq))",
        &[],
    )
    .await
    .unwrap();

    for u in 1..=20i64 {
        sql.execute(
            &tenant,
            default_opts(),
            "INSERT INTO r4_users VALUES (?, ?)",
            &[Datum::Int64(u), Datum::String(format!("user_{u}"))],
        )
        .await
        .unwrap();
        for k in 1..=3i64 {
            let oid = (u - 1) * 3 + k; // 1..=60
            let st = if k % 2 == 1 { "paid" } else { "open" };
            sql.execute(
                &tenant,
                default_opts(),
                "INSERT INTO r4_orders VALUES (?, ?, ?, ?)",
                &[
                    Datum::Int64(oid),
                    Datum::Int64(u),
                    Datum::String(st.into()),
                    Datum::String("p".repeat(120)),
                ],
            )
            .await
            .unwrap();
            sql.execute(
                &tenant,
                default_opts(),
                "INSERT INTO r4_items VALUES (?, 1, ?)",
                &[Datum::Int64(oid), Datum::Int64(oid * 10)],
            )
            .await
            .unwrap();
        }
    }

    // 1. Covering Index Scan (Index-Only Scan): EXPLAIN shows `Using index`, AND deleting a raw base row key
    //    proves covering queries never even touch the primary row key!
    let exp_cov = sql
        .execute(
            &tenant,
            default_opts(),
            "EXPLAIN SELECT id, uid, status FROM r4_orders WHERE uid = 4",
            &[],
        )
        .await
        .unwrap();
    assert!(
        exp_cov.rows[0][6]
            .to_string_lossy()
            .unwrap()
            .contains("Using index"),
        "expected Using index in Extra: {:?}",
        exp_cov.rows[0]
    );

    let ord_schema = sql
        .catalog()
        .get_table(tenant.tenant_id, "default", "r4_orders", None)
        .await
        .unwrap()
        .unwrap();
    let probe_rk = encode_row_key(tenant.tenant_id, ord_schema.table_id, &[Datum::Int64(10)]); // uid=4's first order (oid=10)
    let saved_rv = sql
        .storage()
        .get_raw(&probe_rk, sql.storage().visible_lsn())
        .await
        .unwrap()
        .unwrap();
    sql.storage()
        .commit_batch(
            tenant.tenant_id,
            vec![WriteOp::Delete {
                key: probe_rk.clone(),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();

    // Covering query reads `(id, uid, status)` purely from `idx_uid_status` -> still returns all 3 rows (10, 11, 12)!
    let cov_rows = sql
        .execute(
            &tenant,
            default_opts(),
            "SELECT id, uid, status FROM r4_orders WHERE uid = 4 ORDER BY id ASC",
            &[],
        )
        .await
        .unwrap()
        .rows;
    assert_eq!(
        cov_rows,
        vec![
            vec![
                Datum::Int64(10),
                Datum::Int64(4),
                Datum::String("paid".into())
            ],
            vec![
                Datum::Int64(11),
                Datum::Int64(4),
                Datum::String("open".into())
            ],
            vec![
                Datum::Int64(12),
                Datum::Int64(4),
                Datum::String("paid".into())
            ],
        ]
    );
    // Restore raw base row so storage remains consistent for subsequent tests
    sql.storage()
        .commit_batch(
            tenant.tenant_id,
            vec![WriteOp::Put {
                key: probe_rk,
                value: Bytes::from(saved_rv.to_vec()),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();

    // 2. Bidirectional ORDER BY ... DESC LIMIT Sort Elimination (zero filesort + O(LIMIT) scan under max_scan_rows=4 on 60-row table!)
    let exp_rev = sql
        .execute(
            &tenant,
            default_opts(),
            "EXPLAIN SELECT id, uid FROM r4_orders ORDER BY id DESC LIMIT 3",
            &[],
        )
        .await
        .unwrap();
    let (plan_txt, extra_txt) = (
        exp_rev.rows[0][0].to_string_lossy().unwrap(),
        exp_rev.rows[0][6].to_string_lossy().unwrap(),
    );
    assert!(
        !plan_txt.contains("Sort") && extra_txt.contains("Backward index scan"),
        "expected sort elimination + backward scan, got plan={plan_txt}, extra={extra_txt}"
    );

    let mut tight = tenant.clone();
    tight.quota.max_scan_rows = 4;
    assert_eq!(
        sql.execute(
            &tight,
            default_opts(),
            "SELECT id FROM r4_orders ORDER BY id DESC LIMIT 3",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![
            vec![Datum::Int64(60)],
            vec![Datum::Int64(59)],
            vec![Datum::Int64(58)]
        ]
    );
    // Order-driven secondary index upgrade + backward scan + covering index WITHOUT any WHERE clause!
    assert_eq!(
        sql.execute(
            &tight,
            default_opts(),
            "SELECT uid, status, id FROM r4_orders ORDER BY uid DESC, status DESC LIMIT 3",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![
            vec![
                Datum::Int64(20),
                Datum::String("paid".into()),
                Datum::Int64(60)
            ],
            vec![
                Datum::Int64(20),
                Datum::String("paid".into()),
                Datum::Int64(58)
            ],
            vec![
                Datum::Int64(20),
                Datum::String("open".into()),
                Datum::Int64(59)
            ],
        ]
    );

    // Reverse ORDER BY ... DESC LIMIT inside an uncommitted interactive transaction with buffered writes & deletes!
    let (tok, _) = sql
        .txn_manager()
        .begin(&tight, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let mut tx_opts = default_opts();
    tx_opts.tx_id = Some(tok.tx_id);
    sql.execute(
        &tight,
        tx_opts.clone(),
        "INSERT INTO r4_orders VALUES (61, 20, 'paid', 'tx_new')",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tight,
        tx_opts.clone(),
        "DELETE FROM r4_orders WHERE id = 59",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        sql.execute(
            &tight,
            tx_opts,
            "SELECT id FROM r4_orders ORDER BY id DESC LIMIT 3",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![
            vec![Datum::Int64(61)],
            vec![Datum::Int64(60)],
            vec![Datum::Int64(58)]
        ]
    );
    sql.txn_manager()
        .rollback(tight.tenant_id, tok.tx_id)
        .await
        .unwrap();

    // 3. Lightweight CBO INNER JOIN Reordering: syntactic order puts 60-row `r4_orders` / `r4_items` FIRST and 1-row `r4_users` LAST!
    let exp_cbo = sql.execute(
        &tenant,
        default_opts(),
        "EXPLAIN SELECT o.id, u.name FROM r4_orders o JOIN r4_users u ON o.uid = u.id WHERE u.id = 4",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        exp_cbo.rows[0][2],
        Datum::String("r4_users".into()),
        "CBO must flip filtered r4_users to driving table"
    );
    assert!(
        exp_cbo.rows[0][6]
            .to_string_lossy()
            .unwrap()
            .contains("CBO join reorder")
    );
    assert!(
        exp_cbo.rows[0][0]
            .to_string_lossy()
            .unwrap()
            .contains("IndexNestedLoopJoin(r4_orders USING idx_uid_status)")
    );

    let mut tight_join = tenant.clone();
    tight_join.quota.max_scan_rows = 5;
    // Syntactic order would scan all 60 rows of `r4_orders` and fail `max_scan_rows=5`; CBO flips to `r4_users` -> INLJ `r4_orders` -> INLJ `r4_items`
    // while preserving exact syntactic column projection `(i.price, o.id, u.name)`!
    let cbo_3way = sql
        .execute(
            &tight_join,
            default_opts(),
            "SELECT i.price, o.id, u.name FROM r4_items i JOIN r4_orders o ON i.oid = o.id JOIN r4_users u ON o.uid = u.id WHERE u.id = 4 ORDER BY o.id ASC",
            &[],
        )
        .await
        .unwrap()
        .rows;
    assert_eq!(
        cbo_3way,
        vec![
            vec![
                Datum::Int64(100),
                Datum::Int64(10),
                Datum::String("user_4".into())
            ],
            vec![
                Datum::Int64(110),
                Datum::Int64(11),
                Datum::String("user_4".into())
            ],
            vec![
                Datum::Int64(120),
                Datum::Int64(12),
                Datum::String("user_4".into())
            ],
        ]
    );
}

#[tokio::test]
async fn deep_audit_sql_correctness_regressions() {
    use rust_decimal::Decimal;
    use simpledb_common::{DbError, IsolationLevel};

    let (_tmp, sql, tenant) = setup_sql().await;
    sql.execute(
        &tenant,
        default_opts(),
        "CREATE TABLE audit_t (id INT PRIMARY KEY, a INT, b INT, s VARCHAR(64))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        default_opts(),
        "INSERT INTO audit_t VALUES (1, 10, 20, '100% legit_val'), (2, 30, 40, '1000 legitXval')",
        &[],
    )
    .await
    .unwrap();

    // 1. FastPlan::PkPointSelect with FOR UPDATE / FOR SHARE MUST be rejected in BEGIN READ ONLY!
    let (ro_tok, _) = sql
        .txn_manager()
        .begin(&tenant, IsolationLevel::RepeatableRead, true)
        .unwrap();
    let mut ro_opts = default_opts();
    ro_opts.tx_id = Some(ro_tok.tx_id);
    assert!(matches!(
        sql.execute(
            &tenant,
            ro_opts.clone(),
            "SELECT id, a FROM audit_t WHERE id = 1 FOR UPDATE",
            &[]
        )
        .await,
        Err(DbError::ReadOnly)
    ));
    assert!(matches!(
        sql.execute(
            &tenant,
            ro_opts,
            "SELECT id, a FROM audit_t WHERE id = 1 FOR SHARE",
            &[]
        )
        .await,
        Err(DbError::ReadOnly)
    ));
    sql.txn_manager()
        .rollback(tenant.tenant_id, ro_tok.tx_id)
        .await
        .unwrap();

    // 2. DROP DATABASE default MUST fail WITHOUT deleting tables or rows in default!
    assert!(matches!(
        sql.execute(&tenant, default_opts(), "DROP DATABASE default", &[])
            .await,
        Err(DbError::Forbidden(_))
    ));
    assert_eq!(
        sql.execute(&tenant, default_opts(), "SELECT COUNT(*) FROM audit_t", &[])
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(2)]]
    );

    // 3. ON DUPLICATE KEY UPDATE supports VALUES(col) AND simultaneous assignment (a = b, b = a)!
    sql.execute(
        &tenant,
        default_opts(),
        "INSERT INTO audit_t (id, a, b, s) VALUES (1, 99, 88, 'proposed') ON DUPLICATE KEY UPDATE a = b, b = a, s = VALUES(s)",
        &[],
    ).await.unwrap();
    assert_eq!(
        sql.execute(
            &tenant,
            default_opts(),
            "SELECT a, b, s FROM audit_t WHERE id = 1",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![
            Datum::Int64(20),
            Datum::Int64(10),
            Datum::String("proposed".into())
        ]]
    );

    // 4. Set operations reject mismatched column counts
    assert!(matches!(
        sql.execute(&tenant, default_opts(), "SELECT 1, 2 UNION SELECT 3", &[])
            .await,
        Err(DbError::SemanticError(_))
    ));

    // 5. InvertedIndexEqLimit enforces max_scan_rows AND preserves DECIMAL PK scale (no lossy covering decode)!
    sql.execute(
        &tenant,
        default_opts(),
        "CREATE TABLE inv_dec (id DECIMAL(10,2) PRIMARY KEY, doc JSON NOT NULL)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        default_opts(),
        "CREATE INDEX idx_inv_dec ON inv_dec (doc) USING INVERTED",
        &[],
    )
    .await
    .unwrap();
    for i in 1..=5i64 {
        sql.execute(
            &tenant,
            default_opts(),
            &format!("INSERT INTO inv_dec VALUES ({i}.50, '{{\"tag\":\"hot\"}}')"),
            &[],
        )
        .await
        .unwrap();
    }
    let dec_rows = sql
        .execute(
            &tenant,
            default_opts(),
            "SELECT id, doc->>'$.tag' FROM inv_dec WHERE doc->>'$.tag' = 'hot' LIMIT 2",
            &[],
        )
        .await
        .unwrap()
        .rows;
    assert_eq!(dec_rows.len(), 2);
    assert_eq!(
        dec_rows[0][0].to_string_lossy().unwrap(),
        "1.50",
        "DECIMAL PK scale must be preserved"
    );
    let mut tiny_quota = tenant.clone();
    tiny_quota.quota.max_scan_rows = 2;
    assert!(matches!(
        sql.execute(
            &tiny_quota,
            default_opts(),
            "SELECT id, doc->>'$.tag' FROM inv_dec WHERE doc->>'$.tag' = 'hot' LIMIT 5",
            &[]
        )
        .await,
        Err(DbError::QueryLimitExceeded(_))
    ));

    // 6. ORDER BY json_col uses total-preorder cmp_sql (consistent with WHERE/EqKey:
    // JsonNull < -5 < true(=1) < 10 < "abc"), NOT memcomparable index bytes (which puts true last)!
    sql.execute(
        &tenant,
        default_opts(),
        "CREATE TABLE j_ord (id INT PRIMARY KEY, j JSON NOT NULL, INDEX idx_j (j))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        default_opts(),
        "INSERT INTO j_ord VALUES (1, 'true'), (2, '10'), (3, '\"abc\"'), (4, 'null'), (5, '-5')",
        &[],
    )
    .await
    .unwrap();
    let ordered: Vec<String> = sql
        .execute(
            &tenant,
            default_opts(),
            "SELECT j FROM j_ord ORDER BY j ASC",
            &[],
        )
        .await
        .unwrap()
        .rows
        .into_iter()
        .map(|r| r[0].to_string_lossy().unwrap())
        .collect();
    assert_eq!(ordered, vec!["null", "-5", "true", "10", "\"abc\""]);

    // 7. LIKE escape_char (default `\` and custom `ESCAPE '!'`) + LIKE/SUBSTRING in aggregates & subqueries!
    assert_eq!(
        sql.execute(
            &tenant,
            default_opts(),
            r"SELECT id FROM audit_t WHERE s LIKE '100\% legit\_val'",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::Int64(2)]]
            .into_iter()
            .filter(|_| false)
            .collect::<Vec<_>>() // id=1 was updated to 'proposed', insert fresh row
    );
    sql.execute(
        &tenant,
        default_opts(),
        "INSERT INTO audit_t VALUES (3, 1, 2, '100% legit_val')",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        sql.execute(
            &tenant,
            default_opts(),
            r"SELECT id FROM audit_t WHERE s LIKE '100\% legit\_val'",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::Int64(3)]]
    );
    assert_eq!(
        sql.execute(
            &tenant,
            default_opts(),
            "SELECT id FROM audit_t WHERE s LIKE '100!% legit!_val' ESCAPE '!'",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::Int64(3)]]
    );
    // SUBSTRING and LIKE wrapping aggregates
    assert_eq!(
        sql.execute(
            &tenant,
            default_opts(),
            "SELECT SUBSTRING(MAX(s), 1, 3), MAX(s) LIKE 'pro%' FROM audit_t",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![Datum::String("pro".into()), Datum::Bool(true)]]
    );
    // SUBSTRING inside window projection
    let win_out = sql.execute(&tenant, default_opts(), "SELECT ROW_NUMBER() OVER (ORDER BY id), SUBSTRING(LAG(s) OVER (ORDER BY id), 1, 3) FROM audit_t ORDER BY id", &[]).await.unwrap();
    assert_eq!(win_out.columns[0].data_type, "BIGINT");
    assert_eq!(win_out.rows[1][1], Datum::String("pro".into()));

    // 8. ROUND negative/large precision, FLOOR/CEIL type checking & Decimal precision, UNIX_TIMESTAMP(arg)
    assert_eq!(
        sql.execute(&tenant, default_opts(), "SELECT ROUND(1234, -2)", &[])
            .await
            .unwrap()
            .rows[0][0],
        Datum::Decimal(Decimal::from(1200))
    );
    let rounded = sql
        .execute(
            &tenant,
            default_opts(),
            "SELECT ROUND(49999999999999999999999999999, -29),
                ROUND(50000000000000000000000000000, -29),
                ROUND(-50000000000000000000000000000, -29),
                ROUND(79228162514264337593543950335, -30)",
            &[],
        )
        .await
        .unwrap();
    let unit = bigdecimal::BigDecimal::from(10i128.pow(29));
    assert_eq!(
        rounded.rows[0],
        vec![
            Datum::Decimal(Decimal::ZERO),
            Datum::WideDecimal(unit.clone()),
            Datum::WideDecimal(-unit),
            Datum::Decimal(Decimal::ZERO)
        ]
    );
    let r_big = sql
        .execute(&tenant, default_opts(), "SELECT ROUND(1.25, 500)", &[])
        .await
        .unwrap()
        .rows[0][0]
        .clone();
    assert_eq!(r_big, Datum::Decimal(Decimal::new(125, 2)));
    assert_eq!(
        sql.execute(
            &tenant,
            default_opts(),
            "SELECT FLOOR(3.7), CEIL(3.2), TRIM('  hi  '), TRIM(LEADING 'x' FROM 'xxxhi')",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![vec![
            Datum::Int64(3),
            Datum::Int64(4),
            Datum::String("hi".into()),
            Datum::String("hi".into())
        ]]
    );
    assert!(matches!(
        sql.execute(&tenant, default_opts(), "SELECT FLOOR('not_a_number')", &[])
            .await,
        Err(DbError::TypeError(_))
    ));
    assert!(matches!(
        sql.execute(&tenant, default_opts(), "SELECT CEIL('not_a_number')", &[])
            .await,
        Err(DbError::TypeError(_))
    ));
    assert_eq!(
        sql.execute(
            &tenant,
            default_opts(),
            "SELECT UNIX_TIMESTAMP('2025-01-01 00:00:00')",
            &[]
        )
        .await
        .unwrap()
        .rows[0][0],
        Datum::Int64(1735689600)
    );

    // 9. MEMBER OF with escaped quotes and CASE THEN/ELSE
    assert_eq!(
        sql.execute(
            &tenant,
            default_opts(),
            r#"SELECT CASE WHEN 1=1 THEN 'it\'s' MEMBER OF ('["it\'s","ok"]') ELSE FALSE END"#,
            &[]
        )
        .await
        .unwrap()
        .rows[0][0],
        Datum::Bool(true)
    );
}

#[tokio::test]
async fn test_window_avg_sum_precision_and_group_by_select_alias() {
    use rust_decimal::Decimal;
    use simpledb_common::DbError;
    let (_tmp, sql, tenant) = setup_sql().await;
    let q = |s: &'static str| {
        let sql = &sql;
        let tenant = &tenant;
        async move { sql.execute(tenant, default_opts(), s, &[]).await }
    };

    // --- 1. Window AVG() precision on BIGINT beyond 2^53 (9007199254740993) ---
    q("CREATE TABLE big_win (id INT PRIMARY KEY, v BIGINT)")
        .await
        .unwrap();
    q("INSERT INTO big_win VALUES (1, 9007199254740993), (2, 9007199254740993), (3, 9007199254740995)").await.unwrap();
    let plain_avg = q("SELECT AVG(v) FROM big_win WHERE id = 1")
        .await
        .unwrap()
        .rows[0][0]
        .clone();
    assert_eq!(
        plain_avg,
        Datum::Decimal("9007199254740993".parse().unwrap())
    );
    let win_avg = q("SELECT id, AVG(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW), AVG(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), AVG(DISTINCT v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM big_win ORDER BY id").await.unwrap();
    assert_eq!(
        win_avg.rows[0][1],
        Datum::Decimal("9007199254740993".parse().unwrap())
    );
    assert_eq!(
        win_avg.rows[1][2],
        Datum::Decimal("9007199254740993".parse().unwrap())
    );
    assert_eq!(
        win_avg.rows[2][2],
        Datum::Decimal("9007199254740994".parse().unwrap())
    );
    assert_eq!(
        win_avg.rows[2][3],
        Datum::Decimal("9007199254740994".parse().unwrap())
    );

    // --- 2. Window SUM() after earlier Decimal prefix-sum overflow ---
    q("CREATE TABLE dec_ov (id INT PRIMARY KEY, d DECIMAL(29, 0))")
        .await
        .unwrap();
    q("INSERT INTO dec_ov VALUES (1, 50000000000000000000000000000), (2, 50000000000000000000000000000), (3, -50000000000000000000000000000), (4, 1)").await.unwrap();
    // Prefix sum after row 2 is 1e29 (> Decimal::MAX), but every window in ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING fits in Decimal!
    let r_ov = q("SELECT id, SUM(d) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) FROM dec_ov ORDER BY id").await.unwrap();
    assert_eq!(
        r_ov.rows[0][1],
        Datum::Decimal("50000000000000000000000000000".parse().unwrap())
    );
    assert_eq!(
        r_ov.rows[1][1],
        Datum::Decimal(Decimal::from(1)),
        "window [5e28, -5e28, 1] must equal exact 1, not 0.0"
    );
    assert_eq!(
        r_ov.rows[2][1],
        Datum::Decimal("-49999999999999999999999999999".parse().unwrap())
    );
    assert_eq!(r_ov.rows[3][1], Datum::Decimal(Decimal::from(1)));

    // Single-row window after overflowing prefix returns exact Decimal(1)
    let r_single = q("SELECT id, SUM(d) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM dec_ov ORDER BY id").await.unwrap();
    assert_eq!(r_single.rows[3][1], Datum::Decimal(Decimal::from(1)));

    // Cancellation inside a single window [5e28, 5e28, -5e28, -5e28, 1] == 1
    q("CREATE TABLE dec_cancel (id INT PRIMARY KEY, d DECIMAL(29, 0))")
        .await
        .unwrap();
    q("INSERT INTO dec_cancel VALUES (1, 50000000000000000000000000000), (2, 50000000000000000000000000000), (3, -50000000000000000000000000000), (4, -50000000000000000000000000000), (5, 1)").await.unwrap();
    let r_cancel = q("SELECT id, SUM(d) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM dec_cancel ORDER BY id").await.unwrap();
    for row in &r_cancel.rows {
        assert_eq!(row[1], Datum::Decimal(Decimal::from(1)));
    }
    assert!(matches!(
        q("SELECT id, SUM(d) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 4 FOLLOWING) FROM dec_cancel ORDER BY id").await,
        Err(DbError::DataOutOfRange(_))
    ));

    // Window whose true sum genuinely overflows Decimal::MAX must return DataOutOfRange (not silent Float64)
    let err_ov = q("SELECT id, SUM(d) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM dec_ov ORDER BY id").await;
    assert!(
        matches!(err_ov, Err(DbError::DataOutOfRange(_))),
        "overflowing Decimal window SUM must error, got {err_ov:?}"
    );

    // Window AVG() of [5e28, 5e28] fits in Decimal (5e28) even though intermediate sum is 1e29
    let r_avg_ov = q("SELECT id, AVG(d) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM dec_ov ORDER BY id").await.unwrap();
    assert_eq!(
        r_avg_ov.rows[1][1],
        Datum::Decimal("50000000000000000000000000000".parse().unwrap())
    );

    // --- 3. GROUP BY using SELECT aliases (MySQL 8.4 compatibility) ---
    q("CREATE TABLE sample (id INT PRIMARY KEY, n INT, tag VARCHAR(16))")
        .await
        .unwrap();
    q("INSERT INTO sample VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'a'), (4, 3, 'c')")
        .await
        .unwrap();

    // Direct reproduction: SELECT n+1 AS bucket, COUNT(*) FROM sample GROUP BY bucket
    let gb_alias = q("SELECT n+1 AS bucket, COUNT(*) FROM sample GROUP BY bucket ORDER BY bucket")
        .await
        .unwrap();
    let gb_expr = q("SELECT n+1 AS bucket, COUNT(*) FROM sample GROUP BY n+1 ORDER BY bucket")
        .await
        .unwrap();
    let gb_pos = q("SELECT n+1 AS bucket, COUNT(*) FROM sample GROUP BY 1 ORDER BY bucket")
        .await
        .unwrap();
    assert_eq!(
        gb_alias.rows,
        vec![
            vec![Datum::Int64(2), Datum::Int64(2)],
            vec![Datum::Int64(3), Datum::Int64(1)],
            vec![Datum::Int64(4), Datum::Int64(1)],
        ]
    );
    assert_eq!(gb_alias.rows, gb_expr.rows);
    assert_eq!(gb_alias.rows, gb_pos.rows);

    // Case-insensitive alias, expression over alias, HAVING with alias & aggregate alias
    let gb_ci = q("SELECT n+1 AS bucket, COUNT(*) AS cnt FROM sample GROUP BY BUCKET HAVING bucket >= 2 AND cnt >= 1 ORDER BY bucket").await.unwrap();
    assert_eq!(gb_ci.rows, gb_alias.rows);
    let gb_expr_alias =
        q("SELECT n+1 AS bucket, COUNT(*) AS cnt FROM sample GROUP BY bucket + 10 HAVING cnt = 2")
            .await
            .unwrap();
    assert_eq!(
        gb_expr_alias.rows,
        vec![vec![Datum::Int64(2), Datum::Int64(2)]]
    );

    // Non-aggregate HAVING with SELECT alias
    let hav_no_agg = q("SELECT id, n+1 AS bucket FROM sample HAVING bucket >= 3 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        hav_no_agg.rows,
        vec![
            vec![Datum::Int64(3), Datum::Int64(3)],
            vec![Datum::Int64(4), Datum::Int64(4)],
        ]
    );

    // WHERE must still reject SELECT aliases
    assert!(matches!(
        q("SELECT n+1 AS bucket FROM sample WHERE bucket > 2").await,
        Err(DbError::ColumnNotFound(_))
    ));
    // Qualified table.alias must be rejected
    assert!(matches!(
        q("SELECT n+1 AS bucket, COUNT(*) FROM sample GROUP BY sample.bucket").await,
        Err(DbError::ColumnNotFound(_))
    ));

    // MySQL 8.4 precedence: FROM column beats SELECT alias in GROUP BY (but ORDER BY prefers SELECT alias)
    q("CREATE TABLE gb_prec (id INT PRIMARY KEY, a INT, b INT)")
        .await
        .unwrap();
    q("INSERT INTO gb_prec VALUES (1, 1, 100), (2, 2, 100), (3, 1, 200)")
        .await
        .unwrap();
    // GROUP BY a groups by table column gb_prec.a (values 1 and 2 -> 2 groups), NOT alias `b AS a`
    let r_prec = q("SELECT a, b AS a_val, COUNT(*) FROM gb_prec GROUP BY a ORDER BY a")
        .await
        .unwrap();
    assert_eq!(r_prec.rows.len(), 2);
    let r_prec2 = q("SELECT a + 10 AS a, COUNT(*) FROM gb_prec GROUP BY a ORDER BY a")
        .await
        .unwrap();
    assert_eq!(
        r_prec2.rows,
        vec![
            vec![Datum::Int64(11), Datum::Int64(2)],
            vec![Datum::Int64(12), Datum::Int64(1)],
        ]
    );

    // GROUP BY alias referencing an aggregate, window, or ambiguous duplicate alias must error
    assert!(
        q("SELECT COUNT(*) AS cnt FROM sample GROUP BY cnt")
            .await
            .is_err()
    );
    assert!(q("SELECT COUNT(*) FROM sample GROUP BY 1").await.is_err());
    assert!(
        q("SELECT ROW_NUMBER() OVER (ORDER BY id) AS rn FROM sample GROUP BY rn")
            .await
            .is_err()
    );
    assert!(
        q("SELECT n+1 AS bucket, n+2 AS bucket FROM sample GROUP BY bucket")
            .await
            .is_err()
    );

    // GROUP BY alias combined with window function
    let gb_win = q("SELECT n+1 AS bucket, COUNT(*) AS cnt, RANK() OVER (ORDER BY COUNT(*) DESC, bucket ASC) AS rk FROM sample GROUP BY bucket ORDER BY bucket").await.unwrap();
    assert_eq!(
        gb_win.rows,
        vec![
            vec![Datum::Int64(2), Datum::Int64(2), Datum::Int64(1)],
            vec![Datum::Int64(3), Datum::Int64(1), Datum::Int64(2)],
            vec![Datum::Int64(4), Datum::Int64(1), Datum::Int64(3)],
        ]
    );

    // Correlated subquery with its own GROUP BY alias when outer table has a column of the same name
    q("CREATE TABLE outer_b (id INT PRIMARY KEY, bucket INT)")
        .await
        .unwrap();
    q("INSERT INTO outer_b VALUES (1, 999)").await.unwrap();
    let r_corr = q("SELECT o.id, (SELECT COUNT(*) FROM (SELECT s.n + 1 AS bucket, COUNT(*) AS c FROM sample s WHERE s.id >= o.id GROUP BY bucket) sub) FROM outer_b o").await.unwrap();
    assert_eq!(r_corr.rows, vec![vec![Datum::Int64(1), Datum::Int64(3)]]);
}

#[tokio::test]
async fn test_update_join_updates_target_row_once() {
    let tmp = tempfile::tempdir().unwrap();
    let open_engine = || {
        let root = tmp.path().to_string_lossy().to_string();
        async move {
            let scfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs { root },
                group_commit_interval_ms: 2,
                blob_inline_threshold_bytes: 128,
                ..Default::default()
            };
            let storage = PrimaryStorage::open(scfg.clone()).await.unwrap();
            let tenants = TenantRegistry::new(storage.clone());
            tenants.bootstrap().await.unwrap();
            let sql = SqlEngine::new(
                storage.clone(),
                TxnManager::new("c1", TxnConfig::default(), storage.clone()),
                CatalogManager::new(storage.clone()),
                tenants,
                scfg.blob_inline_threshold_bytes,
                500,
            );
            (storage, sql, TenantContext::default_tenant())
        }
    };
    let sync_opts = || QueryRequestOpts {
        durability: Durability::Sync,
        ..Default::default()
    };

    {
        let (_storage, sql, tenant) = open_engine().await;
        let q = |s: &'static str| {
            let sql = &sql;
            let tenant = &tenant;
            async move { sql.execute(tenant, sync_opts(), s, &[]).await.unwrap() }
        };

        // 1. Same target row matches 3 source rows (unindexed source column): qty 10 + 5 == 15 (not 25), rows_affected == 1
        q("CREATE TABLE inv_t (id INT PRIMARY KEY, qty INT)").await;
        q("CREATE TABLE src_no_idx (sid INT PRIMARY KEY, tid INT)").await;
        q("INSERT INTO inv_t VALUES (1, 10), (2, 20)").await;
        q("INSERT INTO src_no_idx VALUES (1, 1), (2, 1), (3, 1)").await;
        let out1 =
            q("UPDATE inv_t t JOIN src_no_idx s ON t.id = s.tid SET t.qty = t.qty + 5").await;
        assert_eq!(out1.rows_affected, 1);
        assert_eq!(
            q("SELECT id, qty FROM inv_t ORDER BY id").await.rows,
            vec![
                vec![Datum::Int64(1), Datum::Int64(15)],
                vec![Datum::Int64(2), Datum::Int64(20)],
            ]
        );

        // 2. Indexed source join column & target on the right of JOIN: still updates once!
        q("CREATE TABLE src_idx (sid INT PRIMARY KEY, tid INT, INDEX idx_tid (tid))").await;
        q("INSERT INTO src_idx VALUES (1, 2), (2, 2), (3, 2)").await;
        let out2 = q("UPDATE src_idx s JOIN inv_t t ON s.tid = t.id SET t.qty = t.qty + 5").await;
        assert_eq!(out2.rows_affected, 1);
        assert_eq!(
            q("SELECT id, qty FROM inv_t WHERE id = 2").await.rows,
            vec![vec![Datum::Int64(2), Datum::Int64(25)]]
        );

        // 3. Triggers fire ONCE (not 3 times), including for constant assignment!
        q("CREATE TABLE trig_log (lid INT PRIMARY KEY AUTO_INCREMENT, tid INT, old_qty INT, new_qty INT)").await;
        q("CREATE TRIGGER trg_inv_upd AFTER UPDATE ON inv_t FOR EACH ROW INSERT INTO trig_log (tid, old_qty, new_qty) VALUES (NEW.id, OLD.qty, NEW.qty)").await;
        let out_const = q("UPDATE inv_t t JOIN src_no_idx s ON t.id = s.tid SET t.qty = 99").await;
        assert_eq!(out_const.rows_affected, 1);
        assert_eq!(
            q("SELECT qty FROM inv_t WHERE id = 1").await.rows,
            vec![vec![Datum::Int64(99)]]
        );
        assert_eq!(
            q("SELECT tid, old_qty, new_qty FROM trig_log ORDER BY lid")
                .await
                .rows,
            vec![vec![Datum::Int64(1), Datum::Int64(15), Datum::Int64(99)]],
            "AFTER UPDATE trigger must execute once per distinct target row, not once per join match"
        );
        // Test sync-commit durability across restart on a dedicated table
        q("DROP TRIGGER trg_inv_upd").await;
        q("CREATE TABLE persist_t (id INT PRIMARY KEY, qty INT)").await;
        q("INSERT INTO persist_t VALUES (1, 10)").await;
        let out_p =
            q("UPDATE persist_t t JOIN src_no_idx s ON t.id = s.tid SET t.qty = t.qty + 5").await;
        assert_eq!(out_p.rows_affected, 1);
        assert_eq!(
            q("SELECT qty FROM persist_t WHERE id = 1").await.rows,
            vec![vec![Datum::Int64(15)]]
        );

        // 4. ON UPDATE CASCADE: parent PK and child FK both change from 1 -> 11 (not 31)
        q("CREATE TABLE fk_parent (id INT PRIMARY KEY, label VARCHAR(16))").await;
        q("CREATE TABLE fk_child (cid INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES fk_parent(id) ON UPDATE CASCADE)").await;
        q("INSERT INTO fk_parent VALUES (1, 'p1')").await;
        q("INSERT INTO fk_child VALUES (10, 1), (11, 1)").await;
        let out_fk =
            q("UPDATE fk_parent p JOIN src_no_idx s ON p.id = s.tid SET p.id = p.id + 10").await;
        assert_eq!(out_fk.rows_affected, 1);
        assert_eq!(
            q("SELECT id, label FROM fk_parent").await.rows,
            vec![vec![Datum::Int64(11), Datum::String("p1".into())]]
        );
        assert_eq!(
            q("SELECT cid, pid FROM fk_child ORDER BY cid").await.rows,
            vec![
                vec![Datum::Int64(10), Datum::Int64(11)],
                vec![Datum::Int64(11), Datum::Int64(11)],
            ]
        );

        // 5. Self-join updating two aliases on the same physical row commits once
        q("CREATE TABLE self_t (id INT PRIMARY KEY, x INT, y INT)").await;
        q("CREATE TABLE self_log (lid INT PRIMARY KEY AUTO_INCREMENT, x INT, y INT)").await;
        q("CREATE TRIGGER trg_self_upd AFTER UPDATE ON self_t FOR EACH ROW INSERT INTO self_log (x, y) VALUES (NEW.x, NEW.y)").await;
        q("INSERT INTO self_t VALUES (1, 10, 20)").await;
        let out_self =
            q("UPDATE self_t a JOIN self_t b ON a.id = b.id SET a.x = a.x + 1, b.y = b.y + 2")
                .await;
        assert_eq!(out_self.rows_affected, 1);
        assert_eq!(
            q("SELECT x, y FROM self_t WHERE id = 1").await.rows,
            vec![vec![Datum::Int64(11), Datum::Int64(22)]]
        );
        assert_eq!(
            q("SELECT x, y FROM self_log").await.rows,
            vec![vec![Datum::Int64(11), Datum::Int64(22)]]
        );
    }

    // 6. Reopen from disk (simulated restart after Durability::Sync): persisted values remain exact!
    {
        let (_storage, sql, tenant) = open_engine().await;
        assert_eq!(
            sql.execute(
                &tenant,
                default_opts(),
                "SELECT qty FROM persist_t WHERE id = 1",
                &[]
            )
            .await
            .unwrap()
            .rows,
            vec![vec![Datum::Int64(15)]]
        );
        assert_eq!(
            sql.execute(
                &tenant,
                default_opts(),
                "SELECT COUNT(*) FROM trig_log",
                &[]
            )
            .await
            .unwrap()
            .rows,
            vec![vec![Datum::Int64(1)]]
        );
        assert_eq!(
            sql.execute(&tenant, default_opts(), "SELECT id FROM fk_parent", &[])
                .await
                .unwrap()
                .rows,
            vec![vec![Datum::Int64(11)]]
        );
        assert_eq!(
            sql.execute(
                &tenant,
                default_opts(),
                "SELECT cid, pid FROM fk_child ORDER BY cid",
                &[]
            )
            .await
            .unwrap()
            .rows,
            vec![
                vec![Datum::Int64(10), Datum::Int64(11)],
                vec![Datum::Int64(11), Datum::Int64(11)]
            ]
        );
    }
}

#[tokio::test]
async fn mysql_backend_predicates_and_pagination() {
    let (_dir, sql, t) = setup_sql().await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE orm_visibility (hidden TINYINT(1) PRIMARY KEY)")
        .await
        .unwrap();
    run("INSERT INTO orm_visibility VALUES (0),(1),(2)")
        .await
        .unwrap();
    assert_eq!(
        run("SELECT hidden FROM orm_visibility WHERE hidden = false")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(0)]],
    );
    assert_eq!(
        run("SELECT hidden FROM orm_visibility WHERE hidden IN (true, false) ORDER BY hidden")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(0)], vec![Datum::Int64(1)]],
    );
    let row = run(r#"SELECT JSON_CONTAINS('["prod"]', JSON_QUOTE('prod'))=1,
        JSON_CONTAINS_PATH('{}','one','$.sent')=0, JSON_CONTAINS(NULL,'1')=1,
        JSON_UNQUOTE(JSON_SEARCH('[{"uuid":"hk"}]', 'one', 'hk', NULL, '$[*].uuid')),
        JSON_SEARCH('[{"uuid":"hk"}]', 'one', 'uk', NULL, '$[*].uuid'),
        LOCATE(':','主机:prod'), LOCATE('x','主机:prod'), HEX('Ab'),
        BINARY 'Env' = 'Env', BINARY 'Env' = 'env', ' ' REGEXP '[^[:space:]]', 'a@b' REGEXP '[^[:space:]]'"#)
    .await
    .unwrap()
    .rows;
    assert_eq!(
        row[0],
        vec![
            Datum::Bool(true),
            Datum::Bool(true),
            Datum::Null,
            Datum::String("$[0].uuid".into()),
            Datum::Null,
            Datum::Int64(3),
            Datum::Int64(0),
            Datum::String("4162".into()),
            Datum::Bool(true),
            Datum::Bool(false),
            Datum::Bool(false),
            Datum::Bool(true)
        ]
    );
    let defaults = run("SHOW VARIABLES LIKE 'collation_server'").await.unwrap();
    assert_eq!(defaults.rows[0][1].as_str(), Some("utf8mb4_general_ci"));
    let collations = run("SHOW COLLATION LIKE 'utf8mb4_general_ci'")
        .await
        .unwrap();
    assert_eq!(collations.rows[0][2].as_str(), Some("Yes"));
    run("CREATE TABLE batches(id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)")
        .await
        .unwrap();
    assert_eq!(
        run("INSERT INTO batches VALUES (9),(10)")
            .await
            .unwrap()
            .last_insert_id,
        Some(10)
    );
    assert_eq!(
        run("INSERT INTO batches VALUES (24),(NULL),(40),(NULL)")
            .await
            .unwrap()
            .last_insert_id,
        Some(25)
    );
    run("CREATE TABLE flags(env VARCHAR(12), rev INT, PRIMARY KEY(env,rev))")
        .await
        .unwrap();
    run("INSERT INTO flags VALUES ('prod',7),('test',9),('prod',9),('test',7)")
        .await
        .unwrap();
    let hits = sql
        .execute(
            &t,
            default_opts(),
            "SELECT env,rev FROM flags WHERE (env,rev) IN ((?,7),('test',?)) ORDER BY env",
            &[Datum::String("prod".into()), Datum::Int64(9)],
        )
        .await
        .unwrap()
        .rows;
    assert_eq!(
        hits,
        vec![
            vec![Datum::String("prod".into()), Datum::Int64(7)],
            vec![Datum::String("test".into()), Datum::Int64(9)]
        ]
    );
    assert_eq!(
        run("SELECT (1,NULL) IN ((2,NULL)), (1,NULL) NOT IN ((1,7))")
            .await
            .unwrap()
            .rows[0],
        vec![Datum::Bool(false), Datum::Null]
    );
    run("ALTER TABLE flags ADD COLUMN payload LONGBLOB, ADD COLUMN query_text MEDIUMTEXT")
        .await
        .unwrap();
    run("UPDATE flags SET payload=X'00FF', query_text='主机' WHERE env='prod' AND rev=7")
        .await
        .unwrap();
    run("ALTER TABLE flags MODIFY COLUMN payload MEDIUMBLOB AFTER env")
        .await
        .unwrap();
    assert_eq!(
        run("SELECT HEX(payload),query_text FROM flags WHERE env='prod' AND rev=7")
            .await
            .unwrap()
            .rows[0],
        [Datum::String("00FF".into()), Datum::String("主机".into())]
    );
    run("CREATE TABLE files(n VARCHAR(20) PRIMARY KEY)")
        .await
        .unwrap();
    run("INSERT INTO files VALUES ('中'),('丂'),('阿'),('北'),('一')")
        .await
        .unwrap();
    assert_eq!(
        run("SELECT n FROM files ORDER BY CONVERT(n USING gbk) LIMIT 3 OFFSET 1")
            .await
            .unwrap()
            .rows,
        ["北", "丂", "一"].map(|s| vec![Datum::String(s.into())])
    );
    run("INSERT INTO files VALUES ('Résumé')").await.unwrap();
    assert!(run("INSERT INTO files VALUES ('resume')").await.is_err());
    assert_eq!(
        run("SELECT n FROM files WHERE n='RESUME'")
            .await
            .unwrap()
            .rows[0][0],
        Datum::String("Résumé".into())
    );
}

#[tokio::test]
async fn mysql_backend_column_types_and_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let (storage, sql) = open_sql(dir.path()).await;
    let t = TenantContext::default_tenant();
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE budgets(id INT UNSIGNED PRIMARY KEY, amount DECIMAL(38,12) UNIQUE, state ENUM('refused','completed') DEFAULT 'refused', quota BIGINT UNSIGNED)").await.unwrap();
    run("INSERT INTO budgets(id,amount,quota) VALUES (4294967295,12345678901234567890123456.123456789012,18446744073709551615)").await.unwrap();
    run("INSERT INTO budgets VALUES (1,-12345678901234567890123456.123456789012,'completed',0)")
        .await
        .unwrap();
    assert!(run("INSERT INTO budgets(id) VALUES (-1)").await.is_err());
    assert!(
        run("UPDATE budgets SET state='bad' WHERE id=1")
            .await
            .is_err()
    );
    let rows = run("SELECT state, amount+0.000000000001, quota FROM budgets ORDER BY state")
        .await
        .unwrap()
        .rows;
    assert_eq!(rows[0][0].to_string_lossy().unwrap(), "refused");
    assert_eq!(
        rows[0][1].to_string_lossy().unwrap(),
        "12345678901234567890123456.123456789013"
    );
    assert_eq!(rows[0][2].to_http_json(), serde_json::json!(u64::MAX));
    let total = run("SELECT SUM(amount), AVG(amount) FROM budgets")
        .await
        .unwrap();
    assert!(
        total.rows[0]
            .iter()
            .all(|v| v.as_big_decimal().unwrap() == 0)
    );
    let window = run("SELECT SUM(amount) OVER (ORDER BY id) FROM budgets ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        window.rows[0][0].to_string_lossy().unwrap(),
        "-12345678901234567890123456.123456789012"
    );
    assert!(window.rows[1][0].as_big_decimal().unwrap() == 0);
    run("CREATE TABLE stages(id INT PRIMARY KEY, state ENUM('new','done') NOT NULL, INDEX by_state(state))")
        .await
        .unwrap();
    run("INSERT INTO stages(id) VALUES (1)").await.unwrap();
    assert_eq!(
        run("SELECT id FROM stages WHERE state IN ('NEW','DONE')")
            .await
            .unwrap()
            .rows,
        [[Datum::Int64(1)]]
    );
    assert!(
        run("ALTER TABLE stages ALTER COLUMN state SET DEFAULT 'missing'")
            .await
            .is_err()
    );
    assert!(
        run("CREATE TABLE ambiguous_enum(e ENUM('one','ONE'))")
            .await
            .is_err()
    );
    run("ALTER TABLE stages ADD COLUMN mark ENUM('Ready','Closed') NOT NULL FIRST")
        .await
        .unwrap();
    assert_eq!(
        run("SELECT mark FROM stages").await.unwrap().rows[0][0].as_str(),
        Some("Ready")
    );
    run("ALTER TABLE budgets ADD COLUMN name VARCHAR(16) AFTER id")
        .await
        .unwrap();
    run("ALTER TABLE budgets CHANGE COLUMN state status ENUM('refused','completed') DEFAULT 'completed' FIRST")
        .await
        .unwrap();
    storage.graceful_shutdown().await.unwrap();
    drop(sql);
    drop(storage);
    let (_, restored) = open_sql(dir.path()).await;
    let out = restored
        .execute(
            &t,
            default_opts(),
            "SELECT * FROM budgets ORDER BY amount",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        out.columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["status", "id", "name", "amount", "quota"]
    );
    assert_eq!(out.rows[0][0].to_string_lossy().unwrap(), "completed");
    assert_eq!(
        out.rows[1][3].to_string_lossy().unwrap(),
        "12345678901234567890123456.123456789012"
    );
}

#[tokio::test]
async fn mysql_backend_timestamp_and_ddl_commit() {
    let (_dir, sql, t) = setup_sql().await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE versions(id INT PRIMARY KEY, v INT, changed DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6))").await.unwrap();
    run("INSERT INTO versions VALUES (1,0,'2000-01-01')")
        .await
        .unwrap();
    run("UPDATE versions SET v=v").await.unwrap();
    let before = run("SELECT changed FROM versions").await.unwrap().rows[0][0].clone();
    assert_eq!(
        before.to_string_lossy().as_deref(),
        Some("2000-01-01 00:00:00.000000")
    );
    assert_eq!(
        run("SELECT UTC_TIMESTAMP(6)=CURRENT_TIMESTAMP(6)")
            .await
            .unwrap()
            .rows[0][0],
        Datum::Bool(true)
    );
    run("UPDATE versions SET v=1, changed=changed")
        .await
        .unwrap();
    assert_eq!(
        run("SELECT changed FROM versions").await.unwrap().rows[0][0],
        before
    );
    run("UPDATE versions SET v=2 WHERE id=1").await.unwrap();
    assert!(
        run("SELECT changed,UTC_TIMESTAMP(6) FROM versions")
            .await
            .unwrap()
            .rows[0]
            .iter()
            .all(|v| matches!(v, Datum::Timestamp(_)) && v > &before)
    );
    let (token, _) = sql
        .txn_manager()
        .begin(&t, simpledb_common::IsolationLevel::RepeatableRead, false)
        .unwrap();
    let opts = QueryRequestOpts {
        tx_id: Some(token.tx_id),
        ..default_opts()
    };
    sql.execute(
        &t,
        opts.clone(),
        "INSERT INTO versions(id,v) VALUES (2,0)",
        &[],
    )
    .await
    .unwrap();
    assert!(
        sql.execute(&t, opts, "CREATE TABLE versions(id INT)", &[])
            .await
            .is_err()
    );
    assert_eq!(
        run("SELECT COUNT(*) FROM versions").await.unwrap().rows[0][0],
        Datum::Int64(2)
    );
}

#[tokio::test]
async fn mysql_backend_named_lock_competing_sessions() {
    let (_dir, sql, t) = setup_sql().await;
    let a = sql.sessions.open(&t).unwrap();
    let b = sql.sessions.open(&t).unwrap();
    let request = |id, stmt: &'static str| {
        sql.execute(
            &t,
            QueryRequestOpts {
                session_id: Some(id),
                ..default_opts()
            },
            stmt,
            &[],
        )
    };
    let begin = || {
        sql.txn_manager()
            .begin(&t, simpledb_common::IsolationLevel::RepeatableRead, false)
            .unwrap()
            .0
            .tx_id
    };
    let (tx_a, tx_b) = (begin(), begin());
    let acquire = |session_id, tx_id| {
        sql.execute(
            &t,
            QueryRequestOpts {
                session_id: Some(session_id),
                tx_id: Some(tx_id),
                ..default_opts()
            },
            "SELECT GET_LOCK('publish',0)",
            &[],
        )
    };
    let (one, two) = tokio::join!(acquire(a, tx_a), acquire(b, tx_b));
    let won = one.unwrap().rows[0][0].as_i64().unwrap();
    assert_eq!(won + two.unwrap().rows[0][0].as_i64().unwrap(), 1);
    let (owner, other) = if won == 1 { (a, b) } else { (b, a) };
    for tx in [tx_a, tx_b] {
        sql.txn_manager()
            .commit(t.tenant_id, tx, Durability::Sync, None)
            .await
            .unwrap();
    }
    assert_eq!(
        request(other, "SELECT GET_LOCK('publish',0)")
            .await
            .unwrap()
            .rows[0][0],
        Datum::Int64(0)
    );
    assert_eq!(
        request(owner, "SELECT RELEASE_LOCK('publish')")
            .await
            .unwrap()
            .rows[0][0],
        Datum::Int64(1)
    );
    assert_eq!(
        request(other, "SELECT GET_LOCK('publish',0)")
            .await
            .unwrap()
            .rows[0][0],
        Datum::Int64(1)
    );
    sql.sessions.close(&t, other).unwrap();
    assert_eq!(
        request(owner, "SELECT GET_LOCK('publish',0)")
            .await
            .unwrap()
            .rows[0][0],
        Datum::Int64(1)
    );
    request(owner, "CREATE TABLE choices (s ENUM('r','c'))")
        .await
        .unwrap();
    request(owner, "SET SESSION sql_mode=''").await.unwrap();
    request(owner, "INSERT INTO choices VALUES ('x')")
        .await
        .unwrap();
    assert_eq!(
        request(owner, "SELECT s FROM choices").await.unwrap().rows[0][0]
            .to_string_lossy()
            .unwrap(),
        ""
    );
}

#[tokio::test]
async fn mysql_backend_version_and_restore_literals() {
    let (_dir, sql, t) = setup_sql().await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    let version = run("SHOW VARIABLES LIKE 'version'").await.unwrap().rows[0][1].clone();
    assert_eq!(run("SELECT VERSION()").await.unwrap().rows, [[version]]);
    assert!(run("SELECT VERSION(1)").await.is_err());

    run("CREATE TABLE restored(id INT PRIMARY KEY, txt TEXT, doc TEXT, b BLOB)")
        .await
        .unwrap();
    run("INSERT INTO restored VALUES
        (1,_utf8mb4 X'E4B8AD27225CF09F9880',_UTF8MB4 0x7B2278223A22E4B8AD227D,X'00FF5C'),
        (2,_utf8mb4 X'',_utf8 X'',_binary X''),
        (3,NULL,NULL,NULL)")
    .await
    .unwrap();
    let out = run("SELECT txt,doc,b FROM restored ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        out.rows,
        [
            vec![
                Datum::String("中'\"\\😀".into()),
                Datum::String(r#"{"x":"中"}"#.into()),
                Datum::Bytes(vec![0, 255, 92].into())
            ],
            vec![
                Datum::String(String::new()),
                Datum::String(String::new()),
                Datum::Bytes(Default::default())
            ],
            vec![Datum::Null; 3],
        ]
    );
    assert!(
        run("INSERT INTO restored(id,txt) VALUES(4,'ok'),(5,_utf8mb4 X'FF')")
            .await
            .is_err()
    );
    assert_eq!(
        run("SELECT COUNT(*) FROM restored").await.unwrap().rows,
        [[Datum::Int64(3)]]
    );
}

#[tokio::test]
async fn mysql_backend_truncate_indexes_triggers_and_status() {
    let dir = tempfile::tempdir().unwrap();
    let (storage, sql) = open_sql(dir.path()).await;
    let t = TenantContext::default_tenant();
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE logs(id BIGINT AUTO_INCREMENT PRIMARY KEY, code INT UNIQUE, body TEXT)")
        .await
        .unwrap();
    run("CREATE TABLE events(id BIGINT PRIMARY KEY)")
        .await
        .unwrap();
    run("CREATE TRIGGER deleted AFTER DELETE ON logs FOR EACH ROW INSERT INTO events VALUES (OLD.id)").await.unwrap();
    let ddl = run("SHOW CREATE TABLE logs").await.unwrap().rows;
    run("TRUNCATE TABLE logs").await.unwrap();
    let large = "中".repeat(1024);
    sql.execute(
        &t,
        default_opts(),
        "INSERT INTO logs(code, body) VALUES (8,?)",
        &[Datum::String(large.clone())],
    )
    .await
    .unwrap();
    run("ANALYZE TABLE logs").await.unwrap();
    let old_lsn = run("INSERT INTO logs(code,body) VALUES(9,'hi')")
        .await
        .unwrap()
        .lsn;
    let status = "SHOW TABLE STATUS LIKE 'logs'";
    let metrics = |r: simpledb_sql::ExecutionOutput| {
        ["Rows", "Data_length", "Index_length", "Avg_row_length"]
            .map(|name| r.rows[0][r.columns.iter().position(|c| c.name == name).unwrap()].as_i64())
    };
    let full = metrics(run(status).await.unwrap());
    assert_eq!(full[0], Some(2));
    assert!(full[1].unwrap() > large.len() as i64);
    assert!(full[2].unwrap() > 0);
    assert_eq!(full[3], Some(full[1].unwrap() / 2));
    let mut limited = t.clone();
    limited.quota.max_scan_rows = 1;
    assert_eq!(
        metrics(
            sql.execute(&limited, default_opts(), status, &[])
                .await
                .unwrap()
        ),
        [None; 4]
    );

    run("TRUNCATE `default`.`logs`").await.unwrap();
    assert_eq!(metrics(run(status).await.unwrap()), [Some(0); 4]);
    assert_eq!(
        metrics(
            sql.execute(
                &t,
                QueryRequestOpts {
                    as_of_lsn: Some(old_lsn),
                    ..default_opts()
                },
                status,
                &[]
            )
            .await
            .unwrap()
        ),
        full
    );
    assert_eq!(run("SHOW CREATE TABLE logs").await.unwrap().rows, ddl);
    assert!(run("SELECT * FROM events").await.unwrap().rows.is_empty());
    assert_eq!(
        run("INSERT INTO logs(code) VALUES (8)")
            .await
            .unwrap()
            .last_insert_id,
        Some(1)
    );
    assert!(run("INSERT INTO logs(code) VALUES (8)").await.is_err());
    run("DELETE FROM logs WHERE code=8").await.unwrap();
    assert_eq!(
        run("SELECT * FROM events").await.unwrap().rows,
        [[Datum::Int64(1)]]
    );
    run("TRUNCATE TABLE logs").await.unwrap();
    storage.graceful_shutdown().await.unwrap();
    drop(sql);
    drop(storage);
    let (_, sql) = open_sql(dir.path()).await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    assert_eq!(
        run("INSERT INTO logs(code) VALUES (8)")
            .await
            .unwrap()
            .last_insert_id,
        Some(1)
    );
    run("CREATE TABLE child(id BIGINT PRIMARY KEY, FOREIGN KEY(id) REFERENCES logs(id))")
        .await
        .unwrap();
    assert_eq!(
        run("TRUNCATE TABLE logs").await.unwrap_err().mysql_errno(),
        1451
    );
    assert_eq!(
        run("SELECT id FROM logs WHERE code=8").await.unwrap().rows,
        [[Datum::Int64(1)]]
    );
}

#[tokio::test]
async fn mysql_backend_restore_lock_scope_and_cleanup() {
    let (_dir, sql, t) = setup_sql().await;
    let a = sql.sessions.open(&t).unwrap();
    let b = sql.sessions.open(&t).unwrap();
    let q = |session_id, s: &'static str| {
        sql.execute(
            &t,
            QueryRequestOpts {
                session_id,
                ..default_opts()
            },
            s,
            &[],
        )
    };
    q(None, "CREATE TABLE items(id INT PRIMARY KEY)")
        .await
        .unwrap();
    q(None, "CREATE TABLE tags(id INT PRIMARY KEY)")
        .await
        .unwrap();
    q(None, "CREATE VIEW visible_items AS SELECT * FROM items")
        .await
        .unwrap();
    let point = "SELECT * FROM items WHERE id=1";
    q(None, point).await.unwrap();
    assert!(q(None, "LOCK TABLES items WRITE").await.is_err());
    q(Some(a), "LOCK TABLES `Items` WRITE, tags READ")
        .await
        .unwrap();
    q(Some(a), "INSERT INTO items VALUES (1)").await.unwrap();
    assert_eq!(q(Some(a), point).await.unwrap().rows, [[Datum::Int64(1)]]);
    for stmt in [
        point,
        "SELECT * FROM visible_items",
        "INSERT INTO items VALUES (2)",
        "TRUNCATE TABLE items",
        "ALTER TABLE items ADD COLUMN flag INT",
        "INSERT INTO tags VALUES (1)",
    ] {
        assert_eq!(
            q(None, stmt).await.unwrap_err().mysql_errno(),
            1205,
            "{stmt}"
        );
    }
    q(Some(b), "LOCK TABLES tags READ").await.unwrap();
    q(Some(b), "SELECT * FROM tags").await.unwrap();
    q(Some(b), "UNLOCK TABLES").await.unwrap();
    assert_eq!(
        q(Some(b), "LOCK TABLES items WRITE")
            .await
            .unwrap_err()
            .mysql_errno(),
        1205
    );
    assert_eq!(
        q(Some(a), "INSERT INTO items VALUES (1)")
            .await
            .unwrap_err()
            .mysql_errno(),
        1062
    );
    q(Some(b), "INSERT INTO tags VALUES (1)").await.unwrap();
    q(Some(b), "LOCK TABLES items WRITE").await.unwrap();
    q(Some(b), "UNLOCK TABLES").await.unwrap();
    assert!(
        q(Some(a), "LOCK TABLES items WRITE, missing WRITE")
            .await
            .is_err()
    );
    q(None, point).await.unwrap();
    q(Some(a), "LOCK TABLES items READ").await.unwrap();
    assert!(q(Some(a), "DELETE FROM items").await.is_err());
    q(Some(a), "LOCK TABLES items WRITE").await.unwrap();
    sql.sessions.close(&t, a).unwrap();
    q(None, "INSERT INTO items VALUES (2)").await.unwrap();
    sql.sessions.close(&t, b).unwrap();
}

#[tokio::test]
async fn mysql_backend_truncate_transaction_boundaries() {
    use simpledb_common::IsolationLevel::RepeatableRead;
    let (_dir, sql, t) = setup_sql().await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE records(id BIGINT PRIMARY KEY AUTO_INCREMENT, n INT UNIQUE)")
        .await
        .unwrap();
    run("CREATE TABLE history(id BIGINT PRIMARY KEY)")
        .await
        .unwrap();
    run("INSERT INTO records(n) VALUES(5)").await.unwrap();
    let batch = |last: &'static str| {
        sql.execute_batch_tx(
            &t,
            "default",
            RepeatableRead,
            Durability::Sync,
            [
                "TRUNCATE TABLE records",
                "INSERT INTO records(n) VALUES (9)",
                last,
            ]
            .into_iter()
            .map(|s| (s.into(), vec![]))
            .collect(),
            None,
        )
    };
    assert!(batch("INSERT INTO records(n) VALUES(9)").await.is_err());
    assert_eq!(
        run("SELECT * FROM records").await.unwrap().rows,
        [[Datum::Int64(1), Datum::Int64(5)]]
    );
    let (out, _) = batch("SHOW TABLE STATUS LIKE 'records'").await.unwrap();
    assert_eq!(out[1].last_insert_id, Some(1));
    assert_eq!(out[2].rows[0][2], Datum::Int64(1));
    let (token, _) = sql.txn_manager().begin(&t, RepeatableRead, false).unwrap();
    let tx = QueryRequestOpts {
        tx_id: Some(token.tx_id),
        ..default_opts()
    };
    sql.execute(&t, tx.clone(), "INSERT INTO history VALUES (42)", &[])
        .await
        .unwrap();
    sql.execute(&t, tx, "TRUNCATE TABLE records", &[])
        .await
        .unwrap();
    assert_eq!(
        run("SELECT * FROM history").await.unwrap().rows,
        [[Datum::Int64(42)]]
    );
    assert!(run("SELECT * FROM records").await.unwrap().rows.is_empty());
}

#[tokio::test]
async fn mysql_backend_table_lock_waits_for_prior_writes() {
    let (_dir, sql, t) = setup_sql().await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE pending(id BIGINT PRIMARY KEY)")
        .await
        .unwrap();
    let (tok, _) = sql
        .txn_manager()
        .begin(&t, simpledb_common::IsolationLevel::RepeatableRead, false)
        .unwrap();
    sql.execute(
        &t,
        QueryRequestOpts {
            tx_id: Some(tok.tx_id),
            ..default_opts()
        },
        "INSERT INTO pending VALUES (1)",
        &[],
    )
    .await
    .unwrap();
    let id = sql.sessions.open(&t).unwrap();
    let lock = || {
        sql.execute(
            &t,
            QueryRequestOpts {
                session_id: Some(id),
                timeout_ms: Some(50),
                ..default_opts()
            },
            "LOCK TABLES pending WRITE",
            &[],
        )
    };
    assert_eq!(lock().await.unwrap_err().mysql_errno(), 1205);
    sql.txn_manager()
        .commit(t.tenant_id, tok.tx_id, Durability::Sync, None)
        .await
        .unwrap();
    lock().await.unwrap();
    assert_eq!(
        run("DELETE FROM pending").await.unwrap_err().mysql_errno(),
        1205
    );
    sql.sessions.close(&t, id).unwrap();
    assert_eq!(
        run("SELECT * FROM pending").await.unwrap().rows,
        [[Datum::Int64(1)]]
    );
}

#[tokio::test]
async fn mysql_backend_table_pages_cover_rows_and_indexes() {
    let (_dir, sql, t) = setup_sql().await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE paged(id INT PRIMARY KEY,n INT UNIQUE)")
        .await
        .unwrap();
    let values = (1..=513)
        .map(|i| format!("({i},{i})"))
        .collect::<Vec<_>>()
        .join(",");
    let insert = format!("INSERT INTO paged VALUES {values}");
    sql.execute(&t, default_opts(), &insert, &[]).await.unwrap();
    assert_eq!(
        run("SHOW TABLE STATUS").await.unwrap().rows[0][2],
        Datum::Int64(513)
    );
    run("TRUNCATE TABLE paged").await.unwrap();
    assert_eq!(
        sql.execute(&t, default_opts(), &insert, &[])
            .await
            .unwrap()
            .rows_affected,
        513
    );
    assert_eq!(
        run("SELECT id FROM paged WHERE n=513").await.unwrap().rows,
        [[Datum::Int64(513)]]
    );
}

#[tokio::test]
async fn mysql_alter_indexes_backfills_and_rolls_back_failed_replacement() {
    let (_dir, sql, t) = setup_sql().await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE items(id INT PRIMARY KEY, code VARCHAR(12) NOT NULL, n INT NOT NULL, KEY old_code(code))").await.unwrap();
    run("INSERT INTO items VALUES(1,'x',4),(2,'x',5),(3,'y',4)")
        .await
        .unwrap();
    let original = run("SELECT * FROM items ORDER BY id").await.unwrap().rows;
    run("ALTER TABLE items DROP INDEX `old_code`")
        .await
        .unwrap();
    assert_eq!(run("SHOW INDEX FROM items").await.unwrap().rows.len(), 1);
    run("ALTER TABLE items ADD INDEX `by_n`(n,code)")
        .await
        .unwrap();
    let indexes = run("SHOW INDEX FROM items").await.unwrap().rows;
    assert_eq!(
        indexes
            .iter()
            .filter(|r| r[2].as_str() == Some("by_n"))
            .count(),
        2
    );
    let plan = run("EXPLAIN SELECT id FROM items WHERE n=4 AND code='y'")
        .await
        .unwrap();
    assert!(
        plan.rows[0][0].as_str().unwrap().contains("by_n"),
        "{:?}",
        plan.rows
    );
    assert_eq!(
        run("SELECT id FROM items WHERE n=4 AND code='y'")
            .await
            .unwrap()
            .rows,
        [[Datum::Int64(3)]]
    );
    let bad = run("ALTER TABLE items DROP INDEX by_n, ADD UNIQUE INDEX single_code(code)")
        .await
        .unwrap_err();
    assert_eq!(bad.mysql_errno(), 1062);
    assert_eq!(run("SHOW INDEX FROM items").await.unwrap().rows, indexes);
    run("ALTER TABLE items DROP INDEX by_n, ADD UNIQUE INDEX by_n(code,n)")
        .await
        .unwrap();
    assert_eq!(
        run("INSERT INTO items VALUES(4,'x',5)")
            .await
            .unwrap_err()
            .mysql_errno(),
        1062
    );
    assert_eq!(
        run("SELECT * FROM items ORDER BY id").await.unwrap().rows,
        original
    );
    assert!(run("ALTER TABLE items ADD INDEX by_n(n)").await.is_err());
    assert!(run("ALTER TABLE items DROP INDEX old_code").await.is_err());
}

#[tokio::test]
async fn mysql_set_names_and_connection_variables() {
    let (_dir, sql, t) = setup_sql().await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE messages(id INT PRIMARY KEY, body TEXT)")
        .await
        .unwrap();
    for s in ["SET NAMES 'utf8mb4'", "SET NAMES utf8mb4"] {
        run(s).await.unwrap();
        let vars=run("SELECT @@character_set_client, @@session.character_set_connection, @@CHARACTER_SET_RESULTS").await.unwrap();
        assert_eq!(vars.rows, [vec![Datum::String("utf8mb4".into()); 3]]);
    }
    for row in run("SHOW VARIABLES LIKE 'character_set_%'")
        .await
        .unwrap()
        .rows
    {
        assert_eq!(row[1].as_str(), Some("utf8mb4"));
    }
    run("INSERT INTO messages VALUES (1,'北京☀️🧩')")
        .await
        .unwrap();
    assert_eq!(
        run("SELECT body FROM messages").await.unwrap().rows,
        [[Datum::String("北京☀️🧩".into())]]
    );
    assert!(run("SET NAMES latin1").await.is_err());
    assert!(run("SELECT `@@character_set_client`").await.is_err());
}

#[tokio::test]
async fn mysql_bin_pad_space_comparisons_indexes_and_like() {
    let (_dir, sql, t) = setup_sql().await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE store(id INT PRIMARY KEY, scope VARCHAR(8) COLLATE utf8mb4_bin NOT NULL, `key` VARCHAR(8) COLLATE utf8mb4_bin NOT NULL, UNIQUE KEY scoped(scope,`key`), KEY by_key(`key`))").await.unwrap();
    run("INSERT INTO store VALUES(1,'app','abc'),(2,'app','ABC'),(3,'other','abc '),(4,'app','abc　')").await.unwrap();
    let dup = run("INSERT INTO store VALUES(5,'app ','abc ')")
        .await
        .unwrap_err();
    assert_eq!(dup.mysql_errno(), 1062);
    assert_eq!(
        run("SELECT id FROM store WHERE scope='app ' AND `key`='abc '")
            .await
            .unwrap()
            .rows,
        [[Datum::Int64(1)]]
    );
    assert_eq!(
        run("SELECT id FROM store WHERE `key` LIKE 'abc '")
            .await
            .unwrap()
            .rows,
        [[Datum::Int64(3)]]
    );
    assert_eq!(
        run("SELECT id FROM store WHERE `key` LIKE 'abc'")
            .await
            .unwrap()
            .rows,
        [[Datum::Int64(1)]]
    );
    assert_eq!(
        run("SELECT id FROM store WHERE `key` IN ('abc  ','missing') ORDER BY id")
            .await
            .unwrap()
            .rows,
        [[Datum::Int64(1)], [Datum::Int64(3)]]
    );
    assert_eq!(
        run("SELECT COUNT(DISTINCT `key`) FROM store")
            .await
            .unwrap()
            .rows,
        [[Datum::Int64(3)]]
    );
    for _ in 0..2 {
        let mut rows = run("SELECT id,`key` FROM store WHERE `key`='abc '")
            .await
            .unwrap()
            .rows;
        rows.sort_by_key(|r| r[0].to_string_lossy());
        assert_eq!(
            rows,
            [
                [Datum::Int64(1), Datum::String("abc".into())],
                [Datum::Int64(3), Datum::String("abc ".into())]
            ]
        );
    }
    assert_eq!(run("SELECT 'Abc ' COLLATE utf8mb4_bin = 'Abc', 'Abc' COLLATE utf8mb4_bin = 'abc', BINARY 'abc ' = BINARY 'abc'").await.unwrap().rows,[[Datum::Bool(true),Datum::Bool(false),Datum::Bool(false)]]);
    run("CREATE TABLE codes(k VARCHAR(4) PRIMARY KEY) COLLATE=utf8mb4_bin")
        .await
        .unwrap();
    run("INSERT INTO codes VALUES ('abc ')").await.unwrap();
    assert_eq!(
        run("SELECT k FROM codes WHERE k='abc   '")
            .await
            .unwrap()
            .rows,
        [[Datum::String("abc ".into())]]
    );
    assert_eq!(
        run("INSERT INTO codes VALUES ('abc')")
            .await
            .unwrap_err()
            .mysql_errno(),
        1062
    );
}

#[tokio::test]
async fn mysql_bin_covering_index_keeps_original_spaces() {
    let (_dir, sql, t) = setup_sql().await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE packed(id INT PRIMARY KEY, grp INT, a VARCHAR(16), b VARCHAR(16), extra TEXT) COLLATE=utf8mb4_bin").await.unwrap();
    run("INSERT INTO packed VALUES(1,7,'a  ','b ','other')")
        .await
        .unwrap();
    run("ALTER TABLE packed ADD INDEX by_group(grp,a,b)")
        .await
        .unwrap();
    let plan = run("EXPLAIN SELECT id,a,b FROM packed WHERE grp=7")
        .await
        .unwrap();
    assert!(plan.rows[0][6].as_str().unwrap().contains("Using index"));
    assert_eq!(
        run("SELECT id,a,b FROM packed WHERE grp=7")
            .await
            .unwrap()
            .rows,
        [[
            Datum::Int64(1),
            Datum::String("a  ".into()),
            Datum::String("b ".into())
        ]]
    );
    // Changing just the spaces leaves the normalized key unchanged.
    run("UPDATE packed SET a='a', b='b   ' WHERE id=1")
        .await
        .unwrap();
    assert_eq!(
        run("SELECT a FROM packed WHERE grp=7 AND b LIKE 'b   '")
            .await
            .unwrap()
            .rows,
        [[Datum::String("a".into())]]
    );
}

#[tokio::test]
async fn mysql_bin_legacy_keys_migrate_atomically() {
    let (_dir, sql, t) = setup_sql().await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE legacy(id INT PRIMARY KEY, k VARCHAR(8) COLLATE utf8mb4_0900_bin UNIQUE)")
        .await
        .unwrap();
    run("INSERT INTO legacy VALUES (1,'abc'),(2,'abc ')")
        .await
        .unwrap();
    let ddl = run("SHOW CREATE TABLE legacy").await.unwrap();
    let copy = ddl.rows[0][1]
        .as_str()
        .unwrap()
        .replacen("`legacy`", "`old_copy`", 1);
    sql.execute(&t, default_opts(), &copy, &[]).await.unwrap();
    run("INSERT INTO old_copy SELECT * FROM legacy")
        .await
        .unwrap();
    let alter = "ALTER TABLE legacy MODIFY COLUMN k VARCHAR(8) COLLATE utf8mb4_bin";
    assert_eq!(run(alter).await.unwrap_err().mysql_errno(), 1062);
    assert_eq!(
        run("SELECT id FROM legacy WHERE k='abc '")
            .await
            .unwrap()
            .rows,
        [[Datum::Int64(2)]]
    );
    run("UPDATE legacy SET k='other' WHERE id=2").await.unwrap();
    run(alter).await.unwrap();
    assert_eq!(
        run("SELECT id FROM legacy WHERE k='abc '")
            .await
            .unwrap()
            .rows,
        [[Datum::Int64(1)]]
    );
}

#[tokio::test]
async fn mysql_show_create_round_trips_declared_types_and_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let (storage, sql) = open_sql(dir.path()).await;
    let t = TenantContext::default_tenant();
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    run("CREATE TABLE notes(id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, code CHAR(12), body LONGTEXT) ENGINE=InnoDB AUTO_INCREMENT=123 DEFAULT CHARSET=utf8mb4").await.unwrap();
    run("CREATE TABLE IF NOT EXISTS notes(id INT AUTO_INCREMENT PRIMARY KEY) AUTO_INCREMENT=999")
        .await
        .unwrap();
    let original = run("SHOW CREATE TABLE notes").await.unwrap();
    let ddl = original.rows[0][1].as_str().unwrap();
    assert!(
        ddl.contains("`code` CHAR(12)")
            && ddl.contains("`body` LONGTEXT")
            && ddl.contains("AUTO_INCREMENT=123"),
        "{ddl}"
    );
    assert_eq!(
        run("INSERT INTO notes(code,body) VALUES('n','内容🧩')")
            .await
            .unwrap()
            .last_insert_id,
        Some(123)
    );
    let current = run("SHOW CREATE TABLE notes").await.unwrap();
    let restore = current.rows[0][1]
        .as_str()
        .unwrap()
        .replacen("`notes`", "`copy_notes`", 1);
    sql.execute(&t, default_opts(), &restore, &[])
        .await
        .unwrap();
    run("INSERT INTO copy_notes SELECT * FROM notes")
        .await
        .unwrap();
    assert_eq!(
        run("INSERT INTO copy_notes(code) VALUES('k')")
            .await
            .unwrap()
            .last_insert_id,
        Some(124)
    );
    run("ALTER TABLE notes ADD COLUMN raw LONGBLOB, MODIFY COLUMN code CHAR(18), CHANGE COLUMN body content MEDIUMTEXT").await.unwrap();
    run("ALTER TABLE notes AUTO_INCREMENT=2000").await.unwrap();
    storage.graceful_shutdown().await.unwrap();
    drop(sql);
    drop(storage);
    let (_, sql) = open_sql(dir.path()).await;
    let run = |s: &'static str| sql.execute(&t, default_opts(), s, &[]);
    let restored = run("SHOW CREATE TABLE notes").await.unwrap();
    let ddl = restored.rows[0][1].as_str().unwrap();
    for part in [
        "`code` CHAR(18)",
        "`content` MEDIUMTEXT",
        "`raw` LONGBLOB",
        "AUTO_INCREMENT=2000",
    ] {
        assert!(ddl.contains(part), "{ddl}");
    }
    assert_eq!(
        run("INSERT INTO notes(code) VALUES('x')")
            .await
            .unwrap()
            .last_insert_id,
        Some(2000)
    );
    run("TRUNCATE TABLE notes").await.unwrap();
    assert_eq!(
        run("INSERT INTO notes(code) VALUES('x')")
            .await
            .unwrap()
            .last_insert_id,
        Some(1)
    );
    assert!(run("CREATE TABLE too_big(id BIGINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT=18446744073709551616").await.is_err());
}
