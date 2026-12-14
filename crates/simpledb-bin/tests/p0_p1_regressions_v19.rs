use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde_json::{Value, json};
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::codec::{encode_jpath_prefix, encode_row_key, encode_seq_key, prefix_end};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, Durability, IsolationLevel, TenantContext, TenantQuota};
use simpledb_sdk::SimpleDbClient;
use simpledb_server::{ServerOptions, start_primary_node_with_options};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::cache::{BlockCacheKey, TieredCache};
use simpledb_storage::sstable::DecodedBlock;
use simpledb_storage::{PrimaryStorage, ReplicaStorage, StorageEngine, WriteOp};
use simpledb_txn::TxnManager;

fn mem_cfg() -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    }
}

async fn setup_sql(
    blob_threshold: usize,
) -> (
    Arc<PrimaryStorage>,
    Arc<TxnManager>,
    Arc<CatalogManager>,
    Arc<TenantRegistry>,
    Arc<SqlEngine>,
    TenantContext,
) {
    let eng = PrimaryStorage::open(mem_cfg()).await.unwrap();
    let se: Arc<dyn StorageEngine> = eng.clone();
    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), se.clone());
    let catalog = CatalogManager::new(se.clone());
    let tenants = TenantRegistry::new(se.clone());
    let sql = SqlEngine::new(
        se,
        txn_mgr.clone(),
        catalog.clone(),
        tenants.clone(),
        blob_threshold,
        5_000,
    );
    (
        eng,
        txn_mgr,
        catalog,
        tenants,
        sql,
        TenantContext::default_tenant(),
    )
}

fn default_opts() -> QueryRequestOpts {
    QueryRequestOpts::default()
}

#[tokio::test]
async fn test_v19_common_json_pk_unique_fk_and_ci_sigma() {
    let (_eng, _tm, _cat, _ten, sql, tc) = setup_sql(4096).await;
    let q = |s: &str| {
        let (sql, tc) = (sql.clone(), tc.clone());
        let owned = s.to_string();
        async move { sql.execute(&tc, default_opts(), &owned, &[]).await }
    };

    // 1. JSON PRIMARY KEY / UNIQUE rejects logically-equal numbers (1 vs 1.0 vs -0.0) while preserving JSON_TYPE
    q("CREATE TABLE jpk (k JSON PRIMARY KEY, v INT)")
        .await
        .unwrap();
    q(r#"INSERT INTO jpk VALUES ('{"a": 1}', 10)"#)
        .await
        .unwrap();
    let dup = q(r#"INSERT INTO jpk VALUES ('{"a": 1.0}', 20)"#).await;
    assert!(
        matches!(dup, Err(DbError::DuplicateKey(_))),
        "expected DuplicateKey for 1 vs 1.0 JSON PK, got {dup:?}"
    );
    q("INSERT INTO jpk VALUES ('0', 30)").await.unwrap();
    let dup_neg_zero = q("INSERT INTO jpk VALUES ('-0.0', 40)").await;
    assert!(
        matches!(dup_neg_zero, Err(DbError::DuplicateKey(_))),
        "expected DuplicateKey for 0 vs -0.0 JSON PK, got {dup_neg_zero:?}"
    );
    assert_eq!(
        q("SELECT JSON_TYPE(CAST('1.0' AS JSON))")
            .await
            .unwrap()
            .rows[0][0],
        Datum::String("DOUBLE".into())
    );

    // JSON Foreign Key matches parent {"a": 1.0} with child {"a": 1}
    q("CREATE TABLE jp (k JSON PRIMARY KEY)").await.unwrap();
    q("CREATE TABLE jc (id INT PRIMARY KEY, fk JSON, FOREIGN KEY (fk) REFERENCES jp(k))")
        .await
        .unwrap();
    q(r#"INSERT INTO jp VALUES ('{"a": 1.0}')"#).await.unwrap();
    q(r#"INSERT INTO jc VALUES (1, '{"a": 1}')"#).await.unwrap();

    // 2. Case-insensitive collation Greek final sigma ('ΟΣ' == 'οσ') matches across IndexScan, TableScan, LIKE, IN, UNIQUE
    q("CREATE TABLE ci_sig (id INT PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_unicode_ci, INDEX idx_s (s))").await.unwrap();
    q("CREATE TABLE ci_sig_plain (id INT PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_unicode_ci)")
        .await
        .unwrap();
    q("INSERT INTO ci_sig VALUES (1, 'ΟΣ')").await.unwrap();
    q("INSERT INTO ci_sig_plain VALUES (1, 'ΟΣ')")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id FROM ci_sig WHERE s = 'οσ'")
            .await
            .unwrap()
            .rows,
        q("SELECT id FROM ci_sig_plain WHERE s = 'οσ'")
            .await
            .unwrap()
            .rows
    );
    assert_eq!(
        q("SELECT id FROM ci_sig WHERE s = 'οσ'")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    assert_eq!(
        q("SELECT id FROM ci_sig WHERE s LIKE 'ΟΣ'")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    assert_eq!(
        q("SELECT id FROM ci_sig WHERE s IN ('οσ')")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
}

#[tokio::test]
async fn test_v19_storage_replica_gc_watermark_empty_key_and_l2_weak() {
    let tmp = tempfile::tempdir().unwrap();
    let obj_cfg = ObjectStoreConfig::LocalFs {
        root: tmp.path().join("obj").to_string_lossy().into_owned(),
    };
    let st_cfg = StorageConfig {
        object_store: obj_cfg,
        group_commit_interval_ms: 1,
        gc_grace_period_secs: 0,
        replica_poll_interval_ms: 10,
        ..StorageConfig::default()
    };

    // 1. MemTable visit_puts_filtered / scan_raw must NOT drop empty user key b""
    let p_mem = PrimaryStorage::open(mem_cfg()).await.unwrap();
    let l_empty = p_mem
        .commit_batch(
            0,
            vec![WriteOp::Put {
                key: Bytes::new(),
                value: Bytes::from_static(b"empty-k"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    assert_eq!(
        p_mem.scan_raw(b"", b"\xff", l_empty).await.unwrap(),
        vec![(Bytes::new(), Bytes::from_static(b"empty-k"))]
    );

    // 2. ReplicaStorage & PrimaryStorage reject reads and scan_changes_since below min_retained_gc_ts
    let primary = PrimaryStorage::open(st_cfg.clone()).await.unwrap();
    let replica = ReplicaStorage::open(st_cfg).await.unwrap();
    let rk = encode_row_key(1, 1, &[Datum::Int64(1)]);
    let l1 = primary
        .commit_batch(
            1,
            vec![WriteOp::Put {
                key: rk.clone(),
                value: Bytes::from_static(b"v1"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    replica
        .wait_for_lsn(l1, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(
        replica.get_raw(&rk, l1).await.unwrap(),
        Some(Bytes::from_static(b"v1"))
    );

    // Primary updates key, flushes, and compacts at l2 (advancing min_retained_gc_ts = l2 > l1)
    let l2 = primary
        .commit_batch(
            1,
            vec![WriteOp::Put {
                key: rk.clone(),
                value: Bytes::from_static(b"v2"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    primary.flush_memtable().await.unwrap();
    primary.compact_now(l2).await.unwrap();
    replica
        .wait_for_lsn(l2, Duration::from_secs(2))
        .await
        .unwrap();
    replica.sync_once().await.unwrap();
    assert!(replica.min_retained_gc_ts() >= l2);
    // Reading pruned snapshot l1 on replica MUST error (never return silent None/stale data!)
    assert!(matches!(
        replica.get_raw(&rk, l1).await,
        Err(DbError::Storage(_))
    ));
    assert!(matches!(
        replica.scan_raw(b"\x00", b"\xff", l1).await,
        Err(DbError::Storage(_))
    ));
    assert!(matches!(
        replica
            .scan_raw_ordered(b"\x00", b"\xff", l1, None, true)
            .await,
        Err(DbError::Storage(_))
    ));
    assert!(matches!(
        replica.scan_changes_since(b"\x00", b"\xff", l1, l2).await,
        Err(DbError::Storage(_))
    ));
    assert_eq!(
        replica.get_raw(&rk, l2).await.unwrap(),
        Some(Bytes::from_static(b"v2"))
    );

    // 3. TieredCache with L2 disk cache works and drops cleanly (Weak breaks Arc cycle)
    let l2_dir = tmp.path().join("l2");
    {
        let cache = TieredCache::new(4 * 1024 * 1024, Some(l2_dir.to_string_lossy().into_owned()));
        let key = BlockCacheKey {
            sst_id: 7,
            offset: 0,
        };
        let dec = Arc::new(DecodedBlock {
            entries: Vec::new(),
            approx_bytes: 32,
        });
        cache.put_decoded(
            key,
            "01SST_V19",
            dec,
            Some(Bytes::from_static(b"block-v19")),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            cache.get_raw_l2("01SST_V19", 0).await.as_deref(),
            Some(b"block-v19".as_slice())
        );
    }
    primary.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn test_v19_sql_indexes_correlated_limit_recursion_lazy_windows_and_alter() {
    let (_eng, _tm, _cat, _ten, sql, tc) = setup_sql(4096).await;
    let q = |s: &str| {
        let (sql, tc) = (sql.clone(), tc.clone());
        let owned = s.to_string();
        async move { sql.execute(&tc, default_opts(), &owned, &[]).await }
    };

    // 1. Inverted index comparing array path to JSON object/array string literals matches TableScan
    q("CREATE TABLE inv_c (id INT PRIMARY KEY, doc JSON NOT NULL)")
        .await
        .unwrap();
    q("CREATE TABLE inv_p (id INT PRIMARY KEY, doc JSON NOT NULL)")
        .await
        .unwrap();
    q("CREATE INDEX idx_invc ON inv_c (doc) USING INVERTED")
        .await
        .unwrap();
    for (id, d) in [(1, r#"{"tags": [{"x": 1}]}"#), (2, r#"{"tags": [[1, 2]]}"#)] {
        q(&format!("INSERT INTO inv_c VALUES ({id}, '{d}')"))
            .await
            .unwrap();
        q(&format!("INSERT INTO inv_p VALUES ({id}, '{d}')"))
            .await
            .unwrap();
    }
    assert_eq!(
        q(r#"SELECT id FROM inv_c WHERE doc->'$.tags' = '{"x": 1}'"#)
            .await
            .unwrap()
            .rows,
        q(r#"SELECT id FROM inv_p WHERE doc->'$.tags' = '{"x": 1}'"#)
            .await
            .unwrap()
            .rows
    );
    assert_eq!(
        q(r#"SELECT id FROM inv_c WHERE doc->'$.tags' = '[1, 2]'"#)
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(2)]]
    );

    // 2. Functional index on CAST(j->'$.a' AS CHAR(64)) matches TableScan on array path
    q("CREATE TABLE fn_j (id INT PRIMARY KEY, j JSON)")
        .await
        .unwrap();
    q("CREATE INDEX idx_fnj ON fn_j ((CAST(j->'$.a' AS CHAR(64))))")
        .await
        .unwrap();
    q(r#"INSERT INTO fn_j VALUES (1, '{"a": ["hello", "world"]}')"#)
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id FROM fn_j WHERE j->'$.a' = 'hello'")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );

    // 3. Correlated subquery ORDER BY uses unprojected inner column (not outer constant) & recursive CTE inside correlated subquery
    q("CREATE TABLE dept (id INT PRIMARY KEY, score INT)")
        .await
        .unwrap();
    q("CREATE TABLE emp (id INT PRIMARY KEY, dept_id INT, name VARCHAR(20), score INT)")
        .await
        .unwrap();
    q("INSERT INTO dept VALUES (1, 100)").await.unwrap();
    q("INSERT INTO emp VALUES (1, 1, 'low', 10), (2, 1, 'high', 90)")
        .await
        .unwrap();
    let cor = q("SELECT d.id, (SELECT e.name FROM emp e WHERE e.dept_id = d.id ORDER BY score DESC LIMIT 1) FROM dept d").await.unwrap();
    assert_eq!(
        cor.rows,
        vec![vec![Datum::Int64(1), Datum::String("high".into())]]
    );

    q("CREATE TABLE r_out (id INT PRIMARY KEY, n INT)")
        .await
        .unwrap();
    q("INSERT INTO r_out VALUES (1, 99)").await.unwrap();
    let r_cte = q("SELECT o.id, (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT MAX(n) FROM r) FROM r_out o").await.unwrap();
    assert_eq!(r_cte.rows, vec![vec![Datum::Int64(1), Datum::Int64(3)]]);

    // 4. LIMIT u64::MAX OFFSET 1 returns remaining rows; negative/NULL/non-integer LIMIT/OFFSET error
    q("CREATE TABLE lim_t (id INT PRIMARY KEY)").await.unwrap();
    q("INSERT INTO lim_t VALUES (1), (2), (3)").await.unwrap();
    assert_eq!(
        q("SELECT id FROM lim_t ORDER BY id LIMIT 18446744073709551615 OFFSET 1")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(2)], vec![Datum::Int64(3)]]
    );
    assert!(q("SELECT id FROM lim_t LIMIT -1").await.is_err());
    assert!(q("SELECT id FROM lim_t LIMIT NULL").await.is_err());
    assert!(q("SELECT id FROM lim_t LIMIT 'abc'").await.is_err());
    assert!(q("SELECT id FROM lim_t LIMIT 1 OFFSET -1").await.is_err());

    // 5. Deep left-leaning operator chains & UNION chains rejected safely (no stack overflow!)
    let deep_add = format!("SELECT {}", vec!["1"; 2000].join("+"));
    assert!(matches!(q(&deep_add).await, Err(DbError::SyntaxError(_))));
    let deep_union = vec!["SELECT 1"; 100].join(" UNION ALL ");
    assert!(matches!(q(&deep_union).await, Err(DbError::SyntaxError(_))));
    let deep_parens = format!("SELECT {}1{}", "(".repeat(100), ")".repeat(100));
    assert!(matches!(
        q(&deep_parens).await,
        Err(DbError::SyntaxError(_))
    ));

    // 6. Lazy IF / COALESCE / IFNULL (both scalar division-by-zero & multi-row subqueries)
    assert_eq!(
        q("SELECT IF(0 = 1, 1 / 0, 42), COALESCE(1, 1 / 0), IFNULL(1, 1 / 0)")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(42), Datum::Int64(1), Datum::Int64(1)]]
    );
    assert_eq!(q("SELECT IF(1 = 0, (SELECT id FROM lim_t), 42), COALESCE(7, (SELECT id FROM lim_t)), IFNULL(9, (SELECT id FROM lim_t))").await.unwrap().rows, vec![vec![Datum::Int64(42), Datum::Int64(7), Datum::Int64(9)]]);

    // 7. ON DUPLICATE KEY UPDATE with NOT NULL generated column referencing AUTO_INCREMENT PK
    q("CREATE TABLE dup_gen (id BIGINT PRIMARY KEY AUTO_INCREMENT, k VARCHAR(16) UNIQUE, code VARCHAR(32) GENERATED ALWAYS AS (CONCAT('id-', id)) STORED NOT NULL, v INT)").await.unwrap();
    q("INSERT INTO dup_gen (k, v) VALUES ('a', 1)")
        .await
        .unwrap();
    q("INSERT INTO dup_gen (k, v) VALUES ('a', 2) ON DUPLICATE KEY UPDATE v = 99")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id, code, v FROM dup_gen").await.unwrap().rows,
        vec![vec![
            Datum::Int64(1),
            Datum::String("id-1".into()),
            Datum::Int64(99)
        ]]
    );

    // 8. Window traversal: aggregate inside OVER without GROUP BY, and subquery inside OVER with/without GROUP BY
    q("CREATE TABLE win_t (id INT PRIMARY KEY, dept VARCHAR(16), v INT)")
        .await
        .unwrap();
    q("CREATE TABLE win_o (x INT PRIMARY KEY)").await.unwrap();
    q("INSERT INTO win_t VALUES (1, 'a', 10), (2, 'a', 20)")
        .await
        .unwrap();
    q("INSERT INTO win_o VALUES (5)").await.unwrap();
    assert_eq!(
        q("SELECT RANK() OVER (ORDER BY SUM(v)) FROM win_t")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    assert_eq!(
        q("SELECT dept, SUM(SUM(v)) OVER (ORDER BY (SELECT MAX(x) FROM win_o)) FROM win_t GROUP BY dept").await.unwrap().rows,
        vec![vec![Datum::String("a".into()), Datum::Decimal("30".parse().unwrap())]]
    );
    assert_eq!(
        q("SELECT SUM(v) OVER (ORDER BY (SELECT MAX(x) FROM win_o)) FROM win_t")
            .await
            .unwrap()
            .rows
            .len(),
        2
    );

    // 9. Subquery unnesting must NOT divide-by-zero on unmatched inner rows (or when outer is empty)
    q("CREATE TABLE u1 (id INT PRIMARY KEY, k INT)")
        .await
        .unwrap();
    q("CREATE TABLE u2 (id INT PRIMARY KEY, k INT, denom INT)")
        .await
        .unwrap();
    q("INSERT INTO u1 VALUES (1, 10)").await.unwrap();
    q("INSERT INTO u2 VALUES (1, 10, 2), (2, 99, 0)")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT u1.id, (SELECT SUM(100 / u2.denom) FROM u2 WHERE u2.k = u1.k) FROM u1")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1), Datum::Decimal("50".parse().unwrap())]]
    );
    assert_eq!(
        q("SELECT id FROM u1 WHERE 50 IN (SELECT 100 / u2.denom FROM u2 WHERE u2.k = u1.k)")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );
    assert_eq!(q("SELECT u1.id, (SELECT SUM(100 / u2.denom) FROM u2 WHERE u2.k = u1.k) FROM u1 WHERE u1.id = 999").await.unwrap().rows.len(), 0);

    // 10. SUM / AVG on out-of-Decimal numeric strings ('1e30') and scalar Jsonb
    q("CREATE TABLE agg_s (id INT PRIMARY KEY, s VARCHAR(32), j JSON)")
        .await
        .unwrap();
    q(r#"INSERT INTO agg_s VALUES (1, '1e30', '{"a": 10}'), (2, '10', '{"a": 20}')"#)
        .await
        .unwrap();
    let r_as = q("SELECT SUM(s), AVG(s), SUM(j->'$.a'), AVG(j->'$.a') FROM agg_s")
        .await
        .unwrap();
    assert!(matches!(r_as.rows[0][0], Datum::Float64(f) if (f - 1e30).abs() < 1e20));
    assert!(matches!(r_as.rows[0][1], Datum::Float64(f) if (f - 5e29).abs() < 1e19));
    assert_eq!(r_as.rows[0][2], Datum::Decimal("30".parse().unwrap()));
    assert_eq!(r_as.rows[0][3], Datum::Decimal("15".parse().unwrap()));

    // 11. Generated column topological order & cycle rejection
    q("CREATE TABLE gen_ord (id INT PRIMARY KEY, g1 INT GENERATED ALWAYS AS (g2 + 1) STORED, g2 INT GENERATED ALWAYS AS (a * 2) STORED, a INT)").await.unwrap();
    q("INSERT INTO gen_ord (id, a) VALUES (1, 10)")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT g1, g2 FROM gen_ord").await.unwrap().rows,
        vec![vec![Datum::Int64(21), Datum::Int64(20)]]
    );
    assert!(q("CREATE TABLE gen_cyc (id INT PRIMARY KEY, g1 INT GENERATED ALWAYS AS (g2 + 1) STORED, g2 INT GENERATED ALWAYS AS (g1 + 1) STORED)").await.is_err());

    // 12. GROUP BY + ORDER BY explicit alias shadowing
    q("CREATE TABLE gb_sh (id INT PRIMARY KEY, a INT, b INT)")
        .await
        .unwrap();
    q("INSERT INTO gb_sh VALUES (1, 1, 100), (2, 2, 50)")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT a, b AS a FROM gb_sh GROUP BY a, b ORDER BY a ASC")
            .await
            .unwrap()
            .rows,
        vec![
            vec![Datum::Int64(2), Datum::Int64(50)],
            vec![Datum::Int64(1), Datum::Int64(100)]
        ]
    );

    // 13. SUBSTRING negative/zero positions & JSON NULL path handling
    assert_eq!(
        q("SELECT SUBSTRING('abcdef', -2), SUBSTRING('abcdef', 0), SUBSTRING('abcdef', -20)")
            .await
            .unwrap()
            .rows,
        vec![vec![
            Datum::String("ef".into()),
            Datum::String("".into()),
            Datum::String("".into())
        ]]
    );
    assert_eq!(q(r#"SELECT JSON_SET('{"a":1}', NULL, 2), JSON_REMOVE('{"a":1}', NULL), JSON_EXTRACT('{"a":1}', '$.a', NULL), JSON_LENGTH('{"a":1}', NULL), JSON_KEYS('{"a":1}', NULL), JSON_CONTAINS_PATH('{"a":1}', 'one', NULL)"#).await.unwrap().rows, vec![vec![Datum::Null; 6]]);

    // 14. ALTER TABLE FIRST/AFTER reorder columns & MODIFY VARCHAR CI -> INT resets collation to binary
    q("CREATE TABLE alt_p (id INT PRIMARY KEY, s VARCHAR(16) COLLATE utf8mb4_unicode_ci)")
        .await
        .unwrap();
    q("ALTER TABLE alt_p ADD COLUMN b INT FIRST").await.unwrap();
    q("ALTER TABLE alt_p MODIFY COLUMN s VARCHAR(16) AFTER id")
        .await
        .unwrap();
    q("INSERT INTO alt_p (id,s) VALUES (1, '10')")
        .await
        .unwrap();
    q("ALTER TABLE alt_p MODIFY COLUMN s INT").await.unwrap();
    // After MODIFY to INT, s must NOT retain CI collation
    assert_eq!(
        q("SELECT CONCAT(s, 'a') = '10A' FROM alt_p")
            .await
            .unwrap()
            .rows[0][0],
        Datum::Bool(false)
    );
}

#[tokio::test]
async fn test_v19_triggers_unique_inv_mv_intx_ddl_isolation_and_drop_cleanup() {
    let (eng, txn_mgr, catalog, _ten, sql, tc) = setup_sql(32).await;
    let q = |s: &str| {
        let (sql, tc) = (sql.clone(), tc.clone());
        let owned = s.to_string();
        async move { sql.execute(&tc, default_opts(), &owned, &[]).await }
    };

    // 1. Triggers reject DDL and savepoint-control statements
    q("CREATE TABLE tr_t (id INT PRIMARY KEY, a VARCHAR(16), b INT)")
        .await
        .unwrap();
    assert!(q("CREATE TRIGGER tr_ddl BEFORE INSERT ON tr_t FOR EACH ROW ALTER TABLE tr_t DROP COLUMN a").await.is_err());
    assert!(
        q("CREATE TRIGGER tr_drop BEFORE INSERT ON tr_t FOR EACH ROW DROP TABLE tr_t")
            .await
            .is_err()
    );
    assert!(
        q("CREATE TRIGGER tr_sp AFTER INSERT ON tr_t FOR EACH ROW ROLLBACK TO SAVEPOINT sp1")
            .await
            .is_err()
    );
    assert!(
        q("CREATE TRIGGER tr_sp2 AFTER INSERT ON tr_t FOR EACH ROW SAVEPOINT sp1")
            .await
            .is_err()
    );

    // 2. UNIQUE rejected on Inverted and MultiValued indexes (both CREATE INDEX and CREATE TABLE)
    q("CREATE TABLE uq_j (id INT PRIMARY KEY, doc JSON)")
        .await
        .unwrap();
    assert!(matches!(
        q("CREATE UNIQUE INDEX uq_inv ON uq_j (doc) USING INVERTED").await,
        Err(DbError::Unsupported(_))
    ));
    assert!(matches!(
        q("CREATE UNIQUE INDEX uq_mv ON uq_j ((CAST(doc->'$.tags' AS CHAR(32) ARRAY)))").await,
        Err(DbError::Unsupported(_))
    ));
    assert!(matches!(q("CREATE TABLE uq_j2 (id INT PRIMARY KEY, doc JSON, UNIQUE KEY uq_m ((CAST(doc->'$.tags' AS CHAR(32) ARRAY))))").await, Err(DbError::Unsupported(_))));

    // 3. Out-of-line JSON blob (threshold = 32) DML & locking read works cleanly with BlobReadMode::At(scan_ts)
    q("CREATE TABLE bl_t (id INT PRIMARY KEY, flag INT, doc JSON)")
        .await
        .unwrap();
    let big_doc = format!(r#"{{"tag":"keep","pad":"{}"}}"#, "x".repeat(128));
    q(&format!("INSERT INTO bl_t VALUES (1, 0, '{big_doc}')"))
        .await
        .unwrap();
    q("UPDATE bl_t SET flag = 1 WHERE doc->>'$.tag' = 'keep'")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT flag FROM bl_t WHERE id = 1").await.unwrap().rows,
        vec![vec![Datum::Int64(1)]]
    );

    // 4. In-transaction CREATE INDEX / ALTER TABLE under RepeatableRead & StrictSnapshot includes concurrent post-snapshot writes after implicit commit.
    q("CREATE TABLE iso_t (id INT PRIMARY KEY, v INT, note VARCHAR(16))")
        .await
        .unwrap();
    q("INSERT INTO iso_t VALUES (1, 10, 'init')").await.unwrap();
    for iso in [
        IsolationLevel::RepeatableRead,
        IsolationLevel::StrictSnapshot,
    ] {
        let (tok, _) = txn_mgr.begin(&tc, iso, false).unwrap();
        let tx_opts = QueryRequestOpts {
            tx_id: Some(tok.tx_id),
            ..default_opts()
        };
        assert_eq!(
            sql.execute(
                &tc,
                tx_opts.clone(),
                "SELECT id, v FROM iso_t WHERE id = 1",
                &[]
            )
            .await
            .unwrap()
            .rows
            .len(),
            1
        );
        // Concurrent autocommit write after T1 began
        q("UPDATE iso_t SET v = v + 1 WHERE id = 1").await.unwrap();
        let name = format!("idx_{iso:?}");
        sql.execute(
            &tc,
            tx_opts,
            &format!("CREATE INDEX {name} ON iso_t (v)"),
            &[],
        )
        .await
        .unwrap();
        assert!(txn_mgr.get_tx(tc.tenant_id, tok.tx_id).await.is_err());
        assert_eq!(
            q("SELECT v FROM iso_t WHERE v=(SELECT MAX(v) FROM iso_t)")
                .await
                .unwrap()
                .rows
                .len(),
            1
        );
    }

    // 5. DROP INDEX / DROP TABLE removes jpath/ and seq/ keys from storage
    q("CREATE TABLE cl_t (id BIGINT PRIMARY KEY AUTO_INCREMENT, doc JSON, INDEX idx_cl (doc) USING INVERTED)").await.unwrap();
    q(r#"INSERT INTO cl_t (doc) VALUES ('{"alpha":1,"beta":2}')"#)
        .await
        .unwrap();
    let sch = catalog
        .get_table(tc.tenant_id, "default", "cl_t", None)
        .await
        .unwrap()
        .unwrap();
    let idx_id = sch.indexes[0].index_id;
    let jp = encode_jpath_prefix(tc.tenant_id, sch.table_id, idx_id);
    assert!(
        !eng.scan_raw(&jp, &prefix_end(&jp).unwrap(), eng.visible_lsn())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        eng.get_raw(
            &encode_seq_key(tc.tenant_id, sch.table_id),
            eng.visible_lsn()
        )
        .await
        .unwrap()
        .is_some()
    );
    q("DROP INDEX idx_cl").await.unwrap();
    assert!(
        eng.scan_raw(&jp, &prefix_end(&jp).unwrap(), eng.visible_lsn())
            .await
            .unwrap()
            .is_empty(),
        "DROP INDEX must delete jpath/ keys"
    );
    q("DROP TABLE cl_t").await.unwrap();
    assert!(
        eng.get_raw(
            &encode_seq_key(tc.tenant_id, sch.table_id),
            eng.visible_lsn()
        )
        .await
        .unwrap()
        .is_none(),
        "DROP TABLE must delete seq/ key"
    );
}

#[tokio::test]
async fn test_v19_server_migration_fencing_stream_qos_and_rust_sdk_nan() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: tmp.path().join("srv").to_string_lossy().into_owned(),
        },
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    };
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm-v19".into()),
    };
    let node = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "c1",
        cfg,
        TxnConfig::default(),
        auth,
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let base = node.url();
    let http = reqwest::Client::new();

    // 1. Target migration fencing: reset=false without active job is rejected; PATCH Suspended & DELETE fence prior job_id!
    let t_meta = simpledb_catalog::TenantMeta {
        tenant_id: 99,
        slug: "mig_t".into(),
        status: simpledb_common::TenantStatus::Active,
        quota: TenantQuota::default(),
        api_keys: Vec::new(),
        created_at_unix: 1,
        rbac_roles: Vec::new(),
    };

    // reset=false with unknown job_id MUST be rejected (503 ServerBusy)
    let r_untracked = http
        .post(format!("{base}/internal/tenant/import"))
        .bearer_auth("adm-v19")
        .json(&json!({ "meta": t_meta, "source_tenant_id": t_meta.tenant_id, "changes": [], "activate": true, "reset": false, "job_id": "job-ghost" }))
        .send().await.unwrap();
    assert_eq!(r_untracked.status(), 503);

    // Start job-1 with reset=true
    let r_reset = http
        .post(format!("{base}/internal/tenant/import"))
        .bearer_auth("adm-v19")
        .json(&json!({ "meta": t_meta, "source_tenant_id": t_meta.tenant_id, "changes": [], "activate": false, "reset": true, "job_id": "job-1" }))
        .send().await.unwrap();
    assert!(r_reset.status().is_success());

    // Admin suspends Target tenant (simulating Source aborting cutover) -> MUST fence job-1 activation!
    let r_susp = http
        .patch(format!("{base}/v1/admin/tenants/mig_t"))
        .bearer_auth("adm-v19")
        .json(&json!({ "status": "suspended" }))
        .send()
        .await
        .unwrap();
    assert!(r_susp.status().is_success());

    let r_late_act = http
        .post(format!("{base}/internal/tenant/import"))
        .bearer_auth("adm-v19")
        .json(&json!({ "meta": t_meta, "source_tenant_id": t_meta.tenant_id, "changes": [], "activate": true, "reset": false, "job_id": "job-1" }))
        .send().await.unwrap();
    assert_eq!(
        r_late_act.status(),
        503,
        "suspended target must fence delayed job-1 activation"
    );

    // Start job-2 with reset=true, then DELETE tenant -> subsequent reset=false chunk for job-2 MUST be fenced!
    let r_reset2 = http
        .post(format!("{base}/internal/tenant/import"))
        .bearer_auth("adm-v19")
        .json(&json!({ "meta": t_meta, "source_tenant_id": t_meta.tenant_id, "changes": [], "activate": false, "reset": true, "job_id": "job-2" }))
        .send().await.unwrap();
    assert!(r_reset2.status().is_success());
    let r_del = http
        .delete(format!("{base}/v1/admin/tenants/mig_t"))
        .bearer_auth("adm-v19")
        .send()
        .await
        .unwrap();
    assert!(r_del.status().is_success());
    let r_after_del = http
        .post(format!("{base}/internal/tenant/import"))
        .bearer_auth("adm-v19")
        .json(&json!({ "meta": t_meta, "source_tenant_id": t_meta.tenant_id, "changes": [], "activate": true, "reset": false, "job_id": "job-2" }))
        .send().await.unwrap();
    assert_eq!(
        r_after_del.status(),
        503,
        "deleted target must fence remaining job-2 chunks"
    );
    assert!(
        node.state
            .sql()
            .tenants()
            .get_tenant("mig_t")
            .await
            .unwrap()
            .is_none()
    );

    // 2. /v1/query/stream accounts working-memory QoS while open and rejects concurrent over-quota streams
    let tight_quota = TenantQuota {
        max_query_memory_bytes: 8 * 1024 * 1024,
        max_tenant_memory_bytes: 10 * 1024 * 1024,
        ..TenantQuota::default()
    };
    let qt_resp: Value = http
        .post(format!("{base}/v1/admin/tenants"))
        .bearer_auth("adm-v19")
        .json(&json!({ "slug": "qos_t", "quota": tight_quota }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let qos_key = qt_resp["initial_api_key"].as_str().unwrap().to_string();
    let qos_tid = qt_resp["tenant"]["tenant_id"].as_u64().unwrap();
    http.post(format!("{base}/v1/query"))
        .bearer_auth(&qos_key)
        .header("x-db-tenant", "qos_t")
        .json(&json!({"sql": "CREATE TABLE big_s (id INT PRIMARY KEY, pad TEXT)"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let pad = "A".repeat(32_000);
    let stmts: Vec<Value> = (0..180)
        .map(|i| json!({"sql": format!("INSERT INTO big_s VALUES ({i}, '{pad}')")}))
        .collect();
    http.post(format!("{base}/v1/tx/batch"))
        .bearer_auth(&qos_key)
        .header("x-db-tenant", "qos_t")
        .json(&json!({"statements": stmts}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    // Open uncompressed stream 1 (~5.8 MiB > loopback TCP window) and pause reading body so server stream remains backpressured
    let http_raw = reqwest::Client::builder()
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .build()
        .unwrap();
    let stream1 = http_raw
        .post(format!("{base}/v1/query/stream"))
        .bearer_auth(&qos_key)
        .header("x-db-tenant", "qos_t")
        .header("accept-encoding", "identity")
        .json(&json!({"sql": "SELECT id, pad FROM big_s"}))
        .send()
        .await
        .unwrap();
    assert!(stream1.status().is_success());
    assert!(
        node.state.sql().tenant_memory_in_use(qos_tid) > 4_000_000,
        "active stream must hold tenant working-memory QoS, got {}",
        node.state.sql().tenant_memory_in_use(qos_tid)
    );
    // Concurrent stream 2 wants another ~5.8 MiB (total > 10 MiB tenant cap) -> MUST be rejected!
    let stream2 = http_raw
        .post(format!("{base}/v1/query/stream"))
        .bearer_auth(&qos_key)
        .header("x-db-tenant", "qos_t")
        .header("accept-encoding", "identity")
        .json(&json!({"sql": "SELECT id, pad FROM big_s"}))
        .send()
        .await
        .unwrap();
    assert!(
        !stream2.status().is_success(),
        "second concurrent stream exceeding max_tenant_memory_bytes must be rejected"
    );
    // Drain stream 1 -> memory drops back to 0 -> stream 3 succeeds
    let _body1 = stream1.text().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(node.state.sql().tenant_memory_in_use(qos_tid), 0);
    let stream3 = http_raw
        .post(format!("{base}/v1/query/stream"))
        .bearer_auth(&qos_key)
        .header("x-db-tenant", "qos_t")
        .header("accept-encoding", "identity")
        .json(&json!({"sql": "SELECT id, pad FROM big_s"}))
        .send()
        .await
        .unwrap();
    assert!(stream3.status().is_success());
    let _ = stream3.text().await.unwrap();

    // 3. Rust SDK rejects non-finite Float64 (NaN/Infinity) & out-of-range Date/Timestamp client-side
    let sdk = SimpleDbClient::builder(base.clone())
        .tenant("qos_t")
        .api_key(qos_key)
        .build()
        .unwrap();
    assert!(
        sdk.query("SELECT ?", vec![Datum::Float64(f64::NAN)])
            .await
            .is_err()
    );
    assert!(
        sdk.query("SELECT ?", vec![Datum::Float64(f64::INFINITY)])
            .await
            .is_err()
    );
    assert!(
        sdk.query("SELECT ?", vec![Datum::Date(i32::MAX)])
            .await
            .is_err()
    );
    assert!(
        sdk.query("SELECT ?", vec![Datum::Timestamp(i64::MAX)])
            .await
            .is_err()
    );

    node.shutdown().await;
}
