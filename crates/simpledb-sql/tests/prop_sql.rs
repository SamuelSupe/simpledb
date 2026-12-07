use std::sync::Arc;

use proptest::prelude::*;
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, Durability, IsolationLevel, TenantContext};
use simpledb_sql::{QueryRequestOpts, SqlEngine, StatementKind, classify_sql};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;

async fn new_engine() -> (Arc<SqlEngine>, TenantContext) {
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1, blob_inline_threshold_bytes: 32, ..StorageConfig::default()
    };
    let storage = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let sql = SqlEngine::new(storage.clone(), TxnManager::new("c", TxnConfig::default(), storage.clone()), CatalogManager::new(storage), tenants, cfg.blob_inline_threshold_bytes, 500);
    (sql, TenantContext::default_tenant())
}

fn opts() -> QueryRequestOpts {
    QueryRequestOpts { database: "default".into(), tx_id: None, durability: Durability::Async, min_lsn: None, as_of_lsn: None, idempotency_key: None }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    // Bugs #6, #10 & C-6.1: Pre-projection ORDER BY + TopN quickselect + LIMIT offset,count matches exact Rust oracle!
    #[test]
    fn prop_sql_order_by_limit_offset_matches_oracle(
        mut rows in prop::collection::vec((1i64..=10_000, -500i64..500, "[a-z]{3,6}"), 1..15),
        offset in 0usize..5, limit in 0usize..8, desc in any::<bool>(),
    ) {
        rows.sort_by_key(|r| r.0); rows.dedup_by_key(|r| r.0);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE items (id BIGINT PRIMARY KEY, score BIGINT, name VARCHAR(32), doc JSON)", &[]).await.unwrap();
            for (id, score, name) in &rows {
                let pad = format!(r#"{{"s":{score},"pad":"{}"}}"#, "z".repeat(40));
                sql.execute(&t, opts(), "INSERT INTO items (id, score, name, doc) VALUES (?, ?, ?, ?)", &[Datum::Int64(*id), Datum::Int64(*score), Datum::String(name.clone()), Datum::String(pad)]).await.unwrap();
            }
            let dir = if desc { "DESC" } else { "ASC" };
            // C-6.1: ORDER BY non-projected `score` AND tie-break by `id`, plus MySQL `LIMIT offset, limit`!
            let q = format!("SELECT name FROM items ORDER BY score {dir}, id ASC LIMIT {offset}, {limit}");
            let got: Vec<String> = sql.execute(&t, opts(), &q, &[]).await.unwrap().rows.into_iter().map(|r| r[0].to_string_lossy().unwrap()).collect();
            let mut oracle = rows.clone();
            oracle.sort_by(|a, b| (if desc { b.1.cmp(&a.1) } else { a.1.cmp(&b.1) }).then(a.0.cmp(&b.0)));
            let exp: Vec<String> = oracle.into_iter().skip(offset).take(limit).map(|r| r.2).collect();
            assert_eq!(got, exp);
        });
    }

    // C-6.4: Fractional integer range bounds (`> 1.5`, `= 1.5`) & JSON `->>` stringified-number comparisons match full scan!
    #[test]
    fn prop_sql_index_predicates_match_unindexed_oracle(ids in prop::collection::btree_set(1i64..=20, 3..10), frac in 1i64..=19) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE t (id BIGINT PRIMARY KEY, doc JSON)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE INDEX idx_inv ON t (doc) USING INVERTED", &[]).await.unwrap();
            for &id in &ids {
                sql.execute(&t, opts(), "INSERT INTO t (id, doc) VALUES (?, ?)", &[Datum::Int64(id), Datum::String(format!(r#"{{"n":{id}}}"#))]).await.unwrap();
            }
            let bound = format!("{frac}.5");
            let gt_rows = sql.execute(&t, opts(), &format!("SELECT id FROM t WHERE id > {bound} ORDER BY id"), &[]).await.unwrap().rows;
            let exp_gt: Vec<Vec<Datum>> = ids.iter().filter(|&&x| (x as f64) > frac as f64 + 0.5).map(|&x| vec![Datum::Int64(x)]).collect();
            assert_eq!(gt_rows, exp_gt);
            assert!(sql.execute(&t, opts(), &format!("SELECT id FROM t WHERE id = {bound}"), &[]).await.unwrap().rows.is_empty());
            // JSON `->>` returns "5" for numeric leaf `5` — inverted pushdown must NOT lose it!
            let first = *ids.iter().next().unwrap();
            let jrows = sql.execute(&t, opts(), "SELECT id FROM t WHERE doc->>'$.n' = ?", &[Datum::String(first.to_string())]).await.unwrap().rows;
            assert_eq!(jrows, vec![vec![Datum::Int64(first)]]);
        });
    }

    // C-6.2, C-6.3, C-6.5, C-6.6: Composite UNIQUE NULL, PK-change collision, ON DUPLICATE secondary UNIQUE,
    // statement savepoint rollback inside interactive tx, DROP INDEX inverted cleanup, and ALTER TABLE DROP COLUMN!
    #[test]
    fn prop_sql_constraints_savepoint_and_ddl_integrity(val_a in 1i64..=100, val_b in 1i64..=100) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE u (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, doc JSON, UNIQUE uk_ab (a, b))", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE INDEX idx_doc ON u (doc) USING INVERTED", &[]).await.unwrap();
            // C-6.3: Multiple (a, NULL) rows allowed under composite UNIQUE!
            sql.execute(&t, opts(), "INSERT INTO u VALUES (1, ?, NULL, '{\"k\":1}'), (2, ?, NULL, '{\"k\":2}')", &[Datum::Int64(val_a), Datum::Int64(val_a)]).await.unwrap();
            // C-6.2: UPDATE PK change to existing PK fails cleanly without deleting row 2!
            assert!(matches!(sql.execute(&t, opts(), "UPDATE u SET id = 1 WHERE id = 2", &[]).await, Err(DbError::DuplicateKey(_))));
            assert_eq!(sql.execute(&t, opts(), "SELECT COUNT(*) FROM u", &[]).await.unwrap().rows[0][0], Datum::Int64(2));
            // C-6.2: ON DUPLICATE KEY UPDATE catches secondary UNIQUE collision!
            sql.execute(&t, opts(), "INSERT INTO u VALUES (3, ?, ?, '{\"k\":3}')", &[Datum::Int64(val_a), Datum::Int64(val_b)]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO u VALUES (4, ?, ?, '{\"k\":4}') ON DUPLICATE KEY UPDATE doc = '{\"k\":99}'", &[Datum::Int64(val_a), Datum::Int64(val_b)]).await.unwrap();
            assert_eq!(sql.execute(&t, opts(), "SELECT doc->>'$.k' FROM u WHERE id = 3", &[]).await.unwrap().rows[0][0], Datum::String("99".into()));
            // C-6.5: Statement failure inside interactive tx rolls back partial multi-row INSERT cleanly!
            let (tok, _) = sql.txn_manager().begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
            let mut tx_opts = opts(); tx_opts.tx_id = Some(tok.tx_id);
            assert!(sql.execute(&t, tx_opts.clone(), "INSERT INTO u VALUES (10, 9, 9, '{}'), (1, 8, 8, '{}')", &[]).await.is_err());
            assert!(sql.execute(&t, tx_opts, "SELECT id FROM u WHERE id = 10", &[]).await.unwrap().rows.is_empty());
            sql.txn_manager().rollback(t.tenant_id, tok.tx_id).await.unwrap();
            // C-6.6: DROP INDEX (inverted) + ALTER TABLE DROP COLUMN rewrite existing rows cleanly!
            sql.execute(&t, opts(), "DROP INDEX idx_doc", &[]).await.unwrap();
            sql.execute(&t, opts(), "ALTER TABLE u DROP COLUMN a", &[]).await.unwrap();
            assert_eq!(sql.execute(&t, opts(), "SELECT b FROM u WHERE id = 3", &[]).await.unwrap().rows[0][0], Datum::Int64(val_b));
        });
    }

    // P0-8, P2-20E & FastPlan::InvertedIndexEqLimit / JsonSchemaValid oracle!
    #[test]
    fn prop_fastplan_dup_cols_noncastable_pk_inverted_and_schema_oracle(
        id in 1i64..=100,
        tag in "[a-z]{3,8}",
        bad_pk in "[a-z]{3,6}",
        limit in 0usize..5,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE fp (id BIGINT PRIMARY KEY, name VARCHAR(32), doc JSON)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE INDEX idx_fp ON fp (doc) USING INVERTED", &[]).await.unwrap();
            for off in 0..4i64 {
                let doc = format!(r#"{{"tag":"{tag}","n":{off}}}"#);
                sql.execute(&t, opts(), "INSERT INTO fp VALUES (?, ?, ?)", &[Datum::Int64(id + off), Datum::String(format!("u{off}")), Datum::String(doc)]).await.unwrap();
            }
            // P0-8: Duplicate projected columns in FastPlan::PkPointSelect must NEVER zero/Null the first copy!
            let r1 = sql.execute(&t, opts(), "SELECT name, name, id, id FROM fp WHERE id = ?", &[Datum::Int64(id)]).await.unwrap();
            assert_eq!(r1.rows, vec![vec![Datum::String("u0".into()), Datum::String("u0".into()), Datum::Int64(id), Datum::Int64(id)]]);
            // Run twice to hit cached FastPlan!
            let r2 = sql.execute(&t, opts(), "SELECT name, name, id, id FROM fp WHERE id = ?", &[Datum::Int64(id)]).await.unwrap();
            assert_eq!(r2.rows, r1.rows);

            // P2-20E: Non-castable PK string in FastPlan returns 0 rows cleanly (no TypeError!).
            let bad = sql.execute(&t, opts(), "SELECT id, name FROM fp WHERE id = ?", &[Datum::String(bad_pk)]).await.unwrap();
            assert!(bad.rows.is_empty());

            // FastPlan::InvertedIndexEqLimit matches full scan count!
            let q = format!("SELECT id, doc->>'$.tag' FROM fp WHERE doc->>'$.tag' = ? LIMIT {limit}");
            let inv1 = sql.execute(&t, opts(), &q, &[Datum::String(tag.clone())]).await.unwrap();
            let inv2 = sql.execute(&t, opts(), &q, &[Datum::String(tag.clone())]).await.unwrap();
            assert_eq!(inv1.rows.len(), limit.min(4));
            assert_eq!(inv2.rows, inv1.rows);
            for row in &inv1.rows { assert_eq!(row[1], Datum::String(tag.clone())); }

            // FastPlan::JsonSchemaValid matches full evaluation!
            let s = r#"{"type":"object","required":["tag"],"properties":{"tag":{"type":"string","minLength":1}}}"#;
            let good = format!(r#"{{"tag":"{tag}"}}"#);
            let sv = sql.execute(&t, opts(), "SELECT JSON_SCHEMA_VALID(?, ?)", &[Datum::String(s.into()), Datum::String(good)]).await.unwrap();
            assert_eq!(sv.rows, vec![vec![Datum::Bool(true)]]);
            let sv_bad = sql.execute(&t, opts(), "SELECT JSON_SCHEMA_VALID(?, ?)", &[Datum::String(s.into()), Datum::String("{}".into())]).await.unwrap();
            assert_eq!(sv_bad.rows, vec![vec![Datum::Bool(false)]]);
        });
    }

    // P1-10 / INV-NEW-05: MySQL `#` line comments, `/*! ... */` executable hints, and `WITH ... INSERT/UPDATE/DELETE`!
    #[test]
    fn prop_p1_10_classify_sql_mysql_hash_exec_hints_and_cte_dml(
        comment in "[a-zA-Z0-9 _]{0,20}",
        ver in prop_oneof![Just(""), Just("50000"), Just("80000")],
    ) {
        let c1 = format!("# {comment}\nINSERT INTO t VALUES (1)");
        assert_eq!(classify_sql(&c1), StatementKind::Write);
        let c2 = format!("# {comment}\nSELECT 1");
        assert_eq!(classify_sql(&c2), StatementKind::ReadOnly);
        let c3 = format!("/*!{ver} DROP TABLE t */");
        assert_eq!(classify_sql(&c3), StatementKind::Ddl);
        let c4 = format!("/*!{ver} UPDATE t SET x = 1 */");
        assert_eq!(classify_sql(&c4), StatementKind::Write);
        assert_eq!(classify_sql("WITH cte AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM cte"), StatementKind::Write);
        assert_eq!(classify_sql("WITH cte AS (SELECT 1 AS a) DELETE FROM t WHERE id IN (SELECT a FROM cte)"), StatementKind::Write);
        assert_eq!(classify_sql("WITH cte AS (SELECT 1 AS a) SELECT a FROM cte"), StatementKind::ReadOnly);
    }

    // P1-15 / INV-NEW-04: Historical `as_of_lsn` reads MUST use the catalog schema as of `as_of_lsn`, NOT current post-ALTER schema!
    #[test]
    fn prop_p1_15_as_of_lsn_historical_schema_consistency(v1 in 1i64..=1000, v2 in 1i64..=1000) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE hist (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)", &[]).await.unwrap();
            let w1 = sql.execute(&t, opts(), "INSERT INTO hist VALUES (1, ?, ?)", &[Datum::Int64(v1), Datum::Int64(v2)]).await.unwrap();
            let lsn1 = w1.lsn;
            // Warm current-epoch FastPlan cache before DDL
            let _ = sql.execute(&t, opts(), "SELECT id, a, b FROM hist WHERE id = 1", &[]).await.unwrap();
            // Now DROP column `b` and ADD column `c`!
            sql.execute(&t, opts(), "ALTER TABLE hist DROP COLUMN b", &[]).await.unwrap();
            sql.execute(&t, opts(), "ALTER TABLE hist ADD COLUMN c VARCHAR(16) DEFAULT 'new'", &[]).await.unwrap();
            sql.execute(&t, opts(), "UPDATE hist SET a = 9999 WHERE id = 1", &[]).await.unwrap();

            // Time-travel read at `lsn1` MUST still see old column `b` and old value `v1`!
            let mut hist_opts = opts();
            hist_opts.as_of_lsn = Some(lsn1);
            let old = sql.execute(&t, hist_opts, "SELECT id, a, b FROM hist WHERE id = 1", &[]).await.unwrap();
            assert_eq!(old.rows, vec![vec![Datum::Int64(1), Datum::Int64(v1), Datum::Int64(v2)]]);
        });
    }

    // P2-20A/B/C/D + Uncorrelated IN (SELECT ...) oracle!
    #[test]
    fn prop_p2_20_comma_join_order_subquery_window_rows_fk_cast(seed in 1i64..=50) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            // P2-20A: Comma-FROM with chained JOIN (`FROM a, b JOIN c ON ...`)!
            sql.execute(&t, opts(), "CREATE TABLE a (id BIGINT PRIMARY KEY)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE TABLE b (id BIGINT PRIMARY KEY, cid BIGINT)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE TABLE c (id BIGINT PRIMARY KEY, v BIGINT)", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO a VALUES (1), (2)", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO b VALUES (10, 100)", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO c VALUES (100, ?)", &[Datum::Int64(seed)]).await.unwrap();
            let cj = sql.execute(&t, opts(), "SELECT a.id, c.v FROM a, b JOIN c ON b.cid = c.id ORDER BY a.id", &[]).await.unwrap();
            assert_eq!(cj.rows, vec![vec![Datum::Int64(1), Datum::Int64(seed)], vec![Datum::Int64(2), Datum::Int64(seed)]]);

            // P2-20B: ORDER BY when projection contains a scalar subquery!
            let os = sql.execute(&t, opts(), "SELECT a.id, (SELECT v FROM c WHERE c.id = 100) AS cv FROM a ORDER BY a.id DESC", &[]).await.unwrap();
            assert_eq!(os.rows, vec![vec![Datum::Int64(2), Datum::Int64(seed)], vec![Datum::Int64(1), Datum::Int64(seed)]]);

            // P2-20C: Huge ROWS PRECEDING/FOLLOWING offset must NOT panic with isize overflow!
            let win = sql.execute(&t, opts(), "SELECT id, SUM(id) OVER (ORDER BY id ROWS BETWEEN 9223372036854775807 PRECEDING AND 9223372036854775807 FOLLOWING) FROM a ORDER BY id", &[]).await.unwrap();
            assert_eq!(win.rows, vec![vec![Datum::Int64(1), Datum::Int64(3)], vec![Datum::Int64(2), Datum::Int64(3)]]);

            // P2-20D: FK exact-value check rejects fractional float `1.5` when parent only has `1` or `2`!
            sql.execute(&t, opts(), "CREATE TABLE fk_par (id BIGINT PRIMARY KEY)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE TABLE fk_ch (id BIGINT PRIMARY KEY, pid DOUBLE, FOREIGN KEY (pid) REFERENCES fk_par(id))", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO fk_par VALUES (1), (2)", &[]).await.unwrap();
            assert!(matches!(sql.execute(&t, opts(), "INSERT INTO fk_ch VALUES (1, 1.5)", &[]).await, Err(DbError::ForeignKeyViolation(_))));
            sql.execute(&t, opts(), "INSERT INTO fk_ch VALUES (2, 2.0)", &[]).await.unwrap();

            // Uncorrelated IN (SELECT ...) with unqualified column name matches oracle!
            let sub = sql.execute(&t, opts(), "SELECT id FROM a WHERE id IN (SELECT id FROM fk_par WHERE id = 2)", &[]).await.unwrap();
            assert_eq!(sub.rows, vec![vec![Datum::Int64(2)]]);
        });
    }
}
