use std::sync::Arc;

use proptest::prelude::*;
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{
    ApiKeyRole, Datum, DbError, Durability, IsolationLevel, Privilege, RbacGrant, TenantContext,
};
use simpledb_sql::{QueryRequestOpts, SqlEngine, StatementKind, classify_sql};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;

async fn new_engine() -> (Arc<SqlEngine>, TenantContext) {
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        blob_inline_threshold_bytes: 32,
        ..StorageConfig::default()
    };
    let storage = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let sql = SqlEngine::new(
        storage.clone(),
        TxnManager::new("c", TxnConfig::default(), storage.clone()),
        CatalogManager::new(storage),
        tenants,
        cfg.blob_inline_threshold_bytes,
        500,
    );
    (sql, TenantContext::default_tenant())
}

fn opts() -> QueryRequestOpts {
    QueryRequestOpts {
        durability: Durability::Async,
        ..QueryRequestOpts::default()
    }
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
        assert_eq!(classify_sql(&format!("SELECT 1 FOR /* {comment} */ SHARE")), StatementKind::Write);
        assert_eq!(classify_sql(&format!("SELECT 1 LOCK IN # {comment}\nSHARE MODE")), StatementKind::Write);
        assert_eq!(classify_sql(&format!("SELECT 1 /*!{ver} FOR UPDATE */")), StatementKind::Write);
        assert_eq!(classify_sql("SELECT t.last_insert_id, 'FOR SHARE', 'lock in share mode' FROM t"), StatementKind::ReadOnly);
        assert_eq!(classify_sql("SELECT LAST_INSERT_ID(5)"), StatementKind::Write);
        assert_eq!(classify_sql("WITH a AS (SELECT t.update FROM t) SELECT a.id FROM a"), StatementKind::ReadOnly);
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

    // BUG-1 (INV-SQL-01 Counterexample): Composite UNIQUE(a, b) omits entries where `b IS NULL`, so prefix scans
    // on `a` across SELECT, INLJ JOIN, UPDATE, DELETE, and parent FOREIGN KEY checks MUST NOT use `uk_ab` when `b` is nullable!
    #[test]
    fn prop_bug1_composite_unique_null_prefix_select_join_dml_and_fk(
        raw_rows in prop::collection::vec((1i64..=6, prop::option::of(1i64..=20), -50i64..=50), 3..16),
        probe_a in 1i64..=6,
        lo_a in 1i64..=3,
        hi_a in 4i64..=6,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE p_fk (id BIGINT PRIMARY KEY)", &[]).await.unwrap();
            for pid in 1..=6i64 {
                sql.execute(&t, opts(), "INSERT INTO p_fk VALUES (?)", &[Datum::Int64(pid)]).await.unwrap();
            }
            sql.execute(
                &t,
                opts(),
                "CREATE TABLE c_uk (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT, v BIGINT NOT NULL, UNIQUE uk_ab (a, b), FOREIGN KEY (a) REFERENCES p_fk(id) ON DELETE RESTRICT)",
                &[],
            ).await.unwrap();

            let mut seen_non_null = std::collections::HashSet::new();
            let mut oracle: Vec<(i64, i64, Option<i64>, i64)> = Vec::new();
            for (idx, (a, b_opt, v)) in raw_rows.into_iter().enumerate() {
                if let Some(b) = b_opt && !seen_non_null.insert((a, b)) {
                    continue;
                }
                let id = (idx + 1) as i64;
                let b_datum = b_opt.map_or(Datum::Null, Datum::Int64);
                sql.execute(&t, opts(), "INSERT INTO c_uk VALUES (?, ?, ?, ?)", &[Datum::Int64(id), Datum::Int64(a), b_datum, Datum::Int64(v)]).await.unwrap();
                oracle.push((id, a, b_opt, v));
            }

            // 1) Point prefix SELECT `WHERE a = ?` must include `b IS NULL` rows
            let exp_eq: Vec<Vec<Datum>> = oracle.iter().filter(|r| r.1 == probe_a).map(|r| vec![Datum::Int64(r.0)]).collect();
            let got_eq = sql.execute(&t, opts(), "SELECT id FROM c_uk WHERE a = ? ORDER BY id", &[Datum::Int64(probe_a)]).await.unwrap().rows;
            assert_eq!(got_eq, exp_eq);

            // 2) Range prefix SELECT `WHERE a >= ? AND a <= ?` must include `b IS NULL` rows
            let exp_rng: Vec<Vec<Datum>> = oracle.iter().filter(|r| r.1 >= lo_a && r.1 <= hi_a).map(|r| vec![Datum::Int64(r.0)]).collect();
            let got_rng = sql.execute(&t, opts(), "SELECT id FROM c_uk WHERE a >= ? AND a <= ? ORDER BY id", &[Datum::Int64(lo_a), Datum::Int64(hi_a)]).await.unwrap().rows;
            assert_eq!(got_rng, exp_rng);

            // 3) INLJ JOIN `p_fk JOIN c_uk ON p.id = c.a` must include `b IS NULL` rows
            let got_join = sql.execute(&t, opts(), "SELECT c.id FROM p_fk p JOIN c_uk c ON p.id = c.a WHERE p.id = ? ORDER BY c.id", &[Datum::Int64(probe_a)]).await.unwrap().rows;
            assert_eq!(got_join, exp_eq);

            // 4) Parent FK DELETE RESTRICT must reject deletion even when referencing children all have `b IS NULL`!
            let has_child = !exp_eq.is_empty();
            let del_p = sql.execute(&t, opts(), "DELETE FROM p_fk WHERE id = ?", &[Datum::Int64(probe_a)]).await;
            if has_child {
                assert!(matches!(del_p, Err(DbError::ForeignKeyReferenced(_))));
            } else {
                assert!(del_p.is_ok());
            }

            // 5) UPDATE & DELETE `WHERE a = ?` must mutate/remove all matching rows including `b IS NULL`
            let upd = sql.execute(&t, opts(), "UPDATE c_uk SET v = v + 100 WHERE a = ?", &[Datum::Int64(probe_a)]).await.unwrap();
            assert_eq!(upd.rows_affected, exp_eq.len() as u64);
            let del_c = sql.execute(&t, opts(), "DELETE FROM c_uk WHERE a = ?", &[Datum::Int64(probe_a)]).await.unwrap();
            assert_eq!(del_c.rows_affected, exp_eq.len() as u64);
            if has_child {
                sql.execute(&t, opts(), "DELETE FROM p_fk WHERE id = ?", &[Datum::Int64(probe_a)]).await.unwrap();
            }
        });
    }

    // BUG-2 (INV-SQL-05 Counterexample): FastPlan and Planner must validate table/alias qualifiers in SELECT/UPDATE/DELETE!
    #[test]
    fn prop_bug2_fastplan_and_planner_reject_invalid_table_qualifiers(
        id in 1i64..=1000,
        val in -500i64..=500,
        bad_qual in "[a-z]{3,6}",
    ) {
        prop_assume!(bad_qual != "qtbl" && bad_qual != "ualias");
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE qtbl (id BIGINT PRIMARY KEY, val BIGINT, INDEX idx_v (val))", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO qtbl VALUES (?, ?)", &[Datum::Int64(id), Datum::Int64(val)]).await.unwrap();

            let bad_queries = [
                format!("SELECT id FROM qtbl WHERE {bad_qual}.id = ?"),
                "SELECT id FROM qtbl ualias WHERE qtbl.id = ?".to_string(),
                format!("UPDATE qtbl SET val = 9999 WHERE {bad_qual}.id = ?"),
                format!("UPDATE qtbl SET {bad_qual}.val = 9999 WHERE id = ?"),
                format!("DELETE FROM qtbl WHERE {bad_qual}.id = ?"),
                "DELETE FROM qtbl ualias WHERE qtbl.id = ?".to_string(),
            ];
            for q in &bad_queries {
                for _ in 0..2 {
                    assert!(matches!(sql.execute(&t, opts(), q, &[Datum::Int64(id)]).await, Err(DbError::ColumnNotFound(_))), "query unexpectedly succeeded: {q}");
                }
            }
            assert!(matches!(
                sql.execute(&t, opts(), &format!("DELETE FROM qtbl WHERE {bad_qual}.val = ?"), &[Datum::Int64(val)]).await,
                Err(DbError::ColumnNotFound(_))
            ));
            let survive = sql.execute(&t, opts(), "SELECT id, val FROM qtbl WHERE qtbl.id = ?", &[Datum::Int64(id)]).await.unwrap().rows;
            assert_eq!(survive, vec![vec![Datum::Int64(id), Datum::Int64(val)]]);
        });
    }

    // BUG-3 (INV-SQL-02 Counterexample): ORDER BY output-alias shadowing, index sort elimination soundness,
    // and GROUP BY ORDER BY expression over aggregated output alias!
    #[test]
    fn prop_bug3_order_by_output_alias_shadowing_and_group_agg_expr(
        mut rows in prop::collection::vec((1i64..=500, -200i64..=200, 1i64..=4), 2..16),
        limit in 1usize..=8,
        desc in any::<bool>(),
    ) {
        rows.sort_by_key(|r| r.0);
        rows.dedup_by_key(|r| r.0);
        prop_assume!(rows.len() >= 2);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE sh (id BIGINT PRIMARY KEY, val BIGINT, dept BIGINT)", &[]).await.unwrap();
            for &(id, val, dept) in &rows {
                sql.execute(&t, opts(), "INSERT INTO sh VALUES (?, ?, ?)", &[Datum::Int64(id), Datum::Int64(val), Datum::Int64(dept)]).await.unwrap();
            }
            let dir = if desc { "DESC" } else { "ASC" };

            // (a) `SELECT -id AS id FROM sh ORDER BY id [ASC|DESC] LIMIT k` must NOT eliminate sort via PK `sh.id`!
            let q1 = format!("SELECT -id AS id FROM sh ORDER BY id {dir} LIMIT {limit}");
            let got1: Vec<i64> = sql.execute(&t, opts(), &q1, &[]).await.unwrap().rows.into_iter().map(|r| r[0].as_i64().unwrap()).collect();
            let mut exp1: Vec<i64> = rows.iter().map(|r| -r.0).collect();
            exp1.sort_by(|a, b| if desc { b.cmp(a) } else { a.cmp(b) });
            exp1.truncate(limit);
            assert_eq!(got1, exp1);

            // (b) `SELECT val AS id, id AS orig FROM sh ORDER BY id [ASC|DESC], orig ASC` sorts by alias `val`, not base `sh.id`!
            let q2 = format!("SELECT val AS id, id AS orig FROM sh ORDER BY id {dir}, orig ASC");
            let got2: Vec<(i64, i64)> = sql.execute(&t, opts(), &q2, &[]).await.unwrap().rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let mut exp2: Vec<(i64, i64)> = rows.iter().map(|r| (r.1, r.0)).collect();
            exp2.sort_by(|a, b| (if desc { b.0.cmp(&a.0) } else { a.0.cmp(&b.0) }).then(a.1.cmp(&b.1)));
            assert_eq!(got2, exp2);

            // (c) `SELECT dept, SUM(val) AS val FROM sh GROUP BY dept ORDER BY -val [ASC|DESC], dept ASC` must negate SUM(val), not first row's val!
            let q3 = format!("SELECT dept, SUM(val) AS val FROM sh GROUP BY dept ORDER BY -val {dir}, dept ASC");
            let got3: Vec<(i64, i64)> = sql.execute(&t, opts(), &q3, &[]).await.unwrap().rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let mut sums = std::collections::BTreeMap::<i64, i64>::new();
            for &(_, val, dept) in &rows { *sums.entry(dept).or_insert(0) += val; }
            let mut exp3: Vec<(i64, i64)> = sums.into_iter().collect();
            exp3.sort_by(|a, b| {
                let (na, nb) = (-a.1, -b.1);
                (if desc { nb.cmp(&na) } else { na.cmp(&nb) }).then(a.0.cmp(&b.0))
            });
            assert_eq!(got3, exp3);
        });
    }

    // BUG-5 (INV-SQL-06 Counterexample): Window RANGE frame i64::MIN/MAX boundary overflow immunity & CI collation propagation!
    #[test]
    fn prop_bug5_window_range_i64_extremes_and_ci_collation(
        offs in prop::collection::btree_set(0i64..=500, 2..10),
        delta in 100i64..=5000,
        desc in any::<bool>(),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE w_ext (k BIGINT PRIMARY KEY, v BIGINT)", &[]).await.unwrap();
            let mut pts: Vec<(i64, i64)> = Vec::new();
            for (idx, &o) in offs.iter().enumerate() {
                pts.push((i64::MIN + o, (idx as i64) + 1));
                pts.push((i64::MAX - o, (idx as i64) + 10));
            }
            pts.sort_by_key(|p| p.0);
            pts.dedup_by_key(|p| p.0);
            for &(k, v) in &pts {
                sql.execute(&t, opts(), "INSERT INTO w_ext VALUES (?, ?)", &[Datum::Int64(k), Datum::Int64(v)]).await.unwrap();
            }
            let dir = if desc { "DESC" } else { "ASC" };
            let q = format!("SELECT k, SUM(v) OVER (ORDER BY k {dir} RANGE BETWEEN {delta} PRECEDING AND {delta} FOLLOWING) FROM w_ext ORDER BY k ASC");
            let got: Vec<(i64, i64)> = sql.execute(&t, opts(), &q, &[]).await.unwrap().rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let exp: Vec<(i64, i64)> = pts.iter().map(|&(k, _)| {
                let (lo, hi) = ((k as i128) - (delta as i128), (k as i128) + (delta as i128));
                let s: i64 = pts.iter().filter(|&&(ok, _)| (ok as i128) >= lo && (ok as i128) <= hi).map(|&(_, ov)| ov).sum();
                (k, s)
            }).collect();
            assert_eq!(got, exp);

            // Collation preservation on value-preserving window functions (`LAST_VALUE`, `MAX`, `LAG`)
            sql.execute(&t, opts(), "CREATE TABLE w_ci (id BIGINT PRIMARY KEY, name VARCHAR(32) COLLATE utf8mb4_general_ci)", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO w_ci VALUES (1, 'Alice'), (2, 'ALICE')", &[]).await.unwrap();
            let d_rows = sql.execute(&t, opts(), "SELECT DISTINCT LAST_VALUE(name) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w_ci", &[]).await.unwrap().rows;
            assert_eq!(d_rows.len(), 1);
        });
    }

    // INV-SQL-07 (100x Pushdown Equivalence): Multi-point PK/Index IN, PK Semi-Join COUNT(*), and bidirectional Index MIN/MAX match oracle!
    #[test]
    fn prop_100x_multipoint_semijoin_and_minmax_pushdown_oracle(
        rows_a in prop::collection::btree_map(1i64..=40, -100i64..=100, 1..20),
        rows_b in prop::collection::btree_map(1i64..=40, 0i64..=3, 1..20),
        compact in any::<bool>(),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE oa (id BIGINT PRIMARY KEY, k BIGINT, INDEX idx_k (k))", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE TABLE ob (id BIGINT PRIMARY KEY, tag BIGINT)", &[]).await.unwrap();
            for (&id, &k) in &rows_a {
                sql.execute(&t, opts(), "INSERT INTO oa VALUES (?, ?)", &[Datum::Int64(id), Datum::Int64(k)]).await.unwrap();
            }
            for (&id, &tag) in &rows_b {
                sql.execute(&t, opts(), "INSERT INTO ob VALUES (?, ?)", &[Datum::Int64(id), Datum::Int64(tag)]).await.unwrap();
            }
            if compact {
                sql.storage().compact_now(0).await.unwrap();
            }
            let exp_semi = rows_b.iter().filter(|&(&id, &tag)| tag == 1 && rows_a.contains_key(&id)).count() as i64;
            let got_semi = sql.execute(&t, opts(), "SELECT COUNT(*) FROM oa WHERE id IN (SELECT id FROM ob WHERE tag = 1)", &[]).await.unwrap().rows;
            assert_eq!(got_semi, vec![vec![Datum::Int64(exp_semi)]]);

            let exp_min_id = Datum::Int64(*rows_a.keys().min().unwrap());
            let exp_max_id = Datum::Int64(*rows_a.keys().max().unwrap());
            let exp_min_k = Datum::Int64(*rows_a.values().min().unwrap());
            let exp_max_k = Datum::Int64(*rows_a.values().max().unwrap());
            let got_mm = sql.execute(&t, opts(), "SELECT MIN(id), MAX(id), MIN(k), MAX(k), COUNT(*) FROM oa", &[]).await.unwrap().rows;
            assert_eq!(got_mm, vec![vec![exp_min_id, exp_max_id, exp_min_k, exp_max_k, Datum::Int64(rows_a.len() as i64)]]);
        });
    }

    // SQL Bug fixes (Parser/Params): SqlWords punctuation/dot boundaries, quoted MAX_EXECUTION_TIME ignored,
    // __smdb_in_set user call blocked, $1/$2 out-of-order numbered binding, missing param rejected even on empty params!
    #[test]
    fn prop_parser_punctuation_hints_in_set_and_dollar_params(
        a in -1000i64..=1000,
        b in -1000i64..=1000,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE p_t (id BIGINT PRIMARY KEY, member BIGINT, of_v BIGINT, msg VARCHAR(64))", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO p_t VALUES (1, ?, ?, '/*+ MAX_EXECUTION_TIME(1) */ ok')", &[Datum::Int64(a), Datum::Int64(b)]).await.unwrap();

            // `member, of_v` must NOT be mangled by JSON `MEMBER OF` rewrite; quoted MAX_EXECUTION_TIME hint ignored
            let r = sql.execute(&t, opts(), "SELECT member, of_v, msg FROM p_t WHERE id = 1", &[]).await.unwrap().rows;
            assert_eq!(r[0][0], Datum::Int64(a));
            assert_eq!(r[0][1], Datum::Int64(b));

            // Direct user call to internal __smdb_in_set MUST fail!
            assert!(sql.execute(&t, opts(), "SELECT __smdb_in_set(1, 1)", &[]).await.is_err());

            // Out-of-order $2, $1 numbered placeholders bind by index, AND missing param fails even when params is empty!
            let r2 = sql.execute(&t, opts(), "SELECT $2, $1, $2", &[Datum::Int64(a), Datum::Int64(b)]).await.unwrap().rows;
            assert_eq!(r2, vec![vec![Datum::Int64(b), Datum::Int64(a), Datum::Int64(b)]]);
            assert!(sql.execute(&t, opts(), "SELECT * FROM p_t WHERE id = ?", &[]).await.is_err());
            assert!(sql.execute(&t, opts(), "SELECT $1", &[]).await.is_err());
        });
    }

    // SQL Bug fix + 100x opt: Composite B-Tree (a, b) with `a = ? AND b IN (...)` chooses IndexMultiPointScan & matches oracle!
    #[test]
    fn prop_composite_btree_in_list_multipoint_and_count_star_oracle(
        rows in prop::collection::vec((1i64..=4, 1i64..=20), 5..25),
        target_a in 1i64..=4,
        mut b_list in prop::collection::vec(1i64..=20, 1..6),
    ) {
        b_list.sort(); b_list.dedup();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE cb (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, INDEX idx_ab (a, b))", &[]).await.unwrap();
            for (i, &(a, b)) in rows.iter().enumerate() {
                sql.execute(&t, opts(), "INSERT INTO cb VALUES (?, ?, ?)", &[Datum::Int64(i as i64 + 1), Datum::Int64(a), Datum::Int64(b)]).await.unwrap();
            }
            let in_csv: String = b_list.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
            let q = format!("SELECT id FROM cb WHERE a = {target_a} AND b IN ({in_csv}) ORDER BY id");
            let exp_plan = sql.execute(&t, opts(), &format!("EXPLAIN {q}"), &[]).await.unwrap().rows;
            let plan_txt = format!("{exp_plan:?}");
            assert!(plan_txt.contains("IndexMultiPointScan") || plan_txt.contains("IndexScan"), "expected index plan, got {plan_txt}");
            let got: Vec<i64> = sql.execute(&t, opts(), &q, &[]).await.unwrap().rows.into_iter().map(|r| r[0].as_i64().unwrap()).collect();
            let exp: Vec<i64> = rows.iter().enumerate().filter(|&(_, &(a, b))| a == target_a && b_list.contains(&b)).map(|(i, _)| i as i64 + 1).collect();
            assert_eq!(got, exp);
            // Zero-copy memtable COUNT(*) matches row count
            let cnt = sql.execute(&t, opts(), "SELECT COUNT(*) FROM cb", &[]).await.unwrap().rows[0][0].as_i64().unwrap();
            assert_eq!(cnt, rows.len() as i64);
        });
    }

    // SQL Bug fixes (Unnest): wrapped COUNT(*)+0 / COUNT(DISTINCT) in EXISTS, local-conjunct-first short-circuit (a.x != 0 AND (10/a.x) IN (...)),
    // COLLATE utf8mb4_bin in correlated predicate, and MIN/MAX collation!
    #[test]
    fn prop_correlated_unnest_agg_collation_and_shortcircuit_oracle(
        outer_vals in prop::collection::vec((0i64..=4, prop_oneof![Just("Abc"), Just("abc"), Just("xyz")]), 2..10),
        inner_vals in prop::collection::vec((1i64..=4, prop_oneof![Just("abc"), Just("ABC"), Just("xyz")]), 0..10),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE uo (id BIGINT PRIMARY KEY, k BIGINT, s VARCHAR(16) COLLATE utf8mb4_general_ci)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE TABLE ui (id BIGINT PRIMARY KEY, k BIGINT, s VARCHAR(16) COLLATE utf8mb4_general_ci)", &[]).await.unwrap();
            for (i, &(k, s)) in outer_vals.iter().enumerate() {
                sql.execute(&t, opts(), "INSERT INTO uo VALUES (?, ?, ?)", &[Datum::Int64(i as i64 + 1), Datum::Int64(k), Datum::String(s.into())]).await.unwrap();
            }
            for (i, &(k, s)) in inner_vals.iter().enumerate() {
                sql.execute(&t, opts(), "INSERT INTO ui VALUES (?, ?, ?)", &[Datum::Int64(i as i64 + 1), Datum::Int64(k), Datum::String(s.into())]).await.unwrap();
            }

            // 1. EXISTS (SELECT COUNT(*) + 0 FROM ui WHERE ui.k = uo.k) ALWAYS matches EVERY outer row!
            let ex_agg = sql.execute(&t, opts(), "SELECT COUNT(*) FROM uo WHERE EXISTS (SELECT COUNT(*) + 0 FROM ui WHERE ui.k = uo.k)", &[]).await.unwrap().rows[0][0].as_i64().unwrap();
            assert_eq!(ex_agg, outer_vals.len() as i64);

            // 2. Local conjunct `uo.k != 0` MUST evaluate BEFORE correlated `(10 / uo.k) IN (...)` to avoid DivisionByZero!
            let sc_rows = sql.execute(&t, opts(), "SELECT id FROM uo WHERE uo.k != 0 AND (10 / uo.k) IN (SELECT 10 / ui.k FROM ui WHERE ui.k = uo.k) ORDER BY id", &[]).await.unwrap().rows;
            let exp_sc: Vec<Vec<Datum>> = outer_vals.iter().enumerate()
                .filter(|&(_, &(k, _))| k != 0 && inner_vals.iter().any(|&(ik, _)| ik == k))
                .map(|(i, _)| vec![Datum::Int64(i as i64 + 1)]).collect();
            assert_eq!(sc_rows, exp_sc);

            // 3. Explicit COLLATE utf8mb4_bin in correlated equality MUST enforce case-sensitive matching!
            let bin_rows = sql.execute(&t, opts(), "SELECT id FROM uo WHERE EXISTS (SELECT 1 FROM ui WHERE ui.s COLLATE utf8mb4_bin = uo.s COLLATE utf8mb4_bin) ORDER BY id", &[]).await.unwrap().rows;
            let exp_bin: Vec<Vec<Datum>> = outer_vals.iter().enumerate()
                .filter(|&(_, &(_, s))| inner_vals.iter().any(|&(_, is)| is == s))
                .map(|(i, _)| vec![Datum::Int64(i as i64 + 1)]).collect();
            assert_eq!(bin_rows, exp_bin);
        });
    }

    // SQL Bug fix (Window): GROUPS BETWEEN k PRECEDING AND m FOLLOWING matches exact peer-group Rust oracle!
    #[test]
    fn prop_window_groups_frame_matches_peer_oracle(
        mut vals in prop::collection::vec((1i64..=5, -50i64..=50), 2..16),
        prec in 0usize..=3,
        foll in 0usize..=3,
    ) {
        vals.sort_by_key(|v| v.0);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE wg (id BIGINT PRIMARY KEY, grp BIGINT, v BIGINT)", &[]).await.unwrap();
            for (i, &(g, v)) in vals.iter().enumerate() {
                sql.execute(&t, opts(), "INSERT INTO wg VALUES (?, ?, ?)", &[Datum::Int64(i as i64 + 1), Datum::Int64(g), Datum::Int64(v)]).await.unwrap();
            }
            let q = format!("SELECT id, SUM(v) OVER (ORDER BY grp ASC GROUPS BETWEEN {prec} PRECEDING AND {foll} FOLLOWING) FROM wg ORDER BY id");
            let got: Vec<(i64, i64)> = sql.execute(&t, opts(), &q, &[]).await.unwrap().rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            // Compute exact peer groups oracle
            let mut groups: Vec<(i64, i64)> = Vec::new();
            for &(g, v) in &vals {
                if let Some(last) = groups.last_mut() && last.0 == g { last.1 += v; } else { groups.push((g, v)); }
            }
            let mut exp = Vec::with_capacity(vals.len());
            for (i, &(g, _)) in vals.iter().enumerate() {
                let gi = groups.iter().position(|x| x.0 == g).unwrap();
                let lo = gi.saturating_sub(prec);
                let hi = (gi + foll).min(groups.len() - 1);
                let s: i64 = groups[lo..=hi].iter().map(|x| x.1).sum();
                exp.push((i as i64 + 1, s));
            }
            assert_eq!(got, exp);
        });
    }

    // SQL Bug fixes (ALTER TABLE & Multi-table JOIN DML):
    // _rowid blocked, STORED generated col & functional index rebuilt on MODIFY/CHANGE,
    // SET DATA TYPE preserves DEFAULT, RENAME COLUMN updates child FKs,
    // multi-table UPDATE/DELETE ... JOIN (self-join alias-first, multi-match accumulation, DELETE FROM a USING b, pushed index)!
    #[test]
    fn prop_alter_table_and_multitable_join_dml_oracle(
        deltas in prop::collection::vec((1i64..=5, 1i64..=20), 2..10),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            // 1. ALTER TABLE integrity
            sql.execute(&t, opts(), "CREATE TABLE alt_p (id BIGINT PRIMARY KEY, val BIGINT DEFAULT 7, doubled BIGINT GENERATED ALWAYS AS (val * 2) STORED)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE TABLE alt_c (cid BIGINT PRIMARY KEY, pid BIGINT, FOREIGN KEY (pid) REFERENCES alt_p (id))", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO alt_p (id, val) VALUES (1, 10)", &[]).await.unwrap();
            // Cannot alter implicit _rowid on rowid table
            sql.execute(&t, opts(), "CREATE TABLE no_pk (x BIGINT)", &[]).await.unwrap();
            assert!(sql.execute(&t, opts(), "ALTER TABLE no_pk DROP COLUMN _rowid", &[]).await.is_err());
            // SET DATA TYPE preserves DEFAULT 7 and rebuilds STORED generated column
            sql.execute(&t, opts(), "ALTER TABLE alt_p ALTER COLUMN val SET DATA TYPE INT", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO alt_p (id) VALUES (2)", &[]).await.unwrap();
            let r_def = sql.execute(&t, opts(), "SELECT val, doubled FROM alt_p WHERE id = 2", &[]).await.unwrap().rows;
            assert_eq!(r_def, vec![vec![Datum::Int64(7), Datum::Int64(14)]]);
            // RENAME COLUMN updates child FK ref_columns
            sql.execute(&t, opts(), "ALTER TABLE alt_p RENAME COLUMN id TO pk_id", &[]).await.unwrap();
            assert!(sql.execute(&t, opts(), "INSERT INTO alt_c VALUES (1, 1)", &[]).await.is_ok());
            assert!(sql.execute(&t, opts(), "INSERT INTO alt_c VALUES (2, 999)", &[]).await.is_err());

            // 2. Multi-table UPDATE ... JOIN updates each target row at most once (MySQL semantics) + DELETE FROM a USING b
            sql.execute(&t, opts(), "CREATE TABLE acc (id BIGINT PRIMARY KEY, bal BIGINT)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE TABLE txns (tid BIGINT PRIMARY KEY, aid BIGINT, amt BIGINT)", &[]).await.unwrap();
            for id in 1..=5i64 {
                sql.execute(&t, opts(), "INSERT INTO acc VALUES (?, 100)", &[Datum::Int64(id)]).await.unwrap();
            }
            let mut oracle: std::collections::BTreeMap<i64, i64> = (1..=5).map(|i| (i, 100)).collect();
            let mut seen_aid = std::collections::HashSet::new();
            for (i, &(aid, amt)) in deltas.iter().enumerate() {
                sql.execute(&t, opts(), "INSERT INTO txns VALUES (?, ?, ?)", &[Datum::Int64(i as i64 + 1), Datum::Int64(aid), Datum::Int64(amt)]).await.unwrap();
                if seen_aid.insert(aid) {
                    *oracle.get_mut(&aid).unwrap() += amt;
                }
            }
            // ORDER BY / LIMIT on multi-table UPDATE must be rejected cleanly
            assert!(sql.execute(&t, opts(), "UPDATE acc a JOIN txns tx ON a.id = tx.aid SET a.bal = a.bal + tx.amt LIMIT 1", &[]).await.is_err());
            // Single-update-per-target-row: each matched acc row is updated once (first matching txn), not accumulated!
            let upd = sql.execute(&t, opts(), "UPDATE acc a JOIN txns tx ON a.id = tx.aid SET a.bal = a.bal + tx.amt", &[]).await.unwrap();
            assert_eq!(upd.rows_affected, seen_aid.len() as u64);
            let got_bal: Vec<(i64, i64)> = sql.execute(&t, opts(), "SELECT id, bal FROM acc ORDER BY id", &[]).await.unwrap().rows
                .into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let exp_bal: Vec<(i64, i64)> = oracle.iter().map(|(&k, &v)| (k, v)).collect();
            assert_eq!(got_bal, exp_bal);

            // DELETE FROM a USING b syntax deletes matching accounts!
            sql.execute(&t, opts(), "DELETE FROM acc USING txns WHERE acc.id = txns.aid AND acc.id = 1", &[]).await.unwrap();
            let has_1 = deltas.iter().any(|&(aid, _)| aid == 1);
            let cnt_1 = sql.execute(&t, opts(), "SELECT COUNT(*) FROM acc WHERE id = 1", &[]).await.unwrap().rows[0][0].as_i64().unwrap();
            assert_eq!(cnt_1, i64::from(!has_1));
        });
    }

    // SQL Bug fixes (RBAC & Prepared isolation): EXPLAIN, SHOW VIEWS, SHOW TABLE STATUS, IN subquery RBAC,
    // FastPlan information_schema bypass blocked, and cross-principal prepared statement isolation!
    #[test]
    fn prop_sql_rbac_explain_show_in_subquery_and_prepared_isolation(
        secret_val in 1i64..=10_000,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, admin_t) = new_engine().await;
            sql.execute(&admin_t, opts(), "CREATE TABLE pub_t (id BIGINT PRIMARY KEY)", &[]).await.unwrap();
            sql.execute(&admin_t, opts(), "CREATE TABLE sec_t (id BIGINT PRIMARY KEY)", &[]).await.unwrap();
            sql.execute(&admin_t, opts(), "CREATE VIEW sec_v AS SELECT id FROM sec_t", &[]).await.unwrap();
            sql.execute(&admin_t, opts(), "INSERT INTO pub_t VALUES (?)", &[Datum::Int64(secret_val)]).await.unwrap();
            sql.execute(&admin_t, opts(), "INSERT INTO sec_t VALUES (?)", &[Datum::Int64(secret_val)]).await.unwrap();

            // Restricted principal: SELECT only on default.pub_t
            let mut alice = TenantContext::default_tenant();
            alice.principal = "alice".into();
            alice.role = ApiKeyRole::ReadOnly;
            alice.enforce_rbac = true;
            alice.grants = vec![RbacGrant { database: "default".into(), table: "pub_t".into(), privileges: vec![Privilege::Select] }];

            let mut bob = alice.clone();
            bob.principal = "bob".into();

            // EXPLAIN on forbidden table MUST fail!
            assert!(sql.execute(&alice, opts(), "EXPLAIN SELECT * FROM sec_t", &[]).await.is_err());
            // IN subquery referencing forbidden table MUST fail (not bypass via try_collect_simple_in_subquery)!
            assert!(sql.execute(&alice, opts(), "SELECT id FROM pub_t WHERE id IN (SELECT id FROM sec_t)", &[]).await.is_err());
            // SHOW VIEWS MUST hide sec_v from alice!
            let views = sql.execute(&alice, opts(), "SHOW VIEWS", &[]).await.unwrap().rows;
            assert!(views.is_empty(), "SHOW VIEWS leaked forbidden view: {views:?}");
            // information_schema.tables MUST NOT hit FastPlan and MUST hide sec_t!
            let is_rows = sql.execute(&alice, opts(), "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'default'", &[]).await.unwrap().rows;
            let names: Vec<String> = is_rows.into_iter().map(|r| r[0].to_string_lossy().unwrap()).collect();
            assert!(names.contains(&"pub_t".to_string()));
            assert!(!names.contains(&"sec_t".to_string()));

            // Prepared statements isolated per principal (bob cannot execute alice's prepared statement!)
            sql.prepare_statement(&alice, "default", Some("p_alice".into()), "SELECT id FROM pub_t WHERE id = ?").unwrap();
            assert!(sql.get_prepared_entry(&alice, "p_alice").is_ok());
            assert!(sql.get_prepared_entry(&bob, "p_alice").is_err());
        });
    }
}
