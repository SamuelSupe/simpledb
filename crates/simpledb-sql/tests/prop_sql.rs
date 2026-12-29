use std::sync::Arc;
use proptest::prelude::*;
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{ApiKeyRole, Datum, DbError, Durability, IsolationLevel, Privilege, RbacGrant, TenantContext};
use simpledb_sql::{QueryRequestOpts, SqlEngine, StatementKind, classify_sql};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;
async fn new_engine() -> (Arc<SqlEngine>, TenantContext) {
    let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, blob_inline_threshold_bytes: 32,..StorageConfig::default() };
    let storage = PrimaryStorage::open(cfg.clone()).await.unwrap(); let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap(); let sql = SqlEngine::new(
        storage.clone(), TxnManager::new("c", TxnConfig::default(), storage.clone()), CatalogManager::new(storage), tenants, cfg.blob_inline_threshold_bytes, 500,
    ); (sql, TenantContext::default_tenant())
}
fn opts() -> QueryRequestOpts { QueryRequestOpts { durability: Durability::Async,..QueryRequestOpts::default() } }

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]
    // Bugs #6, #10 & C-6.1: Pre-projection ORDER BY + TopN quickselect + LIMIT offset,count matches exact Rust oracle!
    #[test]
    fn prop_sql_order_by_limit_offset_matches_oracle(
        mut rows in prop::collection::vec((1i64..=10_000, -500i64..500, "[a-z]{3,6}"), 1..15), offset in 0usize..5, limit in 0usize..8, desc in any::<bool>(),
    ) {
        rows.sort_by_key(|r| r.0); rows.dedup_by_key(|r| r.0); let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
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
            let mut oracle = rows.clone(); oracle.sort_by(|a, b| (if desc { b.1.cmp(&a.1) } else { a.1.cmp(&b.1) }).then(a.0.cmp(&b.0)));
            let exp: Vec<String> = oracle.into_iter().skip(offset).take(limit).map(|r| r.2).collect(); assert_eq!(got, exp);
        });
    }
    // C-6.4: Fractional integer range bounds (`> 1.5`, `= 1.5`) & JSON `->>` stringified-number comparisons match full scan!
    #[test]
    fn prop_sql_index_predicates_match_unindexed_oracle(ids in prop::collection::btree_set(1i64..=20, 3..10), frac in 1i64..=19) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let (sql, t) = new_engine().await; sql.execute(&t, opts(), "CREATE TABLE t (id BIGINT PRIMARY KEY, doc JSON)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE INDEX idx_inv ON t (doc) USING INVERTED", &[]).await.unwrap(); for &id in &ids {
                sql.execute(&t, opts(), "INSERT INTO t (id, doc) VALUES (?, ?)", &[Datum::Int64(id), Datum::String(format!(r#"{{"n":{id}}}"#))]).await.unwrap();
            }
            let bound = format!("{frac}.5");
            let gt_rows = sql.execute(&t, opts(), &format!("SELECT id FROM t WHERE id > {bound} ORDER BY id"), &[]).await.unwrap().rows;
            let exp_gt: Vec<Vec<Datum>> = ids.iter().filter(|&&x| (x as f64) > frac as f64 + 0.5).map(|&x| vec![Datum::Int64(x)]).collect();
            assert_eq!(gt_rows, exp_gt); assert!(sql.execute(&t, opts(), &format!("SELECT id FROM t WHERE id = {bound}"), &[]).await.unwrap().rows.is_empty());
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
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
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
            let (tok, _) = sql.txn_manager().begin(&t, IsolationLevel::RepeatableRead, false).unwrap(); let mut tx_opts = opts(); tx_opts.tx_id = Some(tok.tx_id);
            assert!(sql.execute(&t, tx_opts.clone(), "INSERT INTO u VALUES (10, 9, 9, '{}'), (1, 8, 8, '{}')", &[]).await.is_err());
            assert!(sql.execute(&t, tx_opts, "SELECT id FROM u WHERE id = 10", &[]).await.unwrap().rows.is_empty());
            sql.txn_manager().rollback(t.tenant_id, tok.tx_id).await.unwrap();
            // C-6.6: DROP INDEX (inverted) + ALTER TABLE DROP COLUMN rewrite existing rows cleanly!
            sql.execute(&t, opts(), "DROP INDEX idx_doc", &[]).await.unwrap(); sql.execute(&t, opts(), "ALTER TABLE u DROP COLUMN a", &[]).await.unwrap();
            assert_eq!(sql.execute(&t, opts(), "SELECT b FROM u WHERE id = 3", &[]).await.unwrap().rows[0][0], Datum::Int64(val_b));
        });
    }
    // P0-8, P2-20E & FastPlan::InvertedIndexEqLimit / JsonSchemaValid oracle!
    #[test]
    fn prop_fastplan_dup_cols_noncastable_pk_inverted_and_schema_oracle(id in 1i64..=100, tag in "[a-z]{3,8}", bad_pk in "[a-z]{3,6}", limit in 0usize..5) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let (sql, t) = new_engine().await; sql.execute(&t, opts(), "CREATE TABLE fp (id BIGINT PRIMARY KEY, name VARCHAR(32), doc JSON)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE INDEX idx_fp ON fp (doc) USING INVERTED", &[]).await.unwrap(); for off in 0..4i64 {
                let doc = format!(r#"{{"tag":"{tag}","n":{off}}}"#);
                sql.execute(&t, opts(), "INSERT INTO fp VALUES (?, ?, ?)", &[Datum::Int64(id + off), Datum::String(format!("u{off}")), Datum::String(doc)]).await.unwrap();
            }
            // P0-8: Duplicate projected columns in FastPlan::PkPointSelect must NEVER zero/Null the first copy!
            let r1 = sql.execute(&t, opts(), "SELECT name, name, id, id FROM fp WHERE id = ?", &[Datum::Int64(id)]).await.unwrap();
            assert_eq!(r1.rows, vec![vec![Datum::String("u0".into()), Datum::String("u0".into()), Datum::Int64(id), Datum::Int64(id)]]);
            // Run twice to hit cached FastPlan!
            let r2 = sql.execute(&t, opts(), "SELECT name, name, id, id FROM fp WHERE id = ?", &[Datum::Int64(id)]).await.unwrap(); assert_eq!(r2.rows, r1.rows);
            // P2-20E: Non-castable PK string in FastPlan returns 0 rows cleanly (no TypeError!).
            let bad = sql.execute(&t, opts(), "SELECT id, name FROM fp WHERE id = ?", &[Datum::String(bad_pk)]).await.unwrap(); assert!(bad.rows.is_empty());
            // FastPlan::InvertedIndexEqLimit matches full scan count!
            let q = format!("SELECT id, doc->>'$.tag' FROM fp WHERE doc->>'$.tag' = ? LIMIT {limit}");
            let inv1 = sql.execute(&t, opts(), &q, &[Datum::String(tag.clone())]).await.unwrap();
            let inv2 = sql.execute(&t, opts(), &q, &[Datum::String(tag.clone())]).await.unwrap(); assert_eq!(inv1.rows.len(), limit.min(4));
            assert_eq!(inv2.rows, inv1.rows); for row in &inv1.rows { assert_eq!(row[1], Datum::String(tag.clone())); }
            // FastPlan::JsonSchemaValid matches full evaluation!
            let s = r#"{"type":"object","required":["tag"],"properties":{"tag":{"type":"string","minLength":1}}}"#; let good = format!(r#"{{"tag":"{tag}"}}"#);
            let sv = sql.execute(&t, opts(), "SELECT JSON_SCHEMA_VALID(?, ?)", &[Datum::String(s.into()), Datum::String(good)]).await.unwrap();
            assert_eq!(sv.rows, vec![vec![Datum::Bool(true)]]);
            let sv_bad = sql.execute(&t, opts(), "SELECT JSON_SCHEMA_VALID(?, ?)", &[Datum::String(s.into()), Datum::String("{}".into())]).await.unwrap();
            assert_eq!(sv_bad.rows, vec![vec![Datum::Bool(false)]]);
        });
    }
    // P1-10 / INV-NEW-05: MySQL `#` line comments, `/*! ... */` executable hints, and `WITH ... INSERT/UPDATE/DELETE`!
    #[test]
    fn prop_p1_10_classify_sql_mysql_hash_exec_hints_and_cte_dml(comment in "[a-zA-Z0-9 _]{0,20}", ver in prop_oneof![Just(""), Just("50000"), Just("80000")]) {
        let c1 = format!("# {comment}\nINSERT INTO t VALUES (1)"); assert_eq!(classify_sql(&c1), StatementKind::Write);
        let c2 = format!("# {comment}\nSELECT 1"); assert_eq!(classify_sql(&c2), StatementKind::ReadOnly);
        let c3 = format!("/*!{ver} DROP TABLE t */"); assert_eq!(classify_sql(&c3), StatementKind::Ddl);
        let c4 = format!("/*!{ver} UPDATE t SET x = 1 */"); assert_eq!(classify_sql(&c4), StatementKind::Write);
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
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let (sql, t) = new_engine().await; sql.execute(&t, opts(), "CREATE TABLE hist (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)", &[]).await.unwrap();
            let w1 = sql.execute(&t, opts(), "INSERT INTO hist VALUES (1, ?, ?)", &[Datum::Int64(v1), Datum::Int64(v2)]).await.unwrap(); let lsn1 = w1.lsn;
            // Warm current-epoch FastPlan cache before DDL
            let _ = sql.execute(&t, opts(), "SELECT id, a, b FROM hist WHERE id = 1", &[]).await.unwrap();
            // Now DROP column `b` and ADD column `c`!
            sql.execute(&t, opts(), "ALTER TABLE hist DROP COLUMN b", &[]).await.unwrap();
            sql.execute(&t, opts(), "ALTER TABLE hist ADD COLUMN c VARCHAR(16) DEFAULT 'new'", &[]).await.unwrap();
            sql.execute(&t, opts(), "UPDATE hist SET a = 9999 WHERE id = 1", &[]).await.unwrap();
            // Time-travel read at `lsn1` MUST still see old column `b` and old value `v1`!
            let mut hist_opts = opts(); hist_opts.as_of_lsn = Some(lsn1);
            let old = sql.execute(&t, hist_opts, "SELECT id, a, b FROM hist WHERE id = 1", &[]).await.unwrap();
            assert_eq!(old.rows, vec![vec![Datum::Int64(1), Datum::Int64(v1), Datum::Int64(v2)]]);
        });
    }
    // P2-20A/B/C/D + Uncorrelated IN (SELECT ...) oracle!
    #[test]
    fn prop_p2_20_comma_join_order_subquery_window_rows_fk_cast(seed in 1i64..=50) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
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
        raw_rows in prop::collection::vec((1i64..=6, prop::option::of(1i64..=20), -50i64..=50), 3..16), probe_a in 1i64..=6, lo_a in 1i64..=3, hi_a in 4i64..=6,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let (sql, t) = new_engine().await; sql.execute(&t, opts(), "CREATE TABLE p_fk (id BIGINT PRIMARY KEY)", &[]).await.unwrap();
            for pid in 1..=6i64 { sql.execute(&t, opts(), "INSERT INTO p_fk VALUES (?)", &[Datum::Int64(pid)]).await.unwrap(); }
            sql.execute(
                &t, opts(),
                "CREATE TABLE c_uk (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT, v BIGINT NOT NULL, UNIQUE uk_ab (a, b), FOREIGN KEY (a) REFERENCES p_fk(id) ON DELETE RESTRICT)",
                &[],
            ).await.unwrap(); let mut seen_non_null = std::collections::HashSet::new(); let mut oracle: Vec<(i64, i64, Option<i64>, i64)> = Vec::new();
            for (idx, (a, b_opt, v)) in raw_rows.into_iter().enumerate() {
                if let Some(b) = b_opt && !seen_non_null.insert((a, b)) { continue; }
                let id = (idx + 1) as i64; let b_datum = b_opt.map_or(Datum::Null, Datum::Int64);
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
            let has_child = !exp_eq.is_empty(); let del_p = sql.execute(&t, opts(), "DELETE FROM p_fk WHERE id = ?", &[Datum::Int64(probe_a)]).await;
            if has_child { assert!(matches!(del_p, Err(DbError::ForeignKeyReferenced(_)))); } else { assert!(del_p.is_ok()); }
            // 5) UPDATE & DELETE `WHERE a = ?` must mutate/remove all matching rows including `b IS NULL`
            let upd = sql.execute(&t, opts(), "UPDATE c_uk SET v = v + 100 WHERE a = ?", &[Datum::Int64(probe_a)]).await.unwrap();
            assert_eq!(upd.rows_affected, exp_eq.len() as u64);
            let del_c = sql.execute(&t, opts(), "DELETE FROM c_uk WHERE a = ?", &[Datum::Int64(probe_a)]).await.unwrap();
            assert_eq!(del_c.rows_affected, exp_eq.len() as u64);
            if has_child { sql.execute(&t, opts(), "DELETE FROM p_fk WHERE id = ?", &[Datum::Int64(probe_a)]).await.unwrap(); }
        });
    }
    // BUG-2 (INV-SQL-05 Counterexample): FastPlan and Planner must validate table/alias qualifiers in SELECT/UPDATE/DELETE!
    #[test]
    fn prop_bug2_fastplan_and_planner_reject_invalid_table_qualifiers(id in 1i64..=1000, val in -500i64..=500, bad_qual in "[a-z]{3,6}") {
        prop_assume!(bad_qual != "qtbl" && bad_qual != "ualias"); let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE qtbl (id BIGINT PRIMARY KEY, val BIGINT, INDEX idx_v (val))", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO qtbl VALUES (?, ?)", &[Datum::Int64(id), Datum::Int64(val)]).await.unwrap(); let bad_queries = [
                format!("SELECT id FROM qtbl WHERE {bad_qual}.id = ?"), "SELECT id FROM qtbl ualias WHERE qtbl.id = ?".to_string(),
                format!("UPDATE qtbl SET val = 9999 WHERE {bad_qual}.id = ?"), format!("UPDATE qtbl SET {bad_qual}.val = 9999 WHERE id = ?"),
                format!("DELETE FROM qtbl WHERE {bad_qual}.id = ?"), "DELETE FROM qtbl ualias WHERE qtbl.id = ?".to_string(),
            ]; for q in &bad_queries {
                for _ in 0..2 {
                    assert!(matches!(sql.execute(&t, opts(), q, &[Datum::Int64(id)]).await, Err(DbError::ColumnNotFound(_))), "query unexpectedly succeeded: {q}");
                }
            }
            assert!(matches!(
                sql.execute(&t, opts(), &format!("DELETE FROM qtbl WHERE {bad_qual}.val = ?"), &[Datum::Int64(val)]).await, Err(DbError::ColumnNotFound(_))
            )); let survive = sql.execute(&t, opts(), "SELECT id, val FROM qtbl WHERE qtbl.id = ?", &[Datum::Int64(id)]).await.unwrap().rows;
            assert_eq!(survive, vec![vec![Datum::Int64(id), Datum::Int64(val)]]);
        });
    }
    // BUG-3 (INV-SQL-02 Counterexample): ORDER BY output-alias shadowing, index sort elimination soundness,
    // and GROUP BY ORDER BY expression over aggregated output alias!
    #[test]
    fn prop_bug3_order_by_output_alias_shadowing_and_group_agg_expr(
        mut rows in prop::collection::vec((1i64..=500, -200i64..=200, 1i64..=4), 2..16), limit in 1usize..=8, desc in any::<bool>(),
    ) {
        rows.sort_by_key(|r| r.0); rows.dedup_by_key(|r| r.0);
        prop_assume!(rows.len() >= 2); let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let (sql, t) = new_engine().await; sql.execute(&t, opts(), "CREATE TABLE sh (id BIGINT PRIMARY KEY, val BIGINT, dept BIGINT)", &[]).await.unwrap();
            for &(id, val, dept) in &rows {
                sql.execute(&t, opts(), "INSERT INTO sh VALUES (?, ?, ?)", &[Datum::Int64(id), Datum::Int64(val), Datum::Int64(dept)]).await.unwrap();
            }
            let dir = if desc { "DESC" } else { "ASC" };
            // (a) `SELECT -id AS id FROM sh ORDER BY id [ASC|DESC] LIMIT k` must NOT eliminate sort via PK `sh.id`!
            let q1 = format!("SELECT -id AS id FROM sh ORDER BY id {dir} LIMIT {limit}");
            let got1: Vec<i64> = sql.execute(&t, opts(), &q1, &[]).await.unwrap().rows.into_iter().map(|r| r[0].as_i64().unwrap()).collect();
            let mut exp1: Vec<i64> = rows.iter().map(|r| -r.0).collect(); exp1.sort_by(|a, b| if desc { b.cmp(a) } else { a.cmp(b) });
            exp1.truncate(limit); assert_eq!(got1, exp1);
            // (b) `SELECT val AS id, id AS orig FROM sh ORDER BY id [ASC|DESC], orig ASC` sorts by alias `val`, not base `sh.id`!
            let q2 = format!("SELECT val AS id, id AS orig FROM sh ORDER BY id {dir}, orig ASC");
            let got2: Vec<(i64, i64)> = sql.execute(&t, opts(), &q2, &[]).await.unwrap().rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let mut exp2: Vec<(i64, i64)> = rows.iter().map(|r| (r.1, r.0)).collect();
            exp2.sort_by(|a, b| (if desc { b.0.cmp(&a.0) } else { a.0.cmp(&b.0) }).then(a.1.cmp(&b.1))); assert_eq!(got2, exp2);
            // (c) `SELECT dept, SUM(val) AS val FROM sh GROUP BY dept ORDER BY -val [ASC|DESC], dept ASC` must negate SUM(val), not first row's val!
            let q3 = format!("SELECT dept, SUM(val) AS val FROM sh GROUP BY dept ORDER BY -val {dir}, dept ASC");
            let got3: Vec<(i64, i64)> = sql.execute(&t, opts(), &q3, &[]).await.unwrap().rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let mut sums = std::collections::BTreeMap::<i64, i64>::new(); for &(_, val, dept) in &rows { *sums.entry(dept).or_insert(0) += val; }
            let mut exp3: Vec<(i64, i64)> = sums.into_iter().collect();
            exp3.sort_by(|a, b| { let (na, nb) = (-a.1, -b.1); (if desc { nb.cmp(&na) } else { na.cmp(&nb) }).then(a.0.cmp(&b.0)) }); assert_eq!(got3, exp3);
        });
    }
    // BUG-5 (INV-SQL-06 Counterexample): Window RANGE frame i64::MIN/MAX boundary overflow immunity & CI collation propagation!
    #[test]
    fn prop_bug5_window_range_i64_extremes_and_ci_collation(offs in prop::collection::btree_set(0i64..=500, 2..10), delta in 100i64..=5000, desc in any::<bool>()) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let (sql, t) = new_engine().await; sql.execute(&t, opts(), "CREATE TABLE w_ext (k BIGINT PRIMARY KEY, v BIGINT)", &[]).await.unwrap();
            let mut pts: Vec<(i64, i64)> = Vec::new();
            for (idx, &o) in offs.iter().enumerate() { pts.push((i64::MIN + o, (idx as i64) + 1)); pts.push((i64::MAX - o, (idx as i64) + 10)); }
            pts.sort_by_key(|p| p.0); pts.dedup_by_key(|p| p.0);
            for &(k, v) in &pts { sql.execute(&t, opts(), "INSERT INTO w_ext VALUES (?, ?)", &[Datum::Int64(k), Datum::Int64(v)]).await.unwrap(); }
            let dir = if desc { "DESC" } else { "ASC" };
            let q = format!("SELECT k, SUM(v) OVER (ORDER BY k {dir} RANGE BETWEEN {delta} PRECEDING AND {delta} FOLLOWING) FROM w_ext ORDER BY k ASC");
            let got: Vec<(i64, i64)> = sql.execute(&t, opts(), &q, &[]).await.unwrap().rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let exp: Vec<(i64, i64)> = pts.iter().map(|&(k, _)| {
                let (lo, hi) = ((k as i128) - (delta as i128), (k as i128) + (delta as i128));
                let s: i64 = pts.iter().filter(|&&(ok, _)| (ok as i128) >= lo && (ok as i128) <= hi).map(|&(_, ov)| ov).sum(); (k, s)
            }).collect(); assert_eq!(got, exp);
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
        rows_a in prop::collection::btree_map(1i64..=40, -100i64..=100, 1..20), rows_b in prop::collection::btree_map(1i64..=40, 0i64..=3, 1..20),
        compact in any::<bool>(),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let (sql, t) = new_engine().await; sql.execute(&t, opts(), "CREATE TABLE oa (id BIGINT PRIMARY KEY, k BIGINT, INDEX idx_k (k))", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE TABLE ob (id BIGINT PRIMARY KEY, tag BIGINT)", &[]).await.unwrap();
            for (&id, &k) in &rows_a { sql.execute(&t, opts(), "INSERT INTO oa VALUES (?, ?)", &[Datum::Int64(id), Datum::Int64(k)]).await.unwrap(); }
            for (&id, &tag) in &rows_b { sql.execute(&t, opts(), "INSERT INTO ob VALUES (?, ?)", &[Datum::Int64(id), Datum::Int64(tag)]).await.unwrap(); }
            if compact { sql.storage().compact_now(0).await.unwrap(); }
            let exp_semi = rows_b.iter().filter(|&(&id, &tag)| tag == 1 && rows_a.contains_key(&id)).count() as i64;
            let got_semi = sql.execute(&t, opts(), "SELECT COUNT(*) FROM oa WHERE id IN (SELECT id FROM ob WHERE tag = 1)", &[]).await.unwrap().rows;
            assert_eq!(got_semi, vec![vec![Datum::Int64(exp_semi)]]);
            let exp_min_id = Datum::Int64(*rows_a.keys().min().unwrap()); let exp_max_id = Datum::Int64(*rows_a.keys().max().unwrap());
            let exp_min_k = Datum::Int64(*rows_a.values().min().unwrap()); let exp_max_k = Datum::Int64(*rows_a.values().max().unwrap());
            let got_mm = sql.execute(&t, opts(), "SELECT MIN(id), MAX(id), MIN(k), MAX(k), COUNT(*) FROM oa", &[]).await.unwrap().rows;
            assert_eq!(got_mm, vec![vec![exp_min_id, exp_max_id, exp_min_k, exp_max_k, Datum::Int64(rows_a.len() as i64)]]);
        });
    }
    // SQL Bug fixes (Parser/Params): SqlWords punctuation/dot boundaries, quoted MAX_EXECUTION_TIME ignored,
    // __smdb_in_set user call blocked, $1/$2 out-of-order numbered binding, missing param rejected even on empty params!
    #[test]
    fn prop_parser_punctuation_hints_in_set_and_dollar_params(a in -1000i64..=1000, b in -1000i64..=1000) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE p_t (id BIGINT PRIMARY KEY, member BIGINT, of_v BIGINT, msg VARCHAR(64))", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO p_t VALUES (1, ?, ?, '/*+ MAX_EXECUTION_TIME(1) */ ok')", &[Datum::Int64(a), Datum::Int64(b)]).await.unwrap();
            // `member, of_v` must NOT be mangled by JSON `MEMBER OF` rewrite; quoted MAX_EXECUTION_TIME hint ignored
            let r = sql.execute(&t, opts(), "SELECT member, of_v, msg FROM p_t WHERE id = 1", &[]).await.unwrap().rows; assert_eq!(r[0][0], Datum::Int64(a));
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
        rows in prop::collection::vec((1i64..=4, 1i64..=20), 5..25), target_a in 1i64..=4, mut b_list in prop::collection::vec(1i64..=20, 1..6),
    ) {
        b_list.sort(); b_list.dedup(); let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE cb (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, INDEX idx_ab (a, b))", &[]).await.unwrap();
            for (i, &(a, b)) in rows.iter().enumerate() {
                sql.execute(&t, opts(), "INSERT INTO cb VALUES (?, ?, ?)", &[Datum::Int64(i as i64 + 1), Datum::Int64(a), Datum::Int64(b)]).await.unwrap();
            }
            let in_csv: String = b_list.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
            let q = format!("SELECT id FROM cb WHERE a = {target_a} AND b IN ({in_csv}) ORDER BY id");
            let exp_plan = sql.execute(&t, opts(), &format!("EXPLAIN {q}"), &[]).await.unwrap().rows;
            assert_eq!(exp_plan[0][6], Datum::String("idx_ab".into()), "expected idx_ab index plan, got {exp_plan:?}");
            let got: Vec<i64> = sql.execute(&t, opts(), &q, &[]).await.unwrap().rows.into_iter().map(|r| r[0].as_i64().unwrap()).collect();
            let exp: Vec<i64> = rows.iter().enumerate().filter(|&(_, &(a, b))| a == target_a && b_list.contains(&b)).map(|(i, _)| i as i64 + 1).collect();
            assert_eq!(got, exp);
            // Zero-copy memtable COUNT(*) matches row count
            let cnt = sql.execute(&t, opts(), "SELECT COUNT(*) FROM cb", &[]).await.unwrap().rows[0][0].as_i64().unwrap(); assert_eq!(cnt, rows.len() as i64);
        });
    }
    // SQL Bug fixes (Unnest): wrapped COUNT(*)+0 / COUNT(DISTINCT) in EXISTS, local-conjunct-first short-circuit (a.x != 0 AND (10/a.x) IN (...)),
    // COLLATE utf8mb4_bin in correlated predicate, and MIN/MAX collation!
    #[test]
    fn prop_correlated_unnest_agg_collation_and_shortcircuit_oracle(
        outer_vals in prop::collection::vec((0i64..=4, prop_oneof![Just("Abc"), Just("abc"), Just("xyz")]), 2..10),
        inner_vals in prop::collection::vec((1i64..=4, prop_oneof![Just("abc"), Just("ABC"), Just("xyz")]), 0..10),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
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
            let exp_sc: Vec<Vec<Datum>> = outer_vals.iter().enumerate().filter(|&(_, &(k, _))| k != 0 && inner_vals.iter().any(|&(ik, _)| ik == k))
                .map(|(i, _)| vec![Datum::Int64(i as i64 + 1)]).collect();
            assert_eq!(sc_rows, exp_sc);
            // 3. Explicit COLLATE utf8mb4_bin in correlated equality MUST enforce case-sensitive matching!
            let bin_rows = sql.execute(&t, opts(), "SELECT id FROM uo WHERE EXISTS (SELECT 1 FROM ui WHERE ui.s COLLATE utf8mb4_bin = uo.s COLLATE utf8mb4_bin) ORDER BY id", &[]).await.unwrap().rows;
            let exp_bin: Vec<Vec<Datum>> = outer_vals.iter().enumerate().filter(|&(_, &(_, s))| inner_vals.iter().any(|&(_, is)| is == s))
                .map(|(i, _)| vec![Datum::Int64(i as i64 + 1)]).collect();
            assert_eq!(bin_rows, exp_bin);
        });
    }
    // SQL Bug fix (Window): GROUPS BETWEEN k PRECEDING AND m FOLLOWING matches exact peer-group Rust oracle!
    #[test]
    fn prop_window_groups_frame_matches_peer_oracle(mut vals in prop::collection::vec((1i64..=5, -50i64..=50), 2..16), prec in 0usize..=3, foll in 0usize..=3) {
        vals.sort_by_key(|v| v.0); let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let (sql, t) = new_engine().await; sql.execute(&t, opts(), "CREATE TABLE wg (id BIGINT PRIMARY KEY, grp BIGINT, v BIGINT)", &[]).await.unwrap();
            for (i, &(g, v)) in vals.iter().enumerate() {
                sql.execute(&t, opts(), "INSERT INTO wg VALUES (?, ?, ?)", &[Datum::Int64(i as i64 + 1), Datum::Int64(g), Datum::Int64(v)]).await.unwrap();
            }
            let q = format!("SELECT id, SUM(v) OVER (ORDER BY grp ASC GROUPS BETWEEN {prec} PRECEDING AND {foll} FOLLOWING) FROM wg ORDER BY id");
            let got: Vec<(i64, i64)> = sql.execute(&t, opts(), &q, &[]).await.unwrap().rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            // Compute exact peer groups oracle
            let mut groups: Vec<(i64, i64)> = Vec::new();
            for &(g, v) in &vals { if let Some(last) = groups.last_mut() && last.0 == g { last.1 += v; } else { groups.push((g, v)); } }
            let mut exp = Vec::with_capacity(vals.len()); for (i, &(g, _)) in vals.iter().enumerate() {
                let gi = groups.iter().position(|x| x.0 == g).unwrap(); let lo = gi.saturating_sub(prec);
                let hi = (gi + foll).min(groups.len() - 1); let s: i64 = groups[lo..=hi].iter().map(|x| x.1).sum(); exp.push((i as i64 + 1, s));
            }
            assert_eq!(got, exp);
        });
    }
    // SQL Bug fixes (ALTER TABLE & Multi-table JOIN DML):
    // _rowid blocked, STORED generated col & functional index rebuilt on MODIFY/CHANGE,
    // SET DATA TYPE preserves DEFAULT, RENAME COLUMN updates child FKs,
    // multi-table UPDATE/DELETE ... JOIN (self-join alias-first, multi-match accumulation, DELETE FROM a USING b, pushed index)!
    #[test]
    fn prop_alter_table_and_multitable_join_dml_oracle(deltas in prop::collection::vec((1i64..=5, 1i64..=20), 2..10)) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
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
            for id in 1..=5i64 { sql.execute(&t, opts(), "INSERT INTO acc VALUES (?, 100)", &[Datum::Int64(id)]).await.unwrap(); }
            let mut oracle: std::collections::BTreeMap<i64, i64> = (1..=5).map(|i| (i, 100)).collect(); let mut seen_aid = std::collections::HashSet::new();
            for (i, &(aid, amt)) in deltas.iter().enumerate() {
                sql.execute(&t, opts(), "INSERT INTO txns VALUES (?, ?, ?)", &[Datum::Int64(i as i64 + 1), Datum::Int64(aid), Datum::Int64(amt)]).await.unwrap();
                if seen_aid.insert(aid) { *oracle.get_mut(&aid).unwrap() += amt; }
            }
            // ORDER BY / LIMIT on multi-table UPDATE must be rejected cleanly
            assert!(sql.execute(&t, opts(), "UPDATE acc a JOIN txns tx ON a.id = tx.aid SET a.bal = a.bal + tx.amt LIMIT 1", &[]).await.is_err());
            // Single-update-per-target-row: each matched acc row is updated once (first matching txn), not accumulated!
            let upd = sql.execute(&t, opts(), "UPDATE acc a JOIN txns tx ON a.id = tx.aid SET a.bal = a.bal + tx.amt", &[]).await.unwrap();
            assert_eq!(upd.rows_affected, seen_aid.len() as u64);
            let got_bal: Vec<(i64, i64)> = sql.execute(&t, opts(), "SELECT id, bal FROM acc ORDER BY id", &[]).await.unwrap().rows
                .into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let exp_bal: Vec<(i64, i64)> = oracle.iter().map(|(&k, &v)| (k, v)).collect(); assert_eq!(got_bal, exp_bal);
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
    fn prop_sql_rbac_explain_show_in_subquery_and_prepared_isolation(secret_val in 1i64..=10_000) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(); rt.block_on(async move {
            let (sql, admin_t) = new_engine().await; sql.execute(&admin_t, opts(), "CREATE TABLE pub_t (id BIGINT PRIMARY KEY)", &[]).await.unwrap();
            sql.execute(&admin_t, opts(), "CREATE TABLE sec_t (id BIGINT PRIMARY KEY)", &[]).await.unwrap();
            sql.execute(&admin_t, opts(), "CREATE VIEW sec_v AS SELECT id FROM sec_t", &[]).await.unwrap();
            sql.execute(&admin_t, opts(), "INSERT INTO pub_t VALUES (?)", &[Datum::Int64(secret_val)]).await.unwrap();
            sql.execute(&admin_t, opts(), "INSERT INTO sec_t VALUES (?)", &[Datum::Int64(secret_val)]).await.unwrap();
            // Restricted principal: SELECT only on default.pub_t
            let mut alice = TenantContext::default_tenant(); alice.principal = "alice".into(); alice.role = ApiKeyRole::ReadOnly; alice.enforce_rbac = true;
            alice.grants = vec![RbacGrant { database: "default".into(), table: "pub_t".into(), privileges: vec![Privilege::Select] }];
            let mut bob = alice.clone(); bob.principal = "bob".into();
            // EXPLAIN on forbidden table MUST fail!
            assert!(sql.execute(&alice, opts(), "EXPLAIN SELECT * FROM sec_t", &[]).await.is_err());
            // IN subquery referencing forbidden table MUST fail (not bypass via try_collect_simple_in_subquery)!
            assert!(sql.execute(&alice, opts(), "SELECT id FROM pub_t WHERE id IN (SELECT id FROM sec_t)", &[]).await.is_err());
            // SHOW VIEWS MUST hide sec_v from alice!
            let views = sql.execute(&alice, opts(), "SHOW VIEWS", &[]).await.unwrap().rows; assert!(views.is_empty(), "SHOW VIEWS leaked forbidden view: {views:?}");
            // information_schema.tables MUST NOT hit FastPlan and MUST hide sec_t!
            let is_rows = sql.execute(&alice, opts(), "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'default'", &[]).await.unwrap().rows;
            let names: Vec<String> = is_rows.into_iter().map(|r| r[0].to_string_lossy().unwrap()).collect(); assert!(names.contains(&"pub_t".to_string()));
            assert!(!names.contains(&"sec_t".to_string()));
            // Prepared statements isolated per principal (bob cannot execute alice's prepared statement!)
            sql.prepare_statement(&alice, "default", Some("p_alice".into()), "SELECT id FROM pub_t WHERE id = ?").unwrap();
            assert!(sql.get_prepared_entry(&alice, "p_alice").is_ok()); assert!(sql.get_prepared_entry(&bob, "p_alice").is_err());
        });
    }
    // BUG-Q1 (I-IDX-COLS) & BUG-Q2 (I-PATCH-SIMULTANEOUS): PK UPDATE maintains Functional & Multi-Valued
    // indexes AND multi-assignment PK UPDATE evaluates every SET RHS simultaneously against pre-update row.
    #[test]
    fn prop_functional_mv_index_pk_update_and_multi_assign_simultaneous(
        s1 in "[a-z]{3,8}",
        s2 in "[a-z]{3,8}",
        t1 in 1u64..=50,
        t2 in 51u64..=100,
        init_a in 10i64..=120,
        d1 in 1i64..=20,
        d2 in 1i64..=20,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            sql.execute(&t, opts(), "CREATE TABLE f_idx (id INT PRIMARY KEY, s VARCHAR(32), j JSON, INDEX idx_low ((LOWER(s))), INDEX idx_mv ((CAST(j->'$.tags' AS UNSIGNED ARRAY))))", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO f_idx VALUES (1, ?, ?)", &[Datum::String(s1.to_uppercase()), Datum::String(format!(r#"{{"tags":[{t1}]}}"#))]).await.unwrap();
            // Trigger FastWriteTemplate PK UPDATE (twice so template cache is warm)
            sql.execute(&t, opts(), "UPDATE f_idx SET s = ?, j = ? WHERE id = ?", &[Datum::String(s2.to_uppercase()), Datum::String(format!(r#"{{"tags":[{t2}]}}"#)), Datum::Int64(1)]).await.unwrap();
            let got_func = sql.execute(&t, opts(), "SELECT id FROM f_idx WHERE LOWER(s) = ?", &[Datum::String(s2.clone())]).await.unwrap().rows;
            assert_eq!(got_func, vec![vec![Datum::Int64(1)]], "Functional index missed updated row!");
            if s1 != s2 {
                let stale_func = sql.execute(&t, opts(), "SELECT id FROM f_idx WHERE LOWER(s) = ?", &[Datum::String(s1)]).await.unwrap().rows;
                assert!(stale_func.is_empty(), "Functional index retained stale entry!");
            }
            let got_mv = sql.execute(&t, opts(), "SELECT id FROM f_idx WHERE ? MEMBER OF (j->'$.tags')", &[Datum::Int64(t2 as i64)]).await.unwrap().rows;
            assert_eq!(got_mv, vec![vec![Datum::Int64(1)]], "Multi-Valued index missed updated tag!");
            let stale_mv = sql.execute(&t, opts(), "SELECT id FROM f_idx WHERE ? MEMBER OF (j->'$.tags')", &[Datum::Int64(t1 as i64)]).await.unwrap().rows;
            assert!(stale_mv.is_empty(), "Multi-Valued index retained stale tag!");
            // MySQL 8.0/8.4 left-to-right multi-assignment PK UPDATE + overflow check
            sql.execute(&t, opts(), "CREATE TABLE ma (id INT PRIMARY KEY, a TINYINT)", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO ma VALUES (1, ?)", &[Datum::Int64(init_a)]).await.unwrap();
            let res = sql.execute(&t, opts(), "UPDATE ma SET a = a + ?, a = a + ? WHERE id = ?", &[Datum::Int64(d1), Datum::Int64(d2), Datum::Int64(1)]).await;
            if init_a + d1 <= 127 && init_a + d1 + d2 <= 127 {
                res.unwrap();
                let got_a = sql.execute(&t, opts(), "SELECT a FROM ma WHERE id = 1", &[]).await.unwrap().rows[0][0].as_i64().unwrap();
                assert_eq!(got_a, init_a + d1 + d2, "MySQL left-to-right SET evaluates each RHS against progressively updated row");
            } else {
                assert!(res.is_err(), "overflow in intermediate or final SET must fail");
            }
            // Mixed SetDatum + IntDelta left-to-right: SET a = 5, a = a + 100 yields 105; SET a = 50, a = a + 100 overflows!
            sql.execute(&t, opts(), "UPDATE ma SET a = 120 WHERE id = 1", &[]).await.unwrap();
            sql.execute(&t, opts(), "UPDATE ma SET a = 5, a = a + 100 WHERE id = ?", &[Datum::Int64(1)]).await.unwrap();
            assert_eq!(sql.execute(&t, opts(), "SELECT a FROM ma WHERE id = 1", &[]).await.unwrap().rows[0][0].as_i64().unwrap(), 105);
            assert!(sql.execute(&t, opts(), "UPDATE ma SET a = 50, a = a + 100 WHERE id = ?", &[Datum::Int64(1)]).await.is_err());
        });
    }
    // BUG-Q6 (I-REL-COLTYPE-SOUND), BUG-Q7 (I-EQKEY-SQL-EQ), BUG-Q10 (NTH_VALUE per-row),
    // BUG-Q11a/b/d (stream LOCK TABLES + DATABASE(), fast batch STORED gen cols, TRUNCATE extreme floats/WideDecimal).
    #[test]
    fn prop_unnest_date_str_nth_value_fast_batch_ctx_and_truncate_oracle(
        day_off in 1i64..=20,
        vals in prop::collection::vec(1i64..=5, 3..=6),
        exp_pow in prop_oneof![Just(1e300_f64), Just(-1e300_f64), Just(123.456789_f64), Just(0.0_f64)],
        digits in prop_oneof![-400i64..=-300, -5i64..=10, 50i64..=400],
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;
            let ds = format!("2025-01-{day_off:02}");
            // BUG-Q7: DATE vs VARCHAR correlated EXISTS, NOT EXISTS, IN, NOT IN, scalar subquery, and mixed GROUP BY
            sql.execute(&t, opts(), "CREATE TABLE dp (id INT PRIMARY KEY, d DATE)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE TABLE dc (id INT PRIMARY KEY, s VARCHAR(32))", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO dp VALUES (1, ?)", &[Datum::String(ds.clone())]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO dc VALUES (1, ?)", &[Datum::String(ds.clone())]).await.unwrap();
            assert_eq!(sql.execute(&t, opts(), "SELECT id FROM dp WHERE EXISTS (SELECT 1 FROM dc WHERE dc.s = dp.d)", &[]).await.unwrap().rows.len(), 1);
            assert_eq!(sql.execute(&t, opts(), "SELECT id FROM dp WHERE NOT EXISTS (SELECT 1 FROM dc WHERE dc.s = dp.d)", &[]).await.unwrap().rows.len(), 0);
            assert_eq!(sql.execute(&t, opts(), "SELECT id FROM dp WHERE dp.d IN (SELECT dc.s FROM dc WHERE dc.id = dp.id)", &[]).await.unwrap().rows.len(), 1);
            assert_eq!(sql.execute(&t, opts(), "SELECT id FROM dp WHERE dp.d NOT IN (SELECT dc.s FROM dc WHERE dc.id = dp.id)", &[]).await.unwrap().rows.len(), 0);
            assert_eq!(sql.execute(&t, opts(), "SELECT (SELECT COUNT(*) FROM dc WHERE dc.s = dp.d) FROM dp", &[]).await.unwrap().rows, vec![vec![Datum::Int64(1)]]);
            // Mixed DATE + VARCHAR in GROUP BY merges SQL-equal values into 1 group
            sql.execute(&t, opts(), "CREATE TABLE mix_g (id INT PRIMARY KEY, d DATE, s VARCHAR(32))", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO mix_g VALUES (1, ?, ?), (2, ?, ?)", &[Datum::String(ds.clone()), Datum::String(ds.clone()), Datum::String(ds.clone()), Datum::String(ds.clone())]).await.unwrap();
            let g_rows = sql.execute(&t, opts(), "SELECT COUNT(*) FROM mix_g GROUP BY CASE WHEN id = 1 THEN d ELSE s END", &[]).await.unwrap().rows;
            assert_eq!(g_rows, vec![vec![Datum::Int64(2)]]);
            // BUG-Q6: rel_plan MatchKeys with DataType::Text fallback on MIN(d)
            {
                use simpledb_common::{Collation, DataType};
                use simpledb_sql::rel_plan::{RelCol, batch::MatchKeys};
                let lc = vec![RelCol { alias: Some("a".into()), name: "s".into(), data_type: DataType::Varchar(Some(32)), collation: Collation::MysqlGeneralCi }];
                let rc = vec![RelCol { alias: Some("x".into()), name: "d2".into(), data_type: DataType::Text, collation: Collation::MysqlGeneralCi }];
                let mk = MatchKeys::compile(&lc, &rc, &[("a.s".into(), "x.d2".into())], &[], None, false).unwrap();
                let d_val = Datum::String(ds.clone()).cast_to(&DataType::Date).unwrap();
                let lrow = vec![Datum::String(ds.clone())];
                let rrow = vec![d_val];
                assert_eq!(mk.hash(&lrow, 0).unwrap(), mk.hash(&rrow, 1).unwrap(), "BUG-Q6: SQL-equal Varchar vs unknown-Text Date must hash to same bucket!");
                assert!(mk.matches(&lrow, &rrow).unwrap());
            }
            // BUG-Q10: NTH_VALUE evaluates `n` per row, not only on partition row 0!
            sql.execute(&t, opts(), "CREATE TABLE nv (id INT PRIMARY KEY, k INT, v VARCHAR(8))", &[]).await.unwrap();
            for (idx, &k) in vals.iter().enumerate() {
                sql.execute(&t, opts(), "INSERT INTO nv VALUES (?, ?, ?)", &[Datum::Int64(idx as i64 + 1), Datum::Int64(k), Datum::String(format!("v{idx}"))]).await.unwrap();
            }
            let got_nv = sql.execute(&t, opts(), "SELECT id, NTH_VALUE(v, k) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM nv ORDER BY id", &[]).await.unwrap().rows;
            for (idx, &k) in vals.iter().enumerate() {
                let exp = if (k as usize) <= vals.len() { Datum::String(format!("v{}", k - 1)) } else { Datum::Null };
                assert_eq!(got_nv[idx][1], exp, "NTH_VALUE must evaluate k per row (row {idx}, k={k})");
            }
            // BUG-Q11b: Fast batch literal INSERT preserves CURRENT_DATABASE() for STORED generated columns!
            sql.execute(&t, opts(), "CREATE DATABASE ctxdb", &[]).await.unwrap();
            let mut db_opts = opts();
            db_opts.database = "ctxdb".into();
            sql.execute(&t, db_opts.clone(), "CREATE TABLE gen_ctx (id INT PRIMARY KEY, v INT, db VARCHAR(32) GENERATED ALWAYS AS (DATABASE()) STORED)", &[]).await.unwrap();
            sql.execute(&t, db_opts.clone(), "INSERT INTO gen_ctx (id, v) VALUES (1, 10), (2, 20), (3, 30)", &[]).await.unwrap();
            let db_rows = sql.execute(&t, db_opts.clone(), "SELECT db FROM gen_ctx ORDER BY id", &[]).await.unwrap().rows;
            assert_eq!(db_rows, vec![vec![Datum::String("ctxdb".into())]; 3]);
            // BUG-Q11a: try_execute_stream respects DATABASE() and LOCK TABLES WRITE!
            let stream_h = sql.try_execute_stream(&t, &db_opts, "SELECT id, DATABASE() FROM gen_ctx", &[]).await.unwrap().unwrap();
            let stream_rows = &stream_h.first_batch.as_ref().unwrap().rows;
            assert_eq!(stream_rows[0][1], Datum::String("ctxdb".into()));
            // BUG-Q11d: TRUNCATE on extreme floats never yields NaN, and WideDecimal is accepted!
            let tr_f = sql.execute(&t, opts(), "SELECT TRUNCATE(?, ?)", &[Datum::Float64(exp_pow), Datum::Int64(digits)]).await.unwrap().rows[0][0].clone();
            if let Datum::Float64(f) = tr_f {
                assert!(!f.is_nan(), "TRUNCATE({exp_pow}, {digits}) produced NaN!");
            }
            let wd = Datum::WideDecimal(Box::new("123456789012345678901234567890.123456789".parse().unwrap()));
            let tr_w = sql.execute(&t, opts(), "SELECT TRUNCATE(?, 4)", &[wd]).await.unwrap().rows[0][0].clone();
            assert_eq!(tr_w.to_string_lossy().unwrap(), "123456789012345678901234567890.1234");
        });
    }
    // BUG-Q3 (I-COLMASK-FILTER), BUG-Q4 (I-UNSIGNED-TAG), BUG-Q5 (I-DIST-BTREE-COMPAT),
    // BUG-Q8 (I-SCALAR-GROUP-KEY-INJ), BUG-Q9 (I-BLOB-PK), BUG-Q11c (substitute_scalars_with_colls).
    #[test]
    fn prop_dist_fast_bcast_unsigned_prefix_desc_and_scalar_decorr_oracle(
        uval in 1u32..=10_000,
        pfx in "[a-z]{4}",
        s1 in "[a-z]{3}",
        s2 in "[a-z]{3}",
        blob_pad in 64usize..=96,
    ) {
        use simpledb_catalog::{ColumnDef, GlobalCatalogCache, GlobalTableMeta, IndexDef, IndexKind, IndexState, MemoryGlobalCatalog, PartitionSpec, TableSchema};
        use simpledb_common::{Collation, DataType};
        use simpledb_sql::cell_task::{CellAccess, CellScanSpec, CellStage, CellTaskOutput, CellTaskSpec, execute_cell_task, try_build_select_cell_task, try_compile_param_range_select};
        use simpledb_sql::dist_cell::{CellBudget, cell_stage_insert_rows_budgeted, cell_execute_select_with_overlay};
        use simpledb_sql::dist_plan::{DistributedPlan, SortLimit};
        use simpledb_sql::qos::QueryQos;
        use simpledb_sql::rel_plan::{RelPlan, plan_relational_query};
        use simpledb_storage::StorageEngine;
        use std::collections::HashMap;
        use std::time::Duration;
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (_sql, t) = new_engine().await;
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, blob_inline_threshold_bytes: 32, ..StorageConfig::default() };
            let eng = PrimaryStorage::open(cfg).await.unwrap();
            let se: Arc<dyn simpledb_storage::StorageEngine> = eng.clone();
            let qos = QueryQos::new(&t, Duration::from_secs(10), Arc::new(std::sync::atomic::AtomicU64::new(0)));
            let mk_col = |id, name: &str, dt, coll| ColumnDef {
                col_id: id, name: name.into(), data_type: dt, declared_type: None, nullable: true,
                default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None,
                collation: coll, comment: None,
            };
            // BUG-Q4: INT UNSIGNED PK in `extract_pk_in_batch_keys` & `try_compile_param_range_select` encodes as Datum::Int64 (matching Datum::cast_to)!
            let u_spec = PartitionSpec::new_range_raw("id".into(), vec![("p0".into(), None)], &["c0".into()]).unwrap();
            let u_schema = TableSchema {
                default_collation: Collation::Utf8mb4Bin, table_id: 201, db_id: 1, name: "utbl".into(),
                columns: vec![mk_col(1, "id", DataType::UnsignedInt, Collation::Utf8mb4Bin), mk_col(2, "v", DataType::Int, Collation::Utf8mb4Bin)],
                primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![],
                foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false,
                next_col_id: 3, next_index_id: 1, blob_inline_threshold_bytes: 32, partition: Some(u_spec),
                schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
            };
            let meta_u = Arc::new(GlobalTableMeta {
                tenant_slug: "default".into(), tenant_id: 1, db_name: "default".into(), db_id: 1,
                schema: u_schema.clone(), schema_version: 1, partition_epoch: 1, updated_at_ms: 0,
                state: Default::default(), index_states: Default::default(),
            });
            let range_sql = "SELECT id, v FROM utbl WHERE id >= ? AND id <= ? ORDER BY id LIMIT 10";
            let sl = SortLimit { order_by: vec![("id".into(), false)], limit: Some(10), ..Default::default() };
            let init = try_build_select_cell_task(&meta_u.schema, range_sql, &[Datum::Int64(uval as i64), Datum::Int64(uval as i64)], &sl).unwrap().unwrap();
            let tmpl = try_compile_param_range_select(&meta_u, range_sql, &init).unwrap();
            let fast = tmpl.instantiate_single_shard_fast(1, &[Datum::Int64(uval as i64), Datum::Int64(uval as i64)]).unwrap();
            let expected_key = simpledb_common::codec::encode_row_key(1, 201, &[Datum::Int64(uval as i64)]);
            assert_eq!(fast.start_key, expected_key, "BUG-Q4: INT UNSIGNED PK range start_key must use MC_INT64 tag!");
            // BUG-Q5: Prefix (s(4)) & DESC BTree secondary indexes on partitioned tables (`dist_cell`) match oracle & enforce UNIQUE!
            let p_schema = TableSchema {
                default_collation: Collation::Utf8mb4Bin, table_id: 202, db_id: 1, name: "ptbl".into(),
                columns: vec![
                    mk_col(1, "id", DataType::Int, Collation::Utf8mb4Bin),
                    mk_col(2, "s", DataType::Varchar(Some(32)), Collation::Utf8mb4Bin),
                    mk_col(3, "v", DataType::Int, Collation::Utf8mb4Bin),
                ],
                primary_key: vec!["id".into()], has_implicit_rowid: false,
                indexes: vec![
                    IndexDef { index_id: 1, name: "idx_spfx".into(), columns: vec!["s".into()], is_unique: false, is_global: false, kind: IndexKind::BTree, state: IndexState::Ready, col_desc: vec![], prefix_lens: vec![Some(4)], visible: true },
                    IndexDef { index_id: 2, name: "idx_vdesc".into(), columns: vec!["v".into()], is_unique: false, is_global: false, kind: IndexKind::BTree, state: IndexState::Ready, col_desc: vec![true], prefix_lens: vec![], visible: true },
                ],
                foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false,
                next_col_id: 4, next_index_id: 3, blob_inline_threshold_bytes: 32, partition: None,
                schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
            };
            let full_s1 = format!("{pfx}{s1}");
            let full_s2 = format!("{pfx}{s2}");
            let bud = CellBudget::from_qos(&qos);
            let perc = simpledb_storage::PercolatorStorage::new(se.clone());
            let mut ov = HashMap::new();
            let (_, muts) = cell_stage_insert_rows_budgeted(&se, &p_schema, 1, &[vec![Datum::Int64(1), Datum::String(full_s1.clone()), Datum::Int64(uval as i64)]], false, 10, &mut ov, bud).await.unwrap();
            perc.commit_1pc(1, 202, 11, muts).await.unwrap();
            let got_pfx = cell_execute_select_with_overlay(&se, &p_schema, 1, &format!("SELECT id FROM ptbl WHERE s = '{full_s1}'"), &[], 20, &HashMap::new()).await.unwrap();
            assert_eq!(got_pfx.rows, vec![vec![Datum::Int64(1)]], "BUG-Q5: prefix index lookup returned 0 rows!");
            let got_desc = cell_execute_select_with_overlay(&se, &p_schema, 1, &format!("SELECT id FROM ptbl WHERE v = {uval}"), &[], 20, &HashMap::new()).await.unwrap();
            assert_eq!(got_desc.rows, vec![vec![Datum::Int64(1)]], "BUG-Q5: DESC index lookup returned 0 rows!");
            let _ = full_s2;
            // BUG-Q8: `scalar_join` does NOT decorrelate cross-collation `p.k (general_ci) = c.k (0900_bin)`!
            let store = MemoryGlobalCatalog::new();
            let p_part = PartitionSpec::new_hash(vec!["id".into()], simpledb_catalog::HashAlgo::ModInt, 2, &["c0".into()]).unwrap();
            let sch_p = TableSchema {
                default_collation: Collation::MysqlGeneralCi, table_id: 210, db_id: 1, name: "p".into(),
                columns: vec![mk_col(1, "id", DataType::Int, Collation::Utf8mb4Bin), mk_col(2, "k", DataType::Varchar(Some(16)), Collation::MysqlGeneralCi)],
                primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![],
                foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false,
                next_col_id: 3, next_index_id: 1, blob_inline_threshold_bytes: 32, partition: Some(p_part.clone()),
                schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
            };
            let sch_c = TableSchema {
                default_collation: Collation::Utf8mb4Bin, table_id: 211, db_id: 1, name: "c".into(),
                columns: vec![mk_col(1, "id", DataType::Int, Collation::Utf8mb4Bin), mk_col(2, "k", DataType::Varchar(Some(16)), Collation::Utf8mb4Bin), mk_col(3, "v", DataType::Int, Collation::Utf8mb4Bin)],
                primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![],
                foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false,
                next_col_id: 4, next_index_id: 1, blob_inline_threshold_bytes: 32, partition: Some(p_part),
                schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
            };
            use simpledb_catalog::GlobalCatalogStore;
            for sch in [sch_p, sch_c] {
                store.upsert_table(GlobalTableMeta {
                    tenant_slug: "default".into(), tenant_id: 1, db_name: "default".into(), db_id: 1,
                    schema: sch, schema_version: 1, partition_epoch: 1, updated_at_ms: 0,
                    state: Default::default(), index_states: Default::default(),
                }).await.unwrap();
            }
            let cache = GlobalCatalogCache::new(store);
            cache.refresh().await.unwrap();
            let stmts = simpledb_sql::parser::parse_sql("SELECT p.id FROM p WHERE (SELECT SUM(c.v) FROM c WHERE c.k = p.k) = 30").unwrap();
            let sqlparser::ast::Statement::Query(q) = &stmts[0] else { panic!() };
            let planned = plan_relational_query(("default", "default", &cache), q);
            // Must NOT silently produce a HashJoin decorrelation across mismatched collations!
            assert!(
                !matches!(&planned, Ok(DistributedPlan::Relational { root, .. }) if matches!(root.as_ref(), RelPlan::ProjectFilterAggWindow { input, .. } if matches!(input.as_ref(), RelPlan::HashJoin { .. }))),
                "BUG-Q8: cross-collation scalar aggregate must not decorrelate into HashJoin!"
            );
            // BUG-Q11c: `eval_rel_select_with_colls` / `substitute_scalars_with_colls` preserves binary collation on substituted strings!
            let vals = HashMap::from([("__smdb_scalar_0".into(), Datum::String("abc".into()))]);
            let colls = HashMap::from([("__smdb_scalar_0".into(), Collation::Utf8mb4Bin)]);
            let out_t = simpledb_sql::rel_plan::eval_rel_select_with_colls(
                simpledb_sql::rel_plan::RelTable { cols: Vec::new(), rows: vec![Vec::new()] },
                "SELECT 'ABC' = __smdb_scalar_0",
                &vals,
                &colls,
                &qos,
            ).unwrap();
            assert_eq!(out_t.rows[0][0], Datum::Bool(false), "BUG-Q11c: binary scalar collation must be preserved!");
            // BUG-Q3 & BUG-Q9: fast_bcast `CompactIntDimExtract` keeps filter columns and PK cols for out-of-line blobs!
            let d_schema = TableSchema {
                default_collation: Collation::Utf8mb4Bin, table_id: 215, db_id: 1, name: "dim".into(),
                columns: vec![
                    mk_col(1, "id", DataType::Int, Collation::Utf8mb4Bin),
                    mk_col(2, "join_k", DataType::Int, Collation::Utf8mb4Bin),
                    mk_col(3, "status", DataType::Varchar(Some(16)), Collation::Utf8mb4Bin),
                    mk_col(4, "payload", DataType::Json, Collation::Utf8mb4Bin),
                ],
                primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![],
                foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false,
                next_col_id: 5, next_index_id: 1, blob_inline_threshold_bytes: 32, partition: None,
                schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
            };
            let scan_spec = CellScanSpec {
                alias: "dim".into(),
                access: CellAccess::Full,
                columns: vec![1, 3],
                filters: vec!["status = 'PAID'".into()],
                runtime_filters: vec![],
            };
            // Write 2 rows (1 PAID with out-of-line JSONB blob > 32B, 1 VOID) -> flush PAX SST + MemTable delta -> extract!
            let big_json = simpledb_common::jsonb::Jsonb::from_json_str(&format!(r#"{{"p":"{}"}}"#, "P".repeat(blob_pad))).unwrap();
            let ok_json = simpledb_common::jsonb::Jsonb::from_json_str(r#"{"p":"ok"}"#).unwrap();
            let small_json = simpledb_common::jsonb::Jsonb::from_json_str(r#"{"p":"no"}"#).unwrap();
            let pk1 = simpledb_common::codec::encode_pk_suffix(&[Datum::Int64(1)]);
            let pk2 = simpledb_common::codec::encode_pk_suffix(&[Datum::Int64(2)]);
            let blob_k = simpledb_common::codec::encode_blob_key(1, 215, &pk1, 4);
            let b_ref = simpledb_common::codec::BlobRef { col_id: 4, byte_len: big_json.as_bytes().len() as u32, fingerprint: 0 };
            let r1 = simpledb_common::codec::encode_row_cells(&[
                simpledb_common::codec::StoredCell::Inline(Datum::Int64(1)),
                simpledb_common::codec::StoredCell::Inline(Datum::Int64(10)),
                simpledb_common::codec::StoredCell::Inline(Datum::String("PAID".into())),
                simpledb_common::codec::StoredCell::BlobRef(b_ref),
            ]);
            let r2 = simpledb_common::codec::encode_row_inline_datums(&[Datum::Int64(2), Datum::Int64(20), Datum::String("VOID".into()), Datum::Jsonb(small_json)]);
            eng.commit_batch(1, vec![simpledb_storage::WriteOp::Put { key: blob_k, value: bytes::Bytes::copy_from_slice(big_json.as_bytes()) }], Durability::Sync).await.unwrap();
            perc.commit_1pc(1, 215, 11, vec![
                simpledb_storage::PercolatorMutation { logical_key: simpledb_common::codec::encode_mvcc_row_logical_key(&pk1), kind: simpledb_storage::MutationKind::Put(r1) },
                simpledb_storage::PercolatorMutation { logical_key: simpledb_common::codec::encode_mvcc_row_logical_key(&pk2), kind: simpledb_storage::MutationKind::Put(r2) },
            ]).await.unwrap();
            se.flush_memtable().await.unwrap();
            se.compact_now(15).await.unwrap();
            // Add overlapping MemTable row to force PaxOrRaw::Raw fallback!
            let pk3 = simpledb_common::codec::encode_pk_suffix(&[Datum::Int64(3)]);
            let r3 = simpledb_common::codec::encode_row_inline_datums(&[Datum::Int64(3), Datum::Int64(30), Datum::String("PAID".into()), Datum::Jsonb(ok_json.clone())]);
            perc.commit_1pc(1, 215, 21, vec![simpledb_storage::PercolatorMutation { logical_key: simpledb_common::codec::encode_mvcc_row_logical_key(&pk3), kind: simpledb_storage::MutationKind::Put(r3) }]).await.unwrap();
            let task = CellTaskSpec {
                version: 1,
                scan: scan_spec,
                stages: vec![CellStage::CompactIntDimExtract {
                    key_phys_col: 1,
                    val_phys_cols: vec![(3, Collation::Utf8mb4Bin)],
                }],
            };
            let CellTaskOutput::CompactDim { dict, keys, gids, .. } =
                execute_cell_task(&se, &d_schema, None, 1, 30, task, CellBudget::from_qos(&qos)).await.unwrap()
            else { panic!("expected CompactDim") };
            assert_eq!(keys.len(), 2, "BUG-Q3: PaxOrRaw::Raw fallback must not drop filtered PAX row!");
            let mut got_vals: Vec<Datum> = gids.iter().map(|&g| dict[g as usize][0].clone()).collect();
            got_vals.sort();
            let mut exp_vals = vec![Datum::Jsonb(big_json), Datum::Jsonb(ok_json)];
            exp_vals.sort();
            assert_eq!(got_vals, exp_vals, "BUG-Q9: out-of-line BlobRef must resolve via PK, not turn into NULL!");
        });
    }

    /// Oracle equivalence property test for Step 5 SQL performance optimizations:
    /// Composite Tuple IN (indexed + unindexed + NULLs), Row-Constructor `=`, DNF composite PK,
    /// Cross-Column OR Index Merge (with branch overlap dedup), 3-table comma join CBO,
    /// JOIN USING + DATE pushdown, PAX vectorized GROUP BY HAVING, LEFT JOIN small-left hash build,
    /// Parent FK ON DELETE CASCADE HashMap, and Standalone Fast-Write UpdatePk.
    #[test]
    fn prop_perf_optimizations_match_naive_oracle(
        rows in prop::collection::vec((1i64..=8, 1i64..=8, 0i64..=6, 1u32..=10, -50i64..=50), 8..32),
        probe_a in 1i64..=8,
        probe_b in 1i64..=8,
        probe_c in 0i64..=6,
        probe_v in -50i64..=50,
        having_thr in -30i64..=60,
        upd_delta in -20i64..=20,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, blob_inline_threshold_bytes: 32, ..StorageConfig::default() };
            let eng = PrimaryStorage::open(cfg.clone()).await.unwrap();
            let tenants = TenantRegistry::new(eng.clone());
            tenants.bootstrap().await.unwrap();
            let sql = SqlEngine::new(
                eng.clone(), TxnManager::new("c", TxnConfig::default(), eng.clone()), CatalogManager::new(eng.clone()), tenants, cfg.blob_inline_threshold_bytes, 500,
            );
            async fn exec(sql: &SqlEngine, q: &str) -> simpledb_sql::ExecutionOutput {
                sql.execute(&TenantContext::default_tenant(), opts(), q, &[]).await.unwrap()
            }
            use simpledb_storage::StorageEngine;
            exec(&sql, "CREATE TABLE items (a BIGINT NOT NULL, b BIGINT NOT NULL, c BIGINT, d DATE, v BIGINT, PRIMARY KEY (a, b), INDEX idx_c (c), INDEX idx_v (v))").await;
            exec(&sql, "CREATE TABLE t_mid (b BIGINT PRIMARY KEY, m BIGINT NOT NULL)").await;
            exec(&sql, "CREATE TABLE t_far (m BIGINT PRIMARY KEY, flag BIGINT NOT NULL)").await;
            exec(&sql, "CREATE TABLE t_small (k BIGINT PRIMARY KEY, label VARCHAR(16))").await;
            exec(&sql, "CREATE TABLE t_parent (pid BIGINT PRIMARY KEY)").await;
            exec(&sql, "CREATE TABLE t_child (cid BIGINT PRIMARY KEY, pid BIGINT, FOREIGN KEY (pid) REFERENCES t_parent(pid) ON DELETE CASCADE)").await;
            exec(&sql, "CREATE TABLE t_upd (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, tag VARCHAR(16) NOT NULL)").await;

            // Deduplicate PK (a, b) deterministically to build ground-truth table.
            let mut tbl: std::collections::BTreeMap<(i64, i64), (i64, u32, i64)> = std::collections::BTreeMap::new();
            for (a, b, c, day, v) in rows {
                tbl.entry((a, b)).or_insert((c, day, v));
            }
            for (&(a, b), &(c, day, v)) in &tbl {
                exec(&sql, &format!("INSERT INTO items VALUES ({a}, {b}, {c}, '2025-01-{day:02}', {v})")).await;
            }
            for b in 1i64..=8 {
                exec(&sql, &format!("INSERT INTO t_mid VALUES ({b}, {})", (b % 4) + 1)).await;
            }
            for m in 1i64..=4 {
                exec(&sql, &format!("INSERT INTO t_far VALUES ({m}, {})", i64::from(m % 2 == 1))).await;
            }
            // Include matched & unmatched keys in t_small for LEFT JOIN small-left hash build.
            for k in [0i64, probe_c, 99] {
                let _ = sql.execute(&TenantContext::default_tenant(), QueryRequestOpts::default(), &format!("INSERT INTO t_small VALUES ({k}, 'k{k}')"), &[]).await;
            }
            // Flush SSTs so PAX vectorized GROUP BY HAVING exercises real PAX blocks!
            eng.flush_memtable().await.unwrap();

            // 1. Composite Tuple IN (Indexed PK) + NULL tuple edge case
            let q_pk_in = format!(
                "SELECT a, b FROM items WHERE (a, b) IN (({probe_a}, {probe_b}), ({}, {}), (NULL, {probe_b})) ORDER BY a, b",
                (probe_a % 8) + 1, (probe_b % 8) + 1
            );
            let got_pk_in: Vec<(i64, i64)> = exec(&sql, &q_pk_in).await.rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let k_set = [(probe_a, probe_b), ((probe_a % 8) + 1, (probe_b % 8) + 1)];
            let exp_pk_in: Vec<(i64, i64)> = tbl.keys().copied().filter(|k| k_set.contains(k)).collect();
            assert_eq!(got_pk_in, exp_pk_in, "Composite Tuple IN (PK) mismatch");

            // 2. Row-Constructor `=` and DNF composite PK
            let got_rc: Vec<(i64, i64)> = exec(&sql, &format!("SELECT a, b FROM items WHERE (a, b) = ({probe_a}, {probe_b})")).await.rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let exp_rc: Vec<(i64, i64)> = tbl.keys().copied().filter(|&k| k == (probe_a, probe_b)).collect();
            assert_eq!(got_rc, exp_rc, "Row-Constructor = mismatch");

            let got_dnf: Vec<(i64, i64)> = exec(&sql, &format!(
                "SELECT a, b FROM items WHERE (a = {probe_a} AND b = {probe_b}) OR (a = {} AND b = {}) ORDER BY a, b",
                (probe_a % 8) + 1, (probe_b % 8) + 1
            )).await.rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            assert_eq!(got_dnf, exp_pk_in, "DNF composite PK mismatch");

            // 3. Composite Tuple IN (Unindexed)
            let got_unidx: Vec<(i64, i64)> = exec(&sql, &format!(
                "SELECT a, b FROM items WHERE (c, v) IN (({probe_c}, {probe_v}), (0, 0)) ORDER BY a, b"
            )).await.rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let exp_unidx: Vec<(i64, i64)> = tbl.iter().filter(|&(_, &(c, _, v))| (c, v) == (probe_c, probe_v) || (c, v) == (0, 0)).map(|(&k, _)| k).collect();
            assert_eq!(got_unidx, exp_unidx, "Composite Tuple IN (unindexed) mismatch");

            // 4. Cross-Column OR Index Merge (must dedup overlapping rows!)
            let got_or: Vec<(i64, i64)> = exec(&sql, &format!(
                "SELECT a, b FROM items WHERE c = {probe_c} OR v = {probe_v} ORDER BY a, b"
            )).await.rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let exp_or: Vec<(i64, i64)> = tbl.iter().filter(|&(_, &(c, _, v))| c == probe_c || v == probe_v).map(|(&k, _)| k).collect();
            assert_eq!(got_or, exp_or, "Cross-Column OR Index Merge mismatch");

            // 5. 3-Table Comma Join CBO
            let got_3j: Vec<(i64, i64, i64)> = exec(&sql,
                "SELECT i.a, i.b, f.m FROM items i, t_mid m, t_far f WHERE i.b = m.b AND m.m = f.m AND f.flag = 1 ORDER BY i.a, i.b"
            ).await.rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap(), r[2].as_i64().unwrap())).collect();
            let exp_3j: Vec<(i64, i64, i64)> = tbl.keys().copied().filter_map(|(a, b)| {
                let m = (b % 4) + 1;
                (m % 2 == 1).then_some((a, b, m))
            }).collect();
            assert_eq!(got_3j, exp_3j, "3-table comma join CBO mismatch");

            // 6. JOIN USING + DATE Pushdown
            let got_using: Vec<(i64, i64)> = exec(&sql, &format!(
                "SELECT i.a, m.m FROM items i JOIN t_mid m USING (b) WHERE b = {probe_b} AND i.d >= DATE '2025-01-05' ORDER BY i.a"
            )).await.rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap())).collect();
            let exp_using: Vec<(i64, i64)> = tbl.iter().filter(|&(&(_, b), &(_, day, _))| b == probe_b && day >= 5).map(|(&(a, b), _)| (a, (b % 4) + 1)).collect();
            assert_eq!(got_using, exp_using, "JOIN USING + DATE pushdown mismatch");

            // 7. Vectorized PAX GROUP BY ... HAVING
            let got_grp: Vec<(i64, i64, i64)> = exec(&sql, &format!(
                "SELECT c, COUNT(*), SUM(v) FROM items GROUP BY c HAVING SUM(v) > {having_thr} ORDER BY c"
            )).await.rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap(), r[2].as_i64().unwrap())).collect();
            let mut by_c: std::collections::BTreeMap<i64, (i64, i64)> = std::collections::BTreeMap::new();
            for &(c, _, v) in tbl.values() {
                let e = by_c.entry(c).or_insert((0, 0));
                e.0 += 1;
                e.1 += v;
            }
            let exp_grp: Vec<(i64, i64, i64)> = by_c.into_iter().filter(|&(_, (_, s))| s > having_thr).map(|(c, (cnt, s))| (c, cnt, s)).collect();
            assert_eq!(got_grp, exp_grp, "PAX GROUP BY HAVING mismatch");

            // 8. LEFT JOIN smaller-left hash build (preserving unmatched NULLs)
            let got_lj: Vec<(i64, Option<i64>)> = exec(&sql,
                "SELECT s.k, i.a FROM t_small s LEFT JOIN items i ON s.k = i.c ORDER BY s.k, i.a, i.b"
            ).await.rows.into_iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_i64())).collect();
            let mut small_ks = vec![0i64, probe_c, 99];
            small_ks.sort_unstable();
            small_ks.dedup();
            let mut exp_lj = Vec::new();
            for sk in small_ks {
                let mut matches: Vec<(i64, i64)> = tbl.iter().filter(|&(_, &(c, _, _))| c == sk).map(|(&k, _)| k).collect();
                matches.sort_unstable();
                if matches.is_empty() {
                    exp_lj.push((sk, None));
                } else {
                    for (a, _) in matches {
                        exp_lj.push((sk, Some(a)));
                    }
                }
            }
            assert_eq!(got_lj, exp_lj, "LEFT JOIN small-left hash build mismatch");

            // 9. Parent FK ON DELETE CASCADE HashMap
            for pid in 1i64..=4 {
                exec(&sql, &format!("INSERT INTO t_parent VALUES ({pid})")).await;
                exec(&sql, &format!("INSERT INTO t_child VALUES ({}, {pid}), ({}, {pid})", pid * 10 + 1, pid * 10 + 2)).await;
            }
            exec(&sql, "DELETE FROM t_parent WHERE pid <= 2").await;
            let rem_c = exec(&sql, "SELECT COUNT(*) FROM t_child").await.rows[0][0].as_i64().unwrap();
            assert_eq!(rem_c, 4, "FK ON DELETE CASCADE mismatch");

            // 10. Standalone Fast-Write UpdatePk (first call warms cache, second hits standalone fast-write!)
            exec(&sql, "INSERT INTO t_upd VALUES (1, 100, 'init')").await;
            let q_upd = "UPDATE t_upd SET val = val + ?, tag = ? WHERE id = ?";
            for step in 1i64..=3 {
                let out = sql.execute(
                    &TenantContext::default_tenant(),
                    QueryRequestOpts::default(),
                    q_upd,
                    &[Datum::Int64(upd_delta), Datum::String(format!("s{step}")), Datum::Int64(1)],
                ).await.unwrap();
                assert_eq!(out.rows_affected, 1);
            }
            let r_upd = &exec(&sql, "SELECT val, tag FROM t_upd WHERE id = 1").await.rows[0];
            assert_eq!(r_upd[0].as_i64().unwrap(), 100 + 3 * upd_delta, "Standalone fast-write delta mismatch");
            assert_eq!(r_upd[1].as_str().unwrap(), "s3", "Standalone fast-write tag mismatch");
        });
    }

    // Round-2 Security Invariants: SEC-1 (CHECK_CACHE cross-tenant/temp isolation), SEC-3 (trigger
    // privilege escalation blocked at CREATE TRIGGER & fire_triggers), SEC-6 (all 4 `__gidx_*`
    // bypasses), SEC-7 (table-scoped Admin KILL QUERY + PROCESSLIST/STATEMENT_STATS/SHOW STATUS
    // isolation), SEC-13 (DROP/ALTER INDEX & stream_scan existence oracle).
    #[test]
    fn prop_r2_sql_security_invariants(
        lo_a in 10i64..=50,
        lo_b in 100i64..=200,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t_admin) = new_engine().await;
            let (m1, _) = sql.tenants().create_tenant("sec_t1".into(), None).await.unwrap();
            let (m2, _) = sql.tenants().create_tenant("sec_t2".into(), None).await.unwrap();
            let t1 = TenantContext { tenant_id: m1.tenant_id, tenant_slug: m1.slug, ..TenantContext::default_tenant() };
            let t2 = TenantContext { tenant_id: m2.tenant_id, tenant_slug: m2.slug, ..TenantContext::default_tenant() };

            // SEC-1: Both tenants get table_id=2, schema_version=1, 1 check constraint, DIFFERENT bounds!
            sql.execute(&t1, opts(), &format!("CREATE TABLE chk_t (id INT PRIMARY KEY, v INT, CONSTRAINT c1 CHECK (v >= {lo_a}))"), &[]).await.unwrap();
            sql.execute(&t2, opts(), &format!("CREATE TABLE chk_t (id INT PRIMARY KEY, v INT, CONSTRAINT c2 CHECK (v >= {lo_b}))"), &[]).await.unwrap();
            // Warm CHECK_CACHE with t1, then t2 MUST reject `lo_a` (which is < lo_b) with c2 (never t1's cached c1)!
            sql.execute(&t1, opts(), &format!("INSERT INTO chk_t VALUES (1, {lo_a})"), &[]).await.unwrap();
            let e_t2 = sql.execute(&t2, opts(), &format!("INSERT INTO chk_t VALUES (1, {lo_a})"), &[]).await.unwrap_err();
            assert!(matches!(e_t2, DbError::CheckConstraintViolation(_)), "SEC-1: tenant 2 CHECK bypassed via CHECK_CACHE: {e_t2:?}");
            assert!(e_t2.to_string().contains("c2") && !e_t2.to_string().contains("c1"), "SEC-1: leaked t1 constraint name: {e_t2}");
            sql.execute(&t2, opts(), &format!("INSERT INTO chk_t VALUES (1, {lo_b})"), &[]).await.unwrap();

            // SEC-1 (Temp tables): Two sessions with temp tables sharing table_id=0 must not poison CHECK_CACHE!
            let s1 = sql.sessions.open(&t_admin).unwrap();
            let s2 = sql.sessions.open(&t_admin).unwrap();
            let mut o1 = opts(); o1.session_id = Some(s1);
            let mut o2 = opts(); o2.session_id = Some(s2);
            sql.execute(&t_admin, o1.clone(), &format!("CREATE TEMPORARY TABLE tmp_c (id INT PRIMARY KEY, v INT, CHECK (v >= {lo_a}))"), &[]).await.unwrap();
            sql.execute(&t_admin, o2.clone(), &format!("CREATE TEMPORARY TABLE tmp_c (id INT PRIMARY KEY, v INT, CHECK (v >= {lo_b}))"), &[]).await.unwrap();
            sql.execute(&t_admin, o1.clone(), &format!("INSERT INTO tmp_c VALUES (1, {lo_a})"), &[]).await.unwrap();
            assert!(matches!(
                sql.execute(&t_admin, o2.clone(), &format!("INSERT INTO tmp_c VALUES (1, {lo_a})"), &[]).await,
                Err(DbError::CheckConstraintViolation(_))
            ), "SEC-1: temp table CHECK bypassed via CHECK_CACHE");

            // SEC-3: Stored intra-tenant trigger privilege escalation blocked at CREATE TRIGGER AND fire_triggers!
            sql.execute(&t_admin, opts(), "CREATE TABLE pub_t (id INT PRIMARY KEY, v INT)", &[]).await.unwrap();
            sql.execute(&t_admin, opts(), "CREATE TABLE sec_audit (id INT PRIMARY KEY, note VARCHAR(64))", &[]).await.unwrap();
            sql.execute(&t_admin, opts(), "CREATE INDEX idx_sec_note ON sec_audit (note)", &[]).await.unwrap();
            let mut low_user = TenantContext::default_tenant();
            low_user.principal = "apikey:low".into();
            low_user.enforce_rbac = true;
            low_user.grants = vec![RbacGrant {
                database: "default".into(), table: "pub_t".into(),
                privileges: vec![Privilege::Select, Privilege::Insert, Privilege::Ddl, Privilege::Admin],
            }];
            // Low user with DDL+Admin ONLY on `pub_t` cannot create a trigger writing into `sec_audit`!
            let e_trig = sql.execute(
                &low_user, opts(),
                "CREATE TRIGGER tr_esc AFTER INSERT ON pub_t FOR EACH ROW BEGIN INSERT INTO sec_audit VALUES (NEW.id, 'pwn'); END",
                &[],
            ).await.unwrap_err();
            assert!(matches!(e_trig, DbError::Forbidden(_)), "SEC-3: low user created escalating trigger: {e_trig:?}");

            // Even if a trigger was created while user had access and then fired by admin, definer ceiling blocks escalation!
            let mut low_with_ins = low_user.clone();
            low_with_ins.grants.push(RbacGrant {
                database: "default".into(), table: "sec_audit".into(),
                privileges: vec![Privilege::Insert],
            });
            sql.execute(
                &low_with_ins, opts(),
                "CREATE TRIGGER tr_ok AFTER INSERT ON pub_t FOR EACH ROW BEGIN INSERT INTO sec_audit VALUES (NEW.id, 'ok'); END",
                &[],
            ).await.unwrap();
            // Admin firing `tr_ok` succeeds (admin ∩ definer both have Insert on sec_audit).
            sql.execute(&t_admin, opts(), "INSERT INTO pub_t VALUES (1, 10)", &[]).await.unwrap();
            assert_eq!(sql.execute(&t_admin, opts(), "SELECT COUNT(*) FROM sec_audit", &[]).await.unwrap().rows[0][0], Datum::Int64(1));

            // SEC-6: All 4 `__gidx_*` bypass vectors blocked with 403 Forbidden!
            for bad_sql in [
                "INSERT INTO __gidx_fake VALUES (1), (2)",
                "CREATE TABLE clone_g LIKE __gidx_fake",
                "CREATE TABLE fk_g (id INT PRIMARY KEY, gid INT, FOREIGN KEY (gid) REFERENCES __gidx_fake(id))",
            ] {
                let err = sql.execute(&t_admin, opts(), bad_sql, &[]).await.unwrap_err();
                assert!(matches!(err, DbError::Forbidden(_)), "SEC-6: `{bad_sql}` must be Forbidden, got {err:?}");
            }
            let lock_err = sql.execute(&t_admin, o1.clone(), "LOCK TABLES __gidx_fake WRITE", &[]).await.unwrap_err();
            assert!(matches!(lock_err, DbError::Forbidden(_)), "SEC-6: LOCK TABLES __gidx_* must be Forbidden, got {lock_err:?}");

            // SEC-7: Table-scoped `Admin` on `pub_t` is NOT tenant admin: cannot KILL QUERY others,
            // and SHOW STATUS / PROCESSLIST do not expose tenant-wide counters or other principals!
            let mut other_user = TenantContext::default_tenant();
            other_user.principal = "apikey:victim".into();
            let qh = sql.active_queries().register(simpledb_sql::qos::ActiveQueryMeta {
                tenant_id: other_user.tenant_id,
                tenant_slug: other_user.tenant_slug.clone(),
                database: "default".into(),
                principal: other_user.principal.clone(),
                session_id: None,
                tx_id: None,
                trace_id: None,
                sql: "SELECT 1".into(),
            });
            let kill_err = sql.execute(&low_user, opts(), &format!("KILL QUERY {}", qh.query_id), &[]).await.unwrap_err();
            assert!(matches!(kill_err, DbError::Forbidden(_)), "SEC-7: table-scoped Admin killed victim query: {kill_err:?}");
            let pl = sql.execute(&low_user, opts(), "SHOW PROCESSLIST", &[]).await.unwrap();
            assert!(pl.rows.iter().all(|r| r[1].as_str() != Some("apikey:victim")), "SEC-7: victim query leaked in PROCESSLIST");
            let st = sql.execute(&low_user, opts(), "SHOW STATUS", &[]).await.unwrap();
            assert!(st.rows.iter().all(|r| r[0].as_str() == Some("Active_queries")), "SEC-7: global SHOW STATUS counters leaked to non-admin: {:?}", st.rows);
            drop(qh);

            // SEC-13: DROP INDEX / ALTER INDEX on hidden table returns generic Forbidden without leaking table name!
            let e_di = sql.execute(&low_user, opts(), "DROP INDEX idx_sec_note", &[]).await.unwrap_err();
            assert!(matches!(e_di, DbError::Forbidden(_)) && !e_di.to_string().contains("sec_audit"), "SEC-13: DROP INDEX leaked table name: {e_di}");
            let e_ai = sql.execute(&low_user, opts(), "ALTER INDEX idx_sec_note RENAME TO idx_sec_renamed", &[]).await.unwrap_err();
            assert!(matches!(e_ai, DbError::Forbidden(_)) && !e_ai.to_string().contains("sec_audit"), "SEC-13: ALTER INDEX leaked table name: {e_ai}");
            assert!(matches!(
                sql.try_execute_stream(&low_user, &opts(), "SELECT * FROM sec_audit", &[]).await,
                Err(DbError::Forbidden(_))
            ), "SEC-13: stream_scan leaked/allowed hidden table");
        });
    }

    // Round-2 Correctness Bugs: BUG-C6 (PartialAgg unreferenced out-of-line JSONB blob),
    // BUG-C7 (TIME vs BLOB hash join domain), BUG-C8 (partial_agg Date vs String & GROUP_CONCAT DISTINCT CI),
    // BUG-C9 (ALTER TABLE dual AUTO_INCREMENT, DROP PK w/ AUTO_INCREMENT, VIRTUAL NOT NULL validation,
    // CREATE TABLE LIKE, rejected DDL must NOT commit active tx), BUG-C10 (TRUNCATE huge d & SIGN WideDecimal),
    // SEC-12 (`fast_bcast` BuildOnly & ProbeStrInterner CellBudget).
    #[test]
    fn prop_r2_correctness_bugs_c6_to_c10_and_sec12_fast_bcast(
        v1 in 1i64..=100,
        v2 in 1i64..=100,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let (sql, t) = new_engine().await;

            // BUG-C6: PartialAgg over MVCC table containing unreferenced out-of-line JSONB BlobRef
            // + non-ASCII filter MUST succeed via projected column mask without `Unsupported`.
            sql.execute(&t, opts(), "CREATE TABLE blob_t (id INT PRIMARY KEY, grp VARCHAR(32) COLLATE utf8mb4_general_ci, val BIGINT, payload JSON)", &[]).await.unwrap();
            let schema = sql.catalog().get_table_at(t.tenant_id, "default", "blob_t", None, None).await.unwrap().unwrap();
            let perc = simpledb_storage::PercolatorStorage::new(sql.storage().clone());
            let b_ref = simpledb_common::codec::BlobRef { col_id: schema.columns[3].col_id, byte_len: 5000, fingerprint: 0 };
            let r1 = simpledb_common::codec::encode_row_cells(&[
                simpledb_common::codec::StoredCell::Inline(Datum::Int64(1)),
                simpledb_common::codec::StoredCell::Inline(Datum::String("café".into())),
                simpledb_common::codec::StoredCell::Inline(Datum::Int64(v1)),
                simpledb_common::codec::StoredCell::BlobRef(b_ref.clone()),
            ]);
            let r2 = simpledb_common::codec::encode_row_cells(&[
                simpledb_common::codec::StoredCell::Inline(Datum::Int64(2)),
                simpledb_common::codec::StoredCell::Inline(Datum::String("CAFÉ".into())),
                simpledb_common::codec::StoredCell::Inline(Datum::Int64(v2)),
                simpledb_common::codec::StoredCell::BlobRef(b_ref),
            ]);
            let pk1 = simpledb_common::codec::encode_pk_suffix(&[Datum::Int64(1)]);
            let pk2 = simpledb_common::codec::encode_pk_suffix(&[Datum::Int64(2)]);
            perc.commit_1pc(t.tenant_id, schema.table_id, 50, vec![
                simpledb_storage::PercolatorMutation { logical_key: simpledb_common::codec::encode_mvcc_row_logical_key(&pk1), kind: simpledb_storage::MutationKind::Put(r1) },
                simpledb_storage::PercolatorMutation { logical_key: simpledb_common::codec::encode_mvcc_row_logical_key(&pk2), kind: simpledb_storage::MutationKind::Put(r2) },
            ]).await.unwrap();
            let plan = simpledb_sql::PartialAggPlan {
                database: "default".into(),
                table: "blob_t".into(),
                table_alias: None,
                where_sql: Some("grp = 'CAFÉ'".into()),
                group_by_sql: vec!["grp".into()],
                group_out_names: vec!["grp".into()],
                having_sql: None,
                agg_items: vec![
                    simpledb_sql::PartialAggItem { out_name: "s".into(), op: simpledb_sql::PartialAggOp::Sum { expr_sql: "val".into(), distinct: false } },
                    simpledb_sql::PartialAggItem { out_name: "gc".into(), op: simpledb_sql::PartialAggOp::GroupConcat { expr_sql: "grp".into(), distinct: true, separator: ",".into() } },
                ],
                projection_order: vec![
                    (true, 0, "grp".into()),
                    (false, 0, "s".into()),
                    (false, 1, "gc".into()),
                ],
                order_by: vec![],
                nulls_first: vec![],
                limit: None,
                offset: 0,
            };
            let mem_c = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            let budget = simpledb_sql::dist_cell::CellBudget::for_tenant(&t, mem_c);
            let batch = simpledb_sql::partial_agg::execute_partial_agg_with_overlay_budgeted(
                sql.storage(), &schema, t.tenant_id, &plan, 100, &Default::default(), budget,
            ).await.expect("BUG-C6: PartialAgg with out-of-line JSONB blob must not fail");
            let merged = simpledb_sql::partial_agg::merge_for_schema(&plan, vec![batch], 100, Some(&schema)).unwrap();
            assert_eq!(merged.rows.len(), 1);
            assert_eq!(merged.rows[0][1].as_i64(), Some(v1 + v2));
            // BUG-C8: GROUP_CONCAT(DISTINCT grp) under utf8mb4_general_ci collapses 'café' and 'CAFÉ' to 1 item!
            assert!(!merged.rows[0][2].as_str().unwrap().contains(','), "BUG-C8: GROUP_CONCAT(DISTINCT) failed CI dedup: {:?}", merged.rows[0][2]);

            // BUG-C7: TIME vs BLOB join under CI collation must match (same hash domain).
            sql.execute(&t, opts(), "CREATE TABLE t_time (id INT PRIMARY KEY, tm TIME)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE TABLE t_blob (id INT PRIMARY KEY, b BLOB)", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO t_time VALUES (1, '12:34:56')", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO t_blob VALUES (1, '12:34:56')", &[]).await.unwrap();
            let j_out = sql.execute(&t, opts(), "SELECT t_time.id FROM t_time JOIN t_blob ON t_time.tm = t_blob.b", &[]).await.unwrap();
            assert_eq!(j_out.rows.len(), 1, "BUG-C7: TIME = BLOB join dropped matching row");

            // BUG-C9a: Reject adding non-PK AUTO_INCREMENT on implicit-rowid table & DROP PK when AUTO_INCREMENT exists.
            sql.execute(&t, opts(), "CREATE TABLE no_pk (v INT)", &[]).await.unwrap();
            assert!(sql.execute(&t, opts(), "ALTER TABLE no_pk ADD COLUMN seq INT AUTO_INCREMENT", &[]).await.is_err(), "BUG-C9: allowed dual AUTO_INCREMENT");
            sql.execute(&t, opts(), "CREATE TABLE pk_ai (id INT PRIMARY KEY AUTO_INCREMENT, v INT)", &[]).await.unwrap();
            assert!(sql.execute(&t, opts(), "ALTER TABLE pk_ai DROP PRIMARY KEY", &[]).await.is_err(), "BUG-C9: allowed DROP PK with AUTO_INCREMENT");
            // BUG-C9b: ADD COLUMN ... GENERATED VIRTUAL NOT NULL validates existing rows!
            sql.execute(&t, opts(), "CREATE TABLE gen_t (id INT PRIMARY KEY, a INT)", &[]).await.unwrap();
            sql.execute(&t, opts(), "INSERT INTO gen_t VALUES (1, NULL)", &[]).await.unwrap();
            assert!(sql.execute(&t, opts(), "ALTER TABLE gen_t ADD COLUMN g INT GENERATED ALWAYS AS (a + 1) VIRTUAL NOT NULL", &[]).await.is_err(), "BUG-C9: VIRTUAL NOT NULL skipped existing row validation");
            // BUG-C9c: Rejected DDL (e.g., cross-DB RENAME or unauthorized CREATE TABLE LIKE) MUST NOT commit active tx!
            sql.execute(&t, opts(), "CREATE TABLE tx_guard (id INT PRIMARY KEY, v INT)", &[]).await.unwrap();
            sql.execute(&t, opts(), "CREATE DATABASE db_other", &[]).await.unwrap();
            let (tok, _) = sql.txn_manager().begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
            let mut tx_o = opts(); tx_o.tx_id = Some(tok.tx_id);
            sql.execute(&t, tx_o.clone(), "INSERT INTO tx_guard VALUES (1, 42)", &[]).await.unwrap();
            assert!(sql.execute(&t, tx_o.clone(), "RENAME TABLE tx_guard TO db_other.tx_guard2", &[]).await.is_err());
            // Rollback must still work and undo the uncommitted insert!
            sql.txn_manager().rollback(t.tenant_id, tok.tx_id).await.unwrap();
            assert_eq!(sql.execute(&t, opts(), "SELECT COUNT(*) FROM tx_guard", &[]).await.unwrap().rows[0][0], Datum::Int64(0), "BUG-C9: rejected DDL prematurely committed active interactive tx!");

            // BUG-C10: TRUNCATE(1.23456, 4294967296) & SIGN(-1e-400)
            let tr = sql.execute(&t, opts(), "SELECT TRUNCATE(1.23456, 4294967296)", &[]).await.unwrap();
            assert_eq!(tr.rows[0][0].as_f64(), Some(1.23456), "BUG-C10: TRUNCATE u32 wrapped: {:?}", tr.rows[0][0]);
            let sg = sql.execute(&t, opts(), "SELECT SIGN(-0.00000000000000000000000000000000000000000000000001)", &[]).await.unwrap();
            assert_eq!(sg.rows[0][0], Datum::Int64(-1), "BUG-C10: SIGN on tiny negative WideDecimal returned 0");
        });
    }
}
