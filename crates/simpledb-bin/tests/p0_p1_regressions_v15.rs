use std::time::Duration;

use serde_json::{Value, json};
use simpledb_common::config::{
    AuthConfig, CoordinatorConfig, ObjectStoreConfig, StorageConfig, TxnConfig,
};
use simpledb_common::{Datum, DbError, TenantContext};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_sdk::{SimpleDbClient, Statement, TxOptions, looks_like_write};
use simpledb_server::{ServerOptions, start_primary_node_with_options};
use simpledb_sql::{QueryRequestOpts, StatementKind, classify_sql};
use simpledb_storage::build_metadata_backend;
use simpledb_storage::manifest::Manifest;
use simpledb_storage::store::ObjectStoreClient;

fn mem_cfg() -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    }
}

fn rows_to_json(rows: &[Vec<Datum>]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|r| r.iter().map(|d| serde_json::to_value(d).unwrap()).collect())
        .collect()
}

#[test]
fn test_parser_utf8_hint_and_unary_double_negation_and_sdk_write_classifier() {
    // Multi-byte UTF-8 after unclosed hint prefix must not panic.
    assert_eq!(classify_sql("SELECT /*+中"), StatementKind::ReadOnly);
    // Unary double negation `--1` must NOT be treated as a `-- ` comment.
    assert_eq!(classify_sql("SELECT --1"), StatementKind::ReadOnly);

    // Rust SDK write classifier hardening
    assert!(looks_like_write("/*!50000 INSERT INTO t VALUES (1) */"));
    assert!(looks_like_write("/*! UPDATE t SET v = 1 */"));
    assert!(looks_like_write("SELECT * FROM t FOR\nUPDATE"));
    assert!(looks_like_write("SELECT * FROM t FOR\tSHARE"));
    assert!(looks_like_write("SELECT * FROM t LOCK\nIN  SHARE\tMODE"));
    assert!(!looks_like_write("SELECT --1"));
    assert!(!looks_like_write("/*+ MAX_EXECUTION_TIME(500) */ SELECT 1"));
    assert!(!looks_like_write("/*!50000 SELECT 1 */"));
}

#[tokio::test]
async fn test_sql_v15_correctness_ddl_fk_cross_db_join_filter_unnest_collation() {
    let node = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-v15-sql",
        mem_cfg(),
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: true,
            admin_token: Some("adm-v15".into()),
        },
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let http = reqwest::Client::new();

    // Create tenant + full RW key + restricted keys for RBAC tests
    let ct: Value = http
        .post(format!("{}/v1/admin/tenants", node.url()))
        .bearer_auth("adm-v15")
        .json(&json!({"slug": "v15"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rw_key = ct["initial_api_key"].as_str().unwrap().to_string();
    let cli = SimpleDbClient::builder(node.url())
        .tenant("v15")
        .api_key(rw_key)
        .build()
        .unwrap();

    // 1. Parser edge cases: unclosed UTF-8 hint returns clean error (no panic); `SELECT --1` returns 1
    let bad_hint = cli.query("SELECT /*+中", vec![]).await;
    assert!(bad_hint.is_err(), "unclosed UTF-8 hint must error cleanly");
    let neg = cli.query("SELECT --1", vec![]).await.unwrap();
    assert_eq!(rows_to_json(&neg.rows)[0][0], json!(1));

    // 2. DDL validation: duplicate columns, missing PK/index/FK columns must return semantic errors (no panic)
    assert!(
        cli.query("CREATE TABLE bad1 (id INT PRIMARY KEY, id INT)", vec![])
            .await
            .is_err()
    );
    assert!(
        cli.query(
            "CREATE TABLE bad2 (id INT, PRIMARY KEY (missing_col))",
            vec![]
        )
        .await
        .is_err()
    );
    assert!(
        cli.query(
            "CREATE TABLE bad3 (id INT PRIMARY KEY, INDEX idx_m (missing_col))",
            vec![]
        )
        .await
        .is_err()
    );
    cli.query(
        "CREATE TABLE parent_ok (id INT PRIMARY KEY, code INT UNIQUE)",
        vec![],
    )
    .await
    .unwrap();
    assert!(
        cli.query("CREATE TABLE bad4 (id INT PRIMARY KEY, FOREIGN KEY (missing_fk) REFERENCES parent_ok(id))", vec![])
            .await
            .is_err()
    );
    assert!(
        cli.query("CREATE TABLE bad5 (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES parent_ok(no_such_col))", vec![])
            .await
            .is_err()
    );

    // 3. FK RBAC bypass & RETURNING / EXPLAIN RBAC
    cli.query(
        "CREATE TABLE secret_tbl (id INT PRIMARY KEY, v VARCHAR(32))",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO secret_tbl VALUES (1, 'top-secret')", vec![])
        .await
        .unwrap();
    cli.query(
        "CREATE TABLE public_tbl (id INT PRIMARY KEY, v VARCHAR(32))",
        vec![],
    )
    .await
    .unwrap();

    let key_resp: Value = http
        .post(format!("{}/v1/admin/tenants/v15/keys", node.url()))
        .bearer_auth("adm-v15")
        .json(&json!({
            "role": "read_write",
            "grants": [
                {"database": "default", "table": "child_tbl", "privileges": ["ddl", "insert"]},
                {"database": "default", "table": "public_tbl", "privileges": ["insert"]}
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ltd_key = key_resp["api_key"].as_str().unwrap().to_string();
    let ltd_cli = SimpleDbClient::builder(node.url())
        .tenant("v15")
        .api_key(ltd_key)
        .build()
        .unwrap();

    // FK referencing `secret_tbl` without SELECT on `secret_tbl` must be forbidden
    let fk_create = ltd_cli
        .query(
            "CREATE TABLE child_tbl (id INT PRIMARY KEY, sid INT REFERENCES secret_tbl(id))",
            vec![],
        )
        .await
        .unwrap_err();
    assert!(
        fk_create.to_string().contains("403")
            || fk_create
                .to_string()
                .to_ascii_lowercase()
                .contains("forbidden"),
        "unexpected err: {fk_create}"
    );

    ltd_cli
        .query(
            "CREATE TABLE child_tbl (id INT PRIMARY KEY, sid INT)",
            vec![],
        )
        .await
        .unwrap();
    let fk_alter = ltd_cli
        .query(
            "ALTER TABLE child_tbl ADD FOREIGN KEY (sid) REFERENCES secret_tbl(id)",
            vec![],
        )
        .await
        .unwrap_err();
    assert!(
        fk_alter.to_string().contains("403")
            || fk_alter
                .to_string()
                .to_ascii_lowercase()
                .contains("forbidden"),
        "unexpected err: {fk_alter}"
    );

    // INSERT without RETURNING works; INSERT ... RETURNING requires SELECT privilege
    ltd_cli
        .query("INSERT INTO public_tbl VALUES (1, 'ok')", vec![])
        .await
        .unwrap();
    let ret_err = ltd_cli
        .query(
            "INSERT INTO public_tbl VALUES (2, 'leak') RETURNING *",
            vec![],
        )
        .await
        .unwrap_err();
    assert!(
        ret_err.to_string().contains("403")
            || ret_err
                .to_string()
                .to_ascii_lowercase()
                .contains("forbidden"),
        "unexpected err: {ret_err}"
    );

    // EXPLAIN checks SELECT privilege BEFORE catalog lookup (prevents existence oracle and plan leak)
    for ex_sql in [
        "EXPLAIN SELECT * FROM secret_tbl",
        "EXPLAIN SELECT * FROM does_not_exist_oracle_tbl",
        "EXPLAIN SELECT * FROM (SELECT * FROM secret_tbl) sub",
    ] {
        let ex_err = ltd_cli.query(ex_sql, vec![]).await.unwrap_err();
        assert!(
            ex_err.to_string().contains("403")
                || ex_err
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("forbidden"),
            "EXPLAIN `{ex_sql}` should fail with 403 Forbidden, got: {ex_err}"
        );
    }

    // 4. RENAME TABLE preserves inbound FK enforcement + ALTER TABLE MODIFY/DROP COLUMN FK checks
    cli.query(
        "CREATE TABLE fk_p (id INT PRIMARY KEY, label VARCHAR(32))",
        vec![],
    )
    .await
    .unwrap();
    cli.query(
        "CREATE TABLE fk_c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES fk_p(id))",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO fk_p VALUES (10, 'p10')", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO fk_c VALUES (1, 10)", vec![])
        .await
        .unwrap();
    cli.query("RENAME TABLE fk_p TO fk_p_renamed", vec![])
        .await
        .unwrap();
    assert!(
        cli.query("DELETE FROM fk_p_renamed WHERE id = 10", vec![])
            .await
            .is_err(),
        "deleting referenced parent row after RENAME TABLE must fail FK check"
    );
    assert!(
        cli.query("ALTER TABLE fk_p_renamed DROP COLUMN id", vec![])
            .await
            .is_err(),
        "dropping FK-referenced parent column must fail"
    );

    // 5. Cross-database `db.table` qualifier safety (must not touch `default.xdb_t`)
    cli.query("CREATE DATABASE db2", vec![]).await.unwrap();
    cli.query(
        "CREATE TABLE xdb_t (id INT PRIMARY KEY, v VARCHAR(32))",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO xdb_t VALUES (1, 'in_default')", vec![])
        .await
        .unwrap();
    cli.query(
        "CREATE TABLE db2.xdb_t (id INT PRIMARY KEY, v VARCHAR(32))",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO db2.xdb_t VALUES (1, 'in_db2')", vec![])
        .await
        .unwrap();
    cli.query("UPDATE db2.xdb_t SET v = 'in_db2_upd' WHERE id = 1", vec![])
        .await
        .unwrap();
    cli.query("CREATE INDEX idx_xdb_v ON db2.xdb_t (v)", vec![])
        .await
        .unwrap();
    cli.query(
        "ALTER TABLE db2.xdb_t RENAME INDEX idx_xdb_v TO idx_xdb_v2",
        vec![],
    )
    .await
    .unwrap();

    let r_def = cli
        .query("SELECT v FROM xdb_t WHERE id = 1", vec![])
        .await
        .unwrap();
    let r_db2 = cli
        .query("SELECT v FROM db2.xdb_t WHERE id = 1", vec![])
        .await
        .unwrap();
    assert_eq!(rows_to_json(&r_def.rows)[0][0], json!("in_default"));
    assert_eq!(rows_to_json(&r_db2.rows)[0][0], json!("in_db2_upd"));
    cli.query("DELETE FROM db2.xdb_t WHERE id = 1", vec![])
        .await
        .unwrap();
    cli.query("DROP TABLE db2.xdb_t", vec![]).await.unwrap();
    let r_def_after = cli
        .query("SELECT v FROM xdb_t WHERE id = 1", vec![])
        .await
        .unwrap();
    assert_eq!(rows_to_json(&r_def_after.rows)[0][0], json!("in_default"));

    // 6. Multi-table UPDATE/DELETE with `INNER JOIN ... RIGHT JOIN` must preserve unmatched right rows
    cli.query("CREATE TABLE ja (id INT PRIMARY KEY, v INT)", vec![])
        .await
        .unwrap();
    cli.query("CREATE TABLE jb (id INT PRIMARY KEY, v INT)", vec![])
        .await
        .unwrap();
    cli.query("CREATE TABLE jc (id INT PRIMARY KEY, v INT)", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO ja VALUES (1, 10)", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO jb VALUES (1, 20)", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO jc VALUES (1, 30), (2, 40)", vec![])
        .await
        .unwrap();
    cli.query("UPDATE ja INNER JOIN jb ON ja.id = jb.id RIGHT JOIN jc ON jb.id = jc.id SET jc.v = jc.v + 100", vec![])
        .await
        .unwrap();
    let jc_after = cli
        .query("SELECT id, v FROM jc ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&jc_after.rows),
        vec![vec![json!(1), json!(130)], vec![json!(2), json!(140)]]
    );
    cli.query("DELETE jc FROM ja INNER JOIN jb ON ja.id = jb.id RIGHT JOIN jc ON jb.id = jc.id WHERE jc.id = 2", vec![])
        .await
        .unwrap();
    let jc_del = cli
        .query("SELECT id FROM jc ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(rows_to_json(&jc_del.rows), vec![vec![json!(1)]]);

    // 7. Aggregate & Window FILTER (WHERE ...) + Window DISTINCT
    cli.query(
        "CREATE TABLE w_tbl (id INT PRIMARY KEY, grp VARCHAR(8), x INT)",
        vec![],
    )
    .await
    .unwrap();
    cli.query(
        "INSERT INTO w_tbl VALUES (1, 'a', 5), (2, 'a', 20), (3, 'a', 20), (4, 'b', 30)",
        vec![],
    )
    .await
    .unwrap();
    let agg_f = cli
        .query(
            "SELECT COUNT(*) FILTER (WHERE x > 10), SUM(x) FILTER (WHERE grp = 'a' AND x > 10), COUNT(DISTINCT x) FILTER (WHERE grp = 'a') FROM w_tbl",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&agg_f.rows)[0],
        vec![json!(3), json!("40"), json!(2)]
    );
    let win_f = cli
        .query(
            "SELECT id, COUNT(*) FILTER (WHERE x > 10) OVER (PARTITION BY grp), COUNT(DISTINCT x) OVER (PARTITION BY grp), SUM(DISTINCT x) OVER (PARTITION BY grp) FROM w_tbl ORDER BY id",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&win_f.rows)[0],
        vec![json!(1), json!(2), json!(2), json!(25)]
    );
    assert_eq!(
        rows_to_json(&win_f.rows)[3],
        vec![json!(4), json!(1), json!(1), json!(30)]
    );
    assert!(
        cli.query(
            "SELECT ROW_NUMBER() FILTER (WHERE x > 0) OVER () FROM w_tbl",
            vec![]
        )
        .await
        .is_err(),
        "FILTER on non-aggregate window function must error"
    );

    // 8. Subquery unnesting: exact Decimal AVG & JSON array correlation fallback
    cli.query(
        "CREATE TABLE dec_items (id INT PRIMARY KEY, grp INT, price DECIMAL(24, 4))",
        vec![],
    )
    .await
    .unwrap();
    cli.query(
        "INSERT INTO dec_items VALUES (1, 1, 1000000000000000.0001), (2, 1, 1000000000000000.0003)",
        vec![],
    )
    .await
    .unwrap();
    let dec_res = cli
        .query("SELECT id, (SELECT AVG(price) FROM dec_items d2 WHERE d2.grp = d1.grp) FROM dec_items d1 WHERE d1.id = 1", vec![])
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&dec_res.rows)[0][1].as_str().unwrap(),
        "1000000000000000.0002"
    );

    cli.query(
        "CREATE TABLE j_left (id INT PRIMARY KEY, payload JSON)",
        vec![],
    )
    .await
    .unwrap();
    cli.query(
        "CREATE TABLE j_right (id INT PRIMARY KEY, tag JSON)",
        vec![],
    )
    .await
    .unwrap();
    cli.query(
        "INSERT INTO j_left VALUES (1, '{\"a\":[1,2]}'), (2, '{\"a\":[3,4]}')",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO j_right VALUES (1, '[1,2]')", vec![])
        .await
        .unwrap();
    let j_res = cli
        .query(
            "SELECT id FROM j_left WHERE JSON_EXTRACT(payload, '$.a') IN (SELECT tag FROM j_right)",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(rows_to_json(&j_res.rows), vec![vec![json!(1)]]);

    // 9. Collation propagation on MIN/TRIM/SUBSTRING, IN/scalar subqueries, and positional ORDER BY 1
    cli.query(
        "CREATE TABLE ci_tbl (id INT PRIMARY KEY, name VARCHAR(32) COLLATE utf8mb4_general_ci)",
        vec![],
    )
    .await
    .unwrap();
    cli.query(
        "INSERT INTO ci_tbl VALUES (1, 'banana'), (2, 'Apple'), (3, 'CHERRY')",
        vec![],
    )
    .await
    .unwrap();
    let ci_chk = cli
        .query(
            "SELECT MIN(name) = 'apple', TRIM(MIN(name)) = 'apple', SUBSTRING(MIN(name), 1, 3) = 'app', 'apple' IN (SELECT name FROM ci_tbl), (SELECT MIN(name) FROM ci_tbl) = 'apple' FROM ci_tbl",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&ci_chk.rows)[0],
        vec![
            json!(true),
            json!(true),
            json!(true),
            json!(true),
            json!(true)
        ]
    );
    let ci_ord = cli
        .query("SELECT name FROM ci_tbl ORDER BY 1 ASC", vec![])
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&ci_ord.rows),
        vec![
            vec![json!("Apple")],
            vec![json!("banana")],
            vec![json!("CHERRY")]
        ]
    );

    // 10. IN (..., NULL) index lookup & ROUND extreme negative precision (no overflow panic)
    let in_null = cli
        .query(
            "SELECT id FROM ci_tbl WHERE id IN (1, NULL, 3) ORDER BY id",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&in_null.rows),
        vec![vec![json!(1)], vec![json!(3)]]
    );
    let rnd = cli
        .query("SELECT ROUND(1.5, -9223372036854775808)", vec![])
        .await
        .unwrap();
    assert_eq!(rnd.rows.len(), 1);

    // 11. Prepared statement in /v1/tx/batch executes DDL and records `ddl.execute` audit log
    let tb = cli
        .tx_batch(
            vec![
                Statement::new(
                    "PREPARE p_ddl FROM 'CREATE TABLE t_batch_prep (id INT PRIMARY KEY)'",
                    vec![],
                ),
                Statement::new("EXECUTE p_ddl", vec![]),
                Statement::new("DEALLOCATE PREPARE p_ddl", vec![]),
            ],
            TxOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(tb.results.len(), 3);
    cli.query("INSERT INTO t_batch_prep VALUES (42)", vec![])
        .await
        .unwrap();
    let audit: Value = http
        .get(format!(
            "{}/v1/admin/diagnostics/audit?limit=50",
            node.url()
        ))
        .bearer_auth("adm-v15")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let has_exec_ddl_audit = audit["events"].as_array().unwrap().iter().any(|e| {
        e["action"] == "ddl.execute"
            && e["detail"]
                .as_str()
                .is_some_and(|d| d.contains("EXECUTE p_ddl"))
    });
    assert!(
        has_exec_ddl_audit,
        "EXECUTE of DDL prepared statement in tx/batch must be audited"
    );

    // 12. Prepared statement TOCTOU guard: `require_read_only: true` must reject prepared write/DDL
    let sql_eng = node.state.sql();
    let tctx = TenantContext::default_tenant();
    sql_eng
        .prepare_statement(&tctx, "default", Some("p_ro_guard".into()), "SELECT 1")
        .unwrap();
    let ok_ro = sql_eng
        .execute(
            &tctx,
            QueryRequestOpts {
                database: "default".into(),
                require_read_only: true,
                ..QueryRequestOpts::default()
            },
            "EXECUTE p_ro_guard",
            &[],
        )
        .await;
    assert!(ok_ro.is_ok());
    sql_eng
        .prepare_statement(
            &tctx,
            "default",
            Some("p_ro_guard".into()),
            "CREATE TABLE should_block (id INT PRIMARY KEY)",
        )
        .unwrap();
    let err_toctou = sql_eng
        .execute(
            &tctx,
            QueryRequestOpts {
                database: "default".into(),
                require_read_only: true,
                ..QueryRequestOpts::default()
            },
            "EXECUTE p_ro_guard",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err_toctou, DbError::ServerBusy(_)),
        "expected ServerBusy on prepared TOCTOU, got {err_toctou:?}"
    );

    node.shutdown().await;
}

#[tokio::test]
async fn test_router_fail_closed_pitr_cleanup_and_manifest_jump() {
    // 1. Router fail-closed when auth_enabled=true and admin_token=None
    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-v15-r",
        mem_cfg(),
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: true,
            admin_token: Some("adm-r".into()),
        },
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![],
        RouterOptions {
            admin_token: None,
            auth_enabled: true,
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();
    let http = reqwest::Client::new();
    let topo_resp = http
        .get(format!("{}/v1/router/topology", router.url()))
        .send()
        .await
        .unwrap();
    assert_eq!(topo_resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    let cells_resp = http
        .post(format!("{}/v1/router/cells", router.url()))
        .json(&json!({"cell_id": "evil", "primary_url": primary.url()}))
        .send()
        .await
        .unwrap();
    assert_eq!(cells_resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    // 2. PITR clone at LSN before tenant existed must fail AND clean up dst tenant metadata
    let lsn_before = primary.state.sql().storage().visible_lsn();
    let ct_resp = http
        .post(format!("{}/v1/admin/tenants", primary.url()))
        .bearer_auth("adm-r")
        .json(&json!({"slug": "late_src"}))
        .send()
        .await
        .unwrap();
    assert_eq!(ct_resp.status(), reqwest::StatusCode::CREATED);
    let pitr_resp = http
        .post(format!("{}/v1/admin/pitr/clone", primary.url()))
        .bearer_auth("adm-r")
        .json(&json!({
            "source_tenant": "late_src",
            "target_tenant": "broken_dst",
            "as_of_lsn": lsn_before
        }))
        .send()
        .await
        .unwrap();
    assert!(
        pitr_resp.status().is_client_error(),
        "expected 4xx on PITR before tenant creation, got {}",
        pitr_resp.status()
    );
    let get_dst = http
        .get(format!("{}/v1/admin/tenants/broken_dst", primary.url()))
        .bearer_auth("adm-r")
        .send()
        .await
        .unwrap();
    assert_eq!(
        get_dst.status(),
        reqwest::StatusCode::NOT_FOUND,
        "failed PITR clone must clean up dst tenant"
    );

    router.shutdown().await;
    primary.shutdown().await;

    // 3. ObjectStoreMetadataBackend::load_latest_manifest_after lagging >= 3 manifests jumps cleanly
    let store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let backend = build_metadata_backend(&CoordinatorConfig::ObjectStore, store)
        .await
        .unwrap();
    for i in 1u64..=12 {
        let m = Manifest {
            manifest_id: i,
            writer_epoch: 1,
            last_flushed_ts: i * 10,
            last_flushed_wal_seq: i,
            ..Manifest::initial()
        };
        backend.commit_manifest(&m, 1, 0).await.unwrap();
    }
    let jumped = tokio::time::timeout(
        Duration::from_secs(2),
        backend.load_latest_manifest_after(1),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(jumped.manifest_id, 12);
    assert_eq!(jumped.last_flushed_ts, 120);
}
