use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde_json::{Value, json};
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, IsolationLevel, TenantContext, TenantStatus};
use simpledb_router::{CellPool, RouterOptions, start_router_node_with_options};
use simpledb_sdk::{QueryOptions, SimpleDbClient, Statement, TxOptions, looks_like_write};
use simpledb_server::{ServerOptions, start_primary_node_with_options};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PrimaryStorage, StorageEngine, TenantScopedStorage};
use simpledb_txn::{LockMode, TxnManager};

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
fn test_v16_sdk_write_classifier_and_router_demoted_replica_health() {
    // 1. SDK write classifier edge cases (`/*!50000*/ INSERT ...`, unknown punctuation fail-safe)
    assert!(looks_like_write("/*!50000*/ INSERT INTO t VALUES (1)"));
    assert!(!looks_like_write("/*!50000 */ SELECT 1"));
    assert!(looks_like_write("@@@ unknown"));
    assert!(!looks_like_write("   /* comment only */ "));

    // 2. Demoted old-primary replica via sync_replicas_marking_demoted starts unhealthy until probed
    let pool = CellPool::new(
        "c1",
        "http://127.0.0.1:1111".into(),
        vec!["http://127.0.0.1:2222".into()],
    );
    pool.set_primary_authoritative("http://127.0.0.1:2222".into(), 2);
    pool.sync_replicas_marking_demoted(
        &["http://127.0.0.1:1111".into()],
        Some("http://127.0.0.1:1111"),
    );
    let view = pool.view();
    assert_eq!(view.primary.url, "http://127.0.0.1:2222");
    assert_eq!(view.replicas.len(), 1);
    assert_eq!(view.replicas[0].url, "http://127.0.0.1:1111");
    assert!(
        !view.replicas[0].healthy,
        "demoted old primary must start unhealthy until probed"
    );
}

#[tokio::test]
async fn test_v16_txn_lock_tx_terminated_and_conflict_lock_log_safety() {
    let storage: Arc<dyn StorageEngine> = PrimaryStorage::open(mem_cfg()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let txn_mgr = TxnManager::new("v16-txn", TxnConfig::default(), storage.clone());
    let tc = TenantContext::default_tenant();

    // 1. lock_tx rejects a killed/terminated transaction cleanly
    let (tok_kill, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    assert!(txn_mgr.kill_tx(tok_kill.tx_id).await.unwrap());
    let err = txn_mgr.lock_tx(tc.tenant_id, tok_kill.tx_id).await;
    assert!(
        matches!(err, Err(DbError::TransactionNotFound(_))),
        "killed tx must be rejected by lock_tx"
    );

    // 2. Failed StrictSnapshot lock/stage conflict must NOT leave a stale (k, None) entry in lock_log
    let sc = TenantScopedStorage::new(storage.clone(), tc.tenant_id);
    let k1 = simpledb_common::codec::encode_row_key(tc.tenant_id, 1, &[Datum::Int64(1)]);
    let k2 = simpledb_common::codec::encode_row_key(tc.tenant_id, 1, &[Datum::Int64(2)]);
    let mut seed = txn_mgr
        .begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    seed.put(
        &storage,
        &sc,
        txn_mgr.lock_manager(),
        k1.clone(),
        Bytes::from_static(b"v0"),
    )
    .await
    .unwrap();
    seed.put(
        &storage,
        &sc,
        txn_mgr.lock_manager(),
        k2.clone(),
        Bytes::from_static(b"v0"),
    )
    .await
    .unwrap();
    txn_mgr
        .commit_ephemeral(seed, simpledb_common::Durability::Sync, None)
        .await
        .unwrap();

    let (tok_ss, _) = txn_mgr
        .begin(&tc, IsolationLevel::StrictSnapshot, false)
        .unwrap();
    // Concurrent writer modifies k2 after tok_ss began
    let mut writer = txn_mgr
        .begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    writer
        .put(
            &storage,
            &sc,
            txn_mgr.lock_manager(),
            k2.clone(),
            Bytes::from_static(b"v1"),
        )
        .await
        .unwrap();
    txn_mgr
        .commit_ephemeral(writer, simpledb_common::Durability::Sync, None)
        .await
        .unwrap();

    {
        let mut tx = txn_mgr.lock_tx(tc.tenant_id, tok_ss.tx_id).await.unwrap();
        let wsp = tx.savepoint();
        let lsp = tx.lock_savepoint();
        let conflict = tx
            .lock_and_get_latest(
                &storage,
                &sc,
                txn_mgr.lock_manager(),
                k2.clone(),
                LockMode::Exclusive,
            )
            .await;
        assert!(matches!(conflict, Err(DbError::WriteConflict(_))));
        assert!(
            !tx.held_locks.contains_key(&k2),
            "failed conflict must release newly acquired lock"
        );
        assert!(
            !tx.lock_log.iter().any(|(lk, _)| lk == &k2),
            "failed conflict must remove stale lock_log entry for k2"
        );
        tx.rollback_statement(wsp, lsp, txn_mgr.lock_manager());
    }
    txn_mgr.rollback(tc.tenant_id, tok_ss.tx_id).await.unwrap();
}

#[tokio::test]
async fn test_v16_sql_parser_window_collation_subquery_and_views() {
    let node = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-v16-sql1",
        mem_cfg(),
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let cli = SimpleDbClient::builder(node.url()).build().unwrap();

    // 1. PREPARE validation (bad name rejected, multi-stmt rejected, EXECUTE USING params bound)
    assert!(
        cli.query("PREPARE `bad;name` FROM 'SELECT 1'", vec![])
            .await
            .is_err()
    );
    assert!(
        cli.query("PREPARE p1 FROM 'SELECT ? + ?'; SELECT 1", vec![])
            .await
            .is_err()
    );
    cli.query("PREPARE p_add FROM 'SELECT ? + ? AS s'", vec![])
        .await
        .unwrap();
    let r_exec = cli
        .query("EXECUTE p_add USING 17, 25", vec![])
        .await
        .unwrap();
    assert_eq!(rows_to_json(&r_exec.rows), vec![vec![json!(42)]]);
    // PREPARE / DEALLOCATE rejected under as_of_lsn
    let as_of = r_exec.lsn;
    let prep_asof = cli
        .query_with_opts(
            "PREPARE p_hist FROM 'SELECT 1'",
            vec![],
            QueryOptions {
                as_of_lsn: Some(as_of),
                ..Default::default()
            },
        )
        .await;
    assert!(
        prep_asof.is_err(),
        "PREPARE under as_of_lsn must be rejected"
    );
    cli.query("DEALLOCATE PREPARE p_add", vec![]).await.unwrap();

    // 2. Many MEMBER OF occurrences (iterative rewrite -> no stack overflow)
    let flat_member = (0..200)
        .map(|i| format!("{i} MEMBER OF (JSON_ARRAY(0, 1))"))
        .collect::<Vec<_>>()
        .join(", ");
    let deep_res = cli
        .query(&format!("SELECT {flat_member}"), vec![])
        .await
        .unwrap();
    assert_eq!(deep_res.rows[0].len(), 200);
    assert_eq!(deep_res.rows[0][0], Datum::Bool(true));
    assert_eq!(deep_res.rows[0][2], Datum::Bool(false));

    // 3. DECIMAL(p, s) bounds validation
    assert!(
        cli.query(
            "CREATE TABLE bad_dec1 (id INT PRIMARY KEY, d DECIMAL(39, 2))",
            vec![]
        )
        .await
        .is_err()
    );
    assert!(
        cli.query(
            "CREATE TABLE bad_dec2 (id INT PRIMARY KEY, d DECIMAL(5, 8))",
            vec![]
        )
        .await
        .is_err()
    );
    cli.query(
        "CREATE TABLE ok_dec (id INT PRIMARY KEY, d DECIMAL(29, 4))",
        vec![],
    )
    .await
    .unwrap();

    // 4. FETCH FIRST / OFFSET FETCH NEXT support
    cli.query("CREATE TABLE ff_t (id INT PRIMARY KEY, v INT)", vec![])
        .await
        .unwrap();
    cli.query(
        "INSERT INTO ff_t VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
        vec![],
    )
    .await
    .unwrap();
    let ff1 = cli
        .query(
            "SELECT id FROM ff_t ORDER BY id FETCH FIRST 2 ROWS ONLY",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&ff1.rows),
        vec![vec![json!(1)], vec![json!(2)]]
    );
    let ff2 = cli
        .query(
            "SELECT id FROM ff_t ORDER BY id OFFSET 1 ROW FETCH NEXT 2 ROWS ONLY",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&ff2.rows),
        vec![vec![json!(2)], vec![json!(3)]]
    );

    // 5. Window Float64 precision + Decimal prefix-sum overflow fallback (no panic!)
    cli.query(
        "CREATE TABLE win_f (id INT PRIMARY KEY, x DOUBLE, d DECIMAL(29, 0))",
        vec![],
    )
    .await
    .unwrap();
    cli.query(
        "INSERT INTO win_f VALUES (1, 1e30, 50000000000000000000000000000), (2, 2e30, -50000000000000000000000000000), (3, 3e30, 50000000000000000000000000000)",
        vec![],
    )
    .await
    .unwrap();
    let wf = cli
        .query("SELECT id, SUM(x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM win_f ORDER BY id", vec![])
        .await
        .unwrap();
    let wf_vals: Vec<f64> = wf.rows.iter().map(|r| r[1].as_f64().unwrap()).collect();
    assert!((wf_vals[0] - 1e30).abs() < 1e20);
    assert!((wf_vals[1] - 3e30).abs() < 1e20);
    assert!((wf_vals[2] - 5e30).abs() < 1e20);
    let wd = cli
        .query("SELECT id, SUM(d) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM win_f ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(
        wd.rows.len(),
        3,
        "Decimal window frame near max precision must not panic"
    );

    // 6. Correlated subquery inside GROUP BY aggregate evaluates per-row (not once on grp.first())
    cli.query(
        "CREATE TABLE g_items (id INT PRIMARY KEY, grp INT, k INT)",
        vec![],
    )
    .await
    .unwrap();
    cli.query("CREATE TABLE g_lookup (k INT PRIMARY KEY, w INT)", vec![])
        .await
        .unwrap();
    cli.query(
        "INSERT INTO g_lookup VALUES (1, 10), (2, 100), (3, 1000)",
        vec![],
    )
    .await
    .unwrap();
    cli.query(
        "INSERT INTO g_items VALUES (1, 1, 1), (2, 1, 2), (3, 2, 3)",
        vec![],
    )
    .await
    .unwrap();
    let g_res = cli
        .query(
            "SELECT grp, SUM((SELECT w FROM g_lookup l WHERE l.k = g_items.k)) AS total FROM g_items GROUP BY grp ORDER BY grp",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&g_res.rows),
        vec![vec![json!(1), json!("110")], vec![json!(2), json!("1000")]]
    );

    // 7. Lazy CASE subquery evaluation: untaken branch error must NOT fire
    cli.query("CREATE TABLE lazy_t (id INT PRIMARY KEY, flag INT)", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO lazy_t VALUES (1, 1), (2, 0)", vec![])
        .await
        .unwrap();
    let lazy_res = cli
        .query(
            "SELECT id, CASE WHEN flag = 1 THEN 100 ELSE (SELECT k FROM g_lookup WHERE k = 1) END FROM lazy_t ORDER BY id",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&lazy_res.rows),
        vec![vec![json!(1), json!(100)], vec![json!(2), json!(1)]]
    );
    // Multi-row scalar subquery inside an untaken CASE branch MUST NOT raise SubqueryMoreThanOneRow!
    let lazy_ok = cli
        .query(
            "SELECT id, CASE WHEN flag = 1 THEN 42 ELSE (SELECT w FROM g_lookup) END FROM lazy_t WHERE id = 1",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(rows_to_json(&lazy_ok.rows), vec![vec![json!(1), json!(42)]]);

    // 8. Collation coercibility (`__smdb_col_ci`) + IN (SELECT ...) + explicit COLLATE utf8mb4_bin
    cli.query("CREATE TABLE col_ci (id INT PRIMARY KEY, name VARCHAR(32) COLLATE utf8mb4_0900_ai_ci, INDEX idx_ci (name))", vec![]).await.unwrap();
    cli.query("CREATE TABLE col_bin (id INT PRIMARY KEY, name VARCHAR(32) COLLATE utf8mb4_bin, INDEX idx_bin (name))", vec![]).await.unwrap();
    cli.query("INSERT INTO col_ci VALUES (1, 'Alice'), (2, 'bob')", vec![])
        .await
        .unwrap();
    cli.query(
        "INSERT INTO col_bin VALUES (1, 'ALICE'), (2, 'Alice')",
        vec![],
    )
    .await
    .unwrap();
    // Explicit COLLATE utf8mb4_bin must NOT be overridden by CI subquery (`'Alice'` != `'ALICE'`)
    let r_exp = cli
        .query("SELECT id FROM col_bin WHERE name COLLATE utf8mb4_bin = (SELECT name FROM col_ci WHERE id = 1)", vec![])
        .await
        .unwrap();
    assert_eq!(rows_to_json(&r_exp.rows), vec![vec![json!(2)]]);
    // CI column IN (SELECT ...) matches case-insensitively
    let r_in = cli
        .query("SELECT id FROM col_ci WHERE name IN (SELECT name FROM col_bin WHERE id = 1) ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(rows_to_json(&r_in.rows), vec![vec![json!(1)]]);

    // 9. View CTE scope isolation: outer CTE shadowing base table inside VIEW must NOT hijack view
    cli.query("CREATE TABLE v_base (id INT PRIMARY KEY, v INT)", vec![])
        .await
        .unwrap();
    cli.query("INSERT INTO v_base VALUES (1, 777)", vec![])
        .await
        .unwrap();
    cli.query(
        "CREATE VIEW v_over_base AS SELECT id, v FROM v_base",
        vec![],
    )
    .await
    .unwrap();
    let r_view = cli
        .query(
            "WITH v_base AS (SELECT 99 AS id, 0 AS v) SELECT id, v FROM v_over_base",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(rows_to_json(&r_view.rows), vec![vec![json!(1), json!(777)]]);

    // 10. CTE / derived JSON key join matches structurally equal JSON objects
    cli.query("CREATE TABLE j_left (id INT PRIMARY KEY, doc JSON)", vec![])
        .await
        .unwrap();
    cli.query(
        "CREATE TABLE j_right (id INT PRIMARY KEY, doc JSON)",
        vec![],
    )
    .await
    .unwrap();
    cli.query("INSERT INTO j_left VALUES (1, '{\"a\":1,\"b\":2}')", vec![])
        .await
        .unwrap();
    cli.query(
        "INSERT INTO j_right VALUES (10, '{\"b\":2,\"a\":1}')",
        vec![],
    )
    .await
    .unwrap();
    let r_jjoin = cli
        .query(
            "WITH jl AS (SELECT id, doc FROM j_left), jr AS (SELECT id, doc FROM j_right) SELECT jl.id, jr.id FROM jl JOIN jr ON jl.doc = jr.doc",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(rows_to_json(&r_jjoin.rows), vec![vec![json!(1), json!(10)]]);

    node.shutdown().await;
}

#[tokio::test]
async fn test_v16_sql_dml_ddl_fk_indexes_triggers_and_locking() {
    let storage: Arc<dyn StorageEngine> = PrimaryStorage::open(mem_cfg()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let txn_mgr = TxnManager::new(
        "v16-dml",
        TxnConfig {
            lock_wait_timeout_ms: 120,
            ..TxnConfig::default()
        },
        storage.clone(),
    );
    let catalog = CatalogManager::new(storage.clone());
    let sql = SqlEngine::new(
        storage.clone(),
        txn_mgr.clone(),
        catalog,
        tenants,
        4096,
        500,
    );
    let tc = TenantContext::default_tenant();
    let qopt = |tx_id| QueryRequestOpts {
        tx_id,
        ..Default::default()
    };

    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE lk_t (id INT PRIMARY KEY, v INT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "INSERT INTO lk_t VALUES (1, 10), (2, 20)",
        &[],
    )
    .await
    .unwrap();

    // 1. SELECT ... FOR UPDATE / FOR SHARE & ANALYZE rejected in read_only tx
    let (ro_tok, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, true)
        .unwrap();
    assert!(matches!(
        sql.execute(
            &tc,
            qopt(Some(ro_tok.tx_id)),
            "SELECT * FROM lk_t WHERE id = 1 FOR UPDATE",
            &[]
        )
        .await,
        Err(DbError::ReadOnly)
    ));
    assert!(matches!(
        sql.execute(
            &tc,
            qopt(Some(ro_tok.tx_id)),
            "SELECT * FROM lk_t WHERE id = 1 FOR SHARE",
            &[]
        )
        .await,
        Err(DbError::ReadOnly)
    ));
    assert!(matches!(
        sql.execute(&tc, qopt(Some(ro_tok.tx_id)), "ANALYZE TABLE lk_t", &[])
            .await,
        Err(DbError::ReadOnly)
    ));
    txn_mgr.rollback(tc.tenant_id, ro_tok.tx_id).await.unwrap();

    // 2. SELECT ... FOR UPDATE acquires table Shared schema lock, blocking concurrent DROP TABLE
    let (rw_tok, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    sql.execute(
        &tc,
        qopt(Some(rw_tok.tx_id)),
        "SELECT * FROM lk_t WHERE id = 1 FOR UPDATE",
        &[],
    )
    .await
    .unwrap();
    let drop_err = sql.execute(&tc, qopt(None), "DROP TABLE lk_t", &[]).await;
    assert!(
        drop_err.is_err(),
        "DROP TABLE must block/timeout while another tx holds FOR UPDATE schema lock"
    );
    txn_mgr.rollback(tc.tenant_id, rw_tok.tx_id).await.unwrap();

    // 3. Strict DML LIMIT rejects negative / NULL / non-integer limits
    assert!(
        sql.execute(&tc, qopt(None), "UPDATE lk_t SET v = 1 LIMIT -1", &[])
            .await
            .is_err()
    );
    assert!(
        sql.execute(&tc, qopt(None), "DELETE FROM lk_t LIMIT NULL", &[])
            .await
            .is_err()
    );
    assert!(
        sql.execute(&tc, qopt(None), "DELETE FROM lk_t LIMIT 'abc'", &[])
            .await
            .is_err()
    );

    // 4. Multi-table DELETE ... JOIN with 1:N join (2-phase validation + no duplicate delete corruption)
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE del_p (id INT PRIMARY KEY, k INT, INDEX idx_k (k))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE del_c (id INT PRIMARY KEY, pid INT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "INSERT INTO del_p VALUES (1, 100), (2, 200)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "INSERT INTO del_c VALUES (10, 1), (11, 1), (12, 1)",
        &[],
    )
    .await
    .unwrap();
    let del_out = sql
        .execute(
            &tc,
            qopt(None),
            "DELETE del_p FROM del_p JOIN del_c ON del_p.id = del_c.pid",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(del_out.rows_affected, 1);
    let rem = sql
        .execute(&tc, qopt(None), "SELECT id FROM del_p ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(rows_to_json(&rem.rows), vec![vec![json!(2)]]);

    // 5. Inverted index validation (reject non-JSON & multi-col), object wildcard, JSON scalar strings, nested MV array
    assert!(
        sql.execute(
            &tc,
            qopt(None),
            "CREATE TABLE bad_inv1 (id INT PRIMARY KEY, s VARCHAR(32), KEY i_s (s) USING INVERTED)",
            &[]
        )
        .await
        .is_err()
    );
    assert!(sql.execute(&tc, qopt(None), "CREATE TABLE bad_inv2 (id INT PRIMARY KEY, a JSON, b JSON, KEY i_ab (a, b) USING INVERTED)", &[]).await.is_err());
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE inv_t (id INT PRIMARY KEY, j JSON, KEY i_j (j) USING INVERTED)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE inv_plain (id INT PRIMARY KEY, j JSON)",
        &[],
    )
    .await
    .unwrap();
    let jrows = [
        (
            1,
            r#"{"obj":{"a":1,"b":2},"tags":["123","true","Alpha"],"val":"123"}"#,
        ),
        (2, r#"{"obj":{"a":2,"b":3},"tags":["beta"],"val":"alpha"}"#),
    ];
    for (id, j) in jrows {
        sql.execute(
            &tc,
            qopt(None),
            &format!("INSERT INTO inv_t VALUES ({id}, '{j}')"),
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            qopt(None),
            &format!("INSERT INTO inv_plain VALUES ({id}, '{j}')"),
            &[],
        )
        .await
        .unwrap();
    }
    for pred in [
        "JSON_EXTRACT(j, '$.obj.*') = CAST('[1, 2]' AS JSON)",
        "j->>'$.val' = '123'",
        "j->>'$.val' COLLATE utf8mb4_bin = 'ALPHA'",
        "JSON_CONTAINS(j, '\"123\"', '$.tags')",
    ] {
        let a = sql
            .execute(
                &tc,
                qopt(None),
                &format!("SELECT id FROM inv_t WHERE {pred} ORDER BY id"),
                &[],
            )
            .await
            .unwrap();
        let b = sql
            .execute(
                &tc,
                qopt(None),
                &format!("SELECT id FROM inv_plain WHERE {pred} ORDER BY id"),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(
            rows_to_json(&a.rows),
            rows_to_json(&b.rows),
            "inverted index mismatch for predicate: {pred}"
        );
    }
    // Nested multi-valued array index vs unindexed oracle
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE mv_t (id INT PRIMARY KEY, j JSON, INDEX i_mv ((CAST(j->'$.a' AS UNSIGNED ARRAY))))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE mv_plain (id INT PRIMARY KEY, j JSON)",
        &[],
    )
    .await
    .unwrap();
    for (id, j) in [(1, r#"{"a":[[1,2],[3]]}"#), (2, r#"{"a":[4,5]}"#)] {
        sql.execute(
            &tc,
            qopt(None),
            &format!("INSERT INTO mv_t VALUES ({id}, '{j}')"),
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            qopt(None),
            &format!("INSERT INTO mv_plain VALUES ({id}, '{j}')"),
            &[],
        )
        .await
        .unwrap();
    }
    let mv_idx = sql
        .execute(
            &tc,
            qopt(None),
            "SELECT id FROM mv_t WHERE JSON_CONTAINS(j->'$.a', '2') ORDER BY id",
            &[],
        )
        .await
        .unwrap();
    let mv_pln = sql
        .execute(
            &tc,
            qopt(None),
            "SELECT id FROM mv_plain WHERE JSON_CONTAINS(j->'$.a', '2') ORDER BY id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(rows_to_json(&mv_idx.rows), rows_to_json(&mv_pln.rows));
    assert_eq!(rows_to_json(&mv_idx.rows), vec![vec![json!(1)]]);

    // 6. ALTER TABLE MODIFY COLUMN: reject gen col modification, rebuild virtual gen col index, validate FK collation change
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE gen_t (id INT PRIMARY KEY, a INT, v INT GENERATED ALWAYS AS (a * 2) VIRTUAL, INDEX idx_v (v))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "INSERT INTO gen_t (id, a) VALUES (1, 5), (2, 10)",
        &[],
    )
    .await
    .unwrap();
    assert!(
        sql.execute(
            &tc,
            qopt(None),
            "ALTER TABLE gen_t MODIFY COLUMN v BIGINT",
            &[]
        )
        .await
        .is_err()
    );
    sql.execute(
        &tc,
        qopt(None),
        "ALTER TABLE gen_t MODIFY COLUMN a BIGINT",
        &[],
    )
    .await
    .unwrap();
    let gr = sql
        .execute(&tc, qopt(None), "SELECT id FROM gen_t WHERE v = 20", &[])
        .await
        .unwrap();
    assert_eq!(rows_to_json(&gr.rows), vec![vec![json!(2)]]);

    // Inbound FK validation when tightening parent column collation from CI to BIN
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE fk_col_p (k VARCHAR(16) COLLATE utf8mb4_0900_ai_ci PRIMARY KEY)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE fk_col_c (id INT PRIMARY KEY, pk VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, FOREIGN KEY (pk) REFERENCES fk_col_p(k))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopt(None), "INSERT INTO fk_col_p VALUES ('ABC')", &[])
        .await
        .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "INSERT INTO fk_col_c VALUES (1, 'abc')",
        &[],
    )
    .await
    .unwrap();
    assert!(
        sql.execute(
            &tc,
            qopt(None),
            "ALTER TABLE fk_col_p MODIFY COLUMN k VARCHAR(16) COLLATE utf8mb4_bin",
            &[]
        )
        .await
        .is_err(),
        "tightening parent FK collation from CI to BIN must fail when child holds case-differing 'abc'"
    );

    // 7. Self-referencing ON UPDATE CASCADE + Multi-FK same-child->same-parent ON UPDATE CASCADE
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE emp (id INT PRIMARY KEY, mgr_id INT, FOREIGN KEY (mgr_id) REFERENCES emp(id) ON UPDATE CASCADE)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "INSERT INTO emp VALUES (1, 1), (2, 1)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopt(None), "UPDATE emp SET id = 10 WHERE id = 1", &[])
        .await
        .unwrap();
    let emp_rows = sql
        .execute(
            &tc,
            qopt(None),
            "SELECT id, mgr_id FROM emp ORDER BY id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&emp_rows.rows),
        vec![vec![json!(2), json!(10)], vec![json!(10), json!(10)]]
    );

    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE mf_p (id INT PRIMARY KEY)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE mf_c (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a) REFERENCES mf_p(id) ON UPDATE CASCADE, FOREIGN KEY (b) REFERENCES mf_p(id) ON UPDATE CASCADE)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopt(None), "INSERT INTO mf_p VALUES (1)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopt(None), "INSERT INTO mf_c VALUES (1, 1, 1)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopt(None), "UPDATE mf_p SET id = 99 WHERE id = 1", &[])
        .await
        .unwrap();
    let mf_rows = sql
        .execute(&tc, qopt(None), "SELECT id, a, b FROM mf_c", &[])
        .await
        .unwrap();
    assert_eq!(
        rows_to_json(&mf_rows.rows),
        vec![vec![json!(1), json!(99), json!(99)]]
    );

    // 8. DROP TABLE child, parent inside one statement succeeds (sees in-tx dropped child)
    sql.execute(&tc, qopt(None), "DROP TABLE mf_c, mf_p", &[])
        .await
        .unwrap();

    // 9. CREATE TRIGGER commits the interactive transaction; subsequent writes observe it.
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE trig_src (id INT PRIMARY KEY)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopt(None),
        "CREATE TABLE trig_log (v INT PRIMARY KEY)",
        &[],
    )
    .await
    .unwrap();
    let (ttok, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    sql.execute(
        &tc,
        qopt(Some(ttok.tx_id)),
        "CREATE TRIGGER tr_ins AFTER INSERT ON trig_src FOR EACH ROW INSERT INTO trig_log VALUES (NEW.id)",
        &[],
    )
    .await
    .unwrap();
    let (ttok, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    sql.execute(
        &tc,
        qopt(Some(ttok.tx_id)),
        "INSERT INTO trig_src VALUES (77)",
        &[],
    )
    .await
    .unwrap();
    let tlog = sql
        .execute(&tc, qopt(Some(ttok.tx_id)), "SELECT v FROM trig_log", &[])
        .await
        .unwrap();
    assert_eq!(rows_to_json(&tlog.rows), vec![vec![json!(77)]]);
    txn_mgr
        .commit(
            tc.tenant_id,
            ttok.tx_id,
            simpledb_common::Durability::Sync,
            None,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn test_v16_server_router_migration_and_cross_cell_idempotency() {
    let topo_dir = tempfile::tempdir().unwrap();
    let topo_cfg = ObjectStoreConfig::LocalFs {
        root: topo_dir.path().to_string_lossy().into(),
    };
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm-v16".into()),
    };

    let cell1 = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-1",
        mem_cfg(),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let cell2 = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-2",
        mem_cfg(),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions::default(),
    )
    .await
    .unwrap();

    // Two routers sharing object-store topology: router_a performs cutover, router_b has stale cache!
    let router_a = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        cell1.url(),
        vec![],
        RouterOptions {
            admin_token: Some("radm-v16".into()),
            auth_enabled: true,
            topology_storage: Some(topo_cfg.clone()),
            default_cell_id: Some("cell-1".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let http = reqwest::Client::new();
    // Register cell-2 on router_a BEFORE router_b starts, so both routers start knowing cell-1 & cell-2
    let add_c2 = http
        .post(format!("{}/v1/router/cells", router_a.url()))
        .bearer_auth("radm-v16")
        .json(&json!({ "cell_id": "cell-2", "primary_url": cell2.url(), "replica_urls": [] }))
        .send()
        .await
        .unwrap();
    assert_eq!(add_c2.status(), 201);

    let router_b = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        cell1.url(),
        vec![],
        RouterOptions {
            admin_token: Some("radm-v16".into()),
            auth_enabled: true,
            topology_storage: Some(topo_cfg.clone()),
            default_cell_id: Some("cell-1".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Create tenant on cell-1
    let ct: Value = http
        .post(format!("{}/v1/admin/tenants", cell1.url()))
        .bearer_auth("adm-v16")
        .json(&json!({ "slug": "acme" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let api_key = ct["initial_api_key"].as_str().unwrap().to_string();

    // 1. Primary enforces X-DB-Min-LSN on /v1/tx/begin AND /v1/tx/batch
    let future_begin = http
        .post(format!("{}/v1/tx/begin", cell1.url()))
        .header("x-db-tenant", "acme")
        .header("x-db-min-lsn", "999999999")
        .bearer_auth(&api_key)
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        future_begin.status(),
        503,
        "/v1/tx/begin on primary must reject future X-DB-Min-LSN"
    );
    let future_batch = http
        .post(format!("{}/v1/tx/batch", cell1.url()))
        .header("x-db-tenant", "acme")
        .header("x-db-min-lsn", "999999999")
        .bearer_auth(&api_key)
        .json(&json!({ "statements": [{ "sql": "SELECT 1" }] }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        future_batch.status(),
        503,
        "/v1/tx/batch on primary must reject future X-DB-Min-LSN"
    );

    // 2. Seed table and commit an interactive tx with Idempotency-Key on cell-1
    let cli1 = SimpleDbClient::builder(cell1.url())
        .tenant("acme")
        .api_key(api_key.clone())
        .build()
        .unwrap();
    cli1.query("CREATE TABLE items (id INT PRIMARY KEY, v INT)", vec![])
        .await
        .unwrap();
    let beg: Value = http
        .post(format!("{}/v1/tx/begin", cell1.url()))
        .header("x-db-tenant", "acme")
        .bearer_auth(&api_key)
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_id = beg["tx_id"].as_str().unwrap().to_string();
    let q_tx = http
        .post(format!("{}/v1/query", cell1.url()))
        .header("x-db-tenant", "acme")
        .bearer_auth(&api_key)
        .json(&json!({ "sql": "INSERT INTO items VALUES (1, 100)", "tx_id": tx_id }))
        .send()
        .await
        .unwrap();
    assert_eq!(q_tx.status(), 200);
    let c1_resp = http
        .post(format!("{}/v1/tx/commit", cell1.url()))
        .header("x-db-tenant", "acme")
        .header("idempotency-key", "cross-cell-idem-1")
        .bearer_auth(&api_key)
        .json(&json!({ "tx_id": tx_id }))
        .send()
        .await
        .unwrap();
    assert_eq!(c1_resp.status(), 200);
    assert!(
        cell1.state.idem_locks.is_empty(),
        "idem_locks must be empty after commit completes"
    );

    // 3. Live migrate `acme` from cell-1 -> cell-2 via router_a
    let mig_resp = http
        .post(format!("{}/v1/admin/migrations", cell1.url()))
        .bearer_auth("adm-v16")
        .json(&json!({
            "tenant_slug": "acme",
            "target_cell_id": "cell-2",
            "target_primary_url": cell2.url(),
            "router_url": router_a.url(),
            "target_admin_token": "adm-v16",
            "router_admin_token": "radm-v16"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mig_resp.status(), 200);

    // 4. Stale router_b immediately recovers on cell-1's 403 TenantSuspended and succeeds on cell-2 on the VERY FIRST request!
    let rb_cli = SimpleDbClient::builder(router_b.url())
        .tenant("acme")
        .api_key(api_key.clone())
        .build()
        .unwrap();
    let rb_q = rb_cli
        .query("SELECT id, v FROM items", vec![])
        .await
        .unwrap();
    assert_eq!(rows_to_json(&rb_q.rows), vec![vec![json!(1), json!(100)]]);

    // 5. Cross-cell /v1/tx/commit idempotency replay: replay cell-1's tx_id + Idempotency-Key directly against cell-2!
    let c2_replay = http
        .post(format!("{}/v1/tx/commit", cell2.url()))
        .header("x-db-tenant", "acme")
        .header("idempotency-key", "cross-cell-idem-1")
        .bearer_auth(&api_key)
        .json(&json!({ "tx_id": tx_id }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        c2_replay.status(),
        200,
        "cross-cell tx/commit idempotency replay must succeed"
    );
    assert_eq!(
        c2_replay
            .headers()
            .get("x-idempotency-replayed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );

    // 6. Live migration rejects Suspended source tenant (acme is now Suspended on cell-1)
    let mig_suspended = http
        .post(format!("{}/v1/admin/migrations", cell1.url()))
        .bearer_auth("adm-v16")
        .json(&json!({
            "tenant_slug": "acme",
            "target_cell_id": "cell-2",
            "target_primary_url": cell2.url(),
            "router_url": router_a.url(),
            "target_admin_token": "adm-v16",
            "router_admin_token": "radm-v16"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        mig_suspended.status(),
        400,
        "live migration of Suspended tenant must be rejected"
    );

    // 7. Ambiguous cutover failure (unreachable router) must keep Source in MigratingReadOnly (no active-active split-brain!)
    let ct2: Value = http
        .post(format!("{}/v1/admin/tenants", cell1.url()))
        .bearer_auth("adm-v16")
        .json(&json!({ "slug": "beta" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let beta_key = ct2["initial_api_key"].as_str().unwrap().to_string();
    let beta_cli = SimpleDbClient::builder(cell1.url())
        .tenant("beta")
        .api_key(beta_key)
        .build()
        .unwrap();
    beta_cli
        .query("CREATE TABLE bt (id INT PRIMARY KEY)", vec![])
        .await
        .unwrap();
    let mig_ambig = http
        .post(format!("{}/v1/admin/migrations", cell1.url()))
        .bearer_auth("adm-v16")
        .json(&json!({
            "tenant_slug": "beta",
            "target_cell_id": "cell-2",
            "target_primary_url": cell2.url(),
            "router_url": "http://127.0.0.1:1",
            "target_admin_token": "adm-v16"
        }))
        .send()
        .await
        .unwrap();
    assert!(!mig_ambig.status().is_success());
    let beta_src = cell1
        .state
        .sql()
        .tenants()
        .get_tenant("beta")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        beta_src.status,
        TenantStatus::MigratingReadOnly,
        "ambiguous cutover failure must keep Source in MigratingReadOnly instead of blindly reverting to Active"
    );

    // 8. Stale migration job_id fencing token on /internal/tenant/import is rejected
    let beta_meta = cell2
        .state
        .sql()
        .tenants()
        .get_tenant("beta")
        .await
        .unwrap()
        .unwrap();
    let stale_imp = http
        .post(format!("{}/internal/tenant/import", cell2.url()))
        .bearer_auth("adm-v16")
        .json(&json!({
            "meta": beta_meta,
            "source_tenant_id": beta_meta.tenant_id,
            "changes": [],
            "activate": false,
            "reset": false,
            "job_id": "stale-old-job-id"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        stale_imp.status(),
        503,
        "stale import job_id must be fenced with 503 ServerBusy"
    );

    // 9. PITR clone cleans up cleanly on empty as_of_lsn=0 failure (no leaked Suspended tenant)
    let bad_clone = http
        .post(format!("{}/v1/admin/pitr/clone", cell2.url()))
        .bearer_auth("adm-v16")
        .json(&json!({ "source_tenant": "acme", "target_tenant": "acme_ghost", "as_of_lsn": 0 }))
        .send()
        .await
        .unwrap();
    assert!(!bad_clone.status().is_success());
    assert!(
        cell2
            .state
            .sql()
            .tenants()
            .get_tenant("acme_ghost")
            .await
            .unwrap()
            .is_none()
    );

    // 10. Verify /v1/schema pinned snapshot & tx_batch with valid X-DB-Min-LSN succeed
    let _ = rb_cli
        .tx_batch(
            vec![Statement::new("INSERT INTO items VALUES (2, 200)", vec![])],
            TxOptions::default(),
        )
        .await
        .unwrap();
    let schema_resp = http
        .get(format!("{}/v1/schema", router_b.url()))
        .header("x-db-tenant", "acme")
        .bearer_auth(&api_key)
        .send()
        .await
        .unwrap();
    assert_eq!(schema_resp.status(), 200);
    let schema_json: Value = schema_resp.json().await.unwrap();
    assert_eq!(schema_json["tables"].as_array().unwrap().len(), 1);

    // Keep Duration imported cleanly if needed
    let _ = Duration::from_millis(1);
    router_b.shutdown().await;
    router_a.shutdown().await;
    cell2.shutdown().await;
    cell1.shutdown().await;
}
