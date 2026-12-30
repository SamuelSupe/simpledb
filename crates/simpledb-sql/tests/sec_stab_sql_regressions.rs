use simpledb_catalog::{CatalogManager, PartitionSpec, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{
    ColumnFlags, Datum, DbError, Durability, IsolationLevel, Privilege, RbacGrant, TenantContext,
};
use simpledb_sql::qos::{ActiveQueryMeta, StatementDigestRow, StatementStatsProvider};
use simpledb_sql::{
    ExecutionOutput, QueryRequestOpts, SqlEngine, StatementKind, classify_sql_ext,
    split_sql_statements_ext,
};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;
use std::sync::Arc;
use std::time::Instant;

async fn setup() -> (Arc<SqlEngine>, TenantContext, Arc<TxnManager>) {
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        ..Default::default()
    };
    let engine = PrimaryStorage::open(scfg).await.unwrap();
    let tenants = TenantRegistry::new(engine.clone());
    tenants.bootstrap().await.unwrap();
    let catalog = CatalogManager::new(engine.clone());
    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone());
    let sql = SqlEngine::new(engine, txn_mgr.clone(), catalog, tenants, 8192, 500);
    (sql, TenantContext::default_tenant(), txn_mgr)
}

fn opts() -> QueryRequestOpts {
    QueryRequestOpts::default()
}

fn opts_sess(sid: uuid::Uuid) -> QueryRequestOpts {
    QueryRequestOpts {
        session_id: Some(sid),
        ..Default::default()
    }
}

async fn exec(sql: &SqlEngine, t: &TenantContext, q: &str) -> ExecutionOutput {
    sql.execute(t, opts(), q, &[])
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {q}\nerr: {e}"))
}

async fn exec_sess(sql: &SqlEngine, t: &TenantContext, sid: uuid::Uuid, q: &str) -> ExecutionOutput {
    sql.execute(t, opts_sess(sid), q, &[])
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {q}\nerr: {e}"))
}

fn rbac_user(base: &TenantContext, principal: &str, grants: Vec<RbacGrant>) -> TenantContext {
    let mut u = base.clone();
    u.principal = principal.into();
    u.enforce_rbac = true;
    u.grants = grants;
    u
}

struct MockStmtStats(Vec<StatementDigestRow>);
impl StatementStatsProvider for MockStmtStats {
    fn snapshot(&self, tenant_filter: Option<&str>, limit: usize) -> Vec<StatementDigestRow> {
        self.0
            .iter()
            .filter(|r| tenant_filter.is_none_or(|t| r.tenant == t))
            .take(limit)
            .cloned()
            .collect()
    }
}

#[test]
fn dberror_size_stays_within_48_bytes() {
    assert!(
        std::mem::size_of::<DbError>() <= 48,
        "DbError grew beyond 48 bytes: {}",
        std::mem::size_of::<DbError>()
    );
}

// ============================================================================
// CRIT-01: LATERAL empty-outer RBAC exfiltration & cyclic-view infinite recursion
// ============================================================================
#[tokio::test]
async fn crit01_lateral_empty_outer_enforces_rbac_gidx_and_view_depth() {
    let (sql, admin, _) = setup().await;
    exec(&sql, &admin, "CREATE DATABASE secret_db").await;
    exec(
        &sql,
        &admin,
        "CREATE TABLE secret_db.secret_table (id INT PRIMARY KEY, token VARCHAR(64), role ENUM('admin','root'))",
    )
    .await;
    exec(
        &sql,
        &admin,
        "CREATE VIEW secret_db.v_secret AS SELECT * FROM secret_db.secret_table",
    )
    .await;
    exec(&sql, &admin, "CREATE VIEW v_cyc AS SELECT * FROM v_cyc").await;

    let zero_priv = rbac_user(&admin, "zero_user", vec![]);

    // Base table exfiltration blocked
    let err = sql
        .execute(
            &zero_priv,
            opts(),
            "SELECT d.* FROM (SELECT 1 AS x WHERE FALSE) e, LATERAL (SELECT * FROM secret_db.secret_table) d",
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DbError::Forbidden(_)), "CRIT-01 base table: {err:?}");

    // View exfiltration blocked (both on view itself and via cross-DB view where user only has view grant)
    let view_only = rbac_user(
        &admin,
        "view_only_user",
        vec![RbacGrant {
            database: "secret_db".into(),
            table: "v_secret".into(),
            privileges: vec![Privilege::Select],
        }],
    );
    let err_v = sql
        .execute(
            &view_only,
            opts(),
            "SELECT d.* FROM (SELECT 1 AS x WHERE FALSE) e, LATERAL (SELECT * FROM secret_db.v_secret) d",
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(err_v, DbError::Forbidden(_)), "CRIT-01 underlying table via view: {err_v:?}");

    // Internal __gidx_* blocked
    let err_gidx = sql
        .execute(
            &admin,
            opts(),
            "SELECT d.* FROM (SELECT 1 AS x WHERE FALSE) e, LATERAL (SELECT * FROM __gidx_1_idx) d",
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(err_gidx, DbError::Forbidden(_)), "CRIT-01 __gidx_*: {err_gidx:?}");

    // Cyclic view in empty LATERAL fails promptly (no infinite recursion)
    let err_cyc = sql
        .execute(
            &admin,
            opts(),
            "SELECT * FROM (SELECT 1 AS x WHERE FALSE) e, LATERAL (SELECT * FROM v_cyc) d",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err_cyc, DbError::SemanticError(_) | DbError::QueryLimitExceeded(_)),
        "CRIT-01 cyclic view must error cleanly: {err_cyc:?}"
    );
}

// ============================================================================
// CRIT-02: EXPLAIN view RBAC bypass, NestedJoin/JsonTable RBAC & cyclic view DoS
// ============================================================================
#[tokio::test]
async fn crit02_explain_enforces_view_rbac_nested_join_json_table_and_depth() {
    let (sql, admin, _) = setup().await;
    exec(&sql, &admin, "CREATE DATABASE victim_db").await;
    exec(&sql, &admin, "CREATE DATABASE my_db").await;
    exec(
        &sql,
        &admin,
        "CREATE TABLE victim_db.secrets (id INT PRIMARY KEY, secret_col VARCHAR(64), INDEX idx_s (secret_col))",
    )
    .await;
    exec(&sql, &admin, "CREATE TABLE my_db.pub_t (id INT PRIMARY KEY)").await;
    exec(&sql, &admin, "CREATE VIEW my_db.v_loop AS SELECT * FROM my_db.v_loop").await;

    let attacker = rbac_user(
        &admin,
        "attacker",
        vec![RbacGrant {
            database: "my_db".into(),
            table: "*".into(),
            privileges: vec![Privilege::Select, Privilege::Ddl],
        }],
    );

    exec(
        &sql,
        &attacker,
        "CREATE VIEW my_db.v_leak AS SELECT * FROM victim_db.secrets WHERE secret_col = 'probe'",
    )
    .await;

    // EXPLAIN on view pointing to unauthorized table MUST fail with Forbidden
    let err_v = sql
        .execute(&attacker, opts(), "EXPLAIN SELECT * FROM my_db.v_leak", &[])
        .await
        .unwrap_err();
    assert!(matches!(err_v, DbError::Forbidden(_)), "CRIT-02 view EXPLAIN bypass: {err_v:?}");

    // EXPLAIN on NestedJoin hiding unauthorized table MUST fail with Forbidden
    let err_nj = sql
        .execute(
            &attacker,
            opts(),
            "EXPLAIN SELECT * FROM my_db.pub_t a JOIN (my_db.pub_t b JOIN victim_db.secrets s ON b.id = s.id) ON a.id = b.id",
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(err_nj, DbError::Forbidden(_)), "CRIT-02 NestedJoin EXPLAIN bypass: {err_nj:?}");

    // EXPLAIN on JSON_TABLE with subquery referencing unauthorized table MUST fail with Forbidden
    let err_jt = sql
        .execute(
            &attacker,
            opts(),
            "EXPLAIN SELECT * FROM JSON_TABLE((SELECT secret_col FROM victim_db.secrets LIMIT 1), '$' COLUMNS (v INT PATH '$.a')) jt",
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(err_jt, DbError::Forbidden(_)), "CRIT-02 JSON_TABLE EXPLAIN bypass: {err_jt:?}");

    // Cyclic view in EXPLAIN terminates promptly with depth/limit error
    let err_cyc = sql
        .execute(&admin, opts(), "EXPLAIN SELECT * FROM my_db.v_loop", &[])
        .await
        .unwrap_err();
    assert!(
        matches!(err_cyc, DbError::SemanticError(_) | DbError::QueryLimitExceeded(_)),
        "CRIT-02 cyclic view EXPLAIN must fail cleanly: {err_cyc:?}"
    );
}

// ============================================================================
// CRIT-03: CTE shadowing RBAC bypass in rewrite_select_defaults & enrich_select_columns
// ============================================================================
#[tokio::test]
async fn crit03_cte_shadowing_never_leaks_defaults_or_column_metadata() {
    let (sql, admin, _) = setup().await;
    exec(
        &sql,
        &admin,
        "CREATE TABLE secrets (id INT PRIMARY KEY, api_token VARCHAR(64) DEFAULT 'top-secret-token-999', role ENUM('superadmin','root') NOT NULL)",
    )
    .await;

    let zero_priv = rbac_user(&admin, "zero_user", vec![]);

    // 1. DEFAULT(api_token) via CTE shadowing MUST NOT return 'top-secret-token-999'
    let def_res = sql
        .execute(
            &zero_priv,
            opts(),
            "WITH secrets AS (SELECT 1 AS dummy) SELECT DEFAULT(api_token) FROM secrets",
            &[],
        )
        .await;
    match def_res {
        Err(_) => {} // expected: DEFAULT() not rewritten -> evaluation error
        Ok(out) => {
            for r in &out.rows {
                for c in r {
                    assert_ne!(
                        c.as_str(),
                        Some("top-secret-token-999"),
                        "CRIT-03 leaked unauthorized table DEFAULT value!"
                    );
                }
            }
        }
    }

    // 2. Column metadata enrichment via CTE shadowing MUST NOT leak ENUM, org_table, or PK flags
    let meta_out = exec(
        &sql,
        &zero_priv,
        "WITH secrets AS (SELECT 1 AS id, 1 AS api_token, 1 AS role) SELECT * FROM secrets",
    )
    .await;
    assert_eq!(meta_out.columns.len(), 3);
    for col in &meta_out.columns {
        assert_ne!(
            col.org_table.as_deref(),
            Some("secrets"),
            "CRIT-03 leaked org_table from unauthorized base table: {col:?}"
        );
        assert!(
            !col.data_type.to_ascii_uppercase().contains("SUPERADMIN"),
            "CRIT-03 leaked ENUM variants from unauthorized base table: {col:?}"
        );
        assert_eq!(
            col.flags & ColumnFlags::PRI_KEY,
            0,
            "CRIT-03 leaked PRI_KEY flag from unauthorized base table: {col:?}"
        );
    }
}

// ============================================================================
// CRIT-04: __gidx_* internal guard across all ExtraCommand DDL & ANALYZE TABLE
// ============================================================================
#[tokio::test]
async fn crit04_extra_command_ddl_and_analyze_block_internal_gidx() {
    let (sql, admin, _) = setup().await;
    exec(&sql, &admin, "CREATE TABLE normal_t (id INT PRIMARY KEY)").await;

    for bad_sql in [
        "ALTER TABLE `__gidx_101_idx` DISABLE KEYS",
        "ALTER TABLE `__gidx_101_idx` ENABLE KEYS",
        "ALTER TABLE `__gidx_101_idx` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci",
        "ALTER TABLE `__gidx_101_idx` ALTER INDEX idx INVISIBLE",
        "ALTER TABLE `__gidx_101_idx` TRUNCATE PARTITION p0",
        "ALTER TABLE `__gidx_101_idx` DROP PARTITION p0",
        "ALTER TABLE `__gidx_101_idx` ADD PARTITION (PARTITION p1 VALUES LESS THAN (10))",
        "ANALYZE TABLE `__gidx_101_idx`",
        "ANALYZE TABLE normal_t, `__gidx_101_idx`",
    ] {
        let err = sql.execute(&admin, opts(), bad_sql, &[]).await.unwrap_err();
        assert!(
            matches!(err, DbError::Forbidden(_)),
            "CRIT-04 `{bad_sql}` must be Forbidden, got: {err:?}"
        );
    }

    // Bare ANALYZE TABLE succeeds on normal_t and never surfaces __gidx_* tables
    let an = exec(&sql, &admin, "ANALYZE TABLE").await;
    assert!(
        an.rows
            .iter()
            .all(|r| !r[0].to_string_lossy().unwrap_or_default().contains("__gidx_")),
        "CRIT-04 bare ANALYZE TABLE leaked __gidx_*: {:?}",
        an.rows
    );
}

// ============================================================================
// CRIT-05: PREPARE/describe_prepared_sql CTE bomb & DAG view memoization
// ============================================================================
#[tokio::test]
async fn crit05_describe_caps_cte_col_explosion_and_memoizes_dag_views() {
    let (sql, admin, _) = setup().await;

    // Vector A: Zero-table CTE column-multiplication bomb rejected immediately
    let mut bomb = String::from("WITH c0 AS (SELECT 1 a,1 b,1 c,1 d,1 e,1 f,1 g,1 h,1 i,1 j)");
    for k in 1..=12 {
        bomb.push_str(&format!(
            ", c{k} AS (SELECT * FROM c{} t1, c{} t2, c{} t3, c{} t4)",
            k - 1,
            k - 1,
            k - 1,
            k - 1
        ));
    }
    bomb.push_str(" SELECT * FROM c12");
    let t0 = Instant::now();
    let err = sql
        .describe_prepared_sql(&admin, "default", &bomb, None)
        .await
        .unwrap_err();
    assert!(
        matches!(err, DbError::QueryLimitExceeded(_)),
        "CRIT-05 CTE bomb must hit QueryLimitExceeded, got: {err:?}"
    );
    assert!(t0.elapsed().as_secs() < 2, "CRIT-05 CTE bomb took too long: {:?}", t0.elapsed());

    // Vector B: 10-level DAG of views (4^10 = 1,048,576 paths without memoization!)
    exec(&sql, &admin, "CREATE TABLE dag_base (x INT PRIMARY KEY)").await;
    exec(&sql, &admin, "CREATE VIEW dag_v0 AS SELECT x FROM dag_base").await;
    for i in 1..=10 {
        exec(
            &sql,
            &admin,
            &format!(
                "CREATE VIEW dag_v{i} AS SELECT a.x FROM dag_v{p} a JOIN dag_v{p} b ON a.x = b.x JOIN dag_v{p} c ON a.x = c.x JOIN dag_v{p} d ON a.x = d.x",
                p = i - 1
            ),
        )
        .await;
    }
    let t1 = Instant::now();
    let (_, cols) = sql
        .describe_prepared_sql(&admin, "default", "SELECT * FROM dag_v10", None)
        .await
        .expect("CRIT-05 memoized DAG view must bind cleanly in O(V)");
    assert_eq!(cols.len(), 1);
    assert!(
        t1.elapsed().as_secs() < 2,
        "CRIT-05 DAG view describe must be O(V), took {:?}",
        t1.elapsed()
    );

    // INFORMATION_SCHEMA.COLUMNS across all 11 DAG views must also be O(V) fast
    let t2 = Instant::now();
    let is_cols = exec(
        &sql,
        &admin,
        "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'default' AND table_name = 'dag_v10'",
    )
    .await;
    assert_eq!(is_cols.rows.len(), 1);
    assert!(
        t2.elapsed().as_secs() < 2,
        "CRIT-05 INFORMATION_SCHEMA.COLUMNS on DAG views took {:?}",
        t2.elapsed()
    );
}

// ============================================================================
// CRIT-06: CAST(... AS BINARY(N)) unbounded allocation & DDL BINARY(N) cap
// ============================================================================
#[tokio::test]
async fn crit06_cast_binary_and_ddl_binary_bounds() {
    let (sql, admin, _) = setup().await;

    let err_big = sql
        .execute(&admin, opts(), "SELECT CAST('a' AS BINARY(10000000000))", &[])
        .await
        .unwrap_err();
    assert!(matches!(err_big, DbError::QueryLimitExceeded(_)), "CRIT-06 10G: {err_big:?}");

    let err_max = sql
        .execute(&admin, opts(), "SELECT CAST('a' AS BINARY(18446744073709551615))", &[])
        .await
        .unwrap_err();
    assert!(matches!(err_max, DbError::QueryLimitExceeded(_)), "CRIT-06 u64::MAX: {err_max:?}");

    // Legitimate CAST(... AS BINARY(4)) still pads with NUL bytes
    let ok = exec(&sql, &admin, "SELECT CAST('a' AS BINARY(4))").await;
    assert_eq!(ok.rows[0][0], Datum::Bytes(bytes::Bytes::from_static(b"a\0\0\0")));

    // DDL BINARY(300) rejected (> 255)
    let err_ddl = sql
        .execute(&admin, opts(), "CREATE TABLE bad_bin (id INT PRIMARY KEY, b BINARY(300))", &[])
        .await
        .unwrap_err();
    assert!(matches!(err_ddl, DbError::SemanticError(_)), "CRIT-06 DDL BINARY(300): {err_ddl:?}");
}

// ============================================================================
// CRIT-07: JSON_TABLE zero-clone extraction & bounded JSON multi-match array
// ============================================================================
#[tokio::test]
async fn crit07_json_table_no_clone_amplification() {
    let (sql, admin, _) = setup().await;

    // 14-deep nested object with a 512 KiB leaf string matched via `$**.a**.a**.a`:
    // Without borrowed references, cloning every match would allocate hundreds of MiB.
    let mut tight = admin.clone();
    tight.quota.max_query_memory_bytes = 4 << 20;
    tight.quota.max_tenant_memory_bytes = 16 << 20;

    let res = exec(
        &sql,
        &tight,
        "SELECT COUNT(*) FROM JSON_TABLE(CONCAT('{\"a\":', REPEAT('{\"a\":', 12), '\"', REPEAT('x', 524288), '\"', REPEAT('}', 13)), '$**.a**.a**.a' COLUMNS (v INT PATH '$.z')) jt",
    )
    .await;
    assert!(res.rows[0][0].as_i64().unwrap() > 100);

    // Multi-match JSON column accumulating > 16 MiB must fail cleanly with QueryLimitExceeded
    let err_json = sql
        .execute(
            &tight,
            opts(),
            "SELECT * FROM JSON_TABLE(CONCAT('{\"a\":', REPEAT('{\"a\":', 12), '\"', REPEAT('x', 200000), '\"', REPEAT('}', 13)), '$' COLUMNS (j JSON PATH '$**.a**.a**.a')) jt",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err_json, DbError::QueryLimitExceeded(_)),
        "CRIT-07 JSON multi-match must enforce memory cap: {err_json:?}"
    );
}

// ============================================================================
// HIGH-01, HIGH-02, HIGH-03: Remote panics (Trigger UTF-8, MAKEDATE, FROM_UNIXTIME)
// ============================================================================
#[tokio::test]
async fn high01_02_03_no_panics_in_trigger_utf8_makedate_from_unixtime() {
    let (sql, admin, _) = setup().await;

    // HIGH-01: Multi-byte UTF-8 at byte offset 5 in trigger body
    exec(&sql, &admin, "CREATE TABLE tr_t (id INT PRIMARY KEY)").await;
    exec(
        &sql,
        &admin,
        "CREATE TRIGGER tr_utf8 BEFORE INSERT ON tr_t FOR EACH ROW IF '你' THEN SET NEW.id = 1; END IF",
    )
    .await;
    let st = exec(&sql, &admin, "SHOW TRIGGERS").await;
    assert_eq!(st.rows.len(), 1);
    let sct = exec(&sql, &admin, "SHOW CREATE TRIGGER tr_utf8").await;
    assert_eq!(sct.rows.len(), 1);
    let ist = exec(&sql, &admin, "SELECT trigger_name FROM information_schema.triggers").await;
    assert_eq!(ist.rows.len(), 1);
    assert_eq!(
        simpledb_sql::triggers::format_trigger_body_compound("IF '你' THEN SET NEW.id = 1; END IF"),
        "BEGIN IF '你' THEN SET NEW.id = 1; END IF; END"
    );

    // HIGH-02: MAKEDATE overflow -> NULL (never panics)
    let md = exec(
        &sql,
        &admin,
        "SELECT MAKEDATE(2024, 9223372036854775807), MAKEDATE(2024, 3652426), MAKEDATE(2024, 60)",
    )
    .await;
    assert_eq!(md.rows[0][0], Datum::Null);
    assert_eq!(md.rows[0][1], Datum::Null);
    assert!(matches!(md.rows[0][2], Datum::Date(_)));

    // HIGH-03: FROM_UNIXTIME Decimal overflow -> NULL (never panics)
    let fu = exec(
        &sql,
        &admin,
        "SELECT FROM_UNIXTIME(999999999999999999999999.0), FROM_UNIXTIME(-5.5), FROM_UNIXTIME(1.5)",
    )
    .await;
    assert_eq!(fu.rows[0][0], Datum::Null);
    assert_eq!(fu.rows[0][1], Datum::Null);
    assert!(matches!(fu.rows[0][2], Datum::Timestamp(_)));
}

// ============================================================================
// HIGH-04 & HIGH-05: QUOTE() nesting bomb & JSON_ARRAY_INSERT MAX_FN_ARGS_BYTES
// ============================================================================
#[tokio::test]
async fn high04_05_quote_and_json_array_insert_enforce_memory_caps() {
    let (sql, admin, _) = setup().await;

    // HIGH-04: 26-deep nested QUOTE() amplifies length exponentially; must hit QueryLimitExceeded
    let mut nested = String::from("''''''''");
    for _ in 0..26 {
        nested = format!("QUOTE({nested})");
    }
    let err_q = sql
        .execute(&admin, opts(), &format!("SELECT {nested}"), &[])
        .await
        .unwrap_err();
    assert!(matches!(err_q, DbError::QueryLimitExceeded(_)), "HIGH-04 nested QUOTE: {err_q:?}");

    // HIGH-05: JSON_ARRAY_INSERT must respect MAX_FN_ARGS_BYTES (32 MiB) & MAX_STR_BYTES (16 MiB)
    let err_jai = sql
        .execute(
            &admin,
            opts(),
            "SELECT JSON_ARRAY_INSERT('[]', '$[0]', REPEAT('A', 9000000), '$[0]', REPEAT('A', 9000000))",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err_jai, DbError::QueryLimitExceeded(_)),
        "HIGH-05 JSON_ARRAY_INSERT must cap growth: {err_jai:?}"
    );

    // Normal JSON_ARRAY_INSERT and JSON_STORAGE_SIZE still work
    let ok = exec(
        &sql,
        &admin,
        "SELECT JSON_ARRAY_INSERT('[1, 2]', '$[1]', 99), JSON_STORAGE_SIZE('[1, 2]')",
    )
    .await;
    assert_eq!(ok.rows[0][0].to_string_lossy().unwrap(), "[1,99,2]");
    assert!(ok.rows[0][1].as_i64().unwrap() > 0);
}

// ============================================================================
// HIGH-06 & HIGH-07: @user_vars accounting & ALTER TEMPORARY TABLE budget
// ============================================================================
#[tokio::test]
async fn high06_07_user_vars_and_alter_temp_table_enforce_quotas() {
    let (sql, admin, _) = setup().await;
    let mut t = admin.clone();
    t.quota.max_query_memory_bytes = 2 << 20; // 2 MiB
    t.quota.max_tenant_memory_bytes = 4 << 20; // 4 MiB

    // HIGH-06: @user_vars reservations tracked in TenantMemRegistry and capped
    let sid = sql.sessions.open(&t).unwrap();
    let mem_before = sql.tenant_memory_in_use(t.tenant_id);
    exec_sess(&sql, &t, sid, "SET @v1 = REPEAT('A', 1000000)").await;
    let mem_after_v1 = sql.tenant_memory_in_use(t.tenant_id);
    assert!(
        mem_after_v1 >= mem_before + 1_000_000,
        "HIGH-06 @v1 not accounted in TenantMemRegistry: before={mem_before}, after={mem_after_v1}"
    );

    // Adding a second 1.5 MiB var pushes total > 2 MiB eff_cap -> rejected!
    let err_uv = sql
        .execute(&t, opts_sess(sid), "SET @v2 = REPEAT('B', 1500000)", &[])
        .await
        .unwrap_err();
    assert!(
        matches!(err_uv, DbError::QueryLimitExceeded(_)),
        "HIGH-06 oversized @user_vars must fail: {err_uv:?}"
    );

    // Overwriting @v1 with NULL releases reserved bytes immediately
    exec_sess(&sql, &t, sid, "SET @v1 = NULL").await;
    let mem_after_clear = sql.tenant_memory_in_use(t.tenant_id);
    assert!(
        mem_after_clear < mem_after_v1 - 900_000,
        "HIGH-06 overwriting @v1 with NULL did not release memory: {mem_after_clear}"
    );

    // Closing session releases remaining user_var bytes
    exec_sess(&sql, &t, sid, "SET @v1 = REPEAT('C', 500000)").await;
    sql.close_session(&t, sid).unwrap();
    assert_eq!(
        sql.tenant_memory_in_use(t.tenant_id),
        mem_before,
        "HIGH-06 closing session leaked user_var bytes"
    );

    // HIGH-07: ALTER TEMPORARY TABLE checks budget upfront & across multiple temp tables
    let sid2 = sql.sessions.open(&t).unwrap();
    exec_sess(&sql, &t, sid2, "CREATE TEMPORARY TABLE tmp1 (id INT PRIMARY KEY, pad TEXT)").await;
    // Fill tmp1 with ~1.4 MiB (under 2 MiB cap)
    for i in 1..=7 {
        exec_sess(
            &sql,
            &t,
            sid2,
            &format!("INSERT INTO tmp1 VALUES ({i}, REPEAT('X', 200000))"),
        )
        .await;
    }
    exec_sess(&sql, &t, sid2, "CREATE TEMPORARY TABLE tmp2 (id INT PRIMARY KEY)").await;
    for i in 1..=10 {
        exec_sess(&sql, &t, sid2, &format!("INSERT INTO tmp2 VALUES ({i})")).await;
    }
    // ALTER tmp2 adding 100 KiB * 10 rows = 1 MiB -> total (1.4 + 1.0 = 2.4 MiB) > 2 MiB cap -> MUST FAIL!
    let err_alt = sql
        .execute(
            &t,
            opts_sess(sid2),
            "ALTER TABLE tmp2 ADD COLUMN big TEXT DEFAULT (REPEAT('Z', 100000))",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err_alt, DbError::QueryLimitExceeded(_)),
        "HIGH-07 multi-temp-table ALTER bypass must be rejected: {err_alt:?}"
    );
    // Original tmp2 schema/rows must remain intact after rejected ALTER
    let check_tmp2 = exec_sess(&sql, &t, sid2, "SELECT COUNT(*) FROM tmp2").await;
    assert_eq!(check_tmp2.rows[0][0], Datum::Int64(10));
    sql.close_session(&t, sid2).unwrap();
    assert_eq!(sql.tenant_memory_in_use(t.tenant_id), mem_before);
}

// ============================================================================
// HIGH-08 & HIGH-09: from_cols oracle & INFORMATION_SCHEMA.STATEMENT_STATS
// ============================================================================
#[tokio::test]
async fn high08_09_from_cols_oracle_and_statement_stats_isolation() {
    let (sql, admin, _) = setup().await;
    exec(&sql, &admin, "CREATE DATABASE secret_db").await;
    exec(
        &sql,
        &admin,
        "CREATE TABLE secret_db.secret_table (id INT PRIMARY KEY, password_hash VARCHAR(64))",
    )
    .await;
    exec(&sql, &admin, "CREATE TABLE pub_t (id INT PRIMARY KEY)").await;

    let zero_priv = rbac_user(&admin, "zero_user", vec![]);

    // HIGH-08: All three probes must behave identically (no column-name oracle!)
    let r_hit = sql
        .execute(
            &zero_priv,
            opts(),
            "SELECT (SELECT 1 FROM secret_db.secret_table WHERE password_hash = 1) FROM (SELECT 1 AS password_hash WHERE FALSE) o",
            &[],
        )
        .await;
    let r_miss_col = sql
        .execute(
            &zero_priv,
            opts(),
            "SELECT (SELECT 1 FROM secret_db.secret_table WHERE nonexistent_col = 1) FROM (SELECT 1 AS nonexistent_col WHERE FALSE) o",
            &[],
        )
        .await;
    let r_miss_tbl = sql
        .execute(
            &zero_priv,
            opts(),
            "SELECT (SELECT 1 FROM secret_db.no_such_table WHERE password_hash = 1) FROM (SELECT 1 AS password_hash WHERE FALSE) o",
            &[],
        )
        .await;
    assert_eq!(
        r_hit.is_ok(),
        r_miss_col.is_ok(),
        "HIGH-08 column oracle distinguished existing vs missing col: hit={r_hit:?} miss={r_miss_col:?}"
    );
    assert_eq!(
        r_hit.is_ok(),
        r_miss_tbl.is_ok(),
        "HIGH-08 table oracle distinguished existing vs missing table"
    );

    // HIGH-09: STATEMENT_STATS restricted to tenant admins only
    let _ = sql.statement_stats.set(Arc::new(MockStmtStats(vec![StatementDigestRow {
        digest: "abcd".into(),
        template_sql: "SELECT password_hash FROM secret_table WHERE id = ?".into(),
        tenant: admin.tenant_slug.clone(),
        database: "default".into(),
        calls: 42,
        errors: 0,
        slow_count: 1,
        total_ms: 10.0,
        avg_ms: 1.0,
        min_ms: 0.5,
        max_ms: 2.0,
        p95_ms: 1.5,
        p99_ms: 1.9,
        rows_total: 42,
        last_seen_unix_ms: 1,
        last_trace_id: Some("t1".into()),
    }])));
    let pub_only = rbac_user(
        &admin,
        "pub_user",
        vec![RbacGrant {
            database: "default".into(),
            table: "pub_t".into(),
            privileges: vec![Privilege::Select],
        }],
    );
    let low_stats = exec(&sql, &pub_only, "SELECT template_sql FROM information_schema.statement_stats").await;
    assert!(
        low_stats.rows.is_empty(),
        "HIGH-09 table-scoped user leaked STATEMENT_STATS: {:?}",
        low_stats.rows
    );
    let adm_stats = exec(&sql, &admin, "SELECT template_sql FROM information_schema.statement_stats").await;
    assert_eq!(adm_stats.rows.len(), 1);
}

// ============================================================================
// HIGH-10 + F-04 SQL half: Cross-tenant KILL oracle, principal leak & shadowing
// ============================================================================
#[tokio::test]
async fn high10_f04_kill_cross_tenant_isolation_and_conn_id_uniqueness() {
    let (sql, _admin, _) = setup().await;
    let (m1, _) = sql.tenants().create_tenant("kill_t1".into(), None).await.unwrap();
    let (m2, _) = sql.tenants().create_tenant("kill_t2".into(), None).await.unwrap();
    let t1 = TenantContext { tenant_id: m1.tenant_id, tenant_slug: m1.slug, ..TenantContext::default_tenant() };
    let t2 = TenantContext { tenant_id: m2.tenant_id, tenant_slug: m2.slug, ..TenantContext::default_tenant() };

    // 1. Cross-tenant KILL QUERY returns UnknownThreadId (indistinguishable from nonexistent)
    let qh_t2 = sql.active_queries().register(ActiveQueryMeta {
        tenant_id: t2.tenant_id,
        tenant_slug: t2.tenant_slug.clone(),
        database: "default".into(),
        principal: "t2_secret_admin".into(),
        session_id: None,
        tx_id: None,
        trace_id: None,
        sql: "SELECT 1".into(),
    });
    let err_kq = sql
        .execute(&t1, opts(), &format!("KILL QUERY {}", qh_t2.query_id), &[])
        .await
        .unwrap_err();
    assert!(
        matches!(err_kq, DbError::UnknownThreadId(_)),
        "HIGH-10 cross-tenant KILL QUERY leaked existence: {err_kq:?}"
    );

    // 2. Cross-tenant KILL <conn_id> returns UnknownThreadId AND never shadows Tenant A's own conn_id!
    let s1 = sql.sessions.open(&t1).unwrap();
    let s2 = sql.sessions.open(&t2).unwrap();
    sql.sessions.set_conn_id(&t1, s1, qh_t2.query_id).unwrap();
    sql.sessions.set_conn_id(&t2, s2, qh_t2.query_id).unwrap();
    // Tenant 1 killing its own conn_id (which numerically equals Tenant 2's active query_id AND conn_id!)
    exec(&sql, &t1, &format!("KILL {}", qh_t2.query_id)).await;
    assert!(!sql.sessions.has_session(s1), "t1's own session should be killed");
    assert!(sql.sessions.has_session(s2), "t2's session must NOT be touched");
    assert!(!qh_t2.cancel.load(std::sync::atomic::Ordering::Acquire), "t2's query must NOT be cancelled");

    // Now t1 has no conn with that ID -> KILL returns UnknownThreadId (not Forbidden!)
    let err_k = sql
        .execute(&t1, opts(), &format!("KILL {}", qh_t2.query_id), &[])
        .await
        .unwrap_err();
    assert!(
        matches!(err_k, DbError::UnknownThreadId(_)),
        "HIGH-10 cross-tenant KILL leaked existence: {err_k:?}"
    );

    // 3. Same-tenant non-admin KILL omits owner_principal from Forbidden error
    let low_t2 = rbac_user(&t2, "low_caller", vec![]);
    let err_same = sql
        .execute(&low_t2, opts(), &format!("KILL QUERY {}", qh_t2.query_id), &[])
        .await
        .unwrap_err();
    assert!(
        matches!(err_same, DbError::Forbidden(_)) && !err_same.to_string().contains("t2_secret_admin"),
        "HIGH-10 same-tenant Forbidden leaked target principal: {err_same}"
    );

    // 4. Per-tenant (tenant_id, conn_id) uniqueness enforced in set_conn_id
    let s2_b = sql.sessions.open(&t2).unwrap();
    let dup_err = sql.sessions.set_conn_id(&t2, s2_b, qh_t2.query_id).unwrap_err();
    assert!(matches!(dup_err, DbError::Forbidden(_)), "F-04 duplicate conn_id in same tenant must fail: {dup_err:?}");

    drop(qh_t2);
    sql.close_session(&t2, s2).unwrap();
    sql.close_session(&t2, s2_b).unwrap();
}

// ============================================================================
// MED-01..MED-05: Existence oracles, SHOW STATUS scoping, trigger static auth
// ============================================================================
#[tokio::test]
async fn med01_to_05_oracles_show_status_and_trigger_static_auth() {
    let (sql, admin, txn_mgr) = setup().await;
    exec(&sql, &admin, "CREATE DATABASE victim_db").await;
    exec(&sql, &admin, "CREATE TABLE victim_db.part_t (id INT PRIMARY KEY, v INT)").await;
    exec(&sql, &admin, "CREATE TABLE victim_db.plain_t (id INT PRIMARY KEY, v INT)").await;
    // Attach partition spec to victim_db.part_t
    {
        let spec = PartitionSpec::new_range(
            "id".into(),
            vec![("p0".into(), Some(Datum::Int64(10))), ("p1".into(), None)],
            &["c0".into()],
        )
        .unwrap();
        let mut s = sql.catalog().get_table(admin.tenant_id, "victim_db", "part_t", None).await.unwrap().unwrap();
        s.partition = Some(spec);
        let (tok, _) = txn_mgr.begin(&admin, IsolationLevel::StrictSnapshot, false).unwrap();
        {
            let mut tx = txn_mgr.lock_tx(admin.tenant_id, tok.tx_id).await.unwrap();
            sql.catalog().save_table_schema(admin.tenant_id, &s, &mut tx, txn_mgr.lock_manager()).await.unwrap();
        }
        txn_mgr.commit(admin.tenant_id, tok.tx_id, Durability::Async, None).await.unwrap();
    }

    let zero = rbac_user(&admin, "zero", vec![]);

    // MED-01: ADD PARTITION autocommit checks Privilege::Ddl upfront (uniform Forbidden)
    for q in [
        "ALTER TABLE victim_db.part_t ADD PARTITION (PARTITION p2 VALUES LESS THAN (20, 30))",
        "ALTER TABLE victim_db.plain_t ADD PARTITION (PARTITION p2 VALUES LESS THAN (20))",
        "ALTER TABLE victim_db.no_such_t ADD PARTITION (PARTITION p2 VALUES LESS THAN (20))",
    ] {
        let err = sql.execute(&zero, opts(), q, &[]).await.unwrap_err();
        assert!(matches!(err, DbError::Forbidden(_)), "MED-01 `{q}` leaked oracle: {err:?}");
    }

    // MED-03: Partitioned table SELECT checks Privilege::Select BEFORE Unsupported(partitioned)
    let err_part = sql
        .execute(&zero, opts(), "SELECT * FROM victim_db.part_t", &[])
        .await
        .unwrap_err();
    assert!(
        matches!(err_part, DbError::Forbidden(_)),
        "MED-03 partitioned table leaked Unsupported before Forbidden: {err_part:?}"
    );

    // MED-02: Table-scoped index & trigger existence oracles eliminated
    exec(&sql, &admin, "CREATE TABLE pub_t (id INT PRIMARY KEY, v INT, INDEX idx_pub (v))").await;
    exec(&sql, &admin, "CREATE TABLE sec_t (id INT PRIMARY KEY, v INT, INDEX idx_sec (v))").await;
    exec(
        &sql,
        &admin,
        "CREATE TRIGGER tr_pub BEFORE INSERT ON pub_t FOR EACH ROW SET NEW.v = 1",
    )
    .await;
    exec(
        &sql,
        &admin,
        "CREATE TRIGGER tr_sec BEFORE INSERT ON sec_t FOR EACH ROW SET NEW.v = 1",
    )
    .await;

    let scoped = rbac_user(
        &admin,
        "scoped",
        vec![RbacGrant {
            database: "default".into(),
            table: "pub_t".into(),
            privileges: vec![Privilege::Select, Privilege::Ddl, Privilege::Insert, Privilege::Update, Privilege::Delete],
        }],
    );

    // Authorized trigger & index work
    exec(&sql, &scoped, "SHOW CREATE TRIGGER tr_pub").await;
    // Hidden AND nonexistent triggers both return uniform Forbidden
    let e_tr_sec = sql.execute(&scoped, opts(), "SHOW CREATE TRIGGER tr_sec", &[]).await.unwrap_err();
    let e_tr_no = sql.execute(&scoped, opts(), "SHOW CREATE TRIGGER tr_nonexistent", &[]).await.unwrap_err();
    assert!(matches!(e_tr_sec, DbError::Forbidden(_)), "MED-02 tr_sec: {e_tr_sec:?}");
    assert!(matches!(e_tr_no, DbError::Forbidden(_)), "MED-02 tr_nonexistent: {e_tr_no:?}");

    // Hidden AND nonexistent indexes in DROP INDEX / ALTER INDEX both return uniform Forbidden
    for q in [
        "DROP INDEX idx_sec",
        "DROP INDEX idx_nonexistent",
        "ALTER INDEX idx_sec RENAME TO x",
        "ALTER INDEX idx_nonexistent RENAME TO x",
    ] {
        let e = sql.execute(&scoped, opts(), q, &[]).await.unwrap_err();
        assert!(matches!(e, DbError::Forbidden(_)), "MED-02 `{q}`: {e:?}");
    }
    // Authorized table's index drop succeeds
    exec(&sql, &scoped, "DROP INDEX idx_pub").await;

    // MED-04: Non-default tenant admin SHOW STATUS only exposes tenant-scoped operational counters
    let (m_iso, _) = sql.tenants().create_tenant("iso_stat".into(), None).await.unwrap();
    let t_iso = TenantContext { tenant_id: m_iso.tenant_id, tenant_slug: m_iso.slug, ..TenantContext::default_tenant() };
    let st_iso = exec(&sql, &t_iso, "SHOW STATUS").await;
    let iso_keys: Vec<&str> = st_iso.rows.iter().filter_map(|r| r[0].as_str()).collect();
    assert_eq!(
        iso_keys,
        vec!["Active_txns", "Active_queries", "Held_locks"],
        "MED-04 non-default tenant admin leaked global storage/node counters: {iso_keys:?}"
    );
    let st_def = exec(&sql, &admin, "SHOW STATUS").await;
    assert!(st_def.rows.iter().any(|r| r[0].as_str() == Some("Visible_lsn")));

    // MED-05: Static trigger authorization checks ODKU, REPLACE, multi-table UPDATE/DELETE, IF/ELSEIF
    let ins_sel_sec = rbac_user(
        &admin,
        "ins_sel_sec",
        vec![
            RbacGrant {
                database: "default".into(),
                table: "pub_t".into(),
                privileges: vec![Privilege::Select, Privilege::Insert, Privilege::Update, Privilege::Delete, Privilege::Ddl],
            },
            RbacGrant {
                database: "default".into(),
                table: "sec_t".into(),
                privileges: vec![Privilege::Select, Privilege::Insert], // NO Update, NO Delete!
            },
        ],
    );
    for bad_trig in [
        "CREATE TRIGGER tr_odku AFTER INSERT ON pub_t FOR EACH ROW INSERT INTO sec_t VALUES (NEW.id, 1) ON DUPLICATE KEY UPDATE v = 2",
        "CREATE TRIGGER tr_rep AFTER INSERT ON pub_t FOR EACH ROW REPLACE INTO sec_t VALUES (NEW.id, 1)",
        "CREATE TRIGGER tr_mupd AFTER INSERT ON pub_t FOR EACH ROW UPDATE pub_t JOIN sec_t ON pub_t.id = sec_t.id SET sec_t.v = 9",
        "CREATE TRIGGER tr_mdel AFTER INSERT ON pub_t FOR EACH ROW DELETE sec_t FROM pub_t JOIN sec_t ON pub_t.id = sec_t.id",
    ] {
        let e = sql.execute(&ins_sel_sec, opts(), bad_trig, &[]).await.unwrap_err();
        assert!(matches!(e, DbError::Forbidden(_)), "MED-05 `{bad_trig}` must fail static auth: {e:?}");
    }
    // IF / ELSEIF condition referencing unauthorized table must fail static auth
    let e_if = sql
        .execute(
            &scoped,
            opts(),
            "CREATE TRIGGER tr_if AFTER INSERT ON pub_t FOR EACH ROW IF EXISTS (SELECT 1 FROM sec_t) THEN INSERT INTO pub_t VALUES (99, 1); END IF",
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(e_if, DbError::Forbidden(_)), "MED-05 IF cond must fail static auth: {e_if:?}");
    let e_elseif = sql
        .execute(
            &scoped,
            opts(),
            "CREATE TRIGGER tr_eif AFTER INSERT ON pub_t FOR EACH ROW IF FALSE THEN INSERT INTO pub_t VALUES (98, 1); ELSEIF EXISTS (SELECT 1 FROM sec_t) THEN INSERT INTO pub_t VALUES (99, 1); END IF",
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(e_elseif, DbError::Forbidden(_)), "MED-05 ELSEIF cond must fail static auth: {e_elseif:?}");
}

// ============================================================================
// F-05 SQL hooks & CD-06 async rollback/unlock
// ============================================================================
#[tokio::test]
async fn f05_no_backslash_escapes_hooks_and_cd06_async_unlock() {
    // F-05 lexer/splitter/classifier hooks
    assert_eq!(
        classify_sql_ext("SELECT '\\' FROM t FOR UPDATE -- '", false),
        StatementKind::ReadOnly
    );
    assert_eq!(
        classify_sql_ext("SELECT '\\' FROM t FOR UPDATE -- '", true),
        StatementKind::Write
    );
    assert_eq!(
        classify_sql_ext("SELECT '\\', GET_LOCK('k', 1) -- '", true),
        StatementKind::Write
    );
    assert_eq!(
        classify_sql_ext("WITH c AS (SELECT '\\') DELETE FROM t -- '", true),
        StatementKind::Write
    );
    assert!(split_sql_statements_ext("SELECT '\\'; DROP TABLE t -- '", false).unwrap().is_none());
    let parts = split_sql_statements_ext("SELECT '\\'; DROP TABLE t -- '", true)
        .unwrap()
        .expect("must split into 2 statements under NO_BACKSLASH_ESCAPES");
    assert_eq!(parts.len(), 2);

    // Sessions::has_no_backslash_escapes & SqlEngine::session_no_backslash_escapes
    let (sql, admin, txn_mgr) = setup().await;
    let sid = sql.sessions.open(&admin).unwrap();
    assert!(!sql.sessions.has_no_backslash_escapes(admin.tenant_id, sid));
    assert!(!sql.session_no_backslash_escapes(admin.tenant_id, Some(sid)));

    exec_sess(&sql, &admin, sid, "SET sql_mode = 'NO_BACKSLASH_ESCAPES'").await;
    assert!(sql.sessions.has_no_backslash_escapes(admin.tenant_id, sid));
    assert!(sql.session_no_backslash_escapes(admin.tenant_id, Some(sid)));
    // Wrong tenant must return false
    assert!(!sql.sessions.has_no_backslash_escapes(admin.tenant_id + 1, sid));

    exec_sess(&sql, &admin, sid, "SET sql_mode = ''").await;
    assert!(!sql.sessions.has_no_backslash_escapes(admin.tenant_id, sid));
    sql.close_session(&admin, sid).unwrap();

    // CD-06: Failed statement inside interactive tx releases its newly acquired lock cleanly
    exec(&sql, &admin, "CREATE TABLE lk_t (id INT PRIMARY KEY, v INT CHECK (v > 0))").await;
    exec(&sql, &admin, "INSERT INTO lk_t VALUES (1, 10)").await;
    let (tok1, _) = txn_mgr.begin(&admin, IsolationLevel::RepeatableRead, false).unwrap();
    let o1 = QueryRequestOpts { tx_id: Some(tok1.tx_id), ..Default::default() };
    let err = sql
        .execute(&admin, o1, "UPDATE lk_t SET v = -1 WHERE id = 1", &[])
        .await
        .unwrap_err();
    assert!(matches!(err, DbError::CheckConstraintViolation(_)));
    // Another tx can immediately update row 1 (statement rollback released row lock!)
    exec(&sql, &admin, "UPDATE lk_t SET v = 20 WHERE id = 1").await;
    txn_mgr.rollback(admin.tenant_id, tok1.tx_id).await.unwrap();
}
