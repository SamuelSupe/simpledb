//! 1-to-1 Property-Based & Regression Test Suite for Round 4 Severe P0/P1 Bugs (BUG-107 .. BUG-126).
//! (BUG-107 and BUG-109 have direct crate-internal unit tests in `simpledb-storage` covering
//! `run_gc_cycle` `.wpack` preservation and `wal_voter::journal` multi-block torn tails + v1 upgrade.)

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use axum::routing::post;
use bytes::Bytes;
use proptest::prelude::*;
use serde_json::json;
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{DiagnosticsConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{
    Datum, DbError, Durability, IsolationLevel, NodeRole, ReadPreference, TenantContext,
};
use simpledb_router::{decide_routing, start_router_node};
use simpledb_sdk::{QueryOptions, RetryPolicy, SimpleDbClient, looks_like_write};
use simpledb_server::auth_quota::QuotaEnforcer;
use simpledb_server::diagnostics::DiagnosticsStore;
use simpledb_server::metrics::ServerMetrics;
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PrimaryStorage, StorageEngine, WriteOp};
use simpledb_txn::TxnManager;

fn rt() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap()
    })
}

async fn make_sql_env() -> (
    Arc<PrimaryStorage>,
    Arc<TxnManager>,
    Arc<CatalogManager>,
    Arc<TenantRegistry>,
    Arc<SqlEngine>,
    TenantContext,
) {
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    };
    let storage = PrimaryStorage::open(cfg).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let catalog = CatalogManager::new(storage.clone());
    let txn_mgr = TxnManager::new("prop-r4", TxnConfig::default(), storage.clone());
    let sql = SqlEngine::new(
        storage.clone(),
        txn_mgr.clone(),
        catalog.clone(),
        tenants.clone(),
        10_000,
        64 * 1024 * 1024,
    );
    (
        storage,
        txn_mgr,
        catalog,
        tenants,
        sql,
        TenantContext::default_tenant(),
    )
}

fn qopts() -> QueryRequestOpts {
    QueryRequestOpts::default()
}

// ============================================================================
// Storage & Txn: BUG-108, BUG-110
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// BUG-108: `LsmCore::count_existing_sorted` and `try_count_memtable_sorted` must compute
    /// exact `(min_k, max_k)` across all keys rather than trusting `keys.first()` / `keys.last()`
    /// so unsorted key slices never skip overlapping SSTs.
    #[test]
    fn prop_bug108_unsorted_count_existing_raw_checks_sst_overlap(
        sst_keys in prop::collection::btree_set(0u16..200, 1..25),
        mem_keys in prop::collection::btree_set(0u16..200, 0..15),
        query_raw in prop::collection::vec(0u16..200, 2..30),
    ) {
        rt().block_on(async {
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::Memory,
                group_commit_interval_ms: 1,
                ..StorageConfig::default()
            };
            let storage = PrimaryStorage::open(cfg).await.unwrap();
            let fmt_key = |k: u16| Bytes::from(format!("k/{k:05}"));

            let ops1: Vec<WriteOp> = sst_keys
                .iter()
                .map(|&k| WriteOp::Put {
                    key: fmt_key(k),
                    value: Bytes::from_static(b"sst"),
                })
                .collect();
            storage
                .commit_batch(1, ops1, Durability::Sync)
                .await
                .unwrap();
            storage.flush_memtable().await.unwrap();

            if !mem_keys.is_empty() {
                let ops2: Vec<WriteOp> = mem_keys
                    .iter()
                    .map(|&k| WriteOp::Put {
                        key: fmt_key(k),
                        value: Bytes::from_static(b"mem"),
                    })
                    .collect();
                storage
                    .commit_batch(2, ops2, Durability::Sync)
                    .await
                    .unwrap();
            }

            // Intentionally construct an UNSORTED query slice whose `[first, last]` does NOT span
            // `[min(query), max(query)]` (e.g. `first = 100, last = 100` with SST keys at 0..50 and 150..200).
            let mut query_keys: Vec<Bytes> = query_raw.iter().map(|&k| fmt_key(k)).collect();
            query_keys.insert(0, fmt_key(100));
            query_keys.push(fmt_key(100));

            let live: BTreeSet<u16> = sst_keys.union(&mem_keys).copied().collect();
            let expected: u64 = query_keys
                .iter()
                .filter(|kb| {
                    let s = std::str::from_utf8(kb).unwrap();
                    let n: u16 = s.strip_prefix("k/").unwrap().parse().unwrap();
                    live.contains(&n)
                })
                .count() as u64;

            let lsn = storage.visible_lsn();
            let got = storage.count_existing_raw(&query_keys, lsn).await.unwrap();
            assert_eq!(got, expected, "BUG-108: unsorted count_existing_raw missed SST keys");
        });
    }
}

/// BUG-110: `TxnManager::lookup_idempotency_with_lsn` pins a read snapshot across the lookup so
/// concurrent GC/compaction cannot advance `min_retained_gc_ts` mid-lookup.
#[tokio::test]
async fn test_bug110_idempotency_lookup_pins_snapshot_and_reads_stored_record() {
    let (storage, txn_mgr, _, _, _, tenant) = make_sql_env().await;
    let raw = txn_mgr
        .begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let payload = Bytes::from_static(b"{\"ok\":true,\"rows\":[]}");
    let commit_lsn = txn_mgr
        .commit_ephemeral(
            raw,
            Durability::Sync,
            Some(("idem-bug110".to_string(), payload.clone())),
        )
        .await
        .unwrap();
    storage.flush_memtable().await.unwrap();
    let (found, found_lsn) = txn_mgr
        .lookup_idempotency_with_lsn(tenant.tenant_id, "idem-bug110")
        .await
        .unwrap()
        .expect("idempotency entry must be visible");
    assert_eq!(found, payload);
    assert_eq!(found_lsn, commit_lsn);
    // Pin must be cleanly released after lookup returns (`min_active_snapshot_lsn == visible_lsn`).
    assert_eq!(txn_mgr.min_active_snapshot_lsn(), storage.visible_lsn());
}

// ============================================================================
// SQL Engine, FastReadTemplate, Planner & Executor: BUG-111 .. BUG-120
// ============================================================================

/// BUG-111: `FastReadTemplate::CoveringInvEq` must verify `path_covered(norm_path, depth, opts)`
/// so inverted indexes with `max_depth` or `exclude_paths` never silently return 0 rows.
#[tokio::test]
async fn test_bug111_fast_read_covering_inv_respects_max_depth_and_exclude_paths() {
    let (_, _, _, _, sql, tenant) = make_sql_env().await;
    sql.execute(
        &tenant,
        qopts(),
        r#"CREATE TABLE t_inv111 (id BIGINT PRIMARY KEY, doc JSON, INDEX idx_doc (doc) USING INVERTED COMMENT 'smdb_inv:{"max_depth":1,"exclude_paths":["$.secret"]}')"#,
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        qopts(),
        r#"INSERT INTO t_inv111 VALUES (1, '{"city":"NYC","secret":"alpha","nested":{"deep":"beta"}}'), (2, '{"city":"LA","secret":"gamma","nested":{"deep":"delta"}}')"#,
        &[],
    )
    .await
    .unwrap();

    // Run each query twice to exercise both cold and cached `FastReadTemplate` resolution.
    for _ in 0..2 {
        let r_cov = sql
            .execute(
                &tenant,
                qopts(),
                "SELECT id, doc->>'$.city' FROM t_inv111 WHERE doc->>'$.city' = ?",
                &[Datum::String("NYC".into())],
            )
            .await
            .unwrap();
        assert_eq!(r_cov.rows.len(), 1);
        assert_eq!(r_cov.rows[0][0], Datum::Int64(1));

        let r_excl = sql
            .execute(
                &tenant,
                qopts(),
                "SELECT id, doc->>'$.secret' FROM t_inv111 WHERE doc->>'$.secret' = ?",
                &[Datum::String("alpha".into())],
            )
            .await
            .unwrap();
        assert_eq!(
            r_excl.rows.len(),
            1,
            "BUG-111: excluded path must fall back instead of returning 0 rows"
        );
        assert_eq!(r_excl.rows[0][0], Datum::Int64(1));

        let r_deep = sql
            .execute(
                &tenant,
                qopts(),
                "SELECT id, doc->>'$.nested.deep' FROM t_inv111 WHERE doc->>'$.nested.deep' = ?",
                &[Datum::String("beta".into())],
            )
            .await
            .unwrap();
        assert_eq!(
            r_deep.rows.len(),
            1,
            "BUG-111: path exceeding max_depth must fall back instead of returning 0 rows"
        );
        assert_eq!(r_deep.rows[0][0], Datum::Int64(1));
    }
}

/// BUG-112: `FastReadTemplate::CoveringInvEq` must reject explicit non-binary collations.
#[tokio::test]
async fn test_bug112_fast_read_covering_inv_respects_explicit_collation() {
    let (_, _, _, _, sql, tenant) = make_sql_env().await;
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE t_inv112 (id BIGINT PRIMARY KEY, doc JSON, INDEX idx_doc (doc) USING INVERTED)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        qopts(),
        r#"INSERT INTO t_inv112 VALUES (1, '{"city":"NYC"}')"#,
        &[],
    )
    .await
    .unwrap();

    for q in [
        "SELECT id, doc->>'$.city' FROM t_inv112 WHERE doc->>'$.city' COLLATE utf8mb4_general_ci = 'nyc'",
        "SELECT id, doc->>'$.city' FROM t_inv112 WHERE doc->>'$.city' = 'nyc' COLLATE utf8mb4_general_ci",
    ] {
        let out = sql.execute(&tenant, qopts(), q, &[]).await.unwrap();
        assert_eq!(
            out.rows.len(),
            1,
            "BUG-112: explicit case-insensitive collation must match 'NYC' == 'nyc' for query: {q}"
        );
        assert_eq!(out.rows[0][0], Datum::Int64(1));
    }
}

/// BUG-113: All three executor fast paths (`try_fast_single_table_group_agg`,
/// `try_fast_covering_inverted_select`, `try_fast_covering_btree_eq_select`) must use
/// `resolve_scan_ts(ctx, tx, false)` so `READ COMMITTED` sees rows committed after tx start.
#[tokio::test]
async fn test_bug113_read_committed_visibility_across_all_three_executor_fast_paths() {
    let (_, txn_mgr, _, _, sql, tenant) = make_sql_env().await;
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE t_grp113 (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE t_inv113 (id BIGINT PRIMARY KEY, doc JSON, INDEX idx_doc (doc) USING INVERTED)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE t_bt113 (id BIGINT PRIMARY KEY, tag BIGINT, INDEX idx_tag (tag))",
        &[],
    )
    .await
    .unwrap();

    // Seed initial rows BEFORE starting T1 (READ COMMITTED) and T_rr (REPEATABLE READ).
    sql.execute(
        &tenant,
        qopts(),
        "INSERT INTO t_grp113 VALUES (1, 10, 100)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        qopts(),
        r#"INSERT INTO t_inv113 VALUES (1, '{"city":"NYC"}')"#,
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tenant, qopts(), "INSERT INTO t_bt113 VALUES (1, 42)", &[])
        .await
        .unwrap();

    let (tx_rc_tok, _) = txn_mgr
        .begin(&tenant, IsolationLevel::ReadCommitted, false)
        .unwrap();
    let (tx_rr_tok, _) = txn_mgr
        .begin(&tenant, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let (tx_rc, tx_rr) = (tx_rc_tok.tx_id, tx_rr_tok.tx_id);

    // Commit new rows AFTER T1 and T_rr began.
    sql.execute(
        &tenant,
        qopts(),
        "INSERT INTO t_grp113 VALUES (2, 10, 250)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        qopts(),
        r#"INSERT INTO t_inv113 VALUES (2, '{"city":"NYC"}')"#,
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tenant, qopts(), "INSERT INTO t_bt113 VALUES (2, 42)", &[])
        .await
        .unwrap();

    let rc_opts = QueryRequestOpts {
        tx_id: Some(tx_rc),
        ..qopts()
    };
    let rr_opts = QueryRequestOpts {
        tx_id: Some(tx_rr),
        ..qopts()
    };

    // 1) try_fast_single_table_group_agg
    let g_rc = sql
        .execute(
            &tenant,
            rc_opts.clone(),
            "SELECT grp, COUNT(*), SUM(val) FROM t_grp113 WHERE id BETWEEN 1 AND 100 GROUP BY grp",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(g_rc.rows.len(), 1);
    assert_eq!(
        g_rc.rows[0][1],
        Datum::Int64(2),
        "BUG-113: READ COMMITTED must see newly committed row in try_fast_single_table_group_agg"
    );
    let g_rr = sql
        .execute(
            &tenant,
            rr_opts.clone(),
            "SELECT grp, COUNT(*), SUM(val) FROM t_grp113 WHERE id BETWEEN 1 AND 100 GROUP BY grp",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        g_rr.rows[0][1],
        Datum::Int64(1),
        "REPEATABLE READ must keep tx-start snapshot"
    );

    // 2) try_fast_covering_inverted_select
    let inv_rc = sql
        .execute(
            &tenant,
            rc_opts.clone(),
            "SELECT id, doc->>'$.city' FROM t_inv113 WHERE doc->>'$.city' = 'NYC' LIMIT 10",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        inv_rc.rows.len(),
        2,
        "BUG-113: READ COMMITTED must see newly committed row in try_fast_covering_inverted_select"
    );
    let inv_rr = sql
        .execute(
            &tenant,
            rr_opts.clone(),
            "SELECT id, doc->>'$.city' FROM t_inv113 WHERE doc->>'$.city' = 'NYC' LIMIT 10",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(inv_rr.rows.len(), 1);

    // 3) try_fast_covering_btree_eq_select
    let bt_rc = sql
        .execute(
            &tenant,
            rc_opts,
            "SELECT id, tag FROM t_bt113 WHERE tag = 42 LIMIT 10",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        bt_rc.rows.len(),
        2,
        "BUG-113: READ COMMITTED must see newly committed row in try_fast_covering_btree_eq_select"
    );
    let bt_rr = sql
        .execute(
            &tenant,
            rr_opts,
            "SELECT id, tag FROM t_bt113 WHERE tag = 42 LIMIT 10",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(bt_rr.rows.len(), 1);

    txn_mgr.rollback(tenant.tenant_id, tx_rc).await.unwrap();
    txn_mgr.rollback(tenant.tenant_id, tx_rr).await.unwrap();
}

/// BUG-114: `try_fast_covering_btree_eq_select` must NOT skip residual WHERE filtering when
/// `choose_access_path_for` rewrites `WHERE x = 1` onto a `STORED` generated column `g INT AS (x)`.
#[tokio::test]
async fn test_bug114_covering_btree_eq_no_false_positive_on_generated_col_rewrite() {
    let (_, _, _, _, sql, tenant) = make_sql_env().await;
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE t_gen114 (id BIGINT PRIMARY KEY, x DOUBLE, g INT GENERATED ALWAYS AS (x) STORED, INDEX idx_g (g))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        qopts(),
        "INSERT INTO t_gen114 (id, x) VALUES (1, 1.0), (2, 1.4)",
        &[],
    )
    .await
    .unwrap();

    // `g` is `1` for BOTH rows (1.0 -> 1, 1.4 -> 1), but `WHERE x = 1` matches ONLY id = 1!
    let out = sql
        .execute(&tenant, qopts(), "SELECT id FROM t_gen114 WHERE x = 1", &[])
        .await
        .unwrap();
    assert_eq!(
        out.rows,
        vec![vec![Datum::Int64(1)]],
        "BUG-114: x = 1.4 must NOT be returned as a false positive via generated-col index"
    );
}

/// BUG-115: `extract_json_path_ref` must NOT collapse double `JSON_UNQUOTE(doc->>'$.city')`
/// into single unquote.
#[tokio::test]
async fn test_bug115_double_json_unquote_not_collapsed() {
    let (_, _, _, _, sql, tenant) = make_sql_env().await;
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE t_unq115_idx (id BIGINT PRIMARY KEY, doc JSON, INDEX idx_doc (doc) USING INVERTED)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE t_unq115_raw (id BIGINT PRIMARY KEY, doc JSON)",
        &[],
    )
    .await
    .unwrap();
    for tbl in ["t_unq115_idx", "t_unq115_raw"] {
        sql.execute(
            &tenant,
            qopts(),
            &format!("INSERT INTO {tbl} VALUES (1, ?), (2, ?)"),
            &[
                Datum::String(r#"{"city":"\"NYC\""}"#.into()),
                Datum::String(r#"{"city":"NYC"}"#.into()),
            ],
        )
        .await
        .unwrap();
    }

    for expr in [
        "JSON_UNQUOTE(doc->>'$.city') = 'NYC'",
        "JSON_UNQUOTE(JSON_UNQUOTE(doc->'$.city')) = 'NYC'",
    ] {
        let idx_res = sql
            .execute(
                &tenant,
                qopts(),
                &format!("SELECT id FROM t_unq115_idx WHERE {expr} ORDER BY id"),
                &[],
            )
            .await
            .unwrap();
        let raw_res = sql
            .execute(
                &tenant,
                qopts(),
                &format!("SELECT id FROM t_unq115_raw WHERE {expr} ORDER BY id"),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(
            idx_res.rows, raw_res.rows,
            "BUG-115: double JSON_UNQUOTE on indexed table must match unindexed oracle for {expr}"
        );
        assert_eq!(
            idx_res.rows,
            vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]
        );
    }
}

/// BUG-116: `try_fast_single_table_group_agg` must validate projection columns even when `lo > hi`.
#[tokio::test]
async fn test_bug116_group_agg_empty_range_still_validates_projection() {
    let (_, _, _, _, sql, tenant) = make_sql_env().await;
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE t_empty116 (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT)",
        &[],
    )
    .await
    .unwrap();
    let err = sql
        .execute(
            &tenant,
            qopts(),
            "SELECT no_such_col FROM t_empty116 WHERE id BETWEEN 10 AND 5 GROUP BY grp",
            &[],
        )
        .await
        .expect_err("BUG-116: invalid column in empty-range GROUP BY must fail");
    assert!(
        matches!(err, DbError::ColumnNotFound(_) | DbError::SemanticError(_)),
        "expected ColumnNotFound/SemanticError, got {err:?}"
    );
}

/// BUG-117: `eval_const_i64` must reject non-deterministic expressions (`GET_LOCK`, `RAND`, etc.)
/// so volatile or side-effecting predicates are NOT folded once before scanning rows.
#[tokio::test]
async fn test_bug117_eval_const_i64_rejects_nondeterministic_expr() {
    let (_, _, _, _, sql, tenant) = make_sql_env().await;
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE t_nondet117 (id BIGINT PRIMARY KEY, grp BIGINT)",
        &[],
    )
    .await
    .unwrap();
    let sess_a = sql.sessions.open(&tenant).unwrap();
    let sess_b = sql.sessions.open(&tenant).unwrap();
    // On an empty table, `WHERE id = GET_LOCK('bug117_lock', 0)` must evaluate 0 times; if
    // `eval_const_i64` had folded it as a constant before scanning, session A would acquire the lock!
    let out = sql
        .execute(
            &tenant,
            QueryRequestOpts {
                session_id: Some(sess_a),
                ..qopts()
            },
            "SELECT grp, COUNT(*) FROM t_nondet117 WHERE id = GET_LOCK('bug117_lock', 0) GROUP BY grp",
            &[],
        )
        .await
        .unwrap();
    assert!(out.rows.is_empty());
    // Session B must be able to acquire 'bug117_lock' immediately (returns 1, NOT 0).
    let b_lock = sql
        .execute(
            &tenant,
            QueryRequestOpts {
                session_id: Some(sess_b),
                ..qopts()
            },
            "SELECT GET_LOCK('bug117_lock', 0)",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        b_lock.rows[0][0],
        Datum::Int64(1),
        "BUG-117: non-deterministic GET_LOCK() in WHERE was spuriously folded as a constant before row scan!"
    );
}

/// BUG-118: `execute_fast_read` and all 3 executor fast paths must enforce `max_query_memory_bytes`
/// / `max_tenant_memory_bytes` and release 100% of tracked memory on completion or error.
#[tokio::test]
async fn test_bug118_fast_paths_enforce_memory_quota_and_cleanup() {
    let (_, txn_mgr, _, _, sql, mut tenant) = make_sql_env().await;
    // Set tight 64 KiB memory quota (minimum floor in QueryQos).
    tenant.quota.max_query_memory_bytes = 64 * 1024;
    tenant.quota.max_tenant_memory_bytes = 64 * 1024;
    let admin = TenantContext::default_tenant();

    sql.execute(
        &admin,
        qopts(),
        "CREATE TABLE t_mem118 (id BIGINT PRIMARY KEY, grp BIGINT, tag BIGINT, pad VARCHAR(256), INDEX idx_tag (tag))",
        &[],
    )
    .await
    .unwrap();
    // Insert 600 rows with 200-byte payload (> 120 KiB total) and 600 distinct `grp` values (> 170 KiB group map).
    let pad = "x".repeat(200);
    for chunk in (1..=600i64).collect::<Vec<_>>().chunks(50) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|&i| format!("({i}, {i}, 7, '{pad}')"))
            .collect();
        sql.execute(
            &admin,
            qopts(),
            &format!("INSERT INTO t_mem118 VALUES {}", vals.join(",")),
            &[],
        )
        .await
        .unwrap();
    }

    // 1) fast_read PkRangeLimit (> 64 KiB) must fail with QueryLimitExceeded.
    let err1 = sql
        .execute(
            &tenant,
            qopts(),
            "SELECT id, pad FROM t_mem118 WHERE id BETWEEN 1 AND 600",
            &[],
        )
        .await
        .expect_err("BUG-118: fast_read PkRangeLimit must enforce max_query_memory_bytes");
    assert!(
        matches!(err1, DbError::QueryLimitExceeded(_)),
        "got {err1:?}"
    );
    assert_eq!(sql.tenant_memory_in_use(tenant.tenant_id), 0);

    // 2) try_fast_single_table_group_agg with 600 groups (> 64 KiB) must fail with QueryLimitExceeded.
    let err2 = sql
        .execute(
            &tenant,
            qopts(),
            "SELECT grp, COUNT(*) FROM t_mem118 WHERE id BETWEEN 1 AND 600 GROUP BY grp",
            &[],
        )
        .await
        .expect_err("BUG-118: try_fast_single_table_group_agg must enforce max_query_memory_bytes");
    assert!(
        matches!(err2, DbError::QueryLimitExceeded(_)),
        "got {err2:?}"
    );
    assert_eq!(sql.tenant_memory_in_use(tenant.tenant_id), 0);

    // 3) try_fast_covering_btree_eq_select inside a tx (bypasses fast_read, hits executor fast path)
    // with 600 rows * ~80B = ~48 KiB -> insert 400 more rows so 1000 rows * ~80B > 64 KiB.
    for chunk in (601..=1100i64).collect::<Vec<_>>().chunks(50) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|&i| format!("({i}, {i}, 7, 'y')"))
            .collect();
        sql.execute(
            &admin,
            qopts(),
            &format!("INSERT INTO t_mem118 VALUES {}", vals.join(",")),
            &[],
        )
        .await
        .unwrap();
    }
    let (tx_tok, _) = txn_mgr
        .begin(&tenant, IsolationLevel::RepeatableRead, true)
        .unwrap();
    let tx_id = tx_tok.tx_id;
    let err3 = sql
        .execute(
            &tenant,
            QueryRequestOpts {
                tx_id: Some(tx_id),
                ..qopts()
            },
            "SELECT id, tag FROM t_mem118 WHERE tag = 7",
            &[],
        )
        .await
        .expect_err(
            "BUG-118: try_fast_covering_btree_eq_select must enforce max_query_memory_bytes",
        );
    assert!(
        matches!(err3, DbError::QueryLimitExceeded(_)),
        "got {err3:?}"
    );
    txn_mgr.rollback(tenant.tenant_id, tx_id).await.unwrap();
    assert_eq!(sql.tenant_memory_in_use(tenant.tenant_id), 0);
}

/// BUG-119: `compile_fast_read` must reject unsupported SELECT clauses (`QUALIFY`, `TOP`,
/// `PREWHERE`, `LIMIT BY`, column-alias lists) so the full executor raises `DbError::Unsupported`.
#[tokio::test]
async fn test_bug119_fast_read_rejects_unsupported_sql_clauses() {
    let (_, _, _, _, sql, tenant) = make_sql_env().await;
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE t_cls119 (id BIGINT PRIMARY KEY, v BIGINT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tenant, qopts(), "INSERT INTO t_cls119 VALUES (1, 10)", &[])
        .await
        .unwrap();

    for q in [
        "SELECT id FROM t_cls119 WHERE id = 1 QUALIFY id = 1",
        "SELECT TOP 1 id FROM t_cls119 WHERE id = 1",
        "SELECT id FROM t_cls119 PREWHERE id = 1 WHERE id = 1",
    ] {
        let res = sql.execute(&tenant, qopts(), q, &[]).await;
        assert!(
            matches!(
                res,
                Err(DbError::Unsupported(_)) | Err(DbError::SyntaxError(_))
            ),
            "BUG-119: unsupported clause must NOT silently return rows for `{q}`, got {res:?}"
        );
    }
}

/// BUG-120: 2-shard parallel `try_fast_single_table_group_agg` must enforce shared `max_scan_rows`
/// across both shards (not `2 * max_scan`) and coordinate fallback cleanly.
#[tokio::test]
async fn test_bug120_parallel_group_agg_shared_scan_limit() {
    let (_, _, _, _, sql, mut tenant) = make_sql_env().await;
    let admin = TenantContext::default_tenant();
    sql.execute(
        &admin,
        qopts(),
        "CREATE TABLE t_par120 (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT)",
        &[],
    )
    .await
    .unwrap();
    // Insert 4,200 rows (`id` 1..=4200 -> `hi - lo >= 4000` triggers 2-shard parallel scan).
    for chunk in (1..=4200i64).collect::<Vec<_>>().chunks(200) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|&i| format!("({i}, {}, 1)", i % 10))
            .collect();
        sql.execute(
            &admin,
            qopts(),
            &format!("INSERT INTO t_par120 VALUES {}", vals.join(",")),
            &[],
        )
        .await
        .unwrap();
    }

    // Set `max_scan_rows = 2500`: each shard alone has only 2,100 rows (<= 2500),
    // but combined total is 4,200 (> 2500) -> must fail with QueryLimitExceeded!
    tenant.quota.max_scan_rows = 2500;
    let err = sql
        .execute(
            &tenant,
            qopts(),
            "SELECT grp, COUNT(*), SUM(val) FROM t_par120 WHERE id BETWEEN 1 AND 4200 GROUP BY grp",
            &[],
        )
        .await
        .expect_err("BUG-120: 2-shard parallel group agg must enforce combined max_scan_rows");
    assert!(
        matches!(err, DbError::QueryLimitExceeded(_)),
        "expected QueryLimitExceeded, got {err:?}"
    );
    assert_eq!(sql.tenant_memory_in_use(tenant.tenant_id), 0);

    // With sufficient `max_scan_rows`, verify exact aggregation result.
    tenant.quota.max_scan_rows = 10_000;
    let ok = sql
        .execute(
            &tenant,
            qopts(),
            "SELECT grp, COUNT(*), SUM(val) FROM t_par120 WHERE id BETWEEN 1 AND 4200 GROUP BY grp",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(ok.rows.len(), 10);
    let total_cnt: i64 = ok
        .rows
        .iter()
        .map(|r| match r[1] {
            Datum::Int64(n) => n,
            _ => panic!("expected Int64"),
        })
        .sum();
    assert_eq!(total_cnt, 4200);
}

// ============================================================================
// Router, SDK, Metrics & Quota: BUG-121 .. BUG-126
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// BUG-121: `fast_peek_query_sql` must parse strictly at JSON depth 1 and reject `\` escapes,
    /// so nested `"sql":"SELECT 1"` inside `"params"` and `\u0074x_id` escapes NEVER misroute
    /// writes or transactional queries to a read-only Replica.
    #[test]
    fn prop_bug121_router_fast_peek_depth1_and_unicode_escapes(
        tbl in "[a-z][a-z0-9_]{1,10}",
        tx_hex in "[a-f0-9]{4,12}",
        nested_sql in prop_oneof![Just("SELECT 1"), Just("SELECT id FROM t")],
    ) {
        let headers = HeaderMap::new();

        // 1) `serde_json::Map` orders `"params"` before `"sql"`: nested `"sql":"SELECT 1"` must be skipped.
        let body_write = format!(
            r#"{{"params":[{{"sql":"{nested_sql}"}}],"sql":"DELETE FROM {tbl} WHERE id = 1"}}"#
        );
        let (to_rep, _, _) = decide_routing("/v1/query", None, &headers, &Bytes::from(body_write));
        prop_assert!(!to_rep, "BUG-121: DELETE with nested params.sql must route to Primary");

        // 2) Unicode-escaped `\u0074x_id` must fall back to serde_json and route to Primary.
        let body_tx = format!(r#"{{"\u0074x_id":"{tx_hex}","sql":"SELECT 1"}}"#);
        let (to_rep_tx, _, _) = decide_routing("/v1/query", None, &headers, &Bytes::from(body_tx));
        prop_assert!(!to_rep_tx, "BUG-121: unicode-escaped tx_id must route to Primary");

        // 3) Duplicate `"sql"` key (first SELECT, second DELETE) must route to Primary.
        let body_dup = format!(r#"{{"sql":"SELECT 1","sql":"DELETE FROM {tbl}"}}"#);
        let (to_rep_dup, _, _) = decide_routing("/v1/query", None, &headers, &Bytes::from(body_dup));
        prop_assert!(!to_rep_dup, "BUG-121: duplicate sql key ending in DELETE must route to Primary");

        // 4) Genuine read-only query with nested params still routes to Replica.
        let body_ro = format!(
            r#"{{"params":[{{"sql":"DELETE FROM {tbl}"}}],"sql":"SELECT id FROM {tbl} WHERE id = ?"}}"#
        );
        let (to_rep_ro, _, _) = decide_routing("/v1/query", None, &headers, &Bytes::from(body_ro));
        prop_assert!(to_rep_ro, "genuine SELECT with nested params must route to Replica");
    }

    /// BUG-122: `simpledb_sdk::looks_like_write` must detect multi-statement SQL (`SELECT 1; ...`)
    /// while still treating trailing semicolons and quoted semicolons as read-only.
    #[test]
    fn prop_bug122_sdk_looks_like_write_multi_statement_sql(
        second_stmt in prop_oneof![
            Just("DELETE FROM t"),
            Just("INSERT INTO t VALUES (1)"),
            Just("UPDATE t SET v = 1"),
            Just("DROP TABLE t"),
            Just("/*!50000 DELETE FROM t */"),
        ],
        quoted_val in "[a-zA-Z0-9_ ]{0,10}",
    ) {
        let multi = format!("SELECT 1; {second_stmt}");
        prop_assert!(
            looks_like_write(&multi),
            "BUG-122: multi-statement SQL `{multi}` must be classified as write"
        );
        let single_trailing = format!("SELECT '{quoted_val}; DELETE FROM t'; -- ok");
        prop_assert!(
            !looks_like_write(&single_trailing),
            "single SELECT with quoted semicolon & trailing comment must stay read-only"
        );
    }
}

/// BUG-123: Direct SDK replica routing must recover automatically after cooldown (including `n = 1`
/// single-replica under `Auto`), never blacklist a healthy replica on `503 replica stale`, fail
/// over immediately across healthy sibling replicas without retry storms, and support `query_stream`.
#[tokio::test]
async fn test_bug123_sdk_replica_cooldown_stale_sibling_failover_and_stream() {
    let primary_hits = Arc::new(AtomicUsize::new(0));
    let r1_hits = Arc::new(AtomicUsize::new(0));
    let r2_hits = Arc::new(AtomicUsize::new(0));
    let r1_mode = Arc::new(AtomicUsize::new(0)); // 0=ok, 1=503 stale, 2=503 busy

    let ok_query_body = |tag: &str| {
        json!({
            "columns": [{"name": "src", "type": "VARCHAR"}],
            "rows": [[tag]],
            "rows_affected": 0,
            "last_insert_id": null,
            "lsn": 1,
            "node_role": if tag == "primary" { "primary" } else { "replica" },
            "execution_ms": 0
        })
        .to_string()
    };
    let ok_stream_body = |tag: &str| {
        let role = if tag == "primary" {
            "primary"
        } else {
            "replica"
        };
        format!(
            "{{\"columns\":[{{\"name\":\"src\",\"type\":\"VARCHAR\"}}],\"lsn\":1,\"node_role\":\"{role}\",\"rows_affected\":0}}\n[\"{tag}\"]\n"
        )
    };

    // Spawn mock primary
    let p_hits = primary_hits.clone();
    let p_app = Router::new()
        .route(
            "/v1/query",
            post(move || {
                let h = p_hits.clone();
                async move {
                    h.fetch_add(1, Ordering::Relaxed);
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .body(Body::from(ok_query_body("primary")))
                        .unwrap()
                }
            }),
        )
        .route(
            "/v1/query/stream",
            post(move || async move {
                Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/x-ndjson")
                    .body(Body::from(ok_stream_body("primary")))
                    .unwrap()
            }),
        );
    let p_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p_url = format!("http://{}", p_listener.local_addr().unwrap());
    let p_srv = tokio::spawn(async move { axum::serve(p_listener, p_app).await.unwrap() });

    // Spawn mock replica 1
    let r1_h = r1_hits.clone();
    let r1_m = r1_mode.clone();
    let r1_app = Router::new()
        .route(
            "/v1/query",
            post(move || {
                let h = r1_h.clone();
                let m = r1_m.clone();
                async move {
                    h.fetch_add(1, Ordering::Relaxed);
                    match m.load(Ordering::Acquire) {
                        1 => Response::builder()
                            .status(StatusCode::SERVICE_UNAVAILABLE)
                            .header("content-type", "application/json")
                            .body(Body::from(
                                json!({"code":1205,"sql_state":"HY000","message":"replica stale: local LSN 1 < required LSN 9","retryable":true}).to_string(),
                            ))
                            .unwrap(),
                        2 => Response::builder()
                            .status(StatusCode::SERVICE_UNAVAILABLE)
                            .header("content-type", "application/json")
                            .body(Body::from(
                                json!({"code":1205,"sql_state":"HY000","message":"server busy: overloaded","retryable":true}).to_string(),
                            ))
                            .unwrap(),
                        _ => Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "application/json")
                            .body(Body::from(ok_query_body("r1")))
                            .unwrap(),
                    }
                }
            }),
        )
        .route(
            "/v1/query/stream",
            post(move || async move {
                Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/x-ndjson")
                    .body(Body::from(ok_stream_body("r1")))
                    .unwrap()
            }),
        );
    let r1_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let r1_url = format!("http://{}", r1_listener.local_addr().unwrap());
    let r1_srv = tokio::spawn(async move { axum::serve(r1_listener, r1_app).await.unwrap() });

    // Spawn mock replica 2
    let r2_h = r2_hits.clone();
    let r2_app = Router::new()
        .route(
            "/v1/query",
            post(move || {
                let h = r2_h.clone();
                async move {
                    h.fetch_add(1, Ordering::Relaxed);
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .body(Body::from(ok_query_body("r2")))
                        .unwrap()
                }
            }),
        )
        .route(
            "/v1/query/stream",
            post(move || async move {
                Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/x-ndjson")
                    .body(Body::from(ok_stream_body("r2")))
                    .unwrap()
            }),
        );
    let r2_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let r2_url = format!("http://{}", r2_listener.local_addr().unwrap());
    let r2_srv = tokio::spawn(async move { axum::serve(r2_listener, r2_app).await.unwrap() });

    // (a) Single replica (`n = 1`) under Auto: recovers automatically after 50ms cooldown!
    r1_mode.store(2, Ordering::Release); // busy 503 -> marks r1 unhealthy
    let cli_single = SimpleDbClient::builder(&p_url)
        .replicas([&r1_url])
        .read_preference(ReadPreference::Auto)
        .replica_cooldown(Duration::from_millis(50))
        .retry_policy(RetryPolicy {
            max_retries: 3,
            base_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(20),
        })
        .build()
        .unwrap();
    // Issue 2 queries under Auto: cursor=0 hits primary, cursor=1 hits r1 (fails ONCE -> falls back to primary).
    for _ in 0..2 {
        let r = cli_single.query("SELECT 1", vec![]).await.unwrap();
        assert_eq!(r.rows[0][0], Datum::String("primary".into()));
    }
    assert_eq!(
        r1_hits.load(Ordering::Relaxed),
        1,
        "BUG-123: failing replica must be tried ONCE before failing over (no retry storm)"
    );
    // Recover r1 and wait past cooldown.
    r1_mode.store(0, Ordering::Release);
    tokio::time::sleep(Duration::from_millis(70)).await;
    let mut saw_r1 = false;
    for _ in 0..4 {
        let r = cli_single.query("SELECT 1", vec![]).await.unwrap();
        if r.rows[0][0] == Datum::String("r1".into()) {
            saw_r1 = true;
            break;
        }
    }
    assert!(
        saw_r1,
        "BUG-123: single replica (n=1) under Auto must recover automatically after cooldown"
    );

    // (b) 2 replicas: `503 replica stale` on r1 fails over to healthy sibling r2 WITHOUT blacklisting r1!
    r1_hits.store(0, Ordering::Relaxed);
    r2_hits.store(0, Ordering::Relaxed);
    primary_hits.store(0, Ordering::Relaxed);
    r1_mode.store(1, Ordering::Release); // stale 503
    let cli_dual = SimpleDbClient::builder(&p_url)
        .replicas([&r1_url, &r2_url])
        .read_preference(ReadPreference::ReplicaPrefer)
        .replica_cooldown(Duration::from_secs(60)) // long cooldown proves stale did NOT blacklist r1!
        .build()
        .unwrap();
    let res = cli_dual.query("SELECT 1", vec![]).await.unwrap();
    assert_eq!(
        res.rows[0][0],
        Datum::String("r2".into()),
        "BUG-123: stale r1 must fail over to healthy sibling r2, not skip to primary"
    );
    assert_eq!(primary_hits.load(Ordering::Relaxed), 0);
    assert_eq!(r1_hits.load(Ordering::Relaxed), 1);

    // Now make r1 healthy immediately (still well inside 60s cooldown!): r1 MUST still be eligible!
    r1_mode.store(0, Ordering::Release);
    let mut hit_r1_after_stale = false;
    for _ in 0..4 {
        let r = cli_dual
            .query_with_opts("SELECT 1", vec![], QueryOptions::default())
            .await
            .unwrap();
        if r.rows[0][0] == Datum::String("r1".into()) {
            hit_r1_after_stale = true;
            break;
        }
    }
    assert!(
        hit_r1_after_stale,
        "BUG-123: 503 ReplicaStale must NOT blacklist a healthy replica"
    );

    // (c) `query_stream` honors configured replicas instead of hardcoding primary.
    let mut stream = cli_dual.query_stream("SELECT 1", vec![]).await.unwrap();
    let first_row = stream.next_row().await.unwrap().expect("one stream row");
    assert!(
        first_row[0] == Datum::String("r1".into()) || first_row[0] == Datum::String("r2".into()),
        "BUG-123: query_stream must route to replicas under ReplicaPrefer, got {:?}",
        first_row[0]
    );

    p_srv.abort();
    r1_srv.abort();
    r2_srv.abort();
}

/// BUG-124: `ServerMetrics::render_prometheus` must never evict `"default"` tenant metrics even
/// when scraped on a Replica whose `TenantRegistry` is empty before initial WAL catch-up.
#[tokio::test]
async fn test_bug124_metrics_default_tenant_survives_empty_catalog_scrape() {
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    };
    let storage = PrimaryStorage::open(cfg).await.unwrap();
    // Intentionally do NOT call `tenants.bootstrap()` -> simulates unsynced Replica with 0 tenants!
    let tenants = TenantRegistry::new(storage.clone());
    let catalog = CatalogManager::new(storage.clone());
    let txn_mgr = TxnManager::new("metrics-r4", TxnConfig::default(), storage.clone());
    let sql = SqlEngine::new(
        storage.clone(),
        txn_mgr.clone(),
        catalog,
        tenants.clone(),
        10_000,
        64 * 1024 * 1024,
    );
    let metrics = ServerMetrics::new(NodeRole::Replica);
    let diag = DiagnosticsStore::new(DiagnosticsConfig::default());
    let snap = storage.metrics_snapshot();

    metrics.record_query("default", false, 5, 120);
    for scrape in 1..=3 {
        let text = metrics
            .render_prometheus(
                NodeRole::Replica,
                &snap,
                0,
                &tenants,
                txn_mgr.lock_manager(),
                &diag,
                &sql,
            )
            .await;
        assert!(
            text.contains(r#"simpledb_tenant_queries_total{role="replica",tenant="default"} 1"#),
            "BUG-124: default tenant metrics missing on scrape #{scrape}:\n{text}"
        );
    }
}

/// BUG-125: Concurrent read-path exact-ns GCRA + write-path FP mode transition must linearize
/// strictly via `QPS_FP_SENTINEL` and never over-admit beyond `max_qps`.
#[test]
fn test_bug125_quota_enforcer_concurrent_fp_transition_never_overadmits() {
    let enforcer = QuotaEnforcer::new();
    // Create two contexts for the same tenant:
    // - reader: max_qps = 20 (exact divisor of 1e9 -> lock-free ns fast path!)
    // - writer: max_qps = 20, max_write_qps = 7 (non-divisor of 1e9 -> triggers `QPS_FP_SENTINEL` transition!)
    let mut read_ctx = TenantContext::default_tenant();
    read_ctx.tenant_id = 999;
    read_ctx.tenant_slug = "bug125".into();
    read_ctx.quota.max_concurrent_queries = 256;
    read_ctx.quota.max_qps = 20;
    read_ctx.quota.max_write_qps = 20;

    let mut write_ctx = read_ctx.clone();
    write_ctx.quota.max_write_qps = 7; // 1_000_000_000 % 7 != 0 -> enters FP buckets

    let admitted = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let start = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..8 {
        let enf = enforcer.clone();
        let rc = read_ctx.clone();
        let wc = write_ctx.clone();
        let adm = admitted.clone();
        let bar = barrier.clone();
        handles.push(std::thread::spawn(move || {
            bar.wait();
            for _ in 0..40 {
                let res = if tid == 0 {
                    enf.acquire(&wc, true)
                } else {
                    enf.acquire(&rc, false)
                };
                if res.is_ok() {
                    adm.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let elapsed_ms = start.elapsed().as_millis();
    // Even allowing generous clock refill during execution, total admitted in a few ms MUST be <= 20 + ceil(20 * elapsed_s).
    let max_allowed = 20 + ((elapsed_ms as usize * 20) / 1000) + 1;
    let total = admitted.load(Ordering::Relaxed);
    assert!(
        total <= max_allowed,
        "BUG-125: concurrent fp_mode transition over-admitted {total} > {max_allowed} (elapsed={elapsed_ms}ms)"
    );
    assert!(total >= 1, "at least one request must succeed");
}

/// BUG-126: Router must stream `/internal/events` SSE responses immediately (not hang 60s waiting
/// for EOF in `upstream.bytes()`) and stream large (> 512 KiB) payloads without truncation.
#[tokio::test]
async fn test_bug126_router_streams_sse_internal_events_and_large_payloads() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let large_payload = Bytes::from(vec![b'A'; 768 * 1024]); // 768 KiB > 512 KiB cap
    let lp = large_payload.clone();

    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_url = format!("http://{}", up_listener.local_addr().unwrap());
    let up_srv = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = up_listener.accept().await else {
                break;
            };
            let lp_c = lp.clone();
            tokio::spawn(async move {
                let mut req_buf = vec![0u8; 4096];
                let Ok(n) = sock.read(&mut req_buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let head = String::from_utf8_lossy(&req_buf[..n]);
                let first_line = head.lines().next().unwrap_or("");
                if first_line.starts_with("GET /v1/health ") {
                    let body = r#"{"status":"ok","role":"primary","lsn":1}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else if first_line.starts_with("GET /internal/events ") {
                    // Emit one SSE frame immediately and keep the stream open (simulating live SSE).
                    let frame = b"data: hello-sse\n\n";
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n{:x}\r\n",
                        frame.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(frame).await;
                    let _ = sock.write_all(b"\r\n").await;
                    let _ = sock.flush().await;
                    tokio::time::sleep(Duration::from_secs(30)).await;
                } else if first_line.starts_with("POST /v1/query ") {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        lp_c.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&lp_c).await;
                    let _ = sock.flush().await;
                }
            });
        }
    });

    let router = start_router_node(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        up_url,
        Vec::new(),
    )
    .await
    .unwrap();
    let router_url = format!("http://{}", router.addr);
    let cli = reqwest::Client::new();

    // 1) `/internal/events` MUST return headers + first SSE chunk immediately (< 3s, NOT 60s hang).
    let mut sse_resp = tokio::time::timeout(
        Duration::from_secs(3),
        cli.get(format!("{router_url}/internal/events")).send(),
    )
    .await
    .expect("BUG-126: /internal/events hung waiting for upstream EOF!")
    .unwrap();
    assert_eq!(sse_resp.status(), reqwest::StatusCode::OK);
    let first_chunk = tokio::time::timeout(Duration::from_secs(3), sse_resp.chunk())
        .await
        .expect("BUG-126: first SSE chunk timed out")
        .unwrap()
        .expect("SSE stream must yield initial event");
    assert_eq!(&first_chunk[..], b"data: hello-sse\n\n");
    drop(sse_resp);

    // 2) Large 768 KiB payload streams cleanly and matches byte-for-byte.
    let big_resp = cli
        .post(format!("{router_url}/v1/query"))
        .header("x-db-read-preference", HeaderValue::from_static("primary"))
        .body(r#"{"sql":"SELECT 1"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(big_resp.status(), reqwest::StatusCode::OK);
    let got_bytes = big_resp.bytes().await.unwrap();
    assert_eq!(got_bytes.len(), large_payload.len());
    assert_eq!(got_bytes, large_payload);

    router.shutdown().await;
    up_srv.abort();
}
