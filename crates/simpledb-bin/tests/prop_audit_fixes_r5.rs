//! 1-to-1 Property-Based & Regression Test Suite for Round 5 Severe P0/P1 Bugs (BUG-127 .. BUG-138).
//! (BUG-128 and BUG-129 also have direct crate-internal unit tests in `simpledb-storage` covering
//! `ManifestCoordinator` immediate fencing and sector-straddling torn writes in `wal_voter` / `local_wal`.)

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use proptest::prelude::*;
use serde_json::json;
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, ReadPreference, TenantContext};
use simpledb_router::start_router_node;
use simpledb_sdk::{RetryPolicy, SimpleDbClient};
use simpledb_server::start_primary_node;
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PrimaryStorage, ReplicaStorage, StorageEngine};
use simpledb_txn::TxnManager;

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
    let txn_mgr = TxnManager::new("prop-r5", TxnConfig::default(), storage.clone());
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

/// BUG-127: `ReplicaStorage::pull_newer_manifest` must bump cluster/catalog metadata epochs BEFORE
/// publishing `visible_lsn`, so any concurrent `wait_for_lsn` reader observing the new manifest LSN
/// immediately sees invalidated metadata epochs (revoked API keys & post-DDL schemas).
#[tokio::test]
async fn test_bug127_replica_manifest_pull_invalidates_epochs_before_visible_lsn() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().to_string(),
        },
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    };
    let primary = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let p_tenants = TenantRegistry::new(primary.clone());
    p_tenants.bootstrap().await.unwrap();
    let p_catalog = CatalogManager::new(primary.clone());
    let p_txn = TxnManager::new("r5-p", TxnConfig::default(), primary.clone());
    let p_sql = SqlEngine::new(
        primary.clone(),
        p_txn,
        p_catalog,
        p_tenants.clone(),
        10_000,
        64 * 1024 * 1024,
    );
    let admin = TenantContext::default_tenant();
    p_sql
        .execute(
            &admin,
            qopts(),
            "CREATE TABLE t_rep127 (id BIGINT PRIMARY KEY, v BIGINT)",
            &[],
        )
        .await
        .unwrap();
    p_sql
        .execute(&admin, qopts(), "INSERT INTO t_rep127 VALUES (1, 10)", &[])
        .await
        .unwrap();
    primary.flush_memtable().await.unwrap();

    // Open Replica and prime its `TenantRegistry` + `FastReadTemplate` caches.
    let replica = ReplicaStorage::open(cfg).await.unwrap();
    replica.sync_once().await.unwrap();
    let r_tenants = TenantRegistry::new(replica.clone());
    let r_catalog = CatalogManager::new(replica.clone());
    let r_txn = TxnManager::new("r5-r", TxnConfig::default(), replica.clone());
    let r_sql = SqlEngine::new(
        replica.clone(),
        r_txn,
        r_catalog,
        r_tenants.clone(),
        10_000,
        64 * 1024 * 1024,
    );
    let r1 = r_sql
        .execute(
            &admin,
            qopts(),
            "SELECT * FROM t_rep127 WHERE id = ?",
            &[Datum::Int64(1)],
        )
        .await
        .unwrap();
    assert_eq!(r1.rows, vec![vec![Datum::Int64(1), Datum::Int64(10)]]);
    let old_cluster_ep = replica.cluster_meta_epoch();
    let (old_cat_ep, _) = replica.tenant_catalog_meta(admin.tenant_id);

    // Primary executes DDL (`ALTER TABLE ADD COLUMN`) + writes a new row and flushes a NEW manifest.
    p_sql
        .execute(
            &admin,
            qopts(),
            "ALTER TABLE t_rep127 ADD COLUMN extra BIGINT DEFAULT 99",
            &[],
        )
        .await
        .unwrap();
    let w_out = p_sql
        .execute(
            &admin,
            qopts(),
            "INSERT INTO t_rep127 VALUES (2, 20, 777)",
            &[],
        )
        .await
        .unwrap();
    primary.flush_memtable().await.unwrap();

    // Replica pulls newer manifest: as soon as `visible_lsn` reaches `w_out.lsn`, BOTH
    // `cluster_meta_epoch` and `tenant_catalog_meta` MUST already be bumped!
    replica.sync_once().await.unwrap();
    assert!(replica.visible_lsn() >= w_out.lsn);
    assert!(
        replica.cluster_meta_epoch() > old_cluster_ep,
        "BUG-127: cluster_meta_epoch must bump on manifest pull"
    );
    let (new_cat_ep, new_cat_lsn) = replica.tenant_catalog_meta(admin.tenant_id);
    assert!(
        new_cat_ep > old_cat_ep && new_cat_lsn >= w_out.lsn,
        "BUG-127: tenant_catalog_meta must bump on manifest pull"
    );

    // Cached `FastReadTemplate` must see the new 3-column schema immediately!
    let r2 = r_sql
        .execute(
            &admin,
            QueryRequestOpts {
                min_lsn: Some(w_out.lsn),
                ..qopts()
            },
            "SELECT * FROM t_rep127 WHERE id = ?",
            &[Datum::Int64(2)],
        )
        .await
        .unwrap();
    assert_eq!(
        r2.rows,
        vec![vec![Datum::Int64(2), Datum::Int64(20), Datum::Int64(777)]]
    );
}

/// BUG-130: `DROP INDEX idx ON [db.]tbl` must target ONLY the specified table & database, never
/// dropping a same-named index / UNIQUE constraint from another table.
#[tokio::test]
async fn test_bug130_drop_index_on_table_targets_exact_table_and_db() {
    let (_, _, _, _, sql, tenant) = make_sql_env().await;
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE a (id INT PRIMARY KEY, x INT, UNIQUE KEY idx_x (x))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE b (id INT PRIMARY KEY, x INT, INDEX idx_x (x))",
        &[],
    )
    .await
    .unwrap();

    // Drop `idx_x` specifically on `b` (lexicographically after `a`).
    sql.execute(&tenant, qopts(), "DROP INDEX idx_x ON b", &[])
        .await
        .unwrap();

    // Table `a`'s UNIQUE index MUST remain intact (duplicate `x` must fail!).
    sql.execute(&tenant, qopts(), "INSERT INTO a VALUES (1, 100)", &[])
        .await
        .unwrap();
    let dup = sql
        .execute(&tenant, qopts(), "INSERT INTO a VALUES (2, 100)", &[])
        .await;
    assert!(
        matches!(dup, Err(DbError::DuplicateKey(_))),
        "BUG-130: table `a`'s UNIQUE constraint was destroyed by `DROP INDEX idx_x ON b`! got {dup:?}"
    );

    // Table `b`'s index was actually dropped (dropping again without IF EXISTS fails with IndexNotFound).
    let again = sql
        .execute(&tenant, qopts(), "DROP INDEX idx_x ON b", &[])
        .await;
    assert!(
        matches!(again, Err(DbError::IndexNotFound(_))),
        "expected IndexNotFound on `b`, got {again:?}"
    );

    // Dropping on a nonexistent table MUST fail with TableNotFound (NOT drop `a.idx_x`!).
    let missing_tbl = sql
        .execute(&tenant, qopts(), "DROP INDEX idx_x ON no_such_tbl", &[])
        .await;
    assert!(
        matches!(missing_tbl, Err(DbError::TableNotFound(_))),
        "expected TableNotFound, got {missing_tbl:?}"
    );

    // Cross-database `DROP INDEX idx_x ON db2.c` drops `db2.c.idx_x`, leaving `default.a.idx_x` intact!
    sql.execute(&tenant, qopts(), "CREATE DATABASE db2", &[])
        .await
        .unwrap();
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE db2.c (id INT PRIMARY KEY, x INT, INDEX idx_x (x))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tenant, qopts(), "DROP INDEX idx_x ON db2.c", &[])
        .await
        .unwrap();
    // `a.idx_x` still intact!
    let dup2 = sql
        .execute(&tenant, qopts(), "INSERT INTO a VALUES (3, 100)", &[])
        .await;
    assert!(matches!(dup2, Err(DbError::DuplicateKey(_))));
    // `db2.c.idx_x` is gone!
    let gone_db2 = sql
        .execute(&tenant, qopts(), "DROP INDEX idx_x ON db2.c", &[])
        .await;
    assert!(matches!(gone_db2, Err(DbError::IndexNotFound(_))));
}

/// BUG-131: `CREATE TABLE` and `ALTER TABLE ADD COLUMN` must reject reserved `_rowid`.
#[tokio::test]
async fn test_bug131_create_and_alter_table_reject_reserved_rowid_column() {
    let (_, _, _, _, sql, tenant) = make_sql_env().await;

    for ddl in [
        "CREATE TABLE bad_r1 (_rowid INT, a INT)",
        "CREATE TABLE bad_r2 (_ROWID BIGINT PRIMARY KEY, a INT)",
    ] {
        let res = sql.execute(&tenant, qopts(), ddl, &[]).await;
        assert!(
            matches!(res, Err(DbError::SemanticError(_))),
            "BUG-131: `{ddl}` must reject reserved `_rowid`, got {res:?}"
        );
    }

    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE ok_r (id INT PRIMARY KEY)",
        &[],
    )
    .await
    .unwrap();
    let alt = sql
        .execute(
            &tenant,
            qopts(),
            "ALTER TABLE ok_r ADD COLUMN _rowid INT",
            &[],
        )
        .await;
    assert!(
        matches!(alt, Err(DbError::SemanticError(_))),
        "BUG-131: ALTER TABLE ADD COLUMN _rowid must be rejected, got {alt:?}"
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// BUG-132: `fast_read.rs` `PkRangeLimit` must NOT ignore `SELECT` alias shadowing of `ORDER BY`.
    #[test]
    fn prop_bug132_fast_read_pk_range_respects_order_by_alias_shadowing(
        vals in prop::collection::vec(-1000i64..=1000, 3..10),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (_, _, _, _, sql, tenant) = make_sql_env().await;
            sql.execute(
                &tenant,
                qopts(),
                "CREATE TABLE t_sh132 (id BIGINT PRIMARY KEY, v BIGINT)",
                &[],
            )
            .await
            .unwrap();
            for (idx, &v) in vals.iter().enumerate() {
                sql.execute(
                    &tenant,
                    qopts(),
                    "INSERT INTO t_sh132 VALUES (?, ?)",
                    &[Datum::Int64((idx + 1) as i64), Datum::Int64(v)],
                )
                .await
                .unwrap();
            }
            let min_v = *vals.iter().min().unwrap();
            let max_v = *vals.iter().max().unwrap();
            let hi = vals.len() as i64;
            // Execute twice to exercise both cold and cached `FastReadTemplate`.
            for _ in 0..2 {
                let asc = sql
                    .execute(
                        &tenant,
                        qopts(),
                        "SELECT v AS id FROM t_sh132 WHERE id BETWEEN 1 AND ? ORDER BY id ASC LIMIT 1",
                        &[Datum::Int64(hi)],
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    asc.rows,
                    vec![vec![Datum::Int64(min_v)]],
                    "BUG-132: ORDER BY id must sort by alias `v AS id` ASC"
                );
                let desc = sql
                    .execute(
                        &tenant,
                        qopts(),
                        "SELECT v AS id FROM t_sh132 WHERE id BETWEEN 1 AND ? ORDER BY id DESC LIMIT 1",
                        &[Datum::Int64(hi)],
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    desc.rows,
                    vec![vec![Datum::Int64(max_v)]],
                    "BUG-132: ORDER BY id must sort by alias `v AS id` DESC"
                );
            }
        });
    }
}

/// BUG-133: DML (`UPDATE`/`INSERT`) and `BEFORE` triggers must NOT mutate hidden implicit `_rowid`
/// or generated columns, preventing auto-increment desync and `DuplicateKey("PRIMARY")`.
#[tokio::test]
async fn test_bug133_dml_and_triggers_cannot_mutate_implicit_rowid_or_generated_cols() {
    let (_, _, _, _, sql, tenant) = make_sql_env().await;
    sql.execute(&tenant, qopts(), "CREATE TABLE t_pkless (a INT)", &[])
        .await
        .unwrap();
    sql.execute(&tenant, qopts(), "INSERT INTO t_pkless VALUES (10)", &[])
        .await
        .unwrap();

    // 1) Direct UPDATE to `_rowid` must fail.
    let upd = sql
        .execute(&tenant, qopts(), "UPDATE t_pkless SET _rowid = 2", &[])
        .await;
    assert!(
        matches!(upd, Err(DbError::SemanticError(_))),
        "BUG-133: UPDATE SET _rowid must fail, got {upd:?}"
    );

    // 2) Direct INSERT targeting `_rowid` must fail.
    let ins = sql
        .execute(
            &tenant,
            qopts(),
            "INSERT INTO t_pkless (_rowid, a) VALUES (2, 20)",
            &[],
        )
        .await;
    assert!(
        matches!(ins, Err(DbError::SemanticError(_))),
        "BUG-133: INSERT (_rowid, ...) must fail, got {ins:?}"
    );

    // 3) BEFORE UPDATE trigger mutating `NEW._rowid` must fail.
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TRIGGER tr_bad_rowid BEFORE UPDATE ON t_pkless FOR EACH ROW SET NEW._rowid = 2",
        &[],
    )
    .await
    .unwrap();
    let trg_upd = sql
        .execute(&tenant, qopts(), "UPDATE t_pkless SET a = 11", &[])
        .await;
    assert!(
        matches!(trg_upd, Err(DbError::SemanticError(_))),
        "BUG-133: trigger SET NEW._rowid must fail, got {trg_upd:?}"
    );

    // Subsequent normal INSERT must still succeed without DuplicateKey("PRIMARY").
    sql.execute(&tenant, qopts(), "INSERT INTO t_pkless VALUES (20)", &[])
        .await
        .unwrap();

    // 4) BEFORE INSERT trigger mutating a GENERATED column must fail.
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TABLE t_gen133 (id INT PRIMARY KEY, x INT, g INT GENERATED ALWAYS AS (x * 2) STORED)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tenant,
        qopts(),
        "CREATE TRIGGER tr_bad_gen BEFORE INSERT ON t_gen133 FOR EACH ROW SET NEW.g = 999",
        &[],
    )
    .await
    .unwrap();
    let gen_ins = sql
        .execute(
            &tenant,
            qopts(),
            "INSERT INTO t_gen133 (id, x) VALUES (1, 5)",
            &[],
        )
        .await;
    assert!(
        matches!(gen_ins, Err(DbError::SemanticError(_))),
        "BUG-133: trigger SET NEW.<generated_col> must fail, got {gen_ins:?}"
    );
}

/// BUG-134: `FastReadTemplate::needs_async_timeout` must include `offset` (`offset + limit`) and
/// validate `(tid, eff_db, catalog_epoch)` before trusting a cached `PkPointGet` across tenants.
#[tokio::test]
async fn test_bug134_fast_read_cross_tenant_plan_and_offset_isolation() {
    let (_, _, _, tenants, sql, admin) = make_sql_env().await;
    let t_a = tenants
        .create_tenant(
            "r5_ta".to_string(),
            Some(simpledb_common::TenantQuota::default()),
        )
        .await
        .unwrap();
    let t_b = tenants
        .create_tenant(
            "r5_tb".to_string(),
            Some(simpledb_common::TenantQuota::default()),
        )
        .await
        .unwrap();
    let mut ctx_a = TenantContext::default_tenant();
    ctx_a.tenant_id = t_a.0.tenant_id;
    ctx_a.tenant_slug = t_a.0.slug.clone();
    let mut ctx_b = TenantContext::default_tenant();
    ctx_b.tenant_id = t_b.0.tenant_id;
    ctx_b.tenant_slug = t_b.0.slug.clone();

    // Tenant A: `c` is PK (`PkPointGet`). Tenant B: `id` is PK and `c` is non-unique B-Tree (`CoveringBTreeEq`).
    sql.execute(
        &ctx_a,
        qopts(),
        "CREATE TABLE shared_tbl (c BIGINT PRIMARY KEY, id BIGINT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &ctx_a,
        qopts(),
        "INSERT INTO shared_tbl VALUES (1, 100)",
        &[],
    )
    .await
    .unwrap();

    sql.execute(
        &ctx_b,
        qopts(),
        "CREATE TABLE shared_tbl (id BIGINT PRIMARY KEY, c BIGINT, INDEX idx_c (c))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &ctx_b,
        qopts(),
        "INSERT INTO shared_tbl VALUES (1, 1), (2, 1), (3, 1)",
        &[],
    )
    .await
    .unwrap();

    // Identical SQL text executed by Tenant A (caches `PkPointGet`) then Tenant B (`CoveringBTreeEq`).
    let q = "SELECT id, c FROM shared_tbl WHERE c = 1";
    let res_a = sql.execute(&ctx_a, qopts(), q, &[]).await.unwrap();
    assert_eq!(res_a.rows, vec![vec![Datum::Int64(100), Datum::Int64(1)]]);
    let res_b = sql.execute(&ctx_b, qopts(), q, &[]).await.unwrap();
    assert_eq!(res_b.rows.len(), 3);

    // Large OFFSET (`LIMIT 1 OFFSET 2000`) on `PkRangeLimit` respects `max_scan_rows` & offset cleanly.
    sql.execute(
        &admin,
        qopts(),
        "CREATE TABLE t_off134 (id BIGINT PRIMARY KEY, v BIGINT)",
        &[],
    )
    .await
    .unwrap();
    let mut lim_ctx = admin.clone();
    lim_ctx.quota.max_scan_rows = 500;
    for chunk in (1..=600i64).collect::<Vec<_>>().chunks(100) {
        let vals: Vec<String> = chunk.iter().map(|&i| format!("({i}, {i})")).collect();
        sql.execute(
            &admin,
            qopts(),
            &format!("INSERT INTO t_off134 VALUES {}", vals.join(",")),
            &[],
        )
        .await
        .unwrap();
    }
    let err = sql
        .execute(
            &lim_ctx,
            qopts(),
            "SELECT id, v FROM t_off134 WHERE id BETWEEN 1 AND 600 LIMIT 1 OFFSET 550",
            &[],
        )
        .await;
    assert!(matches!(err, Err(DbError::QueryLimitExceeded(_))));
}

/// BUG-135: Router must strip RFC 9110 §7.6.1 hop-by-hop & `Connection:`-nominated headers BEFORE
/// resolving tenant/cell, routing, or `safe_503` idempotency — eliminating Router/upstream desync.
#[tokio::test]
async fn test_bug135_router_strips_connection_nominated_headers_before_routing() {
    let cell1_hits = Arc::new(AtomicUsize::new(0));
    let cell2_hits = Arc::new(AtomicUsize::new(0));
    let cell1_saw_tenant_hdr = Arc::new(AtomicUsize::new(0));
    let cell1_saw_idem_hdr = Arc::new(AtomicUsize::new(0));

    let make_cell = |hits: Arc<AtomicUsize>,
                     saw_t: Arc<AtomicUsize>,
                     saw_i: Arc<AtomicUsize>,
                     tag: &'static str| {
        Router::new()
            .route(
                "/v1/health",
                get(|| async {
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .body(Body::from(r#"{"status":"ok","role":"primary","lsn":1}"#))
                        .unwrap()
                }),
            )
            .route(
                "/v1/query",
                post(move |headers: HeaderMap| {
                    let h = hits.clone();
                    let st = saw_t.clone();
                    let si = saw_i.clone();
                    async move {
                        h.fetch_add(1, Ordering::Relaxed);
                        if headers.contains_key("x-db-tenant") {
                            st.fetch_add(1, Ordering::Relaxed);
                        }
                        if headers.contains_key("idempotency-key") {
                            si.fetch_add(1, Ordering::Relaxed);
                        }
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "application/json")
                            .body(Body::from(format!(r#"{{"cell":"{tag}"}}"#)))
                            .unwrap()
                    }
                }),
            )
    };

    let c1_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let c1_url = format!("http://{}", c1_l.local_addr().unwrap());
    let c1_srv = tokio::spawn(
        axum::serve(
            c1_l,
            make_cell(
                cell1_hits.clone(),
                cell1_saw_tenant_hdr.clone(),
                cell1_saw_idem_hdr.clone(),
                "cell-1",
            ),
        )
        .into_future(),
    );

    let c2_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let c2_url = format!("http://{}", c2_l.local_addr().unwrap());
    let c2_srv = tokio::spawn(
        axum::serve(
            c2_l,
            make_cell(
                cell2_hits.clone(),
                Arc::new(AtomicUsize::new(0)),
                Arc::new(AtomicUsize::new(0)),
                "cell-2",
            ),
        )
        .into_future(),
    );

    let router = start_router_node(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        c1_url,
        Vec::new(),
    )
    .await
    .unwrap();
    let rurl = format!("http://{}", router.addr);
    let cli = reqwest::Client::new();

    // Register `cell-2` and bind `tenant_b` -> `cell-2`.
    let reg = cli
        .post(format!("{rurl}/v1/router/cells"))
        .json(&json!({"cell_id": "cell-2", "primary_url": c2_url, "replica_urls": []}))
        .send()
        .await
        .unwrap();
    assert!(
        reg.status().is_success(),
        "register cell-2: {:?}",
        reg.status()
    );
    let bind = cli
        .put(format!("{rurl}/v1/router/tenants/tenant_b/cell"))
        .json(&json!({"cell_id": "cell-2"}))
        .send()
        .await
        .unwrap();
    assert!(
        bind.status().is_success(),
        "bind tenant_b: {:?}",
        bind.status()
    );

    // Sanity: normal request with `x-db-tenant: tenant_b` routes to `cell-2`.
    let norm = cli
        .post(format!("{rurl}/v1/query"))
        .header("x-db-tenant", "tenant_b")
        .body(r#"{"sql":"SELECT 1"}"#)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        norm.contains("cell-2"),
        "normal tenant_b must hit cell-2, got {norm}"
    );
    assert_eq!(cell2_hits.load(Ordering::Relaxed), 1);

    // Adversarial: `Connection: x-db-tenant, idempotency-key` nominates both headers as hop-by-hop.
    // Router MUST strip them BEFORE cell resolution so the request resolves to default `cell-1`
    // (NOT `cell-2` with stripped `x-db-tenant`!) and upstream sees neither header.
    let adv = cli
        .post(format!("{rurl}/v1/query"))
        .header("connection", "x-db-tenant, idempotency-key")
        .header("x-db-tenant", "tenant_b")
        .header("idempotency-key", "k-hop")
        .body(r#"{"sql":"SELECT 1"}"#)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        adv.contains("cell-1"),
        "BUG-135: Connection-nominated x-db-tenant must NOT route to cell-2! got {adv}"
    );
    assert_eq!(
        cell2_hits.load(Ordering::Relaxed),
        1,
        "cell-2 must not be hit"
    );
    assert_eq!(cell1_hits.load(Ordering::Relaxed), 1);
    assert_eq!(cell1_saw_tenant_hdr.load(Ordering::Relaxed), 0);
    assert_eq!(cell1_saw_idem_hdr.load(Ordering::Relaxed), 0);

    router.shutdown().await;
    c1_srv.abort();
    c2_srv.abort();
}

/// BUG-136: `/v1/query/stream` idempotency replay must patch NDJSON line-1 `StreamHeader.lsn` with
/// the persisted committed `lsn` (matching `X-DB-LSN`), preserving causal RYW.
#[tokio::test]
async fn test_bug136_query_stream_idempotency_replay_patches_committed_lsn() {
    let storage_cfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    };
    let node = start_primary_node(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        "r5-idem-cell",
        storage_cfg,
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let base = format!("http://{}", node.addr);
    let cli = reqwest::Client::new();

    // Create table first.
    let ddl = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "CREATE TABLE t_st136 (id INT PRIMARY KEY)"}))
        .send()
        .await
        .unwrap();
    assert!(ddl.status().is_success());

    // First `/v1/query/stream` write with `Idempotency-Key`.
    let r1 = cli
        .post(format!("{base}/v1/query/stream"))
        .header("idempotency-key", "stream-k136")
        .json(&json!({"sql": "INSERT INTO t_st136 VALUES (1)"}))
        .send()
        .await
        .unwrap();
    assert!(r1.status().is_success());
    let hdr_lsn_1: u64 = r1
        .headers()
        .get("x-db-lsn")
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let body1 = r1.text().await.unwrap();
    let line1_1: serde_json::Value = serde_json::from_str(body1.lines().next().unwrap()).unwrap();
    assert_eq!(line1_1["lsn"].as_u64().unwrap(), hdr_lsn_1);

    // Replay the exact same `/v1/query/stream` request with the same `Idempotency-Key`.
    let r2 = cli
        .post(format!("{base}/v1/query/stream"))
        .header("idempotency-key", "stream-k136")
        .json(&json!({"sql": "INSERT INTO t_st136 VALUES (1)"}))
        .send()
        .await
        .unwrap();
    assert!(r2.status().is_success());
    assert_eq!(
        r2.headers()
            .get("x-idempotency-replayed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    let hdr_lsn_2: u64 = r2
        .headers()
        .get("x-db-lsn")
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(hdr_lsn_2, hdr_lsn_1);
    let body2 = r2.text().await.unwrap();
    let line1_2: serde_json::Value = serde_json::from_str(body2.lines().next().unwrap()).unwrap();
    assert_eq!(
        line1_2["lsn"].as_u64().unwrap(),
        hdr_lsn_1,
        "BUG-136: replayed NDJSON StreamHeader.lsn must match committed X-DB-LSN (not stale pre-commit read_ts)!"
    );

    node.shutdown().await;
}

/// BUG-137: SDK `query_stream` non-2xx error body read must enforce `request_timeout` and route
/// stalled/dropped error bodies through replica failover + unhealthy marking.
#[tokio::test]
async fn test_bug137_sdk_query_stream_error_body_stall_and_drop_failover() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let bad_hits = Arc::new(AtomicUsize::new(0));
    let bad_mode = Arc::new(AtomicUsize::new(0)); // 0 = stall body forever, 1 = abrupt TCP drop mid-body

    let bh = bad_hits.clone();
    let bm = bad_mode.clone();
    let bad_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_url = format!("http://{}", bad_l.local_addr().unwrap());
    let bad_srv = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = bad_l.accept().await else {
                break;
            };
            let h = bh.clone();
            let m = bm.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                h.fetch_add(1, Ordering::Relaxed);
                // Send 503 headers promising 1024-byte body, then either stall or drop immediately.
                let _ = sock
                    .write_all(b"HTTP/1.1 503 Service Unavailable\r\ncontent-type: application/json\r\ncontent-length: 1024\r\n\r\n{\"partial\":")
                    .await;
                let _ = sock.flush().await;
                if m.load(Ordering::Acquire) == 0 {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
                // Drop socket abruptly in mode 1 (incomplete body -> transport error).
            });
        }
    });

    let good_stream = "{\"columns\":[{\"name\":\"src\",\"type\":\"VARCHAR\"}],\"lsn\":1,\"node_role\":\"replica\",\"rows_affected\":0}\n[\"r2\"]\n";
    let good_app = Router::new().route(
        "/v1/query/stream",
        post(move || async move {
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/x-ndjson")
                .body(Body::from(good_stream))
                .unwrap()
        }),
    );
    let good_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let good_url = format!("http://{}", good_l.local_addr().unwrap());
    let good_srv = tokio::spawn(axum::serve(good_l, good_app).into_future());

    // Mode 0: stalled 503 body must time out in ~150ms, mark bad replica unhealthy, and fail over to `r2`!
    let cli = SimpleDbClient::builder(&good_url)
        .replicas([&bad_url, &good_url])
        .read_preference(ReadPreference::Replica)
        .request_timeout(Duration::from_millis(150))
        .replica_cooldown(Duration::from_secs(60))
        .retry_policy(RetryPolicy {
            max_retries: 0,
            ..RetryPolicy::default()
        })
        .build()
        .unwrap();

    let mut s1 = tokio::time::timeout(Duration::from_secs(2), cli.query_stream("SELECT 1", vec![]))
        .await
        .expect("BUG-137: query_stream hung on stalled 503 error body!")
        .expect("BUG-137: query_stream must fail over to healthy r2");
    assert_eq!(
        s1.next_row().await.unwrap().unwrap(),
        vec![Datum::String("r2".into())]
    );
    assert_eq!(bad_hits.load(Ordering::Relaxed), 1);

    // Next query_stream must skip the marked-unhealthy bad replica immediately!
    let mut s2 = cli.query_stream("SELECT 1", vec![]).await.unwrap();
    assert_eq!(
        s2.next_row().await.unwrap().unwrap(),
        vec![Datum::String("r2".into())]
    );
    assert_eq!(
        bad_hits.load(Ordering::Relaxed),
        1,
        "BUG-137: stalled replica must be marked unhealthy after body timeout"
    );

    // Mode 1: fresh client against TCP drop mid-503-body must also fail over + mark unhealthy!
    bad_hits.store(0, Ordering::Relaxed);
    bad_mode.store(1, Ordering::Release);
    let cli2 = SimpleDbClient::builder(&good_url)
        .replicas([&bad_url, &good_url])
        .read_preference(ReadPreference::Replica)
        .request_timeout(Duration::from_millis(300))
        .replica_cooldown(Duration::from_secs(60))
        .build()
        .unwrap();
    let mut s3 = cli2.query_stream("SELECT 1", vec![]).await.unwrap();
    assert_eq!(
        s3.next_row().await.unwrap().unwrap(),
        vec![Datum::String("r2".into())]
    );
    assert_eq!(bad_hits.load(Ordering::Relaxed), 1);
    let mut s4 = cli2.query_stream("SELECT 1", vec![]).await.unwrap();
    assert_eq!(
        s4.next_row().await.unwrap().unwrap(),
        vec![Datum::String("r2".into())]
    );
    assert_eq!(
        bad_hits.load(Ordering::Relaxed),
        1,
        "BUG-137: mid-body TCP drop replica must be marked unhealthy and skipped"
    );

    bad_srv.abort();
    good_srv.abort();
}

/// BUG-138: `SimpleDbClient::for_tenant()` must share `ReplicaPoolState` (`rr_cursor` and
/// `replica_unhealthy_until_ms`) via `Arc` across tenant handles.
#[tokio::test]
async fn test_bug138_sdk_for_tenant_shares_replica_pool_and_rr_cursor() {
    let p_hits = Arc::new(AtomicUsize::new(0));
    let r0_hits = Arc::new(AtomicUsize::new(0));
    let r1_hits = Arc::new(AtomicUsize::new(0));
    let r0_down = Arc::new(AtomicUsize::new(0));

    let ok_body = |tag: &str| {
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

    let spawn_node = |hits: Arc<AtomicUsize>, down: Option<Arc<AtomicUsize>>, tag: &'static str| async move {
        let app = Router::new().route(
            "/v1/query",
            post(move || {
                let h = hits.clone();
                let d = down.clone();
                async move {
                    h.fetch_add(1, Ordering::Relaxed);
                    if d.as_ref().is_some_and(|f| f.load(Ordering::Acquire) != 0) {
                        return Response::builder()
                            .status(StatusCode::SERVICE_UNAVAILABLE)
                            .header("content-type", "application/json")
                            .body(Body::from(
                                json!({"code":1205,"sql_state":"HY000","message":"server busy","retryable":true}).to_string(),
                            ))
                            .unwrap();
                    }
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .body(Body::from(ok_body(tag)))
                        .unwrap()
                }
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        let h = tokio::spawn(axum::serve(l, app).into_future());
        (url, h)
    };

    let (p_url, p_srv) = spawn_node(p_hits.clone(), None, "primary").await;
    let (r0_url, r0_srv) = spawn_node(r0_hits.clone(), Some(r0_down.clone()), "r0").await;
    let (r1_url, r1_srv) = spawn_node(r1_hits.clone(), None, "r1").await;

    let base = SimpleDbClient::builder(&p_url)
        .replicas([&r0_url, &r1_url])
        .read_preference(ReadPreference::Auto)
        .replica_cooldown(Duration::from_secs(60))
        .build()
        .unwrap();

    // 1) Per-request `for_tenant()` handles under `Auto` must share `rr_cursor` and hit primary, r0, AND r1!
    for i in 0..9 {
        let h = base.for_tenant(format!("tenant_{i}"), None);
        let _ = h.query("SELECT 1", vec![]).await.unwrap();
    }
    assert!(
        r0_hits.load(Ordering::Relaxed) >= 2 && r1_hits.load(Ordering::Relaxed) >= 2,
        "BUG-138: per-request for_tenant() handles must share rr_cursor and offload reads to all replicas (p={}, r0={}, r1={})",
        p_hits.load(Ordering::Relaxed),
        r0_hits.load(Ordering::Relaxed),
        r1_hits.load(Ordering::Relaxed)
    );

    // 2) When r0 fails on tenant A's handle, tenant B's handle MUST immediately see r0 as unhealthy!
    r0_down.store(1, Ordering::Release);
    r0_hits.store(0, Ordering::Relaxed);
    let ta = base.for_tenant("ta", None);
    for _ in 0..4 {
        let _ = ta.query("SELECT 1", vec![]).await.unwrap();
    }
    let hits_after_trip = r0_hits.load(Ordering::Relaxed);
    assert_eq!(hits_after_trip, 1, "r0 should be tripped once on ta");

    let tb = base.for_tenant("tb", None);
    for _ in 0..6 {
        let _ = tb.query("SELECT 1", vec![]).await.unwrap();
    }
    assert_eq!(
        r0_hits.load(Ordering::Relaxed),
        hits_after_trip,
        "BUG-138: tb handle must share replica cooldown state with ta and skip dead r0!"
    );

    p_srv.abort();
    r0_srv.abort();
    r1_srv.abort();
}
