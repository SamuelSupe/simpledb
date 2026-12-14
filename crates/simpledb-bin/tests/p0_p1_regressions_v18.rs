use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::{Router, routing::post};
use bytes::Bytes;
use serde_json::{Value, json};
use simpledb_catalog::{
    CatalogManager, IndexDef, IndexKind, IndexState, TableStats, TenantRegistry,
};
use simpledb_common::codec::{encode_canonical_json_val, skip_canonical_json_val};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::jsonb::{CanonicalJsonVal, Jsonb};
use simpledb_common::{Datum, DbError, Durability, IsolationLevel, TenantContext};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_sdk::{SimpleDbClient, Statement, TxOptions};
use simpledb_server::{ServerOptions, start_primary_node_with_options};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::cache::{BlockCacheKey, TieredCache};
use simpledb_storage::sstable::DecodedBlock;
use simpledb_storage::{
    ObjectStoreClient, PitrTarget, PrimaryStorage, StorageEngine, WriteOp, restore_pitr,
};
use simpledb_txn::{LockManager, LockMode, TxnManager};
use tokio::net::TcpListener;

fn mem_cfg() -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    }
}

async fn setup_sql() -> (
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
        4096,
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

#[test]
fn test_v18_common_json_null_vs_sql_null_and_container_leaves() {
    // 1. SQL NULL and JSON 'null' must NEVER be equal in CanonicalDatum (DISTINCT/GROUP BY/EXCEPT/WINDOW).
    let sql_null = Datum::Null;
    let json_null = Datum::Jsonb(Jsonb::null());
    assert_ne!(sql_null, json_null);
    assert!(sql_null < json_null);
    assert!(json_null < Datum::Bool(false));

    // 2. CanonicalJsonVal::Container sorts strictly greater than String and round-trips through skip_canonical_json_val.
    let vals = [
        CanonicalJsonVal::Null,
        CanonicalJsonVal::Bool(false),
        CanonicalJsonVal::Bool(true),
        CanonicalJsonVal::from_i64(100),
        CanonicalJsonVal::String("zzz".into()),
        CanonicalJsonVal::Container,
    ];
    let encs: Vec<Bytes> = vals
        .iter()
        .map(|v| {
            let mut b = bytes::BytesMut::new();
            encode_canonical_json_val(v, &mut b);
            assert_eq!(skip_canonical_json_val(&b).unwrap().len(), 0);
            b.freeze()
        })
        .collect();
    for w in encs.windows(2) {
        assert!(
            w[0] < w[1],
            "encoded CanonicalJsonVal order violated: {:?} vs {:?}",
            w[0],
            w[1]
        );
    }

    // 3. extract_leaves emits Container markers for non-root objects/arrays and diff_leaves stays exact.
    let doc1 = Jsonb::from_json_str(r#"{"a":{"nested":1},"b":[10,{"x":2}]}"#).unwrap();
    let leaves1 = doc1.extract_leaves(8, &[]);
    assert!(leaves1.contains(&("$.a".into(), CanonicalJsonVal::Container)));
    assert!(leaves1.contains(&("$.b".into(), CanonicalJsonVal::Container)));
    assert!(leaves1.contains(&("$.b[*]".into(), CanonicalJsonVal::Container)));
    let doc2 = Jsonb::from_json_str(r#"{"a":42,"b":[10,{"x":2}]}"#).unwrap();
    let (rem, add) = Jsonb::diff_leaves(&doc1, &doc2, 8, &[]);
    assert!(rem.contains(&("$.a".into(), CanonicalJsonVal::Container)));
    assert!(rem.contains(&("$.a.nested".into(), CanonicalJsonVal::from_i64(1))));
    assert_eq!(add, vec![("$.a".into(), CanonicalJsonVal::from_i64(42))]);
}

#[tokio::test]
async fn test_v18_storage_l2_cache_replace_pitr_post_manifest_gap_and_backfill() {
    let tmp = tempfile::tempdir().unwrap();

    // 1. TieredCache L2 disk cache must NOT unlink live `.blk` files on concurrent/duplicate put_decoded.
    let l2_dir = tmp.path().join("l2_cache");
    let cache = TieredCache::new(4 * 1024 * 1024, Some(l2_dir.to_string_lossy().into_owned()));
    let key = BlockCacheKey {
        sst_id: 42,
        offset: 0,
    };
    let decoded = Arc::new(DecodedBlock {
        entries: Vec::new(),
        approx_bytes: 64,
    });
    let raw = Bytes::from_static(b"live-block-bytes-v18");
    for _ in 0..8 {
        cache.put_decoded(key, "01TEST_SST_V18", decoded.clone(), Some(raw.clone()));
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    let got = cache.get_raw_l2("01TEST_SST_V18", 0).await;
    assert_eq!(got.as_deref(), Some(b"live-block-bytes-v18".as_slice()));

    // 2. Recovery backfills missing WAL at `manifest.last_flushed_wal_seq`, AND PITR fails closed on post-manifest WAL gap.
    let src_dir = tmp.path().join("src_obj");
    let src_cfg = ObjectStoreConfig::LocalFs {
        root: src_dir.to_string_lossy().into_owned(),
    };
    let st_cfg = StorageConfig {
        object_store: src_cfg.clone(),
        group_commit_interval_ms: 1,
        gc_grace_period_secs: 0,
        l0_compaction_trigger: 2,
        ..StorageConfig::default()
    };
    let p1 = PrimaryStorage::open(st_cfg.clone()).await.unwrap();
    p1.commit_batch(
        0,
        vec![WriteOp::Put {
            key: Bytes::from_static(b"k1"),
            value: Bytes::from_static(b"v1"),
        }],
        Durability::Sync,
    )
    .await
    .unwrap();
    p1.flush_memtable().await.unwrap();
    p1.commit_batch(
        0,
        vec![WriteOp::Put {
            key: Bytes::from_static(b"k2"),
            value: Bytes::from_static(b"v2"),
        }],
        Durability::Sync,
    )
    .await
    .unwrap();
    p1.flush_memtable().await.unwrap();
    // Compaction + GC with grace_secs=0 installs every intermediate manifest immediately; reads stay intact.
    p1.compact_now(p1.visible_lsn()).await.unwrap();
    assert_eq!(
        p1.get_raw(b"k1", p1.visible_lsn())
            .await
            .unwrap()
            .as_deref(),
        Some(b"v1".as_slice())
    );
    assert_eq!(
        p1.get_raw(b"k2", p1.visible_lsn())
            .await
            .unwrap()
            .as_deref(),
        Some(b"v2".as_slice())
    );

    let store = ObjectStoreClient::new(&src_cfg).unwrap();
    let latest_m = simpledb_storage::manifest::load_latest_manifest(&store)
        .await
        .unwrap()
        .unwrap();
    let flushed_seq = latest_m.last_flushed_wal_seq;
    assert!(flushed_seq > 0);
    // Write two post-manifest WALs (flushed_seq + 1 and flushed_seq + 2), without flushing.
    p1.commit_batch(
        0,
        vec![WriteOp::Put {
            key: Bytes::from_static(b"k3"),
            value: Bytes::from_static(b"v3"),
        }],
        Durability::Sync,
    )
    .await
    .unwrap();
    p1.commit_batch(
        0,
        vec![WriteOp::Put {
            key: Bytes::from_static(b"k4"),
            value: Bytes::from_static(b"v4"),
        }],
        Durability::Sync,
    )
    .await
    .unwrap();
    drop(p1);
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Delete `flushed_seq + 1` to create a post-manifest WAL discontinuity; PITR TimestampMs MUST fail closed!
    let gap_path = simpledb_storage::wal::wal_path(flushed_seq + 1);
    store.delete(&gap_path).await.unwrap();
    let pitr_dst = ObjectStoreConfig::LocalFs {
        root: tmp.path().join("pitr_dst").to_string_lossy().into_owned(),
    };
    let pitr_err = restore_pitr(
        &src_cfg,
        &pitr_dst,
        PitrTarget::TimestampMs(simpledb_common::now_unix_ms() + 10_000),
    )
    .await;
    assert!(
        matches!(pitr_err, Err(DbError::Storage(ref s)) if s.contains("discontinuity")),
        "expected PITR discontinuity error, got {pitr_err:?}"
    );

    // Delete all post-manifest WALs AND the WAL at `flushed_seq` itself (simulating crash after streaming manifest before marker WAL).
    for seq in flushed_seq..=(flushed_seq + 4) {
        let _ = store.delete(&simpledb_storage::wal::wal_path(seq)).await;
    }
    assert!(
        store
            .get(&simpledb_storage::wal::wal_path(flushed_seq))
            .await
            .unwrap()
            .is_none()
    );
    let p2 = PrimaryStorage::open(st_cfg).await.unwrap();
    // Recovery MUST have backfilled `flushed_seq`!
    assert!(
        store
            .get(&simpledb_storage::wal::wal_path(flushed_seq))
            .await
            .unwrap()
            .is_some(),
        "recovery should backfill missing marker WAL at last_flushed_wal_seq={flushed_seq}"
    );
    assert_eq!(
        p2.get_raw(b"k2", p2.visible_lsn())
            .await
            .unwrap()
            .as_deref(),
        Some(b"v2".as_slice())
    );
}

#[tokio::test]
async fn test_v18_txn_lock_kill_cancellable_nonblocking_list_stats_and_autoinc_exhaustion() {
    // 1. LockManager::lock_cancellable checks kill_requested inside shard mutex even when lock is free.
    let lm = LockManager::new();
    let killed = AtomicBool::new(true);
    let tx_id = uuid::Uuid::new_v4();
    let err = lm
        .lock_cancellable(
            tx_id,
            Bytes::from_static(b"free-key"),
            LockMode::Exclusive,
            Duration::from_secs(1),
            Some(&killed),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DbError::TransactionNotFound(_)));
    assert_eq!(lm.held_entry_count(), 0);

    // 2. list_active_txns never blocks on a transaction waiting on a row lock!
    let (_eng, txn_mgr, catalog, _tenants, sql, tc) = setup_sql().await;
    sql.execute(
        &tc,
        default_opts(),
        "CREATE TABLE lk_t (id INT PRIMARY KEY, v INT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, default_opts(), "INSERT INTO lk_t VALUES (1, 10)", &[])
        .await
        .unwrap();
    let (tok1, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let (tok2, _) = txn_mgr
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    sql.execute(
        &tc,
        QueryRequestOpts {
            tx_id: Some(tok1.tx_id),
            ..default_opts()
        },
        "UPDATE lk_t SET v = 20 WHERE id = 1",
        &[],
    )
    .await
    .unwrap();
    let sql_c = sql.clone();
    let tc_c = tc.clone();
    let waiter = tokio::spawn(async move {
        let _ = sql_c
            .execute(
                &tc_c,
                QueryRequestOpts {
                    tx_id: Some(tok2.tx_id),
                    ..default_opts()
                },
                "UPDATE lk_t SET v = 30 WHERE id = 1",
                &[],
            )
            .await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let t0 = Instant::now();
    let active = txn_mgr.list_active_txns().await;
    assert!(
        t0.elapsed() < Duration::from_millis(500),
        "list_active_txns blocked on lock waiter: {:?}",
        t0.elapsed()
    );
    assert_eq!(active.len(), 2);
    txn_mgr.rollback(tc.tenant_id, tok1.tx_id).await.unwrap();
    let _ = waiter.await;
    let _ = txn_mgr.rollback(tc.tenant_id, tok2.tx_id).await;

    // 3. Auto-increment u64::MAX exhaustion returns DataOutOfRange instead of saturating to duplicate u64::MAX.
    let _ = catalog
        .next_auto_increment(tc.tenant_id, 9999, Some(u64::MAX))
        .await
        .unwrap();
    let exh = catalog.next_auto_increment(tc.tenant_id, 9999, None).await;
    assert!(
        matches!(exh, Err(DbError::DataOutOfRange(_))),
        "expected exhaustion error, got {exh:?}"
    );

    // 4. Stats save_table_stats_checked skips dropped tables; StrictSnapshot DROP TABLE never hits false stats WriteConflict!
    sql.execute(
        &tc,
        default_opts(),
        "CREATE TABLE st_t (id INT PRIMARY KEY, v INT)",
        &[],
    )
    .await
    .unwrap();
    let schema = catalog
        .get_table(tc.tenant_id, "default", "st_t", None)
        .await
        .unwrap()
        .unwrap();
    let (st_tok, _) = txn_mgr
        .begin(&tc, IsolationLevel::StrictSnapshot, false)
        .unwrap();
    // Background stats write happens AFTER StrictSnapshot tx began
    let col_ids: Vec<u16> = schema.columns.iter().map(|c| c.col_id).collect();
    let saved = catalog
        .save_table_stats_checked(
            tc.tenant_id,
            &schema.name,
            &col_ids,
            TableStats {
                db_id: schema.db_id,
                table_id: schema.table_id,
                row_count: 5,
                sample_rows: 5,
                analyzed_lsn: 1,
                updated_at_unix: 1,
                columns: Default::default(),
            },
            txn_mgr.lock_manager(),
        )
        .await
        .unwrap();
    assert!(saved.is_some());
    // Dropping table under StrictSnapshot must succeed despite concurrent stats write!
    sql.execute(
        &tc,
        QueryRequestOpts {
            tx_id: Some(st_tok.tx_id),
            ..default_opts()
        },
        "DROP TABLE st_t",
        &[],
    )
    .await
    .unwrap();

    // Stale auto-analyze trying to save stats for the dropped table MUST return Ok(None) and NOT resurrect stats!
    let res2 = catalog
        .save_table_stats_checked(
            tc.tenant_id,
            &schema.name,
            &col_ids,
            TableStats {
                db_id: schema.db_id,
                table_id: schema.table_id,
                row_count: 99,
                sample_rows: 99,
                analyzed_lsn: 2,
                updated_at_unix: 2,
                columns: Default::default(),
            },
            txn_mgr.lock_manager(),
        )
        .await
        .unwrap();
    assert!(res2.is_none());
    assert!(
        catalog
            .get_table_stats(tc.tenant_id, schema.db_id, schema.table_id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn test_v18_sql_fk_cyclic_cascade_delete_using_triggers_json_decimal_and_window() {
    let (_eng, _txn_mgr, _catalog, _tenants, sql, tc) = setup_sql().await;
    let q = |s: &str| {
        let (sql, tc) = (sql.clone(), tc.clone());
        let owned = s.to_string();
        async move { sql.execute(&tc, default_opts(), &owned, &[]).await }
    };

    // 1. SQL NULL vs JSON 'null' in DISTINCT and GROUP BY
    q("CREATE TABLE jn (id INT PRIMARY KEY, v JSON)")
        .await
        .unwrap();
    q("INSERT INTO jn VALUES (1, NULL), (2, 'null')")
        .await
        .unwrap();
    assert_eq!(q("SELECT DISTINCT v FROM jn").await.unwrap().rows.len(), 2);
    assert_eq!(
        q("SELECT v, COUNT(*) FROM jn GROUP BY v")
            .await
            .unwrap()
            .rows
            .len(),
        2
    );

    // 2. Cyclic PK swap AND non-PK UNIQUE swap with ON UPDATE CASCADE (no double-cascade!)
    q("CREATE TABLE p_pk (id INT PRIMARY KEY)").await.unwrap();
    q("CREATE TABLE c_pk (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p_pk(id) ON UPDATE CASCADE)").await.unwrap();
    q("INSERT INTO p_pk VALUES (1), (2)").await.unwrap();
    q("INSERT INTO c_pk VALUES (10, 1), (20, 2)").await.unwrap();
    q("UPDATE p_pk SET id = 3 - id").await.unwrap();
    assert_eq!(
        q("SELECT id, pid FROM c_pk ORDER BY id")
            .await
            .unwrap()
            .rows,
        vec![
            vec![Datum::Int64(10), Datum::Int64(2)],
            vec![Datum::Int64(20), Datum::Int64(1)]
        ]
    );

    q("CREATE TABLE p_uq (id INT PRIMARY KEY, code VARCHAR(16) UNIQUE)")
        .await
        .unwrap();
    q("CREATE TABLE c_uq (id INT PRIMARY KEY, pcode VARCHAR(16), FOREIGN KEY (pcode) REFERENCES p_uq(code) ON UPDATE CASCADE)").await.unwrap();
    q("INSERT INTO p_uq VALUES (1, 'A'), (2, 'B')")
        .await
        .unwrap();
    q("INSERT INTO c_uq VALUES (10, 'A'), (20, 'B')")
        .await
        .unwrap();
    q("UPDATE p_uq SET code = CASE code WHEN 'A' THEN 'B' ELSE 'A' END")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id, pcode FROM c_uq ORDER BY id")
            .await
            .unwrap()
            .rows,
        vec![
            vec![Datum::Int64(10), Datum::String("B".into())],
            vec![Datum::Int64(20), Datum::String("A".into())]
        ]
    );

    // 3. DELETE ... USING DB qualifiers AND multi-TWJ RIGHT JOIN precedence
    q("CREATE DATABASE db_a").await.unwrap();
    q("CREATE DATABASE db_b").await.unwrap();
    q("CREATE TABLE db_a.shared_t (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    q("CREATE TABLE db_b.shared_t (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    q("INSERT INTO db_a.shared_t VALUES (1, 10), (2, 20)")
        .await
        .unwrap();
    q("INSERT INTO db_b.shared_t VALUES (1, 10)").await.unwrap();
    q("DELETE FROM db_a.shared_t USING db_b.shared_t AS b WHERE shared_t.id = b.id")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT id FROM db_a.shared_t ORDER BY id")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(2)]]
    );
    assert_eq!(
        q("SELECT id FROM db_b.shared_t ORDER BY id")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1)]]
    );

    q("CREATE TABLE rj_a (id INT PRIMARY KEY)").await.unwrap();
    q("CREATE TABLE rj_b (id INT PRIMARY KEY)").await.unwrap();
    q("CREATE TABLE rj_c (id INT PRIMARY KEY)").await.unwrap();
    q("INSERT INTO rj_c VALUES (1)").await.unwrap();
    // rj_a is empty -> `rj_a, rj_b RIGHT JOIN rj_c` is `rj_a CROSS JOIN (rj_b RIGHT JOIN rj_c)` = 0 rows -> 0 deleted!
    let rj_del = q("DELETE rj_c FROM rj_a, rj_b RIGHT JOIN rj_c ON rj_b.id = rj_c.id")
        .await
        .unwrap();
    assert_eq!(rj_del.rows_affected, 0);
    assert_eq!(
        q("SELECT COUNT(*) FROM rj_c").await.unwrap().rows[0][0],
        Datum::Int64(1)
    );

    // 4. Staged multi-row UPDATE with BEFORE UPDATE trigger deleting sibling row must NOT resurrect it
    q("CREATE TABLE trig_u (id INT PRIMARY KEY, v INT UNIQUE)")
        .await
        .unwrap();
    q("INSERT INTO trig_u VALUES (1, 10), (2, 20)")
        .await
        .unwrap();
    q("CREATE TRIGGER tr_bu BEFORE UPDATE ON trig_u FOR EACH ROW BEGIN DELETE FROM trig_u WHERE id = 2 AND OLD.id = 1; END").await.unwrap();
    q("UPDATE trig_u SET v = v + 100").await.unwrap();
    assert_eq!(
        q("SELECT id, v FROM trig_u ORDER BY id")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(1), Datum::Int64(110)]]
    );

    // 5. DataType::Json PK & FastPlan Jsonb fallback
    q("CREATE TABLE jpk (k JSON PRIMARY KEY, v INT)")
        .await
        .unwrap();
    q(r#"INSERT INTO jpk VALUES ('{"a":1,"b":2}', 7)"#)
        .await
        .unwrap();
    assert_eq!(
        q(r#"SELECT v FROM jpk WHERE k = CAST('{"b":2,"a":1}' AS JSON)"#)
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(7)]]
    );
    q("CREATE TABLE ipk (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    q("INSERT INTO ipk VALUES (1, 10)").await.unwrap();
    assert_eq!(
        q("SELECT v FROM ipk WHERE id = CAST('1' AS JSON)")
            .await
            .unwrap()
            .rows,
        vec![vec![Datum::Int64(10)]]
    );

    // 6. Inverted index range >= on non-scalar JSON object/array & existential array range [50, 250]
    q("CREATE TABLE inv_o (id INT PRIMARY KEY, doc JSON NOT NULL)")
        .await
        .unwrap();
    q("CREATE TABLE inv_p (id INT PRIMARY KEY, doc JSON NOT NULL)")
        .await
        .unwrap();
    q("CREATE INDEX idx_inv_o ON inv_o (doc) USING INVERTED")
        .await
        .unwrap();
    for (id, d) in [
        (1, r#"{"a": 50}"#),
        (2, r#"{"a": 150}"#),
        (3, r#"{"a": {"nested": 1}}"#),
        (4, r#"{"a": [50, 250]}"#),
    ] {
        q(&format!("INSERT INTO inv_o VALUES ({id}, '{d}')"))
            .await
            .unwrap();
        q(&format!("INSERT INTO inv_p VALUES ({id}, '{d}')"))
            .await
            .unwrap();
    }
    assert_eq!(
        q("SELECT id FROM inv_o WHERE doc->'$.a' >= 100 ORDER BY id")
            .await
            .unwrap()
            .rows,
        q("SELECT id FROM inv_p WHERE doc->'$.a' >= 100 ORDER BY id")
            .await
            .unwrap()
            .rows
    );
    assert_eq!(
        q("SELECT id FROM inv_o WHERE doc->'$.a' >= 100 AND doc->'$.a' <= 200 ORDER BY id")
            .await
            .unwrap()
            .rows,
        q("SELECT id FROM inv_p WHERE doc->'$.a' >= 100 AND doc->'$.a' <= 200 ORDER BY id")
            .await
            .unwrap()
            .rows
    );

    // 7. Decimal in SQL JSON functions + Float64 precedence over Decimal in arithmetic
    q("CREATE TABLE dec_t (id INT PRIMARY KEY, amt DECIMAL(10,2))")
        .await
        .unwrap();
    q("INSERT INTO dec_t VALUES (1, 1.50)").await.unwrap();
    assert_eq!(
        q("SELECT JSON_TYPE(amt) FROM dec_t").await.unwrap().rows[0][0],
        Datum::String("DOUBLE".into())
    );
    assert_eq!(
        q("SELECT amt MEMBER OF ('[1.5]') FROM dec_t")
            .await
            .unwrap()
            .rows[0][0],
        Datum::Bool(true)
    );
    assert_eq!(
        q("SELECT JSON_OBJECT('a', amt)->'$.a' = 1.5 FROM dec_t")
            .await
            .unwrap()
            .rows[0][0],
        Datum::Bool(true)
    );
    assert_eq!(
        q("SELECT JSON_SCHEMA_VALID('{\"type\":\"number\"}', amt) FROM dec_t")
            .await
            .unwrap()
            .rows[0][0],
        Datum::Bool(true)
    );
    let fsum = q("SELECT 1.0 + 1e30, 0.0 + 1e-30").await.unwrap();
    assert!(matches!(fsum.rows[0][0], Datum::Float64(v) if (v - 1e30).abs() < 1e20));
    assert!(matches!(fsum.rows[0][1], Datum::Float64(v) if (v - 1e-30).abs() < 1e-35));

    // 8. GROUP BY alias vs qualified ORDER BY + GROUP BY + WINDOW with unprojected GROUP BY col & ORDER BY agg
    q("CREATE TABLE gb_t (id INT PRIMARY KEY, dept VARCHAR(16), v INT)")
        .await
        .unwrap();
    q("INSERT INTO gb_t VALUES (1, 'eng', 10), (2, 'eng', 20), (3, 'sales', 5)")
        .await
        .unwrap();
    let gw = q("SELECT SUM(v) AS s, RANK() OVER (PARTITION BY dept ORDER BY SUM(v) DESC) AS r FROM gb_t GROUP BY dept ORDER BY SUM(v) DESC").await.unwrap();
    assert_eq!(gw.rows.len(), 2);
    assert_eq!(gw.rows[0][0], Datum::Decimal("30".parse().unwrap()));
    assert_eq!(gw.rows[1][0], Datum::Decimal("5".parse().unwrap()));

    q("CREATE TABLE gb_alias (a INT, b INT, id INT PRIMARY KEY)")
        .await
        .unwrap();
    q("INSERT INTO gb_alias VALUES (2, 100, 1), (1, 200, 2)")
        .await
        .unwrap();
    let gba = q("SELECT t.a AS x, t.b AS a FROM gb_alias t GROUP BY t.a, t.b ORDER BY t.a ASC")
        .await
        .unwrap();
    assert_eq!(gba.rows[0][0], Datum::Int64(1));
    assert_eq!(gba.rows[1][0], Datum::Int64(2));

    // 9. Conditional subquery short-circuit in UPDATE / DELETE + INSERT VALUES subquery + ON DUPLICATE KEY UPDATE
    q("CREATE TABLE sc_t (id INT PRIMARY KEY, k VARCHAR(16) COLLATE utf8mb4_unicode_ci UNIQUE, v INT)").await.unwrap();
    q("INSERT INTO sc_t VALUES (1, 'Alpha', (SELECT 10 + 5))")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT v FROM sc_t WHERE id = 1").await.unwrap().rows[0][0],
        Datum::Int64(15)
    );
    q("UPDATE sc_t SET v = CASE WHEN 1 = 0 THEN (SELECT id FROM gb_t) ELSE 25 END WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(
        q("SELECT v FROM sc_t WHERE id = 1").await.unwrap().rows[0][0],
        Datum::Int64(25)
    );
    // ON DUPLICATE KEY UPDATE with subquery RHS & VALUES(k) CI collation & auto-inc no burn
    q("CREATE TABLE dup_ai (id BIGINT PRIMARY KEY AUTO_INCREMENT, k VARCHAR(16) COLLATE utf8mb4_unicode_ci UNIQUE, v INT)").await.unwrap();
    let i1 = q("INSERT INTO dup_ai (k, v) VALUES ('Foo', 1)")
        .await
        .unwrap();
    assert_eq!(i1.last_insert_id, Some(1));
    let i2 = q("INSERT INTO dup_ai (k, v) VALUES ('FOO', 2) ON DUPLICATE KEY UPDATE v = IF(k = VALUES(k), (SELECT MAX(v) FROM sc_t), 0)").await.unwrap();
    assert_eq!(i2.last_insert_id, None);
    assert_eq!(
        q("SELECT id, v FROM dup_ai").await.unwrap().rows,
        vec![vec![Datum::Int64(1), Datum::Int64(25)]]
    );
    // Next insert gets id=2 (id=2 was NOT burned by the duplicate update!)
    let i3 = q("INSERT INTO dup_ai (k, v) VALUES ('Bar', 3)")
        .await
        .unwrap();
    assert_eq!(i3.last_insert_id, Some(2));

    // 10. PREPARE ... FROM '... MEMBER OF(...)', derived table alias columns, MODIFY COLUMN AUTO_INCREMENT, recursive CTE qualified table
    q("PREPARE p_mo FROM 'SELECT 1 MEMBER OF(?)'")
        .await
        .unwrap();
    let mo_r = sql
        .execute(&tc, default_opts(), "EXECUTE p_mo USING '[1,2]'", &[])
        .await
        .unwrap();
    assert_eq!(mo_r.rows[0][0], Datum::Bool(true));

    let drv = q("SELECT x, y FROM (SELECT 10, 20) AS d(x, y)")
        .await
        .unwrap();
    assert_eq!(drv.rows, vec![vec![Datum::Int64(10), Datum::Int64(20)]]);

    q("CREATE TABLE mod_ai (id BIGINT PRIMARY KEY, name VARCHAR(16))")
        .await
        .unwrap();
    q("INSERT INTO mod_ai VALUES (10, 'a'), (25, 'b')")
        .await
        .unwrap();
    q("ALTER TABLE mod_ai MODIFY COLUMN id BIGINT NOT NULL AUTO_INCREMENT")
        .await
        .unwrap();
    let ma = q("INSERT INTO mod_ai (name) VALUES ('c')").await.unwrap();
    assert_eq!(ma.last_insert_id, Some(26));

    // Recursive CTE referencing qualified db_b.rec_t must NOT falsely trigger recursion
    q("CREATE TABLE db_b.rec_t (n INT PRIMARY KEY)")
        .await
        .unwrap();
    q("INSERT INTO db_b.rec_t VALUES (99)").await.unwrap();
    let cte_r = q("WITH RECURSIVE rec_t AS (SELECT 1 AS n UNION ALL SELECT n FROM db_b.rec_t) SELECT n FROM rec_t ORDER BY n").await.unwrap();
    assert_eq!(
        cte_r.rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(99)]]
    );

    // Self-referencing ALTER TABLE ADD FOREIGN KEY validates against updated staged schema
    q("CREATE TABLE self_fk (id INT PRIMARY KEY, pid INT)")
        .await
        .unwrap();
    q("INSERT INTO self_fk VALUES (1, NULL), (2, 1)")
        .await
        .unwrap();
    q("ALTER TABLE self_fk ADD CONSTRAINT fk_self FOREIGN KEY (pid) REFERENCES self_fk(id)")
        .await
        .unwrap();
}

#[tokio::test]
async fn test_v18_online_index_write_only_replace_and_quota_exempt_rollback() {
    let (_eng, txn_mgr, catalog, _tenants, sql, mut tc) = setup_sql().await;
    sql.execute(
        &tc,
        default_opts(),
        "CREATE TABLE wo_t (id INT PRIMARY KEY, u INT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        default_opts(),
        "INSERT INTO wo_t VALUES (1, 100), (2, 200)",
        &[],
    )
    .await
    .unwrap();

    // Manually attach a WriteOnly unique index entry on `u` with key 100 -> pk=1
    let mut tx = txn_mgr
        .begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let mut schema = catalog
        .get_table_for_update(
            tc.tenant_id,
            "default",
            "wo_t",
            &mut tx,
            txn_mgr.lock_manager(),
        )
        .await
        .unwrap()
        .unwrap();
    let idx = IndexDef {
        index_id: schema.next_index_id,
        name: "idx_wo_u".into(),
        columns: vec!["u".into()],
        is_unique: true,
        is_global: false,
        kind: IndexKind::BTree,
        state: IndexState::WriteOnly,
    };
    schema.next_index_id += 1;
    schema.indexes.push(idx.clone());
    catalog
        .save_table_schema(tc.tenant_id, &schema, &mut tx, txn_mgr.lock_manager())
        .await
        .unwrap();
    let idx_key = simpledb_common::codec::encode_index_key(
        tc.tenant_id,
        schema.table_id,
        idx.index_id,
        &[Datum::Int64(100)],
        None,
    );
    let pk1 = simpledb_common::codec::encode_pk_suffix(&[Datum::Int64(1)]);
    tx.put(
        sql.storage(),
        &txn_mgr.scoped_storage(tc.tenant_id),
        txn_mgr.lock_manager(),
        idx_key,
        pk1,
    )
    .await
    .unwrap();
    txn_mgr
        .commit_ephemeral(tx, Durability::Sync, None)
        .await
        .unwrap();

    // REPLACE INTO with u=100 (different PK=3) must NOT delete row id=1 based on WriteOnly index!
    // (Instead maintain_index sees WriteOnly duplicate key and rejects cleanly without deleting id=1.)
    let rep_err = sql
        .execute(
            &tc,
            default_opts(),
            "REPLACE INTO wo_t VALUES (3, 100)",
            &[],
        )
        .await;
    assert!(matches!(rep_err, Err(DbError::DuplicateKey(_))));
    assert_eq!(
        sql.execute(
            &tc,
            default_opts(),
            "SELECT id, u FROM wo_t ORDER BY id",
            &[]
        )
        .await
        .unwrap()
        .rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(100)],
            vec![Datum::Int64(2), Datum::Int64(200)]
        ]
    );

    // Online CREATE UNIQUE INDEX rollback under tight max_active_txns quota must still detach failed WriteOnly index!
    sql.execute(
        &tc,
        default_opts(),
        "CREATE TABLE rb_t (id INT PRIMARY KEY, dup INT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        default_opts(),
        "INSERT INTO rb_t VALUES (1, 7), (2, 7)",
        &[],
    )
    .await
    .unwrap();
    tc.quota.max_active_txns = 1;
    let err = sql
        .execute_create_index_online(
            &tc,
            "default",
            "CREATE UNIQUE INDEX idx_fail ON rb_t (dup)",
            false,
        )
        .await;
    assert!(
        matches!(err, Err(DbError::DuplicateKey(_))),
        "expected DuplicateKey, got {err:?}"
    );
    let after = catalog
        .get_table(tc.tenant_id, "default", "rb_t", None)
        .await
        .unwrap()
        .unwrap();
    assert!(
        after.indexes.is_empty(),
        "failed WriteOnly index must be detached cleanly, found: {:?}",
        after.indexes
    );
}

#[tokio::test]
async fn test_v18_server_batch_limits_idem_and_router_stream_timeout_and_sdk_rollback() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: tmp.path().join("srv").to_string_lossy().into_owned(),
        },
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    };
    cfg.block_cache_bytes = 8 * 1024 * 1024;
    let handle = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "c1",
        cfg,
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let base = handle.url();
    let http = reqwest::Client::new();

    // 1. Batch > 4096 statements rejected with 400/503 QueryLimitExceeded
    let big_queries: Vec<Value> = (0..4097).map(|_| json!({"sql": "SELECT 1"})).collect();
    let r = http
        .post(format!("{base}/v1/query/batch"))
        .json(&json!({"queries": big_queries}))
        .send()
        .await
        .unwrap();
    assert!(
        !r.status().is_success(),
        "oversized query batch must be rejected"
    );
    let big_stmts: Vec<Value> = (0..4097).map(|_| json!({"sql": "SELECT 1"})).collect();
    let r2 = http
        .post(format!("{base}/v1/tx/batch"))
        .json(&json!({"statements": big_stmts}))
        .send()
        .await
        .unwrap();
    assert!(
        !r2.status().is_success(),
        "oversized tx batch must be rejected"
    );

    // 2. Empty Idempotency-Key header is ignored; async_ddl is hashed & replays real job_id!
    http.post(format!("{base}/v1/query"))
        .json(&json!({"sql": "CREATE TABLE s_t (id INT PRIMARY KEY, v INT)"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let e1 = http
        .post(format!("{base}/v1/query"))
        .header("idempotency-key", "")
        .json(&json!({"sql": "INSERT INTO s_t VALUES (1, 10)"}))
        .send()
        .await
        .unwrap();
    assert!(e1.status().is_success());
    let e2 = http
        .post(format!("{base}/v1/query"))
        .header("idempotency-key", "")
        .json(&json!({"sql": "INSERT INTO s_t VALUES (2, 20)"}))
        .send()
        .await
        .unwrap();
    assert!(e2.status().is_success());

    // Async CREATE INDEX idempotency returns & replays real job_id, and rejects hash mismatch when async_ddl differs!
    let ik = "async-idx-idem-v18";
    let a1 = http
        .post(format!("{base}/v1/query"))
        .header("idempotency-key", ik)
        .header("x-db-async-ddl", "true")
        .json(&json!({"sql": "CREATE INDEX idx_sv ON s_t (v)"}))
        .send()
        .await
        .unwrap();
    assert!(a1.status().is_success());
    let a1_json: Value = a1.json().await.unwrap();
    let job_id = a1_json["rows"][0][0].as_str().unwrap().to_string();
    assert!(
        job_id.starts_with("idxjob") && job_id.len() > 6,
        "expected real job_id, got {a1_json}"
    );

    let a2 = http
        .post(format!("{base}/v1/query"))
        .header("idempotency-key", ik)
        .header("x-db-async-ddl", "true")
        .json(&json!({"sql": "CREATE INDEX idx_sv ON s_t (v)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        a2.headers()
            .get("x-idempotency-replayed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    let a2_json: Value = a2.json().await.unwrap();
    assert_eq!(a2_json["rows"][0][0].as_str(), Some(job_id.as_str()));

    let a_mismatch = http
        .post(format!("{base}/v1/query"))
        .header("idempotency-key", ik)
        .json(&json!({"sql": "CREATE INDEX idx_sv ON s_t (v)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(a_mismatch.status(), reqwest::StatusCode::BAD_REQUEST);

    // Wait for background async index job to finish finalizing `s_t` before opening an interactive RepeatableRead tx on `s_t`
    for _ in 0..100 {
        let sc: Value = http
            .post(format!("{base}/v1/query"))
            .json(&json!({"sql": "SHOW CREATE TABLE s_t"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if sc["rows"][0][1]
            .as_str()
            .is_some_and(|s| s.contains("idx_sv"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 3. Interactive tx with Idempotency-Key does not replay autocommit key!
    let bt: Value = http
        .post(format!("{base}/v1/tx/begin"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_id = bt["tx_id"].as_str().unwrap();
    let txq = http
        .post(format!("{base}/v1/query"))
        .header("idempotency-key", ik)
        .json(&json!({"sql": "INSERT INTO s_t VALUES (3, 30)", "tx_id": tx_id}))
        .send()
        .await
        .unwrap();
    let txq_status = txq.status();
    let txq_replayed = txq.headers().get("x-idempotency-replayed").cloned();
    let txq_body = txq.text().await.unwrap();
    assert!(
        txq_status.is_success(),
        "interactive tx query failed: {txq_status} {txq_body}"
    );
    assert!(txq_replayed.is_none());
    http.post(format!("{base}/v1/tx/rollback"))
        .json(&json!({"tx_id": tx_id}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // 4. Rust SDK: tx_batch sends X-DB-Min-LSN & transaction() awaits rollback on non-retryable closure error
    let min_lsn_seen = Arc::new(AtomicUsize::new(0));
    let rb_seen = Arc::new(AtomicUsize::new(0));
    let ml_c = min_lsn_seen.clone();
    let rb_c = rb_seen.clone();
    let mock_app = Router::new()
        .route("/v1/query", post(|| async {
            axum::Json(json!({"columns":[],"rows":[],"rows_affected":1,"last_insert_id":null,"lsn":77,"node_role":"primary","execution_ms":0.1}))
        }))
        .route("/v1/tx/batch", post(move |hdrs: axum::http::HeaderMap| {
            let ml_c = ml_c.clone();
            async move {
                if let Some(v) = hdrs.get("x-db-min-lsn").and_then(|h| h.to_str().ok()).and_then(|s| s.parse::<usize>().ok()) {
                    ml_c.store(v, Ordering::SeqCst);
                }
                axum::Json(json!({"results":[],"commit_lsn":78,"duration_ms":0.1}))
            }
        }))
        .route("/v1/tx/begin", post(|| async {
            axum::Json(json!({"tx_id":"tx-rb-v18","read_lsn":78,"expires_in_secs":30,"node_role":"primary"}))
        }))
        .route("/v1/tx/rollback", post(move || {
            let rb_c = rb_c.clone();
            async move {
                rb_c.fetch_add(1, Ordering::SeqCst);
                axum::Json(json!({"rolled_back":true}))
            }
        }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_srv = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_app).await;
    });

    let sdk = SimpleDbClient::builder(format!("http://{mock_addr}"))
        .build()
        .unwrap();
    sdk.query("INSERT INTO x VALUES (1)", vec![]).await.unwrap();
    sdk.tx_batch(
        vec![Statement::new("INSERT INTO x VALUES (2)", vec![])],
        TxOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        min_lsn_seen.load(Ordering::SeqCst),
        77,
        "tx_batch must forward causal X-DB-Min-LSN"
    );

    let tx_err = sdk
        .transaction(TxOptions::default(), |_tx| async {
            Err::<(_, ()), _>(simpledb_sdk::SdkError::Protocol("fatal app error".into()))
        })
        .await;
    assert!(tx_err.is_err());
    assert_eq!(
        rb_seen.load(Ordering::SeqCst),
        1,
        "Rust SDK transaction() must explicitly await rollback on fatal error"
    );

    // 5. Router starts cleanly & forwards streaming queries to Primary
    let router_handle = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        base.clone(),
        vec![],
        RouterOptions::default(),
    )
    .await
    .unwrap();
    let r_stream = http
        .post(format!("{}/v1/query/stream", router_handle.url()))
        .json(&json!({"sql": "SELECT id FROM s_t ORDER BY id"}))
        .send()
        .await
        .unwrap();
    assert!(r_stream.status().is_success());
    let body = r_stream.text().await.unwrap();
    assert!(body.contains("[1]") && body.contains("[2]"));

    mock_srv.abort();
    router_handle.shutdown().await;
    handle.shutdown().await;
}
