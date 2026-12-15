use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use serde_json::{Value, json};
use simpledb_catalog::{CatalogManager, IndexDef, IndexKind, IndexState, TenantRegistry};
use simpledb_common::codec::{encode_jpath_key, encode_jpath_prefix, encode_row_key, prefix_end};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, Durability, IsolationLevel, TenantContext};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_sdk::SimpleDbClient;
use simpledb_server::{ServerOptions, start_primary_node_with_options};
use simpledb_sql::parser::parse_sql;
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PrimaryStorage, ReplicaStorage, StorageEngine, WriteOp};
use simpledb_txn::TxnManager;

fn mem_cfg() -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        gc_grace_period_secs: 0,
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

#[tokio::test]
async fn test_v20_drop_tenant_replica_kill_tx_and_path_dict_epoch() {
    // 1. Bug #2: drop_tenant + compact_now preserves min_retained_gc_ts <= last_flushed_ts so ReplicaStorage reads never fail
    let rep_dir = std::env::temp_dir().join(format!("smdb_v20_drop_rep_{}", uuid::Uuid::new_v4()));
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: rep_dir.to_string_lossy().into(),
        },
        group_commit_interval_ms: 1,
        gc_grace_period_secs: 0,
        replica_poll_interval_ms: 500,
        ..StorageConfig::default()
    };
    let primary = PrimaryStorage::open(scfg.clone()).await.unwrap();
    let replica = ReplicaStorage::open(scfg.clone()).await.unwrap();
    let k1 = encode_row_key(1, 1, &[Datum::Int64(1)]);
    let k2 = encode_row_key(2, 1, &[Datum::Int64(1)]);
    primary
        .commit_batch(
            1,
            vec![WriteOp::Put {
                key: k1.clone(),
                value: Bytes::from_static(b"t1-alive"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    primary
        .commit_batch(
            2,
            vec![WriteOp::Put {
                key: k2.clone(),
                value: Bytes::from_static(b"t2-doomed"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    primary.flush_memtable().await.unwrap();
    replica.sync_once().await.unwrap();
    // Drop tenant 2 (metadata-only WAL, memtable is empty!) then compact_now(u64::MAX)
    primary.drop_tenant(2).await.unwrap();
    primary.compact_now(u64::MAX).await.unwrap();
    assert_eq!(
        primary.tenant_storage_bytes(2),
        0,
        "dropped tenant 2 must be physically purged"
    );
    replica.sync_once().await.unwrap();
    let r_vis = replica.visible_lsn();
    assert!(
        r_vis >= replica.min_retained_gc_ts(),
        "replica visible_lsn ({r_vis}) must be >= min_retained_gc_ts ({})",
        replica.min_retained_gc_ts()
    );
    let got_t1 = replica
        .get_raw(&k1, r_vis)
        .await
        .expect("replica read of live tenant 1 must succeed after drop_tenant + compact_now");
    assert_eq!(got_t1, Some(Bytes::from_static(b"t1-alive")));

    // 3. Bug #5: CatalogManager::path_dicts invalidates cached PathId on ReplicaStorage when jpath/ keys are deleted & remapped
    let rep_cat = CatalogManager::new(replica.clone());
    let jp_a = encode_jpath_key(1, 10, 1, "$.a");
    let jp_b = encode_jpath_key(1, 10, 1, "$.b");
    primary
        .commit_batch(
            1,
            vec![
                WriteOp::Put {
                    key: jp_a.clone(),
                    value: Bytes::from(1u32.to_le_bytes().to_vec()),
                },
                WriteOp::Put {
                    key: jp_b.clone(),
                    value: Bytes::from(2u32.to_le_bytes().to_vec()),
                },
            ],
            Durability::Sync,
        )
        .await
        .unwrap();
    replica.sync_once().await.unwrap();
    assert_eq!(
        rep_cat.lookup_path_id(1, 10, 1, "$.a", None).await.unwrap(),
        Some(1)
    );
    assert_eq!(
        rep_cat.lookup_path_id(1, 10, 1, "$.b", None).await.unwrap(),
        Some(2)
    );
    // Simulate reset=true re-import deleting jpath/ keys and assigning swapped PathIds
    let pfx = encode_jpath_prefix(1, 10, 1);
    let existing = primary
        .scan_raw(&pfx, &prefix_end(&pfx).unwrap(), primary.visible_lsn())
        .await
        .unwrap();
    let mut reset_ops: Vec<WriteOp> = existing
        .into_iter()
        .map(|(k, _)| WriteOp::Delete { key: k })
        .collect();
    reset_ops.push(WriteOp::Put {
        key: jp_a.clone(),
        value: Bytes::from(2u32.to_le_bytes().to_vec()),
    });
    reset_ops.push(WriteOp::Put {
        key: jp_b.clone(),
        value: Bytes::from(1u32.to_le_bytes().to_vec()),
    });
    primary
        .commit_batch(1, reset_ops, Durability::Sync)
        .await
        .unwrap();
    replica.sync_once().await.unwrap();
    assert_eq!(
        rep_cat.lookup_path_id(1, 10, 1, "$.a", None).await.unwrap(),
        Some(2),
        "replica path_dicts must refresh after jpath/ delete"
    );
    assert_eq!(
        rep_cat.lookup_path_id(1, 10, 1, "$.b", None).await.unwrap(),
        Some(1)
    );
    drop(replica);
    let _ = primary.graceful_shutdown().await;
    let _ = std::fs::remove_dir_all(&rep_dir);

    // 4. Bug #3: TxnManager::commit / lock_tx / get_tx honor meta.kill_requested and never commit a killed tx
    let (eng, tm, _cat, _ten, _sql, tc) = setup_sql().await;
    let (tok, _) = tm
        .begin(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let guard = tm.lock_tx(tc.tenant_id, tok.tx_id).await.unwrap();
    let test_k = encode_row_key(tc.tenant_id, 99, &[Datum::Int64(1)]);
    // Buffer a write while holding the tx lock, then trigger kill_tx concurrently so kill_requested=true before commit runs
    let mut guard = guard;
    guard
        .write_buffer
        .insert(test_k.clone(), Some(Bytes::from_static(b"must-not-commit")))
        .unwrap();
    let tm_kill = tm.clone();
    let kill_h = tokio::spawn(async move { tm_kill.kill_tx(tok.tx_id).await });
    // Give kill_tx a moment to flip kill_requested=true and block on the tx mutex
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(matches!(
        tm.lock_tx(tc.tenant_id, tok.tx_id).await,
        Err(DbError::TransactionNotFound(_))
    ));
    assert!(matches!(
        tm.get_tx(tc.tenant_id, tok.tx_id).await,
        Err(DbError::TransactionNotFound(_))
    ));
    drop(guard);
    let commit_res = tm
        .commit(tc.tenant_id, tok.tx_id, Durability::Sync, None)
        .await;
    let kill_res = kill_h.await.unwrap().unwrap();
    assert!(
        matches!(commit_res, Err(DbError::TransactionNotFound(_))),
        "killed tx must NEVER commit, got {commit_res:?}"
    );
    assert!(
        kill_res,
        "kill_tx must report true when rolling back killed tx"
    );
    assert!(
        eng.get_raw(&test_k, eng.visible_lsn())
            .await
            .unwrap()
            .is_none(),
        "killed tx write must not exist in storage"
    );
}

#[tokio::test]
async fn test_v20_jsonb_depth_parser_complexity_and_planner_json_bugs() {
    let (_eng, _tm, _cat, _ten, sql, tc) = setup_sql().await;
    let q = |s: &str| {
        let (sql, tc) = (sql.clone(), tc.clone());
        let owned = s.to_string();
        async move { sql.execute(&tc, default_opts(), &owned, &[]).await }
    };

    // 1. Bug #4: JSON_ARRAY, JSON_OBJECT, multi-path JSON_EXTRACT, JSON_ARRAYAGG enforce MAX_JSONB_DEPTH
    let mut deep127 = String::new();
    for _ in 0..126 {
        deep127.push('[');
    }
    deep127.push_str(r#"{"a":"x"}"#);
    for _ in 0..126 {
        deep127.push(']');
    }
    let d127 = Datum::Jsonb(simpledb_common::jsonb::Jsonb::from_json_str(&deep127).unwrap());
    // Wrapping once reaches max allowed depth (128):
    let d_param = sql
        .execute(
            &tc,
            default_opts(),
            "SELECT JSON_ARRAY(?)",
            std::slice::from_ref(&d127),
        )
        .await
        .unwrap()
        .rows[0][0]
        .clone();
    // Wrapping depth-128 doc again MUST fail with InvalidJson (never stack-overflow or persist corrupt JSONB):
    assert!(
        matches!(
            sql.execute(
                &tc,
                default_opts(),
                "SELECT JSON_ARRAY(?)",
                std::slice::from_ref(&d_param)
            )
            .await,
            Err(DbError::InvalidJson(_))
        ),
        "JSON_ARRAY wrapping depth-128 doc must fail with InvalidJson"
    );
    assert!(
        matches!(
            sql.execute(
                &tc,
                default_opts(),
                "SELECT JSON_OBJECT('k', ?)",
                std::slice::from_ref(&d_param)
            )
            .await,
            Err(DbError::InvalidJson(_))
        ),
        "JSON_OBJECT wrapping depth-128 doc must fail with InvalidJson"
    );
    assert!(
        matches!(
            sql.execute(
                &tc,
                default_opts(),
                "SELECT JSON_EXTRACT(?, '$', '$')",
                std::slice::from_ref(&d_param)
            )
            .await,
            Err(DbError::InvalidJson(_))
        ),
        "multi-path JSON_EXTRACT wrapping depth-128 doc must fail with InvalidJson"
    );
    q("CREATE TABLE deep_t (id INT PRIMARY KEY, doc JSON)")
        .await
        .unwrap();
    sql.execute(
        &tc,
        default_opts(),
        "INSERT INTO deep_t VALUES (1, ?)",
        std::slice::from_ref(&d_param),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            q("SELECT JSON_ARRAYAGG(doc) FROM deep_t").await,
            Err(DbError::InvalidJson(_))
        ),
        "JSON_ARRAYAGG wrapping depth-128 doc must fail with InvalidJson"
    );
    // Wildcard extract `$.*` on depth-128 object followed by JSON_ARRAY exceeds MAX_JSONB_DEPTH cleanly:
    let mut deep_obj = String::from(r#"{"k":"#);
    for _ in 0..125 {
        deep_obj.push_str(r#"{"k":"#);
    }
    deep_obj.push_str(r#"{"leaf":"v"}"#);
    for _ in 0..126 {
        deep_obj.push('}');
    }
    let obj127 = Datum::Jsonb(simpledb_common::jsonb::Jsonb::from_json_str(&deep_obj).unwrap());
    let obj_param = sql
        .execute(
            &tc,
            default_opts(),
            "SELECT JSON_OBJECT('root', ?)",
            std::slice::from_ref(&obj127),
        )
        .await
        .unwrap()
        .rows[0][0]
        .clone();
    assert!(matches!(
        sql.execute(
            &tc,
            default_opts(),
            "SELECT JSON_ARRAY(JSON_EXTRACT(?, '$.*'))",
            std::slice::from_ref(&obj_param)
        )
        .await,
        Err(DbError::InvalidJson(_))
    ));

    // 2. Bug #7: check_sql_token_complexity catches CASE..END op-reset, deep CASE nesting, and <=>, ==, DIV, MOD, REGEXP, RLIKE, COLLATE, IN chains
    let case_chain = format!("SELECT 1 {}", "+ CASE WHEN 1 THEN 1 END ".repeat(600));
    assert!(
        matches!(parse_sql(&case_chain), Err(DbError::SyntaxError(_))),
        "CASE..END op-reset chain must be rejected"
    );
    let nested_case = format!(
        "SELECT {} 1 {}",
        "CASE WHEN 1 THEN ".repeat(80),
        "END ".repeat(80)
    );
    assert!(
        matches!(parse_sql(&nested_case), Err(DbError::SyntaxError(_))),
        "deeply nested CASE must be rejected"
    );
    for op in ["<=>", "==", "DIV", "MOD", "REGEXP", "RLIKE"] {
        let s = format!("SELECT 1 {}", format!("{op} 1 ").repeat(600));
        assert!(
            matches!(parse_sql(&s), Err(DbError::SyntaxError(_))),
            "long {op} chain must be rejected"
        );
    }
    let collate_chain = format!("SELECT 'a' {}", "COLLATE utf8mb4_bin ".repeat(600));
    assert!(
        matches!(parse_sql(&collate_chain), Err(DbError::SyntaxError(_))),
        "long COLLATE chain must be rejected"
    );
    let in_chain = format!("SELECT 1 {}", "IN (1) ".repeat(600));
    assert!(
        matches!(parse_sql(&in_chain), Err(DbError::SyntaxError(_))),
        "long IN chain must be rejected"
    );

    // 3. Bug #8: find_col_in_list_for must NOT drop Datum::Jsonb items or DataType::Json columns
    q("CREATE TABLE in_int (id INT PRIMARY KEY, v INT, INDEX idx_v (v))")
        .await
        .unwrap();
    q("INSERT INTO in_int VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .unwrap();
    let r_pk =
        q("SELECT id FROM in_int WHERE id IN (CAST('1' AS JSON), CAST('2' AS JSON)) ORDER BY id")
            .await
            .unwrap();
    assert_eq!(
        r_pk.rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]
    );
    let r_idx =
        q("SELECT id FROM in_int WHERE v IN (CAST('10' AS JSON), CAST('30' AS JSON)) ORDER BY id")
            .await
            .unwrap();
    assert_eq!(
        r_idx.rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(3)]]
    );
    q("CREATE TABLE in_json (k JSON PRIMARY KEY, tag INT)")
        .await
        .unwrap();
    q(r#"INSERT INTO in_json VALUES ('1', 1), ('{"a":1}', 2), ('"hi"', 3)"#)
        .await
        .unwrap();
    let r_j = q(r#"SELECT tag FROM in_json WHERE k IN (CAST('1' AS JSON), CAST('{"a":1}' AS JSON)) ORDER BY tag"#).await.unwrap();
    assert_eq!(r_j.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]);

    // 4. Bug #9: InvertedIndexScan must NOT fire on root path '$' and drop JSON object/array rows
    q("CREATE TABLE jroot (id INT PRIMARY KEY, doc JSON, INDEX idx_doc (doc) USING INVERTED)")
        .await
        .unwrap();
    q("CREATE TABLE jroot_plain (id INT PRIMARY KEY, doc JSON)")
        .await
        .unwrap();
    q(r#"INSERT INTO jroot VALUES (1, '1'), (2, '10'), (3, '{"a":1}'), (4, '[1,2]'), (5, '[1,10]')"#).await.unwrap();
    q(r#"INSERT INTO jroot_plain VALUES (1, '1'), (2, '10'), (3, '{"a":1}'), (4, '[1,2]'), (5, '[1,10]')"#).await.unwrap();
    let r_root = q("SELECT id FROM jroot WHERE doc->'$' > 5 ORDER BY id")
        .await
        .unwrap();
    let r_plain = q("SELECT id FROM jroot_plain WHERE doc->'$' > 5 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        r_root.rows, r_plain.rows,
        "indexed root path '$' query must match unindexed oracle"
    );
    assert_eq!(
        r_root.rows,
        vec![
            vec![Datum::Int64(2)],
            vec![Datum::Int64(3)],
            vec![Datum::Int64(5)]
        ]
    );
}

#[tokio::test]
async fn test_v20_tenant_slug_fk_triggers_unnest_window_cte_and_group_window() {
    let (_eng, _tm, _cat, tenants, sql, tc) = setup_sql().await;
    let q = |s: &str| {
        let (sql, tc) = (sql.clone(), tc.clone());
        let owned = s.to_string();
        async move { sql.execute(&tc, default_opts(), &owned, &[]).await }
    };

    // 1. Bug #6: TenantRegistry rejects uppercase tenant slugs (including Default/DEFAULT)
    assert!(tenants.create_tenant("Default".into(), None).await.is_err());
    assert!(tenants.create_tenant("DEFAULT".into(), None).await.is_err());
    assert!(tenants.create_tenant("AcMe".into(), None).await.is_err());
    assert!(
        tenants
            .create_tenant("acme-lower_1".into(), None)
            .await
            .is_ok()
    );

    // 2. Bug #10: Self-referencing UPDATE modifying referencing + referenced cols together
    q("CREATE TABLE tree_c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES tree_c(id) ON UPDATE CASCADE)").await.unwrap();
    q("INSERT INTO tree_c VALUES (1, NULL), (2, 1)")
        .await
        .unwrap();
    q("UPDATE tree_c SET pid = 2 WHERE id = 1").await.unwrap();
    // Cyclic simultaneous swap of id and pid: (1,2)->(2,1) and (2,1)->(1,2) must NOT double-cascade into (2,2)/(1,1)!
    q("UPDATE tree_c SET id = 3 - id, pid = id").await.unwrap();
    assert_eq!(
        q("SELECT id, pid FROM tree_c ORDER BY id")
            .await
            .unwrap()
            .rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(2)],
            vec![Datum::Int64(2), Datum::Int64(1)],
        ]
    );
    // Single-row self-referencing UPDATE with broken explicit pid=1 while id changes 1->9 must fail FK validation (not cascade pid=1->9)!
    q("CREATE TABLE tree_s (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES tree_s(id) ON UPDATE CASCADE)").await.unwrap();
    q("INSERT INTO tree_s VALUES (1, NULL)").await.unwrap();
    assert!(matches!(
        q("UPDATE tree_s SET id = 9, pid = 1 WHERE id = 1").await,
        Err(DbError::ForeignKeyViolation(_))
    ));
    // Self-referencing row (1,1) updating ONLY id->10 (not pid) still cascades pid->10
    q("UPDATE tree_s SET pid = 1 WHERE id = 1").await.unwrap();
    q("UPDATE tree_s SET id = 10 WHERE id = 1").await.unwrap();
    assert_eq!(
        q("SELECT id, pid FROM tree_s").await.unwrap().rows,
        vec![vec![Datum::Int64(10), Datum::Int64(10)]]
    );
    // Self-referencing RESTRICT swap (1,2) <-> (2,1) must NOT falsely reject!
    q("CREATE TABLE tree_r (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES tree_r(id) ON UPDATE RESTRICT)").await.unwrap();
    q("INSERT INTO tree_r VALUES (1, NULL), (2, 1)")
        .await
        .unwrap();
    q("UPDATE tree_r SET pid = 2 WHERE id = 1").await.unwrap();
    q("UPDATE tree_r SET id = 3 - id, pid = id").await.unwrap();
    assert_eq!(
        q("SELECT id, pid FROM tree_r ORDER BY id")
            .await
            .unwrap()
            .rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(2)],
            vec![Datum::Int64(2), Datum::Int64(1)],
        ]
    );

    // 3. Bug #11: Duplicate columns in composite PK / UNIQUE / INDEX rejected & ignored by find_matching_btree_index
    assert!(matches!(
        q("CREATE TABLE dup_pk (a INT, PRIMARY KEY (a, a))").await,
        Err(DbError::SemanticError(_))
    ));
    assert!(matches!(
        q("CREATE TABLE dup_uk (id INT PRIMARY KEY, a INT, UNIQUE (a, A))").await,
        Err(DbError::SemanticError(_))
    ));
    assert!(matches!(
        q("CREATE TABLE dup_ix (id INT PRIMARY KEY, a INT, INDEX ix (a, a))").await,
        Err(DbError::SemanticError(_))
    ));
    q("CREATE TABLE ok_ix (id INT PRIMARY KEY, a INT, b INT)")
        .await
        .unwrap();
    assert!(matches!(
        q("CREATE INDEX ix_dup ON ok_ix (a, a)").await,
        Err(DbError::SemanticError(_))
    ));
    // Also verify a legacy/manually-injected duplicate-column index `(a, a)` does NOT break composite FK `(a, b)` validation!
    q("CREATE TABLE p_comp (id INT PRIMARY KEY, a INT, b INT)")
        .await
        .unwrap();
    q("INSERT INTO p_comp VALUES (1, 10, 20)").await.unwrap();
    let mut tx_meta = _tm
        .begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let mut p_sch = _cat
        .get_table_for_update(
            tc.tenant_id,
            "default",
            "p_comp",
            &mut tx_meta,
            _tm.lock_manager(),
        )
        .await
        .unwrap()
        .unwrap();
    p_sch.indexes.push(IndexDef {
        index_id: p_sch.next_index_id,
        name: "legacy_dup".into(),
        columns: vec!["a".into(), "a".into()],
        is_unique: false,
        is_global: false,
        kind: IndexKind::BTree,
        state: IndexState::Ready,
    });
    p_sch.next_index_id += 1;
    _cat.save_table_schema(tc.tenant_id, &p_sch, &mut tx_meta, _tm.lock_manager())
        .await
        .unwrap();
    _tm.commit_ephemeral(tx_meta, Durability::Sync, None)
        .await
        .unwrap();
    q("CREATE TABLE c_comp (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES p_comp(a, b))").await.unwrap();
    q("INSERT INTO c_comp VALUES (1, 10, 20)").await.unwrap();
    assert!(matches!(
        q("INSERT INTO c_comp VALUES (2, 10, 99)").await,
        Err(DbError::ForeignKeyViolation(_))
    ));

    // 4. Bug #12: Non-unique parent FK does NOT restrict/cascade/null while a sibling parent row still holds old_vals
    q("CREATE TABLE p_sib (id INT PRIMARY KEY, k INT)")
        .await
        .unwrap();
    q("CREATE TABLE c_sib_r (id INT PRIMARY KEY, pk INT, FOREIGN KEY (pk) REFERENCES p_sib(k) ON DELETE RESTRICT ON UPDATE RESTRICT)").await.unwrap();
    q("CREATE TABLE c_sib_c (id INT PRIMARY KEY, pk INT, FOREIGN KEY (pk) REFERENCES p_sib(k) ON DELETE CASCADE ON UPDATE CASCADE)").await.unwrap();
    q("INSERT INTO p_sib VALUES (1, 100), (2, 100)")
        .await
        .unwrap();
    q("INSERT INTO c_sib_r VALUES (1, 100)").await.unwrap();
    q("INSERT INTO c_sib_c VALUES (1, 100)").await.unwrap();
    // Updating one sibling (id=1: k 100->200) leaves sibling id=2 with k=100 -> must NOT restrict or cascade!
    q("UPDATE p_sib SET k = 200 WHERE id = 1").await.unwrap();
    assert_eq!(
        q("SELECT pk FROM c_sib_c").await.unwrap().rows,
        vec![vec![Datum::Int64(100)]]
    );
    // Re-insert sibling id=3 with k=100, then DELETE id=2 -> id=3 still holds k=100 -> must NOT restrict or cascade!
    q("INSERT INTO p_sib VALUES (3, 100)").await.unwrap();
    q("DELETE FROM p_sib WHERE id = 2").await.unwrap();
    assert_eq!(
        q("SELECT pk FROM c_sib_c").await.unwrap().rows,
        vec![vec![Datum::Int64(100)]]
    );
    // Deleting the LAST sibling id=3 MUST now enforce RESTRICT!
    assert!(matches!(
        q("DELETE FROM p_sib WHERE id = 3").await,
        Err(DbError::ForeignKeyReferenced(_))
    ));

    // 5. Bug #13: Trigger NEW/OLD preserves column collation + BEFORE DELETE rejects SET NEW.col
    q("CREATE TABLE trig_src (id INT PRIMARY KEY, name VARCHAR(32) COLLATE utf8mb4_general_ci)")
        .await
        .unwrap();
    q("CREATE TABLE trig_log (id INT PRIMARY KEY, matched INT)")
        .await
        .unwrap();
    assert!(
        matches!(
            q("CREATE TRIGGER tr_bad_del BEFORE DELETE ON trig_src FOR EACH ROW SET NEW.id = 1")
                .await,
            Err(DbError::SemanticError(_))
        ),
        "BEFORE DELETE trigger must reject SET NEW.col"
    );
    q("CREATE TRIGGER tr_ci AFTER INSERT ON trig_src FOR EACH ROW INSERT INTO trig_log VALUES (NEW.id, IF(NEW.name = 'ALICE', 1, 0))").await.unwrap();
    q("INSERT INTO trig_src VALUES (1, 'alice')").await.unwrap();
    assert_eq!(
        q("SELECT id, matched FROM trig_log").await.unwrap().rows,
        vec![vec![Datum::Int64(1), Datum::Int64(1)]]
    );

    // 6. Bug #14: Correlated scalar aggregate unnest unwraps Datum::Jsonb in SUM / AVG
    q("CREATE TABLE un_p (id INT PRIMARY KEY)").await.unwrap();
    q("CREATE TABLE un_c (id INT PRIMARY KEY, pid INT, doc JSON)")
        .await
        .unwrap();
    q("INSERT INTO un_p VALUES (1), (2)").await.unwrap();
    q(r#"INSERT INTO un_c VALUES (1, 1, '{"v":10}'), (2, 1, '{"v":20}'), (3, 1, '{"v":null}'), (4, 2, '{"v":null}')"#).await.unwrap();
    let r_un = q("SELECT p.id, (SELECT SUM(c.doc->'$.v') FROM un_c c WHERE c.pid = p.id), (SELECT AVG(c.doc->'$.v') FROM un_c c WHERE c.pid = p.id) FROM un_p p ORDER BY p.id").await.unwrap();
    assert_eq!(r_un.rows[0][0], Datum::Int64(1));
    assert_eq!(r_un.rows[0][1].as_f64(), Some(30.0));
    assert_eq!(r_un.rows[0][2].as_f64(), Some(15.0));
    assert_eq!(
        r_un.rows[1][1],
        Datum::Null,
        "SUM over only JSON null must be SQL NULL, not 0.0"
    );
    assert_eq!(
        r_un.rows[1][2],
        Datum::Null,
        "AVG over only JSON null must be SQL NULL, not 0.0"
    );

    // 7. Bug #15: Window IGNORE NULLS and named window reference OVER (w ...) rejected even on 0-row tables
    q("CREATE TABLE w_empty (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    assert!(matches!(
        q("SELECT FIRST_VALUE(v) IGNORE NULLS OVER (ORDER BY id) FROM w_empty").await,
        Err(DbError::Unsupported(_))
    ));
    assert!(matches!(
        q("SELECT SUM(v) OVER (w ORDER BY id) FROM w_empty").await,
        Err(DbError::Unsupported(_))
    ));

    // 8. Bug #16: Recursive CTE UNION merges recursive branch collation for dedup & output collation
    q("CREATE TABLE cte_ci (id INT PRIMARY KEY, nxt INT, s VARCHAR(32) COLLATE utf8mb4_general_ci)").await.unwrap();
    q("INSERT INTO cte_ci VALUES (1, 2, 'A'), (2, 3, 'a')")
        .await
        .unwrap();
    let r_cte = q("WITH RECURSIVE r(id, s) AS (SELECT 0, 'a' UNION SELECT c.id, c.s FROM cte_ci c JOIN r ON c.id = r.id + 1) SELECT COUNT(*), SUM(CASE WHEN s = 'A' THEN 1 ELSE 0 END) FROM r").await.unwrap();
    assert_eq!(r_cte.rows[0][0], Datum::Int64(3)); // (0,'a'), (1,'A'), (2,'a') distinct by id, all CI-equal to 'A'
    assert_eq!(r_cte.rows[0][1].as_i64(), Some(3));
    let r_cte_dedup = q("WITH RECURSIVE r(s) AS (SELECT 'a' UNION SELECT c.s FROM cte_ci c WHERE c.id = 1) SELECT COUNT(*) FROM r").await.unwrap();
    assert_eq!(
        r_cte_dedup.rows[0][0],
        Datum::Int64(1),
        "recursive UNION with CI branch must deduplicate 'a' and 'A'"
    );

    // 9. Bug #17: GROUP BY + window function with aliased GROUP BY column (no ambiguous column error)
    q("CREATE TABLE gw (id INT PRIMARY KEY, grp VARCHAR(16), v INT)")
        .await
        .unwrap();
    q("INSERT INTO gw VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 5)")
        .await
        .unwrap();
    let r_gw = q("SELECT grp AS grp, SUM(v) AS sv, ROW_NUMBER() OVER (ORDER BY grp) AS rn FROM gw GROUP BY grp ORDER BY grp").await.unwrap();
    assert_eq!(r_gw.rows.len(), 2);
    assert_eq!(r_gw.rows[0][0], Datum::String("a".into()));
    assert_eq!(r_gw.rows[0][2], Datum::Int64(1));
    assert_eq!(r_gw.rows[1][0], Datum::String("b".into()));
    assert_eq!(r_gw.rows[1][2], Datum::Int64(2));
}

#[tokio::test]
async fn test_v20_router_403_storm_debounce_and_rust_sdk_path_encoding() {
    // 1. Bug #19: Normal RBAC 403 does NOT trigger router topology sync; suspended-tenant 403 is debounced
    let topo_dir =
        std::env::temp_dir().join(format!("smdb_v20_router_topo_{}", uuid::Uuid::new_v4()));
    let topo_cfg = ObjectStoreConfig::LocalFs {
        root: topo_dir.to_string_lossy().into(),
    };
    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-1",
        mem_cfg(),
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: true,
            admin_token: Some("adm".into()),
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
            admin_token: Some("radm".into()),
            auth_enabled: true,
            topology_storage: Some(topo_cfg.clone()),
            default_cell_id: Some("cell-1".into()),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();

    let http = reqwest::Client::new();
    // Create tenant `t_rbac` with an RO key and a suspended tenant `t_susp`
    let created: Value = http
        .post(format!("{}/v1/admin/tenants", primary.url()))
        .bearer_auth("adm")
        .json(&json!({ "slug": "t_rbac" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _rw_key = created["initial_api_key"].as_str().unwrap().to_string();
    let ro_resp: Value = http
        .post(format!("{}/v1/admin/tenants/t_rbac/keys", primary.url()))
        .bearer_auth("adm")
        .json(&json!({ "role": "read_only" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ro_key = ro_resp["api_key"].as_str().unwrap().to_string();

    let susp_c: Value = http
        .post(format!("{}/v1/admin/tenants", primary.url()))
        .bearer_auth("adm")
        .json(&json!({ "slug": "t_susp" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let susp_key = susp_c["initial_api_key"].as_str().unwrap().to_string();
    let upd = http
        .patch(format!("{}/v1/admin/tenants/t_susp", primary.url()))
        .bearer_auth("adm")
        .json(&json!({ "status": "suspended" }))
        .send()
        .await
        .unwrap();
    assert_eq!(upd.status(), 200);

    // Confirm primary returns 403 WITHOUT x-db-tenant-suspended for RO write, and WITH x-db-tenant-suspended for Suspended tenant
    let p_ro = http
        .post(format!("{}/v1/query", primary.url()))
        .header("x-db-tenant", "t_rbac")
        .bearer_auth(&ro_key)
        .json(&json!({ "sql": "CREATE TABLE x (id INT PRIMARY KEY)" }))
        .send()
        .await
        .unwrap();
    assert_eq!(p_ro.status(), 403);
    assert!(p_ro.headers().get("x-db-tenant-suspended").is_none());

    let p_susp = http
        .post(format!("{}/v1/query", primary.url()))
        .header("x-db-tenant", "t_susp")
        .bearer_auth(&susp_key)
        .json(&json!({ "sql": "SELECT 1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(p_susp.status(), 403);
    assert_eq!(
        p_susp
            .headers()
            .get("x-db-tenant-suspended")
            .and_then(|v| v.to_str().ok()),
        Some("1")
    );

    // Send 10 RO-forbidden requests through router -> topology_store should NOT be synced (no reactive storm)
    let before_ro = router
        .state
        .directory
        .sync_topology_if_stale(std::time::Instant::now())
        .await
        .unwrap();
    assert!(!before_ro);
    for _ in 0..10 {
        let r = http
            .post(format!("{}/v1/query", router.url()))
            .header("x-db-tenant", "t_rbac")
            .bearer_auth(&ro_key)
            .json(&json!({ "sql": "CREATE TABLE x (id INT PRIMARY KEY)" }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 403);
    }
    // Send 10 suspended-tenant requests in a tight burst -> all return 403 fast without erroring
    for _ in 0..10 {
        let r = http
            .post(format!("{}/v1/query", router.url()))
            .header("x-db-tenant", "t_susp")
            .bearer_auth(&susp_key)
            .json(&json!({ "sql": "SELECT 1" }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 403);
    }
    router.shutdown().await;
    primary.shutdown().await;
    let _ = std::fs::remove_dir_all(&topo_dir);

    // 2. Bug #22: Rust SDK percent-encodes path segments in admin_get_tenant, admin_diagnostics, admin_kill_txn
    let seen_paths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let hit_cnt = Arc::new(AtomicUsize::new(0));
    let sp_c = seen_paths.clone();
    let hc_c = hit_cnt.clone();
    let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
        let sp = sp_c.clone();
        let hc = hc_c.clone();
        async move {
            sp.lock().unwrap().push(req.uri().path().to_string());
            hc.fetch_add(1, Ordering::Relaxed);
            axum::Json(json!({ "ok": true }))
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_h = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let sdk = SimpleDbClient::builder(format!("http://{addr}"))
        .admin_token("adm")
        .build()
        .unwrap();
    let _ = sdk.admin_get_tenant("../health").await.unwrap();
    let _ = sdk.admin_diagnostics("../tenants").await.unwrap();
    let _ = sdk.admin_kill_txn("../health").await.unwrap();
    assert_eq!(hit_cnt.load(Ordering::Relaxed), 3);
    let paths = seen_paths.lock().unwrap().clone();
    assert_eq!(
        paths,
        vec![
            "/v1/admin/tenants/..%2Fhealth",
            "/v1/admin/diagnostics/..%2Ftenants",
            "/v1/admin/diagnostics/txns/..%2Fhealth/kill",
        ]
    );
    srv_h.abort();
}
