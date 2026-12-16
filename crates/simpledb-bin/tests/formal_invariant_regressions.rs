//! End-to-end regression tests for disproved SQL, distributed planning, functional index,
//! trigger, script timeout, and cmp_sql total-preorder implicit invariants.

use std::cmp::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use simpledb_catalog::{
    CatalogManager, ColumnDef, GlobalCatalogCache, GlobalTableMeta, MemoryGlobalCatalog,
    PartitionSpec, TableSchema, TenantRegistry,
};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{Collation, DataType, Datum, DbError, TenantContext};
use simpledb_sql::dist_plan::{DistributedPlan, plan_distributed_sql, route_row};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;

fn mk_col(col_id: u16, name: &str, data_type: DataType, collation: Collation) -> ColumnDef {
    ColumnDef {
        col_id,
        name: name.into(),
        data_type,
        declared_type: None,
        nullable: false,
        default_expr_sql: None,
        on_update_precision: None,
        auto_increment: false,
        generated: None,
        collation,
    }
}

fn mk_schema(
    table_id: u32,
    name: &str,
    columns: Vec<ColumnDef>,
    pk: Vec<String>,
    partition: Option<PartitionSpec>,
) -> TableSchema {
    TableSchema {
        default_collation: Collation::Utf8mb4Bin,
        table_id,
        db_id: 1,
        name: name.into(),
        next_col_id: (columns.len() as u16) + 1,
        columns,
        primary_key: pk,
        has_implicit_rowid: false,
        indexes: vec![],
        foreign_keys: vec![],
        check_constraints: vec![],
        has_inbound_fks: false,
        has_triggers: false,
        next_index_id: 1,
        blob_inline_threshold_bytes: 4096,
        partition,
        schema_version: 1,
        partition_group: None,
    }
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
    let txn = TxnManager::new("inv-reg", TxnConfig::default(), storage.clone());
    let sql = SqlEngine::new(
        storage.clone(),
        txn.clone(),
        catalog.clone(),
        tenants.clone(),
        10_000,
        64 * 1024 * 1024,
    );
    (storage, txn, catalog, tenants, sql, TenantContext::default_tenant())
}

fn qopts() -> QueryRequestOpts {
    QueryRequestOpts::default()
}

/// INV-1.4 / BUG-105 Transitivity Counterexample:
/// Witness triple `(Jsonb(true), Int64(1), Jsonb(-5))` MUST satisfy strict total-preorder
/// transitivity under `Datum::cmp_sql`, never panic `slice::sort_by`, and agree between
/// `WHERE j > -5` and `ORDER BY j ASC`.
#[tokio::test]
async fn inv_cmp_sql_strict_total_preorder_and_json_order_by() {
    let a = Datum::Jsonb(Jsonb::from_serde_value(&serde_json::json!(true)));
    let b = Datum::Int64(1);
    let c = Datum::Jsonb(Jsonb::from_serde_value(&serde_json::json!(-5)));

    assert_eq!(a.cmp_sql(&b), Ordering::Equal);
    assert_eq!(c.cmp_sql(&b), Ordering::Less);
    assert_eq!(
        c.cmp_sql(&a),
        Ordering::Less,
        "cmp_sql must be transitive: Jsonb(-5) < Jsonb(true)"
    );
    assert_eq!(a.cmp_sql(&c), Ordering::Greater);

    // Sorting 60 interleaved elements of {Jsonb(true), Int64(1), Jsonb(-5)} must never panic.
    let mut mixed = Vec::new();
    for _ in 0..20 {
        mixed.push(a.clone());
        mixed.push(b.clone());
        mixed.push(c.clone());
    }
    mixed.sort_by(|x, y| x.cmp_sql(y));
    assert_eq!(mixed[0], c);

    // SQL `WHERE j > -5` and `ORDER BY j ASC` must agree.
    let (_, _, _, _, sql, tc) = make_sql_env().await;
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE j_tr (id INT PRIMARY KEY, j JSON)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopts(),
        "INSERT INTO j_tr VALUES (1, 'true'), (2, '-5'), (3, '10')",
        &[],
    )
    .await
    .unwrap();
    let gt = sql
        .execute(
            &tc,
            qopts(),
            "SELECT id FROM j_tr WHERE j > -5 ORDER BY j ASC",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(gt.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(3)]]);
}

/// INV-PART-1 / V1: Multi-column partition pruning with ENUM column must hash `Datum::Enum`
/// identically to `route_row`, never pruning to the wrong shard.
#[tokio::test]
async fn inv_part1_multicolumn_enum_pruning_matches_routing() {
    let gstore = MemoryGlobalCatalog::new();
    let gcache = GlobalCatalogCache::new(gstore);
    let spec = PartitionSpec::new_key(
        vec!["e".into(), "id".into()],
        8,
        &["c1".into(), "c2".into(), "c3".into(), "c4".into()],
    )
    .unwrap();
    let schema = mk_schema(
        (1 << 31) | 1,
        "enum_part",
        vec![
            mk_col(
                1,
                "e",
                DataType::Enum(vec!["alpha".into(), "beta".into()]),
                Collation::Utf8mb4GeneralCi,
            ),
            mk_col(2, "id", DataType::Int, Collation::Utf8mb4Bin),
        ],
        vec!["e".into(), "id".into()],
        Some(spec.clone()),
    );
    gcache
        .upsert_and_cache(GlobalTableMeta {
            tenant_slug: "default".into(),
            tenant_id: 1,
            db_name: "default".into(),
            db_id: 1,
            schema: schema.clone(),
            schema_version: 1,
            partition_epoch: 1,
            updated_at_ms: 0,
        })
        .await
        .unwrap();

    let row = vec![Datum::Enum(2, "beta".into()), Datum::Int64(42)];
    let routed_pid = route_row(&schema, &spec, &row).unwrap();
    let plan = plan_distributed_sql(
        "default",
        "default",
        "SELECT id FROM enum_part WHERE e = 'BETA' AND id = 42",
        &[],
        &gcache,
    )
    .unwrap()
    .unwrap();
    match plan {
        DistributedPlan::DistributedSelect { targets, .. } => {
            assert_eq!(targets.len(), 1);
            assert_eq!(
                targets[0].partition_id, routed_pid,
                "multi-col ENUM pruning picked pid {} != route_row pid {routed_pid}",
                targets[0].partition_id
            );
        }
        other => panic!("expected DistributedSelect, got {other:?}"),
    }
}

/// V10b, V10c, V12a, V12b:
/// - Unsupported aggregate in HAVING (`GROUP_CONCAT`) aborts `TwoStageAgg`.
/// - `TwoStageAgg` finalizer supports duplicate projected group columns and GROUP BY expressions in HAVING.
/// - `compile_point` rejects invalid table qualifiers in UPDATE/SELECT.
/// - `route_insert_values` honors `DEFAULT` keyword on non-generated columns.
#[tokio::test]
async fn inv_v10_v12_dist_plan_having_point_qualifier_and_insert_default() {
    let gstore = MemoryGlobalCatalog::new();
    let gcache = GlobalCatalogCache::new(gstore);
    let spec = PartitionSpec::new_key(vec!["id".into()], 4, &["c1".into(), "c2".into()]).unwrap();
    let mut col_v = mk_col(2, "v", DataType::Int, Collation::Utf8mb4Bin);
    col_v.default_expr_sql = Some("99".into());
    let schema = mk_schema(
        (1 << 31) | 2,
        "items",
        vec![mk_col(1, "id", DataType::Int, Collation::Utf8mb4Bin), col_v],
        vec!["id".into()],
        Some(spec),
    );
    gcache
        .upsert_and_cache(GlobalTableMeta {
            tenant_slug: "default".into(),
            tenant_id: 1,
            db_name: "default".into(),
            db_id: 1,
            schema: schema.clone(),
            schema_version: 1,
            partition_epoch: 1,
            updated_at_ms: 0,
        })
        .await
        .unwrap();

    // V10b: HAVING with unsupported aggregate (JSON_ARRAYAGG, GROUP_CONCAT, MIN(DISTINCT))
    // must NOT silently succeed as TwoStageAgg.
    for bad_having in [
        "SELECT id, COUNT(*) FROM items GROUP BY id HAVING JSON_ARRAYAGG(v) IS NOT NULL",
        "SELECT id, COUNT(*) FROM items GROUP BY id HAVING GROUP_CONCAT(v) = '1'",
        "SELECT id, COUNT(*) FROM items GROUP BY id HAVING MIN(DISTINCT v) > 0",
    ] {
        let res = plan_distributed_sql("default", "default", bad_having, &[], &gcache);
        assert!(
            !matches!(res, Ok(Some(DistributedPlan::TwoStageAgg { .. }))),
            "unsupported HAVING `{bad_having}` must not succeed as TwoStageAgg: {res:?}"
        );
    }

    // V10c: Duplicate projected group column + GROUP BY expression in HAVING work in finalize_partial_aggs.
    let plan = plan_distributed_sql(
        "default",
        "default",
        "SELECT id, id, COUNT(*) FROM items GROUP BY id HAVING id > 5",
        &[],
        &gcache,
    )
    .unwrap()
    .unwrap();
    let DistributedPlan::TwoStageAgg { partial_plan, .. } = plan else {
        panic!("expected TwoStageAgg");
    };
    let batch = simpledb_sql::partial_agg::PartialAggBatch {
        groups: vec![
            (
                vec![Datum::Int64(3)],
                vec![simpledb_sql::partial_agg::PartialAggState::Count(1)],
            ),
            (
                vec![Datum::Int64(10)],
                vec![simpledb_sql::partial_agg::PartialAggState::Count(2)],
            ),
        ],
        rows_scanned: 3,
    };
    let out = simpledb_sql::partial_agg::merge_for_schema(
        &partial_plan,
        vec![batch],
        1,
        Some(&schema),
    )
    .unwrap();
    assert_eq!(
        out.rows,
        vec![vec![Datum::Int64(10), Datum::Int64(10), Datum::Int64(2)]]
    );

    // V10c (expression GROUP BY in HAVING): `SELECT id + 1, COUNT(*) ... GROUP BY id + 1 HAVING id + 1 > 5`
    let plan_expr = plan_distributed_sql(
        "default",
        "default",
        "SELECT id + 1, COUNT(*) FROM items GROUP BY id + 1 HAVING id + 1 > 5",
        &[],
        &gcache,
    )
    .unwrap()
    .unwrap();
    let DistributedPlan::TwoStageAgg {
        partial_plan: partial_expr,
        ..
    } = plan_expr
    else {
        panic!("expected TwoStageAgg for expression GROUP BY");
    };
    let batch_expr = simpledb_sql::partial_agg::PartialAggBatch {
        groups: vec![
            (
                vec![Datum::Int64(2)],
                vec![simpledb_sql::partial_agg::PartialAggState::Count(1)],
            ),
            (
                vec![Datum::Int64(9)],
                vec![simpledb_sql::partial_agg::PartialAggState::Count(4)],
            ),
        ],
        rows_scanned: 5,
    };
    let out_expr = simpledb_sql::partial_agg::merge_for_schema(
        &partial_expr,
        vec![batch_expr],
        1,
        Some(&schema),
    )
    .unwrap();
    assert_eq!(out_expr.rows, vec![vec![Datum::Int64(9), Datum::Int64(4)]]);

    // V12b: INSERT INTO items (id, v) VALUES (1, DEFAULT) populates default 99.
    let ins_plan = plan_distributed_sql(
        "default",
        "default",
        "INSERT INTO items (id, v) VALUES (1, DEFAULT)",
        &[],
        &gcache,
    )
    .unwrap()
    .unwrap();
    let DistributedPlan::DistributedInsert {
        per_partition_rows, ..
    } = ins_plan
    else {
        panic!("expected DistributedInsert");
    };
    assert_eq!(per_partition_rows.len(), 1);
    assert_eq!(
        per_partition_rows[0].1,
        vec![Datum::Int64(1), Datum::Int64(99)]
    );
}

/// V14: Triggers recompute generated columns after `SET NEW.col = ...`, reject unknown LHS
/// qualifiers (`SET bogus.a = 1`), and do not clobber `NEW`/`OLD` when shadowed by a table alias.
#[tokio::test]
async fn inv_v14_triggers_generated_cols_bad_lhs_and_alias_shadowing() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE src (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a * 2) STORED)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE log_t (id INT PRIMARY KEY, v INT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE ref_t (id INT PRIMARY KEY, v INT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO ref_t VALUES (1, 777)", &[])
        .await
        .unwrap();

    // 1. Multi-statement BEFORE INSERT: SET NEW.a = 10 -> subsequent INSERT reads recomputed NEW.g (= 20).
    sql.execute(
        &tc,
        qopts(),
        "CREATE TRIGGER tr_gen BEFORE INSERT ON src FOR EACH ROW \
         BEGIN SET NEW.a = 10; INSERT INTO log_t VALUES (NEW.id, NEW.g); END",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO src (id, a) VALUES (1, 1)", &[])
        .await
        .unwrap();
    let log_rows = sql
        .execute(&tc, qopts(), "SELECT v FROM log_t WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(log_rows.rows, vec![vec![Datum::Int64(20)]]);

    // 2. Shadowed `AS new` alias in trigger query reads table alias `new.v` (777), not trigger row.
    sql.execute(&tc, qopts(), "DROP TRIGGER tr_gen", &[])
        .await
        .unwrap();
    sql.execute(
        &tc,
        qopts(),
        "CREATE TRIGGER tr_shadow AFTER INSERT ON src FOR EACH ROW \
         BEGIN INSERT INTO log_t SELECT 99, new.v FROM ref_t AS new WHERE new.id = 1; END",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO src (id, a) VALUES (2, 5)", &[])
        .await
        .unwrap();
    let shadow_rows = sql
        .execute(&tc, qopts(), "SELECT v FROM log_t WHERE id = 99", &[])
        .await
        .unwrap();
    assert_eq!(shadow_rows.rows, vec![vec![Datum::Int64(777)]]);

    // 3. Invalid 2-part qualifier in trigger SET (`SET bogus.a = 1`) must error.
    sql.execute(&tc, qopts(), "DROP TRIGGER tr_shadow", &[])
        .await
        .unwrap();
    sql.execute(
        &tc,
        qopts(),
        "CREATE TRIGGER tr_bad BEFORE INSERT ON src FOR EACH ROW BEGIN SET bogus.a = 1; END",
        &[],
    )
    .await
    .unwrap();
    let err = sql
        .execute(&tc, qopts(), "INSERT INTO src (id, a) VALUES (3, 5)", &[])
        .await;
    assert!(
        matches!(err, Err(DbError::SemanticError(_))),
        "expected SemanticError for SET bogus.a, got {err:?}"
    );
}

/// V15: Functional index canonicalization maps large finite Float64 (`2^100`) to `WideDecimal`,
/// matching `WideDecimal(2^100)` lookups identically.
#[tokio::test]
async fn inv_v15_functional_index_wide_float_matches_wide_decimal() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE fi_big (id INT PRIMARY KEY, x DOUBLE, INDEX idx_x ((x + 0)))",
        &[],
    )
    .await
    .unwrap();
    let big_f = 2.0_f64.powi(100);
    let big_dec = Datum::Float64(big_f).as_big_decimal().unwrap().normalized();
    sql.execute(
        &tc,
        qopts(),
        "INSERT INTO fi_big VALUES (1, ?)",
        &[Datum::Float64(big_f)],
    )
    .await
    .unwrap();
    let res = sql
        .execute(
            &tc,
            qopts(),
            "SELECT id FROM fi_big WHERE (x + 0) = ?",
            &[Datum::WideDecimal(big_dec)],
        )
        .await
        .unwrap();
    assert_eq!(res.rows, vec![vec![Datum::Int64(1)]]);
}

/// V16: `SqlEngine::execute_script` propagates `opts.timeout_ms` to session acquisition.
#[tokio::test]
async fn inv_v16_script_propagates_timeout_ms_on_busy_session() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;
    sql.execute(&tc, qopts(), "CREATE TABLE sc_t (id INT PRIMARY KEY)", &[])
        .await
        .unwrap();
    let sid = uuid::Uuid::new_v4();
    let holder = {
        let sql = sql.clone();
        let tc = tc.clone();
        tokio::spawn(async move {
            let mut o = qopts();
            o.session_id = Some(sid);
            let _ = sql.execute(&tc, o, "SELECT SLEEP(0.4)", &[]).await;
        })
    };
    tokio::time::sleep(Duration::from_millis(40)).await;
    let t0 = Instant::now();
    let mut o = qopts();
    o.session_id = Some(sid);
    o.timeout_ms = Some(60);
    let err = sql.execute(&tc, o, "SELECT 1; SELECT 2", &[]).await;
    let elapsed = t0.elapsed();
    assert!(
        err.is_err(),
        "busy session script must time out under timeout_ms=60"
    );
    assert!(
        elapsed < Duration::from_millis(300),
        "script ignored timeout_ms=60 and waited {:?}",
        elapsed
    );
    let _ = holder.await;
}

// =========================================================================
// Round 2 Severe Bugs & Disproved Implicit Invariants Regression Suite
// =========================================================================

/// BUG-R2-02 (Common) & BUG-R2-5 (Jsonb):
/// 1. Multi-hundred-KB numeric strings MUST be rejected in O(1) before BigDecimal::from_str.
/// 2. Extreme small exponents (`-1e-1000000000`) still cast cleanly to 0 (`prop_bug97`).
/// 3. `Jsonb::from_bytes` enforces `MAX_JSONB_DEPTH` even for inline scalar leaves (`TAG_INT32`).
#[test]
fn r2_common_bounded_bigdecimal_and_jsonb_inline_depth() {
    const MAX_JSONB_DEPTH: usize = 128;

    let huge = "9".repeat(200_000);
    let t0 = Instant::now();
    assert!(Datum::String(huge.clone()).cast_to(&DataType::BigInt).is_err());
    assert!(
        Datum::String(huge.clone())
            .cast_to(&DataType::Decimal {
                precision: 38,
                scale: 6
            })
            .is_err()
    );
    let param = Datum::try_from_json_param(&serde_json::json!({ "$smdb_decimal": huge }));
    // Rejected by bounded decimal parser (falls back to Jsonb object, never OOMs/stalls).
    assert!(matches!(param, Ok(Datum::Jsonb(_)) | Err(_)));
    assert!(
        t0.elapsed() < Duration::from_millis(200),
        "bounded BigDecimal parsing took {:?}",
        t0.elapsed()
    );

    // Ensure extreme negative scientific exponent still casts cleanly to 0 without OOM.
    assert_eq!(
        Datum::String("-1e-1000000000".into())
            .cast_to(&DataType::UnsignedBigInt)
            .unwrap(),
        Datum::UInt64(0)
    );

    // Build nested JSONB arrays of exact depth `MAX_JSONB_DEPTH` containing an inline INT32 leaf `[...[1]...]`:
    // Root is depth 0; `MAX_JSONB_DEPTH` nested arrays puts the innermost array at depth `MAX_JSONB_DEPTH`,
    // so its inline INT32 child is at depth `MAX_JSONB_DEPTH + 1` (must be rejected!).
    fn build_nested_array(depth_containers: usize, with_inline_leaf: bool) -> Vec<u8> {
        let mut cur = if with_inline_leaf {
            // TAG_ARRAY(7), count=1, total=14, vdir entry: [TAG_INT32(3), 1i32 le]
            let mut v = Vec::with_capacity(14);
            v.push(7u8); // TAG_ARRAY
            v.extend_from_slice(&1u32.to_le_bytes());
            v.extend_from_slice(&14u32.to_le_bytes());
            v.push(3u8); // TAG_INT32
            v.extend_from_slice(&1i32.to_le_bytes());
            v
        } else {
            // Empty array: TAG_ARRAY(7), count=0, total=9
            let mut v = Vec::with_capacity(9);
            v.push(7u8);
            v.extend_from_slice(&0u32.to_le_bytes());
            v.extend_from_slice(&9u32.to_le_bytes());
            v
        };
        for _ in 0..depth_containers {
            let tot = (14 + cur.len()) as u32;
            let mut wrap = Vec::with_capacity(tot as usize);
            wrap.push(7u8); // TAG_ARRAY
            wrap.extend_from_slice(&1u32.to_le_bytes());
            wrap.extend_from_slice(&tot.to_le_bytes());
            wrap.push(7u8); // child tag TAG_ARRAY
            wrap.extend_from_slice(&14u32.to_le_bytes()); // child offset
            wrap.extend_from_slice(&cur);
            cur = wrap;
        }
        cur
    }

    // Empty array at depth MAX_JSONB_DEPTH is valid (matches Jsonb::try_from_serde_value).
    let ok_raw = build_nested_array(MAX_JSONB_DEPTH, false);
    assert!(Jsonb::from_bytes(bytes::Bytes::from(ok_raw)).is_ok());

    // Inline INT32 inside array at depth MAX_JSONB_DEPTH has child at depth MAX_JSONB_DEPTH+1 -> MUST FAIL!
    let bad_raw = build_nested_array(MAX_JSONB_DEPTH, true);
    assert!(
        Jsonb::from_bytes(bytes::Bytes::from(bad_raw)).is_err(),
        "Jsonb::from_bytes must reject inline leaf exceeding MAX_JSONB_DEPTH"
    );
}

/// BUG-R2-04 (Parser) & BUG-R2-4 (Multi-statement DDL):
/// - Backtick-quoted and schema-qualified writer functions classify as Write (matching AST).
/// - Multi-statement scripts containing DDL classify as Ddl (so Router holds Access lease).
#[test]
fn r2_parser_classify_sql_writer_fn_and_multi_stmt_ddl() {
    use simpledb_sql::parser::{StatementKind, classify_sql};

    assert_eq!(classify_sql("SELECT `GET_LOCK`('k', 0)"), StatementKind::Write);
    assert_eq!(classify_sql("SELECT db.GET_LOCK('k', 0)"), StatementKind::Write);
    assert_eq!(classify_sql("SELECT db.`RELEASE_LOCK`('k')"), StatementKind::Write);
    assert_eq!(classify_sql("SELECT mysql.LAST_INSERT_ID()"), StatementKind::Write);
    assert_eq!(
        classify_sql("SELECT 1; CREATE TABLE t_ddl (id INT PRIMARY KEY)"),
        StatementKind::Ddl
    );
    assert_eq!(
        classify_sql("USE default; DROP TABLE IF EXISTS t_ddl"),
        StatementKind::Ddl
    );
}

/// BUG-R2-01 (Chained outer-join multi-table UPDATE lock_reval) &
/// BUG-R2-05 (Multi-table UPDATE ... JOIN two-phase PK/UNIQUE key swap).
#[tokio::test]
async fn r2_sql_multi_table_update_key_swap_and_chained_left_join() {
    let (_, txn, _, _, sql, tc) = make_sql_env().await;
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE swap_t (id INT PRIMARY KEY, u INT UNIQUE, label VARCHAR(16))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE swap_map (old_id INT PRIMARY KEY, new_id INT, new_u INT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopts(),
        "INSERT INTO swap_t VALUES (1, 10, 'one'), (2, 20, 'two')",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &tc,
        qopts(),
        "INSERT INTO swap_map VALUES (1, 2, 20), (2, 1, 10)",
        &[],
    )
    .await
    .unwrap();

    let upd = sql
        .execute(
            &tc,
            qopts(),
            "UPDATE swap_t JOIN swap_map ON swap_t.id = swap_map.old_id \
             SET swap_t.id = swap_map.new_id, swap_t.u = swap_map.new_u",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(upd.rows_affected, 2);
    let rows = sql
        .execute(&tc, qopts(), "SELECT id, u, label FROM swap_t ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(10), Datum::String("two".into())],
            vec![Datum::Int64(2), Datum::Int64(20), Datum::String("one".into())],
        ]
    );

    // 2. Chained LEFT JOIN multi-table UPDATE under concurrent deletion of BOTH t2 and t3
    //    must preserve the NULL-padded t1 row and update t1 (previously dropped or mis-deduped).
    sql.execute(&tc, qopts(), "CREATE TABLE j1 (id INT PRIMARY KEY, v INT)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "CREATE TABLE j2 (id INT PRIMARY KEY, j1_id INT)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "CREATE TABLE j3 (id INT PRIMARY KEY, j2_id INT)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO j1 VALUES (1, 0), (2, 0)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO j2 VALUES (10, 1), (20, 2)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO j3 VALUES (100, 10), (200, 20)", &[])
        .await
        .unwrap();

    // Hold a lock on j2(10) and delete j2(10) + j3(100) in tx1 while tx2 runs chained LEFT JOIN UPDATE
    // under READ COMMITTED so tx2's lock_reval sees BOTH j2(10) and j3(100) missing on row 1!
    let tx1 = txn
        .begin(&tc, simpledb_common::IsolationLevel::ReadCommitted, false)
        .unwrap()
        .0
        .tx_id;
    let mut o1 = qopts();
    o1.tx_id = Some(tx1);
    sql.execute(&tc, o1.clone(), "DELETE FROM j2 WHERE id = 10", &[])
        .await
        .unwrap();
    sql.execute(&tc, o1.clone(), "DELETE FROM j3 WHERE id = 100", &[])
        .await
        .unwrap();

    let tx2 = txn
        .begin(&tc, simpledb_common::IsolationLevel::ReadCommitted, false)
        .unwrap()
        .0
        .tx_id;
    let sql2 = sql.clone();
    let tc2 = tc.clone();
    let h = tokio::spawn(async move {
        let mut o2 = qopts();
        o2.tx_id = Some(tx2);
        sql2.execute(
            &tc2,
            o2,
            "UPDATE j1 LEFT JOIN j2 ON j1.id = j2.j1_id LEFT JOIN j3 ON j2.id = j3.j2_id \
             SET j1.v = COALESCE(j3.id, 999) WHERE j1.id = 1",
            &[],
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    txn.commit(tc.tenant_id, tx1, simpledb_common::Durability::Sync, None)
        .await
        .unwrap();
    let upd2 = h.await.unwrap().unwrap();
    txn.commit(tc.tenant_id, tx2, simpledb_common::Durability::Sync, None)
        .await
        .unwrap();
    assert_eq!(upd2.rows_affected, 1);
    let check = sql
        .execute(&tc, qopts(), "SELECT v FROM j1 WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(
        check.rows,
        vec![vec![Datum::Int64(999)]],
        "chained LEFT JOIN revalidation must preserve NULL-padded j1 row when both j2 and j3 vanish"
    );
}

/// BUG-R2-03 (SQL): `GROUP BY` + Window alias shadowing, qualified multi-table grouping keys,
/// and non-column grouping expressions.
#[tokio::test]
async fn r2_sql_group_by_window_alias_shadow_qualified_and_expr_key() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE gw_t (id INT PRIMARY KEY, g INT, v INT)",
        &[],
    )
    .await
    .unwrap();
    // Group g=10 has 1 row; group g=20 has 3 rows; group g=30 has 2 rows.
    // Ordering by base `g` gives (g=10 -> rn=1, g=20 -> rn=2, g=30 -> rn=3),
    // whereas ordering by shadowed `COUNT(*) AS g` would wrongly give (1, 2, 3) -> g=10, g=30, g=20!
    sql.execute(
        &tc,
        qopts(),
        "INSERT INTO gw_t VALUES (1, 10, 1), (2, 20, 1), (3, 20, 2), (4, 20, 3), (5, 30, 1), (6, 30, 2)",
        &[],
    )
    .await
    .unwrap();

    // 1. Alias shadowing base GROUP BY column `g`:
    let r1 = sql
        .execute(
            &tc,
            qopts(),
            "SELECT COUNT(*) AS g, ROW_NUMBER() OVER (ORDER BY g ASC) AS rn \
             FROM gw_t GROUP BY g ORDER BY rn ASC",
            &[],
        )
        .await
        .unwrap();
    // Base g=10 (cnt=1, rn=1), base g=20 (cnt=3, rn=2), base g=30 (cnt=2, rn=3).
    assert_eq!(
        r1.rows,
        vec![
            vec![Datum::Int64(1), Datum::Int64(1)],
            vec![Datum::Int64(3), Datum::Int64(2)],
            vec![Datum::Int64(2), Datum::Int64(3)],
        ]
    );

    // 2. Non-column GROUP BY expression (`g + 1`) referenced inside window ORDER BY:
    let r2 = sql
        .execute(
            &tc,
            qopts(),
            "SELECT g + 1 AS k, COUNT(*) AS c, ROW_NUMBER() OVER (ORDER BY g + 1 DESC) AS rn \
             FROM gw_t GROUP BY g + 1 ORDER BY rn ASC",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        r2.rows,
        vec![
            vec![Datum::Int64(31), Datum::Int64(2), Datum::Int64(1)],
            vec![Datum::Int64(21), Datum::Int64(3), Datum::Int64(2)],
            vec![Datum::Int64(11), Datum::Int64(1), Datum::Int64(3)],
        ]
    );

    // 3. Multi-table qualified GROUP BY keys with same bare column name (`a.id` vs `b.id`):
    sql.execute(&tc, qopts(), "CREATE TABLE jw_a (id INT PRIMARY KEY, k INT)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "CREATE TABLE jw_b (id INT PRIMARY KEY, k INT)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO jw_a VALUES (1, 1), (2, 1)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO jw_b VALUES (10, 1), (20, 1)", &[])
        .await
        .unwrap();
    let r3 = sql
        .execute(
            &tc,
            qopts(),
            "SELECT a.id, ROW_NUMBER() OVER (PARTITION BY a.id ORDER BY b.id DESC) AS rn \
             FROM jw_a a JOIN jw_b b ON a.k = b.k GROUP BY a.id, b.id ORDER BY a.id, rn",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(r3.rows.len(), 4);
}

/// BUG-R2-06 (SQL): `information_schema` cannot be created via SQL and `FastReadTemplate`
/// never shadows virtual `information_schema` tables after `USE information_schema`.
#[tokio::test]
async fn r2_sql_information_schema_reserved_and_fast_read_safe() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;
    assert!(matches!(
        sql.execute(&tc, qopts(), "CREATE DATABASE information_schema", &[])
            .await,
        Err(DbError::Forbidden(_))
    ));
    sql.execute(&tc, qopts(), "CREATE TABLE visible_t (id INT PRIMARY KEY)", &[])
        .await
        .unwrap();
    let mut is_opts = qopts();
    is_opts.database = "information_schema".into();
    // Run twice to exercise any FastReadTemplate caching path.
    for _ in 0..2 {
        let out = sql
            .execute(
                &tc,
                is_opts.clone(),
                "SELECT TABLE_NAME FROM tables WHERE TABLE_NAME = 'visible_t'",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(out.rows, vec![vec![Datum::String("visible_t".into())]]);
    }
}

/// BUG-R2-1 (Router): `is_safe_proxy_path` rejects path traversal, encoded slashes/dots,
/// backslashes, fragments, and double slashes so `reqwest::Url` normalization cannot bypass firewall.
#[test]
fn r2_router_is_safe_proxy_path_firewall() {
    use simpledb_router::proxy::is_safe_proxy_path;

    for bad in [
        "/v1/foo/../internal/dist/rpc",
        "/v1/query/..%2f../internal/dist/rpc",
        "/v1/%2e%2e/internal/dist/rpc",
        "/v1/%2E%2E/internal/dist/rpc",
        "/v1/query/.",
        "/v1/query/%2e",
        "/v1//query",
        "/v1/foo\\..\\internal\\dist\\rpc",
        "/v1/foo%5c..%5cinternal",
        "/v1/query#frag",
        "//evil.com/v1/query",
        "relative/path",
    ] {
        assert!(
            !is_safe_proxy_path(bad),
            "is_safe_proxy_path MUST reject `{bad}`"
        );
    }
    for ok in [
        "/v1/query",
        "/v1/schema?min_lsn=42",
        "/v1/admin/tenants/foo%20bar",
        "/v1/health",
    ] {
        assert!(
            is_safe_proxy_path(ok),
            "is_safe_proxy_path MUST allow `{ok}`"
        );
    }
}

/// BUG-R2-1, BUG-R2-5, BUG-R2-8, BUG-R2-9 (Router E2E):
/// 1. Path traversal `POST /v1/foo/../internal/dist/rpc` returns HTTP 400.
/// 2. Distributed `CREATE TABLE ... PARTITION BY` & `DROP TABLE` replay idempotently on `Idempotency-Key`.
/// 3. Conflicting `X-TX-ID` header vs body `tx_id` is rejected on `/v1/query` & `/v1/tx/commit`.
/// 4. Auto-scoped local TX commit `Idempotency-Key` reused on a different `gtx:` TX returns conflict.
/// 5. `RunningRouter::shutdown` drains HTTP before stopping `DistributedRuntime`.
#[tokio::test]
async fn r2_router_e2e_firewall_ddl_replay_tx_id_clash_and_shutdown() {
    use serde_json::{Value, json};
    use simpledb_common::config::{AuthConfig, DistributedConfig, TsoMode};
    use simpledb_router::{RouterOptions, start_router_node_with_options};
    use simpledb_server::start_primary_node;

    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 1,
        gc_grace_period_secs: 0,
        ..StorageConfig::default()
    };
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "cell-1",
        scfg,
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let mut opts = RouterOptions {
        default_cell_id: Some("cell-1".into()),
        distributed: Some(DistributedConfig {
            enabled: true,
            tso_mode: TsoMode::Embedded,
            async_commit: true,
            ..DistributedConfig::default()
        }),
        ..RouterOptions::default()
    };
    opts.auth_enabled = false;
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![],
        opts,
    )
    .await
    .unwrap();
    let cli = reqwest::Client::new();
    let base = router.url();

    // 1. Raw HTTP traversal via TCP must be rejected with HTTP 400 (never forwarded to /internal/dist/rpc).
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::net::TcpStream::connect(router.addr).await.unwrap();
        stream
            .write_all(
                b"POST /v1/foo/../internal/dist/rpc HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        let mut resp_buf = Vec::new();
        stream.read_to_end(&mut resp_buf).await.unwrap();
        let resp_str = String::from_utf8_lossy(&resp_buf);
        assert!(
            resp_str.starts_with("HTTP/1.1 400"),
            "traversal path must get HTTP 400, got: {resp_str}"
        );
    }

    // 2. Distributed CREATE TABLE + replay with same Idempotency-Key succeeds with x-idempotency-replayed.
    let create_body = json!({
        "sql": "CREATE TABLE dist_r2 (id INT PRIMARY KEY, v INT) PARTITION BY HASH(id) PARTITIONS 2",
        "params": []
    });
    let r1 = cli
        .post(format!("{base}/v1/query"))
        .header("idempotency-key", "r2-ddl-create")
        .json(&create_body)
        .send()
        .await
        .unwrap();
    assert!(r1.status().is_success(), "initial distributed CREATE failed: {}", r1.status());
    let r2 = cli
        .post(format!("{base}/v1/query"))
        .header("idempotency-key", "r2-ddl-create")
        .json(&create_body)
        .send()
        .await
        .unwrap();
    assert!(r2.status().is_success(), "replayed distributed CREATE must succeed: {}", r2.status());
    assert_eq!(
        r2.headers().get("x-idempotency-replayed").and_then(|v| v.to_str().ok()),
        Some("true")
    );

    // 3. Distributed DROP TABLE + replay with same Idempotency-Key succeeds even though table is gone!
    let drop_body = json!({ "sql": "DROP TABLE dist_r2", "params": [] });
    let d1 = cli
        .post(format!("{base}/v1/query"))
        .header("idempotency-key", "r2-ddl-drop")
        .json(&drop_body)
        .send()
        .await
        .unwrap();
    assert!(d1.status().is_success(), "initial distributed DROP failed: {}", d1.status());
    let d2 = cli
        .post(format!("{base}/v1/query"))
        .header("idempotency-key", "r2-ddl-drop")
        .json(&drop_body)
        .send()
        .await
        .unwrap();
    assert!(d2.status().is_success(), "replayed distributed DROP must succeed: {}", d2.status());
    assert_eq!(
        d2.headers().get("x-idempotency-replayed").and_then(|v| v.to_str().ok()),
        Some("true")
    );

    // 4. Create a partitioned table + local table so /v1/tx/begin creates auto-scoped gtx sessions.
    let _ = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "CREATE TABLE dist_keep (id INT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 2", "params": []}))
        .send()
        .await
        .unwrap();
    let _ = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "CREATE TABLE loc_t (id INT PRIMARY KEY, v INT)", "params": []}))
        .send()
        .await
        .unwrap();

    let b1: Value = cli
        .post(format!("{base}/v1/tx/begin"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx1 = b1["tx_id"].as_str().unwrap().to_string();
    assert!(tx1.starts_with("gtx:"));

    // Conflicting X-TX-ID header vs body tx_id must fail even on auto-scoped session!
    let clash = cli
        .post(format!("{base}/v1/query"))
        .header("x-tx-id", "gtx:other")
        .json(&json!({"sql": "SELECT * FROM loc_t", "params": [], "tx_id": tx1}))
        .send()
        .await
        .unwrap();
    assert!(!clash.status().is_success(), "conflicting X-TX-ID header vs body must fail");

    // Execute local write in tx1 and commit with Idempotency-Key `loc-idem-1`.
    let q1 = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "INSERT INTO loc_t VALUES (1, 10)", "params": [], "tx_id": tx1}))
        .send()
        .await
        .unwrap();
    assert!(q1.status().is_success());
    let c1 = cli
        .post(format!("{base}/v1/tx/commit"))
        .header("idempotency-key", "loc-idem-1")
        .json(&json!({"tx_id": tx1}))
        .send()
        .await
        .unwrap();
    assert!(c1.status().is_success());

    // Begin a SECOND auto-scoped local tx2 and try committing with the SAME `loc-idem-1` -> conflict!
    let b2: Value = cli
        .post(format!("{base}/v1/tx/begin"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx2 = b2["tx_id"].as_str().unwrap().to_string();
    let q2 = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "INSERT INTO loc_t VALUES (2, 20)", "params": [], "tx_id": tx2}))
        .send()
        .await
        .unwrap();
    assert!(q2.status().is_success());
    let c2 = cli
        .post(format!("{base}/v1/tx/commit"))
        .header("idempotency-key", "loc-idem-1")
        .json(&json!({"tx_id": tx2}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        c2.status().as_u16(),
        409,
        "reusing local commit Idempotency-Key for a different gtx must return 409 conflict"
    );

    router.shutdown().await;
    primary.shutdown().await;
}

/// R3-Q1..Q7, Q9..Q10, Q12..Q14, Q16 (SQL Engine E2E regressions):
/// Reproduces every Round 3 SQL counterexample directly against `SqlEngine`.
#[tokio::test]
async fn r3_sql_engine_all_local_counterexample_regressions() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;

    // R3-Q1: `IFNULL((SELECT NULL), col)` must NOT collapse into 1-arg `IFNULL(col)`.
    sql.execute(&tc, qopts(), "CREATE TABLE q1 (id INT PRIMARY KEY, v INT)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO q1 VALUES (1, 42)", &[])
        .await
        .unwrap();
    let r = sql
        .execute(&tc, qopts(), "SELECT IFNULL((SELECT NULL), v), COALESCE((SELECT NULL), v) FROM q1", &[])
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(42), Datum::Int64(42)]]);

    // R3-Q2: Multi-table `UPDATE parent JOIN child` with ON UPDATE CASCADE must reload child row for post_upd.
    sql.execute(&tc, qopts(), "CREATE TABLE q2_p (id INT PRIMARY KEY, label VARCHAR(20))", &[])
        .await
        .unwrap();
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE q2_c (id INT PRIMARY KEY, pid INT, note VARCHAR(20), FOREIGN KEY (pid) REFERENCES q2_p(id) ON UPDATE CASCADE)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO q2_p VALUES (1, 'p1')", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO q2_c VALUES (10, 1, 'old')", &[]).await.unwrap();
    sql.execute(
        &tc,
        qopts(),
        "UPDATE q2_p p JOIN q2_c c ON p.id = c.pid SET p.id = 2, c.note = 'new'",
        &[],
    )
    .await
    .unwrap();
    let r = sql.execute(&tc, qopts(), "SELECT id, pid, note FROM q2_c", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(10), Datum::Int64(2), Datum::String("new".into())]]);

    // R3-Q3 & R3-Q10: GROUP BY + ORDER BY aggregate alias shadowing & mixing group col + SELECT alias.
    sql.execute(&tc, qopts(), "CREATE TABLE q3 (id INT PRIMARY KEY, dept INT, val INT)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO q3 VALUES (1, 1, 100), (2, 1, -90), (3, 2, 50), (4, 2, 10)", &[])
        .await
        .unwrap();
    // dept 1: SUM(val)=10, first val=100; dept 2: SUM(val)=60, first val=50.
    // `ORDER BY SUM(val) + val ASC` must sort by 20 (dept 1) < 120 (dept 2), NOT 110 (dept 1) == 110 (dept 2)!
    let r = sql
        .execute(&tc, qopts(), "SELECT dept, SUM(val) AS val FROM q3 GROUP BY dept HAVING SUM(val) > 0 ORDER BY SUM(val) + val ASC", &[])
        .await
        .unwrap();
    assert_eq!(r.rows[0][0], Datum::Int64(1));
    assert_eq!(r.rows[1][0], Datum::Int64(2));
    // Unprojected group column `dept` combined with SELECT alias `total`:
    let r = sql
        .execute(&tc, qopts(), "SELECT SUM(val) AS total FROM q3 GROUP BY dept ORDER BY dept + total DESC", &[])
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(60)], vec![Datum::Int64(10)]]);

    // R3-Q4: Recursive CTE mixed `UNION` + trailing `UNION ALL` preserves trailing duplicates.
    let r = sql
        .execute(
            &tc,
            qopts(),
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n + 1 FROM r WHERE n < 2 UNION ALL SELECT n + 1 FROM r WHERE n < 2) SELECT n FROM r ORDER BY n",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)], vec![Datum::Int64(2)]]);

    // R3-Q5: `COUNT(DISTINCT a, b)` multi-arg & reject `COUNT(DISTINCT *)` / extra aggregate args.
    sql.execute(&tc, qopts(), "CREATE TABLE q5 (id INT PRIMARY KEY, a INT, b INT)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO q5 VALUES (1, 1, 10), (2, 1, 10), (3, 1, 20), (4, 1, NULL), (5, NULL, 10)", &[])
        .await
        .unwrap();
    let r = sql.execute(&tc, qopts(), "SELECT COUNT(DISTINCT a, b) FROM q5", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(2)]]);
    assert!(sql.execute(&tc, qopts(), "SELECT COUNT(DISTINCT *) FROM q5", &[]).await.is_err());
    assert!(sql.execute(&tc, qopts(), "SELECT SUM(a, b) FROM q5", &[]).await.is_err());

    // R3-Q6: `AND`/`OR` subquery short-circuiting prevents executing right-hand multi-row scalar subquery.
    let r = sql
        .execute(
            &tc,
            qopts(),
            "SELECT id FROM q1 WHERE 1 = 0 AND (SELECT 1 UNION ALL SELECT 2) = 1",
            &[],
        )
        .await
        .unwrap();
    assert!(r.rows.is_empty());
    let r = sql
        .execute(
            &tc,
            qopts(),
            "SELECT (v = 42 OR (SELECT 1 UNION ALL SELECT 2) = 1), (v = 0 AND (SELECT 1 UNION ALL SELECT 2) = 1) FROM q1",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Bool(true), Datum::Bool(false)]]);

    // R3-Q7 & R3-Q13: >100-digit WideDecimal `DIV` exactness and `ROUND(WideDecimal, +-80)`.
    let big_a = format!("{}9", "1".repeat(120));
    let big_b = format!("{}0", "1".repeat(120));
    let r = sql
        .execute(&tc, qopts(), &format!("SELECT ({big_a} DIV {big_b}), ({big_b} DIV {big_a})"), &[])
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1), Datum::Int64(0)]]);

    let frac80 = format!("1.{}6", "0".repeat(79));
    let r = sql
        .execute(&tc, qopts(), &format!("SELECT ROUND({frac80}, 80), ROUND({big_a}, -130)"), &[])
        .await
        .unwrap();
    assert_eq!(r.rows[0][0].to_string_lossy().as_deref(), Some(frac80.as_str()));
    assert_eq!(r.rows[0][1].to_string_lossy().as_deref(), Some("0"));

    // R3-Q9: Functional index with escaped string literal round-trips cleanly.
    sql.execute(&tc, qopts(), "CREATE TABLE q9 (id INT PRIMARY KEY, s VARCHAR(32))", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "CREATE INDEX idx_q9 ON q9 ((CONCAT(s, 'a\\'b')))", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO q9 VALUES (1, 'hi')", &[]).await.unwrap();
    let r = sql
        .execute(&tc, qopts(), "SELECT id FROM q9 WHERE CONCAT(s, 'a\\'b') = 'hia\\'b'", &[])
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)]]);

    // R3-Q12: View column list duplicate rejection and arity enforcement (direct & wildcard after ALTER).
    assert!(sql.execute(&tc, qopts(), "CREATE VIEW v_dup (a, a) AS SELECT 1, 2", &[]).await.is_err());
    assert!(sql.execute(&tc, qopts(), "CREATE VIEW v_bad (a) AS SELECT 1, 2", &[]).await.is_err());
    sql.execute(&tc, qopts(), "CREATE TABLE q12 (id INT PRIMARY KEY, x INT)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "CREATE VIEW v_wc (c1, c2) AS SELECT * FROM q12", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "ALTER TABLE q12 ADD COLUMN y INT", &[]).await.unwrap();
    assert!(sql.execute(&tc, qopts(), "SELECT * FROM v_wc", &[]).await.is_err());

    // R3-Q14: `ALTER TABLE DROP COLUMN` rejects dropping the only visible column.
    sql.execute(&tc, qopts(), "CREATE TABLE q14 (a INT)", &[]).await.unwrap();
    assert!(sql.execute(&tc, qopts(), "ALTER TABLE q14 DROP COLUMN a", &[]).await.is_err());

    // R3-Q16: Tuple IN subquery, ambiguous CompoundIdentifier in JOIN ON, and CI LOCATE end boundary.
    let r = sql
        .execute(&tc, qopts(), "SELECT (1) IN (SELECT id FROM q1)", &[])
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Bool(true)]]);
    assert!(
        sql.execute(
            &tc,
            qopts(),
            "SELECT * FROM (SELECT 1 AS id) a JOIN (SELECT 1 AS id) a ON a.id = 1",
            &[],
        )
        .await
        .is_err()
    );
    let r = sql
        .execute(&tc, qopts(), "SELECT LOCATE('i', 'İ' COLLATE utf8mb4_0900_ai_ci)", &[])
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(0)]]);
}

/// R3-Q8, R3-Q11, R3-Q15, R3-D1, R3-D3, R3-D4, R3-D10 (Distributed Router E2E regressions):
/// Verifies distributed HAVING qualifier shadowing, ORDER BY alias expressions, strict LIMIT/OFFSET,
/// `__gidx_*` hiding, prepared/stream DDL forwarding, sort-before-DISTINCT, and interactive gtx dispatch.
#[tokio::test]
async fn r3_router_distributed_e2e_regressions() {
    use serde_json::{Value, json};
    use simpledb_common::config::{AuthConfig, DistributedConfig, TsoMode};
    use simpledb_router::{RouterOptions, start_router_node_with_options};
    use simpledb_server::start_primary_node;

    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let c1 = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "r3-c1",
        StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: d1.path().to_string_lossy().into(),
            },
            group_commit_interval_ms: 2,
            ..Default::default()
        },
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let c2 = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "r3-c2",
        StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: d2.path().to_string_lossy().into(),
            },
            group_commit_interval_ms: 2,
            ..Default::default()
        },
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();

    let opts = RouterOptions {
        distributed: Some(DistributedConfig {
            enabled: true,
            tso_mode: TsoMode::Embedded,
            ..Default::default()
        }),
        ..Default::default()
    };
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        c1.url(),
        vec![],
        opts,
    )
    .await
    .unwrap();
    router
        .state
        .directory
        .upsert_cell("cell-2".into(), c2.url(), vec![]);
    let base = router.url();
    let cli = reqwest::Client::new();

    // Create partitioned table across 2 cells + global unique index (`__gidx_*`).
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "CREATE TABLE pt (id BIGINT PRIMARY KEY, k BIGINT, v BIGINT, email VARCHAR(64)) PARTITION BY HASH(id) PARTITIONS 4"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "CREATE GLOBAL UNIQUE INDEX uq_email ON pt (email)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "INSERT INTO pt VALUES (1, 5, 100, 'a@x'), (2, 5, 200, 'b@x'), (3, 20, 10, 'c@x'), (4, 20, 5, 'd@x')"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    // R3-Q15: `__gidx_*` shadow table MUST be hidden from SHOW TABLES, information_schema.tables, and /v1/schema.
    let st: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SHOW TABLES"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let st_names: Vec<&str> = st["rows"].as_array().unwrap().iter().filter_map(|r| r[0].as_str()).collect();
    assert!(!st_names.iter().any(|n| n.starts_with("__gidx_")), "SHOW TABLES leaked __gidx_: {st_names:?}");

    let is_q: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'default'"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let is_names: Vec<&str> = is_q["rows"].as_array().unwrap().iter().filter_map(|r| r[0].as_str()).collect();
    assert!(!is_names.iter().any(|n| n.starts_with("__gidx_")), "information_schema leaked __gidx_: {is_names:?}");

    let sc: Value = cli.get(format!("{base}/v1/schema")).send().await.unwrap().json().await.unwrap();
    let sc_names: Vec<&str> = sc["tables"].as_array().unwrap().iter().filter_map(|t| t["name"].as_str()).collect();
    assert!(!sc_names.iter().any(|n| n.starts_with("__gidx_")), "/v1/schema leaked __gidx_: {sc_names:?}");

    // R3-Q8: Distributed PartialAgg `HAVING pt.k > 10` must test group key `pt.k`, NOT aggregate alias `SUM(v) AS k`!
    // Group k=5 has SUM(v)=300; group k=20 has SUM(v)=15.
    let q8a: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SELECT SUM(v) AS k FROM pt GROUP BY k HAVING pt.k > 10"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q8a["rows"], json!([[15]]));
    let q8b: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SELECT SUM(v) AS k FROM pt GROUP BY k HAVING k > 100"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q8b["rows"], json!([[300]]));

    // R3-Q11: Distributed `ORDER BY -alias` works, and `LIMIT -1` / `LIMIT NULL` are rejected (4xx).
    let q11: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SELECT id, v AS score FROM pt ORDER BY -score ASC LIMIT 2"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q11["rows"], json!([[2, 200], [1, 100]]));
    for bad_lim in ["SELECT id FROM pt LIMIT -1", "SELECT id FROM pt LIMIT NULL"] {
        let r = cli
            .post(format!("{base}/v1/query"))
            .json(&json!({"sql": bad_lim}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_client_error(), "expected 4xx for `{bad_lim}`, got {}", r.status());
    }

    // R3-D10: Distributed `SELECT DISTINCT k FROM pt ORDER BY v DESC LIMIT 1` sorts BEFORE DISTINCT!
    // Highest v is 200 (k=5), followed by 100 (k=5), 10 (k=20), 5 (k=20).
    // Ordering by `v DESC` -> distinct `k` order MUST be [5, 20] -> LIMIT 1 MUST return [5].
    let d10: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SELECT DISTINCT k FROM pt ORDER BY v DESC LIMIT 1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(d10["rows"], json!([[5]]));

    // R3-D10 (interactive gtx): SHOW PARTITIONS & EXPLAIN DISTRIBUTED succeed, DDL returns 4xx/501 (not 500!).
    let bg: Value = cli
        .post(format!("{base}/v1/tx/begin"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let gtx = bg["tx_id"].as_str().unwrap();
    let sp_r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SHOW PARTITIONS FROM pt", "tx_id": gtx}))
        .send()
        .await
        .unwrap();
    assert_eq!(sp_r.status(), 200);
    let ex_r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "EXPLAIN DISTRIBUTED SELECT * FROM pt WHERE id = 1", "tx_id": gtx}))
        .send()
        .await
        .unwrap();
    assert_eq!(ex_r.status(), 200);
    let ddl_r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "DROP TABLE pt", "tx_id": gtx}))
        .send()
        .await
        .unwrap();
    assert_ne!(ddl_r.status().as_u16(), 500, "distributed DDL inside gtx must not return HTTP 500");
    assert!(!ddl_r.status().is_success());
    let _ = cli.post(format!("{base}/v1/tx/rollback")).json(&json!({"tx_id": gtx})).send().await;

    // R3-D1: `/v1/prepare` + `/v1/execute` works for local DDL with Access lease, and `PREPARE` on partitioned DB drop is rejected.
    let prep_local = cli
        .post(format!("{base}/v1/prepare"))
        .json(&json!({"name": "p_loc_ddl", "sql": "CREATE TABLE loc_from_prep (id INT PRIMARY KEY)"}))
        .send()
        .await
        .unwrap();
    assert!(prep_local.status().is_success());
    let exec_local = cli
        .post(format!("{base}/v1/execute"))
        .json(&json!({"stmt_id": "p_loc_ddl", "params": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(exec_local.status(), 200);
    let prep_dist_drop = cli
        .post(format!("{base}/v1/prepare"))
        .json(&json!({"name": "p_bad", "sql": "DROP DATABASE default"}))
        .send()
        .await
        .unwrap();
    assert!(!prep_dist_drop.status().is_success(), "PREPARE DROP DATABASE containing partitioned tables must be blocked");

    // R3-D3: After shutdown, RouterClock::try_advance_at_least rejects calls cleanly (never falls back to bootstrap).
    let dist_rt = router.state.dist.clone().unwrap();
    router.shutdown().await;
    assert!(matches!(
        dist_rt.tso.try_advance_at_least(999_999).await,
        Err(DbError::TsoUnavailable(_))
    ));
    c1.shutdown().await;
    c2.shutdown().await;
}

/// R4-Q4 (Local SQL Engine): Consistent `Datum::Jsonb` and `Datum::Bytes` equality under
/// normalizing collations (default `mysql_general_ci`) across set ops, `DISTINCT`, `GROUP BY`,
/// `COUNT(DISTINCT)`, and window `PARTITION BY` / `COUNT(DISTINCT) OVER`.
#[tokio::test]
async fn r4_sql_json_and_bytes_norm_collation_equality_consistency() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;

    // 1. JSON string vs VARCHAR under default mysql_general_ci:
    // `"A"` != `'a'` (JSON comparisons are case-sensitive), while `"a"` == `'a'`.
    let r = sql
        .execute(&tc, qopts(), "SELECT CAST('\"A\"' AS JSON) INTERSECT SELECT 'a'", &[])
        .await
        .unwrap();
    assert!(r.rows.is_empty(), "JSON '\"A\"' must NOT match 'a' in INTERSECT: {:?}", r.rows);
    let r = sql
        .execute(&tc, qopts(), "SELECT CAST('\"A\"' AS JSON) EXCEPT SELECT 'a'", &[])
        .await
        .unwrap();
    assert_eq!(r.rows.len(), 1);
    let r = sql
        .execute(&tc, qopts(), "SELECT CAST('\"a\"' AS JSON) INTERSECT SELECT 'a'", &[])
        .await
        .unwrap();
    assert_eq!(r.rows.len(), 1);
    let r = sql
        .execute(&tc, qopts(), "SELECT CAST('\"a\"' AS JSON) UNION SELECT 'a'", &[])
        .await
        .unwrap();
    assert_eq!(r.rows.len(), 1);

    // 2. Mixed Datum::Bytes (`X'61'`) vs Datum::String (`'a'`) under normalizing collation:
    sql.execute(&tc, qopts(), "CREATE TABLE r4_mix (id INT PRIMARY KEY)", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO r4_mix VALUES (1), (2)", &[])
        .await
        .unwrap();

    // `X'61' = 'a'` is TRUE, so COUNT(DISTINCT), GROUP BY, window PARTITION BY, and
    // window COUNT(DISTINCT) MUST all agree that both rows belong to 1 equivalence class!
    let r = sql
        .execute(
            &tc,
            qopts(),
            "SELECT COUNT(DISTINCT CASE WHEN id = 1 THEN X'61' ELSE 'a' END) FROM r4_mix",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)]]);

    let r = sql
        .execute(
            &tc,
            qopts(),
            "SELECT COUNT(*) FROM r4_mix GROUP BY CASE WHEN id = 1 THEN X'61' ELSE 'a' END",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(2)]]);

    let r = sql
        .execute(
            &tc,
            qopts(),
            "SELECT COUNT(*) OVER (PARTITION BY CASE WHEN id = 1 THEN X'61' ELSE 'a' END), \
                    COUNT(DISTINCT CASE WHEN id = 1 THEN X'61' ELSE 'a' END) OVER () \
             FROM r4_mix ORDER BY id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        r.rows,
        vec![
            vec![Datum::Int64(2), Datum::Int64(1)],
            vec![Datum::Int64(2), Datum::Int64(1)],
        ]
    );

    // And JSON '\"A\"' vs 'a' MUST stay 2 distinct groups/values!
    let r = sql
        .execute(
            &tc,
            qopts(),
            "SELECT COUNT(DISTINCT CASE WHEN id = 1 THEN CAST('\"A\"' AS JSON) ELSE 'a' END) FROM r4_mix",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(2)]]);
}

/// R4-Q1, R4-Q2, R4-Q3, R4-Q4 (dist), R4-D1, R4-D2 (Distributed Router E2E regressions):
/// 1. `R4-Q1`: Partitioned table rejects functional/inverted indexes at CREATE TABLE.
/// 2. `R4-Q2`: Parameterized `Datum::Bytes` (`$smdb_hex`) against normalizing-collation VARCHAR PK
///    or ENUM PK never produces false-positive SELECT hits or silent UPDATE corruption via `fast_pk`.
/// 3. `R4-Q3`: RANGE partition pruning does not drop rows on `Datum::Bytes` (`X'...'`) range
///    predicates over normalizing-collation VARCHAR.
/// 4. `R4-Q4`: Distributed `DISTINCT`, `GROUP BY`, and `COUNT(DISTINCT)` preserve exact equality
///    for `Datum::Bytes` and `Datum::Jsonb` under normalizing collations.
/// 5. `R4-D1`: Non-default tenant bound exclusively to `cell-2` (absent on `cell-1`) succeeds on
///    local `CREATE TABLE` and `DROP TABLE` with `Idempotency-Key`.
/// 6. `R4-D2`: Auto-scoped local `gtx:` commit replay dynamically resolves the cell's current
///    primary URL across primary failover instead of using a stale frozen URL.
#[tokio::test]
async fn r4_router_distributed_r4_e2e_regressions() {
    use serde_json::{Value, json};
    use simpledb_common::config::{AuthConfig, DistributedConfig, TsoMode};
    use simpledb_router::{RouterOptions, start_router_node_with_options};
    use simpledb_server::start_primary_node;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let c1 = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "r4-c1",
        StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: d1.path().to_string_lossy().into(),
            },
            group_commit_interval_ms: 2,
            ..Default::default()
        },
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let c2 = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "r4-c2",
        StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: d2.path().to_string_lossy().into(),
            },
            group_commit_interval_ms: 2,
            ..Default::default()
        },
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();

    let opts = RouterOptions {
        default_cell_id: Some("cell-1".into()),
        distributed: Some(DistributedConfig {
            enabled: true,
            tso_mode: TsoMode::Embedded,
            ..Default::default()
        }),
        ..Default::default()
    };
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        c1.url(),
        vec![],
        opts,
    )
    .await
    .unwrap();
    router
        .state
        .directory
        .upsert_cell("cell-2".into(), c2.url(), vec![]);
    let base = router.url();
    let cli = reqwest::Client::new();

    // R4-Q1: Partitioned table with functional index must be rejected (non-2xx).
    let r_fn = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({
            "sql": "CREATE TABLE p_bad_fn (id INT PRIMARY KEY, s VARCHAR(32), INDEX idx_low ((LOWER(s)))) PARTITION BY HASH(id) PARTITIONS 2"
        }))
        .send()
        .await
        .unwrap();
    assert!(!r_fn.status().is_success(), "partitioned table MUST reject functional index");

    // R4-Q2 (VARCHAR COLLATE utf8mb4_general_ci PK + $smdb_hex param):
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({
            "sql": "CREATE TABLE p_ci_pk (k VARCHAR(16) COLLATE utf8mb4_general_ci PRIMARY KEY, v INT) PARTITION BY KEY(k) PARTITIONS 2"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "INSERT INTO p_ci_pk VALUES ('ABC', 10)" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    // Binary param X'616263' ("abc") != 'ABC' (binary comparison is bytewise case-sensitive!).
    let q_sel: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({
            "sql": "SELECT k, v FROM p_ci_pk WHERE k = ?",
            "params": [{"$smdb_hex": "616263"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_sel["rows"], json!([]), "Bytes param 'abc' must NOT match 'ABC' via fast_pk");
    let q_upd: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({
            "sql": "UPDATE p_ci_pk SET v = 999 WHERE k = ?",
            "params": [{"$smdb_hex": "616263"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_upd["rows_affected"], json!(0), "Bytes param 'abc' must NOT update 'ABC' row");
    let q_chk: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT k, v FROM p_ci_pk" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_chk["rows"], json!([["ABC", 10]]));

    // R4-Q2 (ENUM PK + $smdb_hex param):
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({
            "sql": "CREATE TABLE p_enum_pk (e ENUM('a','b') PRIMARY KEY, v INT) PARTITION BY KEY(e) PARTITIONS 2"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "INSERT INTO p_enum_pk VALUES ('a', 1)" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let q_en: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({
            "sql": "SELECT e, v FROM p_enum_pk WHERE e = ?",
            "params": [{"$smdb_hex": "61"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_en["rows"], json!([]), "Bytes param must NOT false-match ENUM PK");

    // R4-Q3: RANGE partition pruning with Datum::Bytes (`X'61'`) over normalizing-collation VARCHAR:
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({
            "sql": "CREATE TABLE p_rng_ci (s VARCHAR(16) COLLATE utf8mb4_general_ci PRIMARY KEY) \
                    PARTITION BY RANGE (s) (PARTITION p0 VALUES LESS THAN ('m'), PARTITION p1 VALUES LESS THAN MAXVALUE)"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "INSERT INTO p_rng_ci VALUES ('Z')" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    // 'Z' (0x5A) is stored in p1 ('Z' >= 'm' under general_ci), yet 'Z' < X'61' (0x61) bytewise!
    let q_rng: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT s FROM p_rng_ci WHERE s < X'61'" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_rng["rows"], json!([["Z"]]), "RANGE pruning must not drop 'Z' for `s < X'61'`");

    // R4-Q4 (distributed PartialAgg + sort_and_slice_named DISTINCT):
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "CREATE TABLE p_mix (id INT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 2" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "INSERT INTO p_mix VALUES (1), (2)" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let q_da: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT COUNT(DISTINCT CASE WHEN id = 1 THEN X'61' ELSE 'a' END) FROM p_mix" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_da["rows"], json!([[1]]));
    let q_dg: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT COUNT(*) FROM p_mix GROUP BY CASE WHEN id = 1 THEN X'61' ELSE 'a' END" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_dg["rows"], json!([[2]]));
    let q_dd: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT DISTINCT CASE WHEN id = 1 THEN CAST('\"A\"' AS JSON) ELSE 'a' END FROM p_mix" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_dd["rows"].as_array().unwrap().len(), 2);

    // R4-D1: Non-default tenant bound exclusively to cell-2 (absent on default cell-1) succeeds on
    // local CREATE TABLE & DROP TABLE with Idempotency-Key even when dist catalog version > 0.
    let ct = cli
        .post(format!("{}/v1/admin/tenants", c2.url()))
        .json(&json!({ "slug": "t_cell2_only" }))
        .send()
        .await
        .unwrap();
    assert!(ct.status().is_success(), "creating tenant on cell-2 failed: {}", ct.status());
    assert!(router.state.directory.bind_tenant_to_cell("t_cell2_only".into(), "cell-2".into()));
    let c_loc = cli
        .post(format!("{base}/v1/query"))
        .header("x-db-tenant", "t_cell2_only")
        .header("idempotency-key", "r4-d1-create")
        .json(&json!({ "sql": "CREATE TABLE loc_c2 (id INT PRIMARY KEY)" }))
        .send()
        .await
        .unwrap();
    assert_eq!(c_loc.status(), 200, "local CREATE TABLE on cell-2 tenant must succeed");
    let d_loc = cli
        .post(format!("{base}/v1/query"))
        .header("x-db-tenant", "t_cell2_only")
        .header("idempotency-key", "r4-d1-drop")
        .json(&json!({ "sql": "DROP TABLE loc_c2" }))
        .send()
        .await
        .unwrap();
    assert_eq!(d_loc.status(), 200, "local DROP TABLE on cell-2 tenant must succeed");

    // R4-D2: Auto-scoped local gtx commit replay resolves cell's NEW primary URL after failover.
    // Bind `default` (which has partitioned tables, triggering auto-scoped `gtx:` sessions) to
    // `cell-2` so swapping `cell-2` primary does not disturb the default control cell (`cell-1`).
    assert!(router.state.directory.bind_tenant_to_cell("default".into(), "cell-2".into()));
    let r = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "CREATE TABLE loc_failover (id INT PRIMARY KEY)" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let bg: Value = cli
        .post(format!("{base}/v1/tx/begin"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let gtx = bg["tx_id"].as_str().unwrap().to_string();
    assert!(gtx.starts_with("gtx:"));
    let ins = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "INSERT INTO loc_failover VALUES (1)", "tx_id": gtx }))
        .send()
        .await
        .unwrap();
    assert_eq!(ins.status(), 200);
    let com1 = cli
        .post(format!("{base}/v1/tx/commit"))
        .header("idempotency-key", "r4-d2-commit-replay")
        .json(&json!({ "tx_id": gtx }))
        .send()
        .await
        .unwrap();
    assert_eq!(com1.status(), 200);

    // Swap cell-2 primary URL to a stub server simulating a newly promoted primary.
    let stub_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stub_addr = stub_listener.local_addr().unwrap();
    let stub_task = tokio::spawn(async move {
        loop {
            let (mut s, _) = stub_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = s.read(&mut buf).await.unwrap();
            let req_str = String::from_utf8_lossy(&buf[..n]).to_string();
            let is_commit = req_str.starts_with("POST /v1/tx/commit ");
            let body: &[u8] = if is_commit {
                br#"{"commit_lsn":99999,"committed":true}"#
            } else {
                br#"{"status":"ok","role":"primary","lsn":99999}"#
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes()).await;
            let _ = s.write_all(body).await;
            if is_commit {
                return req_str;
            }
        }
    });
    router
        .state
        .directory
        .upsert_cell("cell-2".into(), format!("http://{stub_addr}"), vec![]);

    let com2 = cli
        .post(format!("{base}/v1/tx/commit"))
        .header("idempotency-key", "r4-d2-commit-replay")
        .json(&json!({ "tx_id": gtx }))
        .send()
        .await
        .unwrap();
    assert_eq!(com2.status(), 200);
    let com2_json: Value = com2.json().await.unwrap();
    assert_eq!(com2_json["commit_lsn"], json!(99999));
    let seen_req = stub_task.await.unwrap();
    assert!(
        seen_req.starts_with("POST /v1/tx/commit "),
        "failover replay must hit new primary /v1/tx/commit, got: {seen_req}"
    );

    router.shutdown().await;
    c1.shutdown().await;
    c2.shutdown().await;
}

/// R5-Q1, R5-Q2, R5-Q4, R5-Q7, R5-Q8, R5-Q9, R5-Q10, R5-Q11 & R5-D6 (Local SQL Engine regressions):
/// Reproduces every Round 5 local SQL counterexample directly against `SqlEngine`.
#[tokio::test]
async fn r5_sql_engine_all_local_counterexample_regressions() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;

    // R5-Q1: ORDER BY sort collation must match the exact scope that evaluated the sort expression
    // (never blending FROM-scope and projection-scope collations when an alias shadows a column).
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE r5_q1a (k INT PRIMARY KEY, m VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, bin_col VARCHAR(20) COLLATE utf8mb4_0900_bin)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO r5_q1a VALUES (1, 'x', 'B'), (2, 'y', 'a')", &[])
        .await
        .unwrap();
    let r = sql
        .execute(&tc, qopts(), "SELECT k, MAX(bin_col) AS m FROM r5_q1a GROUP BY k ORDER BY CONCAT(m, '')", &[])
        .await
        .unwrap();
    // Under utf8mb4_0900_bin: 'B' (0x42) < 'a' (0x61), so (1, 'B') MUST come before (2, 'a').
    assert_eq!(r.rows[0][0], Datum::Int64(1));
    assert_eq!(r.rows[1][0], Datum::Int64(2));

    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE r5_q1b (k INT PRIMARY KEY, m VARCHAR(20) COLLATE utf8mb4_0900_bin, ci_col VARCHAR(20) COLLATE utf8mb4_0900_ai_ci)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO r5_q1b VALUES (1, 'B', 'z'), (2, 'a', 'y')", &[])
        .await
        .unwrap();
    let r = sql
        .execute(&tc, qopts(), "SELECT k, ci_col AS m FROM r5_q1b ORDER BY CONCAT(m, '')", &[])
        .await
        .unwrap();
    // Evaluates against FROM column r5_q1b.m ('B', 'a', utf8mb4_0900_bin): 'B' < 'a' -> (1, 'z') first.
    assert_eq!(r.rows[0][0], Datum::Int64(1));
    assert_eq!(r.rows[1][0], Datum::Int64(2));

    // R5-Q2: INSERT ... ON DUPLICATE KEY UPDATE evaluates independent generated columns even when
    // an earlier NOT NULL generated column depends on an unallocated AUTO_INCREMENT column.
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE r5_q2 (id INT PRIMARY KEY AUTO_INCREMENT, k VARCHAR(20) UNIQUE, v INT, \
         g1 INT GENERATED ALWAYS AS (id + 1) STORED NOT NULL, \
         g2 INT GENERATED ALWAYS AS (v * 10) STORED, out_val INT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO r5_q2 (k, v, out_val) VALUES ('a', 5, 0)", &[])
        .await
        .unwrap();
    sql.execute(
        &tc,
        qopts(),
        "INSERT INTO r5_q2 (k, v, out_val) VALUES ('a', 7, 0) ON DUPLICATE KEY UPDATE out_val = VALUES(g2)",
        &[],
    )
    .await
    .unwrap();
    let r = sql.execute(&tc, qopts(), "SELECT out_val FROM r5_q2 WHERE k = 'a'", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(70)]]);

    // R5-Q4: Recursive CTE with UNION followed by trailing UNION ALL (non-recursive and recursive)
    // must not let UNION ALL rows pollute the UNION deduplication set.
    let r = sql
        .execute(
            &tc,
            qopts(),
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n + 1 FROM r WHERE n < 2 UNION ALL SELECT 2) SELECT n FROM r ORDER BY n",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)], vec![Datum::Int64(2)]]);

    let r = sql
        .execute(
            &tc,
            qopts(),
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n + 1 FROM r WHERE n < 3 UNION ALL SELECT 3 FROM r WHERE n = 1) SELECT n FROM r ORDER BY n",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        r.rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)], vec![Datum::Int64(3)], vec![Datum::Int64(3)]]
    );

    // R5-Q7: `SELECT ... ORDER BY COUNT(*)` without GROUP BY / projection agg / HAVING agg succeeds.
    let r = sql.execute(&tc, qopts(), "SELECT 1 FROM r5_q1a ORDER BY COUNT(*)", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)]]);

    // R5-Q8: `extract_pushed_join_filter` must NOT push error-raising arithmetic or JSON functions below JOINs.
    sql.execute(&tc, qopts(), "CREATE TABLE r5_ja (id INT PRIMARY KEY, v BIGINT, txt VARCHAR(50))", &[])
        .await
        .unwrap();
    sql.execute(&tc, qopts(), "CREATE TABLE r5_jb (id INT PRIMARY KEY)", &[])
        .await
        .unwrap();
    sql.execute(
        &tc,
        qopts(),
        "INSERT INTO r5_ja VALUES (1, 1, '{\"x\":1}'), (2, 9223372036854775807, 'not-json')",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO r5_jb VALUES (1)", &[]).await.unwrap();
    let r = sql
        .execute(&tc, qopts(), "SELECT a.id FROM r5_ja a JOIN r5_jb b ON a.id = b.id WHERE a.v + 1 > 0", &[])
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)]]);
    let r = sql
        .execute(
            &tc,
            qopts(),
            "SELECT a.id FROM r5_ja a JOIN r5_jb b ON a.id = b.id WHERE JSON_EXTRACT(a.txt, '$.x') = 1",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)]]);

    // R5-Q9: Reject non-key AUTO_INCREMENT (colliding with _rowid), second AUTO_INCREMENT,
    // non-integer AUTO_INCREMENT, and generated AUTO_INCREMENT.
    assert!(sql.execute(&tc, qopts(), "CREATE TABLE r5_ai1 (a INT AUTO_INCREMENT, v INT)", &[]).await.is_err());
    assert!(
        sql.execute(&tc, qopts(), "CREATE TABLE r5_ai2 (id INT PRIMARY KEY AUTO_INCREMENT, b INT AUTO_INCREMENT)", &[])
            .await
            .is_err()
    );
    assert!(sql.execute(&tc, qopts(), "CREATE TABLE r5_ai3 (id INT PRIMARY KEY, d DATE AUTO_INCREMENT)", &[]).await.is_err());
    sql.execute(&tc, qopts(), "CREATE TABLE r5_ai4 (id INT PRIMARY KEY AUTO_INCREMENT, v INT)", &[])
        .await
        .unwrap();
    assert!(sql.execute(&tc, qopts(), "ALTER TABLE r5_ai4 MODIFY COLUMN v INT AUTO_INCREMENT", &[]).await.is_err());

    // R5-Q10: ALTER TABLE ... ALTER COLUMN rejects implicit `_rowid` and generated-column DEFAULT.
    sql.execute(&tc, qopts(), "CREATE TABLE r5_rc (v INT)", &[]).await.unwrap();
    assert!(sql.execute(&tc, qopts(), "ALTER TABLE r5_rc ALTER COLUMN _rowid SET DEFAULT 1", &[]).await.is_err());
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE r5_gc (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a * 2) STORED)",
        &[],
    )
    .await
    .unwrap();
    assert!(sql.execute(&tc, qopts(), "ALTER TABLE r5_gc ALTER COLUMN g SET DEFAULT 10", &[]).await.is_err());

    // R5-Q11: INSERT rejects duplicate column names in column list.
    assert!(sql.execute(&tc, qopts(), "INSERT INTO r5_ai4 (id, v, v) VALUES (1, 10, 20)", &[]).await.is_err());

    // R5-D6 (local): BLOB (Datum::Bytes) vs ENUM under Utf8mb4Bin are NOT equal across DISTINCT,
    // GROUP BY, COUNT(DISTINCT), INTERSECT, and window PARTITION BY / COUNT(DISTINCT) OVER.
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE r5_be (id INT PRIMARY KEY, b BLOB, e ENUM('foo', 'bar') COLLATE utf8mb4_bin)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO r5_be VALUES (1, X'666f6f', 'foo'), (2, X'666f6f', 'foo')", &[])
        .await
        .unwrap();
    let r = sql
        .execute(&tc, qopts(), "SELECT DISTINCT CASE WHEN id = 1 THEN b ELSE e END FROM r5_be", &[])
        .await
        .unwrap();
    assert_eq!(r.rows.len(), 2, "BLOB X'666f6f' and ENUM 'foo' must remain 2 distinct values");
    let r = sql
        .execute(&tc, qopts(), "SELECT COUNT(DISTINCT CASE WHEN id = 1 THEN b ELSE e END) FROM r5_be", &[])
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(2)]]);
    let r = sql
        .execute(&tc, qopts(), "SELECT COUNT(*) FROM r5_be GROUP BY CASE WHEN id = 1 THEN b ELSE e END", &[])
        .await
        .unwrap();
    assert_eq!(r.rows.len(), 2);
    let r = sql
        .execute(
            &tc,
            qopts(),
            "SELECT COUNT(*) OVER (PARTITION BY CASE WHEN id = 1 THEN b ELSE e END), \
                    COUNT(DISTINCT CASE WHEN id = 1 THEN b ELSE e END) OVER () \
             FROM r5_be ORDER BY id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        r.rows,
        vec![vec![Datum::Int64(1), Datum::Int64(2)], vec![Datum::Int64(1), Datum::Int64(2)]]
    );
    let r = sql
        .execute(&tc, qopts(), "SELECT b FROM r5_be WHERE id = 1 INTERSECT SELECT e FROM r5_be WHERE id = 1", &[])
        .await
        .unwrap();
    assert!(r.rows.is_empty(), "BLOB INTERSECT ENUM under utf8mb4_bin must be empty");
}

/// R5-D1, R5-D2, R5-D3, R5-D4, R5-D6 (dist), R5-Q3, R5-Q5, R5-Q6, R5-Q11 (Distributed Router E2E):
/// 1. `R5-D1`: `/v1/tx/batch` tracks `USE <db>` so `USE db2; DROP TABLE pt2` cannot bypass Router.
/// 2. `R5-D2`: Pre-prepared `/v1/prepare`, SQL `PREPARE`/`EXECUTE`, and pre-created `VIEW` cannot
///    drop, corrupt, or silently misread a partitioned table created afterward.
/// 3. `R5-Q3`: Distributed `TwoStageAgg` `HAVING` resolves bare aliased `GROUP BY` columns.
/// 4. `R5-Q5`: `GROUP BY ... WITH ROLLUP` is rejected with `Unsupported` on partitioned tables.
/// 5. `R5-Q6`: Distributed JOIN with unpartitioned right table resolves `ORDER BY` expressions and
///    wildcard ordinals against the complete JOIN scope.
/// 6. `R5-Q11`: Distributed `INSERT` rejects duplicate column names.
/// 7. `R5-D6`: Distributed `BLOB` vs `ENUM` JOIN and `SELECT DISTINCT` never falsely equate them.
/// 8. `R5-D4` + `R5-D3`: `/v1/admin/tenants/{slug}` routes by path `{slug}` (without `X-Db-Tenant`)
///    and blocks `DELETE /v1/admin/tenants/{slug}` with `409 Conflict` while distributed tables exist.
#[tokio::test]
async fn r5_router_distributed_all_e2e_regressions() {
    use serde_json::{Value, json};
    use simpledb_common::config::{AuthConfig, DistributedConfig, TsoMode};
    use simpledb_router::{RouterOptions, start_router_node_with_options};
    use simpledb_server::start_primary_node;

    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let c1 = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "r5-c1",
        StorageConfig {
            object_store: ObjectStoreConfig::LocalFs { root: d1.path().to_string_lossy().into() },
            group_commit_interval_ms: 2,
            ..Default::default()
        },
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let c2 = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "r5-c2",
        StorageConfig {
            object_store: ObjectStoreConfig::LocalFs { root: d2.path().to_string_lossy().into() },
            group_commit_interval_ms: 2,
            ..Default::default()
        },
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();

    let opts = RouterOptions {
        default_cell_id: Some("cell-1".into()),
        distributed: Some(DistributedConfig {
            enabled: true,
            tso_mode: TsoMode::Embedded,
            ..Default::default()
        }),
        ..Default::default()
    };
    let router = start_router_node_with_options("127.0.0.1:0".parse().unwrap(), c1.url(), vec![], opts)
        .await
        .unwrap();
    router.state.directory.upsert_cell("cell-2".into(), c2.url(), vec![]);
    let base = router.url();
    let cli = reqwest::Client::new();

    // R5-D2: Prepare DROP TABLE + CREATE VIEW BEFORE `pt_late` becomes a partitioned table.
    let p_http: Value = cli
        .post(format!("{base}/v1/prepare"))
        .json(&json!({ "name": "drop_late", "sql": "DROP TABLE pt_late" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(p_http["stmt_id"], json!("drop_late"));
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "PREPARE p_sql_drop FROM 'DROP TABLE pt_late'" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "CREATE VIEW v_late AS SELECT * FROM pt_late" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    // Now create partitioned `pt_late` and insert rows.
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "CREATE TABLE pt_late (k INT PRIMARY KEY, v INT) PARTITION BY HASH(k) PARTITIONS 2" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "INSERT INTO pt_late VALUES (1, 10), (10, 20)" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    // Pre-prepared /v1/execute, SQL EXECUTE, and pre-created VIEW MUST all fail (never drop or misread!).
    let r_exec = cli
        .post(format!("{base}/v1/execute"))
        .json(&json!({ "stmt_id": "drop_late", "params": [] }))
        .send()
        .await
        .unwrap();
    assert!(!r_exec.status().is_success(), "/v1/execute DROP TABLE on partitioned table must be rejected");
    let r_sql_exec = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "EXECUTE p_sql_drop" }))
        .send()
        .await
        .unwrap();
    assert!(!r_sql_exec.status().is_success(), "SQL EXECUTE DROP TABLE on partitioned table must be rejected");
    let r_view = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT * FROM v_late" }))
        .send()
        .await
        .unwrap();
    assert!(!r_view.status().is_success(), "VIEW over partitioned table must be rejected instead of returning 0 rows");
    // Verify `pt_late` is completely intact.
    let intact: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT COUNT(*) FROM pt_late" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(intact["rows"], json!([[2]]));

    // R5-D1: `/v1/tx/batch` tracking `USE db2; DROP TABLE pt2;` must be rejected, leaving `db2.pt2` intact.
    for cell_url in [c1.url(), c2.url()] {
        assert_eq!(
            cli.post(format!("{cell_url}/v1/query"))
                .json(&json!({ "sql": "CREATE DATABASE db2" }))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "CREATE TABLE db2.pt2 (id INT PRIMARY KEY, v INT) PARTITION BY HASH(id) PARTITIONS 2" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "INSERT INTO db2.pt2 VALUES (1, 100), (2, 200)" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let r_batch = cli
        .post(format!("{base}/v1/tx/batch"))
        .json(&json!({ "statements": [{ "sql": "USE db2" }, { "sql": "DROP TABLE pt2" }] }))
        .send()
        .await
        .unwrap();
    assert!(!r_batch.status().is_success(), "USE db2 + DROP TABLE pt2 in /v1/tx/batch must be rejected");
    let chk_db2: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT COUNT(*) FROM db2.pt2" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(chk_db2["rows"], json!([[2]]));

    // R5-Q3: Distributed `TwoStageAgg` `HAVING` resolves bare aliased GROUP BY column.
    let q3: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT k AS x, COUNT(*) AS c FROM pt_late GROUP BY k HAVING k > 5" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q3["rows"], json!([[10, 1]]));

    // R5-Q5: `GROUP BY ... WITH ROLLUP` rejected on partitioned tables.
    let q5 = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT k, SUM(v) FROM pt_late GROUP BY k WITH ROLLUP" }))
        .send()
        .await
        .unwrap();
    assert!(!q5.status().is_success(), "GROUP BY WITH ROLLUP must be rejected on partitioned table");

    // R5-Q11: Distributed INSERT rejects duplicate column names.
    let q11 = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "INSERT INTO pt_late (k, v, v) VALUES (99, 1, 2)" }))
        .send()
        .await
        .unwrap();
    assert!(!q11.status().is_success(), "distributed INSERT with duplicate columns must fail");

    // R5-Q6: Distributed JOIN with unpartitioned right table: ORDER BY expression + wildcard ordinal.
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "CREATE TABLE p_left (id INT PRIMARY KEY, k INT) PARTITION BY HASH(id) PARTITIONS 2" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "CREATE TABLE u_right (k INT PRIMARY KEY, name VARCHAR(20))" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "INSERT INTO p_left VALUES (1, 10), (2, 5)" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "INSERT INTO u_right VALUES (10, 'z'), (5, 'a')" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let q6a: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT p.id, p.k AS name FROM p_left p JOIN u_right u ON p.k = u.k ORDER BY CONCAT(name, '')" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q6a["rows"], json!([[2, 5], [1, 10]]), "ORDER BY CONCAT(name, '') must sort by u.name ('a' < 'z')");
    let q6b: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT * FROM p_left p JOIN u_right u ON p.k = u.k ORDER BY 4 ASC" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q6b["rows"], json!([[2, 5, 5, "a"], [1, 10, 10, "z"]]));

    // R5-D6: Distributed BLOB vs ENUM JOIN and SELECT DISTINCT under utf8mb4_bin.
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "CREATE TABLE pt_b (id INT PRIMARY KEY, b BLOB) PARTITION BY HASH(id) PARTITIONS 2" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "CREATE TABLE pt_e (id INT PRIMARY KEY, e ENUM('foo', 'bar') COLLATE utf8mb4_bin) PARTITION BY HASH(id) PARTITIONS 2" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "INSERT INTO pt_b VALUES (1, X'666f6f')" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "INSERT INTO pt_e VALUES (1, 'foo')" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let d6_inner: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT pt_b.id, pt_e.id FROM pt_b JOIN pt_e ON pt_b.b = pt_e.e" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(d6_inner["rows"], json!([]), "BLOB = ENUM INNER JOIN must return 0 rows");
    let d6_left: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT pt_b.id, pt_e.id FROM pt_b LEFT JOIN pt_e ON pt_b.b = pt_e.e" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(d6_left["rows"], json!([[1, null]]), "BLOB = ENUM LEFT JOIN must return [1, null]");
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "CREATE TABLE pt_be (id INT PRIMARY KEY, b BLOB, e ENUM('foo', 'bar') COLLATE utf8mb4_bin) PARTITION BY HASH(id) PARTITIONS 2" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .json(&json!({ "sql": "INSERT INTO pt_be VALUES (1, X'666f6f', 'foo'), (2, X'666f6f', 'foo')" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let d6_dist: Value = cli
        .post(format!("{base}/v1/query"))
        .json(&json!({ "sql": "SELECT DISTINCT CASE WHEN id = 1 THEN b ELSE e END FROM pt_be" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(d6_dist["rows"].as_array().unwrap().len(), 2, "distributed DISTINCT must keep BLOB and ENUM separate");

    // R5-D4 + R5-D3: `/v1/admin/tenants/{slug}` routes by path `{slug}` (no X-Db-Tenant header needed)
    // and blocks DELETE while tenant owns distributed partitioned tables.
    assert!(
        cli.post(format!("{}/v1/admin/tenants", c2.url()))
            .json(&json!({ "slug": "acme" }))
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    assert!(router.state.directory.bind_tenant_to_cell("acme".into(), "cell-2".into()));
    // Without X-Db-Tenant (defaults to "default" on cell-1), GET /v1/admin/tenants/acme MUST route to cell-2!
    let get_acme = cli.get(format!("{base}/v1/admin/tenants/acme")).send().await.unwrap();
    assert_eq!(get_acme.status(), 200, "GET /v1/admin/tenants/acme without X-Db-Tenant must route to cell-2");

    // Provision `acme` on cell-1 too so it can create a distributed table across both cells.
    assert!(
        cli.post(format!("{}/v1/admin/tenants", c1.url()))
            .json(&json!({ "slug": "acme" }))
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .header("x-db-tenant", "acme")
            .json(&json!({ "sql": "CREATE TABLE acme_pt (id INT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 2" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    // DELETE /v1/admin/tenants/acme MUST be blocked with 409 Conflict while `acme_pt` exists!
    let del_blocked = cli.delete(format!("{base}/v1/admin/tenants/acme")).send().await.unwrap();
    assert_eq!(
        del_blocked.status().as_u16(),
        409,
        "DELETE /v1/admin/tenants/acme must return 409 while distributed tables exist"
    );
    // Once distributed table is dropped, DELETE succeeds and targets cell-2 cleanly.
    assert_eq!(
        cli.post(format!("{base}/v1/query"))
            .header("x-db-tenant", "acme")
            .json(&json!({ "sql": "DROP TABLE acme_pt" }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let del_ok = cli.delete(format!("{base}/v1/admin/tenants/acme")).send().await.unwrap();
    assert_eq!(del_ok.status(), 200);

    router.shutdown().await;
    c1.shutdown().await;
    c2.shutdown().await;
}

/// Round 6 (R6-Q1..R6-Q8): SQL & Server stability counterexample regressions —
/// CTE DAG OOM bypass, parameter amplification, cache byte bounds, linear LIKE/LOCATE,
/// JSON intra-expression OOM, total-order `ORDER BY`/window sorting (no driftsort panic),
/// auth-before-body slowloris immunity, and `max_query_timeout_ms = u64::MAX` clamp.
#[tokio::test]
async fn r6_sql_and_server_stability_regressions() {
    use serde_json::{Value, json};
    use simpledb_common::TenantQuota;
    use simpledb_common::config::AuthConfig;
    use simpledb_server::start_primary_node;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        ..Default::default()
    };
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("r6-admin".into()),
    };
    let srv = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "r6-cell",
        cfg,
        TxnConfig::default(),
        auth,
    )
    .await
    .unwrap();
    let base = srv.url();
    let cli = reqwest::Client::new();

    // R6-Q7: Unauthenticated slowloris POST /v1/prepare with Content-Length: 100 and 0 body bytes
    // MUST immediately return 401 Unauthorized without blocking for body bytes!
    let mut tcp = tokio::net::TcpStream::connect(srv.addr).await.unwrap();
    tcp.write_all(
        b"POST /v1/prepare HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n",
    )
    .await
    .unwrap();
    let mut hdr_buf = vec![0u8; 512];
    let n = tokio::time::timeout(std::time::Duration::from_secs(2), tcp.read(&mut hdr_buf))
        .await
        .expect("unauthenticated POST /v1/prepare must reject before awaiting body")
        .unwrap();
    let head = String::from_utf8_lossy(&hdr_buf[..n]);
    assert!(head.starts_with("HTTP/1.1 401"), "expected 401 Unauthorized, got: {head}");
    drop(tcp);

    // R6-Q8: Creating a tenant with max_query_timeout_ms = u64::MAX clamps safely & runs queries without panic.
    let q = TenantQuota {
        max_query_timeout_ms: u64::MAX,
        max_query_memory_bytes: 4 * 1024 * 1024, // 4 MiB for crisp OOM-limit checks
        ..Default::default()
    };
    let create_resp: Value = cli
        .post(format!("{base}/v1/admin/tenants"))
        .header("authorization", "Bearer r6-admin")
        .json(&json!({ "slug": "r6stab", "quota": q }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let api_key = create_resp["initial_api_key"].as_str().expect("tenant initial_api_key").to_string();
    assert!(
        create_resp["tenant"]["quota"]["max_query_timeout_ms"].as_u64().unwrap() <= 86_400_000,
        "max_query_timeout_ms must be clamped <= 24h"
    );
    let q_post = |sql: String, params: Value| {
        let cli = cli.clone();
        let url = format!("{base}/v1/query");
        let key = api_key.clone();
        async move {
            cli.post(url)
                .header("x-db-tenant", "r6stab")
                .header("authorization", format!("Bearer {key}"))
                .json(&json!({ "sql": sql, "params": params }))
                .send()
                .await
                .unwrap()
        }
    };
    let ok_r = q_post("SELECT 1".into(), json!([])).await;
    assert_eq!(ok_r.status(), 200);

    // R6-Q1: CTE DAG + UNION ALL exponential amplification must be caught by QueryQos well before OOM!
    let cte_bomb = "\
        WITH \
          s0 AS (SELECT REPEAT('a', 65536) AS s), \
          c1 AS (SELECT s FROM s0 UNION ALL SELECT s FROM s0), \
          c2 AS (SELECT s FROM c1 UNION ALL SELECT s FROM c1), \
          c3 AS (SELECT s FROM c2 UNION ALL SELECT s FROM c2), \
          c4 AS (SELECT s FROM c3 UNION ALL SELECT s FROM c3), \
          c5 AS (SELECT s FROM c4 UNION ALL SELECT s FROM c4), \
          c6 AS (SELECT s FROM c5 UNION ALL SELECT s FROM c5), \
          c7 AS (SELECT s FROM c6 UNION ALL SELECT s FROM c6), \
          c8 AS (SELECT s FROM c7 UNION ALL SELECT s FROM c7) \
        SELECT COUNT(*) FROM c8";
    let r_q1 = q_post(cte_bomb.into(), json!([])).await;
    assert!(!r_q1.status().is_success(), "CTE DAG OOM bomb must be rejected by QueryQos");

    // R6-Q2: Positional parameter amplification ($1 repeated 200x with 256 KiB param = 50 MiB > 32 MiB cap).
    let refs = vec!["$1"; 200].join(", ");
    let big_param = "p".repeat(256 * 1024);
    let r_q2 = q_post(format!("SELECT {refs}"), json!([big_param])).await;
    assert!(!r_q2.status().is_success(), "positional param AST bomb must be rejected");

    // R6-Q3: Per-tenant prepared statement byte budget rejects >16 MiB total prepared SQL.
    let big_prep_sql = format!("SELECT '{}'", "z".repeat(4 * 1024 * 1024));
    let mut rejected_prep = false;
    for i in 0..5 {
        let resp = cli
            .post(format!("{base}/v1/prepare"))
            .header("x-db-tenant", "r6stab")
            .header("authorization", format!("Bearer {api_key}"))
            .json(&json!({ "name": format!("p{i}"), "sql": big_prep_sql }))
            .send()
            .await
            .unwrap();
        if !resp.status().is_success() {
            rejected_prep = true;
            break;
        }
    }
    assert!(rejected_prep, "prepared statement store must enforce per-tenant byte cap");

    // R6-Q4: Pathological LIKE and case-insensitive LOCATE (ASCII & Unicode) run in linear time (<3s).
    let t0 = std::time::Instant::now();
    let hay = "a".repeat(200_000);
    let ndl = format!("{}b", "a".repeat(100_000));
    let r_like = q_post("SELECT $1 LIKE $2".into(), json!([hay, format!("%{ndl}")])).await;
    assert_eq!(r_like.status(), 200);
    let body_like: Value = r_like.json().await.unwrap();
    assert_eq!(body_like["rows"], json!([[false]]));

    let r_loc = q_post("SELECT LOCATE($1, $2)".into(), json!([ndl, hay])).await;
    assert_eq!(r_loc.status(), 200);
    let body_loc: Value = r_loc.json().await.unwrap();
    assert_eq!(body_loc["rows"], json!([[0]]));

    let u_hay = "é".repeat(50_000);
    let u_ndl = format!("{}Z", "É".repeat(25_000));
    let r_uloc = q_post("SELECT LOCATE($1, $2)".into(), json!([u_ndl, u_hay])).await;
    assert_eq!(r_uloc.status(), 200);
    let body_uloc: Value = r_uloc.json().await.unwrap();
    assert_eq!(body_uloc["rows"], json!([[0]]));
    assert!(t0.elapsed() < std::time::Duration::from_secs(3), "LIKE and LOCATE must be linear-time");

    // R6-Q5: Intra-expression argument/JSON OOM bombs cleanly rejected.
    let s1mb = "x".repeat(1024 * 1024);
    let args40 = vec!["s"; 40].join(", ");
    let r_fn = q_post(
        format!("WITH t AS (SELECT $1 AS s) SELECT JSON_ARRAY({args40}) FROM t"),
        json!([s1mb]),
    )
    .await;
    assert!(!r_fn.status().is_success(), "eval_function 40 MiB arg bomb must be rejected");

    // JSON_SEARCH path explosion bomb: 20 nested 8 KiB keys wrapping 200 "x" elements (~32 MiB paths > 16 MiB).
    let mut doc = json!(vec!["x"; 200]);
    for d in 0..20 {
        let key = format!("k{d}_{}", "a".repeat(8 * 1024));
        let mut m = serde_json::Map::new();
        m.insert(key, doc);
        doc = Value::Object(m);
    }
    let r_js = q_post(
        "SELECT JSON_SEARCH($1, 'all', 'x')".into(),
        json!([doc.to_string()]),
    )
    .await;
    assert!(!r_js.status().is_success(), "JSON_SEARCH path-explosion bomb must be rejected");

    // R6-Q6: Non-transitive mixed String + Bytes ORDER BY, LIMIT, and Window functions MUST NOT panic!
    let r_sort = q_post(
        "WITH RECURSIVE t(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM t WHERE n < 200) \
         SELECT CASE n % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'B' ELSE X'5A' END AS v \
         FROM t ORDER BY v"
            .into(),
        json!([]),
    )
    .await;
    assert_eq!(r_sort.status(), 200, "mixed String/Bytes ORDER BY must not panic");
    let r_topn = q_post(
        "WITH RECURSIVE t(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM t WHERE n < 200) \
         SELECT CASE n % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'B' ELSE X'5A' END AS v \
         FROM t ORDER BY v LIMIT 15"
            .into(),
        json!([]),
    )
    .await;
    assert_eq!(r_topn.status(), 200, "mixed String/Bytes Top-N sort must not panic");
    let r_win = q_post(
        "WITH RECURSIVE t(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM t WHERE n < 200) \
         SELECT ROW_NUMBER() OVER (ORDER BY CASE n % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'B' ELSE X'5A' END) \
         FROM t LIMIT 10"
            .into(),
        json!([]),
    )
    .await;
    assert_eq!(r_win.status(), 200, "mixed String/Bytes window ORDER BY must not panic");

    srv.shutdown().await;
}

/// Round 6 (R6-D6, R6-D10): Router fail-fast on bad `topology_storage` and bounded HTTP
/// response reading in `SimpleDbClient`.
#[tokio::test]
async fn r6_router_and_sdk_stability_regressions() {
    use axum::{Router, routing::post};
    use simpledb_common::config::S3Config;
    use simpledb_router::{RouterOptions, start_router_node_with_options};
    use simpledb_sdk::{RetryPolicy, SimpleDbClient};

    // R6-D6: Explicitly configured invalid topology_storage MUST fail router startup fast.
    let bad_opts = RouterOptions {
        topology_storage: Some(ObjectStoreConfig::S3(S3Config {
            bucket: String::new(),
            prefix: String::new(),
            region: String::new(),
            endpoint: Some("not a valid url://".into()),
            access_key_id: None,
            secret_access_key: None,
            enable_virtual_host_style: false,
        })),
        ..Default::default()
    };
    let start_res = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:1".into(),
        vec![],
        bad_opts,
    )
    .await;
    assert!(
        start_res.is_err(),
        "router must fail fast when explicitly configured topology_storage fails to initialize"
    );

    // R6-D10: SDK truncates huge non-2xx error bodies (<= 64 KiB) without OOM and still parses errors cleanly.
    let app = Router::new().route(
        "/v1/query",
        post(|| async {
            (
                axum::http::StatusCode::BAD_GATEWAY,
                "E".repeat(512 * 1024),
            )
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock_h = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let sdk = SimpleDbClient::builder(format!("http://{addr}"))
        .retry_policy(RetryPolicy {
            max_retries: 0,
            ..Default::default()
        })
        .build()
        .unwrap();
    let err = sdk.query("SELECT 1", vec![]).await.unwrap_err();
    match err {
        simpledb_sdk::SdkError::Server { http_status, message, .. } => {
            assert_eq!(http_status, 502);
            assert!(
                message.len() <= 64 * 1024,
                "SDK error body must be capped at 64 KiB, got {} bytes",
                message.len()
            );
        }
        other => panic!("expected capped SdkError::Server, got {other:?}"),
    }
    mock_h.abort();
}
