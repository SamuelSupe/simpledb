//! End-to-end regression tests for disproved SQL, distributed planning, functional index,
//! trigger, script timeout, and cmp_sql total-preorder implicit invariants.
mod common;
use common::{make_sql_env, mk_col, mk_schema, qopts};
use std::cmp::Ordering;
use std::time::{Duration, Instant};
use simpledb_catalog::{GlobalCatalogCache, GlobalTableMeta, MemoryGlobalCatalog, PartitionSpec};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{Collation, DataType, Datum, DbError};
use simpledb_sql::dist_plan::{DistributedPlan, plan_distributed_sql, route_row};
/// INV-1.4 / BUG-105 Transitivity Counterexample:
/// Witness triple `(Jsonb(true), Int64(1), Jsonb(-5))` MUST satisfy strict total-preorder
/// transitivity under `Datum::cmp_sql`, never panic `slice::sort_by`, and agree between
/// `WHERE j > -5` and `ORDER BY j ASC`.
#[tokio::test]
async fn inv_cmp_sql_strict_total_preorder_and_json_order_by() {
    let a = Datum::Jsonb(Jsonb::from_serde_value(&serde_json::json!(true))); let b = Datum::Int64(1);
    let c = Datum::Jsonb(Jsonb::from_serde_value(&serde_json::json!(-5))); assert_eq!(a.cmp_sql(&b), Ordering::Equal); assert_eq!(c.cmp_sql(&b), Ordering::Less);
    assert_eq!(c.cmp_sql(&a), Ordering::Less, "cmp_sql must be transitive: Jsonb(-5) < Jsonb(true)"); assert_eq!(a.cmp_sql(&c), Ordering::Greater);
    // Sorting 60 interleaved elements of {Jsonb(true), Int64(1), Jsonb(-5)} must never panic.
    let mut mixed = Vec::new(); for _ in 0..20 { mixed.push(a.clone()); mixed.push(b.clone()); mixed.push(c.clone()); }
    mixed.sort_by(|x, y| x.cmp_sql(y)); assert_eq!(mixed[0], c);
    // SQL `WHERE j > -5` and `ORDER BY j ASC` must agree.
    let (_, _, _, _, sql, tc) = make_sql_env().await; sql.execute(&tc, qopts(), "CREATE TABLE j_tr (id INT PRIMARY KEY, j JSON)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO j_tr VALUES (1, 'true'), (2, '-5'), (3, '10')", &[]).await.unwrap(); let gt = sql
        .execute(&tc, qopts(), "SELECT id FROM j_tr WHERE j > -5 ORDER BY j ASC", &[]).await.unwrap();
    assert_eq!(gt.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(3)]]);
}
/// INV-PART-1 / V1: Multi-column partition pruning with ENUM column must hash `Datum::Enum`
/// identically to `route_row`, never pruning to the wrong shard.
#[tokio::test]
async fn inv_part1_multicolumn_enum_pruning_matches_routing() {
    let gstore = MemoryGlobalCatalog::new(); let gcache = GlobalCatalogCache::new(gstore);
    let spec = PartitionSpec::new_key(vec!["e".into(), "id".into()], 8, &["c1".into(), "c2".into(), "c3".into(), "c4".into()]).unwrap(); let schema = mk_schema(
        (1 << 31) | 1, "enum_part", vec![
            mk_col(1, "e", DataType::Enum(vec!["alpha".into(), "beta".into()]), Collation::Utf8mb4GeneralCi), mk_col(2, "id", DataType::Int, Collation::Utf8mb4Bin),
        ], vec!["e".into(), "id".into()], Some(spec.clone()),
    ); gcache.upsert_and_cache(GlobalTableMeta {
            tenant_slug: "default".into(), tenant_id: 1, db_name: "default".into(), db_id: 1,
            schema: schema.clone(), schema_version: 1, partition_epoch: 1, updated_at_ms: 0, state: Default::default(), index_states: Default::default(),
        }).await.unwrap();
    let row = vec![Datum::Enum(2, "beta".into()), Datum::Int64(42)]; let routed_pid = route_row(&schema, &spec, &row).unwrap();
    let plan = plan_distributed_sql("default", "default", "SELECT id FROM enum_part WHERE e = 'BETA' AND id = 42", &[], &gcache).unwrap().unwrap(); match plan {
        DistributedPlan::DistributedSelect { targets, .. } => {
            assert_eq!(targets.len(), 1);
            assert_eq!(targets[0].partition_id, routed_pid, "multi-col ENUM pruning picked pid {} != route_row pid {routed_pid}", targets[0].partition_id);
        }
        other => panic!("expected DistributedSelect, got {other:?}"),
    }
}
/// V10b, V10c, V12a, V12b:
/// - Unsupported aggregates in HAVING abort `TwoStageAgg`.
/// - `TwoStageAgg` finalizer supports duplicate projected group columns and GROUP BY expressions in HAVING.
/// - `compile_point` rejects invalid table qualifiers in UPDATE/SELECT.
/// - `route_insert_values` honors `DEFAULT` keyword on non-generated columns.
#[tokio::test]
async fn inv_v10_v12_dist_plan_having_point_qualifier_and_insert_default() {
    let gstore = MemoryGlobalCatalog::new(); let gcache = GlobalCatalogCache::new(gstore);
    let spec = PartitionSpec::new_key(vec!["id".into()], 4, &["c1".into(), "c2".into()]).unwrap();
    let mut col_v = mk_col(2, "v", DataType::Int, Collation::Utf8mb4Bin); col_v.default_expr_sql = Some("99".into());
    let schema = mk_schema((1 << 31) | 2, "items", vec![mk_col(1, "id", DataType::Int, Collation::Utf8mb4Bin), col_v], vec!["id".into()], Some(spec)); gcache
        .upsert_and_cache(GlobalTableMeta {
            tenant_slug: "default".into(), tenant_id: 1, db_name: "default".into(), db_id: 1,
            schema: schema.clone(), schema_version: 1, partition_epoch: 1, updated_at_ms: 0, state: Default::default(), index_states: Default::default(),
        }).await.unwrap();
    // V10b: HAVING with unsupported aggregate (JSON_ARRAYAGG, MIN(DISTINCT))
    // must NOT silently succeed as TwoStageAgg.
    for bad_having in [
        "SELECT id, COUNT(*) FROM items GROUP BY id HAVING JSON_ARRAYAGG(v) IS NOT NULL",
        "SELECT id, COUNT(*) FROM items GROUP BY id HAVING MIN(DISTINCT v) > 0",
    ] {
        let res = plan_distributed_sql("default", "default", bad_having, &[], &gcache);
        assert!(!matches!(res, Ok(Some(DistributedPlan::TwoStageAgg {.. }))), "unsupported HAVING `{bad_having}` must not succeed as TwoStageAgg: {res:?}");
    }
    // V10c: Duplicate projected group column + GROUP BY expression in HAVING work in finalize_partial_aggs.
    let plan = plan_distributed_sql("default", "default", "SELECT id, id, COUNT(*) FROM items GROUP BY id HAVING id > 5", &[], &gcache).unwrap()
    .unwrap(); let DistributedPlan::TwoStageAgg { partial_plan, .. } = plan else { panic!("expected TwoStageAgg"); };
    let batch = simpledb_sql::partial_agg::PartialAggBatch {
        groups: vec![
            (vec![Datum::Int64(3)], vec![simpledb_sql::partial_agg::PartialAggState::Count(1)]),
            (vec![Datum::Int64(10)], vec![simpledb_sql::partial_agg::PartialAggState::Count(2)]),
        ], rows_scanned: 3,
    }; let out = simpledb_sql::partial_agg::merge_for_schema(&partial_plan, vec![batch], 1, Some(&schema))
    .unwrap(); assert_eq!(out.rows, vec![vec![Datum::Int64(10), Datum::Int64(10), Datum::Int64(2)]]);
    // V10c (expression GROUP BY in HAVING): `SELECT id + 1, COUNT(*) ... GROUP BY id + 1 HAVING id + 1 > 5`
    let plan_expr = plan_distributed_sql("default", "default", "SELECT id + 1, COUNT(*) FROM items GROUP BY id + 1 HAVING id + 1 > 5", &[], &gcache).unwrap()
    .unwrap(); let DistributedPlan::TwoStageAgg { partial_plan: partial_expr,.. } = plan_expr
    else { panic!("expected TwoStageAgg for expression GROUP BY"); }; let batch_expr = simpledb_sql::partial_agg::PartialAggBatch {
        groups: vec![
            (vec![Datum::Int64(2)], vec![simpledb_sql::partial_agg::PartialAggState::Count(1)]),
            (vec![Datum::Int64(9)], vec![simpledb_sql::partial_agg::PartialAggState::Count(4)]),
        ], rows_scanned: 5,
    }; let out_expr = simpledb_sql::partial_agg::merge_for_schema(&partial_expr, vec![batch_expr], 1, Some(&schema))
    .unwrap(); assert_eq!(out_expr.rows, vec![vec![Datum::Int64(9), Datum::Int64(4)]]);
    // V12b: INSERT INTO items (id, v) VALUES (1, DEFAULT) populates default 99.
    let ins_plan = plan_distributed_sql("default", "default", "INSERT INTO items (id, v) VALUES (1, DEFAULT)", &[], &gcache).unwrap()
    .unwrap(); let DistributedPlan::DistributedInsert { per_partition_rows,.. } = ins_plan
    else { panic!("expected DistributedInsert"); }; assert_eq!(per_partition_rows.len(), 1);
    assert_eq!(per_partition_rows[0].1, vec![Datum::Int64(1), Datum::Int64(99)]);
}
/// V14: Triggers recompute generated columns after `SET NEW.col = ...`, reject unknown LHS
/// qualifiers (`SET bogus.a = 1`), and do not clobber `NEW`/`OLD` when shadowed by a table alias.
#[tokio::test]
async fn inv_v14_triggers_generated_cols_bad_lhs_and_alias_shadowing() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;
    sql.execute(&tc, qopts(), "CREATE TABLE src (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a * 2) STORED)", &[]).await
    .unwrap(); sql.execute(&tc, qopts(), "CREATE TABLE log_t (id INT PRIMARY KEY, v INT)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "CREATE TABLE ref_t (id INT PRIMARY KEY, v INT)", &[]).await
    .unwrap(); sql.execute(&tc, qopts(), "INSERT INTO ref_t VALUES (1, 777)", &[]).await.unwrap();
    // 1. Multi-statement BEFORE INSERT: SET NEW.a = 10 -> subsequent INSERT reads recomputed NEW.g (= 20).
    sql.execute(
        &tc, qopts(),
        "CREATE TRIGGER tr_gen BEFORE INSERT ON src FOR EACH ROW \
         BEGIN SET NEW.a = 10; INSERT INTO log_t VALUES (NEW.id, NEW.g); END",
        &[],
    ).await.unwrap(); sql.execute(&tc, qopts(), "INSERT INTO src (id, a) VALUES (1, 1)", &[]).await.unwrap();
    let log_rows = sql.execute(&tc, qopts(), "SELECT v FROM log_t WHERE id = 1", &[]).await.unwrap(); assert_eq!(log_rows.rows, vec![vec![Datum::Int64(20)]]);
    // 2. Shadowed `AS new` alias in trigger query reads table alias `new.v` (777), not trigger row.
    sql.execute(&tc, qopts(), "DROP TRIGGER tr_gen", &[]).await.unwrap(); sql.execute(
        &tc, qopts(),
        "CREATE TRIGGER tr_shadow AFTER INSERT ON src FOR EACH ROW \
         BEGIN INSERT INTO log_t SELECT 99, new.v FROM ref_t AS new WHERE new.id = 1; END",
        &[],
    ).await.unwrap(); sql.execute(&tc, qopts(), "INSERT INTO src (id, a) VALUES (2, 5)", &[]).await.unwrap();
    let shadow_rows = sql.execute(&tc, qopts(), "SELECT v FROM log_t WHERE id = 99", &[]).await.unwrap();
    assert_eq!(shadow_rows.rows, vec![vec![Datum::Int64(777)]]);
    // 3. Invalid 2-part qualifier in trigger SET (`SET bogus.a = 1`) must error.
    sql.execute(&tc, qopts(), "DROP TRIGGER tr_shadow", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "CREATE TRIGGER tr_bad BEFORE INSERT ON src FOR EACH ROW BEGIN SET bogus.a = 1; END", &[]).await.unwrap(); let err = sql
        .execute(&tc, qopts(), "INSERT INTO src (id, a) VALUES (3, 5)", &[]).await;
    assert!(matches!(err, Err(DbError::SemanticError(_))), "expected SemanticError for SET bogus.a, got {err:?}");
}
/// V15: Functional index canonicalization maps large finite Float64 (`2^100`) to `WideDecimal`,
/// matching `WideDecimal(2^100)` lookups identically.
#[tokio::test]
async fn inv_v15_functional_index_wide_float_matches_wide_decimal() {
    let (_, _, _, _, sql, tc) = make_sql_env().await; sql.execute(&tc, qopts(), "CREATE TABLE fi_big (id INT PRIMARY KEY, x DOUBLE, INDEX idx_x ((x + 0)))", &[])
    .await.unwrap(); let big_f = 2.0_f64.powi(100); let big_dec = Datum::Float64(big_f).as_big_decimal().unwrap().normalized();
    sql.execute(&tc, qopts(), "INSERT INTO fi_big VALUES (1, ?)", &[Datum::Float64(big_f)]).await.unwrap(); let res = sql
        .execute(&tc, qopts(), "SELECT id FROM fi_big WHERE (x + 0) = ?", &[Datum::WideDecimal(Box::new(big_dec))]).await.unwrap();
    assert_eq!(res.rows, vec![vec![Datum::Int64(1)]]);
}
/// V16: `SqlEngine::execute_script` propagates `opts.timeout_ms` to session acquisition.
#[tokio::test]
async fn inv_v16_script_propagates_timeout_ms_on_busy_session() {
    let (_, _, _, _, sql, tc) = make_sql_env().await; sql.execute(&tc, qopts(), "CREATE TABLE sc_t (id INT PRIMARY KEY)", &[]).await.unwrap();
    let sid = uuid::Uuid::new_v4(); let holder = {
        let sql = sql.clone(); let tc = tc.clone();
        tokio::spawn(async move { let mut o = qopts(); o.session_id = Some(sid); let _ = sql.execute(&tc, o, "SELECT SLEEP(0.4)", &[]).await; })
    }; tokio::time::sleep(Duration::from_millis(40)).await; let t0 = Instant::now(); let mut o = qopts();
    o.session_id = Some(sid); o.timeout_ms = Some(60); let err = sql.execute(&tc, o, "SELECT 1; SELECT 2", &[]).await; let elapsed = t0.elapsed();
    assert!(err.is_err(), "busy session script must time out under timeout_ms=60");
    assert!(elapsed < Duration::from_millis(300), "script ignored timeout_ms=60 and waited {:?}", elapsed); let _ = holder.await;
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
    let huge = "9".repeat(200_000); let t0 = Instant::now(); assert!(Datum::String(huge.clone()).cast_to(&DataType::BigInt).is_err());
    assert!(Datum::String(huge.clone()).cast_to(&DataType::Decimal { precision: 38, scale: 6 }).is_err());
    let param = Datum::try_from_json_param(&serde_json::json!({ "$smdb_decimal": huge }));
    // Rejected by bounded decimal parser (falls back to Jsonb object, never OOMs/stalls).
    assert!(matches!(param, Ok(Datum::Jsonb(_)) | Err(_))); assert!(t0.elapsed() < Duration::from_millis(200), "bounded BigDecimal parsing took {:?}", t0.elapsed());
    // Ensure extreme negative scientific exponent still casts cleanly to 0 without OOM.
    assert_eq!(Datum::String("-1e-1000000000".into()).cast_to(&DataType::UnsignedBigInt).unwrap(), Datum::UInt64(0));
    // Build nested JSONB arrays of exact depth `MAX_JSONB_DEPTH` containing an inline INT32 leaf `[...[1]...]`:
    // Root is depth 0; `MAX_JSONB_DEPTH` nested arrays puts the innermost array at depth `MAX_JSONB_DEPTH`,
    // so its inline INT32 child is at depth `MAX_JSONB_DEPTH + 1` (must be rejected!).
    fn build_nested_array(depth_containers: usize, with_inline_leaf: bool) -> Vec<u8> {
        let mut cur = if with_inline_leaf {
            // TAG_ARRAY(7), count=1, total=14, vdir entry: [TAG_INT32(3), 1i32 le]
            let mut v = Vec::with_capacity(14);
            v.push(7u8); // TAG_ARRAY
            v.extend_from_slice(&1u32.to_le_bytes()); v.extend_from_slice(&14u32.to_le_bytes());
            v.push(3u8); // TAG_INT32
            v.extend_from_slice(&1i32.to_le_bytes()); v
        } else {
            // Empty array: TAG_ARRAY(7), count=0, total=9
            let mut v = Vec::with_capacity(9); v.push(7u8); v.extend_from_slice(&0u32.to_le_bytes()); v.extend_from_slice(&9u32.to_le_bytes()); v
        }; for _ in 0..depth_containers {
            let tot = (14 + cur.len()) as u32; let mut wrap = Vec::with_capacity(tot as usize);
            wrap.push(7u8); // TAG_ARRAY
            wrap.extend_from_slice(&1u32.to_le_bytes()); wrap.extend_from_slice(&tot.to_le_bytes());
            wrap.push(7u8); // child tag TAG_ARRAY
            wrap.extend_from_slice(&14u32.to_le_bytes()); // child offset
            wrap.extend_from_slice(&cur); cur = wrap;
        }
        cur
    }
    // Empty array at depth MAX_JSONB_DEPTH is valid (matches Jsonb::try_from_serde_value).
    let ok_raw = build_nested_array(MAX_JSONB_DEPTH, false); assert!(Jsonb::from_bytes(bytes::Bytes::from(ok_raw)).is_ok());
    // Inline INT32 inside array at depth MAX_JSONB_DEPTH has child at depth MAX_JSONB_DEPTH+1 -> MUST FAIL!
    let bad_raw = build_nested_array(MAX_JSONB_DEPTH, true);
    assert!(Jsonb::from_bytes(bytes::Bytes::from(bad_raw)).is_err(), "Jsonb::from_bytes must reject inline leaf exceeding MAX_JSONB_DEPTH");
}
/// BUG-R2-04 (Parser) & BUG-R2-4 (Multi-statement DDL):
/// - Backtick-quoted and schema-qualified writer functions classify as Write (matching AST).
/// - Multi-statement scripts containing DDL classify as Ddl (so Router holds Access lease).
#[test]
fn r2_parser_classify_sql_writer_fn_and_multi_stmt_ddl() {
    use simpledb_sql::parser::{StatementKind, classify_sql};
    assert_eq!(classify_sql("SELECT `GET_LOCK`('k', 0)"), StatementKind::Write); assert_eq!(classify_sql("SELECT db.GET_LOCK('k', 0)"), StatementKind::Write);
    assert_eq!(classify_sql("SELECT db.`RELEASE_LOCK`('k')"), StatementKind::Write); assert_eq!(classify_sql("SELECT mysql.LAST_INSERT_ID()"), StatementKind::Write);
    assert_eq!(classify_sql("SELECT 1; CREATE TABLE t_ddl (id INT PRIMARY KEY)"), StatementKind::Ddl);
    assert_eq!(classify_sql("USE default; DROP TABLE IF EXISTS t_ddl"), StatementKind::Ddl);
}
/// BUG-R2-01 (Chained outer-join multi-table UPDATE lock_reval) &
/// BUG-R2-05 (Multi-table UPDATE ... JOIN two-phase PK/UNIQUE key swap).
#[tokio::test]
async fn r2_sql_multi_table_update_key_swap_and_chained_left_join() {
    let (_, txn, _, _, sql, tc) = make_sql_env().await; sql.execute(&tc, qopts(), "CREATE TABLE swap_t (id INT PRIMARY KEY, u INT UNIQUE, label VARCHAR(16))", &[])
    .await.unwrap(); sql.execute(&tc, qopts(), "CREATE TABLE swap_map (old_id INT PRIMARY KEY, new_id INT, new_u INT)", &[]).await
    .unwrap(); sql.execute(&tc, qopts(), "INSERT INTO swap_t VALUES (1, 10, 'one'), (2, 20, 'two')", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO swap_map VALUES (1, 2, 20), (2, 1, 10)", &[]).await.unwrap(); let upd = sql.execute(
            &tc, qopts(),
            "UPDATE swap_t JOIN swap_map ON swap_t.id = swap_map.old_id \
             SET swap_t.id = swap_map.new_id, swap_t.u = swap_map.new_u",
            &[],
        ).await.unwrap();
    assert_eq!(upd.rows_affected, 2); let rows = sql.execute(&tc, qopts(), "SELECT id, u, label FROM swap_t ORDER BY id", &[]).await.unwrap(); assert_eq!(
        rows.rows, vec![vec![Datum::Int64(1), Datum::Int64(10), Datum::String("two".into())], vec![Datum::Int64(2), Datum::Int64(20), Datum::String("one".into())]]
    );
    // 2. Chained LEFT JOIN multi-table UPDATE under concurrent deletion of BOTH t2 and t3
    //    must preserve the NULL-padded t1 row and update t1 (previously dropped or mis-deduped).
    sql.execute(&tc, qopts(), "CREATE TABLE j1 (id INT PRIMARY KEY, v INT)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "CREATE TABLE j2 (id INT PRIMARY KEY, j1_id INT)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "CREATE TABLE j3 (id INT PRIMARY KEY, j2_id INT)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO j1 VALUES (1, 0), (2, 0)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO j2 VALUES (10, 1), (20, 2)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO j3 VALUES (100, 10), (200, 20)", &[]).await.unwrap();
    // Hold a lock on j2(10) and delete j2(10) + j3(100) in tx1 while tx2 runs chained LEFT JOIN UPDATE
    // under READ COMMITTED so tx2's lock_reval sees BOTH j2(10) and j3(100) missing on row 1!
    let tx1 = txn.begin(&tc, simpledb_common::IsolationLevel::ReadCommitted, false).unwrap().0.tx_id;
    let mut o1 = qopts(); o1.tx_id = Some(tx1); sql.execute(&tc, o1.clone(), "DELETE FROM j2 WHERE id = 10", &[]).await.unwrap();
    sql.execute(&tc, o1.clone(), "DELETE FROM j3 WHERE id = 100", &[]).await.unwrap();
    let tx2 = txn.begin(&tc, simpledb_common::IsolationLevel::ReadCommitted, false).unwrap().0.tx_id;
    let sql2 = sql.clone(); let tc2 = tc.clone(); let h = tokio::spawn(async move {
        let mut o2 = qopts(); o2.tx_id = Some(tx2); sql2.execute(
            &tc2, o2,
            "UPDATE j1 LEFT JOIN j2 ON j1.id = j2.j1_id LEFT JOIN j3 ON j2.id = j3.j2_id \
             SET j1.v = COALESCE(j3.id, 999) WHERE j1.id = 1",
            &[],
        ).await
    }); tokio::time::sleep(Duration::from_millis(60)).await; txn.commit(tc.tenant_id, tx1, simpledb_common::Durability::Sync, None).await.unwrap();
    let upd2 = h.await.unwrap().unwrap(); txn.commit(tc.tenant_id, tx2, simpledb_common::Durability::Sync, None).await.unwrap();
    assert_eq!(upd2.rows_affected, 1); let check = sql.execute(&tc, qopts(), "SELECT v FROM j1 WHERE id = 1", &[]).await.unwrap();
    assert_eq!(check.rows, vec![vec![Datum::Int64(999)]], "chained LEFT JOIN revalidation must preserve NULL-padded j1 row when both j2 and j3 vanish");
}
/// BUG-R2-03 (SQL): `GROUP BY` + Window alias shadowing, qualified multi-table grouping keys,
/// and non-column grouping expressions.
#[tokio::test]
async fn r2_sql_group_by_window_alias_shadow_qualified_and_expr_key() {
    let (_, _, _, _, sql, tc) = make_sql_env().await; sql.execute(&tc, qopts(), "CREATE TABLE gw_t (id INT PRIMARY KEY, g INT, v INT)", &[]).await.unwrap();
    // Group g=10 has 1 row; group g=20 has 3 rows; group g=30 has 2 rows.
    // Ordering by base `g` gives (g=10 -> rn=1, g=20 -> rn=2, g=30 -> rn=3),
    // whereas ordering by shadowed `COUNT(*) AS g` would wrongly give (1, 2, 3) -> g=10, g=30, g=20!
    sql.execute(&tc, qopts(), "INSERT INTO gw_t VALUES (1, 10, 1), (2, 20, 1), (3, 20, 2), (4, 20, 3), (5, 30, 1), (6, 30, 2)", &[]).await.unwrap();
    // 1. Alias shadowing base GROUP BY column `g`:
    let r1 = sql.execute(
            &tc, qopts(),
            "SELECT COUNT(*) AS g, ROW_NUMBER() OVER (ORDER BY g ASC) AS rn \
             FROM gw_t GROUP BY g ORDER BY rn ASC",
            &[],
        ).await.unwrap();
    // Base g=10 (cnt=1, rn=1), base g=20 (cnt=3, rn=2), base g=30 (cnt=2, rn=3).
    assert_eq!(r1.rows, vec![vec![Datum::Int64(1), Datum::Int64(1)], vec![Datum::Int64(3), Datum::Int64(2)], vec![Datum::Int64(2), Datum::Int64(3)]]);
    // 2. Non-column GROUP BY expression (`g + 1`) referenced inside window ORDER BY:
    let r2 = sql.execute(
            &tc, qopts(),
            "SELECT g + 1 AS k, COUNT(*) AS c, ROW_NUMBER() OVER (ORDER BY g + 1 DESC) AS rn \
             FROM gw_t GROUP BY g + 1 ORDER BY rn ASC",
            &[],
        ).await.unwrap();
    assert_eq!(
        r2.rows, vec![
            vec![Datum::Int64(31), Datum::Int64(2), Datum::Int64(1)], vec![Datum::Int64(21), Datum::Int64(3), Datum::Int64(2)],
            vec![Datum::Int64(11), Datum::Int64(1), Datum::Int64(3)],
        ]
    );
    // 3. Multi-table qualified GROUP BY keys with same bare column name (`a.id` vs `b.id`):
    sql.execute(&tc, qopts(), "CREATE TABLE jw_a (id INT PRIMARY KEY, k INT)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "CREATE TABLE jw_b (id INT PRIMARY KEY, k INT)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO jw_a VALUES (1, 1), (2, 1)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO jw_b VALUES (10, 1), (20, 1)", &[]).await.unwrap(); let r3 = sql.execute(
            &tc, qopts(),
            "SELECT a.id, ROW_NUMBER() OVER (PARTITION BY a.id ORDER BY b.id DESC) AS rn \
             FROM jw_a a JOIN jw_b b ON a.k = b.k GROUP BY a.id, b.id ORDER BY a.id, rn",
            &[],
        ).await.unwrap();
    assert_eq!(r3.rows.len(), 4);
}
/// BUG-R2-06 (SQL): `information_schema` cannot be created via SQL and `FastReadTemplate`
/// never shadows virtual `information_schema` tables after `USE information_schema`.
#[tokio::test]
async fn r2_sql_information_schema_reserved_and_fast_read_safe() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;
    assert!(matches!(sql.execute(&tc, qopts(), "CREATE DATABASE information_schema", &[]).await, Err(DbError::Forbidden(_))));
    sql.execute(&tc, qopts(), "CREATE TABLE visible_t (id INT PRIMARY KEY)", &[]).await.unwrap();
    let mut is_opts = qopts(); is_opts.database = "information_schema".into();
    // Run twice to exercise any FastReadTemplate caching path.
    for _ in 0..2 {
        let out = sql.execute(&tc, is_opts.clone(), "SELECT TABLE_NAME FROM tables WHERE TABLE_NAME = 'visible_t'", &[]).await.unwrap();
        assert_eq!(out.rows, vec![vec![Datum::String("visible_t".into())]]);
    }
}
/// R3-Q1..Q7, Q9..Q10, Q12..Q14, Q16 (SQL Engine E2E regressions):
/// Reproduces every Round 3 SQL counterexample directly against `SqlEngine`.
#[tokio::test]
async fn r3_sql_engine_all_local_counterexample_regressions() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;
    // R3-Q1: `IFNULL((SELECT NULL), col)` must NOT collapse into 1-arg `IFNULL(col)`.
    sql.execute(&tc, qopts(), "CREATE TABLE q1 (id INT PRIMARY KEY, v INT)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO q1 VALUES (1, 42)", &[]).await.unwrap();
    let r = sql.execute(&tc, qopts(), "SELECT IFNULL((SELECT NULL), v), COALESCE((SELECT NULL), v) FROM q1", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(42), Datum::Int64(42)]]);
    // R3-Q2: Multi-table `UPDATE parent JOIN child` with ON UPDATE CASCADE must reload child row for post_upd.
    sql.execute(&tc, qopts(), "CREATE TABLE q2_p (id INT PRIMARY KEY, label VARCHAR(20))", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "CREATE TABLE q2_c (id INT PRIMARY KEY, pid INT, note VARCHAR(20), FOREIGN KEY (pid) REFERENCES q2_p(id) ON UPDATE CASCADE)", &[])
    .await.unwrap(); sql.execute(&tc, qopts(), "INSERT INTO q2_p VALUES (1, 'p1')", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO q2_c VALUES (10, 1, 'old')", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "UPDATE q2_p p JOIN q2_c c ON p.id = c.pid SET p.id = 2, c.note = 'new'", &[]).await
    .unwrap(); let r = sql.execute(&tc, qopts(), "SELECT id, pid, note FROM q2_c", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(10), Datum::Int64(2), Datum::String("new".into())]]);
    // R3-Q3 & R3-Q10: GROUP BY + ORDER BY aggregate alias shadowing & mixing group col + SELECT alias.
    sql.execute(&tc, qopts(), "CREATE TABLE q3 (id INT PRIMARY KEY, dept INT, val INT)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO q3 VALUES (1, 1, 100), (2, 1, -90), (3, 2, 50), (4, 2, 10)", &[]).await.unwrap();
    // dept 1: SUM(val)=10, first val=100; dept 2: SUM(val)=60, first val=50.
    // `ORDER BY SUM(val) + val ASC` must sort by 20 (dept 1) < 120 (dept 2), NOT 110 (dept 1) == 110 (dept 2)!
    let r = sql.execute(&tc, qopts(), "SELECT dept, SUM(val) AS val FROM q3 GROUP BY dept HAVING SUM(val) > 0 ORDER BY SUM(val) + val ASC", &[]).await.unwrap();
    assert_eq!(r.rows[0][0], Datum::Int64(1)); assert_eq!(r.rows[1][0], Datum::Int64(2));
    // Unprojected group column `dept` combined with SELECT alias `total`:
    let r = sql.execute(&tc, qopts(), "SELECT SUM(val) AS total FROM q3 GROUP BY dept ORDER BY dept + total DESC", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(60)], vec![Datum::Int64(10)]]);
    // R3-Q4: Recursive CTE mixed `UNION` + trailing `UNION ALL` preserves trailing duplicates.
    let r = sql.execute(
            &tc, qopts(),
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n + 1 FROM r WHERE n < 2 UNION ALL SELECT n + 1 FROM r WHERE n < 2) SELECT n FROM r ORDER BY n", &[],
        ).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)], vec![Datum::Int64(2)]]);
    // R3-Q5: `COUNT(DISTINCT a, b)` multi-arg & reject `COUNT(DISTINCT *)` / extra aggregate args.
    sql.execute(&tc, qopts(), "CREATE TABLE q5 (id INT PRIMARY KEY, a INT, b INT)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO q5 VALUES (1, 1, 10), (2, 1, 10), (3, 1, 20), (4, 1, NULL), (5, NULL, 10)", &[]).await.unwrap();
    let r = sql.execute(&tc, qopts(), "SELECT COUNT(DISTINCT a, b) FROM q5", &[]).await.unwrap(); assert_eq!(r.rows, vec![vec![Datum::Int64(2)]]);
    assert!(sql.execute(&tc, qopts(), "SELECT COUNT(DISTINCT *) FROM q5", &[]).await.is_err());
    assert!(sql.execute(&tc, qopts(), "SELECT SUM(a, b) FROM q5", &[]).await.is_err());
    // R3-Q6: `AND`/`OR` subquery short-circuiting prevents executing right-hand multi-row scalar subquery.
    let r = sql.execute(&tc, qopts(), "SELECT id FROM q1 WHERE 1 = 0 AND (SELECT 1 UNION ALL SELECT 2) = 1", &[]).await.unwrap();
    assert!(r.rows.is_empty()); let r = sql
        .execute(&tc, qopts(), "SELECT (v = 42 OR (SELECT 1 UNION ALL SELECT 2) = 1), (v = 0 AND (SELECT 1 UNION ALL SELECT 2) = 1) FROM q1", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Bool(true), Datum::Bool(false)]]);
    // R3-Q7 & R3-Q13: >100-digit WideDecimal `DIV` exactness and `ROUND(WideDecimal, +-80)`.
    let big_a = format!("{}9", "1".repeat(120)); let big_b = format!("{}0", "1".repeat(120));
    let r = sql.execute(&tc, qopts(), &format!("SELECT ({big_a} DIV {big_b}), ({big_b} DIV {big_a})"), &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1), Datum::Int64(0)]]); let frac80 = format!("1.{}6", "0".repeat(79)); let r = sql
        .execute(&tc, qopts(), &format!("SELECT ROUND({frac80}, 80), ROUND({big_a}, -130)"), &[]).await.unwrap();
    assert_eq!(r.rows[0][0].to_string_lossy().as_deref(), Some(frac80.as_str())); assert_eq!(r.rows[0][1].to_string_lossy().as_deref(), Some("0"));
    // R3-Q9: Functional index with escaped string literal round-trips cleanly.
    sql.execute(&tc, qopts(), "CREATE TABLE q9 (id INT PRIMARY KEY, s VARCHAR(32))", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "CREATE INDEX idx_q9 ON q9 ((CONCAT(s, 'a\\'b')))", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO q9 VALUES (1, 'hi')", &[]).await.unwrap(); let r = sql
        .execute(&tc, qopts(), "SELECT id FROM q9 WHERE CONCAT(s, 'a\\'b') = 'hia\\'b'", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)]]);
    // R3-Q12: View column list duplicate rejection and arity enforcement (direct & wildcard after ALTER).
    assert!(sql.execute(&tc, qopts(), "CREATE VIEW v_dup (a, a) AS SELECT 1, 2", &[]).await.is_err());
    assert!(sql.execute(&tc, qopts(), "CREATE VIEW v_bad (a) AS SELECT 1, 2", &[]).await.is_err());
    sql.execute(&tc, qopts(), "CREATE TABLE q12 (id INT PRIMARY KEY, x INT)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "CREATE VIEW v_wc (c1, c2) AS SELECT * FROM q12", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "ALTER TABLE q12 ADD COLUMN y INT", &[]).await.unwrap(); assert!(sql.execute(&tc, qopts(), "SELECT * FROM v_wc", &[]).await.is_err());
    // R3-Q14: `ALTER TABLE DROP COLUMN` rejects dropping the only visible column.
    sql.execute(&tc, qopts(), "CREATE TABLE q14 (a INT)", &[]).await.unwrap();
    assert!(sql.execute(&tc, qopts(), "ALTER TABLE q14 DROP COLUMN a", &[]).await.is_err());
    // R3-Q16: Tuple IN subquery, ambiguous CompoundIdentifier in JOIN ON, and CI LOCATE end boundary.
    let r = sql.execute(&tc, qopts(), "SELECT (1) IN (SELECT id FROM q1)", &[]).await.unwrap(); assert_eq!(r.rows, vec![vec![Datum::Bool(true)]]);
    assert!(sql.execute(&tc, qopts(), "SELECT * FROM (SELECT 1 AS id) a JOIN (SELECT 1 AS id) a ON a.id = 1", &[]).await.is_err()); let r = sql
        .execute(&tc, qopts(), "SELECT LOCATE('i', 'İ' COLLATE utf8mb4_0900_ai_ci)", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(0)]]);
}
/// R4-Q4 (Local SQL Engine): Consistent `Datum::Jsonb` and `Datum::Bytes` equality under
/// normalizing collations (default `mysql_general_ci`) across set ops, `DISTINCT`, `GROUP BY`,
/// `COUNT(DISTINCT)`, and window `PARTITION BY` / `COUNT(DISTINCT) OVER`.
#[tokio::test]
async fn r4_sql_json_and_bytes_norm_collation_equality_consistency() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;
    // 1. JSON string vs VARCHAR under default mysql_general_ci:
    // `"A"` != `'a'` (JSON comparisons are case-sensitive), while `"a"` == `'a'`.
    let r = sql.execute(&tc, qopts(), "SELECT CAST('\"A\"' AS JSON) INTERSECT SELECT 'a'", &[]).await.unwrap();
    assert!(r.rows.is_empty(), "JSON '\"A\"' must NOT match 'a' in INTERSECT: {:?}", r.rows); let r = sql
        .execute(&tc, qopts(), "SELECT CAST('\"A\"' AS JSON) EXCEPT SELECT 'a'", &[]).await.unwrap();
    assert_eq!(r.rows.len(), 1); let r = sql.execute(&tc, qopts(), "SELECT CAST('\"a\"' AS JSON) INTERSECT SELECT 'a'", &[]).await.unwrap();
    assert_eq!(r.rows.len(), 1); let r = sql.execute(&tc, qopts(), "SELECT CAST('\"a\"' AS JSON) UNION SELECT 'a'", &[]).await.unwrap(); assert_eq!(r.rows.len(), 1);
    // 2. Mixed Datum::Bytes (`X'61'`) vs Datum::String (`'a'`) under normalizing collation:
    sql.execute(&tc, qopts(), "CREATE TABLE r4_mix (id INT PRIMARY KEY)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO r4_mix VALUES (1), (2)", &[]).await.unwrap();
    // `X'61' = 'a'` is TRUE, so COUNT(DISTINCT), GROUP BY, window PARTITION BY, and
    // window COUNT(DISTINCT) MUST all agree that both rows belong to 1 equivalence class!
    let r = sql.execute(&tc, qopts(), "SELECT COUNT(DISTINCT CASE WHEN id = 1 THEN X'61' ELSE 'a' END) FROM r4_mix", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)]]);
    let r = sql.execute(&tc, qopts(), "SELECT COUNT(*) FROM r4_mix GROUP BY CASE WHEN id = 1 THEN X'61' ELSE 'a' END", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(2)]]); let r = sql.execute(
            &tc, qopts(),
            "SELECT COUNT(*) OVER (PARTITION BY CASE WHEN id = 1 THEN X'61' ELSE 'a' END), \
                    COUNT(DISTINCT CASE WHEN id = 1 THEN X'61' ELSE 'a' END) OVER () \
             FROM r4_mix ORDER BY id",
            &[],
        ).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(2), Datum::Int64(1)], vec![Datum::Int64(2), Datum::Int64(1)]]);
    // And JSON '\"A\"' vs 'a' MUST stay 2 distinct groups/values!
    let r = sql.execute(&tc, qopts(), "SELECT COUNT(DISTINCT CASE WHEN id = 1 THEN CAST('\"A\"' AS JSON) ELSE 'a' END) FROM r4_mix", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(2)]]);
}
/// R5-Q1, R5-Q2, R5-Q4, R5-Q7, R5-Q8, R5-Q9, R5-Q10, R5-Q11 & R5-D6 (Local SQL Engine regressions):
/// Reproduces every Round 5 local SQL counterexample directly against `SqlEngine`.
#[tokio::test]
async fn r5_sql_engine_all_local_counterexample_regressions() {
    let (_, _, _, _, sql, tc) = make_sql_env().await;
    // R5-Q1: ORDER BY sort collation must match the exact scope that evaluated the sort expression
    // (never blending FROM-scope and projection-scope collations when an alias shadows a column).
    sql.execute(&tc, qopts(), "CREATE TABLE r5_q1a (k INT PRIMARY KEY, m VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, bin_col VARCHAR(20) COLLATE utf8mb4_0900_bin)", &[])
    .await.unwrap(); sql.execute(&tc, qopts(), "INSERT INTO r5_q1a VALUES (1, 'x', 'B'), (2, 'y', 'a')", &[]).await.unwrap();
    let r = sql.execute(&tc, qopts(), "SELECT k, MAX(bin_col) AS m FROM r5_q1a GROUP BY k ORDER BY CONCAT(m, '')", &[]).await.unwrap();
    // Under utf8mb4_0900_bin: 'B' (0x42) < 'a' (0x61), so (1, 'B') MUST come before (2, 'a').
    assert_eq!(r.rows[0][0], Datum::Int64(1)); assert_eq!(r.rows[1][0], Datum::Int64(2));
    sql.execute(&tc, qopts(), "CREATE TABLE r5_q1b (k INT PRIMARY KEY, m VARCHAR(20) COLLATE utf8mb4_0900_bin, ci_col VARCHAR(20) COLLATE utf8mb4_0900_ai_ci)", &[])
    .await.unwrap(); sql.execute(&tc, qopts(), "INSERT INTO r5_q1b VALUES (1, 'B', 'z'), (2, 'a', 'y')", &[]).await.unwrap();
    let r = sql.execute(&tc, qopts(), "SELECT k, ci_col AS m FROM r5_q1b ORDER BY CONCAT(m, '')", &[]).await.unwrap();
    // Evaluates against FROM column r5_q1b.m ('B', 'a', utf8mb4_0900_bin): 'B' < 'a' -> (1, 'z') first.
    assert_eq!(r.rows[0][0], Datum::Int64(1)); assert_eq!(r.rows[1][0], Datum::Int64(2));
    // R5-Q2: INSERT ... ON DUPLICATE KEY UPDATE evaluates independent generated columns even when
    // an earlier NOT NULL generated column depends on an unallocated AUTO_INCREMENT column.
    sql.execute(
        &tc, qopts(),
        "CREATE TABLE r5_q2 (id INT PRIMARY KEY AUTO_INCREMENT, k VARCHAR(20) UNIQUE, v INT, \
         g1 INT GENERATED ALWAYS AS (id + 1) STORED NOT NULL, \
         g2 INT GENERATED ALWAYS AS (v * 10) STORED, out_val INT)",
        &[],
    ).await.unwrap(); sql.execute(&tc, qopts(), "INSERT INTO r5_q2 (k, v, out_val) VALUES ('a', 5, 0)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO r5_q2 (k, v, out_val) VALUES ('a', 7, 0) ON DUPLICATE KEY UPDATE out_val = VALUES(g2)", &[]).await
    .unwrap(); let r = sql.execute(&tc, qopts(), "SELECT out_val FROM r5_q2 WHERE k = 'a'", &[]).await.unwrap(); assert_eq!(r.rows, vec![vec![Datum::Int64(70)]]);
    // R5-Q4: Recursive CTE with UNION followed by trailing UNION ALL (non-recursive and recursive)
    // must not let UNION ALL rows pollute the UNION deduplication set.
    let r = sql.execute(&tc, qopts(), "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n + 1 FROM r WHERE n < 2 UNION ALL SELECT 2) SELECT n FROM r ORDER BY n", &[])
        .await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)], vec![Datum::Int64(2)]]); let r = sql.execute(
            &tc, qopts(),
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n + 1 FROM r WHERE n < 3 UNION ALL SELECT 3 FROM r WHERE n = 1) SELECT n FROM r ORDER BY n", &[],
        ).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)], vec![Datum::Int64(3)], vec![Datum::Int64(3)]]);
    // R5-Q7: `SELECT ... ORDER BY COUNT(*)` without GROUP BY / projection agg / HAVING agg succeeds.
    let r = sql.execute(&tc, qopts(), "SELECT 1 FROM r5_q1a ORDER BY COUNT(*)", &[]).await.unwrap(); assert_eq!(r.rows, vec![vec![Datum::Int64(1)]]);
    // R5-Q8: `extract_pushed_join_filter` must NOT push error-raising arithmetic or JSON functions below JOINs.
    sql.execute(&tc, qopts(), "CREATE TABLE r5_ja (id INT PRIMARY KEY, v BIGINT, txt VARCHAR(50))", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "CREATE TABLE r5_jb (id INT PRIMARY KEY)", &[]).await.unwrap();
    sql.execute(&tc, qopts(), "INSERT INTO r5_ja VALUES (1, 1, '{\"x\":1}'), (2, 9223372036854775807, 'not-json')", &[]).await
    .unwrap(); sql.execute(&tc, qopts(), "INSERT INTO r5_jb VALUES (1)", &[]).await.unwrap();
    let r = sql.execute(&tc, qopts(), "SELECT a.id FROM r5_ja a JOIN r5_jb b ON a.id = b.id WHERE a.v + 1 > 0", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)]]); let r = sql
        .execute(&tc, qopts(), "SELECT a.id FROM r5_ja a JOIN r5_jb b ON a.id = b.id WHERE JSON_EXTRACT(a.txt, '$.x') = 1", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)]]);
    // R5-Q9: Reject non-key AUTO_INCREMENT (colliding with _rowid), second AUTO_INCREMENT,
    // non-integer AUTO_INCREMENT, and generated AUTO_INCREMENT.
    assert!(sql.execute(&tc, qopts(), "CREATE TABLE r5_ai1 (a INT AUTO_INCREMENT, v INT)", &[]).await.is_err());
    assert!(sql.execute(&tc, qopts(), "CREATE TABLE r5_ai2 (id INT PRIMARY KEY AUTO_INCREMENT, b INT AUTO_INCREMENT)", &[]).await.is_err());
    assert!(sql.execute(&tc, qopts(), "CREATE TABLE r5_ai3 (id INT PRIMARY KEY, d DATE AUTO_INCREMENT)", &[]).await.is_err());
    sql.execute(&tc, qopts(), "CREATE TABLE r5_ai4 (id INT PRIMARY KEY AUTO_INCREMENT, v INT)", &[]).await.unwrap();
    assert!(sql.execute(&tc, qopts(), "ALTER TABLE r5_ai4 MODIFY COLUMN v INT AUTO_INCREMENT", &[]).await.is_err());
    // R5-Q10: ALTER TABLE ... ALTER COLUMN rejects implicit `_rowid` and generated-column DEFAULT.
    sql.execute(&tc, qopts(), "CREATE TABLE r5_rc (v INT)", &[]).await.unwrap();
    assert!(sql.execute(&tc, qopts(), "ALTER TABLE r5_rc ALTER COLUMN _rowid SET DEFAULT 1", &[]).await.is_err());
    sql.execute(&tc, qopts(), "CREATE TABLE r5_gc (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a * 2) STORED)", &[]).await
    .unwrap(); assert!(sql.execute(&tc, qopts(), "ALTER TABLE r5_gc ALTER COLUMN g SET DEFAULT 10", &[]).await.is_err());
    // R5-Q11: INSERT rejects duplicate column names in column list.
    assert!(sql.execute(&tc, qopts(), "INSERT INTO r5_ai4 (id, v, v) VALUES (1, 10, 20)", &[]).await.is_err());
    // R5-D6 (local): BLOB (Datum::Bytes) vs ENUM under Utf8mb4Bin are NOT equal across DISTINCT,
    // GROUP BY, COUNT(DISTINCT), INTERSECT, and window PARTITION BY / COUNT(DISTINCT) OVER.
    sql.execute(&tc, qopts(), "CREATE TABLE r5_be (id INT PRIMARY KEY, b BLOB, e ENUM('foo', 'bar') COLLATE utf8mb4_bin)", &[]).await
    .unwrap(); sql.execute(&tc, qopts(), "INSERT INTO r5_be VALUES (1, X'666f6f', 'foo'), (2, X'666f6f', 'foo')", &[]).await.unwrap();
    let r = sql.execute(&tc, qopts(), "SELECT DISTINCT CASE WHEN id = 1 THEN b ELSE e END FROM r5_be", &[]).await.unwrap();
    assert_eq!(r.rows.len(), 2, "BLOB X'666f6f' and ENUM 'foo' must remain 2 distinct values"); let r = sql
        .execute(&tc, qopts(), "SELECT COUNT(DISTINCT CASE WHEN id = 1 THEN b ELSE e END) FROM r5_be", &[]).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(2)]]); let r = sql
        .execute(&tc, qopts(), "SELECT COUNT(*) FROM r5_be GROUP BY CASE WHEN id = 1 THEN b ELSE e END", &[]).await.unwrap();
    assert_eq!(r.rows.len(), 2); let r = sql.execute(
            &tc, qopts(),
            "SELECT COUNT(*) OVER (PARTITION BY CASE WHEN id = 1 THEN b ELSE e END), \
                    COUNT(DISTINCT CASE WHEN id = 1 THEN b ELSE e END) OVER () \
             FROM r5_be ORDER BY id",
            &[],
        ).await.unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1), Datum::Int64(2)], vec![Datum::Int64(1), Datum::Int64(2)]]); let r = sql
        .execute(&tc, qopts(), "SELECT b FROM r5_be WHERE id = 1 INTERSECT SELECT e FROM r5_be WHERE id = 1", &[]).await.unwrap();
    assert!(r.rows.is_empty(), "BLOB INTERSECT ENUM under utf8mb4_bin must be empty");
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
    let dir = tempfile::tempdir().unwrap(); let cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: dir.path().to_string_lossy().into() }, group_commit_interval_ms: 2,..Default::default()
    }; let auth = AuthConfig { auth_enabled: true, admin_token: Some("r6-admin".into()) };
    let srv = start_primary_node("127.0.0.1:0".parse().unwrap(), "r6-cell", cfg, TxnConfig::default(), auth).await.unwrap(); let base = srv.url();
    let cli = reqwest::Client::new();
    // R6-Q7: Unauthenticated slowloris POST /v1/prepare with Content-Length: 100 and 0 body bytes
    // MUST immediately return 401 Unauthorized without blocking for body bytes!
    let mut tcp = tokio::net::TcpStream::connect(srv.addr).await.unwrap();
    tcp.write_all(b"POST /v1/prepare HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n").await
    .unwrap(); let mut hdr_buf = vec![0u8; 512]; let n = tokio::time::timeout(std::time::Duration::from_secs(2), tcp.read(&mut hdr_buf)).await
        .expect("unauthenticated POST /v1/prepare must reject before awaiting body").unwrap();
    let head = String::from_utf8_lossy(&hdr_buf[..n]); assert!(head.starts_with("HTTP/1.1 401"), "expected 401 Unauthorized, got: {head}"); drop(tcp);
    // R6-Q8: Creating a tenant with max_query_timeout_ms = u64::MAX clamps safely & runs queries without panic.
    let q = TenantQuota {
        max_query_timeout_ms: u64::MAX,
        max_query_memory_bytes: 4 * 1024 * 1024, // 4 MiB for crisp OOM-limit checks
        ..Default::default()
    }; let create_resp: Value = cli.post(format!("{base}/v1/admin/tenants")).header("authorization", "Bearer r6-admin")
        .json(&json!({ "slug": "r6stab", "quota": q })).send().await.unwrap().json().await.unwrap();
    let api_key = create_resp["initial_api_key"].as_str().expect("tenant initial_api_key").to_string();
    assert!(create_resp["tenant"]["quota"]["max_query_timeout_ms"].as_u64().unwrap() <= 86_400_000, "max_query_timeout_ms must be clamped <= 24h");
    let q_post = |sql: String, params: Value| {
        let cli = cli.clone(); let url = format!("{base}/v1/query"); let key = api_key.clone(); async move {
            cli.post(url).header("x-db-tenant", "r6stab").header("authorization", format!("Bearer {key}")).json(&json!({ "sql": sql, "params": params }))
                .send().await.unwrap()
        }
    }; let ok_r = q_post("SELECT 1".into(), json!([])).await; assert_eq!(ok_r.status(), 200);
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
    let r_q1 = q_post(cte_bomb.into(), json!([])).await; assert!(!r_q1.status().is_success(), "CTE DAG OOM bomb must be rejected by QueryQos");
    // R6-Q2: Positional parameter amplification ($1 repeated 200x with 256 KiB param = 50 MiB > 32 MiB cap).
    let refs = vec!["$1"; 200].join(", "); let big_param = "p".repeat(256 * 1024);
    let r_q2 = q_post(format!("SELECT {refs}"), json!([big_param])).await; assert!(!r_q2.status().is_success(), "positional param AST bomb must be rejected");
    // R6-Q3: Per-tenant prepared statement byte budget rejects >16 MiB total prepared SQL.
    let big_prep_sql = format!("SELECT '{}'", "z".repeat(4 * 1024 * 1024)); let mut rejected_prep = false; for i in 0..5 {
        let resp = cli.post(format!("{base}/v1/prepare")).header("x-db-tenant", "r6stab").header("authorization", format!("Bearer {api_key}"))
            .json(&json!({ "name": format!("p{i}"), "sql": big_prep_sql })).send().await.unwrap();
        if !resp.status().is_success() { rejected_prep = true; break; }
    }
    assert!(rejected_prep, "prepared statement store must enforce per-tenant byte cap");
    // R6-Q4: Pathological LIKE and case-insensitive LOCATE (ASCII & Unicode) run in linear time (<3s).
    let t0 = std::time::Instant::now(); let hay = "a".repeat(200_000);
    let ndl = format!("{}b", "a".repeat(100_000)); let r_like = q_post("SELECT $1 LIKE $2".into(), json!([hay, format!("%{ndl}")])).await;
    assert_eq!(r_like.status(), 200); let body_like: Value = r_like.json().await.unwrap(); assert_eq!(body_like["rows"], json!([[false]]));
    let r_loc = q_post("SELECT LOCATE($1, $2)".into(), json!([ndl, hay])).await; assert_eq!(r_loc.status(), 200);
    let body_loc: Value = r_loc.json().await.unwrap(); assert_eq!(body_loc["rows"], json!([[0]]));
    let u_hay = "é".repeat(50_000); let u_ndl = format!("{}Z", "É".repeat(25_000));
    let r_uloc = q_post("SELECT LOCATE($1, $2)".into(), json!([u_ndl, u_hay])).await; assert_eq!(r_uloc.status(), 200);
    let body_uloc: Value = r_uloc.json().await.unwrap(); assert_eq!(body_uloc["rows"], json!([[0]]));
    assert!(t0.elapsed() < std::time::Duration::from_secs(3), "LIKE and LOCATE must be linear-time");
    // R6-Q5: Intra-expression argument/JSON OOM bombs cleanly rejected.
    let s1mb = "x".repeat(1024 * 1024); let args40 = vec!["s"; 40].join(", ");
    let r_fn = q_post(format!("WITH t AS (SELECT $1 AS s) SELECT JSON_ARRAY({args40}) FROM t"), json!([s1mb])).await;
    assert!(!r_fn.status().is_success(), "eval_function 40 MiB arg bomb must be rejected");
    // JSON_SEARCH path explosion bomb: 20 nested 8 KiB keys wrapping 200 "x" elements (~32 MiB paths > 16 MiB).
    let mut doc = json!(vec!["x"; 200]);
    for d in 0..20 { let key = format!("k{d}_{}", "a".repeat(8 * 1024)); let mut m = serde_json::Map::new(); m.insert(key, doc); doc = Value::Object(m); }
    let r_js = q_post("SELECT JSON_SEARCH($1, 'all', 'x')".into(), json!([doc.to_string()])).await;
    assert!(!r_js.status().is_success(), "JSON_SEARCH path-explosion bomb must be rejected");
    // R6-Q6: Non-transitive mixed String + Bytes ORDER BY, LIMIT, and Window functions MUST NOT panic!
    let r_sort = q_post(
        "WITH RECURSIVE t(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM t WHERE n < 200) \
         SELECT CASE n % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'B' ELSE X'5A' END AS v \
         FROM t ORDER BY v"
            .into(),
        json!([]),
    ).await; assert_eq!(r_sort.status(), 200, "mixed String/Bytes ORDER BY must not panic"); let r_topn = q_post(
        "WITH RECURSIVE t(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM t WHERE n < 200) \
         SELECT CASE n % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'B' ELSE X'5A' END AS v \
         FROM t ORDER BY v LIMIT 15"
            .into(),
        json!([]),
    ).await; assert_eq!(r_topn.status(), 200, "mixed String/Bytes Top-N sort must not panic"); let r_win = q_post(
        "WITH RECURSIVE t(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM t WHERE n < 200) \
         SELECT ROW_NUMBER() OVER (ORDER BY CASE n % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'B' ELSE X'5A' END) \
         FROM t LIMIT 10"
            .into(),
        json!([]),
    ).await; assert_eq!(r_win.status(), 200, "mixed String/Bytes window ORDER BY must not panic"); srv.shutdown().await;
}
/// Round 6 (R6-D10): Bounded HTTP response reading in `SimpleDbClient`.
#[tokio::test]
async fn r6_sdk_stability_regressions() {
    use axum::{Router, routing::post};
    use simpledb_sdk::{RetryPolicy, SimpleDbClient};
    // R6-D10: SDK truncates huge non-2xx error bodies (<= 64 KiB) without OOM and still parses errors cleanly.
    let app = Router::new().route("/v1/query", post(|| async { (axum::http::StatusCode::BAD_GATEWAY, "E".repeat(512 * 1024)) }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(); let addr = listener.local_addr().unwrap();
    let mock_h = tokio::spawn(async move { let _ = axum::serve(listener, app).await; }); let sdk = SimpleDbClient::builder(format!("http://{addr}"))
        .retry_policy(RetryPolicy { max_retries: 0,..Default::default() }).build().unwrap();
    let err = sdk.query("SELECT 1", vec![]).await.unwrap_err(); match err {
        simpledb_sdk::SdkError::Server { http_status, message, .. } => {
            assert_eq!(http_status, 502); assert!(message.len() <= 64 * 1024, "SDK error body must be capped at 64 KiB, got {} bytes", message.len());
        }
        other => panic!("expected capped SdkError::Server, got {other:?}"),
    }
    mock_h.abort();
}
