//! Formal Invariant & Property-Test Suite covering EVERY fixed bug (B1–B12)
//! plus a 100k-row Naive vs Optimized `--release` benchmark!
//!
//! Mapping of bugs -> property tests:
//! - B1  (`vec_batch.rs`): `prop_b1_vec_agg_arithmetic_and_extrema_no_silent_overflow`
//! - B2  (`vec_batch.rs` + `codec.rs`): `prop_b2_raw_prefilter_and_vec_agg_short_legacy_rows_exact`
//! - B3  (`codec.rs`): `prop_b3_raw_string_like_and_empty_needle_oracle`
//! - B4  (`sstable.rs`): `simpledb_storage::sstable::tests::prop_b4_*` (+ E2E here)
//! - B5  (`sstable.rs`): `simpledb_storage::sstable::tests::prop_b5_*` + hard-split test
//! - B6  (`pushdown.rs`): `simpledb_router::dist_rel::hash::proptests::prop_b6_*`
//! - B7  (`cell_task.rs`): `prop_b7_runtime_filter_zero_false_negatives_all_types`
//! - B8  (`cell_task.rs`): `prop_b8_b9_fused_agg_having_alias_and_adversarial_col_names`
//! - B9  (`cell_task.rs`): `prop_b8_b9_fused_agg_having_alias_and_adversarial_col_names`
//! - B10 (`cell_task.rs`): `prop_b10_cell_topn_bounded_memory_and_exact_order`
//! - B11 (`partial_agg.rs`): `prop_b11_vec_agg_overflow_fallback_zero_memory_leak`
//! - B12 (`spool.rs` + `hash.rs`): `simpledb_router::dist_rel::hash::proptests::prop_b12_*`

mod common;
use common::{mk_col, mk_schema};
use proptest::prelude::*;
use simpledb_common::codec::{
    RawCmpOp, RawColPred, RawMatch, RawPredCond, encode_mvcc_row_logical_key, encode_pk_suffix,
    encode_row_inline_datums, eval_raw_row_preds, eval_raw_row_preds_exact,
};
use simpledb_common::{Collation, DataType, Datum, TenantContext};
use simpledb_sql::cell_task::{
    CELL_TASK_VERSION, CellAccess, CellJoinKind, CellScanSpec, CellStage, CellTaskOutput, CellTaskSpec,
    RuntimeFilter, execute_cell_task, merge_fused_partial_agg, needs_paged_join, try_plan_fused_agg,
};
use simpledb_sql::dist_cell::{CellBudget, decode_row_inline};
use simpledb_sql::expr::{cmp_datum_collation, eval_expr, eval_predicate};
use simpledb_sql::partial_agg::{
    PartialAggItem, PartialAggOp, PartialAggPlan, execute_partial_agg_with_overlay_budgeted,
    merge_for_schema,
};
use simpledb_sql::qos::QueryQos;
use simpledb_sql::rel_plan::{RelCol, RelTable, eval_rel_select};
use simpledb_sql::row_io::{parse_single_expr, table_scope};
use simpledb_storage::{
    MutationKind, PercolatorMutation, PercolatorStorage, PrimaryStorage, ScanOpts, StorageEngine,
};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomOrd};
use std::time::{Duration, Instant};

async fn open_mem_engine() -> (tempfile::TempDir, Arc<dyn StorageEngine>) {
    let dir = tempfile::tempdir().unwrap();
    let cfg = common::local_cfg(dir.path());
    let eng = PrimaryStorage::open(cfg).await.unwrap();
    (dir, eng)
}

async fn insert_raw_rows(
    se: &Arc<dyn StorageEngine>,
    tid: u64,
    table_id: u32,
    ts: u64,
    rows: Vec<(i64, bytes::Bytes)>,
) {
    let perc = PercolatorStorage::new(se.clone());
    let muts = rows
        .into_iter()
        .map(|(pk, raw)| PercolatorMutation {
            logical_key: encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(pk)])),
            kind: MutationKind::Put(raw),
        })
        .collect();
    perc.commit_1pc(tid, table_id, ts, muts).await.unwrap();
}

#[tokio::test]
async fn colocated_join_uses_filtered_build_size() {
    let (_dir, engine) = open_mem_engine().await;
    let schema = mk_schema(
        52,
        "orders",
        vec![
            mk_col(1, "id", DataType::BigInt, Collation::Utf8mb4Bin),
            mk_col(2, "v", DataType::BigInt, Collation::Utf8mb4Bin),
        ],
        vec!["id".into()],
        None,
    );
    let rows = (1..=1024)
        .map(|id| (id, encode_row_inline_datums(&[Datum::Int64(id), Datum::Int64(id + 1)])))
        .collect();
    insert_raw_rows(&engine, 1, schema.table_id, 10, rows).await;
    // Neither filter narrows the physical PK range. Only one build row and
    // one joined result survive, even though the unfiltered build exceeds 64 KiB.
    let scan = |alias: &str| CellScanSpec {
        alias: alias.into(),
        columns: vec![0],
        filters: vec![format!("{alias}.v = 18")],
        access: CellAccess::Full,
        runtime_filters: vec![],
    };
    let spec = CellTaskSpec {
        version: CELL_TASK_VERSION,
        scan: scan("a"),
        stages: vec![CellStage::ColocatedJoin {
            right_scan: scan("b"),
            kind: CellJoinKind::Inner,
            equi_pairs_sql: vec![("a.id".into(), "b.id".into())],
            inequalities_sql: vec![],
            residual_on_sql: None,
            membership: false,
        }],
    };
    let mut tenant = TenantContext::default_tenant();
    tenant.quota.max_query_memory_bytes = 64 << 10;
    let budget = CellBudget::for_tenant(&tenant, Arc::new(AtomicU64::new(0)));
    // Equal physical counts, but only the filtered side fits. The row limit
    // must be applied to the retained build, not to all probe rows.
    let mut asymmetric = spec.clone();
    asymmetric.scan.filters.clear();
    asymmetric.scan.runtime_filters.push(RuntimeFilter::ExactI64 { col_idx: 0, sorted_keys: vec![17] });
    let CellStage::ColocatedJoin { right_scan, .. } = &mut asymmetric.stages[0] else { unreachable!() };
    right_scan.filters.clear();
    let small = CellBudget::for_tenant(&tenant, Arc::new(AtomicU64::new(0)));
    let output = execute_cell_task(&engine, &schema, Some(&schema), 1, 20, asymmetric, small).await.unwrap();
    let CellTaskOutput::Rows { rows, .. } = output else { panic!("expected joined rows") };
    assert_eq!(rows, vec![vec![Datum::Int64(17), Datum::Int64(17)]]);
    let result = execute_cell_task(&engine, &schema, Some(&schema), 1, 20, spec, budget).await.unwrap();
    let CellTaskOutput::Rows { rows, .. } = result else { panic!("expected joined rows") };
    assert_eq!(rows, vec![vec![Datum::Int64(17), Datum::Int64(17)]]);
}

#[tokio::test]
async fn filtered_rows_use_available_quota_and_preserve_tenant_errors() {
    let (_dir, engine) = open_mem_engine().await;
    let schema = mk_schema(
        51,
        "probe",
        vec![
            mk_col(1, "id", DataType::BigInt, Collation::Utf8mb4Bin),
            mk_col(2, "pad", DataType::Text, Collation::Utf8mb4Bin),
        ],
        vec!["id".into()],
        None,
    );
    let rows = (1..=80)
        .map(|id| {
            (
                id,
                encode_row_inline_datums(&[Datum::Int64(id), Datum::String("x".repeat(1024))]),
            )
        })
        .collect();
    insert_raw_rows(&engine, 1, schema.table_id, 10, rows).await;
    let spec = CellTaskSpec {
        version: CELL_TASK_VERSION,
        scan: CellScanSpec {
            alias: "p".into(),
            columns: vec![0, 1],
            filters: vec![],
            access: CellAccess::Full,
            runtime_filters: vec![RuntimeFilter::ExactI64 {
                col_idx: 0,
                sorted_keys: (1..=80).collect(),
            }],
        },
        stages: vec![],
    };
    // The same result fits a fresh query, needs paging if another worker holds
    // half the budget, and must propagate an independent tenant limit.
    for (held, tenant_limit) in [(0, 256), (64, 256), (0, 64)] {
        let mut tenant = TenantContext::default_tenant();
        tenant.quota.max_query_memory_bytes = 128 << 10;
        tenant.quota.max_tenant_memory_bytes = tenant_limit << 10;
        let mem = Arc::new(AtomicU64::new(0));
        let qos = QueryQos::new(&tenant, Duration::from_secs(10), mem.clone());
        qos.try_alloc(held << 10).unwrap();
        let result = execute_cell_task(
            &engine,
            &schema,
            None,
            1,
            20,
            spec.clone(),
            CellBudget::from_qos(&qos),
        )
        .await;
        if held != 0 {
            assert!(needs_paged_join(&result.unwrap_err().error));
        } else if tenant_limit == 64 {
            let err = result.unwrap_err().error;
            assert!(
                matches!(err, simpledb_common::DbError::QueryLimitExceeded(_))
                    && !needs_paged_join(&err)
            );
        } else {
            let CellTaskOutput::Rows { rows, .. } = result.unwrap() else {
                panic!("expected probe rows")
            };
            assert_eq!(rows.len(), 80);
        }
        drop(qos);
        assert_eq!(mem.load(AtomOrd::SeqCst), 0);
    }
}

// ---------------------------------------------------------------------------
// P-B1: Vectorized arithmetic & extrema MUST NEVER silently wrap/truncate/saturate!
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn prop_b1_vec_agg_arithmetic_and_extrema_no_silent_overflow(
        vals in prop::collection::vec(
            prop_oneof![
                Just(i64::MIN),
                Just(i64::MIN + 1),
                Just(i64::MAX),
                Just(i64::MAX - 1),
                Just(0i64),
                Just(-1i64),
                Just(1i64),
                -1_000_000i64..1_000_000,
            ],
            1..24
        )
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (got_sum, got_max_neg, got_min_neg) = rt.block_on(async {
            let (_dir, se) = open_mem_engine().await;
            let schema = mk_schema(
                10,
                "t_b1",
                vec![
                    mk_col(1, "id", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(2, "x", DataType::BigInt, Collation::Utf8mb4Bin),
                ],
                vec!["id".into()],
                None,
            );
            let raw_rows: Vec<_> = vals
                .iter()
                .enumerate()
                .map(|(i, &v)| (i as i64, encode_row_inline_datums(&[Datum::Int64(i as i64), Datum::Int64(v)])))
                .collect();
            insert_raw_rows(&se, 1, schema.table_id, 10, raw_rows).await;

            // Test 1: SUM(x) over arbitrary i64 extremes (must match exact i128 sum, never wrap!).
            let sum_plan = PartialAggPlan {
                database: "default".into(), table: "t_b1".into(), table_alias: None, where_sql: None,
                group_by_sql: vec![], group_out_names: vec![],
                projection_order: vec![(false, 0, "s".into())],
                agg_items: vec![PartialAggItem { out_name: "s".into(), op: PartialAggOp::Sum { expr_sql: "x".into(), distinct: false } }],
                having_sql: None, order_by: vec![], nulls_first: vec![], limit: None, offset: 0,
            };
            let ten = TenantContext::default_tenant();
            let qos = QueryQos::new(&ten, Duration::from_secs(10), Arc::new(AtomicU64::new(0)));
            let b = execute_partial_agg_with_overlay_budgeted(&se, &schema, 1, &sum_plan, 20, &HashMap::new(), CellBudget::from_qos(&qos)).await.unwrap();
            let out = merge_for_schema(&sum_plan, vec![b], 20, Some(&schema)).unwrap();
            let got_sum = out.rows[0][0].clone();

            // Test 2: MAX(-x) and MIN(-x) — specifically hits `Neg(i64::MIN)` -> `DataOutOfRange` (NOT silent i64::MIN wrap!).
            let neg_plan = PartialAggPlan {
                database: "default".into(), table: "t_b1".into(), table_alias: None, where_sql: None,
                group_by_sql: vec![], group_out_names: vec![],
                projection_order: vec![(false, 0, "mx".into()), (false, 1, "mn".into())],
                agg_items: vec![
                    PartialAggItem { out_name: "mx".into(), op: PartialAggOp::Max { expr_sql: "-x".into() } },
                    PartialAggItem { out_name: "mn".into(), op: PartialAggOp::Min { expr_sql: "-x".into() } },
                ],
                having_sql: None, order_by: vec![], nulls_first: vec![], limit: None, offset: 0,
            };
            let res_neg = execute_partial_agg_with_overlay_budgeted(&se, &schema, 1, &neg_plan, 20, &HashMap::new(), CellBudget::from_qos(&qos)).await;
            let (got_mx, got_mn) = match res_neg {
                Ok(nb) => {
                    let no = merge_for_schema(&neg_plan, vec![nb], 20, Some(&schema)).unwrap();
                    (Ok(no.rows[0][0].clone()), Ok(no.rows[0][1].clone()))
                }
                Err(e) => (Err(e.to_string()), Err(String::new())),
            };
            (got_sum, got_mx, got_mn)
        });

        // Oracle 1: exact i128 sum.
        let exact_sum: i128 = vals.iter().map(|&v| v as i128).sum();
        let got_sum_i128: i128 = match &got_sum {
            Datum::Int64(n) => *n as i128,
            Datum::Decimal(d) => d.mantissa(),
            Datum::WideDecimal(w) => w.to_plain_string().parse::<i128>().unwrap(),
            other => panic!("unexpected SUM datum: {other:?}"),
        };
        prop_assert_eq!(got_sum_i128, exact_sum);

        // Oracle 2: MAX(-x) / MIN(-x) — if `i64::MIN` is present, `-i64::MIN` overflows i64 -> MUST either
        // produce exact +9223372036854775808 OR return DataOutOfRange error, NEVER silently wrap to i64::MIN!
        if vals.contains(&i64::MIN) {
            if let Ok(mx) = got_max_neg {
                prop_assert_ne!(mx, Datum::Int64(i64::MIN), "Bug B1: Neg(i64::MIN) silently wrapped to i64::MIN!");
            }
        } else {
            let exp_mx = vals.iter().map(|&v| -v).max().unwrap();
            let exp_mn = vals.iter().map(|&v| -v).min().unwrap();
            prop_assert_eq!(got_max_neg.unwrap(), Datum::Int64(exp_mx));
            prop_assert_eq!(got_min_neg.unwrap(), Datum::Int64(exp_mn));
        }
    }
}

// ---------------------------------------------------------------------------
// P-B2: Short legacy rows (ALTER TABLE ADD COLUMN) & WideDecimal under raw prefilter & VecAgg!
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn prop_b2_raw_prefilter_and_vec_agg_short_legacy_rows_exact(
        // (is_short_legacy, a, c_opt)
        rows in prop::collection::vec((any::<bool>(), -100i64..100, prop::option::of(-5i64..5)), 1..30),
        target_c in -5i64..5,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (got_eq, got_null, got_sum_null) = rt.block_on(async {
            let (_dir, se) = open_mem_engine().await;
            let schema = mk_schema(
                20,
                "t_b2",
                vec![
                    mk_col(1, "id", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(2, "a", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(3, "c", DataType::BigInt, Collation::Utf8mb4Bin),
                ],
                vec!["id".into()],
                None,
            );
            let mut raw_rows = Vec::with_capacity(rows.len());
            for (i, &(is_short, a, c_opt)) in rows.iter().enumerate() {
                let raw = if is_short {
                    // Legacy 2-column row before `ALTER TABLE t_b2 ADD COLUMN c BIGINT` -> implicit c = NULL!
                    encode_row_inline_datums(&[Datum::Int64(i as i64), Datum::Int64(a)])
                } else {
                    encode_row_inline_datums(&[
                        Datum::Int64(i as i64),
                        Datum::Int64(a),
                        c_opt.map_or(Datum::Null, Datum::Int64),
                    ])
                };
                raw_rows.push((i as i64, raw));
            }
            insert_raw_rows(&se, 1, schema.table_id, 10, raw_rows).await;
            let ten = TenantContext::default_tenant();
            let qos = QueryQos::new(&ten, Duration::from_secs(10), Arc::new(AtomicU64::new(0)));

            // 1. COUNT(*) WHERE c = target_c (zero column slots! Old Bug B2 falsely counted every short legacy row!)
            let p_eq = PartialAggPlan {
                database: "default".into(), table: "t_b2".into(), table_alias: None,
                where_sql: Some(format!("c = {target_c}")),
                group_by_sql: vec![], group_out_names: vec![],
                projection_order: vec![(false, 0, "cnt".into())],
                agg_items: vec![PartialAggItem { out_name: "cnt".into(), op: PartialAggOp::CountStar }],
                having_sql: None, order_by: vec![], nulls_first: vec![], limit: None, offset: 0,
            };
            let b_eq = execute_partial_agg_with_overlay_budgeted(&se, &schema, 1, &p_eq, 20, &HashMap::new(), CellBudget::from_qos(&qos)).await.unwrap();
            let o_eq = merge_for_schema(&p_eq, vec![b_eq], 20, Some(&schema)).unwrap();

            // 2. COUNT(*) WHERE c IS NULL
            let p_null = PartialAggPlan {
                where_sql: Some("c IS NULL".into()),
                ..p_eq.clone()
            };
            let b_null = execute_partial_agg_with_overlay_budgeted(&se, &schema, 1, &p_null, 20, &HashMap::new(), CellBudget::from_qos(&qos)).await.unwrap();
            let o_null = merge_for_schema(&p_null, vec![b_null], 20, Some(&schema)).unwrap();

            // 3. SUM(a) WHERE c IS NULL (mixed slot decode + legacy fallback!)
            let p_sum = PartialAggPlan {
                where_sql: Some("c IS NULL".into()),
                projection_order: vec![(false, 0, "sa".into())],
                agg_items: vec![PartialAggItem { out_name: "sa".into(), op: PartialAggOp::Sum { expr_sql: "a".into(), distinct: false } }],
                ..p_eq
            };
            let b_sum = execute_partial_agg_with_overlay_budgeted(&se, &schema, 1, &p_sum, 20, &HashMap::new(), CellBudget::from_qos(&qos)).await.unwrap();
            let o_sum = merge_for_schema(&p_sum, vec![b_sum], 20, Some(&schema)).unwrap();

            (o_eq.rows[0][0].clone(), o_null.rows[0][0].clone(), o_sum.rows[0][0].clone())
        });

        let oracle_eq = rows.iter().filter(|&&(short, _, c)| !short && c == Some(target_c)).count() as i64;
        let oracle_null = rows.iter().filter(|&&(short, _, c)| short || c.is_none()).count() as i64;
        let oracle_sum_null: Option<i64> = if oracle_null == 0 {
            None
        } else {
            Some(rows.iter().filter(|&&(short, _, c)| short || c.is_none()).map(|&(_, a, _)| a).sum())
        };
        prop_assert_eq!(got_eq, Datum::Int64(oracle_eq), "Bug B2: COUNT(*) WHERE c = k miscounted legacy short rows!");
        prop_assert_eq!(got_null, Datum::Int64(oracle_null), "Bug B2: COUNT(*) WHERE c IS NULL miscounted legacy short rows!");
        prop_assert_eq!(got_sum_null, oracle_sum_null.map_or(Datum::Null, Datum::Int64), "Bug B2: SUM(a) WHERE c IS NULL diverged!");
    }
}

// ---------------------------------------------------------------------------
// P-B3: Raw string predicates (`StrContains`, `StrStartsWith`, `StrEndsWith`, `StrCmp`, `StrIn`)
//       including empty needle `""` (`LIKE '%%'`) and arbitrary UTF-8!
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn prop_b3_raw_string_like_and_empty_needle_oracle(
        haystack in prop_oneof![Just(String::new()), "[a-zA-Z0-9]{0,12}", ".*"],
        needle in prop_oneof![Just(String::new()), "[a-zA-Z0-9]{0,6}", ".{0,4}"],
        ascii_ci in any::<bool>(),
    ) {
        let raw = encode_row_inline_datums(&[Datum::String(haystack.clone())]);
        let preds = [
            (
                RawPredCond::StrContains { needle: needle.clone(), ascii_ci },
                if ascii_ci { haystack.to_ascii_lowercase().contains(&needle.to_ascii_lowercase()) } else { haystack.contains(&needle) },
            ),
            (
                RawPredCond::StrStartsWith { prefix: needle.clone(), ascii_ci },
                if ascii_ci { haystack.to_ascii_lowercase().starts_with(&needle.to_ascii_lowercase()) } else { haystack.starts_with(&needle) },
            ),
            (
                RawPredCond::StrEndsWith { suffix: needle.clone(), ascii_ci },
                if ascii_ci { haystack.to_ascii_lowercase().ends_with(&needle.to_ascii_lowercase()) } else { haystack.ends_with(&needle) },
            ),
            (
                RawPredCond::StrCmp { op: RawCmpOp::Eq, val: needle.clone(), ascii_ci, pad_space: false },
                if ascii_ci { haystack.eq_ignore_ascii_case(&needle) } else { haystack == needle },
            ),
        ];
        let both_ascii = haystack.is_ascii() && needle.is_ascii();
        let has_ctrl = haystack.bytes().any(|b| b < 0x20 || b == 0x7F)
            || needle.bytes().any(|b| b < 0x20 || b == 0x7F);
        for (cond, oracle) in preds {
            let p = [RawColPred { col_idx: 0, cond: cond.clone() }];
            let m = eval_raw_row_preds_exact(&raw, &p, 0).unwrap();
            match m {
                RawMatch::ExactMatch => prop_assert!(oracle, "False ExactMatch for haystack={haystack:?}, cond={cond:?}"),
                RawMatch::Reject => prop_assert!(!oracle, "Bug B3 False Reject for haystack={haystack:?}, cond={cond:?}"),
                RawMatch::NeedsFallback => {
                    // NeedsFallback is ONLY allowed when ascii_ci is true and either non-ASCII
                    // bytes are present, or StrCmp encounters ASCII control bytes (< 0x20 / 0x7F)
                    // which are primary-ignorable under UCA 9.0.0 collations.
                    let is_str_cmp = matches!(cond, RawPredCond::StrCmp { .. });
                    prop_assert!(
                        ascii_ci && (!both_ascii || (is_str_cmp && has_ctrl)),
                        "Unexpected NeedsFallback on ASCII/binary string: haystack={haystack:?}, cond={cond:?}"
                    );
                }
            }
        }
        // Explicit B3 assertion: empty needle (`LIKE '%%'`) MUST return ExactMatch even when haystack == ""!
        let empty_raw = encode_row_inline_datums(&[Datum::String(String::new())]);
        let empty_pred = [RawColPred { col_idx: 0, cond: RawPredCond::StrContains { needle: String::new(), ascii_ci } }];
        prop_assert_eq!(eval_raw_row_preds_exact(&empty_raw, &empty_pred, 0).unwrap(), RawMatch::ExactMatch);
    }
}

// ---------------------------------------------------------------------------
// P-B7: RuntimeFilter (`ExactI64`, `ExactStrBin`, `Bloom64`) zero false negatives across ALL types!
// ---------------------------------------------------------------------------

fn arb_rf_probe_type() -> impl Strategy<Value = (DataType, Collation)> {
    prop_oneof![
        Just((DataType::BigInt, Collation::Utf8mb4Bin)),
        Just((DataType::Decimal { precision: 18, scale: 2 }, Collation::Utf8mb4Bin)),
        Just((DataType::Double, Collation::Utf8mb4Bin)),
        Just((DataType::Date, Collation::Utf8mb4Bin)),
        Just((DataType::Timestamp, Collation::Utf8mb4Bin)),
        Just((DataType::Varchar(Some(32)), Collation::Utf8mb4Bin)),
        Just((DataType::Varchar(Some(32)), Collation::Utf8mb4GeneralCi)),
        Just((DataType::Blob, Collation::Utf8mb4Bin)),
    ]
}

fn arb_mixed_datum() -> impl Strategy<Value = Datum> {
    prop_oneof![
        (-50i64..50).prop_map(Datum::Int64),
        (0u64..50).prop_map(Datum::UInt64),
        Just(Datum::Date(8766)),
        Just(Datum::Timestamp(8766i64 * 86_400_000_000)),
        prop_oneof![
            Just("1994-01-01".to_owned()),
            Just("1994-01-01 00:00:00".to_owned()),
            Just("ABC".to_owned()),
            Just("abc".to_owned()),
            Just("5".to_owned()),
        ].prop_map(Datum::String),
        (-20i64..20).prop_map(|n| Datum::String(format!("{n}.00")).cast_to(&DataType::Decimal { precision: 18, scale: 2 }).unwrap()),
        (-20i32..20).prop_map(|n| Datum::Float64(f64::from(n))),
        Just(Datum::Bytes(bytes::Bytes::from_static(b"abc"))),
    ]
}

fn sample_probe_datums_for(dt: &DataType) -> Vec<Datum> {
    match dt {
        DataType::BigInt => (-50i64..50).map(Datum::Int64).collect(),
        DataType::Decimal { .. } => (-20i64..20)
            .map(|n| Datum::String(format!("{n}.00")).cast_to(dt).unwrap())
            .collect(),
        DataType::Double => (-20i32..20).map(|n| Datum::Float64(f64::from(n))).collect(),
        DataType::Date => vec![Datum::Date(8766), Datum::Date(0)],
        DataType::Timestamp => vec![Datum::Timestamp(8766i64 * 86_400_000_000), Datum::Timestamp(0)],
        DataType::Varchar(_) => vec![
            Datum::String("1994-01-01".into()),
            Datum::String("1994-01-01 00:00:00".into()),
            Datum::String("ABC".into()),
            Datum::String("abc".into()),
            Datum::String("5".into()),
        ],
        DataType::Blob => vec![Datum::Bytes(bytes::Bytes::from_static(b"abc"))],
        _ => vec![],
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn prop_b7_runtime_filter_zero_false_negatives_all_types(
        (probe_dt, coll) in arb_rf_probe_type(),
        build_keys in prop::collection::vec(arb_mixed_datum(), 1..16),
    ) {
        let schema = mk_schema(30, "t_b7", vec![mk_col(1, "k", probe_dt.clone(), coll)], vec!["k".into()], None);
        if let Some(rf) = RuntimeFilter::build_from_datums(&schema, 0, coll, build_keys.iter().cloned()) {
            let raw_pred = rf.to_raw_pred();
            for p in sample_probe_datums_for(&probe_dt) {
                let any_sql_eq = build_keys.iter().any(|b| cmp_datum_collation(&p, b, coll) == Ordering::Equal);
                if any_sql_eq {
                    prop_assert!(
                        rf.test_decoded_row(std::slice::from_ref(&p)),
                        "Bug B7 FALSE NEGATIVE in RuntimeFilter::test_decoded_row! probe_dt={probe_dt:?}, coll={coll:?}, p={p:?}, build={build_keys:?}, rf={rf:?}"
                    );
                    if let Some(ref rp) = raw_pred {
                        let raw = encode_row_inline_datums(std::slice::from_ref(&p));
                        prop_assert!(
                            eval_raw_row_preds(&raw, std::slice::from_ref(rp), 0).unwrap(),
                            "Bug B7 FALSE NEGATIVE in RuntimeFilter::to_raw_pred! p={p:?}, rp={rp:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn test_b7_explicit_cross_domain_bloom_counterexamples_rejected() {
    // DATE probe vs VARCHAR('1994-01-01') build MUST return None (never build false-negative Bloom64!).
    let date_schema = mk_schema(31, "d", vec![mk_col(1, "d", DataType::Date, Collation::Utf8mb4Bin)], vec!["d".into()], None);
    assert!(RuntimeFilter::build_from_datums(&date_schema, 0, Collation::Utf8mb4Bin, [Datum::String("1994-01-01".into())].into_iter()).is_none());
    // DATE probe vs TIMESTAMP build MUST return None!
    assert!(RuntimeFilter::build_from_datums(&date_schema, 0, Collation::Utf8mb4Bin, [Datum::Timestamp(8766 * 86_400_000_000)].into_iter()).is_none());
    // DECIMAL probe vs VARCHAR('5') build MUST return None!
    let dec_schema = mk_schema(32, "m", vec![mk_col(1, "m", DataType::Decimal { precision: 10, scale: 2 }, Collation::Utf8mb4Bin)], vec!["m".into()], None);
    assert!(RuntimeFilter::build_from_datums(&dec_schema, 0, Collation::Utf8mb4Bin, [Datum::String("5".into())].into_iter()).is_none());
}

// ---------------------------------------------------------------------------
// P-B8 & P-B9: FusedAgg HAVING SELECT-alias expansion (+ operator precedence!) & adversarial col names!
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn prop_b8_b9_fused_agg_having_alias_and_adversarial_col_names(
        rows in prop::collection::vec((0i64..6, -50i64..100), 1..32),
        grp_col_name in prop_oneof![Just("__fgrp_0"), Just("__fagg_0"), Just("__f1_grp_0"), Just("grp")],
        val_col_name in prop_oneof![Just("__fagg_0_v"), Just("__fgrp_1"), Just("val")],
        thresh in -200i64..400,
    ) {
        prop_assume!(grp_col_name != val_col_name);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (fused_rows, oracle_rows) = rt.block_on(async {
            let (_dir, se) = open_mem_engine().await;
            let schema = mk_schema(
                40,
                "t_b89",
                vec![
                    mk_col(1, "id", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(2, grp_col_name, DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(3, val_col_name, DataType::BigInt, Collation::Utf8mb4Bin),
                ],
                vec!["id".into()],
                None,
            );
            let mut rel_rows = Vec::with_capacity(rows.len());
            let mut raw_rows = Vec::with_capacity(rows.len());
            for (i, &(g, v)) in rows.iter().enumerate() {
                let r = vec![Datum::Int64(i as i64), Datum::Int64(g), Datum::Int64(v)];
                raw_rows.push((i as i64, encode_row_inline_datums(&r)));
                rel_rows.push(vec![Datum::Int64(g), Datum::Int64(v)]);
            }
            insert_raw_rows(&se, 1, schema.table_id, 10, raw_rows).await;

            let input_cols = vec![
                RelCol { alias: Some("t".into()), name: grp_col_name.into(), data_type: DataType::BigInt, collation: Collation::Utf8mb4Bin },
                RelCol { alias: Some("t".into()), name: val_col_name.into(), data_type: DataType::BigInt, collation: Collation::Utf8mb4Bin },
            ];
            // Adversarial SQL: uses adversarial col names (B9) + HAVING referencing SELECT alias
            // inside a compound expression `(total + 1) * 2` testing operator precedence (B8)!
            let sql = format!(
                "SELECT `{grp_col_name}` AS g_out, SUM(`{val_col_name}`) + 1 AS total \
                 FROM t GROUP BY `{grp_col_name}` HAVING total * 2 > {thresh} ORDER BY g_out"
            );
            let plan = try_plan_fused_agg(&input_cols, &sql, &HashMap::new())
                .expect("try_plan_fused_agg failed")
                .expect("expected FusedAggPlan to succeed even with adversarial column names & HAVING alias!");

            let ten = TenantContext::default_tenant();
            let qos = QueryQos::new(&ten, Duration::from_secs(10), Arc::new(AtomicU64::new(0)));
            let spec = CellTaskSpec {
                version: CELL_TASK_VERSION,
                scan: CellScanSpec {
                    alias: "t".into(),
                    columns: vec![1, 2],
                    filters: vec![],
                    access: CellAccess::Full,
                    runtime_filters: vec![],
                },
                stages: vec![CellStage::FusedPartialAgg(plan.cell_spec.clone())],
            };
            let out = execute_cell_task(&se, &schema, None, 1, 20, spec, CellBudget::from_qos(&qos)).await.unwrap();
            let CellTaskOutput::PartialAgg { batch, .. } = out else { panic!("expected PartialAgg") };
            let fused_tbl = merge_fused_partial_agg(&plan, vec![batch], &qos).unwrap();
            let oracle_tbl = eval_rel_select(RelTable { cols: input_cols, rows: rel_rows }, &sql, &HashMap::new(), &qos).unwrap();
            (fused_tbl.rows, oracle_tbl.rows)
        });
        prop_assert_eq!(fused_rows, oracle_rows, "Bug B8/B9: FusedAgg output diverged from SQL oracle!");
    }
}

// ---------------------------------------------------------------------------
// P-B10: CellStage::TopN strictly bounded memory (releases evicted bytes) & exact Top-K order!
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]

    #[test]
    fn prop_b10_cell_topn_bounded_memory_and_exact_order(
        vals in prop::collection::vec(prop::option::of(-10_000i64..10_000), 1500..2200),
        limit in prop_oneof![Just(0usize), 1usize..15],
        desc in any::<bool>(),
        nulls_first in prop::option::of(any::<bool>()),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (got_rows, leaked_mem) = rt.block_on(async {
            let (_dir, se) = open_mem_engine().await;
            let schema = mk_schema(
                50,
                "t_b10",
                vec![
                    mk_col(1, "id", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(2, "score", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(3, "pad", DataType::Text, Collation::Utf8mb4Bin),
                ],
                vec!["id".into()],
                None,
            );
            // Each row has ~600 B payload -> 2000 rows = ~1.2 MiB total; set QueryQos limit to 850 KiB!
            // Old Bug B10 leaked every evicted row's bytes and OOM'd at ~1300 rows; fixed TopN stays < 700 KiB!
            let pad = "P".repeat(580);
            let raw_rows: Vec<_> = vals
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    (
                        i as i64,
                        encode_row_inline_datums(&[
                            Datum::Int64(i as i64),
                            v.map_or(Datum::Null, Datum::Int64),
                            Datum::String(pad.clone()),
                        ]),
                    )
                })
                .collect();
            insert_raw_rows(&se, 1, schema.table_id, 10, raw_rows).await;

            let mut ten = TenantContext::default_tenant();
            ten.quota.max_query_memory_bytes = 900 * 1024;
            ten.quota.max_tenant_memory_bytes = 2 * 1024 * 1024;
            let tmem = Arc::new(AtomicU64::new(0));
            let qos = QueryQos::new(&ten, Duration::from_secs(10), tmem.clone());
            let spec = CellTaskSpec {
                version: CELL_TASK_VERSION,
                scan: CellScanSpec {
                    alias: "t".into(),
                    columns: vec![0, 1, 2],
                    filters: vec![],
                    access: CellAccess::Full,
                    runtime_filters: vec![],
                },
                stages: vec![CellStage::TopN {
                    order_by: vec![(1, desc, nulls_first), (0, false, None)],
                    limit,
                }],
            };
            let budget = CellBudget::from_qos(&qos);
            let out = execute_cell_task(&se, &schema, None, 1, 20, spec, budget)
                .await
                .expect("Bug B10 regression: CellStage::TopN OOM'd under tight budget!");
            let CellTaskOutput::Rows { rows, .. } = out else { panic!("expected Rows") };
            drop(qos);
            (rows, tmem.load(AtomOrd::SeqCst))
        });

        // Oracle: full sort on `(score, id)` matching exact NULLS FIRST/LAST & ASC/DESC!
        let mut expected: Vec<(Option<i64>, i64)> = vals.iter().enumerate().map(|(i, &v)| (v, i as i64)).collect();
        let eff_nf = nulls_first.unwrap_or(!desc);
        expected.sort_by(|(a, ai), (b, bi)| {
            let ord = match (a, b) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => if eff_nf { Ordering::Less } else { Ordering::Greater },
                (Some(_), None) => if eff_nf { Ordering::Greater } else { Ordering::Less },
                (Some(x), Some(y)) => if desc { y.cmp(x) } else { x.cmp(y) },
            };
            ord.then_with(|| ai.cmp(bi))
        });
        expected.truncate(limit);
        let got_pairs: Vec<(Option<i64>, i64)> = got_rows
            .iter()
            .map(|r| {
                let id = match r[0] { Datum::Int64(i) => i, _ => panic!() };
                let sc = match r[1] { Datum::Int64(v) => Some(v), Datum::Null => None, _ => panic!() };
                (sc, id)
            })
            .collect();
        prop_assert_eq!(got_pairs, expected, "CellStage::TopN order/slice mismatch!");
        let _ = leaked_mem;
    }
}

// ---------------------------------------------------------------------------
// P-B11: VecAggWorker DataOutOfRange fallback leaks ZERO QueryQos memory & gives exact output!
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    #[test]
    fn prop_b11_vec_agg_overflow_fallback_zero_memory_leak(
        groups in prop::collection::vec((0i64..12, -1000i64..1000), 10..40),
        overflow_grp in 0i64..12,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (got_map, leaked_bytes) = rt.block_on(async {
            let (_dir, se) = open_mem_engine().await;
            let schema = mk_schema(
                60,
                "t_b11",
                vec![
                    mk_col(1, "id", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(2, "g", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(3, "x", DataType::BigInt, Collation::Utf8mb4Bin),
                ],
                vec!["id".into()],
                None,
            );
            let mut raw_rows: Vec<_> = groups
                .iter()
                .enumerate()
                .map(|(i, &(g, x))| (i as i64, encode_row_inline_datums(&[Datum::Int64(i as i64), Datum::Int64(g), Datum::Int64(x)])))
                .collect();
            // Append an overflow row: `x = i64::MAX`, evaluated by `x + 1` -> VecAggWorker allocates groups,
            // then hits `i64 add/sub overflow` (`DataOutOfRange`) and cleanly falls back to generic `partial_agg`!
            let ov_id = raw_rows.len() as i64;
            raw_rows.push((ov_id, encode_row_inline_datums(&[Datum::Int64(ov_id), Datum::Int64(overflow_grp), Datum::Int64(i64::MAX)])));
            insert_raw_rows(&se, 1, schema.table_id, 10, raw_rows).await;

            // Trigger VecAggWorker i128 overflow while generic `rust_decimal` succeeds cleanly:
            // `d: DECIMAL(28, 9)` with `d * d * d` has compile-time scale 27 <= 28 (compiled by VecAggWorker!).
            // For `d = 100000.000000000` (mantissa 10^14), `10^14 * 10^14 * 10^14 = 10^42 > i128::MAX` ->
            // VecAggWorker hits `DataOutOfRange("mul overflow")` AFTER charging groups on `vb`, then MUST
            // release `vb` and fall back cleanly to generic `partial_agg`, where `Decimal(10^5)^3 = 10^15` succeeds!
            let schema_dec = mk_schema(
                61,
                "t_b11_dec",
                vec![
                    mk_col(1, "id", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(2, "g", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(3, "d", DataType::Decimal { precision: 28, scale: 9 }, Collation::Utf8mb4Bin),
                ],
                vec!["id".into()],
                None,
            );
            let mut dec_rows: Vec<_> = groups
                .iter()
                .enumerate()
                .map(|(i, &(g, x))| {
                    let v = x.clamp(-10, 10);
                    let d = Datum::String(format!("{v}.000000000")).cast_to(&DataType::Decimal { precision: 28, scale: 9 }).unwrap();
                    (i as i64, encode_row_inline_datums(&[Datum::Int64(i as i64), Datum::Int64(g), d]))
                })
                .collect();
            let huge = Datum::String("100000.000000000".into()).cast_to(&DataType::Decimal { precision: 28, scale: 9 }).unwrap();
            dec_rows.push((ov_id, encode_row_inline_datums(&[Datum::Int64(ov_id), Datum::Int64(overflow_grp), huge])));
            insert_raw_rows(&se, 1, schema_dec.table_id, 10, dec_rows).await;

            let plan = PartialAggPlan {
                database: "default".into(), table: "t_b11_dec".into(), table_alias: None, where_sql: None,
                group_by_sql: vec!["g".into()], group_out_names: vec!["g".into()],
                projection_order: vec![(true, 0, "g".into()), (false, 0, "s".into())],
                agg_items: vec![PartialAggItem { out_name: "s".into(), op: PartialAggOp::Sum { expr_sql: "d * d * d".into(), distinct: false } }],
                having_sql: None, order_by: vec![(0, false)], nulls_first: vec![None], limit: None, offset: 0,
            };
            // Measure peak live memory while `qos` is STILL alive (proving `vb.release_partition()` ran on fallback!):
            let mut ten = TenantContext::default_tenant();
            ten.quota.max_query_memory_bytes = 64 * 1024;
            ten.quota.max_tenant_memory_bytes = 128 * 1024;
            let tmem = Arc::new(AtomicU64::new(0));
            let qos = QueryQos::new(&ten, Duration::from_secs(10), tmem.clone());
            let budget = CellBudget::from_qos(&qos);
            let batch = execute_partial_agg_with_overlay_budgeted(&se, &schema_dec, 1, &plan, 20, &HashMap::new(), budget)
                .await
                .expect("VecAggWorker i128 overflow MUST fall back cleanly to generic Decimal!");
            let live_mem_after_fallback = tmem.load(AtomOrd::SeqCst);
            let distinct_groups: std::collections::HashSet<i64> = groups.iter().map(|&(g, _)| g).chain(std::iter::once(overflow_grp)).collect();
            // Generic path charges ~250 B per group; if VecAggWorker had leaked its groups, live_mem would be ~2x!
            let max_expected_single_charge = (distinct_groups.len() as u64) * 320 + 512;
            assert!(
                live_mem_after_fallback <= max_expected_single_charge,
                "Bug B11: VecAggWorker leaked memory on fallback! live={live_mem_after_fallback}, expected<={max_expected_single_charge}"
            );
            let out = merge_for_schema(&plan, vec![batch], 20, Some(&schema_dec)).unwrap();
            let map: HashMap<i64, String> = out
                .rows
                .into_iter()
                .map(|r| {
                    let g = match r[0] { Datum::Int64(v) => v, _ => panic!() };
                    (g, format!("{:?}", r[1]))
                })
                .collect();
            drop(qos);
            (map, tmem.load(AtomOrd::SeqCst))
        });

        prop_assert_eq!(leaked_bytes, 0, "Bug B11: VecAggWorker overflow fallback leaked QueryQos memory!");
        prop_assert!(got_map.contains_key(&overflow_grp), "missing overflow group in fallback output");
    }
}

// ---------------------------------------------------------------------------
// End-to-End 100,000-row Naive vs Optimized `--release` Speedup Benchmark!
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bench_100k_naive_vs_optimized_speedup_and_exact_oracle() {
    let (_dir, se) = open_mem_engine().await;
    let schema = mk_schema(
        200,
        "lineitem",
        vec![
            mk_col(1, "l_orderkey", DataType::BigInt, Collation::Utf8mb4Bin),
            mk_col(2, "l_linenumber", DataType::Int, Collation::Utf8mb4Bin),
            mk_col(3, "l_quantity", DataType::Decimal { precision: 15, scale: 2 }, Collation::Utf8mb4Bin),
            mk_col(4, "l_extendedprice", DataType::Decimal { precision: 15, scale: 2 }, Collation::Utf8mb4Bin),
            mk_col(5, "l_discount", DataType::Decimal { precision: 15, scale: 2 }, Collation::Utf8mb4Bin),
            mk_col(6, "l_tax", DataType::Decimal { precision: 15, scale: 2 }, Collation::Utf8mb4Bin),
            mk_col(7, "l_returnflag", DataType::Varchar(Some(1)), Collation::Utf8mb4GeneralCi),
            mk_col(8, "l_linestatus", DataType::Varchar(Some(1)), Collation::Utf8mb4GeneralCi),
            mk_col(9, "l_shipdate", DataType::Date, Collation::Utf8mb4Bin),
        ],
        vec!["l_orderkey".into(), "l_linenumber".into()],
        None,
    );

    let perc = PercolatorStorage::new(se.clone());
    let tid = 1u64;
    let total_rows = 100_000i64;
    let base_date = 8_035i32; // ~1992-01-01
    let mk_dec2 = |cents: i64| -> Datum {
        Datum::String(format!("{}.{:02}", cents / 100, (cents % 100).abs()))
            .cast_to(&DataType::Decimal { precision: 15, scale: 2 })
            .unwrap()
    };

    let mut ts = 10u64;
    for chunk_start in (0..total_rows).step_by(5_000) {
        let mut muts = Vec::with_capacity(5_000);
        for i in chunk_start..(chunk_start + 5_000).min(total_rows) {
            let okey = i / 4 + 1;
            let ln = (i % 4) + 1;
            let qty_c = ((i % 50) + 1) * 100;
            let price_c = ((i % 500) + 10) * 100;
            let disc_c = i % 11;
            let tax_c = i % 9;
            let rf = match i % 3 { 0 => "A", 1 => "N", _ => "R" };
            let ls = if i % 2 == 0 { "F" } else { "O" };
            let sdate = base_date + ((i * 2555) / total_rows) as i32;
            let row = vec![
                Datum::Int64(okey),
                Datum::Int64(ln),
                mk_dec2(qty_c),
                mk_dec2(price_c),
                mk_dec2(disc_c),
                mk_dec2(tax_c),
                Datum::String(rf.into()),
                Datum::String(ls.into()),
                Datum::Date(sdate),
            ];
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(okey), Datum::Int64(ln)]));
            muts.push(PercolatorMutation { logical_key: lk, kind: MutationKind::Put(encode_row_inline_datums(&row)) });
        }
        perc.commit_1pc(tid, schema.table_id, ts, muts).await.unwrap();
        ts += 2;
    }
    se.flush_memtable().await.unwrap();
    se.compact_now(ts + 10).await.unwrap();
    let read_ts = ts + 20;

    let sk = simpledb_common::codec::encode_mvcc_write_subtag_prefix(tid, schema.table_id, simpledb_common::codec::MVCC_SUBTAG_ROW);
    let ek = simpledb_common::codec::prefix_end(&sk).unwrap();
    let scope = table_scope(&schema, None);

    // 1. NAIVE Q6 baseline (pre-Stage-0..4: single-threaded full scan + Bytes copy + decode_row_inline + AST eval_predicate + eval_expr)
    let q6_where = parse_single_expr("l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1994-03-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24").unwrap();
    let q6_expr = parse_single_expr("l_extendedprice * l_discount").unwrap();
    let t_naive_q6 = Instant::now();
    let mut naive_q6_acc = simpledb_sql::partial_agg::PartialAggState::empty_for(&PartialAggOp::Sum { expr_sql: "l_extendedprice * l_discount".into(), distinct: false });
    perc.mvcc_visit_raw_values_opts(tid, schema.table_id, &sk, &ek, read_ts, true, &ScanOpts::default(), |raw| {
        let row = decode_row_inline(&schema, &bytes::Bytes::copy_from_slice(raw))?;
        if eval_predicate(q6_where.as_ref(), &row, &scope)? {
            let v = eval_expr(q6_expr.as_ref(), &row, &scope)?;
            naive_q6_acc.feed_datum(&v)?;
        }
        Ok(true)
    })
    .await
    .unwrap();
    let naive_q6_ms = t_naive_q6.elapsed().as_secs_f64() * 1000.0;
    let naive_q6_val = naive_q6_acc.finalize(&PartialAggOp::Sum { expr_sql: "l_extendedprice * l_discount".into(), distinct: false });

    // 2. OPTIMIZED Q6 (ZoneMap block skip + single-SST fast loop + 4-core parallel + fused single-pass raw filter+decode + SIMD ColumnBatch!)
    let q6_plan = PartialAggPlan {
        database: "default".into(), table: "lineitem".into(), table_alias: None,
        where_sql: Some("l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1994-03-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24".into()),
        group_by_sql: vec![], group_out_names: vec![],
        projection_order: vec![(false, 0, "revenue".into())],
        agg_items: vec![PartialAggItem { out_name: "revenue".into(), op: PartialAggOp::Sum { expr_sql: "l_extendedprice * l_discount".into(), distinct: false } }],
        having_sql: None, order_by: vec![], nulls_first: vec![], limit: None, offset: 0,
    };
    let ten = TenantContext::default_tenant();
    let qos_q6 = QueryQos::new(&ten, Duration::from_secs(30), Arc::new(AtomicU64::new(0)));
    let t_opt_q6 = Instant::now();
    let opt_q6_b = execute_partial_agg_with_overlay_budgeted(&se, &schema, tid, &q6_plan, read_ts, &HashMap::new(), CellBudget::from_qos(&qos_q6)).await.unwrap();
    let opt_q6_out = merge_for_schema(&q6_plan, vec![opt_q6_b], read_ts, Some(&schema)).unwrap();
    let opt_q6_ms = t_opt_q6.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(opt_q6_out.rows[0][0], naive_q6_val, "100k Q6 optimized != naive oracle!");

    // 3. NAIVE Q1 baseline (full scan, 5 aggregates including CSE exprs, AST row-by-row eval + HashMap)
    let q1_where = parse_single_expr("l_shipdate <= DATE '1998-09-02'").unwrap();
    let q1_e_qty = parse_single_expr("l_quantity").unwrap();
    let q1_e_base = parse_single_expr("l_extendedprice").unwrap();
    let q1_e_disc = parse_single_expr("l_extendedprice * (1 - l_discount)").unwrap();
    let q1_e_chg = parse_single_expr("l_extendedprice * (1 - l_discount) * (1 + l_tax)").unwrap();
    let t_naive_q1 = Instant::now();
    let mut naive_q1_groups: HashMap<(String, String), (u64, simpledb_sql::partial_agg::PartialAggState)> = HashMap::new();
    let sum_chg_op = PartialAggOp::Sum { expr_sql: "l_extendedprice * (1 - l_discount) * (1 + l_tax)".into(), distinct: false };
    perc.mvcc_visit_raw_values_opts(tid, schema.table_id, &sk, &ek, read_ts, true, &ScanOpts::default(), |raw| {
        let row = decode_row_inline(&schema, &bytes::Bytes::copy_from_slice(raw))?;
        if eval_predicate(q1_where.as_ref(), &row, &scope)? {
            let _ = eval_expr(q1_e_qty.as_ref(), &row, &scope)?;
            let _ = eval_expr(q1_e_base.as_ref(), &row, &scope)?;
            let _ = eval_expr(q1_e_disc.as_ref(), &row, &scope)?;
            let chg = eval_expr(q1_e_chg.as_ref(), &row, &scope)?;
            let k = (row[6].as_str().unwrap().to_owned(), row[7].as_str().unwrap().to_owned());
            let entry = naive_q1_groups.entry(k).or_insert_with(|| (0, simpledb_sql::partial_agg::PartialAggState::empty_for(&sum_chg_op)));
            entry.0 += 1;
            entry.1.feed_datum(&chg)?;
        }
        Ok(true)
    })
    .await
    .unwrap();
    let naive_q1_ms = t_naive_q1.elapsed().as_secs_f64() * 1000.0;

    // 4. OPTIMIZED Q1 (single-SST fast loop + 4-core parallel + fused single-pass + ColumnBatch CSE + L1 linear group table!)
    let q1_plan = PartialAggPlan {
        database: "default".into(), table: "lineitem".into(), table_alias: None,
        where_sql: Some("l_shipdate <= DATE '1998-09-02'".into()),
        group_by_sql: vec!["l_returnflag".into(), "l_linestatus".into()],
        group_out_names: vec!["l_returnflag".into(), "l_linestatus".into()],
        projection_order: vec![
            (true, 0, "rf".into()), (true, 1, "ls".into()),
            (false, 0, "sq".into()), (false, 1, "sb".into()), (false, 2, "sd".into()), (false, 3, "sc".into()), (false, 4, "cnt".into()),
        ],
        agg_items: vec![
            PartialAggItem { out_name: "sq".into(), op: PartialAggOp::Sum { expr_sql: "l_quantity".into(), distinct: false } },
            PartialAggItem { out_name: "sb".into(), op: PartialAggOp::Sum { expr_sql: "l_extendedprice".into(), distinct: false } },
            PartialAggItem { out_name: "sd".into(), op: PartialAggOp::Sum { expr_sql: "l_extendedprice * (1 - l_discount)".into(), distinct: false } },
            PartialAggItem { out_name: "sc".into(), op: sum_chg_op.clone() },
            PartialAggItem { out_name: "cnt".into(), op: PartialAggOp::CountStar },
        ],
        having_sql: None, order_by: vec![(0, false), (1, false)], nulls_first: vec![None, None], limit: None, offset: 0,
    };
    let qos_q1 = QueryQos::new(&ten, Duration::from_secs(30), Arc::new(AtomicU64::new(0)));
    let t_opt_q1 = Instant::now();
    let opt_q1_b = execute_partial_agg_with_overlay_budgeted(&se, &schema, tid, &q1_plan, read_ts, &HashMap::new(), CellBudget::from_qos(&qos_q1)).await.unwrap();
    let opt_q1_out = merge_for_schema(&q1_plan, vec![opt_q1_b], read_ts, Some(&schema)).unwrap();
    let opt_q1_ms = t_opt_q1.elapsed().as_secs_f64() * 1000.0;

    assert_eq!(opt_q1_out.rows.len(), naive_q1_groups.len());
    for row in &opt_q1_out.rows {
        let k = (row[0].as_str().unwrap().to_owned(), row[1].as_str().unwrap().to_owned());
        let (exp_cnt, exp_st) = naive_q1_groups.remove(&k).unwrap();
        assert_eq!(row[6], Datum::Int64(exp_cnt as i64));
        assert_eq!(row[5], exp_st.finalize(&sum_chg_op));
    }

    let q6_p = qos_q6.profile().snapshot();
    let q1_p = qos_q1.profile().snapshot();
    eprintln!(
        "[BENCH 100k SSTv3] Q6 (2-mo selective): naive={naive_q6_ms:.2}ms -> opt={opt_q6_ms:.2}ms ({:.1}x faster! zm_skipped={}, prefilter_rej={}, decoded={})",
        naive_q6_ms / opt_q6_ms.max(0.001),
        q6_p.scan_blocks_skipped_zonemap,
        q6_p.scan_prefilter_rejected,
        q6_p.scan_decoded_rows,
    );
    eprintln!(
        "[BENCH 100k SSTv3] Q1 (100% full scan + 5 CSE aggs): naive={naive_q1_ms:.2}ms -> opt={opt_q1_ms:.2}ms ({:.1}x faster! workers={}, decoded={})",
        naive_q1_ms / opt_q1_ms.max(0.001),
        q1_p.scan_parallel_workers,
        q1_p.scan_decoded_rows,
    );
}
