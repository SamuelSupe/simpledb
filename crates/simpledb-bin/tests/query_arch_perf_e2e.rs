//! Query Architecture E2E Correctness & Performance Suite.
//!
//! Verifies:
//! - Intra-node multi-core parallel MVCC range scan & raw-byte prefiltering (`eval_raw_row_preds`)
//! - SST v4 block-level Min/Max Zone Maps + vectorized `ColumnBatch` aggregation + CSE + `InlineStr16`
//! - `GroupStage` Top-N after `HAVING` with global offset and hidden order keys.

mod common;
use common::{mk_col, mk_schema};
use simpledb_common::codec::{encode_mvcc_row_logical_key, encode_pk_suffix, encode_row_inline_datums};
use simpledb_common::{Collation, DataType, Datum, TenantContext};
use simpledb_sql::dist_cell::CellBudget;
use simpledb_sql::partial_agg::{
    PartialAggItem, PartialAggOp, PartialAggPlan, execute_partial_agg_with_overlay_budgeted,
    merge_for_schema,
};
use simpledb_sql::qos::QueryQos;
use simpledb_storage::{
    MutationKind, PercolatorMutation, PercolatorStorage, PrimaryStorage, StorageEngine,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

#[tokio::test]
async fn test_stage1_to_4_parallel_vec_zonemap_perf_and_counters() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = common::local_cfg(dir.path());
    let eng = PrimaryStorage::open(cfg).await.unwrap();
    let se: Arc<dyn StorageEngine> = eng.clone();

    let schema = mk_schema(
        100,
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
    let total_rows = 40_000i64;
    let base_date = 8_035i32; // ~1992-01-01
    let mut oracle_q6_s4 = 0i128;
    let mut oracle_q1_cnt = 0i64;
    let mut oracle_q1_charge_s6 = 0i128;

    let date_1994_01_01 = match Datum::String("1994-01-01".into()).cast_to(&DataType::Date).unwrap() {
        Datum::Date(d) => d,
        _ => unreachable!(),
    };
    let date_1995_01_01 = match Datum::String("1995-01-01".into()).cast_to(&DataType::Date).unwrap() {
        Datum::Date(d) => d,
        _ => unreachable!(),
    };
    let date_1998_09_02 = match Datum::String("1998-09-02".into()).cast_to(&DataType::Date).unwrap() {
        Datum::Date(d) => d,
        _ => unreachable!(),
    };
    let mk_dec2 = |cents: i64| -> Datum {
        Datum::String(format!("{}.{:02}", cents / 100, (cents % 100).abs()))
            .cast_to(&DataType::Decimal { precision: 15, scale: 2 })
            .unwrap()
    };

    let mut ts = 10u64;
    for chunk_start in (0..total_rows).step_by(2_000) {
        let mut muts = Vec::with_capacity(2_000);
        for i in chunk_start..(chunk_start + 2_000).min(total_rows) {
            let okey = i / 4 + 1;
            let ln = (i % 4) + 1;
            let qty_c = ((i % 50) + 1) * 100;
            let price_c = ((i % 500) + 10) * 100;
            let disc_c = i % 11;
            let tax_c = i % 9;
            let rf = match i % 3 { 0 => "A", 1 => "N", _ => "R" };
            let ls = if i % 2 == 0 { "F" } else { "O" };
            let sdate = base_date + ((i * 2555) / total_rows) as i32;

            if sdate >= date_1994_01_01
                && sdate < date_1995_01_01
                && (5..=7).contains(&disc_c)
                && qty_c < 2400
            {
                oracle_q6_s4 += (price_c as i128) * (disc_c as i128);
            }
            if sdate <= date_1998_09_02 {
                oracle_q1_cnt += 1;
                oracle_q1_charge_s6 += (price_c as i128) * (100 - disc_c as i128) * (100 + tax_c as i128);
            }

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
            let val = encode_row_inline_datums(&row);
            muts.push(PercolatorMutation {
                logical_key: lk,
                kind: MutationKind::Put(val),
            });
        }
        perc.commit_1pc(tid, schema.table_id, ts, muts).await.unwrap();
        ts += 2;
    }

    se.flush_memtable().await.unwrap();
    se.compact_now(ts + 10).await.unwrap();
    let read_ts = ts + 20;

    let q6_plan = PartialAggPlan {
        database: "default".into(),
        table: "lineitem".into(),
        table_alias: None,
        where_sql: Some(
            "l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24".into(),
        ),
        group_by_sql: vec![],
        group_out_names: vec![],
        projection_order: vec![(false, 0, "revenue".into())],
        agg_items: vec![PartialAggItem {
            out_name: "revenue".into(),
            op: PartialAggOp::Sum {
                expr_sql: "l_extendedprice * l_discount".into(),
                distinct: false,
            },
        }],
        having_sql: None,
        order_by: vec![],
        nulls_first: vec![],
        limit: None,
        offset: 0,
    };

    let ten = TenantContext::default_tenant();
    let qos_q6 = QueryQos::new(&ten, Duration::from_secs(30), Arc::new(AtomicU64::new(0)));
    let t0 = Instant::now();
    let q6_batch = execute_partial_agg_with_overlay_budgeted(
        &se,
        &schema,
        tid,
        &q6_plan,
        read_ts,
        &HashMap::new(),
        CellBudget::from_qos(&qos_q6),
    )
    .await
    .unwrap();
    let q6_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let q6_prof = qos_q6.profile().snapshot();
    let q6_out = merge_for_schema(&q6_plan, vec![q6_batch], read_ts, Some(&schema)).unwrap();
    let expected_q6 = Datum::String(format!("{}.{:04}", oracle_q6_s4 / 10_000, (oracle_q6_s4 % 10_000).abs()))
        .cast_to(&DataType::Decimal { precision: 28, scale: 4 })
        .unwrap();
    assert_eq!(q6_out.rows[0][0], expected_q6, "Q6 exact Decimal mismatch!");
    assert!(q6_prof.scan_parallel_workers >= 2, "expected parallel workers >= 2: {q6_prof:?}");
    assert!(q6_prof.scan_blocks_skipped_zonemap > 0, "expected SST ZoneMap block skips > 0: {q6_prof:?}");
    assert!(q6_prof.scan_prefilter_rejected > 0, "expected raw prefilter rejections > 0: {q6_prof:?}");

    let q1_plan = PartialAggPlan {
        database: "default".into(),
        table: "lineitem".into(),
        table_alias: None,
        where_sql: Some("l_shipdate <= DATE '1998-09-02'".into()),
        group_by_sql: vec!["l_returnflag".into(), "l_linestatus".into()],
        group_out_names: vec!["l_returnflag".into(), "l_linestatus".into()],
        projection_order: vec![
            (true, 0, "l_returnflag".into()),
            (true, 1, "l_linestatus".into()),
            (false, 0, "sum_qty".into()),
            (false, 1, "sum_base".into()),
            (false, 2, "sum_disc".into()),
            (false, 3, "sum_charge".into()),
            (false, 4, "cnt".into()),
        ],
        agg_items: vec![
            PartialAggItem { out_name: "sum_qty".into(), op: PartialAggOp::Sum { expr_sql: "l_quantity".into(), distinct: false } },
            PartialAggItem { out_name: "sum_base".into(), op: PartialAggOp::Sum { expr_sql: "l_extendedprice".into(), distinct: false } },
            PartialAggItem { out_name: "sum_disc".into(), op: PartialAggOp::Sum { expr_sql: "l_extendedprice * (1 - l_discount)".into(), distinct: false } },
            PartialAggItem { out_name: "sum_charge".into(), op: PartialAggOp::Sum { expr_sql: "l_extendedprice * (1 - l_discount) * (1 + l_tax)".into(), distinct: false } },
            PartialAggItem { out_name: "cnt".into(), op: PartialAggOp::CountStar },
        ],
        having_sql: None,
        order_by: vec![(0, false), (1, false)],
        nulls_first: vec![None, None],
        limit: None,
        offset: 0,
    };

    let qos_q1 = QueryQos::new(&ten, Duration::from_secs(30), Arc::new(AtomicU64::new(0)));
    let t1 = Instant::now();
    let q1_batch = execute_partial_agg_with_overlay_budgeted(
        &se,
        &schema,
        tid,
        &q1_plan,
        read_ts,
        &HashMap::new(),
        CellBudget::from_qos(&qos_q1),
    )
    .await
    .unwrap();
    let q1_ms = t1.elapsed().as_secs_f64() * 1000.0;
    let q1_prof = qos_q1.profile().snapshot();
    let q1_out = merge_for_schema(&q1_plan, vec![q1_batch], read_ts, Some(&schema)).unwrap();
    assert_eq!(q1_out.rows.len(), 6, "Q1 expected 6 groups");
    let got_cnt: i64 = q1_out.rows.iter().map(|r| match r[6] { Datum::Int64(n) => n, _ => panic!() }).sum();
    let got_charge_s6: i128 = q1_out.rows.iter().map(|r| {
        let d = r[5].as_decimal().unwrap();
        let sc = d.scale();
        d.mantissa() * 10i128.pow(6 - sc)
    }).sum();
    assert_eq!(got_cnt, oracle_q1_cnt, "Q1 exact row count mismatch");
    assert_eq!(got_charge_s6, oracle_q1_charge_s6, "Q1 exact CSE Decimal charge mismatch!");
    assert!(q1_prof.scan_parallel_workers >= 2, "Q1 expected parallel workers >= 2: {q1_prof:?}");

    eprintln!(
        "[BENCH 40k SSTv4] Q6={q6_ms:.2}ms (workers={}, zm_skipped_blocks={}, prefilter_rejected={}, decoded={}) | Q1={q1_ms:.2}ms (workers={}, zm_skipped_blocks={}, decoded={})",
        q6_prof.scan_parallel_workers,
        q6_prof.scan_blocks_skipped_zonemap,
        q6_prof.scan_prefilter_rejected,
        q6_prof.scan_decoded_rows,
        q1_prof.scan_parallel_workers,
        q1_prof.scan_blocks_skipped_zonemap,
        q1_prof.scan_decoded_rows,
    );
}

#[test]
fn topn_after_having_keeps_the_global_offset_and_hidden_order_key() {
    use simpledb_sql::rel_plan::{RelCol, batch::GroupStage};
    let cols = ["k", "v"].map(|name| RelCol {
        name: name.into(),
        alias: None,
        data_type: DataType::BigInt,
        collation: Collation::Utf8mb4Bin,
    });
    let sql = "SELECT k FROM t GROUP BY k HAVING SUM(v) > 0 ORDER BY SUM(v) DESC, k LIMIT 2 OFFSET 1";
    let mut group = GroupStage::compile(&cols, sql, &HashMap::new()).unwrap().unwrap();
    let mut winners = Vec::new();
    let qos = simpledb_sql::QueryQos::new(&TenantContext::default_tenant(), Duration::from_secs(3), Arc::default());
    for part in [[(1, 10), (3, 30), (5, 30), (7, 5), (9, -1)], [(2, 15), (4, 30), (6, 1), (8, 50), (2, 40)]] {
        let mut budget = CellBudget::from_qos(&qos);
        for (k, v) in part {
            group.feed(&[Datum::Int64(k), Datum::Int64(v)], &mut budget).unwrap();
        }
        let mut rows = group.flush(&mut budget).unwrap();
        if let Some(k) = group.ordered_prefix() {
            group.keep_prefix(&mut rows, k);
            winners.extend(rows);
            group.keep_prefix(&mut winners, k);
        } else {
            winners.extend(rows);
        }
        budget.release_partition();
    }
    group.finish(&mut winners, &qos).unwrap();
    assert_eq!(winners, vec![vec![Datum::Int64(8)], vec![Datum::Int64(3)]]);
}
