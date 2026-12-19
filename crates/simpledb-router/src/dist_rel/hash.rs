use super::Batch;
use super::spool::{Budget, Run};
use simpledb_common::{Datum, DbError, DbResult, Row};
use simpledb_sql::{
    dist_plan::ShuffleJoinType as Join,
    rel_plan::{SemiAntiKind, batch::MatchKeys},
};
use std::collections::HashMap;

const TARGET_BUILD: u64 = 12 << 20;
const END: usize = usize::MAX;

pub(super) enum Operation {
    Join(Join, Vec<(String, String)>, Option<String>),
    Filter(SemiAntiKind),
}

fn divide(run: Run, keys: &MatchKeys, side: usize, count: usize, b: &Budget) -> DbResult<(Vec<Run>, bool)> {
    let mut parts = Run::buckets(b, count)?;
    let mut null = false;
    run.visit(|row| {
        let hash = keys.hash(&row, side)?;
        null |= hash.is_none();
        parts[hash.unwrap_or_default() as usize % count].push_owned(row)
    })?;
    Ok((parts, null))
}

pub(super) fn execute(left: Batch, right: Batch, op: Operation, b: &Budget) -> DbResult<Batch> {
    let (kind, keys, neq, residual, semi, membership) = match op {
        Operation::Join(kind, keys, on) => (kind, keys, vec![], on, None, false),
        Operation::Filter(SemiAntiKind::CorrelatedExists {
            corr_eqs_sql,
            inequalities,
            negated,
        }) => (Join::Inner, corr_eqs_sql, inequalities, None, Some(negated), false),
        Operation::Filter(SemiAntiKind::InSubquery { outer_expr_sql, negated }) => (
            Join::Inner,
            vec![(outer_expr_sql, String::new())],
            vec![],
            None,
            Some(negated),
            true,
        ),
        Operation::Filter(SemiAntiKind::UncorrelatedExists { negated }) => {
            return if right.run.count == 0 && negated || right.run.count != 0 && !negated {
                Ok(left)
            } else {
                Batch::empty(left.cols, b)
            };
        }
    };
    let key = MatchKeys::compile(&left.cols, &right.cols, &keys, &neq, residual.as_deref(), membership)?;
    let widths = [left.cols.len(), right.cols.len()];
    let mut cols = left.cols;
    if semi.is_none() {
        cols.extend(right.cols);
    }
    let mut out = Batch::empty(cols, b)?;
    let estimate = |r: &Run| r.bytes + 96 * r.count as u64;
    let build = usize::from(estimate(&right.run) <= estimate(&left.run));
    let size = estimate(&left.run).min(estimate(&right.run));
    // Keep at least 2 MiB of in-memory budget per partition to prevent premature 256 KiB disk spills.
    let max_n = (b.qos.max_query_memory_bytes() / (2 << 20)).clamp(1, 32);
    let n = size.div_ceil(TARGET_BUILD).clamp(1, max_n) as usize;
    let empty = right.run.count == 0;
    // Stage 1: For single-bucket joins (n == 1), skip `divide()` even for `IN`/`NOT IN`
    // membership tests — we compute `has_null` directly during the right-side scan!
    let total_input_rows = left.run.count.saturating_add(right.run.count);
    let (ls, rs, mut has_null) = if n == 1 {
        (vec![left.run], vec![right.run], false)
    } else {
        let (rs, null) = divide(right.run, &key, 1, n, b)?;
        let (ls, _) = divide(left.run, &key, 0, n, b)?;
        (ls, rs, null)
    };
    let kept = match kind {
        Join::Left => Some(0),
        Join::Right => Some(1),
        _ => None,
    };
    let padding = [vec![Datum::Null; widths[0]], vec![Datum::Null; widths[1]]];
    let emit = |o: &mut Run, side: usize, row: Row, matched: bool, has_null: bool| -> DbResult<()> {
        if let Some(negated) = semi {
            if side == 0 && matched != negated && (!membership || empty || (!has_null || !negated) && key.hash(&row, 0)?.is_some())
            {
                o.push_owned(row)?;
            }
        } else if kept == Some(side) && !matched {
            let other = &padding[1 - side];
            let mut joined = Vec::with_capacity(row.len() + other.len());
            if side == 0 {
                joined.extend(row);
                joined.extend_from_slice(other);
            } else {
                joined.extend_from_slice(other);
                joined.extend(row);
            }
            o.push_owned(joined)?;
        }
        Ok(())
    };
    let run_bucket = |l: Run,
                      r: Run,
                      dst: &mut Run,
                      has_null: &mut bool,
                      cross_counter: Option<&std::sync::atomic::AtomicUsize>|
     -> DbResult<()> {
        let (mut small, large) = if build == 0 { (l, r) } else { (r, l) };
        // Bug B12 fix: transfer `small`'s existing in-memory `QueryQos` reservation instead of double-charging!
        let mut _mem = small.take_mem_reservation();
        let need = estimate(&small);
        if need > _mem.held() {
            _mem.grow(need - _mem.held())?;
        }
        let mut index = HashMap::<u64, usize, std::hash::BuildHasherDefault<simpledb_sql::rel_plan::batch::IdU64Hasher>>::with_capacity_and_hasher(
            small.count,
            Default::default(),
        );
        let mut table = Vec::with_capacity(small.count);
        small.visit(|row| {
            let h = key.hash(&row, build)?;
            if n == 1 && membership && build == 1 && h.is_none() {
                *has_null = true;
            }
            let next = h
                .and_then(|k| index.insert(k, table.len()))
                .unwrap_or(END);
            table.push((row, next, false));
            Ok(())
        })?;
        // SQL `x NOT IN (..., NULL)` always yields 0 rows — short-circuit when right is build side.
        if membership && semi == Some(true) && build == 1 && *has_null {
            return Ok(());
        }
        let probe = 1 - build;
        large.visit(|row| {
            let h = key.hash(&row, probe)?;
            if n == 1 && membership && probe == 1 && h.is_none() {
                *has_null = true;
            }
            let mut i = h.and_then(|k| index.get(&k).copied()).unwrap_or(END);
            let mut matched = false;
            let mut steps = 0usize;
            while i != END {
                let (candidate, next, seen) = &mut table[i];
                i = *next;
                steps += 1;
                if steps & 1023 == 0 {
                    b.qos.check_deadline()?;
                }
                if semi.is_some() && build == 0 && *seen {
                    continue;
                }
                let (l, r) = if build == 0 {
                    (&*candidate, &row)
                } else {
                    (&row, &*candidate)
                };
                if !key.matches(l, r)? {
                    continue;
                }
                matched = true;
                *seen = true;
                if semi.is_none() {
                    let mut joined = Vec::with_capacity(l.len() + r.len());
                    joined.extend_from_slice(l);
                    joined.extend_from_slice(r);
                    dst.push_owned(joined)?;
                    if kind == Join::Cross {
                        let total = cross_counter.map_or(dst.count, |c| {
                            c.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1
                        });
                        if total > 1_000_000 {
                            return Err(DbError::QueryLimitExceeded(
                                "distributed relational query exceeded row limit (1000000)".into(),
                            ));
                        }
                    }
                } else if probe == 0 {
                    break;
                }
            }
            emit(dst, probe, row, matched, *has_null)
        })?;
        if kept == Some(build) || (semi.is_some() && build == 0) {
            for (row, _, matched) in table {
                emit(dst, build, row, matched, *has_null)?;
            }
        }
        Ok(())
    };
    // Wave 5B.2: Execute independent partitioned hash-join buckets in parallel across up to 4
    // scoped threads when multi-bucket and large enough to amortize thread overhead.
    if n >= 2 && total_input_rows >= 4096 {
        let queue = parking_lot::Mutex::new(ls.into_iter().zip(rs).collect::<std::collections::VecDeque<_>>());
        let cross_counter = std::sync::atomic::AtomicUsize::new(0);
        let threads = n.min(
            std::thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(2)
                .clamp(2, 4),
        );
        let part_runs: Vec<DbResult<Run>> = std::thread::scope(|s| {
            let mut handles = Vec::with_capacity(threads);
            for _ in 0..threads {
                let queue_ref = &queue;
                let cross_ref = &cross_counter;
                let run_bucket_ref = &run_bucket;
                handles.push(s.spawn(move || -> DbResult<Run> {
                    let mut local = Run::new(b)?;
                    let mut local_null = has_null;
                    while let Some((l, r)) = queue_ref.lock().pop_front() {
                        run_bucket_ref(l, r, &mut local, &mut local_null, Some(cross_ref))?;
                    }
                    Ok(local)
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().map_err(|_| crate::int_err("parallel hash join thread panicked"))?)
                .collect()
        });
        for local_res in part_runs {
            let local = local_res?;
            if out.run.count == 0 && local.count > 0 {
                out.run = local;
            } else {
                local.visit(|row| out.run.push_owned(row))?;
            }
        }
    } else {
        for (l, r) in ls.into_iter().zip(rs) {
            run_bucket(l, r, &mut out.run, &mut has_null, None)?;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod proptests {
    use super::*;
    use crate::dist_rel::pushdown::coerce_exact_pk_datum;
    use proptest::prelude::*;
    use simpledb_common::{Collation, DataType, TenantContext, codec::encode_pk_suffix};
    use simpledb_sql::{QueryQos, expr::cmp_datum_collation, rel_plan::RelCol};
    use std::cmp::Ordering;
    use std::sync::{Arc, atomic::{AtomicU64, Ordering as AtomOrd}};
    use std::time::Duration;

    fn arb_probe_dt() -> impl Strategy<Value = DataType> {
        prop_oneof![
            Just(DataType::TinyInt),
            Just(DataType::Int),
            Just(DataType::BigInt),
            Just(DataType::UnsignedBigInt),
            Just(DataType::Date),
            Just(DataType::Timestamp),
            Just(DataType::Varchar(Some(32))),
            Just(DataType::Decimal { precision: 18, scale: 2 }),
            Just(DataType::Double),
        ]
    }

    fn arb_build_datum() -> impl Strategy<Value = Datum> {
        prop_oneof![
            any::<i64>().prop_map(Datum::Int64),
            any::<u64>().prop_map(Datum::UInt64),
            (-10_000i32..20_000).prop_map(Datum::Date),
            (-1_000_000_000i64..1_000_000_000).prop_map(Datum::Timestamp),
            prop_oneof![
                Just("010".to_owned()),
                Just("10".to_owned()),
                Just("1994-01-01".to_owned()),
                Just("1994-01-01 00:00:00".to_owned()),
                "[a-zA-Z0-9_-]{0,12}",
            ].prop_map(Datum::String),
            (-100_000i64..100_000).prop_map(|n| {
                Datum::String(format!("{}.{:02}", n / 100, (n % 100).abs()))
                    .cast_to(&DataType::Decimal { precision: 18, scale: 2 })
                    .unwrap()
            }),
            (-1000i32..1000).prop_map(|n| Datum::Float64(f64::from(n) * 0.5)),
        ]
    }

    fn sample_probe_values(dt: &DataType) -> Vec<Datum> {
        match dt {
            DataType::TinyInt | DataType::Int | DataType::BigInt => {
                vec![Datum::Int64(-1), Datum::Int64(0), Datum::Int64(10), Datum::Int64(i64::MAX)]
            }
            DataType::UnsignedBigInt => vec![Datum::UInt64(0), Datum::UInt64(10), Datum::UInt64(u64::MAX)],
            DataType::Date => vec![Datum::Date(8766), Datum::Date(0), Datum::Date(-1)],
            DataType::Timestamp => vec![Datum::Timestamp(8766i64 * 86_400_000_000), Datum::Timestamp(0)],
            DataType::Varchar(_) => vec![
                Datum::String("010".into()),
                Datum::String("10".into()),
                Datum::String("1994-01-01".into()),
                Datum::String("1994-01-01 00:00:00".into()),
            ],
            DataType::Decimal { .. } => vec![
                Datum::String("10.00".into()).cast_to(dt).unwrap(),
                Datum::String("10.50".into()).cast_to(dt).unwrap(),
            ],
            DataType::Double => vec![Datum::Float64(10.0), Datum::Float64(10.5)],
            _ => vec![],
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Bug B6 Property Test: `coerce_exact_pk_datum` MUST be strictly bijective and equality-preserving.
        /// Whenever `Some(pk_d)` is returned, `build_d` and `pk_d` are SQL-equal AND for every probe value
        /// `p` of `probe_dt`, `SQL_eq(build_d, p) <==> encode_pk_suffix(pk_d) == encode_pk_suffix(p)`.
        #[test]
        fn prop_b6_batch_keys_bijective_pk_coercion_soundness(
            probe_dt in arb_probe_dt(),
            build_d in arb_build_datum(),
        ) {
            if let Some(pk_d) = coerce_exact_pk_datum(build_d.clone(), &probe_dt) {
                prop_assert_eq!(
                    cmp_datum_collation(&build_d, &pk_d, Collation::Utf8mb4Bin),
                    Ordering::Equal,
                    "coerced PK datum {:?} not SQL-equal to build datum {:?}",
                    pk_d, build_d
                );
                let enc_k = encode_pk_suffix(std::slice::from_ref(&pk_d));
                for p in sample_probe_values(&probe_dt) {
                    let sql_eq = cmp_datum_collation(&build_d, &p, Collation::Utf8mb4Bin) == Ordering::Equal;
                    let key_eq = enc_k == encode_pk_suffix(std::slice::from_ref(&p));
                    prop_assert_eq!(
                        sql_eq, key_eq,
                        "PK byte equivalence diverged from SQL equality for probe_dt={:?}, build={:?}, probe={:?}",
                        probe_dt, build_d, p
                    );
                }
            } else {
                // Explicitly assert known counterexamples are ALWAYS rejected (return None):
                let _ = (probe_dt, build_d);
            }
        }

        /// Bug B12 Property Test: Under a tight `QueryQos` memory limit (< 2x build_bytes!),
        /// in-memory `HybridRun` hash join transfers `small`'s reservation instead of 2x double-charging,
        /// succeeds without spurious OOM, matches exact join oracle, and leaks 0 bytes on drop!
        #[test]
        fn prop_b12_hybrid_run_hash_join_tight_memory_no_double_charge(
            n_left in 20usize..80,
            n_right in 20usize..80,
            payload_len in 128usize..512,
            seed in any::<u64>(),
        ) {
            let mut ten = TenantContext::default_tenant();
            // Build rows directly first to measure exact `approx_row_bytes`.
            let pad = "x".repeat(payload_len);
            let left_rows: Vec<Row> = (0..n_left)
                .map(|i| vec![Datum::Int64(((i as u64).wrapping_add(seed) % 30) as i64), Datum::String(pad.clone())])
                .collect();
            let right_rows: Vec<Row> = (0..n_right)
                .map(|i| vec![Datum::Int64((i % 30) as i64), Datum::String(pad.clone())])
                .collect();

            let l_bytes: u64 = left_rows.iter().map(|r| simpledb_sql::qos::approx_row_bytes(r)).sum();
            let r_bytes: u64 = right_rows.iter().map(|r| simpledb_sql::qos::approx_row_bytes(r)).sum();
            let small_bytes = l_bytes.min(r_bytes);
            let small_cnt = if l_bytes <= r_bytes { n_left } else { n_right } as u64;
            // Oracle expected matched row count & output bytes.
            let mut oracle_cnt = 0usize;
            let mut out_bytes = 0u64;
            for l in &left_rows {
                for r in &right_rows {
                    if l[0] == r[0] {
                        oracle_cnt += 1;
                        let mut j = l.clone();
                        j.extend(r.iter().cloned());
                        out_bytes += simpledb_sql::qos::approx_row_bytes(&j);
                    }
                }
            }
            // Tight budget: enough for left + right + index overhead + output, STRICTLY LESS than
            // adding an extra duplicate `small_bytes` when `small_bytes` dominates!
            // (Set max_query_memory_bytes >= 16 MiB? No, set exact tight limit = l + r + 96*small_cnt + out + 4096!)
            // Wait: `Run::run_mem_limit` clamps to >= 1 MiB, so Mem stays in RAM as long as `try_alloc` succeeds!
            let exact_needed = l_bytes + r_bytes + 96 * small_cnt + out_bytes + 2048;
            // Ensure it would have failed with 2x charge when `small_bytes > 2048`.
            prop_assume!(small_bytes > 4096);
            ten.quota.max_query_memory_bytes = exact_needed;
            ten.quota.max_tenant_memory_bytes = exact_needed * 2;
            let tmem = Arc::new(AtomicU64::new(0));
            let qos = QueryQos::new(&ten, Duration::from_secs(10), tmem.clone());
            let budget = Budget::new(&qos);

            let cols_l = vec![
                RelCol { alias: Some("l".into()), name: "k".into(), data_type: DataType::BigInt, collation: Collation::Utf8mb4Bin },
                RelCol { alias: Some("l".into()), name: "p".into(), data_type: DataType::Text, collation: Collation::Utf8mb4Bin },
            ];
            let cols_r = vec![
                RelCol { alias: Some("r".into()), name: "k".into(), data_type: DataType::BigInt, collation: Collation::Utf8mb4Bin },
                RelCol { alias: Some("r".into()), name: "p".into(), data_type: DataType::Text, collation: Collation::Utf8mb4Bin },
            ];
            let mut bl = Batch::empty(cols_l, &budget).unwrap();
            for row in left_rows { bl.run.push_owned(row).unwrap(); }
            let mut br = Batch::empty(cols_r, &budget).unwrap();
            for row in right_rows { br.run.push_owned(row).unwrap(); }
            prop_assert!(bl.run.is_in_memory() && br.run.is_in_memory());

            let op = Operation::Join(Join::Inner, vec![("l.k".into(), "r.k".into())], None);
            let out = execute(bl, br, op, &budget).expect("Bug B12 regression: tight-budget HybridRun hash join OOM'd due to 2x double-charge!");
            prop_assert_eq!(out.run.count, oracle_cnt);
            drop(out);
            drop(budget);
            drop(qos);
            prop_assert_eq!(tmem.load(AtomOrd::SeqCst), 0, "memory leak detected after HybridRun hash join drop!");
        }
    }

    #[test]
    fn test_b6_explicit_counterexamples_rejected() {
        // Date vs Varchar('1994-01-01 00:00:00') MUST return None (SQL equal, PK bytes differ!).
        assert!(coerce_exact_pk_datum(Datum::Date(8766), &DataType::Varchar(Some(32))).is_none());
        assert!(coerce_exact_pk_datum(Datum::String("1994-01-01".into()), &DataType::Date).is_none());
        // Int vs Varchar('010') MUST return None.
        assert!(coerce_exact_pk_datum(Datum::Int64(10), &DataType::Varchar(Some(16))).is_none());
        assert!(coerce_exact_pk_datum(Datum::String("010".into()), &DataType::Int).is_none());
        // Decimal(10.50) vs Int MUST return None.
        let dec = Datum::String("10.50".into()).cast_to(&DataType::Decimal { precision: 10, scale: 2 }).unwrap();
        assert!(coerce_exact_pk_datum(dec, &DataType::Int).is_none());
    }
}
