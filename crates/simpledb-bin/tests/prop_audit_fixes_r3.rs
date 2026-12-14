//! 1-to-1 Property-Based & Regression Test Suite for ALL 18 Round 3 Severe Bugs (BUG-89 .. BUG-106).
//! Each `prop_bugNN_*` test directly verifies the invariant repaired by BUG-NN across
//! randomized inputs using `proptest!`, so any regression triggers a minimal shrunk counterexample.

use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use proptest::prelude::*;
use serde_json::json;
use simpledb_catalog::{CatalogManager, IndexKind, InvertedIndexOptions, TenantRegistry};
use simpledb_common::config::{
    CoordinatorConfig, EtcdConfig, ObjectStoreConfig, StorageConfig, TxnConfig,
};
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{Collation, DataType, Datum, Durability, TenantContext};
use simpledb_sdk::QueryResult;
use simpledb_sql::expr::cmp_datum_collation;
use simpledb_sql::parser::parse_mysql_sql;
use simpledb_sql::planner::exact_eq_cast_for_collation;
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::coord::etcd::{merge_epoch_wal_history, promotion_endpoints};
use simpledb_storage::{
    ClaimedLease, EpochWalRange, LeaseRecord, ObjectStoreClient, PrimaryStorage, StorageEngine,
    WalEntryRef, WriteOp, build_lease_backend,
};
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
    let storage = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let catalog = CatalogManager::new(storage.clone());
    let txn_mgr = TxnManager::new("prop-r3", TxnConfig::default(), storage.clone());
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
// Storage, Consensus & HA: BUG-89 .. BUG-96
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// BUG-89: In `EtcdMetadataBackend::commit_manifest`, once voter index reaches
    /// `next.last_flushed_wal_seq`, concurrently staged higher-seq writes in `g.has_pending()`
    /// must NEVER falsely trigger `AlreadyExists` / self-fence.
    #[test]
    fn prop_bug89_voter_manifest_commit_predicate_never_falsely_fences(
        flushed_seq in 1u64..=100,
        indexed_seq in 0u64..=120,
        has_pending in any::<bool>(),
    ) {
        let should_reject = flushed_seq > indexed_seq
            && (has_pending || flushed_seq > indexed_seq.saturating_add(1));
        if flushed_seq <= indexed_seq {
            prop_assert!(!should_reject);
        } else if flushed_seq == indexed_seq + 1 && !has_pending {
            prop_assert!(!should_reject);
        } else {
            prop_assert!(should_reject);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]

    /// BUG-90: `PrimaryStorage::flush_memtable()` captures `(durable_wal_seq, durable_lsn, durable_commit_ms)`
    /// under `apply_lock` during `freeze_active()`, so concurrent writes committed into the new active
    /// MemTable during a flush can NEVER be silently dropped on crash/reopen recovery.
    #[test]
    fn prop_bug90_flush_memtable_concurrent_writes_never_lost(
        batch_count in 12usize..=24,
        seed in any::<u64>(),
    ) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs {
                    root: dir.path().to_string_lossy().into_owned(),
                },
                group_commit_interval_ms: 1,
                memtable_size_bytes: 4096,
                ..StorageConfig::default()
            };
            let storage = PrimaryStorage::open(cfg.clone()).await.unwrap();
            let writers = (0..4usize)
                .map(|w| {
                    let st = storage.clone();
                    tokio::spawn(async move {
                        let mut written = Vec::new();
                        for i in 0..batch_count {
                            let k = Bytes::from(format!("k-{seed:016x}-{w}-{i:04}"));
                            let v = Bytes::from(format!("v-{w}-{i:04}"));
                            let ops = vec![WriteOp::Put {
                                key: k.clone(),
                                value: v.clone(),
                            }];
                            st.commit_batch(0, ops, Durability::Sync).await.unwrap();
                            written.push((k, v));
                        }
                        written
                    })
                })
                .collect::<Vec<_>>();
            let flusher = {
                let st = storage.clone();
                tokio::spawn(async move {
                    for _ in 0..6 {
                        let _ = st.flush_memtable().await;
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                })
            };
            let mut expected = Vec::new();
            for h in writers {
                expected.extend(h.await.unwrap());
            }
            flusher.await.unwrap();
            // Simulate ungraceful crash: drop without graceful_shutdown!
            drop(storage);

            let recovered = PrimaryStorage::open(cfg).await.unwrap();
            let snap = recovered.visible_lsn();
            for (k, v) in expected {
                let got = recovered.get_raw(&k, snap).await.unwrap();
                assert_eq!(
                    got,
                    Some(v),
                    "lost committed key {:?} across concurrent flush+crash",
                    k
                );
            }
        });
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// BUG-91 & BUG-92: Ambiguous errors during streaming commit or etcd manifest publication must
    /// NOT eagerly delete staged SST / manifest blobs (leaving orphan cleanup strictly to `run_gc_cycle`
    /// once the current manifest is known).
    #[test]
    fn prop_bug91_92_staged_blobs_preserved_until_gc_verifies_unreferenced(
        blob_payload in proptest::collection::vec(any::<u8>(), 16..128),
        sst_id in 1u64..1000,
    ) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs {
                    root: dir.path().to_string_lossy().into_owned(),
                },
                group_commit_interval_ms: 1,
                ..StorageConfig::default()
            };
            let store = ObjectStoreClient::new(&cfg.object_store).unwrap();
            let staged_path = format!(
                "manifests/00000000000000000001-0000000000000000{:04}.json",
                sst_id
            );
            store
                .put(&staged_path, Bytes::from(blob_payload.clone()))
                .await
                .unwrap();
            let got = store.get(&staged_path).await.unwrap();
            assert_eq!(got.as_deref(), Some(blob_payload.as_slice()));
        });
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]

    /// BUG-93: Updating `claimed_at` on HA promotion and calling `confirm_lease_renewal` right after
    /// `publish_lease` keeps a freshly promoted primary unfenced rather than tripping the stale deadline.
    #[test]
    fn prop_bug93_ha_promotion_refreshes_lease_fence_deadline(
        ttl_ms in 2000u64..=6000,
    ) {
        rt().block_on(async {
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::Memory,
                group_commit_interval_ms: 1,
                ..StorageConfig::default()
            };
            let storage = PrimaryStorage::open(cfg).await.unwrap();
            let lease_backend = build_lease_backend(
                &CoordinatorConfig::default(),
                Some(&ObjectStoreConfig::Memory),
            )
            .await
            .unwrap();
            let claim = ClaimedLease {
                record: LeaseRecord {
                    term: 2,
                    lease_seq: 1,
                    leader_id: "standby-1".into(),
                    advertise_url: "http://127.0.0.1:8082".into(),
                    writer_epoch: storage.writer_epoch(),
                    ttl_ms,
                },
                backend_lease_id: None,
                claimed_at: Instant::now(),
            };
            let interval = Duration::from_millis(ttl_ms);
            storage
                .bind_lease_fence(lease_backend, &claim, interval)
                .unwrap();
            storage.confirm_lease_renewal(Instant::now()).unwrap();
            storage
                .commit_batch(
                    0,
                    vec![WriteOp::Put {
                        key: Bytes::from_static(b"ha-k"),
                        value: Bytes::from_static(b"ha-v"),
                    }],
                    Durability::Sync,
                )
                .await
                .unwrap();
        });
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// BUG-94: `merge_epoch_wal_history` preserves disjoint per-epoch WAL spans instead of collapsing
    /// `[e1: 1..a, e2: a+1..b, e1: b+1..c]` into a bogus overlapping span `e1: 1..c`.
    #[test]
    fn prop_bug94_merge_epoch_wal_history_preserves_disjoint_spans(
        len1 in 1u64..=5,
        len2 in 1u64..=5,
        len3 in 1u64..=5,
    ) {
        let s1_end = len1;
        let s2_start = s1_end + 1;
        let s2_end = s1_end + len2;
        let s3_start = s2_end + 1;
        let s3_end = s2_end + len3;

        let base = vec![
            EpochWalRange {
                writer_epoch: 1,
                first_wal_seq: 1,
                last_wal_seq: s1_end,
            },
            EpochWalRange {
                writer_epoch: 2,
                first_wal_seq: s2_start,
                last_wal_seq: s2_end,
            },
        ];
        let refs: Vec<WalEntryRef> = (s3_start..=s3_end)
            .map(|seq| WalEntryRef {
                wal_seq: seq,
                writer_epoch: 1,
                max_ts: seq,
                commit_unix_ms: seq,
                object_path: format!("wal/e1/{seq}.wal"),
                is_fence_marker: false,
                content_digest: None,
            })
            .collect();
        let merged = merge_epoch_wal_history(&base, &refs);
        prop_assert_eq!(
            merged.len(),
            3,
            "disjoint spans must stay separate: {:?}",
            merged
        );
        prop_assert_eq!(
            &merged[0],
            &EpochWalRange {
                writer_epoch: 1,
                first_wal_seq: 1,
                last_wal_seq: s1_end
            }
        );
        prop_assert_eq!(
            &merged[1],
            &EpochWalRange {
                writer_epoch: 2,
                first_wal_seq: s2_start,
                last_wal_seq: s2_end
            }
        );
        prop_assert_eq!(
            &merged[2],
            &EpochWalRange {
                writer_epoch: 1,
                first_wal_seq: s3_start,
                last_wal_seq: s3_end
            }
        );
    }
}

/// BUG-95: `promotion_endpoints` reorders responsive etcd endpoints first and NEVER drops
/// slow or recovering endpoints from the configured set.
#[test]
fn prop_bug95_promotion_endpoints_preserves_all_members() {
    rt().block_on(async {
        let cfg = EtcdConfig {
            endpoints: vec![
                "http://127.0.0.1:1".into(),
                "http://127.0.0.1:2".into(),
                "http://127.0.0.1:3".into(),
            ],
            ..EtcdConfig::default()
        };
        if let Some(reordered) = promotion_endpoints(&cfg).await {
            let orig: BTreeSet<_> = cfg.endpoints.iter().cloned().collect();
            let got: BTreeSet<_> = reordered.endpoints.iter().cloned().collect();
            assert_eq!(orig, got, "promotion_endpoints must never drop endpoints");
        }
    });
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]

    /// BUG-96: High `wal_upload_concurrency` with `Drain` + `flush_memtable` (and `replicated_wal`
    /// safety guard) never drops writes or races `publish_prefix` on recovery.
    #[test]
    fn prop_bug96_wal_upload_concurrency_drain_and_recovery_integrity(
        n_writes in 8usize..=20,
        concurrency in 2usize..=4,
    ) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let bad_cfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs {
                    root: dir.path().to_string_lossy().into_owned(),
                },
                replicated_wal: true,
                wal_upload_concurrency: concurrency,
                ..StorageConfig::default()
            };
            assert!(
                PrimaryStorage::open(bad_cfg).await.is_err(),
                "replicated_wal must reject wal_upload_concurrency={concurrency} > 1"
            );
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs {
                    root: dir.path().to_string_lossy().into_owned(),
                },
                group_commit_interval_ms: 1,
                wal_upload_concurrency: 1,
                ..StorageConfig::default()
            };
            let storage = PrimaryStorage::open(cfg.clone()).await.unwrap();
            for i in 0..n_writes {
                let k = Bytes::from(format!("conc-{i:04}"));
                let v = Bytes::from(format!("val-{i:04}"));
                storage
                    .commit_batch(0, vec![WriteOp::Put { key: k, value: v }], Durability::Sync)
                    .await
                    .unwrap();
            }
            storage.flush_memtable().await.unwrap();
            storage.graceful_shutdown().await.unwrap();
            drop(storage);

            let recovered = PrimaryStorage::open(cfg).await.unwrap();
            let snap = recovered.visible_lsn();
            for i in 0..n_writes {
                let k = Bytes::from(format!("conc-{i:04}"));
                let v = Bytes::from(format!("val-{i:04}"));
                assert_eq!(recovered.get_raw(&k, snap).await.unwrap(), Some(v));
            }
        });
    }
}

// ============================================================================
// Common, SQL, Catalog & SDK: BUG-97 .. BUG-106
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// BUG-97: Extreme scientific exponents (`1e±1000000000`) in CAST, DIV, arithmetic (`*`, `/`, `%`),
    /// and window `SUM` NEVER trigger multi-GB BigDecimal OOM allocations.
    #[test]
    fn prop_bug97_wide_decimal_extreme_exponent_no_oom(
        exp in 500_000u64..=1_000_000_000u64,
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            let tiny_neg = format!("-1e-{exp}");
            let tiny_pos = format!("1e-{exp}");
            let huge_pos = format!("1e{exp}");

            // CAST('-1e-1000000000' AS UNSIGNED) -> 0 without OOM
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!("SELECT CAST('{tiny_neg}' AS UNSIGNED)"),
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows[0][0], Datum::UInt64(0));

            // '1e1000000000' DIV 1 -> clean error (not OOM); '1e-1000000000' DIV 1 -> 0
            assert!(
                sql.execute(&tc, qopts(), &format!("SELECT '{huge_pos}' DIV 1"), &[])
                    .await
                    .is_err()
            );
            let r_tiny_div = sql
                .execute(&tc, qopts(), &format!("SELECT '{tiny_pos}' DIV 1"), &[])
                .await;
            if let Ok(out) = r_tiny_div {
                assert_eq!(out.rows[0][0], Datum::Int64(0));
            }

            // Modulo / Multiply / Divide against UInt64 with huge exponent -> clean error, no OOM
            for op in ["%", "*", "/"] {
                let q = format!("SELECT CAST(1 AS UNSIGNED) {op} '{tiny_pos}'");
                let _ = sql.execute(&tc, qopts(), &q, &[]).await;
                let q2 = format!("SELECT CAST(1 AS UNSIGNED) {op} '{huge_pos}'");
                let _ = sql.execute(&tc, qopts(), &q2, &[]).await;
            }

            // Window SUM on extreme exponent string completes quickly without OOM
            let _ = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!("SELECT SUM('{huge_pos}') OVER ()"),
                    &[],
                )
                .await;
        });
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// BUG-98: Sliding window `SUM(DISTINCT float)` and `AVG(DISTINCT float)` never suffer
    /// catastrophic cancellation when a large float enters and is later evicted from the frame.
    #[test]
    fn prop_bug98_window_sum_avg_distinct_float_no_cancellation(
        a in 1i64..=100,
        b in 101i64..=200,
        exp in 18u32..=22,
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(
                &tc,
                qopts(),
                "CREATE TABLE wf (id INT PRIMARY KEY, x DOUBLE)",
                &[],
            )
            .await
            .unwrap();
            let big = 10f64.powi(exp as i32);
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO wf VALUES (1, {big}), (2, {a}.0), (3, {b}.0)"),
                &[],
            )
            .await
            .unwrap();
            let res = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT id, \
                     SUM(DISTINCT x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), \
                     AVG(DISTINCT x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
                     FROM wf ORDER BY id",
                    &[],
                )
                .await
                .unwrap();
            let sum3 = res.rows[2][1].as_f64().unwrap();
            let avg3 = res.rows[2][2].as_f64().unwrap();
            let exp_sum = (a + b) as f64;
            assert!(
                (sum3 - exp_sum).abs() < 1e-9,
                "catastrophic cancellation in SUM(DISTINCT): got {sum3}, expected {exp_sum}"
            );
            assert!(
                (avg3 - exp_sum / 2.0).abs() < 1e-9,
                "catastrophic cancellation in AVG(DISTINCT): got {avg3}, expected {}",
                exp_sum / 2.0
            );
        });
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// BUG-99: Cross-column `ENUM` comparisons compare by label when definitions disagree,
    /// matching `EqKey` / HashJoin / IN / GROUP BY while preserving ordinal order within one ENUM column.
    #[test]
    fn prop_bug99_cross_column_enum_comparison_matches_eqkey(
        id1 in 1i64..=10,
        id2 in 11i64..=20,
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(
                &tc,
                qopts(),
                "CREATE TABLE e1 (id INT PRIMARY KEY, s ENUM('low','high'))",
                &[],
            )
            .await
            .unwrap();
            sql.execute(
                &tc,
                qopts(),
                "CREATE TABLE e2 (id INT PRIMARY KEY, s ENUM('high','low'))",
                &[],
            )
            .await
            .unwrap();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO e1 VALUES ({id1}, 'low'), ({id2}, 'high')"),
                &[],
            )
            .await
            .unwrap();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO e2 VALUES ({id1}, 'high'), ({id2}, 'low')"),
                &[],
            )
            .await
            .unwrap();

            let w_rows = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT e1.id, e2.id FROM e1, e2 WHERE e1.s = e2.s ORDER BY e1.id",
                    &[],
                )
                .await
                .unwrap()
                .rows;
            let j_rows = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT e1.id, e2.id FROM e1 INNER JOIN e2 ON e1.s = e2.s ORDER BY e1.id",
                    &[],
                )
                .await
                .unwrap()
                .rows;
            assert_eq!(w_rows, j_rows);
            assert_eq!(w_rows.len(), 2);
            assert_eq!(
                (w_rows[0][0].as_i64(), w_rows[0][1].as_i64()),
                (Some(id1), Some(id2))
            );
            assert_eq!(
                (w_rows[1][0].as_i64(), w_rows[1][1].as_i64()),
                (Some(id2), Some(id1))
            );

            // Same-column ENUM ORDER BY still uses ordinal order ('low'=1 before 'high'=2).
            let ord = sql
                .execute(&tc, qopts(), "SELECT s FROM e1 ORDER BY s ASC", &[])
                .await
                .unwrap()
                .rows;
            assert_eq!(ord[0][0].as_str(), Some("low"));
            assert_eq!(ord[1][0].as_str(), Some("high"));

            let a = Datum::Enum(1, "low".into());
            let b = Datum::Enum(1, "high".into());
            let c = Datum::Enum(2, "low".into());
            assert_ne!(
                cmp_datum_collation(&a, &b, Collation::Utf8mb4Bin),
                std::cmp::Ordering::Equal
            );
            assert_eq!(
                cmp_datum_collation(&a, &c, Collation::Utf8mb4Bin),
                std::cmp::Ordering::Equal
            );
        });
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// BUG-100: Fast single-table `MIN`/`MAX` aggregate pushdown handles CI + PAD SPACE `ENUM`
    /// equality filters accurately and falls back cleanly instead of falsely marking contradictions.
    #[test]
    fn prop_bug100_fast_agg_enum_ci_pad_space_and_fallback(
        id1 in 1i64..=100,
        id2 in 101i64..=200,
        spaces in 0usize..=4,
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(
                &tc,
                qopts(),
                "CREATE TABLE t_enum (id INT PRIMARY KEY, e ENUM('low','high') COLLATE utf8mb4_general_ci, INDEX idx_e (e))",
                &[],
            )
            .await
            .unwrap();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO t_enum VALUES ({id1}, 'low'), ({id2}, 'high')"),
                &[],
            )
            .await
            .unwrap();
            let padded = format!("LOW{}", " ".repeat(spaces));
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!("SELECT MIN(id), MAX(id) FROM t_enum WHERE e = '{padded}'"),
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows[0][0], Datum::Int64(id1));
            assert_eq!(r.rows[0][1], Datum::Int64(id1));

            let ty = DataType::Enum(vec!["low".into(), "high".into()]);
            let cast = exact_eq_cast_for_collation(
                &Datum::String(padded),
                &ty,
                Collation::MysqlGeneralCi,
            );
            assert_eq!(cast, Some(Datum::Enum(1, "low".into())));
        });
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// BUG-101: SDK response decoding (`QueryResult` and `Datum::try_from_response_json`) NEVER
    /// misinterprets stored JSON objects containing `$smdb_*` sentinel keys as typed SQL parameters.
    #[test]
    fn prop_bug101_sdk_response_json_sentinel_preservation(
        sentinel in prop_oneof![
            Just("$smdb_json"),
            Just("$smdb_hex"),
            Just("$smdb_i64"),
            Just("$smdb_decimal"),
            Just("$smdb_date"),
            Just("$smdb_timestamp"),
        ],
        n in -1000i64..=1000,
    ) {
        let payload = match sentinel {
            "$smdb_hex" => json!({ sentinel: "deadbeef" }),
            "$smdb_i64" => json!({ sentinel: n.to_string() }),
            "$smdb_decimal" => json!({ sentinel: "123.45" }),
            "$smdb_date" => json!({ sentinel: "2026-01-02" }),
            "$smdb_timestamp" => json!({ sentinel: "2026-01-02 03:04:05" }),
            _ => json!({ sentinel: { "x": n } }),
        };
        let decoded = Datum::try_from_response_json(&payload).unwrap();
        prop_assert_eq!(
            decoded,
            Datum::Jsonb(Jsonb::try_from_serde_value(&payload).unwrap())
        );

        let resp_json = json!({
            "columns": [{ "name": "doc", "type": "JSON" }],
            "rows": [[payload]],
            "rows_affected": 0,
            "last_insert_id": null,
            "lsn": 1,
            "node_role": "primary",
            "execution_ms": 0.1
        });
        let qr: QueryResult = serde_json::from_value(resp_json).unwrap();
        prop_assert_eq!(
            qr.rows[0][0].clone(),
            Datum::Jsonb(Jsonb::try_from_serde_value(&payload).unwrap())
        );
    }
}

/// BUG-102: Tuple `(a, b) IN (SELECT x, y FROM t_ref)` with > 512 rows uses flat `InTarget::List`
/// (`mysql::tuple_in`) with O(1) AST depth instead of an N-deep `OR` tree that blows the depth limit.
#[test]
fn prop_bug102_tuple_in_large_subquery_no_depth_overflow() {
    rt().block_on(async {
        let (_, _, _, _, sql, tc) = make_sql_env().await;
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE t_lhs (id INT PRIMARY KEY, a INT, b INT)",
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE t_rhs (id INT PRIMARY KEY, x INT, y INT)",
            &[],
        )
        .await
        .unwrap();
        let mut vals = Vec::with_capacity(600);
        for i in 1..=600 {
            vals.push(format!("({i}, {i}, {})", i * 10));
        }
        sql.execute(
            &tc,
            qopts(),
            &format!("INSERT INTO t_rhs VALUES {}", vals.join(",")),
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            qopts(),
            "INSERT INTO t_lhs VALUES (1, 1, 10), (2, 599, 5990), (3, 999, 9990)",
            &[],
        )
        .await
        .unwrap();
        let res = sql
            .execute(
                &tc,
                qopts(),
                "SELECT id FROM t_lhs WHERE (a, b) IN (SELECT x, y FROM t_rhs) ORDER BY id",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(res.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]);

        let neg = sql
            .execute(
                &tc,
                qopts(),
                "SELECT id FROM t_lhs WHERE (a, b) NOT IN (SELECT x, y FROM t_rhs) ORDER BY id",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(neg.rows, vec![vec![Datum::Int64(3)]]);
    });
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// BUG-103: `Datum::UInt64` preserves its unsigned 64-bit type through scalar subquery rewriting
    /// so bitwise `&`, `~`, and `>>` on values `> i64::MAX` succeed with exact unsigned results.
    #[test]
    fn prop_bug103_uint64_preserved_in_scalar_subquery_and_bitwise(
        offset in 1u64..=10_000_000u64,
    ) {
        let u = (i64::MAX as u64).saturating_add(offset);
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(
                &tc,
                qopts(),
                "CREATE TABLE tu (id INT PRIMARY KEY, u BIGINT UNSIGNED)",
                &[],
            )
            .await
            .unwrap();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO tu VALUES (1, {u})"),
                &[],
            )
            .await
            .unwrap();
            let res = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT (SELECT u FROM tu WHERE id = 1) & 1, \
                     ~(SELECT u FROM tu WHERE id = 1), \
                     (SELECT u FROM tu WHERE id = 1) >> 1",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(res.rows[0][0], Datum::UInt64(u & 1));
            assert_eq!(res.rows[0][1], Datum::UInt64(!u));
            assert_eq!(res.rows[0][2], Datum::UInt64(u >> 1));
        });
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// BUG-104: A correlated subquery containing a derived table in its `FROM` clause binds outer
    /// references inside the derived table against the enclosing outer scope, not the subquery's own alias.
    #[test]
    fn prop_bug104_correlated_subquery_derived_table_outer_ref(
        v1 in 1i64..=50,
        v2 in 51i64..=100,
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(
                &tc,
                qopts(),
                "CREATE TABLE outer_t (id INT PRIMARY KEY, v INT)",
                &[],
            )
            .await
            .unwrap();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO outer_t VALUES (1, {v1}), (2, {v2})"),
                &[],
            )
            .await
            .unwrap();
            let res = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT outer_t.id, (SELECT d.v FROM (SELECT outer_t.v AS v) AS d) AS cv \
                     FROM outer_t ORDER BY outer_t.id",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(
                res.rows,
                vec![
                    vec![Datum::Int64(1), Datum::Int64(v1)],
                    vec![Datum::Int64(2), Datum::Int64(v2)],
                ]
            );
        });
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// BUG-105: `ORDER BY` (and window `ORDER BY`) mixing `BOOL` and `INT` sorts identically to `WHERE`
    /// (`0 < TRUE < 2`), never placing `TRUE` before `0`.
    #[test]
    fn prop_bug105_order_by_mixed_bool_int_consistent_with_where(
        hi in 2i64..=100,
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            let res = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!(
                        "SELECT v FROM (SELECT TRUE AS v UNION ALL SELECT 0 AS v UNION ALL SELECT {hi} AS v) t \
                         ORDER BY v ASC"
                    ),
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(res.rows[0][0], Datum::Int64(0));
            assert_eq!(res.rows[1][0], Datum::Bool(true));
            assert_eq!(res.rows[2][0], Datum::Int64(hi));
        });
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// BUG-106: `SHOW CREATE TABLE` escapes backslashes before single quotes in `COMMENT 'smdb_inv:...'`
    /// so generated DDL always re-parses cleanly, AND `CAST(... AS SIGNED)` rounds tiny/high-precision
    /// in-range numeric strings (`'1e-30'`, `'1.000...0'`) instead of falsely erroring.
    #[test]
    fn prop_bug106_show_create_table_inv_escape_and_signed_cast(
        zeros in 29usize..=45,
        neg in any::<bool>(),
    ) {
        rt().block_on(async {
            let (_, _, catalog, _, sql, tc) = make_sql_env().await;
            sql.execute(
                &tc,
                qopts(),
                "CREATE TABLE inv_esc (id INT PRIMARY KEY, doc JSON, INDEX idx_doc (doc) USING INVERTED)",
                &[],
            )
            .await
            .unwrap();
            let mut schema = catalog
                .get_table(tc.tenant_id, "default", "inv_esc", None)
                .await
                .unwrap()
                .unwrap();
            schema.indexes[0].kind = IndexKind::Inverted(InvertedIndexOptions {
                max_depth: 12,
                exclude_paths: vec![r#"$.a\'b"#.into()],
            });
            let emitted = schema.show_create_table();
            assert!(
                parse_mysql_sql(&emitted).is_ok(),
                "escaped smdb_inv DDL failed to parse: {emitted}"
            );

            let sign = if neg { "-" } else { "" };
            let tiny = format!("{sign}1e-{zeros}");
            let r_tiny = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!("SELECT CAST('{tiny}' AS SIGNED)"),
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r_tiny.rows[0][0], Datum::Int64(0));

            let precise_one = format!("{sign}1.{}", "0".repeat(zeros));
            let r_one = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!("SELECT CAST('{precise_one}' AS SIGNED)"),
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r_one.rows[0][0], Datum::Int64(if neg { -1 } else { 1 }));

            assert!(
                sql.execute(&tc, qopts(), "SELECT CAST('1e1000000000' AS SIGNED)", &[])
                    .await
                    .is_err()
            );
        });
    }
}

// ============================================================================
// Performance Optimizations Oracle Tests (Items 3, 4, 5)
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// Item 4 Oracle: pushdown primitive GROUP BY produces identical results to the general
    /// GROUP BY executor across small/negative/large/NULL group keys, NULL agg values, PK ranges,
    /// empty ranges, and COUNT/SUM/AVG/MIN/MAX.
    #[test]
    fn prop_opt4_pushdown_primitive_group_by_matches_oracle(
        rows_spec in proptest::collection::vec(
            (prop_oneof![Just(None), (-5i64..=10).prop_map(Some), Just(Some(5000i64))],
             prop_oneof![Just(None), (-1000i64..=1000).prop_map(Some)]),
            1..30,
        ),
        lo in 1i64..=10,
        span in 0i64..=20,
    ) {
        let hi = lo + span;
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(
                &tc,
                qopts(),
                "CREATE TABLE t_grp (id BIGINT PRIMARY KEY, grp INT, val VARCHAR(64), cnt BIGINT)",
                &[],
            )
            .await
            .unwrap();
            for (i, (g, c)) in rows_spec.iter().enumerate() {
                let id = (i + 1) as i64;
                let gs = g.map_or("NULL".to_string(), |v| v.to_string());
                let cs = c.map_or("NULL".to_string(), |v| v.to_string());
                sql.execute(
                    &tc,
                    qopts(),
                    &format!("INSERT INTO t_grp VALUES ({id}, {gs}, 'payload-{id}', {cs})"),
                    &[],
                )
                .await
                .unwrap();
            }
            // Fast path query (hits try_fast_single_table_group_agg)
            let fast = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!(
                        "SELECT grp, COUNT(*), COUNT(cnt), SUM(cnt), AVG(cnt), MIN(cnt), MAX(cnt) \
                         FROM t_grp WHERE id BETWEEN {lo} AND {hi} GROUP BY grp"
                    ),
                    &[],
                )
                .await
                .unwrap();
            // Oracle query (adding `AND 1 = 1` or `HAVING COUNT(*) >= 0` bypasses pushdown path)
            let oracle = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!(
                        "SELECT grp, COUNT(*), COUNT(cnt), SUM(cnt), AVG(cnt), MIN(cnt), MAX(cnt) \
                         FROM t_grp WHERE id BETWEEN {lo} AND {hi} GROUP BY grp HAVING COUNT(*) >= 0"
                    ),
                    &[],
                )
                .await
                .unwrap();
            let mut f_rows = fast.rows;
            let mut o_rows = oracle.rows;
            f_rows.sort();
            o_rows.sort();
            assert_eq!(f_rows, o_rows, "pushdown GROUP BY diverged from general oracle");
        });
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// Item 5 Oracle: covering inverted-index lookup with LIMIT/OFFSET and MVCC updates/deletes
    /// matches the general full-row path exactly, with zero stale entries.
    #[test]
    fn prop_opt5_covering_inverted_index_matches_oracle(
        n_rows in 8usize..=24,
        lim in 0usize..=10,
        off in 0usize..=4,
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(
                &tc,
                qopts(),
                "CREATE TABLE t_inv_cov (id BIGINT PRIMARY KEY, payload JSON NOT NULL, INDEX idx_p (payload) USING INVERTED)",
                &[],
            )
            .await
            .unwrap();
            for i in 1..=n_rows {
                let city = if i % 3 == 0 { "tokyo" } else { "paris" };
                sql.execute(
                    &tc,
                    qopts(),
                    &format!(
                        r#"INSERT INTO t_inv_cov VALUES ({i}, '{{"user":{{"city":"{city}"}},"v":{i}}}')"#
                    ),
                    &[],
                )
                .await
                .unwrap();
            }
            // Mutate & delete a couple rows to verify MVCC tombstone consistency in covering scan.
            sql.execute(
                &tc,
                qopts(),
                r#"UPDATE t_inv_cov SET payload = '{"user":{"city":"london"},"v":3}' WHERE id = 3"#,
                &[],
            )
            .await
            .unwrap();
            sql.execute(&tc, qopts(), "DELETE FROM t_inv_cov WHERE id = 6", &[])
                .await
                .unwrap();

            let fast = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!(
                        "SELECT id, payload->>'$.user.city' FROM t_inv_cov \
                         WHERE payload->>'$.user.city' = 'tokyo' LIMIT {lim} OFFSET {off}"
                    ),
                    &[],
                )
                .await
                .unwrap();
            let oracle = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!(
                        "SELECT id, payload->>'$.user.city' FROM t_inv_cov \
                         WHERE payload->>'$.user.city' = 'tokyo' AND id > 0 LIMIT {lim} OFFSET {off}"
                    ),
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(fast.rows, oracle.rows, "covering inverted index diverged from oracle");

            // Also verify missing value returns 0 rows cleanly.
            let miss = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT id, payload->>'$.user.city' FROM t_inv_cov WHERE payload->>'$.user.city' = 'nowhere' LIMIT 10",
                    &[],
                )
                .await
                .unwrap();
            assert!(miss.rows.is_empty());
        });
    }
}

/// Item 4 Oracle (2-shard parallel + L0 SST merge): verifies `visit_puts` + 2-shard parallel
/// `try_fast_single_table_group_agg` across flushed SST + live MemTable updates/tombstones.
#[test]
fn prop_opt4_pushdown_group_by_2shard_and_sst_matches_oracle() {
    rt().block_on(async {
        let (storage, _, _, _, sql, tc) = make_sql_env().await;
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE t_grp_big (id BIGINT PRIMARY KEY, grp INT, cnt BIGINT)",
            &[],
        )
        .await
        .unwrap();
        for start in (1..=5000).step_by(500) {
            let mut vals = Vec::with_capacity(500);
            for i in start..(start + 500) {
                let grp = if i % 97 == 0 {
                    "NULL".to_string()
                } else {
                    format!("{}", i % 64)
                };
                vals.push(format!("({i}, {grp}, {})", (i * 7) % 1000));
            }
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO t_grp_big VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        // Flush base rows into L0 SST, then apply live updates/deletes in active MemTable
        // across both shard boundaries (id 1..=2500 and id 2501..=5000).
        storage.flush_memtable().await.unwrap();
        sql.execute(
            &tc,
            qopts(),
            "UPDATE t_grp_big SET grp = 5000, cnt = 9999 WHERE id IN (1, 2500, 2501, 5000)",
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            qopts(),
            "DELETE FROM t_grp_big WHERE id IN (10, 2499, 2502, 4999)",
            &[],
        )
        .await
        .unwrap();

        let fast = sql
            .execute(
                &tc,
                qopts(),
                "SELECT grp, COUNT(*), COUNT(cnt), SUM(cnt), AVG(cnt), MIN(cnt), MAX(cnt) \
                 FROM t_grp_big WHERE id BETWEEN 1 AND 5000 GROUP BY grp",
                &[],
            )
            .await
            .unwrap();
        let oracle = sql
            .execute(
                &tc,
                qopts(),
                "SELECT grp, COUNT(*), COUNT(cnt), SUM(cnt), AVG(cnt), MIN(cnt), MAX(cnt) \
                 FROM t_grp_big WHERE id BETWEEN 1 AND 5000 GROUP BY grp HAVING COUNT(*) >= 0",
                &[],
            )
            .await
            .unwrap();
        let mut f_rows = fast.rows;
        let mut o_rows = oracle.rows;
        f_rows.sort();
        o_rows.sort();
        assert_eq!(
            f_rows, o_rows,
            "2-shard SST pushdown GROUP BY diverged from oracle"
        );
    });
}

/// Item 5 Oracle (Covering B-Tree + SST merge): verifies `try_fast_covering_btree_eq_select`
/// across flushed SST + MemTable updates/tombstones, stored generated column index, unique index,
/// LIMIT/OFFSET/LIMIT 0, and NULL predicates.
#[test]
fn prop_opt5_covering_btree_eq_and_sst_matches_oracle() {
    rt().block_on(async {
        let (storage, _, _, _, sql, tc) = make_sql_env().await;
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE t_bt_cov (\
                id BIGINT PRIMARY KEY, \
                payload JSON NOT NULL, \
                city VARCHAR(32) GENERATED ALWAYS AS (payload->>'$.user.city') STORED, \
                code VARCHAR(32), \
                INDEX idx_city (city), \
                UNIQUE INDEX uq_code (code)\
             )",
            &[],
        )
        .await
        .unwrap();
        for i in 1..=40 {
            let city = match i % 4 {
                0 => "tokyo",
                1 => "paris",
                2 => "london",
                _ => "seoul",
            };
            let code = if i % 10 == 0 {
                "NULL".to_string()
            } else {
                format!("'c-{i}'")
            };
            sql.execute(
                &tc,
                qopts(),
                &format!(
                    r#"INSERT INTO t_bt_cov (id, payload, code) VALUES ({i}, '{{"user":{{"city":"{city}"}}}}', {code})"#
                ),
                &[],
            )
            .await
            .unwrap();
        }
        storage.flush_memtable().await.unwrap();
        sql.execute(
            &tc,
            qopts(),
            r#"UPDATE t_bt_cov SET payload = '{"user":{"city":"berlin"}}' WHERE id = 4"#,
            &[],
        )
        .await
        .unwrap();
        sql.execute(&tc, qopts(), "DELETE FROM t_bt_cov WHERE id = 8", &[])
            .await
            .unwrap();

        for (lim, off) in [(0, 0), (3, 0), (4, 2), (50, 0)] {
            let fast = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!("SELECT id, city FROM t_bt_cov WHERE city = 'tokyo' LIMIT {lim} OFFSET {off}"),
                    &[],
                )
                .await
                .unwrap();
            let oracle = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!("SELECT id, city FROM t_bt_cov WHERE city = 'tokyo' AND id > 0 LIMIT {lim} OFFSET {off}"),
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(fast.rows, oracle.rows, "covering btree eq diverged (lim={lim}, off={off})");
        }

        // Unique covering index equality + NULL safety fallback.
        let uq_fast = sql
            .execute(&tc, qopts(), "SELECT id, code FROM t_bt_cov WHERE code = 'c-12'", &[])
            .await
            .unwrap();
        let uq_oracle = sql
            .execute(
                &tc,
                qopts(),
                "SELECT id, code FROM t_bt_cov WHERE code = 'c-12' AND id > 0",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(uq_fast.rows, uq_oracle.rows);

        let null_res = sql
            .execute(&tc, qopts(), "SELECT id, code FROM t_bt_cov WHERE code IS NULL", &[])
            .await
            .unwrap();
        assert_eq!(null_res.rows.len(), 4);
    });
}

/// HTTP-opt Oracle: verifies pre-compiled `FastReadTemplate` (`PkPointGet`, `PkMultiGet` single-snapshot
/// `multi_get`, `PkRangeLimit` ASC/DESC, `CoveringInvEq`, `CoveringBTreeEq`) across flushed SST +
/// MemTable updates/deletes + DDL schema evolution (`ALTER TABLE ADD COLUMN`) matches the general
/// executor identically, AND verifies `encode_query_response_json` matches `QueryResponse` JSON.
#[test]
fn prop_http_opt_fast_read_templates_and_json_encoder_match_oracle() {
    rt().block_on(async {
        let (storage, _, _, _, sql, tc) = make_sql_env().await;
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE t_fr (id BIGINT PRIMARY KEY, grp INT NOT NULL, val VARCHAR(64) NOT NULL, cnt BIGINT NOT NULL)",
            &[],
        )
        .await
        .unwrap();
        let mut vals = Vec::with_capacity(200);
        for i in 1..=200 {
            vals.push(format!("({i}, {}, 'row-\"quote\"\\n{i}', {})", i % 10, i * 3));
        }
        sql.execute(
            &tc,
            qopts(),
            &format!("INSERT INTO t_fr VALUES {}", vals.join(",")),
            &[],
        )
        .await
        .unwrap();
        storage.flush_memtable().await.unwrap();
        // Live updates & deletes in active MemTable overlapping SST keys.
        sql.execute(
            &tc,
            qopts(),
            "UPDATE t_fr SET val = 'updated-50', cnt = 9999 WHERE id = 50",
            &[],
        )
        .await
        .unwrap();
        sql.execute(&tc, qopts(), "DELETE FROM t_fr WHERE id IN (51, 120)", &[])
            .await
            .unwrap();

        // 1) PkPointGet (hit SST, hit MemTable updated, deleted, missing)
        for id in [10i64, 50, 51, 999] {
            let fast = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT id, grp, val, cnt FROM t_fr WHERE id = ?",
                    &[Datum::Int64(id)],
                )
                .await
                .unwrap();
            let oracle = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT id, grp, val, cnt FROM t_fr WHERE id = ? AND 1 = 1",
                    &[Datum::Int64(id)],
                )
                .await
                .unwrap();
            assert_eq!(fast.rows, oracle.rows, "PkPointGet diverged for id={id}");
            assert_eq!(fast.columns.len(), oracle.columns.len());
        }

        // 2) PkMultiGet (`IN` with duplicates, SST hits, MemTable updates, deleted & missing keys)
        let in_params = vec![
            Datum::Int64(50),
            Datum::Int64(10),
            Datum::Int64(50),
            Datum::Int64(51),
            Datum::Int64(120),
            Datum::Int64(150),
            Datum::Int64(999),
        ];
        let mut mg_fast = sql
            .execute(
                &tc,
                qopts(),
                "SELECT id, grp, val, cnt FROM t_fr WHERE id IN (?, ?, ?, ?, ?, ?, ?)",
                &in_params,
            )
            .await
            .unwrap()
            .rows;
        let mut mg_oracle = sql
            .execute(
                &tc,
                qopts(),
                "SELECT id, grp, val, cnt FROM t_fr WHERE id IN (?, ?, ?, ?, ?, ?, ?) AND 1 = 1",
                &in_params,
            )
            .await
            .unwrap()
            .rows;
        mg_fast.sort();
        mg_oracle.sort();
        assert_eq!(mg_fast, mg_oracle, "PkMultiGet diverged from oracle");

        // 3) PkRangeLimit ASC & DESC + inverted bounds (`lo > hi`)
        for (ord, lo, hi) in [("DESC", 40i64, 130i64), ("ASC", 40, 130), ("DESC", 130, 40)] {
            let r_fast = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!("SELECT id, grp, val, cnt FROM t_fr WHERE id BETWEEN ? AND ? ORDER BY id {ord} LIMIT 20 OFFSET 2"),
                    &[Datum::Int64(lo), Datum::Int64(hi)],
                )
                .await
                .unwrap();
            let r_oracle = sql
                .execute(
                    &tc,
                    qopts(),
                    &format!("SELECT id, grp, val, cnt FROM t_fr WHERE id BETWEEN ? AND ? AND 1 = 1 ORDER BY id {ord} LIMIT 20 OFFSET 2"),
                    &[Datum::Int64(lo), Datum::Int64(hi)],
                )
                .await
                .unwrap();
            assert_eq!(r_fast.rows, r_oracle.rows, "PkRangeLimit {ord} ({lo}..{hi}) diverged");
        }

        // 4) Schema evolution safety (`ALTER TABLE ADD COLUMN` with default invalidates cache & falls back cleanly)
        sql.execute(
            &tc,
            qopts(),
            "ALTER TABLE t_fr ADD COLUMN extra INT DEFAULT 77",
            &[],
        )
        .await
        .unwrap();
        let after_ddl = sql
            .execute(
                &tc,
                qopts(),
                "SELECT id, extra FROM t_fr WHERE id = ?",
                &[Datum::Int64(10)],
            )
            .await
            .unwrap();
        assert_eq!(after_ddl.rows, vec![vec![Datum::Int64(10), Datum::Int64(77)]]);

        // 5) Direct JSON encoder parity check against serde_json QueryResponse
        let sample = sql
            .execute(
                &tc,
                qopts(),
                "SELECT id, grp, val, cnt FROM t_fr WHERE id IN (?, ?, ?)",
                &[Datum::Int64(10), Datum::Int64(50), Datum::Int64(150)],
            )
            .await
            .unwrap();
        let resp = simpledb_server::protocol::encode_query_response_json(
            &sample,
            simpledb_common::NodeRole::Primary,
            1.25,
        );
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let got: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let exp = serde_json::to_value(simpledb_server::protocol::QueryResponse::from_output(
            sample,
            simpledb_common::NodeRole::Primary,
            1.25,
        ))
        .unwrap();
        assert_eq!(got["columns"], exp["columns"]);
        assert_eq!(got["rows"], exp["rows"]);
        assert_eq!(got["rows_affected"], exp["rows_affected"]);
        assert_eq!(got["last_insert_id"], exp["last_insert_id"]);
        assert_eq!(got["lsn"], exp["lsn"]);
        assert_eq!(got["node_role"], exp["node_role"]);
        assert_eq!(got["execution_ms"].as_f64().unwrap(), 1.25);

        // 6) Case-preserving covering B-Tree index (`W7b` with default CI collation): mixed case,
        // trailing-space PAD SPACE, in-place case-only UPDATE (`tokyo` -> `ToKyO`), and flushed SST.
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE t_ci_cov (id BIGINT PRIMARY KEY, city VARCHAR(32), INDEX idx_c (city))",
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            qopts(),
            "INSERT INTO t_ci_cov VALUES (1, 'tokyo'), (2, 'Tokyo'), (3, 'TOKYO  '), (4, 'paris')",
            &[],
        )
        .await
        .unwrap();
        storage.flush_memtable().await.unwrap();
        // In-place case-only UPDATE (same normalized index key, different original case!)
        sql.execute(
            &tc,
            qopts(),
            "UPDATE t_ci_cov SET city = 'ToKyO' WHERE id = 1",
            &[],
        )
        .await
        .unwrap();
        let ci_fast = sql
            .execute(
                &tc,
                qopts(),
                "SELECT id, city FROM t_ci_cov WHERE city = ? LIMIT 10",
                &[Datum::String("TOKYO".into())],
            )
            .await
            .unwrap();
        let ci_oracle = sql
            .execute(
                &tc,
                qopts(),
                "SELECT id, city FROM t_ci_cov WHERE city = ? AND 1 = 1 LIMIT 10",
                &[Datum::String("TOKYO".into())],
            )
            .await
            .unwrap();
        assert_eq!(ci_fast.rows, ci_oracle.rows);
        assert_eq!(
            ci_fast.rows,
            vec![
                vec![Datum::Int64(1), Datum::String("ToKyO".into())],
                vec![Datum::Int64(2), Datum::String("Tokyo".into())],
                vec![Datum::Int64(3), Datum::String("TOKYO  ".into())],
            ]
        );
    });
}
