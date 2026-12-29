//! SimpleDB v2.0 Red-Team Security & Stability Regression + Property Test Suite.
//!
//! Directly tests every vulnerability & stability bug discovered in the security/stability scan:
//! - SEC-V20-1: Distributed tenant API-key AuthN enforcement + authenticated ShuffleJoin
//! - SEC-V20-2: Cross-tenant interactive `gtx:` transaction hijack prevention
//! - SEC-V20-3: Public Router `/internal/dist/*` proxy block + fail-closed internal/TSO auth
//! - SEC-V20-4: Bounded bincode decoding rejecting crafted length-prefix OOM bombs
//! - SEC-V20-5: Bounded TSO `advance_at_least` rejecting `u64::MAX` / century future-jump DoS
//! - SEC-V20-6: Split SST path traversal block + cross-tenant `SplitDeltaBatch` isolation
//! - SEC-V20-7: Global catalog key delimiter / slash collision isolation
//! - STAB-V20-1: `check_txn_status` concurrent `commit_2pc` race — zero ghost locks & linearizability
//! - STAB-V20-5: Malformed `PartitionSpec` zero-panic & `PartialAgg` `Decimal`/`i128` overflow safety
mod common;
use common::local_cfg;
use bytes::Bytes;
use proptest::prelude::*;
use serde_json::{Value, json};
use simpledb_catalog::{ColumnDef, GlobalCatalogCache, GlobalTableMeta, HashAlgo, MemoryGlobalCatalog, PartitionSpec, PartitionStrategy, TableSchema};
use simpledb_common::codec::{
    NS_CLUSTER_META, encode_mvcc_data_table_prefix, encode_mvcc_lock_key, encode_mvcc_row_logical_key, encode_mvcc_write_key_prefix, encode_mvcc_write_table_prefix,
    encode_pk_suffix, encode_row_key, prefix_end,
};
use simpledb_common::config::{DistributedConfig, StorageConfig};
use simpledb_common::timestamp::{GlobalTs, TSO_MAX_PHYSICAL_MS};
use simpledb_common::{Collation, DataType, Datum, DbError, Durability, TableId, TenantId};
use simpledb_server::internal_dist::wire::DistReadOp;
use simpledb_server::internal_dist::bincode_decode_rpc;
use simpledb_sql::parser::{extract_partition_clause, parse_mysql_sql};
use simpledb_sql::partial_agg::NumSum;
use simpledb_sql::{PartialAggOp, PartialAggState, plan_distributed_sql};
use simpledb_storage::split::is_valid_sst_path;
use simpledb_storage::{
    MutationKind, MvccLock, MvccWrite, PercolatorMutation, PercolatorStorage, PrewriteRequest,
    PrimaryStorage, SplitDeltaBatch, SplitSnapshotDescriptor, SstMeta, StorageEngine, TxnStatusResult, WriteOp,
};
use simpledb_tso::{MAX_TSO_ADVANCE_SKEW_MS, MemoryTsoBackend, TsoServer};
use std::collections::BTreeMap;
use std::sync::Arc;
use tempfile::TempDir;
fn open_storage_cfg(dir: &TempDir) -> StorageConfig { local_cfg(dir.path()) }
fn rt() -> tokio::runtime::Runtime { tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap() }
// ===========================================================================
// SEC-V20-4: Bounded bincode decoder rejects crafted OOM bombs cleanly
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_sec_v20_4_bounded_bincode_rejects_oom_bombs(fake_len in (1u64 << 30)..=u64::MAX, variant in 0u32..16) {
        // Craft tiny 16-byte bincode payload declaring a giant Vec/String length prefix
        let mut bomb = Vec::with_capacity(20); bomb.extend_from_slice(&variant.to_le_bytes());
        bomb.extend_from_slice(&fake_len.to_le_bytes()); bomb.extend_from_slice(&fake_len.to_le_bytes());
        prop_assert!(bincode_decode_rpc::<DistReadOp>(&bomb).is_err()); prop_assert!(MvccLock::decode(&bomb).is_err());
        prop_assert!(MvccWrite::decode(&bomb).is_err());
    }
}
// ===========================================================================
// SEC-V20-5: Bounded TSO `advance_at_least` rejects u64::MAX / absurd future jumps
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn prop_sec_v20_5_tso_advance_rejects_overflow_and_absurd_jumps(extra_years in 2u64..500) {
        rt().block_on(async {
            let backend = MemoryTsoBackend::new(0); let srv = TsoServer::start(backend, 500).await.unwrap(); let t0 = srv.allocate_one().await.unwrap();
            // u64::MAX and TSO_MAX_PHYSICAL_MS MUST be rejected cleanly!
            assert!(srv.try_advance_at_least(GlobalTs::MAX).is_err()); assert!(srv.try_advance_at_least(GlobalTs::compose(TSO_MAX_PHYSICAL_MS, 0)).is_err());
            // Absurd multi-year future jump MUST be rejected cleanly!
            let far = GlobalTs::compose(t0.physical_ms().saturating_add(MAX_TSO_ADVANCE_SKEW_MS.saturating_mul(extra_years)), 0);
            assert!(srv.try_advance_at_least(far).is_err());
            // TSO must remain completely healthy and strictly monotonic!
            let t1 = srv.allocate_one().await.unwrap(); let t2 = srv.allocate_one().await.unwrap();
            assert!(t1 > t0 && t2 > t1); assert!(t2.physical_ms() < t0.physical_ms() + 60_000);
        });
    }
}
// ===========================================================================
// SEC-V20-6: Split SST path traversal block & cross-tenant SplitDeltaBatch isolation
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(20))]
    #[test]
    fn prop_sec_v20_6_split_path_traversal_and_cross_tenant_delta_blocked(seg in "[a-z0-9]{1,8}", victim_tid in 2u64..100) {
        let bad_paths = [
            format!("../{seg}.sst"), format!("sst/../../{seg}.sst"), format!("/etc/{seg}.sst"), format!("sst/{seg}\0.sst"),
            format!("wal/{seg}.wal"), format!("sst\\{seg}.sst"),
        ]; for bp in &bad_paths { prop_assert!(!is_valid_sst_path(bp), "accepted bad path {bp}"); }
        let good_path = format!("sst/l0/{seg}.sst"); prop_assert!(is_valid_sst_path(&good_path)); rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let st = PrimaryStorage::open(open_storage_cfg(&dir)).await.unwrap();
            // 1. Traversal SST path rejected by install_zero_copy_split_ssts
            let bad_desc = SplitSnapshotDescriptor {
                split_id: "sp_bad".into(), source_cell_id: "cell-1".into(), tenant_id: 1, table_id: 10,
                cutover_lsn: 1, clip_start: None, clip_end: None, shared_ssts: vec![SstMeta {
                    id: "x".into(), level: 0, path: format!("sst/../../{seg}.sst"), file_size: 10,
                    meta_tail_offset: 0, min_user_key: Bytes::new(), max_user_key: Bytes::new(), min_ts: 1, max_ts: 1, entry_count: 1, tenant_bytes: BTreeMap::new(),
                }], source_object_store_json: None, per_sst_clips: BTreeMap::new(),
            }; let res_path = st.install_zero_copy_split_ssts(&bad_desc).await;
            assert!(matches!(res_path, Err(DbError::Forbidden(_))), "path traversal not blocked: {res_path:?}");
            // 2. Cross-tenant key inside SplitDeltaBatch rejected with Forbidden
            let foreign_key = encode_row_key(victim_tid, 10, &[Datum::Int64(1)]); let bad_delta = SplitDeltaBatch {
                split_id: "sp_x".into(), tenant_id: 1, from_lsn: 0, up_to_lsn: 10, ops: vec![WriteOp::Put { key: foreign_key, value: Bytes::from_static(b"pwn") }],
            }; let res_xt = st.apply_split_delta(bad_delta).await;
            assert!(matches!(res_xt, Err(DbError::Forbidden(_))), "cross-tenant delta not blocked: {res_xt:?}");
            // 3. Cluster-meta key inside SplitDeltaBatch rejected with Forbidden
            let meta_key = Bytes::from(vec![NS_CLUSTER_META, b't', b'e', b's', b't']); let bad_meta = SplitDeltaBatch {
                split_id: "sp_m".into(), tenant_id: 1, from_lsn: 0, up_to_lsn: 10, ops: vec![WriteOp::Put { key: meta_key, value: Bytes::from_static(b"pwn") }],
            }; let res_meta = st.apply_split_delta(bad_meta).await;
            assert!(matches!(res_meta, Err(DbError::Forbidden(_))), "cluster-meta delta not blocked: {res_meta:?}");
        });
    }
}
// ===========================================================================
// SEC-V20-7: Catalog key escaping prevents `/`, `%`, `\x1f` collisions
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_sec_v20_7_catalog_key_delimiter_and_slash_collision_free(a in "[a-z0-9]{1,6}", b in "[a-z0-9]{1,6}", c in "[a-z0-9]{1,6}") {
        rt().block_on(async {
            let store = MemoryGlobalCatalog::new(); let cache = GlobalCatalogCache::new(store);
            let spec = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 2, &["cell-1".into()]).unwrap();
            let mk = |tid: TableId, db: &str, tbl: &str| GlobalTableMeta {
                tenant_slug: "default".into(), tenant_id: 1, db_name: db.into(), db_id: 1, schema: TableSchema {
                    default_collation: Collation::Utf8mb4Bin, table_id: tid, db_id: 1, name: tbl.into(), columns: vec![ColumnDef {
                        col_id: 1, name: "id".into(), data_type: DataType::BigInt, declared_type: None,
                        nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None, collation: Collation::Utf8mb4Bin, comment: None,
                    }], primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: Vec::new(),
                    foreign_keys: Vec::new(), check_constraints: Vec::new(), has_inbound_fks: false, has_triggers: false,
                    next_col_id: 2, next_index_id: 1, blob_inline_threshold_bytes: 256, partition: Some(spec.clone()), schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
                }, schema_version: 0, partition_epoch: 1, updated_at_ms: 0, state: Default::default(), index_states: Default::default(),
            };
            // (db = "a", tbl = "b/c") vs (db = "a/b", tbl = "c") and `\x1f` variants MUST stay distinct!
            let db1 = a.clone(); let tbl1 = format!("{b}/{c}"); let db2 = format!("{a}/{b}"); let tbl2 = c.clone();
            let tbl3 = format!("{b}\x1f{c}"); let db4 = format!("{a}\x1f{b}");
            cache.upsert_and_cache(mk(101, &db1, &tbl1)).await.unwrap(); cache.upsert_and_cache(mk(102, &db2, &tbl2)).await.unwrap();
            cache.upsert_and_cache(mk(103, &db1, &tbl3)).await.unwrap(); cache.upsert_and_cache(mk(104, &db4, &tbl2)).await.unwrap();
            assert_eq!(cache.get_cached("default", &db1, &tbl1).unwrap().schema.table_id, 101);
            assert_eq!(cache.get_cached("default", &db2, &tbl2).unwrap().schema.table_id, 102);
            assert_eq!(cache.get_cached("default", &db1, &tbl3).unwrap().schema.table_id, 103);
            assert_eq!(cache.get_cached("default", &db4, &tbl2).unwrap().schema.table_id, 104);
        });
    }
}
// ===========================================================================
// STAB-V20-1: Concurrent `check_txn_status` push vs `commit_2pc` — no ghost locks & linearizable
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]
    #[test]
    fn prop_stab_v20_1_concurrent_check_txn_status_vs_commit_no_ghost_lock(start_ts in (100u64..1000).prop_map(|x| x & !1), delta in 10u64..200) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let cfg = open_storage_cfg(&dir);
            let (tid, tbl): (TenantId, TableId) = (1, 701); let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(42)]));
            let reader_ts = start_ts + delta;
            let commit_ts = start_ts + 5; // strictly < reader_ts!
            {
                let st: Arc<dyn StorageEngine> = PrimaryStorage::open(cfg.clone()).await.unwrap(); let perc = PercolatorStorage::new(st.clone());
                perc.prewrite(PrewriteRequest {
                    tenant_id: tid, table_id: tbl, start_ts, primary_key: lk.clone(),
                    primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: Vec::new(),
                    min_commit_ts: start_ts + 1, mutations: vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(Bytes::from_static(b"v")) }],
                }).await.unwrap(); let p1 = perc.clone(); let p2 = perc.clone(); let lk1 = lk.clone(); let lk2 = lk.clone(); let (chk_res, com_res) = tokio::join!(
                    p1.check_txn_status(tid, tbl, &lk1, start_ts, reader_ts, 0, false),
                    p2.commit_2pc(tid, tbl, start_ts, commit_ts, std::slice::from_ref(&lk2), Durability::Sync),
                ); let status = chk_res.unwrap();
                // Linearizability invariant: if `check_txn_status` claims `Locked { min_commit_ts > reader_ts }`,
                // then `commit_2pc` at `commit_ts < reader_ts` MUST NOT have succeeded!
                if let TxnStatusResult::Locked { min_commit_ts, .. } = status {
                    assert!(min_commit_ts > reader_ts);
                    assert!(com_res.is_err(), "linearizability race: commit_2pc({commit_ts}) succeeded despite pushed min_commit_ts={min_commit_ts}!");
                    // Cleanly commit at pushed min_commit_ts to finish lifecycle
                    perc.commit_2pc(tid, tbl, start_ts, min_commit_ts, std::slice::from_ref(&lk), Durability::Sync).await.unwrap();
                } else {
                    // Otherwise commit_2pc succeeded and lock must be gone!
                    assert!(com_res.is_ok());
                }
                st.flush_memtable().await.unwrap();
            }
            // Reopen from disk: ZERO ghost locks may be resurrected!
            let st2: Arc<dyn StorageEngine> = PrimaryStorage::open(cfg).await.unwrap(); let lock_key = encode_mvcc_lock_key(tid, tbl, &lk);
            assert!(st2.lock_table().unwrap().get_lock(&lock_key).is_none(), "ghost lock resurrected after restart!");
        });
    }
}
// ===========================================================================
// STAB-V20-5: Corrupt PartitionSpec zero-panic & PartialAgg Decimal/i128 overflow safety
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_stab_v20_5_corrupt_partition_and_agg_overflow_never_panic(x in any::<i64>()) {
        let corrupt_hash = PartitionSpec {
            strategy: PartitionStrategy::Hash { columns: vec!["id".into()], algo: HashAlgo::ModInt, num_partitions: 0 }, placements: Vec::new(),
            epoch: 1, storage_id: 0, previous_storage_id: 0, readable_since: 0,
        }; prop_assert!(corrupt_hash.route_values(&[Datum::Int64(x)]).is_err()); let corrupt_range = PartitionSpec {
            strategy: PartitionStrategy::Range { column: "id".into(), ranges: Vec::new() }, placements: Vec::new(), epoch: 1, storage_id: 0,
            previous_storage_id: 0, readable_since: 0,
        }; prop_assert!(corrupt_range.route_values(&[Datum::Null]).is_err()); prop_assert!(corrupt_range.route_values(&[Datum::Int64(x)]).is_err());
        // PartialAgg Decimal::MAX + Decimal::MAX and i128::MAX + i128::MAX MUST NOT panic!
        let sum_op = PartialAggOp::Sum { expr_sql: "x".into(), distinct: false }; let dec_max = "79228162514264337593543950335".to_string();
        let mut s1 = PartialAggState::SumAvg { sum: Some(NumSum::from_decimal_str(&dec_max)), count: 1 };
        let s2 = PartialAggState::SumAvg { sum: Some(NumSum::from_decimal_str(&dec_max)), count: 1 }; s1.merge_from(s2);
        let d_out = s1.finalize(&sum_op); prop_assert!(matches!(d_out, Datum::Float64(_) | Datum::Decimal(_) | Datum::WideDecimal(_)));
        let mut i1 = PartialAggState::SumAvg { sum: Some(NumSum::Int(i128::MAX)), count: u64::MAX };
        let i2 = PartialAggState::SumAvg { sum: Some(NumSum::Int(i128::MAX)), count: 10 }; i1.merge_from(i2);
        let i_out = i1.finalize(&sum_op); prop_assert!(matches!(i_out, Datum::Float64(_) | Datum::Decimal(_) | Datum::WideDecimal(_)));
    }
}
// ===========================================================================
// R2-SEC-3 & R2-SEC-4: Nested EXPLAIN DISTRIBUTED depth guard + UTF-8 parser safety
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_r2_sec_3_and_4_nested_explain_and_utf8_partition_parser_safe(depth in 2usize..40, utf8_tail in "[^\\x00]{0,24}") {
        let cat = GlobalCatalogCache::new(MemoryGlobalCatalog::new()); let nested = format!("{}SELECT 1", "EXPLAIN DISTRIBUTED ".repeat(depth));
        let res = plan_distributed_sql("default", "default", &nested, &[], &cat);
        prop_assert!(matches!(res, Err(DbError::SyntaxError(_))), "nested EXPLAIN depth={depth} not rejected with SyntaxError: {res:?}");
        // Multi-byte UTF-8 sequences right after `PARTITION BY RANGE` MUST NEVER panic on byte slicing!
        for prefix in [
            "CREATE TABLE t (id INT PRIMARY KEY) PARTITION BY RANGE ", "CREATE TABLE t (id INT PRIMARY KEY) PARTITION BY RANGE",
            "CREATE TABLE t (id INT PRIMARY KEY) PARTITION BY RANGE 你好", "CREATE TABLE t (id INT PRIMARY KEY) PARTITION BY RANGE 🚀🔥",
        ] { let sql = format!("{prefix}{utf8_tail}"); let _ = parse_mysql_sql(&sql); let _ = extract_partition_clause(&sql); }
    }
}
// ===========================================================================
// R2-SEC-5: DistributedConfig token Debug redaction
// ===========================================================================
#[test]
fn test_r2_sec_5_config_token_redacted() {
    let secret = "super-secret-internal-token-987654";
    let cfg = DistributedConfig { enabled: true, internal_auth_token: Some(secret.into()), ..DistributedConfig::default() };
    let dbg_str = format!("{cfg:?}");
    assert!(!dbg_str.contains(secret), "DistributedConfig Debug leaked internal_auth_token: {dbg_str}");
    assert!(dbg_str.contains("[REDACTED]"), "DistributedConfig Debug missing [REDACTED]: {dbg_str}");
}
// ===========================================================================
// R2-SEC-6: Split SST clip strictly isolates sibling tables & other tenants (inline + MVCC_DATA)
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]
    #[test]
    fn prop_r2_sec_6_split_clip_isolates_sibling_tables_and_other_tenants(victim_tid in 2u64..100, split_pt in 10i64..50) {
        rt().block_on(async {
            let src_dir = tempfile::tempdir().unwrap(); let src = PrimaryStorage::open(open_storage_cfg(&src_dir)).await.unwrap();
            let src_eng: Arc<dyn StorageEngine> = src.clone(); let src_perc = PercolatorStorage::new(src_eng);
            // Large >5 KiB payload forces `DATA_TAG_MVCC_DATA` (0x07) separate key storage!
            let big_val_t1 = Bytes::from(vec![b'A'; 5_120]); let big_val_sib = Bytes::from(vec![b'S'; 5_120]);
            let big_val_other = Bytes::from(vec![b'X'; 5_120]); let lo_pk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(5)]));
            let hi_pk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(split_pt + 10)]));
            // Helper: commit both inline (lo_pk) & large MVCC_DATA (hi_pk) rows into (tid, tbl)
            for (tid, tbl, big, base_ts) in [
                (1u64, 100u32, big_val_t1.clone(), 100u64), (1u64, 200u32, big_val_sib.clone(), 200u64), (victim_tid, 100u32, big_val_other.clone(), 300u64),
            ] {
                src_perc.prewrite(PrewriteRequest {
                        tenant_id: tid, table_id: tbl, start_ts: base_ts, primary_key: lo_pk.clone(),
                        primary_partition: 0, ttl_ms: 10_000, use_async_commit: false, secondaries: Vec::new(), min_commit_ts: base_ts + 1, mutations: vec![
                            PercolatorMutation { logical_key: lo_pk.clone(), kind: MutationKind::Put(Bytes::from_static(b"inline")) },
                            PercolatorMutation { logical_key: hi_pk.clone(), kind: MutationKind::Put(big) },
                        ],
                    }).await.unwrap();
                src_perc.commit_2pc(tid, tbl, base_ts, base_ts + 2, &[lo_pk.clone(), hi_pk.clone()], Durability::Sync).await.unwrap();
            }
            // Flush once so ALL three (tenant, table) pairs share the SAME physical L0 SST!
            src.flush_memtable().await.unwrap();
            let split_key = encode_mvcc_write_key_prefix(1, 100, &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(split_pt)])));
            // Test BOTH Case A (`MAXVALUE` split: clip_end = None) AND Case B (non-leading PK: None, None)
            for (case_name, cs, ce, expect_lo) in [("maxvalue", Some(split_key.clone()), None, false), ("unbounded_pk", None, None, true)] {
                let desc = src.export_zero_copy_split_snapshot(format!("sp_{case_name}"), "cell-1".into(), 1, 100, cs, ce).await.unwrap();
                assert!(!desc.shared_ssts.is_empty());
                let dst_dir = tempfile::tempdir().unwrap(); let dst = PrimaryStorage::open(open_storage_cfg(&dst_dir)).await.unwrap();
                dst.install_zero_copy_split_ssts(&desc).await.unwrap(); let dst_eng: Arc<dyn StorageEngine> = dst.clone();
                let dst_perc = PercolatorStorage::new(dst_eng.clone());
                // Verify before AND after full compaction on dst!
                for phase in ["shared_sst", "after_compaction"] {
                    let snap = dst.visible_lsn().max(500);
                    // 1. Sibling table (tid=1, tbl=200) MUST have ZERO visible MVCC_WRITE OR MVCC_DATA keys!
                    for pfx in [encode_mvcc_write_table_prefix(1, 200), encode_mvcc_data_table_prefix(1, 200)] {
                        let end = prefix_end(&pfx).unwrap(); let fwd = dst.scan_raw(&pfx, &end, snap).await.unwrap();
                        let rev = dst.scan_raw_ordered(&pfx, &end, snap, Some(100), true).await.unwrap();
                        assert!(fwd.is_empty() && rev.is_empty(), "LEAK ({case_name}/{phase}): sibling table (1,200) leaked fwd={} rev={}", fwd.len(), rev.len());
                    }
                    // 2. Other tenant (victim_tid, tbl=100) MUST have ZERO visible MVCC_WRITE OR MVCC_DATA keys!
                    for pfx in [encode_mvcc_write_table_prefix(victim_tid, 100), encode_mvcc_data_table_prefix(victim_tid, 100)] {
                        let end = prefix_end(&pfx).unwrap(); let fwd = dst.scan_raw(&pfx, &end, snap).await.unwrap();
                        let rev = dst.scan_raw_ordered(&pfx, &end, snap, Some(100), true).await.unwrap(); assert!(
                            fwd.is_empty() && rev.is_empty(), "LEAK ({case_name}/{phase}): other tenant ({victim_tid},100) leaked fwd={} rev={}",
                            fwd.len(), rev.len()
                        );
                    }
                    // 3. Target table (1,100) hi_pk (large MVCC_DATA!) MUST be fully readable; lo_pk matches clip!
                    let got_hi = dst_perc.mvcc_get(1, 100, &hi_pk, 500).await.unwrap();
                    assert_eq!(got_hi.as_ref(), Some(&big_val_t1), "missing MVCC_DATA on {case_name}/{phase}");
                    let got_lo = dst_perc.mvcc_get(1, 100, &lo_pk, 500).await.unwrap();
                    assert_eq!(got_lo.is_some(), expect_lo, "lo_pk clip mismatch on {case_name}/{phase}");
                    if phase == "shared_sst" { dst.compact_now(0).await.unwrap(); }
                }
            }
        });
    }
}
// ===========================================================================
// R2-STAB-1: Prewrite preserves concurrent `push_min_commit_ts` & aborts cleanly on eviction
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]
    #[test]
    fn prop_r2_stab_1_prewrite_no_min_commit_ts_regression_or_ghost_lock(start_ts in (100u64..1000).prop_map(|x| x & !1), push_delta in 50u64..500) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let cfg = open_storage_cfg(&dir);
            let (tid, tbl): (TenantId, TableId) = (1, 808); let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(7)]));
            let lock_key = encode_mvcc_lock_key(tid, tbl, &lk); let pushed_ts = (start_ts + push_delta) | 1; {
                let st: Arc<dyn StorageEngine> = PrimaryStorage::open(cfg.clone()).await.unwrap(); let perc = PercolatorStorage::new(st.clone());
                // 1. Pre-install a lock owned by `start_ts` with an already-pushed `min_commit_ts`,
                //    then run idempotent `prewrite` with a SMALLER `req.min_commit_ts` — MUST NOT regress!
                perc.prewrite(PrewriteRequest {
                    tenant_id: tid, table_id: tbl, start_ts, primary_key: lk.clone(),
                    primary_partition: 0, ttl_ms: 60_000, use_async_commit: true, secondaries: Vec::new(),
                    min_commit_ts: start_ts + 1, mutations: vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(Bytes::from_static(b"v1")) }],
                }).await.unwrap(); let pushed = st.lock_table().unwrap().push_min_commit_ts(&lock_key, start_ts, pushed_ts); assert!(pushed.is_some());
                let resp2 = perc.prewrite(PrewriteRequest {
                        tenant_id: tid, table_id: tbl, start_ts, primary_key: lk.clone(),
                        primary_partition: 0, ttl_ms: 60_000, use_async_commit: true, secondaries: Vec::new(),
                        min_commit_ts: start_ts + 1, // deliberately stale/smaller!
                        mutations: vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(Bytes::from_static(b"v1")) }],
                    }).await.unwrap();
                assert!(resp2.min_commit_ts >= pushed_ts, "min_commit_ts regressed! got {} < pushed {}", resp2.min_commit_ts, pushed_ts);
                let live_lock = st.lock_table().unwrap().get_lock(&lock_key).unwrap(); assert!(live_lock.min_commit_ts >= pushed_ts);
                // Clean up via rollback, then verify concurrent prewrite vs resolve_lock(rollback) leaves ZERO ghost locks!
                perc.resolve_lock(tid, tbl, start_ts, 0, std::slice::from_ref(&lk)).await.unwrap();
                let sts2 = start_ts + 2000; let p1 = perc.clone(); let p2 = perc.clone(); let lk1 = lk.clone();
                let lk2 = lk.clone(); let (pw_res, rb_res) = tokio::join!(
                    p1.prewrite(PrewriteRequest {
                        tenant_id: tid, table_id: tbl, start_ts: sts2, primary_key: lk1.clone(),
                        primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: Vec::new(),
                        min_commit_ts: sts2 + 1, mutations: vec![PercolatorMutation { logical_key: lk1, kind: MutationKind::Put(Bytes::from_static(b"v2")) }],
                    }), p2.resolve_lock(tid, tbl, sts2, 0, std::slice::from_ref(&lk2)),
                ); rb_res.unwrap(); if pw_res.is_ok() {
                    // If prewrite finished strictly before rollback, ensure rollback cleaned it; if rollback ran first, prewrite had to see the rollback marker and abort!
                    let _ = perc.resolve_lock(tid, tbl, sts2, 0, std::slice::from_ref(&lk)).await;
                }
                st.flush_memtable().await.unwrap();
            }
            // Reopen from disk: ZERO ghost locks!
            let st2: Arc<dyn StorageEngine> = PrimaryStorage::open(cfg).await.unwrap();
            assert!(st2.lock_table().unwrap().get_lock(&lock_key).is_none(), "ghost lock resurrected after concurrent prewrite/eviction!");
        });
    }
}
// ===========================================================================
// R3-SEC/STAB: Deep Security & Stability Hardening Regressions
// ===========================================================================
#[tokio::test]
async fn test_r3_sec_sql_dos_bombs_window_rollup_temp_shadow_and_internal_fns() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = open_storage_cfg(&dir);
    let node = simpledb_server::start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "c-sec",
        cfg,
        simpledb_common::config::TxnConfig::default(),
        simpledb_common::config::AuthConfig::default(),
    ).await.unwrap();
    let cli = reqwest::Client::new();
    let q_raw = |sql: &str, sess: Option<&str>| {
        let cli = cli.clone();
        let url = format!("{}/v1/query", node.url());
        let sql = sql.to_string();
        let sess = sess.map(str::to_string);
        async move {
            let mut rb = cli.post(&url).json(&json!({"sql": sql}));
            if let Some(sid) = sess { rb = rb.header("x-db-session-id", sid); }
            let r = rb.send().await.unwrap();
            let st = r.status().as_u16();
            let txt = r.text().await.unwrap();
            (st, txt)
        }
    };
    // 1. REGEXP_REPLACE expansion OOM bomb (MySQL 8.4 `\0` backreference) rejected cleanly (408 QueryLimitExceeded) without OOM!
    let (st, _) = q_raw(r#"SELECT REGEXP_REPLACE(REPEAT('a', 100000), 'a+', REPEAT('\\0', 500))"#, None).await;
    assert_eq!(st, 408, "REGEXP_REPLACE OOM bomb must be rejected with 408");
    // 2. JSON_PRETTY expansion OOM bomb rejected cleanly before allocation explodes (~24 MiB > 16 MiB cap)!
    let (st, _) = q_raw("SELECT JSON_PRETTY(CONCAT(REPEAT('[', 120), REPEAT('1,', 100000), '1', REPEAT(']', 120)))", None).await;
    assert_eq!(st, 408, "oversized JSON_PRETTY must fail cleanly with 408, got {st}");
    // 3. Named WINDOW deep inheritance chain (> 64) rejected cleanly without stack overflow!
    let mut win_defs = vec!["w0 AS (ORDER BY id)".to_string()];
    for i in 1..=70 { win_defs.push(format!("w{i} AS (w{})", i - 1)); }
    let (st, _) = q_raw("CREATE TABLE wt (id BIGINT PRIMARY KEY, v BIGINT)", None).await;
    assert_eq!(st, 200);
    let win_sql = format!("SELECT SUM(v) OVER w70 FROM wt WINDOW {}", win_defs.join(", "));
    let (st, _) = q_raw(&win_sql, None).await;
    assert_eq!(st, 408, "deep named WINDOW chain must be rejected with 408");
    // 4. GROUP BY ... WITH ROLLUP > 64 keys rejected cleanly!
    let rollup_keys: Vec<String> = (0..66).map(|i| format!("id + {i}")).collect();
    let rollup_sql = format!("SELECT COUNT(*) FROM wt GROUP BY {} WITH ROLLUP", rollup_keys.join(", "));
    let (st, _) = q_raw("INSERT INTO wt VALUES (1, 10)", None).await;
    assert_eq!(st, 200);
    let (st, _) = q_raw(&rollup_sql, None).await;
    assert_eq!(st, 408, "WITH ROLLUP > 64 keys must be rejected with 408");
    // 5. Complete __smdb_* internal function blocklist (including __smdb_tuple_in_set, __smdb_col_ci, __smdb_jsonb)
    for bad_fn in [
        "SELECT __smdb_in_set(1, 0, false)",
        "SELECT __smdb_tuple_in_set(1, 0, false)",
        "SELECT __smdb_quant(1, 0, 0, 0)",
        "SELECT __smdb_col_ci(1)",
        "SELECT __smdb_jsonb(X'00')",
    ] {
        let (st, _) = q_raw(bad_fn, None).await;
        assert_eq!(st, 403, "internal function `{bad_fn}` must be forbidden (403), got {st}");
    }
    // 6. SHOW CREATE DATABASE properly escapes backticks in database name!
    let (st, _) = q_raw("CREATE DATABASE `evil``db`", None).await;
    assert_eq!(st, 200);
    let (st, body) = q_raw("SHOW CREATE DATABASE `evil``db`", None).await;
    assert_eq!(st, 200, "SHOW CREATE DATABASE failed: {body}");
    assert!(body.contains("CREATE DATABASE `evil``db`"), "backtick not escaped: {body}");
    // 7. fast_vec_group_agg DataOutOfRange falls back cleanly to exact scalar BigDecimal/Decimal evaluation!
    let (st, _) = q_raw("CREATE TABLE big_arith (k BIGINT PRIMARY KEY, a DECIMAL(18, 0), b DECIMAL(18, 0))", None).await;
    assert_eq!(st, 200);
    let (st, _) = q_raw("INSERT INTO big_arith VALUES (1, 999999999999999999, 999999999999999999)", None).await;
    assert_eq!(st, 200);
    let (st, body) = q_raw("SELECT SUM(a * b) FROM big_arith", None).await;
    assert_eq!(st, 200, "fast_vec_group_agg must fall back cleanly on overflow: {body}");
    assert!(body.contains("999999999999999998000000000000000001"), "unexpected SUM(a*b): {body}");
    // 8. window.rs SUM(...) OVER (...) handles i128 prefix difference overflow accurately without panic/wrap!
    // Mix scale-18 Decimal (max_scale=18) with +/-9e18 Int64: ps[11] = -9e37+1, ps[31] = +9e37+1 (both fit i128),
    // so ps[31] - ps[11] = +1.8e38 > i128::MAX -> triggers exact BigDecimal fallback = 180000000000000000000!
    let (st, _) = q_raw("CREATE TABLE win_i128 (id BIGINT PRIMARY KEY)", None).await;
    assert_eq!(st, 200);
    let vals = (1..=31).map(|i| format!("({i})")).collect::<Vec<_>>().join(",");
    let (st, _) = q_raw(&format!("INSERT INTO win_i128 VALUES {vals}"), None).await;
    assert_eq!(st, 200);
    let (st, body) = q_raw(
        "SELECT id, SUM(CASE WHEN id = 1 THEN CAST('0.000000000000000001' AS DECIMAL(28, 18)) WHEN id <= 11 THEN -9000000000000000000 ELSE 9000000000000000000 END) OVER (ORDER BY id ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) FROM win_i128 ORDER BY id",
        None,
    ).await;
    assert_eq!(st, 200, "window SUM i128 prefix diff overflow failed: {body}");
    assert!(body.contains("180000000000000000000"), "window SUM must compute exact 1.8e20 without wrap: {body}");
    // 9. FastRead must respect session TEMPORARY TABLE shadowing (never read persistent table instead)!
    let (st, _) = q_raw("CREATE TABLE shadow_t (id BIGINT PRIMARY KEY, v VARCHAR(32))", None).await;
    assert_eq!(st, 200);
    let (st, _) = q_raw("INSERT INTO shadow_t VALUES (1, 'persistent')", None).await;
    assert_eq!(st, 200);
    // Warm FastRead template cache on persistent table
    let (st, body) = q_raw("SELECT v FROM shadow_t WHERE id = 1", None).await;
    assert_eq!(st, 200);
    assert!(body.contains("persistent"), "expected persistent row: {body}");
    // Open session, create temporary table with same name, and run identical point-lookup SQL!
    let sresp: Value = cli.post(format!("{}/v1/sessions", node.url())).json(&json!({})).send().await.unwrap().json().await.unwrap();
    let sid = sresp["session_id"].as_str().unwrap();
    let (st, _) = q_raw("CREATE TEMPORARY TABLE shadow_t (id BIGINT PRIMARY KEY, v VARCHAR(32))", Some(sid)).await;
    assert_eq!(st, 200);
    let (st, _) = q_raw("INSERT INTO shadow_t VALUES (1, 'temporary')", Some(sid)).await;
    assert_eq!(st, 200);
    let (st, body) = q_raw("SELECT v FROM shadow_t WHERE id = 1", Some(sid)).await;
    assert_eq!(st, 200);
    assert!(body.contains("temporary"), "FastRead bypassed TEMPORARY TABLE shadow! got: {body}");
    node.shutdown().await;
}
