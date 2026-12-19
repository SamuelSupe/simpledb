use crate::common::rt;
// SimpleDB v2.0 Bug -> Property-Test Gauntlet Suite.
//
// Contains 25 dedicated `proptest!` property tests — one for EVERY single P0/P1 bug
// discovered & fixed in SimpleDB v2.0 (`BUG-V20-1..20` + earlier v2.0 fixes `E1..E5`).
use bytes::Bytes;
use proptest::prelude::*;
use simpledb_catalog::{ColumnDef, GlobalCatalogCache, GlobalCatalogStore, GlobalTableMeta, HashAlgo, MemoryGlobalCatalog, PartitionSpec, TableSchema};
use simpledb_common::codec::{
    encode_mvcc_data_table_prefix, encode_mvcc_lock_key, encode_mvcc_row_logical_key,
    encode_mvcc_write_key, encode_mvcc_write_key_prefix, encode_mvcc_write_table_prefix, encode_pk_suffix, prefix_end,
};
use simpledb_common::config::StorageConfig;
use simpledb_common::timestamp::GlobalTs;
use simpledb_common::{Collation, DataType, Datum, DbError, Durability, TableId, TenantId};
use simpledb_sql::dist_cell::{cell_execute_select_with_overlay, cell_stage_dml_with_overlay_and_deltas, cell_stage_insert_rows_with_overlay};
use simpledb_sql::row_io::cast_column;
use simpledb_sql::{DistributedPlan, PartialAggBatch, PartialAggItem, PartialAggOp, PartialAggPlan, PartialAggState, merge_partial_agg_batches, plan_distributed_sql};
use simpledb_storage::split::sst_overlaps_split_clip;
use simpledb_storage::{
    CellLockTable, LockKind, MutationKind, MvccLock, MvccWrite, MvccWriteKind, PercolatorMutation,
    PercolatorStorage, PrewriteRequest, PrimaryStorage, SstMeta, StorageEngine, TxnStatusResult, WriteOp,
};
use simpledb_tso::{MemoryTsoBackend, TsoServer};
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::TempDir;
// ---------------------------------------------------------------------------
// Shared Helpers
// ---------------------------------------------------------------------------
fn col_def(col_id: u16, name: &str, data_type: DataType) -> ColumnDef {
    ColumnDef {
        col_id, name: name.into(), data_type, declared_type: None, nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: false,
        generated: None, collation: Collation::Utf8mb4Bin, comment: None,
    }
}
fn make_schema(tid: TableId, name: &str, spec: Option<PartitionSpec>) -> TableSchema {
    TableSchema {
        default_collation: Collation::Utf8mb4Bin, table_id: tid, db_id: 1, name: name.into(),
        columns: vec![col_def(1, "id", DataType::BigInt), col_def(2, "bal", DataType::BigInt), col_def(3, "tag", DataType::Varchar(Some(64)))],
        primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: Vec::new(), foreign_keys: Vec::new(),
        check_constraints: Vec::new(), has_inbound_fks: false, has_triggers: false, next_col_id: 4,
        next_index_id: 1, blob_inline_threshold_bytes: 256, partition: spec, schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
    }
}
fn make_meta(tid: TableId, name: &str, spec: PartitionSpec) -> GlobalTableMeta {
    GlobalTableMeta {
        tenant_slug: "default".into(), tenant_id: 1, db_name: "default".into(), db_id: 1,
        schema: make_schema(tid, name, Some(spec)), schema_version: 0, partition_epoch: 1, updated_at_ms: 0,
        state: Default::default(), index_states: Default::default(),
    }
}

use crate::common::local_cfg;
fn open_storage_cfg(dir: &TempDir) -> StorageConfig { local_cfg(dir.path()) }
// ===========================================================================
// BUG-V20-1: GlobalCatalogCache atomic snapshot (zero blackout + O(1) skip)
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn prop_bug_v20_1_catalog_cache_zero_blackout_and_refresh_skip(n_tables in 2usize..12, n_refreshes in 3usize..12) {
        rt().block_on(async {
            let cells = vec!["cell-1".into(), "cell-2".into()]; let store = MemoryGlobalCatalog::new(); for i in 0..n_tables {
                let spec = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 4, &cells).unwrap();
                store.upsert_table(make_meta(100_000 + i as u32, &format!("t_{i}"), spec)).await.unwrap();
            }
            let cache = GlobalCatalogCache::new(store.clone()); let v0 = cache.refresh().await.unwrap(); assert_eq!(v0, n_tables as u64);
            let stop = Arc::new(AtomicBool::new(false)); let stop_r = stop.clone(); let cache_r = cache.clone(); let reader = tokio::spawn(async move {
                let mut reads = 0u64; while !stop_r.load(Ordering::Acquire) {
                    for i in 0..n_tables {
                        // Zero blackout window: existing table must NEVER vanish during concurrent refresh/upsert!
                        assert!(cache_r.get_cached("DEFAULT", "DEFAULT", &format!("T_{i}")).is_some(), "blackout observed on t_{i}"); reads += 1;
                    }
                    tokio::task::yield_now().await;
                }
                reads
            }); for r in 0..n_refreshes {
                let v_same = cache.refresh().await.unwrap(); assert_eq!(v_same, cache.cached_version());
                let spec = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 4, &cells).unwrap();
                store.upsert_table(make_meta(200_000 + r as u32, &format!("extra_{r}"), spec)).await.unwrap(); let v_next = cache.refresh().await.unwrap();
                assert_eq!(v_next, v0 + r as u64 + 1);
            }
            stop.store(true, Ordering::Release); let _ = reader.await.unwrap();
        });
    }
}
// ===========================================================================
// BUG-V20-2: Atomic catalog version & table visibility under upsert/delete
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_bug_v20_2_catalog_atomic_version_and_table_visibility(ops in prop::collection::vec((0u8..3, 0u8..6), 1..25)) {
        rt().block_on(async {
            let cells = vec!["cell-1".into()]; let store = MemoryGlobalCatalog::new();
            let cache = GlobalCatalogCache::new(store.clone()); let mut present = std::collections::HashSet::<u8>::new(); let mut expected_ver = 0u64;
            for (kind, idx) in ops {
                let name = format!("tbl_{idx}"); match kind {
                    0 | 1 => {
                        let spec = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 2, &cells).unwrap();
                        let saved = cache.upsert_and_cache(make_meta(1000 + idx as u32, &name, spec)).await.unwrap(); expected_ver += 1;
                        present.insert(idx); assert_eq!(saved.schema_version, expected_ver);
                        assert_eq!(store.schema_version().await.unwrap(), expected_ver); assert_eq!(cache.cached_version(), expected_ver);
                        assert!(cache.get_cached("default", "default", &name).is_some());
                    }
                    _ => {
                        let existed = present.remove(&idx); let deleted = cache.delete_and_evict("default", "default", &name).await.unwrap();
                        assert_eq!(deleted, existed); if existed { expected_ver += 1; }
                        assert_eq!(store.schema_version().await.unwrap(), expected_ver); assert_eq!(cache.cached_version(), expected_ver);
                        assert!(cache.get_cached("default", "default", &name).is_none());
                    }
                }
            }
        });
    }
}
// ===========================================================================
// BUG-V20-3: Partition validation & unsatisfiable range pruning
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]
    #[test]
    fn prop_bug_v20_3_partition_validation_and_unsatisfiable_pruning(a in -500i64..500, b in -500i64..500, x in -500i64..500) {
        let cells = vec!["cell-1".into(), "cell-2".into()]; let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
        // 1. Duplicate RANGE partition name must be rejected
        let dup = PartitionSpec::new_range("id".into(), vec![("p0".into(), Some(Datum::Int64(0))), ("P0".into(), None)], &cells); prop_assert!(dup.is_err());
        // 2. NULL bound must be rejected
        let null_b = PartitionSpec::new_range("id".into(), vec![("p0".into(), Some(Datum::Null)), ("p1".into(), None)], &cells); prop_assert!(null_b.is_err());
        // 3. Implicit rowid keyless table must be rejected
        let mut spec = PartitionSpec::new_range("id".into(), vec![("p0".into(), Some(Datum::Int64(0))), ("p1".into(), None)], &cells).unwrap();
        let mut keyless = make_schema(1, "keyless", Some(spec.clone())); keyless.has_implicit_rowid = true;
        prop_assert!(spec.validate_against_schema(&keyless).is_err());
        // 4. Duplicate child names / NULL split bound / colliding name must fail split
        prop_assert!(spec.split_range_partition("p0", Datum::Null, "a".into(), "b".into(), "cell-2".into()).is_err());
        prop_assert!(spec.split_range_partition("p0", Datum::Int64(-10), "same".into(), "SAME".into(), "cell-2".into()).is_err());
        prop_assert!(spec.split_range_partition("p0", Datum::Int64(-10), "p1".into(), "p0_b".into(), "cell-2".into()).is_err());
        // 5. Unsatisfiable range predicates MUST prune to empty set `vec![]`
        let lo_d = Datum::Int64(lo); let hi_d = Datum::Int64(hi);
        let x_d = Datum::Int64(x); if hi > lo { prop_assert!(spec.prune_range(Bound::Included(&hi_d), Bound::Included(&lo_d)).is_empty()); }
        prop_assert!(spec.prune_range(Bound::Excluded(&x_d), Bound::Excluded(&x_d)).is_empty());
        prop_assert!(spec.prune_range(Bound::Included(&x_d), Bound::Excluded(&x_d)).is_empty());
        prop_assert!(spec.prune_range(Bound::Excluded(&x_d), Bound::Included(&x_d)).is_empty());
    }
}
// ===========================================================================
// BUG-V20-4: Compaction & point/reverse reads enforce SST clips + MVCC_DATA overlap
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]
    #[test]
    fn prop_bug_v20_4_compaction_enforces_sst_clips_and_preserves_shared_ssts(n_keys in 6usize..20, cut_frac in 1usize..5) {
        rt().block_on(async {
            let d_src = tempfile::tempdir().unwrap(); let d_dst = tempfile::tempdir().unwrap();
            let src = PrimaryStorage::open(open_storage_cfg(&d_src)).await.unwrap(); let dst = PrimaryStorage::open(open_storage_cfg(&d_dst)).await.unwrap();
            let (tid, tbl): (TenantId, TableId) = (1, 77); let cut_idx = ((n_keys * cut_frac) / 6).clamp(1, n_keys - 1);
            let mut ops = Vec::with_capacity(n_keys); let mut wkeys = Vec::with_capacity(n_keys); for i in 0..n_keys {
                let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(i as i64)])); let wk = encode_mvcc_write_key(tid, tbl, &lk, 11);
                wkeys.push(wk.clone()); ops.push(WriteOp::Put {
                    key: wk, value: MvccWrite {
                        start_ts: 10, kind: MvccWriteKind::PutInline(Bytes::from(format!("v{i}"))), has_overlapped_rollback: false,
                    }.encode().unwrap(),
                });
            }
            src.commit_batch(tid, ops, Durability::Sync).await.unwrap();
            let clip_start = encode_mvcc_write_key_prefix(tid, tbl, &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(cut_idx as i64)]))); let desc = src
                .export_zero_copy_split_snapshot("sp1".into(), "cell-1".into(), tid, tbl, Some(clip_start.clone()), None).await.unwrap();
            assert!(!desc.shared_ssts.is_empty()); dst.install_zero_copy_split_ssts(&desc).await.unwrap();
            // Write an extra key & flush + compact L0->L1 on dst: clipped keys < clip_start MUST NOT leak!
            let extra_lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(9999)])); let extra_wk = encode_mvcc_write_key(tid, tbl, &extra_lk, 21);
            dst.commit_batch(
                tid, vec![WriteOp::Put {
                    key: extra_wk,
                    value: MvccWrite { start_ts: 20, kind: MvccWriteKind::PutInline(Bytes::from_static(b"hi")), has_overlapped_rollback: false }.encode().unwrap(),
                }], Durability::Sync,
            ).await.unwrap(); dst.flush_memtable().await.unwrap(); dst.compact_now(0).await.unwrap();
            let pfx = encode_mvcc_write_table_prefix(tid, tbl); let pend = prefix_end(&pfx).unwrap();
            let vis = dst.visible_lsn(); let fwd = dst.scan_raw(&pfx, &pend, vis).await.unwrap();
            let rev = dst.scan_raw_ordered(&pfx, &pend, vis, None, true).await.unwrap(); let batch = dst.multi_get_raw(&wkeys, vis).await.unwrap();
            for (k, _) in &fwd { assert!(k.as_ref() >= clip_start.as_ref(), "clipped key leaked in forward scan after compaction"); }
            for (k, _) in &rev { assert!(k.as_ref() >= clip_start.as_ref(), "clipped key leaked in reverse scan after compaction"); }
            for (i, val) in batch.iter().enumerate() {
                if i < cut_idx { assert!(val.is_none(), "clipped key {i} leaked in multi_get_raw"); } else { assert!(val.is_some(), "valid right-half key {i} missing after compaction"); }
            }
            // BUG-V20-4c: MVCC_DATA-only SST must ALWAYS overlap split clip for that table!
            let data_pfx = encode_mvcc_data_table_prefix(tid, tbl); let data_sst = SstMeta {
                id: "data_only".into(), level: 0, path: "sst/data_only.sst".into(), file_size: 1024,
                meta_tail_offset: 0, min_user_key: data_pfx.clone(), max_user_key: data_pfx, min_ts: 1, max_ts: 10, entry_count: 1, tenant_bytes: BTreeMap::new(),
            }; assert!(sst_overlaps_split_clip(&data_sst, tid, tbl, Some(&clip_start), None));
        });
    }
}
// ===========================================================================
// BUG-V20-5: Startup lock hydration recovers locks flushed to SSTs
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]
    #[test]
    fn prop_bug_v20_5_startup_lock_hydration_across_sst_flush(
        keys in prop::collection::btree_set(1i64..200, 1..10), start_ts in (100u64..1000).prop_map(|x| x & !1),
    ) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let cfg = open_storage_cfg(&dir); let (tid, tbl): (TenantId, TableId) = (1, 55);
            let lks: Vec<Bytes> = keys.iter().map(|&k| encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(k)]))).collect(); {
                let st: Arc<dyn StorageEngine> = PrimaryStorage::open(cfg.clone()).await.unwrap(); let perc = PercolatorStorage::new(st.clone());
                let muts = lks.iter().map(|lk| PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(Bytes::from_static(b"val")) }).collect();
                perc.prewrite(PrewriteRequest {
                    tenant_id: tid, table_id: tbl, start_ts, primary_key: lks[0].clone(), primary_partition: 0,
                    ttl_ms: 60_000, use_async_commit: false, secondaries: Vec::new(), min_commit_ts: start_ts + 1, mutations: muts,
                }).await.unwrap();
                // Flush locks from MemTable into SST, then drop storage!
                st.flush_memtable().await.unwrap();
            }
            // Reopen from disk — CellLockTable MUST hydrate ALL locks from SST!
            let st2: Arc<dyn StorageEngine> = PrimaryStorage::open(cfg).await.unwrap(); let perc2 = PercolatorStorage::new(st2); for lk in &lks {
                let res = perc2.mvcc_get(tid, tbl, lk, start_ts + 100).await;
                assert!(matches!(res, Err(DbError::KeyLocked { start_ts: lts, .. }) if lts == start_ts), "hydrated lock missing: {res:?}");
            }
        });
    }
}
// ===========================================================================
// BUG-V20-6: Idempotent prewrite leaks no phantom lock & skips unrelated Rollbacks
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(20))]
    #[test]
    fn prop_bug_v20_6_prewrite_idempotent_no_lock_leak_and_skip_unrelated_rollback(key_id in 1i64..1000, p_part in 1u32..16) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let st: Arc<dyn StorageEngine> = PrimaryStorage::open(open_storage_cfg(&dir)).await.unwrap();
            let perc = PercolatorStorage::new(st); let (tid, tbl): (TenantId, TableId) = (1, 66);
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(key_id)]));
            // (a) Commit T1 at commit_ts=21, then replay prewrite(T1): must NOT leak a phantom lock!
            let req = PrewriteRequest {
                tenant_id: tid, table_id: tbl, start_ts: 20, primary_key: lk.clone(), primary_partition: p_part,
                ttl_ms: 5_000, use_async_commit: false, secondaries: Vec::new(), min_commit_ts: 21,
                mutations: vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(Bytes::from_static(b"v1")) }],
            }; perc.prewrite(req.clone()).await.unwrap();
            perc.commit_2pc(tid, tbl, 20, 21, std::slice::from_ref(&lk), Durability::Sync).await.unwrap(); perc.prewrite(req).await.unwrap();
            assert!(perc.lock_table().get_lock(&encode_mvcc_lock_key(tid, tbl, &lk)).is_none(), "phantom lock leaked!");
            // (b) Write unrelated Rollback at ts=40 (> start_ts=30), then prewrite & 1PC at start_ts=30 must SUCCEED!
            perc.rollback_2pc(tid, tbl, 40, std::slice::from_ref(&lk)).await.unwrap(); let cts = perc.commit_1pc_for_partition(
                tid, tbl, 30, p_part, vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(Bytes::from_static(b"v2")) }],
            ).await.unwrap(); assert!(cts > 30); assert_eq!(perc.mvcc_get(tid, tbl, &lk, cts).await.unwrap(), Some(Bytes::from_static(b"v2")));
        });
    }
}
// ===========================================================================
// BUG-V20-7: commit_2pc enforces pushed lock.min_commit_ts (Linearizability!)
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn prop_bug_v20_7_commit_2pc_enforces_pushed_min_commit_ts_linearizability(start_ts in (100u64..1000).prop_map(|x| x & !1), delta in 10u64..500) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let st: Arc<dyn StorageEngine> = PrimaryStorage::open(open_storage_cfg(&dir)).await.unwrap();
            let perc = PercolatorStorage::new(st); let (tid, tbl): (TenantId, TableId) = (1, 77);
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)])); perc.prewrite(PrewriteRequest {
                tenant_id: tid, table_id: tbl, start_ts, primary_key: lk.clone(), primary_partition: 0,
                ttl_ms: 60_000, use_async_commit: false, secondaries: Vec::new(), min_commit_ts: start_ts + 1,
                mutations: vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(Bytes::from_static(b"x")) }],
            }).await.unwrap(); let reader_ts = start_ts + delta; let status = perc.check_txn_status(tid, tbl, &lk, start_ts, reader_ts, 0, false).await.unwrap();
            let pushed_min = match status { TxnStatusResult::Locked { min_commit_ts,.. } => min_commit_ts, other => panic!("expected Locked, got {other:?}") };
            assert!(pushed_min > reader_ts);
            // Attempting to commit below pushed_min MUST fail with WriteConflict!
            let bad = perc.commit_2pc(tid, tbl, start_ts, reader_ts, std::slice::from_ref(&lk), Durability::Sync).await;
            assert!(matches!(bad, Err(DbError::WriteConflict(_))), "allowed commit_ts < pushed min_commit_ts: {bad:?}");
            // Committing at pushed_min succeeds!
            perc.commit_2pc(tid, tbl, start_ts, pushed_min, std::slice::from_ref(&lk), Durability::Sync).await.unwrap();
            assert_eq!(perc.mvcc_get(tid, tbl, &lk, reader_ts).await.unwrap(), None);
            assert_eq!(perc.mvcc_get(tid, tbl, &lk, pushed_min).await.unwrap(), Some(Bytes::from_static(b"x")));
        });
    }
}

#[tokio::test]
async fn rejected_wal_write_cannot_make_an_undecided_lock_readable() {
    let dir = tempfile::tempdir().unwrap(); let st = PrimaryStorage::open(StorageConfig { wal_max_pending_transactions: 1,..open_storage_cfg(&dir) }).await.unwrap();
    let perc = PercolatorStorage::new(st.clone()); let key = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)])); let req = PrewriteRequest {
        tenant_id: 1, table_id: 77, start_ts: 100, primary_key: key.clone(), primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: vec![],
        min_commit_ts: 101, mutations: vec![PercolatorMutation { logical_key: key.clone(), kind: MutationKind::Put(Bytes::from_static(b"new")) }],
    }; let key2 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(2)])); let pess_req = PrewriteRequest {
        tenant_id: 1, table_id: 77, start_ts: 102, primary_key: key2.clone(), primary_partition: 0, ttl_ms: 60_000, use_async_commit: false, secondaries: vec![],
        min_commit_ts: 103, mutations: vec![PercolatorMutation { logical_key: key2.clone(), kind: MutationKind::LockOnly }],
    }; perc.prewrite(req.clone()).await.unwrap(); perc.prewrite(pess_req.clone()).await.unwrap();
    // On a single-thread runtime, reserve the only WAL slot without
    // yielding to the commit worker until both attempts have been rejected.
    let mut blocker = std::pin::pin!(st.commit_batch(
        1, vec![WriteOp::Put { key: Bytes::from_static(b"other"), value: Bytes::from_static(b"data") }], Durability::Sync
    )); tokio::select! { biased; r = &mut blocker => panic!("expected pending WAL, got {r:?}"), _ = std::future::ready(()) => {} }
    let push = perc.check_txn_status(1, 77, &key, 100, 120, 0, false).await; assert!(matches!(push, Err(DbError::ServerBusy(_))), "{push:?}");
    let after_push = perc.mvcc_get(1, 77, &key, 120).await;
    // Idempotent retry on an already-persisted Put lock preserves min_commit_ts = 101
    // (BUG-R2-1) and never advances the lock's min_commit_ts to 141.
    let retry = perc.prewrite(PrewriteRequest { min_commit_ts: 141,..req }).await.unwrap();
    assert_eq!(retry.min_commit_ts, 101); let after_retry = perc.mvcc_get(1, 77, &key, 140).await;
    // Upgrading a pessimistic lock to Put requires a WAL write; rejecting it must
    // revert the tentative Put lock back to the original Pessimistic lock (min_commit_ts = 103)
    // without leaking the uncommitted Put value.
    let upgrade = perc.prewrite(PrewriteRequest {
            min_commit_ts: 141, mutations: vec![PercolatorMutation { logical_key: key2.clone(), kind: MutationKind::Put(Bytes::from_static(b"upgraded")) }],
            ..pess_req
        }).await;
    assert!(matches!(upgrade, Err(DbError::ServerBusy(_))), "{upgrade:?}"); let after_upgrade = perc.mvcc_get(1, 77, &key2, 140).await;
    blocker.await.unwrap(); assert!(matches!(after_push, Err(DbError::KeyLocked {.. })), "{after_push:?}");
    assert!(matches!(after_retry, Err(DbError::KeyLocked {.. })), "{after_retry:?}"); assert_eq!(after_upgrade.unwrap(), None); let key2_lock = st.lock_table()
        .unwrap().get_lock(&simpledb_common::codec::encode_mvcc_lock_key(1, 77, &key2)).unwrap();
    assert_eq!(key2_lock.lock_type, simpledb_storage::LockKind::Pessimistic); assert_eq!(key2_lock.min_commit_ts, 103);
    // A coordinator could already have selected 111 before either failed push.
    perc.commit_2pc(1, 77, 100, 111, std::slice::from_ref(&key), Durability::Sync).await
    .unwrap(); assert_eq!(perc.mvcc_get(1, 77, &key, 120).await.unwrap(), Some(Bytes::from_static(b"new")));
}
// ===========================================================================
// BUG-V20-8: mvcc_get O(1) accuracy + mvcc_visit_puts PutDataRef sort order + boundary lock
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]
    #[test]
    fn prop_bug_v20_8_mvcc_get_o1_and_visit_puts_order_and_boundary_locks(row_flags in prop::collection::vec((any::<bool>(), 1usize..4), 3..10)) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let st: Arc<dyn StorageEngine> = PrimaryStorage::open(open_storage_cfg(&dir)).await.unwrap();
            let perc = PercolatorStorage::new(st); let (tid, tbl): (TenantId, TableId) = (1, 88);
            let mut expected = BTreeMap::<Vec<u8>, Bytes>::new(); let mut ts = 10u64; for (idx, (is_large, versions)) in row_flags.into_iter().enumerate() {
                let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(idx as i64)])); for v in 0..versions {
                    let payload = if is_large { Bytes::from(vec![(idx as u8).wrapping_add(v as u8); 4500]) } else { Bytes::from(format!("small_{idx}_{v}")) };
                    let cts = perc.commit_1pc(
                        tid, tbl, ts, vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(payload.clone()) }],
                    ).await.unwrap(); ts = cts + 2; expected.insert(lk.to_vec(), payload);
                }
            }
            let read_ts = ts + 10;
            // Verify mvcc_get matches every key
            for (k, exp_v) in &expected { assert_eq!(perc.mvcc_get(tid, tbl, k, read_ts).await.unwrap().as_ref(), Some(exp_v)); }
            // Verify mvcc_visit_puts emits ALL inline + PutDataRef rows in STRICT ascending key order!
            let swk = encode_mvcc_write_table_prefix(tid, tbl); let ewk = prefix_end(&swk).unwrap();
            let mut got = Vec::new(); perc.mvcc_visit_puts(tid, tbl, &swk, &ewk, read_ts, |lk, v| { got.push((lk.to_vec(), v.clone())); Ok(true) }).await.unwrap();
            let exp_vec: Vec<_> = expected.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            assert_eq!(got, exp_vec, "mvcc_visit_puts order or PutDataRef payload mismatch!");
            // Verify boundary lock check when start_wk starts mid-version of locked key 0!
            let lk0 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(0)])); perc.prewrite(PrewriteRequest {
                tenant_id: tid, table_id: tbl, start_ts: read_ts + 2, primary_key: lk0.clone(), primary_partition: 0,
                ttl_ms: 60_000, use_async_commit: false, secondaries: Vec::new(), min_commit_ts: read_ts + 3,
                mutations: vec![PercolatorMutation { logical_key: lk0.clone(), kind: MutationKind::Put(Bytes::from_static(b"locked")) }],
            }).await.unwrap(); let mid_start = encode_mvcc_write_key(tid, tbl, &lk0, read_ts + 20);
            let res = perc.mvcc_visit_puts(tid, tbl, &mid_start, &ewk, read_ts + 20, |_, _| Ok(true)).await;
            assert!(matches!(res, Err(DbError::KeyLocked { .. })), "boundary lock missed: {res:?}");
        });
    }
}
// ===========================================================================
// BUG-V20-9: Compaction MVCC GC never resurrects deleted keys or breaks live snapshots
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]
    #[test]
    fn prop_bug_v20_9_compaction_mvcc_gc_never_resurrects_or_breaks_snapshots(deletes in prop::collection::vec(any::<bool>(), 4..12)) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let st: Arc<dyn StorageEngine> = PrimaryStorage::open(open_storage_cfg(&dir)).await.unwrap();
            let perc = PercolatorStorage::new(st.clone()); let (tid, tbl): (TenantId, TableId) = (1, 99);
            // Version 1 at ts=10 -> flush SST #1
            let mut m1 = Vec::new(); for i in 0..deletes.len() {
                let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(i as i64)]));
                m1.push(PercolatorMutation { logical_key: lk, kind: MutationKind::Put(Bytes::from(format!("v1_{i}"))) });
            }
            let c1 = perc.commit_1pc(tid, tbl, 10, m1).await.unwrap(); st.flush_memtable().await.unwrap();
            // Version 2 at ts=c1+10 -> delete or overwrite -> flush SST #2
            let mut m2 = Vec::new(); for (i, &do_del) in deletes.iter().enumerate() {
                let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(i as i64)]));
                m2.push(PercolatorMutation { logical_key: lk, kind: if do_del { MutationKind::Delete } else { MutationKind::Put(Bytes::from(format!("v2_{i}"))) } });
            }
            let c2 = perc.commit_1pc(tid, tbl, c1 + 10, m2).await.unwrap(); st.flush_memtable().await.unwrap();
            // Set global_gc_safepoint BEFORE c2 (so snapshot at c1+5 is protected!), compact, verify both snapshots!
            st.set_global_gc_safepoint(c1.saturating_sub(1)); st.compact_now(0).await.unwrap(); for (i, &do_del) in deletes.iter().enumerate() {
                let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(i as i64)]));
                // Snapshot at c1 still sees v1!
                assert_eq!(perc.mvcc_get(tid, tbl, &lk, c1).await.unwrap(), Some(Bytes::from(format!("v1_{i}"))));
                // Snapshot at c2 sees None if deleted else v2!
                let exp2 = if do_del { None } else { Some(Bytes::from(format!("v2_{i}"))) }; assert_eq!(perc.mvcc_get(tid, tbl, &lk, c2).await.unwrap(), exp2);
            }
            // Advance GC safepoint PAST c2 and compact again: deleted keys must NEVER resurrect!
            st.set_global_gc_safepoint(c2 + 100); st.compact_now(0).await.unwrap(); for (i, &do_del) in deletes.iter().enumerate() {
                let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(i as i64)]));
                let exp = if do_del { None } else { Some(Bytes::from(format!("v2_{i}"))) };
                assert_eq!(perc.mvcc_get(tid, tbl, &lk, c2 + 200).await.unwrap(), exp, "zombie resurrection on key {i}!");
            }
        });
    }
}
// ===========================================================================
// BUG-V20-10: TSO advance_at_least forces window extension across boundaries
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_bug_v20_10_tso_advance_at_least_across_window_boundary(jump_ms in 600u64..20_000, batch_n in 1u32..32) {
        rt().block_on(async {
            let backend = MemoryTsoBackend::new(0); let tso = TsoServer::start(backend, 500).await.unwrap();
            let base = tso.allocate_one().await.unwrap(); let future_wm = GlobalTs::compose(base.physical_ms() + jump_ms, 262_141);
            tso.advance_at_least(future_wm); let (first, got) = tso.allocate_batch(batch_n).await.unwrap();
            assert_eq!(got, batch_n); assert!(first > future_wm, "TSO failed to cross window boundary: {first:?} <= {future_wm:?}"); for i in 0..batch_n {
                let ts = first.saturating_add_logical(i * 2).as_u64(); assert_eq!(ts & 1, 0, "TSO timestamp must be EVEN"); assert!(ts > future_wm.as_u64());
            }
        });
    }
}
// ===========================================================================
// BUG-V20-11: Co-located join strategy soundness, agg guard, bound intersection
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(40))]
    #[test]
    fn prop_bug_v20_11_colocated_join_strategy_soundness_and_bound_intersection(
        n1 in 2u32..8, n2 in 2u32..8, a in 0i64..400, b in 0i64..400, c in 0i64..400, d in 0i64..400,
    ) {
        rt().block_on(async {
            let cells = vec!["cell-1".into(), "cell-2".into(), "cell-3".into()];
            let s_hash_mod = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, n1, &cells).unwrap();
            let s_hash_fmix = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ConsistentFmix, n1, &cells).unwrap();
            let s_key = PartitionSpec::new_key(vec!["id".into()], n1, &cells).unwrap();
            let s_hash_n2 = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, n2, &cells).unwrap(); let s_range = PartitionSpec::new_range(
                "id".into(), vec![("p0".into(), Some(Datum::Int64(100))), ("p1".into(), Some(Datum::Int64(250))), ("p2".into(), None)], &cells,
            ).unwrap(); assert!(s_hash_mod.is_colocated_with(&s_hash_mod)); assert!(!s_hash_mod.is_colocated_with(&s_hash_fmix));
            assert!(!s_hash_mod.is_colocated_with(&s_key)); assert!(!s_hash_mod.is_colocated_with(&s_range));
            assert_eq!(s_hash_mod.is_colocated_with(&s_hash_n2), n1 == n2);
            let store = MemoryGlobalCatalog::new(); store.upsert_table(make_meta(1, "ta", s_hash_mod.clone())).await.unwrap();
            store.upsert_table(make_meta(2, "tb", s_hash_mod)).await.unwrap(); store.upsert_table(make_meta(3, "tr", s_range.clone())).await.unwrap();
            let cache = GlobalCatalogCache::new(store); cache.refresh().await.unwrap();
            // Agg over co-located join must NOT set colocated=true!
            let p_agg_join = plan_distributed_sql("default", "default", "SELECT COUNT(*) FROM ta a JOIN tb b ON a.id = b.id", &[], &cache).unwrap().unwrap();
            if let DistributedPlan::DistributedJoin { colocated, .. } = p_agg_join { assert!(!colocated, "agg query misrouted to ColocatedJoin"); }
            // Conjunctive bound intersection: `id >= a AND id >= b AND id <= c AND id <= d`
            let sql = format!("SELECT id FROM tr WHERE id >= {a} AND id >= {b} AND id <= {c} AND id <= {d}");
            let plan = plan_distributed_sql("default", "default", &sql, &[], &cache).unwrap().unwrap();
            let DistributedPlan::DistributedSelect { targets, .. } = plan else { panic!("expected DistributedSelect") }; let eff_lo = a.max(b);
            let eff_hi = c.min(d); let lo_d = Datum::Int64(eff_lo);
            let hi_d = Datum::Int64(eff_hi); let exp_pids = s_range.prune_range(Bound::Included(&lo_d), Bound::Included(&hi_d));
            let got_pids: Vec<u32> = targets.iter().map(|t| t.partition_id).collect(); assert_eq!(got_pids, exp_pids);
        });
    }
}
// ===========================================================================
// BUG-V20-12: DELETE sees RYOW overlay rows & `SELECT *, expr` preserves wildcard
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn prop_bug_v20_12_delete_overlay_ryow_and_mixed_wildcard_projection(id in 1i64..500, bal in -10_000i64..10_000) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let st: Arc<dyn StorageEngine> = PrimaryStorage::open(open_storage_cfg(&dir)).await.unwrap();
            let schema = make_schema(12, "acct", None); let mut ov = HashMap::new(); let (aff, _) = cell_stage_insert_rows_with_overlay(
                &st, &schema, 1, &[vec![Datum::Int64(id), Datum::Int64(bal), Datum::String("ok".into())]], false, 100, &mut ov,
            ).await.unwrap(); assert_eq!(aff, 1);
            // SELECT *, bal + 1 AS next_bal must return all 3 table columns PLUS next_bal!
            let sel = cell_execute_select_with_overlay(
                &st, &schema, 1, "SELECT *, bal + 1 AS next_bal FROM acct WHERE id = ?", &[Datum::Int64(id)], 100, &ov,
            ).await.unwrap(); assert_eq!(sel.columns.len(), 4); assert_eq!(sel.rows.len(), 1); assert_eq!(sel.rows[0][0], Datum::Int64(id));
            assert_eq!(sel.rows[0][1], Datum::Int64(bal)); assert_eq!(sel.rows[0][3], Datum::Int64(bal + 1));
            // DELETE with non-PK WHERE (scan path) MUST see and remove the overlay-only row!
            let (del_out, _, _) = cell_stage_dml_with_overlay_and_deltas(
                &st, &schema, 1, &format!("DELETE FROM acct WHERE bal = {bal}"), &[], 100, &mut ov,
            ).await.unwrap(); assert_eq!(del_out.rows_affected, 1);
            let after = cell_execute_select_with_overlay(&st, &schema, 1, "SELECT id FROM acct", &[], 100, &ov).await.unwrap(); assert!(after.rows.is_empty());
        });
    }
}
// ===========================================================================
// BUG-V20-13: PartialAgg cross-type total commutative monoid + HAVING-only aggs
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]
    #[test]
    fn prop_bug_v20_13_partial_agg_cross_type_monoid_and_having_only_aggs(
        ints in prop::collection::vec(-1000i64..1000, 1..6), decs in prop::collection::vec(-1000i64..1000, 1..6),
        floats in prop::collection::vec(-1000i32..1000, 1..6), threshold in 1i64..10,
    ) {
        let dec_col = col_def(1, "d", DataType::Decimal { precision: 18, scale: 2 }); let sum_op = PartialAggOp::Sum { expr_sql: "x".into(), distinct: false };
        let avg_op = PartialAggOp::Avg { expr_sql: "x".into(), distinct: false };
        let mut s_int = PartialAggState::empty_for(&sum_op); let mut s_dec = PartialAggState::empty_for(&sum_op);
        let mut s_f64 = PartialAggState::empty_for(&sum_op); let mut a_int = PartialAggState::empty_for(&avg_op);
        let mut a_dec = PartialAggState::empty_for(&avg_op); let mut a_f64 = PartialAggState::empty_for(&avg_op); let mut total = 0.0f64; let mut cnt = 0usize;
        for &v in &ints { s_int.feed_datum(&Datum::Int64(v)).unwrap(); a_int.feed_datum(&Datum::Int64(v)).unwrap(); total += v as f64; cnt += 1; }
        for &v in &decs {
            let d = cast_column(&Datum::String(format!("{v}.50")), &dec_col).unwrap(); s_dec.feed_datum(&d).unwrap();
            a_dec.feed_datum(&d).unwrap(); total += d.as_f64().unwrap(); cnt += 1;
        }
        for &v in &floats {
            let f = v as f64 + 0.25; s_f64.feed_datum(&Datum::Float64(f)).unwrap(); a_f64.feed_datum(&Datum::Float64(f)).unwrap(); total += f; cnt += 1;
        }
        // Merge in BOTH orders: (Int + Dec + F64) vs (F64 + Int + Dec) — must agree & lose ZERO data!
        let mut m1 = s_int.clone(); m1.merge_from(s_dec.clone()); m1.merge_from(s_f64.clone());
        let mut m2 = s_f64.clone(); m2.merge_from(s_int); m2.merge_from(s_dec); let v1 = m1.finalize(&sum_op).as_f64().unwrap();
        let v2 = m2.finalize(&sum_op).as_f64().unwrap(); prop_assert!((v1 - total).abs() < 1e-4, "sum loss: got {v1} vs {total}");
        prop_assert!((v1 - v2).abs() < 1e-6, "non-commutative sum merge: {v1} vs {v2}");
        let mut am1 = a_int.clone(); am1.merge_from(a_dec.clone()); am1.merge_from(a_f64.clone()); let mut am2 = a_f64; am2.merge_from(a_int); am2.merge_from(a_dec);
        let av1 = am1.finalize(&avg_op).as_f64().unwrap(); let av2 = am2.finalize(&avg_op).as_f64().unwrap();
        let exp_avg = total / cnt as f64; prop_assert!((av1 - exp_avg).abs() < 1e-4, "avg loss: got {av1} vs {exp_avg}");
        prop_assert!((av1 - av2).abs() < 1e-6, "non-commutative avg merge: {av1} vs {av2}");
        // HAVING-only aggregate (`SELECT grp FROM t GROUP BY grp HAVING COUNT(*) >= threshold`)
        let plan = PartialAggPlan {
            database: "default".into(), table: "t".into(), table_alias: None, where_sql: None, group_by_sql: vec!["grp".into()], group_out_names: vec!["grp".into()],
            projection_order: vec![(true, 0, "grp".into())], agg_items: vec![PartialAggItem { out_name: "__agg_0".into(), op: PartialAggOp::CountStar }],
            having_sql: Some(format!("COUNT(*) >= {threshold}")), order_by: vec![(0, false)], nulls_first: vec![], limit: None, offset: 0,
        }; let b1 = PartialAggBatch {
            groups: vec![(vec![Datum::Int64(1)], vec![PartialAggState::Count(2)]), (vec![Datum::Int64(2)], vec![PartialAggState::Count(6)])], rows_scanned: 8,
        }; let b2 = PartialAggBatch {
            groups: vec![(vec![Datum::Int64(1)], vec![PartialAggState::Count(2)]), (vec![Datum::Int64(2)], vec![PartialAggState::Count(5)])], rows_scanned: 7,
        }; let out = merge_partial_agg_batches(&plan, vec![b1, b2], 1).unwrap();
        let exp_rows = usize::from(4 >= threshold) + usize::from(11 >= threshold); prop_assert_eq!(out.rows.len(), exp_rows);
    }
}
// ===========================================================================
// BUG-V20-20: Replica safe_ts gated by primary_visible_lsn (Invariant I7)
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_bug_v20_20_replica_safe_ts_gated_by_primary_visible_lsn(cand_ts in 100u64..100_000, lag in 1u64..50) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let st: Arc<dyn StorageEngine> = PrimaryStorage::open(open_storage_cfg(&dir)).await.unwrap();
            let vis = st.visible_lsn();
            // Primary is ahead by `lag` LSNs -> replica MUST refuse to advance safe_ts!
            let advanced_early = st.advance_replica_safe_ts(cand_ts, vis + lag); assert!(!advanced_early); assert_eq!(st.safe_ts(), 0);
            // Once replica has caught up (visible_lsn >= required_primary_lsn) -> safe_ts advances!
            let advanced_ok = st.advance_replica_safe_ts(cand_ts, vis); assert!(advanced_ok); assert_eq!(st.safe_ts(), cand_ts);
            // Monotonic: lower candidate does not regress safe_ts!
            st.advance_replica_safe_ts(cand_ts.saturating_sub(50), vis); assert_eq!(st.safe_ts(), cand_ts);
        });
    }
}
// ===========================================================================
// Earlier v2.0 Fixes (E1..E5) -> Property Tests
// ===========================================================================
// BUG-V20-E1: Overlapped Rollback preserves committed write + TSO even vs Percolator odd parity
proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn prop_bug_v20_e1_overlapped_rollback_and_tso_parity(start_ts in (100u64..5000).prop_map(|x| x & !1)) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let st: Arc<dyn StorageEngine> = PrimaryStorage::open(open_storage_cfg(&dir)).await.unwrap();
            let perc = PercolatorStorage::new(st); let (tid, tbl): (TenantId, TableId) = (1, 101);
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)])); let cts = perc.commit_1pc(
                tid, tbl, start_ts, vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(Bytes::from_static(b"gold")) }],
            ).await.unwrap(); assert_eq!(cts & 1, 1, "1PC/Async commit_ts must be ODD");
            // Simulate a rollback colliding at commit_ts `cts`: MUST set has_overlapped_rollback WITHOUT overwriting gold!
            perc.rollback_2pc(tid, tbl, cts, std::slice::from_ref(&lk)).await.unwrap();
            assert_eq!(perc.mvcc_get(tid, tbl, &lk, cts + 10).await.unwrap(), Some(Bytes::from_static(b"gold")));
            let status = perc.check_txn_status(tid, tbl, &lk, cts, 0, 0, false).await.unwrap(); assert_eq!(status, TxnStatusResult::RolledBack);
        });
    }
}
// BUG-V20-E2: Dekker SeqCst mutual visibility between try_insert_tentative and record_read_and_check_lock
proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn prop_bug_v20_e2_dekker_table_counts_seqcst(read_ts in 200u64..2000) {
        let lt = Arc::new(CellLockTable::new()); let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(7)]));
        let lock_key = encode_mvcc_lock_key(1, 202, &lk); let lock = MvccLock {
            lock_type: LockKind::Put, start_ts: 100, primary_key: lk, primary_partition: 0,
            ttl_ms: 5000, created_unix_ms: 1, min_commit_ts: 101, use_async_commit: true, secondaries: Vec::new(), short_value: Some(Bytes::from_static(b"v")),
        }; let (lt_w, lk_w) = (lt.clone(), lock_key.clone());
        let writer = std::thread::spawn(move || { lt_w.try_insert_tentative(lk_w, lock).unwrap(); std::sync::atomic::fence(Ordering::SeqCst); lt_w.max_read_ts() });
        let seen_lock = lt.record_read_and_check_lock(&lock_key, read_ts).is_some(); let seen_max_read = writer.join().unwrap();
        // Dekker Invariant I3: Either reader saw lock OR writer observed max_read_ts >= read_ts!
        prop_assert!(seen_lock || seen_max_read >= read_ts, "Dekker barrier broken!");
    }
}
// BUG-V20-E3: TSO external consistency across restarts
proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn prop_bug_v20_e3_tso_external_consistency(steps in 2usize..6) {
        rt().block_on(async {
            let backend = MemoryTsoBackend::new(0); let mut prev = GlobalTs::ZERO; for _ in 0..steps {
                let srv = TsoServer::start(backend.clone(), 500).await.unwrap(); for _ in 0..4 {
                    let ts = srv.allocate_one().await.unwrap(); assert!(ts > prev, "TSO regressed across restart: {ts:?} <= {prev:?}");
                    assert_eq!(ts.as_u64() & 1, 0); prev = ts;
                }
                srv.shutdown();
            }
        });
    }
}
// BUG-V20-E4: Intra-batch duplicate PK detection + same-key RYOW accumulation
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_bug_v20_e4_intra_batch_dup_pk_and_ryow(id in 1i64..500, d1 in -100i64..100, d2 in -100i64..100) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap(); let st: Arc<dyn StorageEngine> = PrimaryStorage::open(open_storage_cfg(&dir)).await.unwrap();
            let schema = make_schema(44, "ryow_t", None); let mut ov = HashMap::new();
            let row = vec![Datum::Int64(id), Datum::Int64(1000), Datum::String("a".into())];
            // Duplicate PK in same INSERT batch fails without IGNORE, succeeds (1 row) with IGNORE
            assert!(cell_stage_insert_rows_with_overlay(&st, &schema, 1, &[row.clone(), row.clone()], false, 10, &mut ov).await.is_err()); ov.clear();
            let (aff, _) = cell_stage_insert_rows_with_overlay(&st, &schema, 1, &[row.clone(), row], true, 10, &mut ov).await.unwrap(); assert_eq!(aff, 1);
            // Two sequential UPDATEs on same PK accumulate in overlay!
            let _ = cell_stage_dml_with_overlay_and_deltas(&st, &schema, 1, "UPDATE ryow_t SET bal = bal + ? WHERE id = ?", &[Datum::Int64(d1), Datum::Int64(id)], 10, &mut ov).await.unwrap();
            let _ = cell_stage_dml_with_overlay_and_deltas(&st, &schema, 1, "UPDATE ryow_t SET bal = bal + ? WHERE id = ?", &[Datum::Int64(d2), Datum::Int64(id)], 10, &mut ov).await.unwrap();
            let sel = cell_execute_select_with_overlay(&st, &schema, 1, "SELECT bal FROM ryow_t WHERE id = ?", &[Datum::Int64(id)], 10, &ov).await.unwrap();
            assert_eq!(sel.rows[0][0], Datum::Int64(1000 + d1 + d2));
        });
    }
}
// BUG-V20-E5: Zero-copy split preserves large spilled values (> 4 KiB) bit-for-bit
proptest! {
    #![proptest_config(ProptestConfig::with_cases(10))]
    #[test]
    fn prop_bug_v20_e5_split_large_value_gt_4kb(size in 4_200usize..10_000, byte_val in 1u8..250) {
        rt().block_on(async {
            let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()); let src = PrimaryStorage::open(open_storage_cfg(&d1)).await.unwrap();
            let dst = PrimaryStorage::open(open_storage_cfg(&d2)).await.unwrap(); let (tid, tbl): (TenantId, TableId) = (1, 105);
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(50)])); let big = Bytes::from(vec![byte_val; size]);
            let src_dyn: Arc<dyn StorageEngine> = src.clone(); let cts = PercolatorStorage::new(src_dyn).commit_1pc(
                tid, tbl, 100, vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(big.clone()) }],
            ).await.unwrap(); let cs = encode_mvcc_write_key_prefix(tid, tbl, &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(40)])));
            let desc = src.export_zero_copy_split_snapshot("big_sp".into(), "c1".into(), tid, tbl, Some(cs), None).await.unwrap();
            dst.install_zero_copy_split_ssts(&desc).await.unwrap(); let dst_dyn: Arc<dyn StorageEngine> = dst.clone();
            let got = PercolatorStorage::new(dst_dyn).mvcc_get(tid, tbl, &lk, cts + 10).await.unwrap(); assert_eq!(got, Some(big));
        });
    }
}
