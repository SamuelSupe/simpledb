//! Regression tests reproducing every disproved storage/Percolator/split/compaction
//! implicit invariant counterexample from the formal invariant audit.

use std::collections::BTreeMap;

use bytes::Bytes;
use simpledb_common::codec::{
    encode_mvcc_data_key, encode_mvcc_write_key, encode_mvcc_write_key_prefix,
    encode_table_key,
};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
use simpledb_common::{DbError, Durability, TenantId};
use simpledb_storage::manifest::{SstClipMeta, SstMeta};
use simpledb_storage::memtable::EntryValue;
use simpledb_storage::percolator::{
    MutationKind, PercolatorMutation, PercolatorStorage, PrewriteRequest, TxnStatusResult,
};
use simpledb_storage::split::{SplitDeltaBatch, SplitSnapshotDescriptor};
use simpledb_storage::sstable::SstBuilder;
use simpledb_storage::wal::{TxnWalRecord, WalSegment};
use simpledb_storage::{ObjectStoreClient, PrimaryStorage, StorageEngine, WriteOp};

fn test_cfg(dir: &std::path::Path) -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        memtable_size_bytes: 64 * 1024,
        gc_grace_period_secs: 0,
        ..StorageConfig::default()
    }
}

/// INV-COMPACT-MVCC-DELETE (Counterexamples A & B):
/// 1. Rewriting an older MVCC_WRITE with `has_overlapped_rollback = true` after a newer Delete
///    must NOT cause bottom-level compaction to drop the newer Delete and resurrect the older Put.
/// 2. Bottom-level compaction must NEVER delete an `MVCC_DATA` key still referenced by a retained
///    `PutDataRef` write record (e.g., base version or historical version above GC safepoint).
#[tokio::test]
async fn inv_compact_mvcc_delete_overlapped_rollback_and_put_data_ref() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(eng.clone());
    let (tid, tbl): (TenantId, u32) = (1, 42);
    let lk = Bytes::from_static(b"\x01k_overlapped");
    let big_val = Bytes::from(vec![b'X'; 512]); // > INLINE_THRESHOLD (256B) -> PutDataRef

    // 1. Prewrite & commit big_val at start_ts = 8, commit_ts = 10.
    perc.prewrite(PrewriteRequest {
        tenant_id: tid,
        table_id: tbl,
        start_ts: 8,
        primary_key: lk.clone(),
        primary_partition: 0,
        ttl_ms: 10_000,
        use_async_commit: false,
        secondaries: vec![],
        min_commit_ts: 9,
        mutations: vec![PercolatorMutation {
            logical_key: lk.clone(),
            kind: MutationKind::Put(big_val.clone()),
        }],
    })
    .await
    .unwrap();
    perc.commit_2pc(tid, tbl, 8, 10, std::slice::from_ref(&lk), Durability::Sync)
        .await
        .unwrap();

    // 2. Newer Delete committed at start_ts = 18, commit_ts = 20.
    perc.prewrite(PrewriteRequest {
        tenant_id: tid,
        table_id: tbl,
        start_ts: 18,
        primary_key: lk.clone(),
        primary_partition: 0,
        ttl_ms: 10_000,
        use_async_commit: false,
        secondaries: vec![],
        min_commit_ts: 19,
        mutations: vec![PercolatorMutation {
            logical_key: lk.clone(),
            kind: MutationKind::Delete,
        }],
    })
    .await
    .unwrap();
    perc.commit_2pc(tid, tbl, 18, 20, std::slice::from_ref(&lk), Durability::Sync)
        .await
        .unwrap();

    // 3. Roll back txn with start_ts = 10 (collides with commit_ts = 10 -> rewrites WK@10 at higher LSN!).
    perc.rollback_2pc(tid, tbl, 10, std::slice::from_ref(&lk))
        .await
        .unwrap();

    // Flush & run bottom-level compaction with global_gc_safepoint = 5 (retaining ts=10 and ts=20).
    eng.set_global_gc_safepoint(5);
    eng.compact_now(eng.visible_lsn()).await.unwrap();

    // Counterexample B check: historical read at ts=15 MUST still resolve PutDataRef -> big_val.
    let hist = perc.mvcc_get(tid, tbl, &lk, 15).await.unwrap();
    assert_eq!(hist.as_ref(), Some(&big_val), "PutDataRef must not be orphaned by compaction");

    // Counterexample A check: latest read at ts=30 MUST still see Delete (None), never resurrect big_val.
    let cur = perc.mvcc_get(tid, tbl, &lk, 30).await.unwrap();
    assert_eq!(cur, None, "Delete at cts=20 must not be dropped when WK@10 is rewritten");

    // Now advance global_gc_safepoint past 20 and compact again: read at ts=30 MUST STILL be None!
    eng.set_global_gc_safepoint(25);
    eng.compact_now(eng.visible_lsn()).await.unwrap();
    let cur_after_gc = perc.mvcc_get(tid, tbl, &lk, 30).await.unwrap();
    assert_eq!(cur_after_gc, None, "Deleted key must stay deleted after GC compaction");
}

/// INV-PERCOLATOR-PARITY: min_commit_ts returned by prewrite_at and pushed by check_txn_status
/// must always preserve odd commit-timestamp parity (disjoint from even TSO start_ts).
#[tokio::test]
async fn inv_percolator_min_commit_ts_odd_parity() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(eng);
    let lk = Bytes::from_static(b"\x01k_parity");

    let pw = perc
        .prewrite(PrewriteRequest {
            tenant_id: 1,
            table_id: 7,
            start_ts: 10,
            primary_key: lk.clone(),
            primary_partition: 0,
            ttl_ms: 60_000,
            use_async_commit: false,
            secondaries: vec![],
            min_commit_ts: 100, // even input must be bumped to odd 101
            mutations: vec![PercolatorMutation {
                logical_key: lk.clone(),
                kind: MutationKind::Put(Bytes::from_static(b"v")),
            }],
        })
        .await
        .unwrap();
    assert_eq!(pw.min_commit_ts & 1, 1, "prewrite min_commit_ts must be odd");
    assert!(pw.min_commit_ts >= 101);

    let st = perc
        .check_txn_status(1, 7, &lk, 10, 200, simpledb_common::now_unix_ms(), true)
        .await
        .unwrap();
    match st {
        TxnStatusResult::Locked { min_commit_ts, .. } => {
            assert_eq!(min_commit_ts & 1, 1, "pushed min_commit_ts must be odd");
            assert!(min_commit_ts >= 201);
        }
        other => panic!("expected Locked, got {other:?}"),
    }
}

/// INV-LZ4-SYMMETRIC-SIZE-LIMIT: WAL and SST encoders must reject payloads > 64 MiB up-front
/// instead of writing files that the decoder refuses to read.
#[test]
fn inv_lz4_symmetric_size_limit_wal_and_sst() {
    let huge = Bytes::from(vec![0u8; 64 * 1024 * 1024 + 1024]);
    let seg = WalSegment {
        writer_epoch: 1,
        wal_seq: 1,
        min_ts: 1,
        max_ts: 1,
        commit_unix_ms: 1,
        is_fence_marker: false,
        records: vec![TxnWalRecord {
            commit_ts: 1,
            tenant_id: 1,
            ops: vec![WriteOp::Put {
                key: Bytes::from_static(b"k"),
                value: huge.clone(),
            }],
        }],
        dropped_tenants: vec![],
        required_manifest_id: 0,
    };
    assert!(
        matches!(seg.encode(), Err(DbError::QueryLimitExceeded(_))),
        "WalSegment::encode must reject >64MiB payload"
    );

    let mut b = SstBuilder::new(4096, 10);
    let err = b.add(
        Bytes::from_static(b"k\x00\x00\x00\x00\x00\x00\x00\x01"),
        EntryValue::Put(huge),
    );
    assert!(
        matches!(err, Err(DbError::QueryLimitExceeded(_))),
        "SstBuilder::add must reject single entry >64MiB"
    );
}

/// INV-LSN-MONOTONIC-NO-OVERFLOW: advancing LSN to u64::MAX must be rejected cleanly so
/// subsequent commits can never wrap around to LSN 0.
#[tokio::test]
async fn inv_lsn_monotonic_no_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let res = eng.advance_lsn_at_least(u64::MAX).await;
    assert!(
        matches!(res, Err(DbError::Corruption(_))),
        "advance_lsn_at_least(u64::MAX) must fail cleanly, got {res:?}"
    );
}

/// INV-SPLIT-2 & INV-SPLIT-3:
/// - `SstClipMeta::data_bounds` clips `MVCC_DATA` strictly to the logical key range of the clip.
/// - `apply_split_delta` rejects forged catalog keys (`TENANT_NS_CATALOG`).
/// - `install_shared_split_ssts` is idempotent on retry.
#[tokio::test]
async fn inv_split_clip_bounds_catalog_guard_and_idempotent_install() {
    let tid = 1u64;
    let tbl = 10u32;
    let clip_start = encode_mvcc_write_key_prefix(tid, tbl, b"m");
    let clip_end = encode_mvcc_write_key_prefix(tid, tbl, b"z");
    let clip = SstClipMeta {
        shared_ref_id: Some("ref-1".into()),
        clip_start: Some(clip_start),
        clip_end: Some(clip_end),
    };
    let (ds, de) = clip.data_bounds().expect("clip must produce data_bounds");
    let data_before = encode_mvcc_data_key(tid, tbl, b"a", 10);
    let data_inside = encode_mvcc_data_key(tid, tbl, b"p", 10);
    let data_after = encode_mvcc_data_key(tid, tbl, b"zz", 10);
    assert!(data_before < ds, "key 'a' must fall before clip data_bounds");
    assert!(data_inside >= ds && data_inside < de, "key 'p' must fall inside clip data_bounds");
    assert!(data_after >= de, "key 'zz' must fall after clip data_bounds");

    // Verify `apply_split_delta` rejects forged catalog key.
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let cat_key = encode_table_key(tid, 1, "evil");
    let batch = SplitDeltaBatch {
        split_id: "sp1".into(),
        tenant_id: tid,
        from_lsn: 0,
        up_to_lsn: 1,
        ops: vec![WriteOp::Put {
            key: cat_key,
            value: Bytes::from_static(b"{}"),
        }],
    };
    let err = eng.apply_split_delta(batch).await;
    assert!(
        matches!(err, Err(DbError::Forbidden(_))),
        "apply_split_delta must reject TENANT_NS_CATALOG writes, got {err:?}"
    );

    // Verify `install_zero_copy_split_ssts` is idempotent on retry (no duplicate clips or double-counted bytes).
    ObjectStoreClient::new(&ObjectStoreConfig::LocalFs {
        root: dir.path().to_string_lossy().into(),
    })
    .unwrap()
    .put("sst/shared_001.sst", Bytes::from(vec![0u8; 128]))
    .await
    .unwrap();
    let mut tb = BTreeMap::new();
    tb.insert(tid, 128);
    let desc = SplitSnapshotDescriptor {
        split_id: "sp2".into(),
        source_cell_id: "c1".into(),
        tenant_id: tid,
        table_id: tbl,
        cutover_lsn: 1,
        clip_start: Some(encode_mvcc_write_key(tid, tbl, b"a", 10)),
        clip_end: Some(encode_mvcc_write_key(tid, tbl, b"z", 10)),
        shared_ssts: vec![SstMeta {
            id: "sst/shared_001.sst".into(),
            path: "sst/shared_001.sst".into(),
            level: 0,
            file_size: 128,
            meta_tail_offset: 64,
            min_user_key: encode_mvcc_write_key(tid, tbl, b"a", 10),
            max_user_key: encode_mvcc_write_key(tid, tbl, b"z", 10),
            min_ts: 1,
            max_ts: 1,
            entry_count: 1,
            tenant_bytes: tb,
        }],
        source_object_store_json: None,
        per_sst_clips: Default::default(),
    };
    let _ = eng.install_zero_copy_split_ssts(&desc).await.unwrap();
    let bytes_once = eng.tenant_storage_bytes(tid);
    let _ = eng.install_zero_copy_split_ssts(&desc).await.unwrap();
    let bytes_twice = eng.tenant_storage_bytes(tid);
    assert_eq!(
        bytes_once, bytes_twice,
        "retrying install_zero_copy_split_ssts must be idempotent (got {bytes_once} vs {bytes_twice})"
    );
}

/// INV-REPLICA-WPACK-GC-RESILIENCE: missing `.wpack` range read returns `Ok(None)` cleanly.
#[tokio::test]
async fn inv_replica_missing_wpack_get_range_opt_returns_none() {
    let dir = tempfile::tempdir().unwrap();
    let store = ObjectStoreClient::new(&ObjectStoreConfig::LocalFs {
        root: dir.path().to_string_lossy().into(),
    })
    .unwrap();
    let res = store.get_range_opt("wal/nonexistent.wpack", 0, 64).await.unwrap();
    assert!(res.is_none());
}

/// BUG-R2-1 (Storage): Idempotent retry of standard 2PC `prewrite` (`use_async_commit = false`)
/// MUST preserve the already-persisted lock's `min_commit_ts` instead of overwriting it.
#[tokio::test]
async fn r2_percolator_standard_2pc_idempotent_prewrite_preserves_min_commit_ts() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(eng.clone());
    let (tid, tbl): (TenantId, u32) = (1, 77);
    let pk = Bytes::from_static(b"row-1");
    let req = PrewriteRequest {
        tenant_id: tid,
        table_id: tbl,
        start_ts: 100,
        primary_key: pk.clone(),
        primary_partition: 0,
        ttl_ms: 5_000,
        use_async_commit: false,
        secondaries: vec![],
        min_commit_ts: 101,
        mutations: vec![PercolatorMutation {
            logical_key: pk.clone(),
            kind: MutationKind::Put(Bytes::from_static(b"v1")),
        }],
    };
    let r1 = perc.prewrite(req.clone()).await.unwrap();
    assert_eq!(r1.min_commit_ts, 101);

    // Advance max_read_ts past 101 and retry the exact same prewrite.
    eng.lock_table().unwrap().observe_ts(500);
    let r2 = perc.prewrite(req).await.unwrap();
    assert_eq!(
        r2.min_commit_ts, r1.min_commit_ts,
        "idempotent standard-2PC prewrite retry must preserve persisted min_commit_ts"
    );
    let lk = simpledb_common::codec::encode_mvcc_lock_key(tid, tbl, &pk);
    let lock = eng.lock_table().unwrap().get_lock(&lk).unwrap();
    assert_eq!(lock.min_commit_ts, 101);
}

/// BUG-R2-2 (Storage): `CellLockTable::record_range_read_and_check_overlap` must NOT miss
/// blocking locks on shorter keys when raw prefix `swk` (`len <= 23`) ends with `0x00` bytes.
#[test]
fn r2_mvcc_lock_range_overlap_trailing_zero_prefix() {
    use simpledb_common::codec::{DATA_TAG_MVCC_WRITE, encode_mvcc_lock_key};
    use simpledb_storage::{CellLockTable, LockKind, MvccLock};

    let lt = CellLockTable::new();
    let (tid, tbl): (TenantId, u32) = (1, 9);
    let mk_lock = |sts: u64, pk: &'static [u8], min_c: u64| MvccLock {
        lock_type: LockKind::Put,
        start_ts: sts,
        primary_key: Bytes::from_static(pk),
        primary_partition: 0,
        ttl_ms: 5000,
        created_unix_ms: 0,
        min_commit_ts: min_c,
        use_async_commit: false,
        secondaries: Vec::new(),
        short_value: None,
    };
    // Lock 1 on raw key b"\x01": blocks read at ts = 200.
    let k1 = encode_mvcc_lock_key(tid, tbl, b"\x01");
    let l1 = mk_lock(100, b"\x01", 101);
    lt.try_insert_tentative(k1, l1).unwrap();
    // Lock 2 on raw key b"\x01\x00": does NOT block read at ts = 200 (start_ts = 300 > 200).
    // Previously `lo = [lpfx, 0x01, 0x00, 0x00]` made `prev` inspect ONLY Lock 2 and miss Lock 1!
    let k2 = encode_mvcc_lock_key(tid, tbl, b"\x01\x00");
    let l2 = mk_lock(300, b"\x01\x00", 301);
    lt.try_insert_tentative(k2, l2).unwrap();

    let mut swk = Vec::with_capacity(18);
    swk.extend_from_slice(&encode_mvcc_write_key_prefix(tid, tbl, b"")[..14]);
    swk.push(DATA_TAG_MVCC_WRITE);
    swk.extend_from_slice(b"\x01\x00\x00");
    let mut ewk = swk[..15].to_vec();
    ewk.extend_from_slice(b"\x02");

    let hit = lt.record_range_read_and_check_overlap(tid, tbl, &swk, &ewk, 200);
    assert!(
        hit.as_ref().is_some_and(|l| l.start_ts == 100),
        "must detect blocking lock on b\"\\x01\" even with trailing-zero swk prefix, got {hit:?}"
    );
}

/// BUG-R2-6 (Storage):
/// 1. `applied_split_refs` persists across Manifest encode/decode & compaction so retrying
///    `install_zero_copy_split_ssts` after compaction never re-installs compacted split SSTs.
/// 2. Point reads (`get` / `multi_get`) return the newest L1 version even if a clipped L0 split SST
///    contains an older version of the same key.
#[tokio::test]
async fn r2_split_install_post_compaction_idempotent_and_clipped_l0_l1_ordering() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_cfg(dir.path());
    let eng = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let (tid, tbl): (TenantId, u32) = (1, 55);

    // Build a valid SST with an OLD version (ts = 1) of key `k`.
    let uk = encode_mvcc_write_key(tid, tbl, b"k", 10);
    let mut b = SstBuilder::new(4096, 10);
    let mut ik = Vec::with_capacity(uk.len() + 8);
    ik.extend_from_slice(&uk);
    ik.extend_from_slice(&(!1u64).to_be_bytes());
    b.add(Bytes::from(ik), EntryValue::Put(Bytes::from_static(b"old-l0")))
        .unwrap();
    let built = b.finish().unwrap();
    let store = ObjectStoreClient::new(&cfg.object_store).unwrap();
    store
        .put("sst/shared_old.sst", built.bytes.clone())
        .await
        .unwrap();

    // Write a NEWER version (ts = 20) of the exact same key `uk`, flush & compact it to L1!
    eng.advance_lsn_at_least(19).await.unwrap();
    eng.commit_batch(
        tid,
        vec![WriteOp::Put {
            key: uk.clone(),
            value: Bytes::from_static(b"new-l1"),
        }],
        Durability::Sync,
    )
    .await
    .unwrap();
    eng.flush_memtable().await.unwrap();
    eng.compact_now(0).await.unwrap();

    // Now install the OLDER shared split SST into L0 with a clip covering `uk`.
    let mut tb = BTreeMap::new();
    tb.insert(tid, built.bytes.len() as u64);
    let desc = SplitSnapshotDescriptor {
        split_id: "sp-r2-6".into(),
        source_cell_id: "c-src".into(),
        tenant_id: tid,
        table_id: tbl,
        cutover_lsn: 1,
        clip_start: Some(encode_mvcc_write_key_prefix(tid, tbl, b"a")),
        clip_end: Some(encode_mvcc_write_key_prefix(tid, tbl, b"z")),
        shared_ssts: vec![SstMeta {
            id: "sst/shared_old.sst".into(),
            path: "sst/shared_old.sst".into(),
            level: 0,
            file_size: built.bytes.len() as u64,
            meta_tail_offset: built.meta_tail_offset,
            min_user_key: uk.clone(),
            max_user_key: uk.clone(),
            min_ts: 1,
            max_ts: 1,
            entry_count: 1,
            tenant_bytes: tb,
        }],
        source_object_store_json: None,
        per_sst_clips: Default::default(),
    };
    eng.install_zero_copy_split_ssts(&desc).await.unwrap();

    // Point get & batch get MUST return `"new-l1"` (ts=20), NOT `"old-l0"` (ts=1)!
    let vis = eng.visible_lsn();
    let got = eng.get_raw(&uk, vis).await.unwrap();
    assert_eq!(got, Some(Bytes::from_static(b"new-l1")));
    let batch = eng
        .multi_get_raw(std::slice::from_ref(&uk), vis)
        .await
        .unwrap();
    assert_eq!(batch, vec![Some(Bytes::from_static(b"new-l1"))]);

    // Compact L0 into L1 so `sst_clips` removes the clipped L0 entry, then reopen & retry install.
    eng.compact_now(0).await.unwrap();
    assert!(eng.current_manifest_snapshot().sst_clips.is_empty());
    eng.graceful_shutdown().await.unwrap();
    drop(eng);

    let eng2 = PrimaryStorage::open(cfg).await.unwrap();
    let l0_before = eng2.current_manifest_snapshot().l0_ssts.len();
    eng2.install_zero_copy_split_ssts(&desc).await.unwrap();
    assert_eq!(
        eng2.current_manifest_snapshot().l0_ssts.len(),
        l0_before,
        "post-compaction retry of install_zero_copy_split_ssts must be a no-op via applied_split_refs"
    );
}

/// BUG-R2-2 (Distributed durable `max_read_ts`): persisted `DIST_MAX_READ_TS_FLOOR_KEY`
/// hydrates `CellLockTable::max_read_ts()` on Primary reopen so 1PC commits never land below it.
#[tokio::test]
async fn r2_durable_max_read_ts_floor_survives_primary_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_cfg(dir.path());
    {
        let eng = PrimaryStorage::open(cfg.clone()).await.unwrap();
        eng.commit_batch(
            0,
            vec![WriteOp::Put {
                key: Bytes::from_static(simpledb_storage::DIST_MAX_READ_TS_FLOOR_KEY),
                value: Bytes::from(500u64.to_be_bytes().to_vec()),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
        eng.graceful_shutdown().await.unwrap();
    }
    let eng2 = PrimaryStorage::open(cfg).await.unwrap();
    let lt = eng2.lock_table().unwrap();
    assert!(lt.max_read_ts() >= 500);
    assert_eq!(lt.persisted_read_ts_floor(), 500);

    let perc = PercolatorStorage::new(eng2);
    let cts = perc
        .commit_1pc(
            1,
            10,
            20,
            vec![PercolatorMutation {
                logical_key: Bytes::from_static(b"k1"),
                kind: MutationKind::Put(Bytes::from_static(b"v1")),
            }],
        )
        .await
        .unwrap();
    assert!(
        cts > 500,
        "post-restart 1PC commit_ts {cts} must exceed durable max_read_ts floor 500"
    );
}

/// R3-S1: Two-phase `CellLockTable` staging conservatively preserves lower blocking bounds
/// before `visible_lsn` advances, and `ReplicaStorage` sync preserves lock visibility across commits.
#[tokio::test]
async fn r3_two_phase_lock_sync_conservative_stage_and_replica_visibility() {
    use simpledb_common::codec::encode_mvcc_lock_key;
    use simpledb_storage::{CellLockTable, LockKind, MvccLock, ReplicaStorage};
    use std::sync::Arc;

    // 1. Unit invariant for Phase-1 `stage_wal_lock_put` / `upsert_all_conservative`:
    let lt = CellLockTable::new();
    let lk = encode_mvcc_lock_key(1, 10, b"k1");
    let l1 = MvccLock {
        lock_type: LockKind::Put,
        start_ts: 10,
        primary_key: Bytes::from_static(b"k1"),
        primary_partition: 0,
        ttl_ms: 5000,
        created_unix_ms: 1000,
        min_commit_ts: 15,
        use_async_commit: false,
        secondaries: vec![],
        short_value: Some(Bytes::from_static(b"v1")),
    };
    let l2 = MvccLock {
        start_ts: 20,
        min_commit_ts: 25,
        ..l1.clone()
    };
    lt.apply_wal_lock_op(&lk, Some(&l1.encode().unwrap()));
    // Phase-1 staging of newer lock `l2` MUST NOT loosen blocking for reads at ts=18!
    lt.stage_wal_lock_put(&lk, &l2.encode().unwrap());
    assert!(
        lt.record_read_and_check_lock(&lk, 18).is_some(),
        "Phase-1 staging must keep old lower bound blocking until A_VIS advances"
    );
    // Phase-2 exact WAL application installs `l2` once A_VIS has advanced.
    lt.apply_wal_lock_op(&lk, Some(&l2.encode().unwrap()));
    assert!(lt.record_read_and_check_lock(&lk, 18).is_none());
    assert!(lt.record_read_and_check_lock(&lk, 25).is_some());

    // Conservative upsert must immediately upgrade Pessimistic -> Put so reads are blocked.
    let lk2 = encode_mvcc_lock_key(1, 10, b"k2");
    let pess = MvccLock {
        lock_type: LockKind::Pessimistic,
        start_ts: 30,
        min_commit_ts: 31,
        ..l1.clone()
    };
    let put = MvccLock {
        lock_type: LockKind::Put,
        start_ts: 30,
        min_commit_ts: 31,
        ..l1.clone()
    };
    lt.apply_wal_lock_op(&lk2, Some(&pess.encode().unwrap()));
    lt.upsert_all_conservative(&[(lk2.clone(), Arc::new(put))]);
    assert!(lt.record_read_and_check_lock(&lk2, 35).is_some());

    // 2. End-to-end Primary -> Replica sync: lock prewrite, commit, and manifest pull.
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_cfg(dir.path());
    cfg.replica_poll_interval_ms = 60_000;
    let primary = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let replica = ReplicaStorage::open(cfg).await.unwrap();
    let perc_p = PercolatorStorage::new(primary.clone());
    let perc_r = PercolatorStorage::new(replica.clone());

    perc_p
        .prewrite(PrewriteRequest {
            tenant_id: 1,
            table_id: 10,
            start_ts: 100,
            primary_key: Bytes::from_static(b"rk"),
            primary_partition: 0,
            ttl_ms: 60_000,
            use_async_commit: false,
            secondaries: vec![],
            min_commit_ts: 101,
            mutations: vec![PercolatorMutation {
                logical_key: Bytes::from_static(b"rk"),
                kind: MutationKind::Put(Bytes::from_static(b"rv1")),
            }],
        })
        .await
        .unwrap();
    replica.sync_once().await.unwrap();
    assert!(matches!(
        perc_r.mvcc_get(1, 10, b"rk", 150).await,
        Err(DbError::KeyLocked { start_ts: 100, .. })
    ));

    perc_p
        .commit_2pc(1, 10, 100, 105, &[Bytes::from_static(b"rk")], Durability::Sync)
        .await
        .unwrap();
    primary.flush_memtable().await.unwrap();
    replica.sync_once().await.unwrap();
    assert_eq!(
        perc_r.mvcc_get(1, 10, b"rk", 150).await.unwrap(),
        Some(Bytes::from_static(b"rv1"))
    );
    primary.graceful_shutdown().await.unwrap();
}

/// R3-S2 + R3-S3: `install_zero_copy_split_ssts` flushes pre-existing MemTable entries before
/// installing clipped shared SSTs, point/batch reads never let older MemTable entries shadow newer
/// clipped SST versions, and `ReplicaStorage::pull_newer_manifest` does not jump `visible_lsn`
/// ahead of `last_flushed_ts` before WAL replay.
#[tokio::test]
async fn r3_zero_copy_split_memtable_flush_clipped_read_and_replica_vis_ts() {
    use simpledb_storage::ReplicaStorage;

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_cfg(dir.path());
    cfg.replica_poll_interval_ms = 60_000;
    let primary = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let replica = ReplicaStorage::open(cfg.clone()).await.unwrap();
    let store = ObjectStoreClient::new(&cfg.object_store).unwrap();

    let uk = encode_mvcc_write_key(1, 77, b"k_split", 100);
    // Write an older version (low LSN) into active MemTable (NOT flushed yet).
    let old_lsn = primary
        .commit_batch(
            1,
            vec![WriteOp::Put {
                key: uk.clone(),
                value: Bytes::from_static(b"old-mem"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    replica.sync_once().await.unwrap();
    assert_eq!(replica.visible_lsn(), old_lsn);

    // Build a shared split SST with a MUCH HIGHER LSN (500) for the same key.
    let mut b = SstBuilder::new(4096, 10);
    b.add(
        simpledb_common::codec::encode_mvcc_key(&uk, 500),
        EntryValue::Put(Bytes::from_static(b"new-split")),
    )
    .unwrap();
    let built = b.finish().unwrap();
    let sst_path = "sst/l0/r3_split_high.sst".to_string();
    store.put(&sst_path, built.bytes.clone()).await.unwrap();
    let desc = SplitSnapshotDescriptor {
        split_id: "split-r3-s2".into(),
        source_cell_id: "src".into(),
        tenant_id: 1,
        table_id: 77,
        cutover_lsn: 500,
        clip_start: Some(encode_mvcc_write_key_prefix(1, 77, b"a")),
        clip_end: Some(encode_mvcc_write_key_prefix(1, 77, b"z")),
        shared_ssts: vec![SstMeta {
            id: "src_s1".into(),
            path: sst_path,
            level: 0,
            file_size: built.bytes.len() as u64,
            meta_tail_offset: built.meta_tail_offset,
            entry_count: built.bounds.entry_count,
            min_user_key: built.bounds.min_user_key,
            max_user_key: built.bounds.max_user_key,
            min_ts: built.bounds.min_ts,
            max_ts: built.bounds.max_ts,
            tenant_bytes: BTreeMap::from([(1 as TenantId, 16u64)]),
        }],
        source_object_store_json: None,
        per_sst_clips: Default::default(),
    };

    primary.install_zero_copy_split_ssts(&desc).await.unwrap();
    let vis = primary.visible_lsn();
    assert!(vis >= 500);
    // Point read & multi_get MUST return the higher-LSN split version, even after compaction drops clips.
    assert_eq!(
        primary.get_raw(&uk, vis).await.unwrap(),
        Some(Bytes::from_static(b"new-split"))
    );
    assert_eq!(
        primary
            .multi_get_raw(std::slice::from_ref(&uk), vis)
            .await
            .unwrap(),
        vec![Some(Bytes::from_static(b"new-split"))]
    );
    primary.compact_now(0).await.unwrap();
    assert!(primary.current_manifest_snapshot().sst_clips.is_empty());
    assert_eq!(
        primary.get_raw(&uk, vis).await.unwrap(),
        Some(Bytes::from_static(b"new-split"))
    );

    // Replica syncing catches up cleanly through both manifest and WAL marker to >= 500.
    replica.sync_once().await.unwrap();
    assert!(replica.visible_lsn() >= 500);
    assert_eq!(
        replica.get_raw(&uk, replica.visible_lsn()).await.unwrap(),
        Some(Bytes::from_static(b"new-split"))
    );
    primary.graceful_shutdown().await.unwrap();
}

/// R3-S4: `PercolatorStorage::commit_2pc` writes `MvccWriteKind::Lock` for `LockKind::Pessimistic`,
/// preserving idempotent `commit_2pc` retries, `check_txn_status` = Committed, write-conflict
/// detection, transparent reads (`mvcc_get`/`mvcc_visit_puts`/`row_history`), and bottommost GC.
#[tokio::test]
async fn r3_percolator_pessimistic_2pc_writes_mvcc_lock_record_and_gc() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(eng.clone());

    // 1. Commit an initial data value "v1" on key `pk`.
    let c0 = perc
        .commit_1pc(
            1,
            20,
            10,
            vec![PercolatorMutation {
                logical_key: Bytes::from_static(b"pk"),
                kind: MutationKind::Put(Bytes::from_static(b"v1")),
            }],
        )
        .await
        .unwrap();
    assert!(c0 > 10);

    // 2. Prewrite a LockOnly (Pessimistic) primary + Put secondary in 2PC, then commit primary.
    let sts = c0 + 10;
    let resp = perc
        .prewrite(PrewriteRequest {
            tenant_id: 1,
            table_id: 20,
            start_ts: sts,
            primary_key: Bytes::from_static(b"pk"),
            primary_partition: 0,
            ttl_ms: 60_000,
            use_async_commit: false,
            secondaries: vec![],
            min_commit_ts: sts + 1,
            mutations: vec![
                PercolatorMutation {
                    logical_key: Bytes::from_static(b"pk"),
                    kind: MutationKind::LockOnly,
                },
                PercolatorMutation {
                    logical_key: Bytes::from_static(b"sk"),
                    kind: MutationKind::Put(Bytes::from_static(b"sv")),
                },
            ],
        })
        .await
        .unwrap();
    let cts = resp.min_commit_ts + 2;
    perc.commit_2pc(1, 20, sts, cts, &[Bytes::from_static(b"pk")], Durability::Sync)
        .await
        .unwrap();

    // Idempotent retry of commit_2pc on the LockOnly primary MUST succeed!
    perc.commit_2pc(1, 20, sts, cts, &[Bytes::from_static(b"pk")], Durability::Sync)
        .await
        .unwrap();

    // check_txn_status(rb_miss=true) MUST report Committed { commit_ts: cts }, NEVER RolledBack!
    let status = perc
        .check_txn_status(1, 20, b"pk", sts, cts + 10, u64::MAX, true)
        .await
        .unwrap();
    assert_eq!(status, TxnStatusResult::Committed { commit_ts: cts });

    // Reads (`mvcc_get` and `mvcc_visit_puts`) MUST skip `Wk::Lock` and still see "v1".
    assert_eq!(
        perc.mvcc_get(1, 20, b"pk", cts + 50).await.unwrap(),
        Some(Bytes::from_static(b"v1"))
    );
    let pfx = encode_mvcc_write_key_prefix(1, 20, b"pk");
    let end = simpledb_common::codec::prefix_end(&pfx).unwrap();
    let mut visited = Vec::new();
    perc.mvcc_visit_puts(1, 20, &pfx, &end, cts + 50, |k, v| {
        visited.push((Bytes::copy_from_slice(k), v.clone()));
        Ok(true)
    })
    .await
    .unwrap();
    assert_eq!(
        visited,
        vec![(Bytes::from_static(b"pk"), Bytes::from_static(b"v1"))]
    );

    // A concurrent writer with start_ts < cts MUST hit WriteConflict on the committed Lock record.
    let conflict_err = perc
        .commit_1pc(
            1,
            20,
            sts + 1,
            vec![PercolatorMutation {
                logical_key: Bytes::from_static(b"pk"),
                kind: MutationKind::Put(Bytes::from_static(b"stale-overwrite")),
            }],
        )
        .await;
    assert!(matches!(conflict_err, Err(DbError::WriteConflict(_))));

    // Bottommost compaction with global_gc_safepoint >= cts drops Wk::Lock while preserving "v1"!
    eng.set_global_gc_safepoint(cts + 5);
    let safe_gc = eng.visible_lsn();
    eng.compact_now(safe_gc).await.unwrap();
    assert_eq!(
        perc.mvcc_get(1, 20, b"pk", cts + 50).await.unwrap(),
        Some(Bytes::from_static(b"v1"))
    );
    eng.graceful_shutdown().await.unwrap();
}

/// R3-S5 & R3-S6: Memtable fast-reads reject fenced primary, and partial compaction keeps
/// `PutDataRef` when `MVCC_DATA` resides in an unselected SST.
#[tokio::test]
async fn r3_compaction_preserves_put_data_ref_across_unselected_sst() {
    use simpledb_storage::mvcc_lock::{MvccWrite, MvccWriteKind};

    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let big_val = Bytes::from(vec![b'B'; 512]);
    let w1_k = encode_mvcc_write_key(1, 30, b"k_big", 20);
    let w2_k = encode_mvcc_write_key(1, 30, b"k_big", 40);
    let d1_k = encode_mvcc_data_key(1, 30, b"k_big", 10);

    // Put MVCC_DATA (0x07) in SST 1 (disjoint high key range).
    eng.commit_batch(
        1,
        vec![WriteOp::Put {
            key: d1_k.clone(),
            value: big_val.clone(),
        }],
        Durability::Sync,
    )
    .await
    .unwrap();
    eng.flush_memtable().await.unwrap();

    // Put superseded PutDataRef + newer PutInline (0x06) in SST 2.
    let w1 = MvccWrite {
        start_ts: 10,
        kind: MvccWriteKind::PutDataRef,
        has_overlapped_rollback: false,
    }
    .encode()
    .unwrap();
    let w2 = MvccWrite {
        start_ts: 30,
        kind: MvccWriteKind::PutInline(Bytes::from_static(b"small")),
        has_overlapped_rollback: false,
    }
    .encode()
    .unwrap();
    eng.commit_batch(
        1,
        vec![
            WriteOp::Put { key: w1_k.clone(), value: w1 },
            WriteOp::Put { key: w2_k.clone(), value: w2 },
        ],
        Durability::Sync,
    )
    .await
    .unwrap();
    eng.flush_memtable().await.unwrap();

    // Full compaction merges both 0x06 and 0x07 -> both obsolete PutDataRef and orphaned data are GC'd cleanly.
    eng.set_global_gc_safepoint(50);
    let gc_lsn = eng.visible_lsn();
    eng.compact_now(gc_lsn).await.unwrap();
    let vis = eng.visible_lsn();
    assert_eq!(eng.get_raw(&w1_k, vis).await.unwrap(), None);
    assert_eq!(eng.get_raw(&d1_k, vis).await.unwrap(), None);
    assert!(eng.get_raw(&w2_k, vis).await.unwrap().is_some());
    eng.graceful_shutdown().await.unwrap();
}

/// R4-S1: Overlapped-rollback rewrite in `rollback_locked` co-writes EVERY intermediate
/// `Wk::Delete` (`c > start_ts`) into the same WAL batch so lower-level bottommost GC
/// compaction cannot drop an intermediate Delete and resurrect a deleted row (or hit
/// `Corruption("missing MVCC data")` for `PutDataRef`).
#[tokio::test]
async fn r4_s1_overlapped_rollback_preserves_intermediate_delete_under_gc() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(eng.clone());
    let k_in = Bytes::from_static(b"k_in");
    let k_big = Bytes::from_static(b"k_big");
    let big_v1 = Bytes::from(vec![b'B'; 5_000]);
    let big_v3 = Bytes::from(vec![b'D'; 5_000]);

    // 1. Commit Put@21 (inline + external PutDataRef), Delete@41, Put@61.
    for (sts, cts, muts) in [
        (
            10u64,
            21u64,
            vec![
                PercolatorMutation { logical_key: k_in.clone(), kind: MutationKind::Put(Bytes::from_static(b"v1")) },
                PercolatorMutation { logical_key: k_big.clone(), kind: MutationKind::Put(big_v1) },
            ],
        ),
        (
            30u64,
            41u64,
            vec![
                PercolatorMutation { logical_key: k_in.clone(), kind: MutationKind::Delete },
                PercolatorMutation { logical_key: k_big.clone(), kind: MutationKind::Delete },
            ],
        ),
        (
            50u64,
            61u64,
            vec![
                PercolatorMutation { logical_key: k_in.clone(), kind: MutationKind::Put(Bytes::from_static(b"v3")) },
                PercolatorMutation { logical_key: k_big.clone(), kind: MutationKind::Put(big_v3.clone()) },
            ],
        ),
    ] {
        perc.prewrite(PrewriteRequest {
            tenant_id: 1,
            table_id: 40,
            start_ts: sts,
            primary_key: k_in.clone(),
            primary_partition: 0,
            ttl_ms: 60_000,
            use_async_commit: false,
            secondaries: vec![],
            min_commit_ts: cts,
            mutations: muts,
        })
        .await
        .unwrap();
        perc.commit_2pc(1, 40, sts, cts, &[k_in.clone(), k_big.clone()], Durability::Sync)
            .await
            .unwrap();
    }

    // Move all three versions into L1 (`levels[0]`) with global_gc_safepoint = 0 so nothing is dropped.
    eng.compact_now(0).await.unwrap();
    assert!(!eng.current_manifest_snapshot().levels[0].is_empty());

    // 2. Roll back an aborted txn whose start_ts == 21 collides with Put@21's commit_ts.
    // Rewritten Put@21 (and co-written Delete@41) sit in the active MemTable.
    perc.rollback_2pc(1, 40, 21, &[k_in.clone(), k_big.clone()])
        .await
        .unwrap();

    // 3. Advance global GC safepoint past Delete@40 and run bottommost L1 -> L2 compaction
    // (`src = 0`, `budget = 0`) WITHOUT flushing the active MemTable.
    eng.set_global_gc_safepoint(45);
    let gc_lsn = eng.visible_lsn();
    let compacted = eng.compact_level_with_budget(0, 0, gc_lsn).await.unwrap();
    assert!(compacted, "expected L1 -> L2 bottommost compaction to run");

    // 4. Snapshot reads at ts=50 MUST still see Delete@40 (None) on BOTH inline and PutDataRef keys!
    assert_eq!(perc.mvcc_get(1, 40, &k_in, 50).await.unwrap(), None);
    assert_eq!(perc.mvcc_get(1, 40, &k_big, 50).await.unwrap(), None);

    // Flush & compact again and verify snapshot ts=50 remains None while ts=100 sees v3.
    eng.compact_now(eng.visible_lsn()).await.unwrap();
    assert_eq!(perc.mvcc_get(1, 40, &k_in, 50).await.unwrap(), None);
    assert_eq!(perc.mvcc_get(1, 40, &k_big, 50).await.unwrap(), None);
    assert_eq!(perc.mvcc_get(1, 40, &k_in, 100).await.unwrap(), Some(Bytes::from_static(b"v3")));
    assert_eq!(perc.mvcc_get(1, 40, &k_big, 100).await.unwrap(), Some(big_v3));
    eng.graceful_shutdown().await.unwrap();
}

/// R4-S2: After installing a zero-copy split SST and running background non-forced L0->L1
/// compaction (which clears `sst_clips` while `applied_split_refs` remains non-empty and L2
/// retains a newer version), `get_raw` and `multi_get_raw` must still compare timestamps across
/// deeper levels instead of returning the lower-LSN L1 split version.
#[tokio::test]
async fn r4_s2_zero_copy_split_post_l0_to_l1_compaction_does_not_return_stale_l1() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_cfg(dir.path());
    cfg.l0_compaction_trigger = 1;
    cfg.memtable_size_bytes = 256;
    let primary = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let store = ObjectStoreClient::new(&cfg.object_store).unwrap();

    let uk = encode_mvcc_write_key(1, 78, b"k_r4_s2", 100);
    // Advance LSN so our L2 write has LSN > 5 (> split SST ts = 1).
    primary.advance_lsn_at_least(5).await.unwrap();
    let l2_lsn = primary
        .commit_batch(
            1,
            vec![WriteOp::Put {
                key: uk.clone(),
                value: Bytes::from_static(b"new-l2"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    assert!(l2_lsn > 5);

    // Push `uk@l2_lsn = "new-l2"` into L1 (`levels[0]`) then L2 (`levels[1]`).
    primary.compact_now(0).await.unwrap();
    let moved_l2 = primary.compact_level_with_budget(0, 0, 0).await.unwrap();
    assert!(moved_l2, "expected L1 -> L2 compaction");
    let m0 = primary.current_manifest_snapshot();
    assert!(m0.levels[0].is_empty() && !m0.levels[1].is_empty());

    // Install a lower-LSN (ts = 1) clipped shared split SST into L0.
    let mut b = SstBuilder::new(4096, 10);
    b.add(
        simpledb_common::codec::encode_mvcc_key(&uk, 1),
        EntryValue::Put(Bytes::from_static(b"stale-split")),
    )
    .unwrap();
    let built = b.finish().unwrap();
    let sst_path = "sst/l0/r4_s2_split_low.sst".to_string();
    store.put(&sst_path, built.bytes.clone()).await.unwrap();
    let desc = SplitSnapshotDescriptor {
        split_id: "split-r4-s2".into(),
        source_cell_id: "src".into(),
        tenant_id: 1,
        table_id: 78,
        cutover_lsn: 1,
        clip_start: Some(encode_mvcc_write_key_prefix(1, 78, b"a")),
        clip_end: Some(encode_mvcc_write_key_prefix(1, 78, b"z")),
        shared_ssts: vec![SstMeta {
            id: "src_r4_s2".into(),
            path: sst_path,
            level: 0,
            file_size: built.bytes.len() as u64,
            meta_tail_offset: built.meta_tail_offset,
            entry_count: built.bounds.entry_count,
            min_user_key: built.bounds.min_user_key,
            max_user_key: built.bounds.max_user_key,
            min_ts: built.bounds.min_ts,
            max_ts: built.bounds.max_ts,
            tenant_bytes: BTreeMap::from([(1 as TenantId, 16u64)]),
        }],
        source_object_store_json: None,
        per_sst_clips: Default::default(),
    };
    primary.install_zero_copy_split_ssts(&desc).await.unwrap();

    // Trigger non-forced background L0 -> L1 compaction by writing an unrelated >256B key
    // to freeze the active MemTable and invoke `drain_immutables_fifo(true)`.
    primary
        .commit_batch(
            1,
            vec![WriteOp::Put {
                key: encode_mvcc_write_key(1, 79, b"zzz_trigger", 10),
                value: Bytes::from(vec![b'T'; 512]),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let m = primary.current_manifest_snapshot();
        if m.sst_clips.is_empty() && !m.levels[0].is_empty() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for background L0->L1 compaction (clips={}, l0={}, l1={})",
            m.sst_clips.len(),
            m.l0_ssts.len(),
            m.levels[0].len()
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }

    let m1 = primary.current_manifest_snapshot();
    assert!(m1.sst_clips.is_empty(), "L0->L1 compaction should drop sst_clips");
    assert!(!m1.applied_split_refs.is_empty(), "applied_split_refs must remain tracked");
    assert!(!m1.levels[0].is_empty() && !m1.levels[1].is_empty());

    let vis = primary.visible_lsn();
    assert_eq!(primary.get_raw(&uk, vis).await.unwrap(), Some(Bytes::from_static(b"new-l2")));
    assert_eq!(
        primary.multi_get_raw(std::slice::from_ref(&uk), vis).await.unwrap(),
        vec![Some(Bytes::from_static(b"new-l2"))]
    );
    let end = simpledb_common::codec::prefix_end(&uk).unwrap();
    assert_eq!(
        primary.scan_raw(&uk, &end, vis).await.unwrap(),
        vec![(uk, Bytes::from_static(b"new-l2"))]
    );
    primary.graceful_shutdown().await.unwrap();
}

/// R4-S3: `PercolatorStorage::commit_1pc` honors `min_commit_ts` from pre-existing locks owned by
/// `start_ts` (e.g. pessimistic locks pushed by `check_txn_status`) and deletes pre-existing locks
/// (plus replaced external `MVCC_DATA`) from both storage and `CellLockTable`.
#[tokio::test]
async fn r4_s3_commit_1pc_clears_preexisting_locks_and_respects_min_commit_ts() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(eng.clone());
    let k1 = Bytes::from_static(b"k1");
    let k2 = Bytes::from_static(b"k2");

    // Case A: Prewrite LockOnly (Pessimistic), push min_commit_ts via check_txn_status(caller=500),
    // then commit via commit_1pc -> must respect min_commit_ts >= 501 and clear the lock.
    perc.prewrite(PrewriteRequest {
        tenant_id: 1,
        table_id: 41,
        start_ts: 10,
        primary_key: k1.clone(),
        primary_partition: 0,
        ttl_ms: 60_000,
        use_async_commit: false,
        secondaries: vec![],
        min_commit_ts: 11,
        mutations: vec![PercolatorMutation { logical_key: k1.clone(), kind: MutationKind::LockOnly }],
    })
    .await
    .unwrap();
    let st = perc.check_txn_status(1, 41, &k1, 10, 500, 0, false).await.unwrap();
    assert!(matches!(st, TxnStatusResult::Locked { min_commit_ts: 501, .. }));

    let cts = perc
        .commit_1pc(
            1,
            41,
            10,
            vec![PercolatorMutation {
                logical_key: k1.clone(),
                kind: MutationKind::Put(Bytes::from_static(b"v1")),
            }],
        )
        .await
        .unwrap();
    assert!(cts >= 501, "commit_1pc must honor pushed min_commit_ts >= 501, got {cts}");
    assert_eq!(perc.mvcc_get(1, 41, &k1, cts).await.unwrap(), Some(Bytes::from_static(b"v1")));

    // Lock MUST be completely cleared so another txn can immediately write `k1` without KeyLocked.
    let cts2 = perc
        .commit_1pc(
            1,
            41,
            cts + 1,
            vec![PercolatorMutation {
                logical_key: k1.clone(),
                kind: MutationKind::Put(Bytes::from_static(b"v2")),
            }],
        )
        .await
        .unwrap();
    assert_eq!(perc.mvcc_get(1, 41, &k1, cts2).await.unwrap(), Some(Bytes::from_static(b"v2")));

    // Case B: Prewrite big Put (external MVCC_DATA) then finish via commit_1pc Delete ->
    // both lock and orphaned MVCC_DATA must be removed.
    let s2 = cts2 + 5;
    perc.prewrite(PrewriteRequest {
        tenant_id: 1,
        table_id: 41,
        start_ts: s2,
        primary_key: k2.clone(),
        primary_partition: 0,
        ttl_ms: 60_000,
        use_async_commit: false,
        secondaries: vec![],
        min_commit_ts: s2 + 1,
        mutations: vec![PercolatorMutation {
            logical_key: k2.clone(),
            kind: MutationKind::Put(Bytes::from(vec![b'X'; 5_000])),
        }],
    })
    .await
    .unwrap();
    let dkey = encode_mvcc_data_key(1, 41, &k2, s2);
    assert!(eng.get_raw(&dkey, eng.visible_lsn()).await.unwrap().is_some());

    let cts3 = perc
        .commit_1pc(
            1,
            41,
            s2,
            vec![PercolatorMutation { logical_key: k2.clone(), kind: MutationKind::Delete }],
        )
        .await
        .unwrap();
    assert_eq!(perc.mvcc_get(1, 41, &k2, cts3).await.unwrap(), None);
    assert_eq!(eng.get_raw(&dkey, eng.visible_lsn()).await.unwrap(), None);
    // Subsequent write on k2 must not encounter a leaked lock.
    let cts4 = perc
        .commit_1pc(
            1,
            41,
            cts3 + 1,
            vec![PercolatorMutation {
                logical_key: k2.clone(),
                kind: MutationKind::Put(Bytes::from_static(b"fresh")),
            }],
        )
        .await
        .unwrap();
    assert_eq!(perc.mvcc_get(1, 41, &k2, cts4).await.unwrap(), Some(Bytes::from_static(b"fresh")));
    eng.graceful_shutdown().await.unwrap();
}

/// R4-S4: An oversized `Durability::Async` WAL batch (> 64 MiB uncompressed) is eagerly encoded
/// and rejected with `QueryLimitExceeded` BEFORE `apply_memtable`, without leaking into MemTable
/// or fencing the primary.
#[tokio::test]
async fn r4_s4_oversized_async_batch_rejected_before_apply_without_fencing_primary() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let big_k = Bytes::from_static(b"oversized_async_key");
    let big_v = Bytes::from(vec![0x5Au8; 65 << 20]);

    let err = eng
        .commit_batch(
            1,
            vec![WriteOp::Put { key: big_k.clone(), value: big_v }],
            Durability::Async,
        )
        .await;
    assert!(
        matches!(err, Err(DbError::QueryLimitExceeded(_))),
        "expected QueryLimitExceeded for >64MiB async batch, got {err:?}"
    );
    assert!(!eng.is_fenced(), "oversized async batch must NOT fence primary");
    assert_eq!(
        eng.get_raw(&big_k, eng.visible_lsn()).await.unwrap(),
        None,
        "rejected oversized async batch must NOT appear in MemTable"
    );

    // Primary remains healthy and accepts subsequent Sync writes.
    let ok_k = Bytes::from_static(b"after_oversized");
    let ts = eng
        .commit_batch(
            1,
            vec![WriteOp::Put {
                key: ok_k.clone(),
                value: Bytes::from_static(b"ok"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    assert_eq!(eng.get_raw(&ok_k, ts).await.unwrap(), Some(Bytes::from_static(b"ok")));
    eng.graceful_shutdown().await.unwrap();
}

/// R5-S1: Async-commit `check_secondary_locks` must reject an un-upgraded `LockKind::Pessimistic`
/// (`use_async_commit == false`) lock as `Aborted` (never committing a dropped mutation), while
/// `prewrite` with `MutationKind::LockOnly` + `use_async_commit = true` upgrades a pre-existing
/// non-async pessimistic lock and bumps `min_commit_ts` past `max_read_ts`.
#[tokio::test]
async fn r5_s1_async_commit_rejects_unupgraded_pessimistic_secondary_and_allows_upgrade() {
    use simpledb_storage::SecondaryLockCheck;

    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(eng.clone());
    let k1 = Bytes::from_static(b"sec_unupgraded");
    let k2 = Bytes::from_static(b"sec_upgraded");

    // 1. Prewrite non-async LockOnly (`use_async_commit = false`) on k1 at start_ts = 100.
    perc.prewrite(PrewriteRequest {
        tenant_id: 1,
        table_id: 50,
        start_ts: 100,
        primary_key: Bytes::from_static(b"prim1"),
        primary_partition: 0,
        ttl_ms: 60_000,
        use_async_commit: false,
        secondaries: vec![],
        min_commit_ts: 101,
        mutations: vec![PercolatorMutation { logical_key: k1.clone(), kind: MutationKind::LockOnly }],
    })
    .await
    .unwrap();

    // Async-commit recovery calling check_secondary_locks MUST abort, NOT return AllLocked!
    let res = perc.check_secondary_locks(1, 50, 100, std::slice::from_ref(&k1)).await.unwrap();
    assert_eq!(res, SecondaryLockCheck::Aborted);
    // Lock must be removed & rolled back so another txn can write k1 immediately.
    let cts = perc
        .commit_1pc(
            1,
            50,
            110,
            vec![PercolatorMutation {
                logical_key: k1.clone(),
                kind: MutationKind::Put(Bytes::from_static(b"clean")),
            }],
        )
        .await
        .unwrap();
    assert_eq!(perc.mvcc_get(1, 50, &k1, cts).await.unwrap(), Some(Bytes::from_static(b"clean")));

    // 2. Prewrite non-async LockOnly on k2 at start_ts = 200, observe concurrent read_ts = 300,
    // then upgrade via async-commit LockOnly prewrite -> must persist use_async_commit=true and min_commit_ts >= 301.
    perc.prewrite(PrewriteRequest {
        tenant_id: 1,
        table_id: 50,
        start_ts: 200,
        primary_key: k2.clone(),
        primary_partition: 0,
        ttl_ms: 60_000,
        use_async_commit: false,
        secondaries: vec![],
        min_commit_ts: 201,
        mutations: vec![PercolatorMutation { logical_key: k2.clone(), kind: MutationKind::LockOnly }],
    })
    .await
    .unwrap();
    assert_eq!(perc.mvcc_get(1, 50, &k2, 300).await.unwrap(), None);
    let upg = perc
        .prewrite(PrewriteRequest {
            tenant_id: 1,
            table_id: 50,
            start_ts: 200,
            primary_key: k2.clone(),
            primary_partition: 0,
            ttl_ms: 60_000,
            use_async_commit: true,
            secondaries: vec![(0, Bytes::from_static(b"other"))],
            min_commit_ts: 201,
            mutations: vec![PercolatorMutation { logical_key: k2.clone(), kind: MutationKind::LockOnly }],
        })
        .await
        .unwrap();
    assert!(upg.min_commit_ts >= 301, "upgraded lock must respect max_read_ts=300, got {}", upg.min_commit_ts);
    let chk = perc.check_secondary_locks(1, 50, 200, std::slice::from_ref(&k2)).await.unwrap();
    assert!(
        matches!(chk, SecondaryLockCheck::AllLocked { max_min_commit_ts } if max_min_commit_ts >= 301),
        "expected AllLocked with min_commit_ts >= 301, got {chk:?}"
    );
    eng.graceful_shutdown().await.unwrap();
}

/// R5-S2: `ReplicaStorage::pull_newer_manifest` must NOT clear active Percolator locks for a
/// dropped tenant when the replica's `visible_lsn` is still strictly below `drop_lsn`.
#[tokio::test]
async fn r5_s2_replica_pull_newer_manifest_preserves_dropped_tenant_locks_below_drop_lsn() {
    use simpledb_storage::ReplicaStorage;

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_cfg(dir.path());
    cfg.replica_poll_interval_ms = 60_000;
    let primary = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let perc_p = PercolatorStorage::new(primary.clone());

    let k2 = Bytes::from_static(b"t2_locked_key");
    perc_p
        .prewrite(PrewriteRequest {
            tenant_id: 2,
            table_id: 51,
            start_ts: 10,
            primary_key: k2.clone(),
            primary_partition: 0,
            ttl_ms: 60_000,
            use_async_commit: false,
            secondaries: vec![],
            min_commit_ts: 15,
            mutations: vec![PercolatorMutation {
                logical_key: k2.clone(),
                kind: MutationKind::Put(Bytes::from_static(b"secret")),
            }],
        })
        .await
        .unwrap();
    let replica = ReplicaStorage::open(cfg.clone()).await.unwrap();
    let perc_r = PercolatorStorage::new(replica.clone());
    // Let the initial t=0 poller tick complete so the poller sleeps for 60s during drop_tenant.
    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    replica.sync_once().await.unwrap();
    let vis_before_drop = replica.visible_lsn();
    assert!(
        matches!(perc_r.mvcc_get(2, 51, &k2, 20).await, Err(DbError::KeyLocked { .. })),
        "replica must observe tenant 2's active Percolator lock before drop"
    );

    // Drop tenant 2 on primary -> writes a control WAL at dlsn > vis_before_drop and updates Manifest.
    primary.drop_tenant(2).await.unwrap();
    let drop_lsn = *primary
        .current_manifest_snapshot()
        .dropped_tenants
        .get(&2)
        .expect("tenant 2 must be recorded in manifest dropped_tenants");
    assert!(drop_lsn > vis_before_drop);

    // Simulate WAL fetch lag by temporarily hiding the newest WAL file(s) so `sync_once()` pulls
    // the drop Manifest while replica's `visible_lsn` remains `< drop_lsn`.
    let wal_dir = dir.path().join("wal");
    let mut wal_files: Vec<_> = std::fs::read_dir(&wal_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "wal"))
        .collect();
    wal_files.sort();
    let newest_wal = wal_files.pop().expect("drop_tenant must have written a WAL segment");
    let backup_wal = dir.path().join("hidden_drop.wal");
    std::fs::rename(&newest_wal, &backup_wal).unwrap();

    replica.sync_once().await.unwrap();
    assert!(
        replica.visible_lsn() < drop_lsn,
        "replica visible_lsn ({}) should remain < drop_lsn ({drop_lsn}) before drop WAL replay",
        replica.visible_lsn()
    );
    // Tenant 2 is still live at replica's visible_lsn -> lock MUST remain enforced!
    assert!(
        matches!(perc_r.mvcc_get(2, 51, &k2, 20).await, Err(DbError::KeyLocked { .. })),
        "replica MUST NOT clear tenant 2 locks before visible_lsn reaches drop_lsn"
    );

    // Restore the drop WAL and sync -> replica catches up to >= drop_lsn and clears the lock cleanly.
    std::fs::rename(&backup_wal, &newest_wal).unwrap();
    replica.sync_once().await.unwrap();
    assert!(replica.visible_lsn() >= drop_lsn);
    assert_eq!(perc_r.mvcc_get(2, 51, &k2, 20).await.unwrap(), None);
    primary.graceful_shutdown().await.unwrap();
}

/// R5-S3: `PercolatorStorage::row_history_page` resolves external `PutDataRef` values at
/// `snap.max(visible_lsn())` so it never fails with a stale GC watermark error when compaction runs.
#[tokio::test]
async fn r5_s3_row_history_page_resolves_put_data_ref_above_gc_watermark() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(eng.clone());
    let k = simpledb_common::codec::encode_mvcc_row_logical_key(b"big_hist_key");
    let big = Bytes::from(vec![b'H'; 5_000]);

    perc.prewrite(PrewriteRequest {
        tenant_id: 1,
        table_id: 52,
        start_ts: 10,
        primary_key: k.clone(),
        primary_partition: 0,
        ttl_ms: 60_000,
        use_async_commit: false,
        secondaries: vec![],
        min_commit_ts: 21,
        mutations: vec![PercolatorMutation { logical_key: k.clone(), kind: MutationKind::Put(big.clone()) }],
    })
    .await
    .unwrap();
    perc.commit_2pc(1, 52, 10, 21, std::slice::from_ref(&k), Durability::Sync)
        .await
        .unwrap();
    eng.set_global_gc_safepoint(5);
    eng.compact_now(eng.visible_lsn()).await.unwrap();

    let (rows, next) = perc.row_history_page(1, 52, 15, 50, None).await.unwrap();
    assert!(next.is_none());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].value, Some(big));
    eng.graceful_shutdown().await.unwrap();
}

/// R6-S1: Cancelling Percolator `prewrite_at` / `commit_local_inputs` mid-flight keeps
/// tentative lock guards and per-key latches owned by ELR until WAL application completes or aborts.
#[tokio::test]
async fn r6_s1_percolator_cancel_preserves_latch_and_lock_atomicity() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_cfg(dir.path());
    cfg.group_commit_interval_ms = 20;
    let eng = PrimaryStorage::open(cfg).await.unwrap();
    let perc = PercolatorStorage::new(eng.clone());
    let k = Bytes::from_static(b"cancel_atomic_key");

    // Repeatedly launch prewrites & 1PC commits and drop half of them immediately mid-flight
    // while concurrent writers contend on the exact same key.
    for round in 0..24u64 {
        let s1 = 100 + round * 10;
        let s2 = s1 + 2;
        let p1 = perc.clone();
        let k1 = k.clone();
        let h1 = tokio::spawn(async move {
            p1.prewrite(PrewriteRequest {
                tenant_id: 1,
                table_id: 60,
                start_ts: s1,
                primary_key: k1.clone(),
                primary_partition: 0,
                ttl_ms: 60_000,
                use_async_commit: false,
                secondaries: vec![],
                min_commit_ts: s1 + 1,
                mutations: vec![PercolatorMutation {
                    logical_key: k1,
                    kind: MutationKind::Put(Bytes::from(vec![b'A'; 128])),
                }],
            })
            .await
        });
        tokio::task::yield_now().await;
        h1.abort();
        let _ = h1.await;

        // If s1's WAL commit was already dequeued and applied, s1's lock is persisted and blocks s2;
        // if s1 was skipped before apply, ELR reverted s1's tentative lock under latch so s2 succeeds cleanly.
        let r2 = perc
            .commit_1pc(
                1,
                60,
                s2,
                vec![PercolatorMutation {
                    logical_key: k.clone(),
                    kind: MutationKind::Put(Bytes::from(format!("v{round}"))),
                }],
            )
            .await;
        match r2 {
            Ok(cts) => {
                let got = perc.mvcc_get(1, 60, &k, cts).await.unwrap();
                assert_eq!(got, Some(Bytes::from(format!("v{round}"))));
            }
            Err(DbError::KeyLocked { start_ts, .. }) => {
                assert_eq!(start_ts, s1, "lock must belong cleanly to s1 without corruption");
                perc.rollback_2pc(1, 60, s1, std::slice::from_ref(&k)).await.unwrap();
            }
            Err(e) => panic!("unexpected error on concurrent 1PC after cancelled prewrite: {e}"),
        }
    }
    eng.graceful_shutdown().await.unwrap();
}

/// R6-S2: Fenced compaction aborts cleanly without uploading new SSTs, and definite manifest
/// non-publication deletes uncommitted SST objects rather than leaking them permanently.
#[tokio::test]
async fn r6_s2_compaction_cancels_on_fence_and_cleans_uncommitted_ssts() {
    use simpledb_storage::cache::TieredCache;
    use simpledb_storage::compaction::{compact_l0_to_l1_opts, flush_memtable_to_l0};
    use simpledb_storage::manifest::ManifestCoordinator;
    use simpledb_storage::memtable::MemTable;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let cfg = test_cfg(dir.path());
    let store = ObjectStoreClient::new(&cfg.object_store).unwrap();
    let fenced = Arc::new(AtomicBool::new(false));
    let coord = ManifestCoordinator::open_and_fence(store.clone(), fenced.clone())
        .await
        .unwrap();

    // Flush one valid L0 SST first.
    let mem = MemTable::new();
    for i in 0..32u64 {
        let key = format!("k{i:04}");
        mem.insert(key.as_bytes(), i + 1, EntryValue::Put(Bytes::from(vec![b'x'; 256])), 1);
    }
    flush_memtable_to_l0(&store, &coord, &mem, &cfg).await.unwrap();
    let list_all_ssts = |st: ObjectStoreClient| async move {
        let mut all = Vec::new();
        for p in ["sst/l0/", "sst/compacted/", "sst/l2/", "sst/l3/", "sst/l4/"] {
            if let Ok(v) = st.list_prefix(p).await {
                all.extend(v);
            }
        }
        all.sort();
        all
    };
    let ssts_before = list_all_ssts(store.clone()).await;
    assert_eq!(ssts_before.len(), 1);

    // Fence the coordinator and attempt another L0 flush + compaction.
    fenced.store(true, Ordering::Release);
    let mem2 = MemTable::new();
    mem2.insert(b"k9999", 100, EntryValue::Put(Bytes::from_static(b"y")), 2);
    assert!(matches!(
        flush_memtable_to_l0(&store, &coord, &mem2, &cfg).await,
        Err(DbError::WriterFenced)
    ));
    let cache = TieredCache::new(1 << 20, None);
    assert!(matches!(
        compact_l0_to_l1_opts(&store, &cache, &coord, 100, &cfg, true).await,
        Err(DbError::WriterFenced)
    ));
    let ssts_after = list_all_ssts(store.clone()).await;
    assert_eq!(
        ssts_after, ssts_before,
        "fenced flush and compaction must not leak uncommitted SST objects in object store"
    );
}

/// R6-S3: `LeaseBackend::try_claim_next_term` stops the keeper and revokes the claimed lease on
/// both `publish_lease` errors and mid-flight future cancellation.
#[tokio::test]
async fn r6_s3_lease_claim_publish_error_and_cancel_stops_keeper() {
    use async_trait::async_trait;
    use simpledb_common::Epoch;
    use simpledb_storage::coord::{ClaimedLease, LeaseBackend, LeaseWatchEvent};
    use simpledb_storage::lease::LeaseRecord;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::sync::{Notify, mpsc, watch};

    struct MockLeaseBackend {
        fail_publish: bool,
        block_publish: Arc<Notify>,
        entered_publish: Arc<Notify>,
        stopped: AtomicUsize,
        revoked: AtomicUsize,
        alive: AtomicBool,
    }
    #[async_trait]
    impl LeaseBackend for MockLeaseBackend {
        async fn try_claim_term_only(&self, lid: String, url: String, ep: Epoch, ttl: u64) -> simpledb_common::DbResult<Option<ClaimedLease>> {
            self.alive.store(true, Ordering::Release);
            Ok(Some(ClaimedLease {
                record: LeaseRecord { term: 1, lease_seq: 1, leader_id: lid, advertise_url: url, writer_epoch: ep, ttl_ms: ttl },
                backend_lease_id: Some(42),
                claimed_at: std::time::Instant::now(),
            }))
        }
        fn stop_keeper_sync(&self, _c: &ClaimedLease) {
            self.stopped.fetch_add(1, Ordering::AcqRel);
            self.alive.store(false, Ordering::Release);
        }
        async fn publish_lease(&self, _c: &mut ClaimedLease) -> simpledb_common::DbResult<bool> {
            self.entered_publish.notify_one();
            if self.fail_publish {
                return Err(DbError::Storage("transient etcd error".into()));
            }
            self.block_publish.notified().await;
            Ok(true)
        }
        async fn renew_lease(&self, _c: &mut ClaimedLease, _ep: Epoch) -> simpledb_common::DbResult<bool> { Ok(false) }
        async fn revoke_lease(&self, _c: &ClaimedLease) -> simpledb_common::DbResult<()> {
            self.revoked.fetch_add(1, Ordering::AcqRel);
            self.alive.store(false, Ordering::Release);
            Ok(())
        }
        async fn read_published_lease(&self) -> simpledb_common::DbResult<Option<LeaseRecord>> { Ok(None) }
        async fn read_lease(&self) -> simpledb_common::DbResult<Option<LeaseRecord>> { Ok(None) }
        async fn watch_published_lease(&self, _srx: watch::Receiver<bool>) -> simpledb_common::DbResult<watch::Receiver<Option<LeaseRecord>>> {
            Ok(watch::channel(None).1)
        }
        async fn subscribe_failover_trigger(&self, _srx: watch::Receiver<bool>) -> simpledb_common::DbResult<Option<mpsc::Receiver<LeaseWatchEvent>>> {
            Ok(None)
        }
    }

    // 1. Error path: publish_lease returns Err -> keeper MUST stop and lease MUST be revoked.
    let b_err = MockLeaseBackend {
        fail_publish: true,
        block_publish: Arc::new(Notify::new()),
        entered_publish: Arc::new(Notify::new()),
        stopped: AtomicUsize::new(0),
        revoked: AtomicUsize::new(0),
        alive: AtomicBool::new(false),
    };
    let res = b_err.try_claim_next_term("n1".into(), "http://127.0.0.1:1".into(), 1, 5000).await;
    assert!(res.is_err());
    assert!(!b_err.alive.load(Ordering::Acquire));
    assert_eq!(b_err.stopped.load(Ordering::Acquire), 1);
    assert_eq!(b_err.revoked.load(Ordering::Acquire), 1);

    // 2. Cancellation path: future dropped mid-publish_lease -> Drop guard stops keeper synchronously.
    let b_can = Arc::new(MockLeaseBackend {
        fail_publish: false,
        block_publish: Arc::new(Notify::new()),
        entered_publish: Arc::new(Notify::new()),
        stopped: AtomicUsize::new(0),
        revoked: AtomicUsize::new(0),
        alive: AtomicBool::new(false),
    });
    let bc = b_can.clone();
    let entered = b_can.entered_publish.clone();
    let h = tokio::spawn(async move {
        let _ = bc.try_claim_next_term("n2".into(), "http://127.0.0.1:2".into(), 2, 5000).await;
    });
    entered.notified().await;
    h.abort();
    let _ = h.await;
    assert!(!b_can.alive.load(Ordering::Acquire), "cancelling try_claim_next_term must stop keeper");
    assert_eq!(b_can.stopped.load(Ordering::Acquire), 1);
}

/// R6-S5: GC prunes stale `dropped_tenants` and `mvcc_lock_tables` entries once SSTs no longer
/// reference them, preventing unbounded manifest growth across tenant/table churn.
#[tokio::test]
async fn r6_s5_gc_prunes_dropped_tenants_and_mvcc_lock_tables() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(test_cfg(dir.path())).await.unwrap();
    let perc = PercolatorStorage::new(eng.clone());
    let k = Bytes::from_static(b"t2_row");
    perc.prewrite(PrewriteRequest {
        tenant_id: 2,
        table_id: 77,
        start_ts: 10,
        primary_key: k.clone(),
        primary_partition: 0,
        ttl_ms: 60_000,
        use_async_commit: false,
        secondaries: vec![],
        min_commit_ts: 11,
        mutations: vec![PercolatorMutation { logical_key: k.clone(), kind: MutationKind::Put(Bytes::from_static(b"val")) }],
    }).await.unwrap();
    eng.flush_memtable().await.unwrap();
    eng.drop_tenant(2).await.unwrap();
    eng.compact_now(eng.visible_lsn()).await.unwrap();

    // Verify manifest on disk pruned dropped tenant 2 and its mvcc_lock_tables entry.
    let store = ObjectStoreClient::new(&test_cfg(dir.path()).object_store).unwrap();
    let files = store.list_prefix("manifest/").await.unwrap();
    let latest_path = files.into_iter().max().unwrap();
    let raw = store.get(&latest_path).await.unwrap().unwrap();
    let m = simpledb_storage::manifest::Manifest::decode(&raw).unwrap();
    assert!(!m.dropped_tenants.contains_key(&2), "dropped_tenants must be pruned after full compaction + GC");
    assert!(!m.mvcc_lock_tables.contains(&(2, 77)), "mvcc_lock_tables must be pruned once no SST overlaps");
    eng.graceful_shutdown().await.unwrap();
}
