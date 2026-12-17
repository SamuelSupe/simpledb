//! Regression tests for R0 scan-amp telemetry, R1 MVCC seek-skip, R2 version-density compaction,
//! and W0/W1 write-path telemetry & dynamic compaction I/O throttling.
use bytes::Bytes;
use simpledb_common::codec::{
    MVCC_SUBTAG_ROW, encode_mvcc_row_logical_key, encode_mvcc_write_subtag_prefix,
    encode_pk_suffix, prefix_end,
};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
use simpledb_common::{Datum, Durability};
use simpledb_storage::compaction::CompactionIoLimiter;
use simpledb_storage::{
    MutationKind, PercolatorMutation, PercolatorStorage, PrewriteRequest, PrimaryStorage,
    StorageEngine,
};
use std::collections::BTreeMap;
use std::time::Duration;

fn local_cfg(dir: &std::path::Path) -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: dir.to_string_lossy().into() },
        group_commit_interval_ms: 1,
        sst_block_size_bytes: 4096,
        ..Default::default()
    }
}

#[tokio::test]
async fn r0_r1_mvcc_seek_skip_exact_equivalence_and_amp_reduction() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        memtable_size_bytes: 256 << 10,
        l0_compaction_trigger: 16, // Keep multiple L0 SSTs uncompacted to exercise multi-version SST seek-skip!
        ..local_cfg(dir.path())
    };
    let storage = PrimaryStorage::open(cfg).await.unwrap();
    let perc = PercolatorStorage::new(storage.clone());
    let (tid, tbl) = (1u64, 77u32);

    // 180 logical rows, updated 24 times each (mixing PutInline, >4 KiB PutDataRef blobs,
    // Delete tombstones, and Rollbacks), flushed across multiple SSTs + active MemTable!
    let mut expected_at_120: BTreeMap<Bytes, Bytes> = BTreeMap::new();
    let mut expected_latest: BTreeMap<Bytes, Bytes> = BTreeMap::new();
    let big_blob = Bytes::from(vec![b'Z'; 5120]); // > 4 KiB -> forces PutDataRef in CF_DEFAULT

    for ver in 1u64..=24 {
        let ts = ver * 10;
        let mut muts = Vec::with_capacity(180);
        for id in 1i64..=180 {
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)]));
            if ver == 24 && id % 15 == 0 {
                // Delete every 15th row on the final version.
                muts.push(PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Delete });
                expected_latest.remove(&lk);
            } else {
                let val = if id % 23 == 0 && ver % 6 == 0 {
                    big_blob.clone()
                } else {
                    Bytes::from(format!("row-{id:04}-ver-{ver:02}-padding-0123456789abcdef"))
                };
                muts.push(PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(val.clone()) });
                expected_latest.insert(lk.clone(), val.clone());
                if ts <= 120 {
                    expected_at_120.insert(lk, val);
                }
            }
        }
        let cts = perc.commit_1pc(tid, tbl, ts, muts).await.unwrap();
        if ver == 12 {
            // `commit_1pc` allocates `commit_ts = max(start_ts + 1, ...)` — record exact snapshot ts for ver 12.
            assert_eq!(cts, 121);
        }
        if ver % 8 == 0 {
            storage.flush_memtable().await.unwrap();
        }
    }

    // Add a 2PC rollback record on row 5 at ts = 250 (> latest write at 240) to ensure
    // Rollback entries are skipped WITHOUT prematurely triggering SeekTo!
    let lk5 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(5)]));
    perc.prewrite(PrewriteRequest {
        tenant_id: tid,
        table_id: tbl,
        start_ts: 250,
        primary_key: lk5.clone(),
        primary_partition: 0,
        ttl_ms: 5000,
        use_async_commit: false,
        secondaries: vec![],
        min_commit_ts: 251,
        mutations: vec![PercolatorMutation { logical_key: lk5.clone(), kind: MutationKind::Put(Bytes::from_static(b"aborted")) }],
    })
    .await
    .unwrap();
    perc.rollback_2pc(tid, tbl, 250, std::slice::from_ref(&lk5)).await.unwrap();

    let pfx = encode_mvcc_write_subtag_prefix(tid, tbl, MVCC_SUBTAG_ROW);
    let end = prefix_end(&pfx).unwrap();

    // 1. Latest scan (ts = 300): exact equivalence + verify R0/R1 seek-skip metrics!
    let before = storage.scan_amp_snapshot();
    let mut got_latest = BTreeMap::new();
    perc.mvcc_visit_puts(tid, tbl, &pfx, &end, 300, |lk, v| {
        got_latest.insert(Bytes::copy_from_slice(lk), v.clone());
        Ok(true)
    })
    .await
    .unwrap();
    let after = storage.scan_amp_snapshot();

    assert_eq!(got_latest, expected_latest, "R1 seek-skip latest scan must match exact expected rows");
    let d_scans = after.range_scans_total - before.range_scans_total;
    let d_jumps = after.seek_jumps_total - before.seek_jumps_total;
    let d_keys = after.internal_keys_visited - before.internal_keys_visited;
    let d_vis = after.visible_rows_emitted - before.visible_rows_emitted;
    assert!(d_scans >= 1, "R0 must count range scans, got {d_scans}");
    assert!(d_vis >= 180, "R0 must count visible decided rows (puts+deletes), got {d_vis}");
    assert!(d_jumps >= 100, "R1 must emit SeekTo jumps across 24-version rows, got {d_jumps}");
    // Without R1 seek-skip, 180 rows * 24 versions = 4,320 internal keys would be visited!
    assert!(
        d_keys < 2000,
        "R1 seek-skip must dramatically cut internal_keys_visited below 4320 linear scan, got {d_keys}"
    );

    // 2. Historical snapshot scan (as_of_ts = 121, right after ver=12 commit): future ts > 121 versions
    // must be skipped without seeking past ts <= 121!
    let mut got_hist = BTreeMap::new();
    perc.mvcc_visit_puts(tid, tbl, &pfx, &end, 121, |lk, v| {
        got_hist.insert(Bytes::copy_from_slice(lk), v.clone());
        Ok(true)
    })
    .await
    .unwrap();
    assert_eq!(got_hist, expected_at_120, "R1 seek-skip historical as_of_ts=121 scan must match exact expected rows");

    // 3. W0 telemetry check: sync commits populated quorum confirm & post-quorum publish counters!
    let snap = storage.metrics_snapshot();
    assert!(snap.wal_commit.quorum_confirm_count >= 24, "W0 must count confirmed WAL batches: {:?}", snap.wal_commit);
    assert!(snap.wal_commit.persisted_batches_total >= 24);
    storage.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn r2_version_density_triggers_compaction_below_l0_count_threshold() {
    let dir = tempfile::tempdir().unwrap();
    // Explicitly set `l0_compaction_trigger = 4` (the Stage B/C cliff value),
    // `memtable_size_bytes = 512 KiB`, and flush ONLY 2 overlapping L0 SSTs (> 256 KiB)!
    let cfg = StorageConfig {
        memtable_size_bytes: 512 << 10,
        l0_compaction_trigger: 4,
        ..local_cfg(dir.path())
    };
    let storage = PrimaryStorage::open(cfg).await.unwrap();
    let perc = PercolatorStorage::new(storage.clone());
    let (tid, tbl) = (1u64, 99u32);

    // Build 2 overlapping L0 SSTs each >= 200 KiB compressed (total >= 400 KiB > 256 KiB density trigger)
    // while keeping L0 file count strictly < 4 (`l0_compaction_trigger`).
    let mut rng_state = 0x9e37_79b9_7f4a_7c15u64;
    for wave in 0..2u64 {
        let mut muts = Vec::with_capacity(400);
        for id in 1i64..=400 {
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)]));
            // High-entropy xorshift64 payload so LZ4-compressed L0 SST stays ~280 KiB per flush!
            let mut payload = Vec::with_capacity(700);
            for _ in 0..700 {
                rng_state ^= rng_state << 13;
                rng_state ^= rng_state >> 7;
                rng_state ^= rng_state << 17;
                payload.push((rng_state >> 56) as u8);
            }
            muts.push(PercolatorMutation { logical_key: lk, kind: MutationKind::Put(Bytes::from(payload)) });
        }
        perc.commit_1pc(tid, tbl, (wave + 1) * 100, muts).await.unwrap();
        storage.flush_memtable().await.unwrap();
    }

    // Background compaction should detect overlapping version-density L0 bytes >= 256 KiB
    // even though L0 count was 2 < l0_compaction_trigger (4), and compact L0 -> L1 automatically!
    let mut compacted = false;
    for _ in 0..80 {
        let m = storage.metrics_snapshot();
        if m.l0_sst_count == 0 && m.l1_sst_count >= 1 {
            compacted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let m = storage.metrics_snapshot();
    assert!(
        compacted,
        "R2 version-density trigger must compact 2 overlapping L0 SSTs (< trigger=4) into L1 automatically; got l0={} l1={}",
        m.l0_sst_count, m.l1_sst_count
    );

    // Verify data integrity after R2 automatic compaction.
    let lk1 = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)]));
    let v = perc.mvcc_get(tid, tbl, &lk1, 500).await.unwrap().expect("row 1 must survive compaction");
    assert_eq!(v.len(), 700);
    storage.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn w1_dynamic_compaction_io_limiter_scales_with_floor_and_counts_throttle() {
    let lim = CompactionIoLimiter::new(40 << 20);
    assert_eq!(lim.pressure_pct(), 100);
    assert_eq!(lim.effective_rate(), 40 << 20);
    assert_eq!(lim.throttle_active_total(), 0);

    // Pressure drops to 25% floor (even if requested < 25%, floor clamps to 25% so compaction never stalls!).
    lim.set_pressure_pct(5);
    assert_eq!(lim.pressure_pct(), 25);
    assert_eq!(lim.effective_rate(), 10 << 20);

    lim.throttle(64 << 10, &|| false).await;
    assert_eq!(lim.throttle_active_total(), 1, "W1 must record dynamic throttle activations");

    // Unlimited base (rate=0) still applies soft dynamic cap when under pressure and returns 0 when healthy.
    let lim0 = CompactionIoLimiter::new(0);
    assert_eq!(lim0.effective_rate(), 0);
    lim0.set_pressure_pct(25);
    assert_eq!(lim0.effective_rate(), 8 << 20);
    lim0.set_pressure_pct(100);
    assert_eq!(lim0.effective_rate(), 0);

    // Verify commit_batch still works cleanly with Durability::Sync under default config.
    let dir = tempfile::tempdir().unwrap();
    let st = PrimaryStorage::open(local_cfg(dir.path())).await.unwrap();
    let lsn = st.commit_batch(1, vec![], Durability::Sync).await.unwrap();
    assert!(lsn > 0);
    st.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn bug_t4_sst_cursor_seek_ge_enforces_end_bound() {
    use simpledb_storage::{VisitAction, WriteOp};
    let dir = tempfile::tempdir().unwrap();
    let st = PrimaryStorage::open(local_cfg(dir.path())).await.unwrap();
    // Write k10, k30, k40 into a single flushed SST block.
    st.commit_batch(
        1,
        vec![
            WriteOp::Put { key: Bytes::from_static(b"k10"), value: Bytes::from_static(b"v10") },
            WriteOp::Put { key: Bytes::from_static(b"k30"), value: Bytes::from_static(b"v30") },
            WriteOp::Put { key: Bytes::from_static(b"k40"), value: Bytes::from_static(b"v40") },
        ],
        Durability::Sync,
    )
    .await
    .unwrap();
    st.flush_memtable().await.unwrap();

    // Range scan [k00, k25): after seeing k10, seek_ge to k20 (< end k25).
    // The next key in the SAME block is k30 (>= end k25) -> MUST NOT be emitted!
    let mut visited = Vec::new();
    st.visit_raw_puts_seek(b"k00", b"k25", st.visible_lsn(), &mut |k, _, seek_buf| {
        visited.push(Bytes::copy_from_slice(k));
        if k == b"k10" {
            seek_buf.clear();
            seek_buf.extend_from_slice(b"k20");
            return Ok(VisitAction::SeekTo);
        }
        Ok(VisitAction::Continue)
    })
    .await
    .unwrap();
    assert_eq!(visited, vec![Bytes::from_static(b"k10")], "BUG-T4: seek_ge must never emit keys >= range end bound");
    st.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn bug_t9_primary_open_replayed_memtable_charges_primary_not_replica_budget() {
    use simpledb_common::GlobalMemoryBudget;
    use simpledb_storage::{StorageRuntimeHooks, WriteOp};
    let dir = tempfile::tempdir().unwrap();
    {
        let st = PrimaryStorage::open(local_cfg(dir.path())).await.unwrap();
        let ops: Vec<WriteOp> = (0..150u32)
            .map(|i| WriteOp::Put { key: Bytes::from(format!("rk_{i:04}")), value: Bytes::from(vec![b'x'; 256]) })
            .collect();
        st.commit_batch(1, ops, Durability::Sync).await.unwrap();
        // Simulate crash (no graceful_shutdown flush) so WAL replays into active MemTable on reopen!
        drop(st);
    }
    let budget = GlobalMemoryBudget::new(Some(64 << 20));
    let hooks = StorageRuntimeHooks { mem_budget: Some(budget.clone()), ..Default::default() };
    let reopened = PrimaryStorage::open_with_hooks(local_cfg(dir.path()), 2, None, hooks).await.unwrap();
    assert_eq!(
        budget.replica_memtable_in_use_bytes(), 0,
        "BUG-T9: PrimaryStorage::open must NEVER charge replayed MemTable to replica_memtable_in_use"
    );
    assert!(
        budget.memtable_in_use_bytes() > 0,
        "BUG-T9: PrimaryStorage::open must charge replayed MemTable to primary memtable_in_use"
    );
    reopened.graceful_shutdown().await.unwrap();
    drop(reopened);
    assert_eq!(budget.memtable_in_use_bytes(), 0, "primary memtable budget must release cleanly to 0 on drop");
    assert_eq!(budget.replica_memtable_in_use_bytes(), 0);
}

#[tokio::test]
async fn bug_t2_t3_perf7_8_9_replay_write_state_stripe_gen_and_raw_key_lookup() {
    use simpledb_common::codec::encode_mvcc_lock_key;
    use simpledb_storage::WriteOp;
    let dir = tempfile::tempdir().unwrap();
    let (tid, tbl) = (1u64, 91u32);
    let lk_short = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)]));
    // Long key (> 248 bytes) exercises heap-fallback branch of `with_internal_key` (PERF-9).
    let lk_long = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::String("L".repeat(320))]));
    {
        let st = PrimaryStorage::open(local_cfg(dir.path())).await.unwrap();
        let perc = PercolatorStorage::new(st.clone());
        let cts = perc
            .commit_1pc(
                tid,
                tbl,
                10,
                vec![
                    PercolatorMutation { logical_key: lk_short.clone(), kind: MutationKind::Put(Bytes::from_static(b"short_v1")) },
                    PercolatorMutation { logical_key: lk_long.clone(), kind: MutationKind::Put(Bytes::from_static(b"long_v1")) },
                ],
            )
            .await
            .unwrap();
        assert!(cts > 10);
        // PERF-7: mvcc_multi_get returns exact values for both short and >248B long keys.
        let mg = perc.mvcc_multi_get(tid, tbl, &[lk_short.clone(), lk_long.clone()], cts).await.unwrap();
        assert_eq!(mg, vec![Some(Bytes::from_static(b"short_v1")), Some(Bytes::from_static(b"long_v1"))]);

        // PERF-8: stripe_gen bumps on commit AND concurrent WriteConflict is still detected!
        let lkey = encode_mvcc_lock_key(tid, tbl, &lk_short);
        let gen_before = st.lock_table().unwrap().stripe_gen_for_lock_key(&lkey);
        let cts2 = perc
            .commit_1pc(tid, tbl, cts + 1, vec![PercolatorMutation { logical_key: lk_short.clone(), kind: MutationKind::Put(Bytes::from_static(b"short_v2")) }])
            .await
            .unwrap();
        let gen_after = st.lock_table().unwrap().stripe_gen_for_lock_key(&lkey);
        assert!(gen_after > gen_before, "PERF-8: committed MVCC write must bump stripe_gen");
        let conflict = perc
            .prewrite(PrewriteRequest {
                tenant_id: tid, table_id: tbl, start_ts: cts, primary_key: lk_short.clone(), primary_partition: 0,
                ttl_ms: 5_000, min_commit_ts: cts + 1, use_async_commit: false, secondaries: vec![],
                mutations: vec![PercolatorMutation { logical_key: lk_short.clone(), kind: MutationKind::Put(Bytes::from_static(b"stale")) }],
            })
            .await;
        assert!(conflict.is_err(), "PERF-8: prewrite with stale start_ts must still detect WriteConflict");
        assert!(cts2 > cts);
        // Simulate crash (no graceful_shutdown flush) so WAL segments replay on reopen!
        drop(perc);
        drop(st);
    }

    // BUG-T2: After crash restart, `table_write_state(tid, tbl)` MUST be populated from WAL replay!
    let reopened = PrimaryStorage::open(local_cfg(dir.path())).await.unwrap();
    let (wgen, last_cts, epoch_before) = reopened.table_write_state(tid, tbl);
    assert!(wgen > 0 && last_cts > 0, "BUG-T2: WAL replay must populate table_write_state, got ({wgen}, {last_cts}, {epoch_before})");

    // BUG-T3: `commit_stream_elr` must advance `table_write_state` & `copr_epoch`!
    let wk = simpledb_common::codec::encode_mvcc_write_key(tid, tbl, &lk_short, last_cts + 10);
    let ops = Box::new(vec![Ok(WriteOp::Put { key: wk, value: Bytes::from_static(b"stream_w") })].into_iter());
    reopened.commit_stream_elr(tid, ops, Durability::Sync, None).await.unwrap();
    let (wgen2, last_cts2, epoch_after) = reopened.table_write_state(tid, tbl);
    assert!(wgen2 > wgen && last_cts2 >= last_cts + 10, "BUG-T3: commit_stream_elr must update table_write_state");
    assert!(epoch_after > epoch_before, "BUG-T3: commit_stream_elr must bump copr_epoch");
    reopened.graceful_shutdown().await.unwrap();
}
