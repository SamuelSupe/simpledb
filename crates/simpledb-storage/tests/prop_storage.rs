use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use proptest::prelude::*;
use simpledb_common::codec::encode_row_key;
use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
use simpledb_common::{Datum, Durability, Lsn};
use simpledb_storage::pitr::{PitrTarget, restore_pitr};
use simpledb_storage::wal::{TxnWalRecord, WalSegment};
use simpledb_storage::{PrimaryStorage, ReplicaStorage, StorageEngine, WriteOp};

#[derive(Debug, Clone)]
enum Op {
    Put(u64, i64, u8, bool),
    Del(u64, i64, bool),
    Flush,
    Compact,
}

fn arb_ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            (1u64..=3, 1i64..=12, any::<u8>(), any::<bool>())
                .prop_map(|(t, k, v, a)| Op::Put(t, k, v, a)),
            (1u64..=3, 1i64..=12, any::<bool>()).prop_map(|(t, k, a)| Op::Del(t, k, a)),
            Just(Op::Flush),
            Just(Op::Compact),
        ],
        4..20,
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]

    // Bugs #1, #2, #3, #8 & C-3.1..C-3.6: OpenDAL LocalFs/Memory durability, Async RYOW,
    // watermark GC safety, L1 split integrity, Replica sync + prune, and bounded graceful_shutdown + cold reopen!
    #[test]
    fn prop_storage_durability_watermark_compaction_replica_and_recovery(ops in arb_ops(), use_mem in any::<bool>()) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let tmp = tempfile::tempdir().unwrap();
            let cfg = StorageConfig {
                object_store: if use_mem { ObjectStoreConfig::Memory }
                              else { ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() } },
                group_commit_interval_ms: 1, memtable_size_bytes: 512, sst_block_size_bytes: 256,
                gc_grace_period_secs: 0, replica_poll_interval_ms: 15, ..StorageConfig::default()
            };
            let p = PrimaryStorage::open(cfg.clone()).await.unwrap();
            let r = if !use_mem { Some(ReplicaStorage::open(cfg.clone()).await.unwrap()) } else { None };

            // Pin an early watermark snapshot to verify GC never destroys active snapshot versions (C-3.1)
            let mut model: BTreeMap<(u64, i64), Option<u8>> = BTreeMap::new();
            let mut snap_lsn: Option<Lsn> = None;
            let mut snap_model: BTreeMap<(u64, i64), Option<u8>> = BTreeMap::new();
            let wm_lsn = Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX));
            let wm_clone = wm_lsn.clone();
            p.set_snapshot_watermark(Arc::new(move || wm_clone.load(std::sync::atomic::Ordering::Acquire)));

            for (step, op) in ops.into_iter().enumerate() {
                match op {
                    Op::Put(tid, k, v, is_async) => {
                        let rk = encode_row_key(tid, 1, &[Datum::Int64(k)]);
                        let lsn = p.commit_batch(tid, vec![WriteOp::Put { key: rk.clone(), value: Bytes::from(vec![v]) }], if is_async { Durability::Async } else { Durability::Sync }).await.unwrap();
                        // C-3.4: Immediate RYOW even for Durability::Async!
                        assert!(p.visible_lsn() >= lsn);
                        assert_eq!(p.get_raw(&rk, lsn).await.unwrap(), Some(Bytes::from(vec![v])));
                        model.insert((tid, k), Some(v));
                        if step == 3 { snap_lsn = Some(lsn); snap_model = model.clone(); wm_lsn.store(lsn, std::sync::atomic::Ordering::Release); }
                    }
                    Op::Del(tid, k, is_async) => {
                        let rk = encode_row_key(tid, 1, &[Datum::Int64(k)]);
                        let lsn = p.commit_batch(tid, vec![WriteOp::Delete { key: rk.clone() }], if is_async { Durability::Async } else { Durability::Sync }).await.unwrap();
                        assert!(p.visible_lsn() >= lsn);
                        assert_eq!(p.get_raw(&rk, lsn).await.unwrap(), None);
                        model.insert((tid, k), None);
                    }
                    Op::Flush => { p.flush_memtable().await.unwrap(); }
                    Op::Compact => { p.compact_now(p.visible_lsn()).await.unwrap(); }
                }
            }

            // Drop tenant 3 and compact: tenant 3 disappears, tenants 1..=2 & pinned watermark snapshot remain intact!
            p.drop_tenant(3).await.unwrap();
            p.compact_now(p.visible_lsn()).await.unwrap();
            let cur_lsn = p.visible_lsn();
            for (&(tid, k), &exp) in &model {
                let rk = encode_row_key(tid, 1, &[Datum::Int64(k)]);
                let expected = if tid == 3 { None } else { exp.map(|v| Bytes::from(vec![v])) };
                assert_eq!(p.get_raw(&rk, cur_lsn).await.unwrap(), expected);
            }
            if let Some(sl) = snap_lsn {
                for (&(tid, k), &exp) in &snap_model {
                    if tid == 3 { continue; }
                    let rk = encode_row_key(tid, 1, &[Datum::Int64(k)]);
                    assert_eq!(p.get_raw(&rk, sl).await.unwrap(), exp.map(|v| Bytes::from(vec![v])));
                }
            }

            // Replica sync matches Primary identically (C-3.6)
            if let Some(rep) = r {
                let rlsn = rep.wait_for_lsn(cur_lsn, Duration::from_secs(2)).await.unwrap();
                for (&(tid, k), &exp) in &model {
                    let rk = encode_row_key(tid, 1, &[Datum::Int64(k)]);
                    let expected = if tid == 3 { None } else { exp.map(|v| Bytes::from(vec![v])) };
                    assert_eq!(rep.get_raw(&rk, rlsn).await.unwrap(), expected);
                }
            }

            // Bounded graceful_shutdown & cold reopen with 0 data loss (Bug #3)
            let t0 = Instant::now();
            p.graceful_shutdown().await.unwrap();
            assert!(t0.elapsed() < Duration::from_secs(2));
            if !use_mem {
                let p2 = PrimaryStorage::open(cfg).await.unwrap();
                let lsn2 = p2.visible_lsn();
                for (&(tid, k), &exp) in &model {
                    let rk = encode_row_key(tid, 1, &[Datum::Int64(k)]);
                    let expected = if tid == 3 { None } else { exp.map(|v| Bytes::from(vec![v])) };
                    assert_eq!(p2.get_raw(&rk, lsn2).await.unwrap(), expected);
                }
            }
        });
    }

    // P0-5, P0-6, P1-13, P1-14, P2-22: Async graceful_shutdown drain (RPO=0), drop_tenant MVCC < drop_lsn + PITR,
    // Replica stale-epoch push rejection, and corrupt L2 disk cache auto-eviction with S3 fallback!
    #[test]
    fn prop_p0_5_p0_6_p1_13_p1_14_p2_22_storage_invariants(
        vals in prop::collection::vec((1i64..=20, any::<u8>()), 4..14),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let data_dir = tempfile::tempdir().unwrap();
            let cache_dir = tempfile::tempdir().unwrap();
            let pitr_dir = tempfile::tempdir().unwrap();
            let store_cfg = ObjectStoreConfig::LocalFs { root: data_dir.path().to_string_lossy().into() };
            let cfg = StorageConfig {
                object_store: store_cfg.clone(),
                local_disk_cache_dir: Some(cache_dir.path().to_string_lossy().into()),
                group_commit_interval_ms: 1, memtable_size_bytes: 512, sst_block_size_bytes: 256,
                gc_grace_period_secs: 0, replica_poll_interval_ms: 20, ..StorageConfig::default()
            };

            let p = PrimaryStorage::open(cfg.clone()).await.unwrap();
            let mut expected: BTreeMap<i64, u8> = BTreeMap::new();
            let mut pre_drop_lsn = 0u64;
            for (k, v) in &vals {
                let rk = encode_row_key(2, 1, &[Datum::Int64(*k)]);
                pre_drop_lsn = p.commit_batch(2, vec![WriteOp::Put { key: rk, value: Bytes::from(vec![*v]) }], Durability::Async).await.unwrap();
                expected.insert(*k, *v);
            }
            // P1-14 / INV-NEW-03: Drop tenant 2 at drop_lsn > pre_drop_lsn, flush & compact with gc_ts = 0!
            p.drop_tenant(2).await.unwrap();
            p.compact_now(0).await.unwrap();
            let after_drop_lsn = p.visible_lsn();
            for (&k, &v) in &expected {
                let rk = encode_row_key(2, 1, &[Datum::Int64(k)]);
                // Hidden at >= drop_lsn, STILL READABLE at pre_drop_lsn!
                assert_eq!(p.get_raw(&rk, after_drop_lsn).await.unwrap(), None);
                assert_eq!(p.get_raw(&rk, pre_drop_lsn).await.unwrap(), Some(Bytes::from(vec![v])));
            }

            // P2-22 / INV-NEW-02: Corrupt every L2 `.blk` file on disk, then read from a fresh node using SAME cache_dir!
            let k_t1 = encode_row_key(1, 1, &[Datum::Int64(77)]);
            let lsn_t1 = p.commit_batch(1, vec![WriteOp::Put { key: k_t1.clone(), value: Bytes::from_static(b"l2_survives") }], Durability::Async).await.unwrap();
            p.compact_now(0).await.unwrap();
            // P1-13 / INV-NEW-02: Burst of Async commits immediately followed by graceful_shutdown MUST achieve RPO=0!
            let mut async_lsn = lsn_t1;
            for (idx, (_, v)) in vals.iter().enumerate() {
                let rk = encode_row_key(1, 1, &[Datum::Int64(100 + idx as i64)]);
                async_lsn = p.commit_batch(1, vec![WriteOp::Put { key: rk, value: Bytes::from(vec![*v]) }], Durability::Async).await.unwrap();
            }
            p.graceful_shutdown().await.unwrap();

            // Corrupt all `.blk` files in cache_dir!
            if let Ok(rd) = std::fs::read_dir(cache_dir.path()) {
                for ent in rd.flatten() {
                    if ent.path().extension().is_some_and(|e| e == "blk") {
                        let _ = std::fs::write(ent.path(), b"CORRUPTED_L2_BLOCK_BYTES");
                    }
                }
            }

            // Reopen Primary (epoch advances to 2) & Replica using corrupted L2 cache_dir!
            let p2 = PrimaryStorage::open(cfg.clone()).await.unwrap();
            assert!(p2.visible_lsn() >= async_lsn, "P1-13: Async commits lost across graceful_shutdown!");
            assert_eq!(p2.get_raw(&k_t1, p2.visible_lsn()).await.unwrap(), Some(Bytes::from_static(b"l2_survives")));
            for (idx, (_, v)) in vals.iter().enumerate() {
                let rk = encode_row_key(1, 1, &[Datum::Int64(100 + idx as i64)]);
                assert_eq!(p2.get_raw(&rk, p2.visible_lsn()).await.unwrap(), Some(Bytes::from(vec![*v])));
            }

            // P0-6 / INV-NEW-01: Replica at epoch 2 MUST ignore stale epoch-1 pushed WAL (no LSN jump, no overwrite)!
            let rep = ReplicaStorage::open(cfg.clone()).await.unwrap();
            let lsn_before = rep.visible_lsn();
            let stale_seg = WalSegment {
                writer_epoch: 1, wal_seq: 99999, min_ts: 1, max_ts: 99999, commit_unix_ms: 1, is_fence_marker: false,
                records: vec![TxnWalRecord { commit_ts: 99999, tenant_id: 1, ops: vec![WriteOp::Put { key: k_t1.clone(), value: Bytes::from_static(b"STALE") }] }],
                dropped_tenants: Vec::new(),
                required_manifest_id: 0,
            };
            let ret_lsn = rep.apply_pushed_wal(stale_seg.encode().unwrap()).await.unwrap();
            assert_eq!(ret_lsn, lsn_before);
            assert_eq!(rep.visible_lsn(), lsn_before);
            assert_eq!(rep.get_raw(&k_t1, 99999).await.unwrap(), Some(Bytes::from_static(b"l2_survives")));
            p2.graceful_shutdown().await.unwrap();

            // P1-14: Offline PITR to `pre_drop_lsn` MUST restore dropped tenant 2 completely!
            let dst_cfg = ObjectStoreConfig::LocalFs { root: pitr_dir.path().to_string_lossy().into() };
            let pitr_rep = restore_pitr(&store_cfg, &dst_cfg, PitrTarget::Lsn(pre_drop_lsn)).await.unwrap();
            assert_eq!(pitr_rep.resolved_target_lsn, pre_drop_lsn);
            let p_restored = PrimaryStorage::open(StorageConfig { object_store: dst_cfg, ..StorageConfig::default() }).await.unwrap();
            for (&k, &v) in &expected {
                let rk = encode_row_key(2, 1, &[Datum::Int64(k)]);
                assert_eq!(p_restored.get_raw(&rk, pre_drop_lsn).await.unwrap(), Some(Bytes::from(vec![v])));
            }
            p_restored.graceful_shutdown().await.unwrap();
        });
    }

    // BUG-4 (INV-LSM-03 Counterexample): Multi-SST & multi-level (L1 -> L2+) compaction must:
    // (a) sweep ALL SSTables per level under `force_l1_gc` (never breaking after 1 SST), and
    // (b) physically purge dropped tenants even when their SSTables reside in L2..L4!
    #[test]
    fn prop_bug4_multilevel_compaction_purges_all_ssts_and_dropped_tenants(
        t1_live in prop::collection::btree_map(1i64..=12, any::<u8>(), 2..8),
        t1_dead in prop::collection::btree_set(20i64..=35, 2..8),
        t2_keys in prop::collection::btree_map(1i64..=20, any::<u8>(), 2..10),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            use std::sync::atomic::AtomicBool;
            use simpledb_storage::ObjectStoreClient;
            use simpledb_storage::cache::TieredCache;
            use simpledb_storage::compaction::{compact_l0_to_l1_opts, compact_level_if_over_budget, flush_memtable_to_l0};
            use simpledb_storage::manifest::ManifestCoordinator;
            use simpledb_storage::memtable::{EntryValue, MemTable};

            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, sst_block_size_bytes: 128, ..StorageConfig::default() };
            let store = ObjectStoreClient::new(&cfg.object_store).unwrap();
            let cache = TieredCache::new(8 << 20, None);
            let coord = ManifestCoordinator::open_and_fence(store.clone(), Arc::new(AtomicBool::new(false))).await.unwrap();

            // 1) Flush disjoint SST #1 (Tenant 1 live + older versions of dead keys) -> L1 -> L2
            let m1 = MemTable::new();
            for (&k, &v) in &t1_live { m1.insert(&encode_row_key(1, 1, &[Datum::Int64(k)]), 10, EntryValue::Put(Bytes::from(vec![v])), 1); }
            for &k in &t1_dead { m1.insert(&encode_row_key(1, 1, &[Datum::Int64(k)]), 10, EntryValue::Put(Bytes::from_static(b"old")), 1); }
            flush_memtable_to_l0(&store, &coord, &m1, &cfg).await.unwrap();
            compact_l0_to_l1_opts(&store, &cache, &coord, 0, &cfg, false).await.unwrap();
            compact_level_if_over_budget(&store, &cache, &coord, 0, &cfg, 0, 0).await.unwrap();

            // 2) Flush disjoint SST #2 (Tenant 2 keys) -> L1 -> L2 so L2 now holds 2 disjoint SSTables!
            let m2 = MemTable::new();
            for (&k, &v) in &t2_keys { m2.insert(&encode_row_key(2, 1, &[Datum::Int64(k)]), 20, EntryValue::Put(Bytes::from(vec![v])), 2); }
            flush_memtable_to_l0(&store, &coord, &m2, &cfg).await.unwrap();
            compact_l0_to_l1_opts(&store, &cache, &coord, 0, &cfg, false).await.unwrap();
            compact_level_if_over_budget(&store, &cache, &coord, 0, &cfg, 0, 0).await.unwrap();

            // 3) Flush disjoint SST #3 (Tenant 3 live key) -> L1 -> L2 so L2 has 3 disjoint SSTables!
            let m3 = MemTable::new();
            m3.insert(&encode_row_key(3, 1, &[Datum::Int64(1)]), 25, EntryValue::Put(Bytes::from_static(b"t3")), 3);
            flush_memtable_to_l0(&store, &coord, &m3, &cfg).await.unwrap();
            compact_l0_to_l1_opts(&store, &cache, &coord, 0, &cfg, false).await.unwrap();
            compact_level_if_over_budget(&store, &cache, &coord, 0, &cfg, 0, 0).await.unwrap();

            let pre = coord.current().await;
            assert_eq!(pre.levels.get(1).map_or(0, Vec::len), 3, "expected 3 disjoint SSTs in L2");

            // 4) Delete `t1_dead` at ts=30 into L1 AND drop tenant 2 at drop_lsn=40!
            let m_del = MemTable::new();
            for &k in &t1_dead { m_del.insert(&encode_row_key(1, 1, &[Datum::Int64(k)]), 30, EntryValue::Delete, 4); }
            flush_memtable_to_l0(&store, &coord, &m_del, &cfg).await.unwrap();
            coord.update(|m| { m.dropped_tenants.insert(2, 40); }).await.unwrap();

            // 5) Run compaction at safe_gc_ts=50 with `force_l1_gc = false`:
            //    `has_gcable_drop` MUST sweep L2 and purge 100% of dropped Tenant 2's SST bytes even from L2+!
            compact_l0_to_l1_opts(&store, &cache, &coord, 50, &cfg, false).await.unwrap();
            let post_drop = coord.current().await;
            let t2_bytes: u64 = post_drop.l0_ssts.iter().chain(post_drop.levels.iter().flatten())
                .map(|s| s.tenant_bytes.get(&2).copied().unwrap_or(0)).sum();
            assert_eq!(t2_bytes, 0, "dropped tenant 2 bytes must be physically purged from L2+");

            // 6) Run forced GC (`force_l1_gc = true`) across multi-SST levels:
            //    ALL tombstones of `t1_dead` must be reclaimed across every SSTable, leaving only `t1_live.len() + 1` entries total!
            compact_l0_to_l1_opts(&store, &cache, &coord, 50, &cfg, true).await.unwrap();
            let post_gc = coord.current().await;
            let total_entries: u64 = post_gc.l0_ssts.iter().chain(post_gc.levels.iter().flatten()).map(|s| s.entry_count).sum();
            assert_eq!(total_entries, (t1_live.len() + 1) as u64, "all tombstones across multi-SST levels must be bottommost-reclaimed");

            // 7) Drop Tenant 3 AFTER its SSTable already sits at bottommost L4 (`levels[3]`), with NO subsequent memtable flush:
            //    compaction MUST still physically purge Tenant 3 from bottommost L4!
            coord.update(|m| { m.dropped_tenants.insert(3, 60); }).await.unwrap();
            compact_l0_to_l1_opts(&store, &cache, &coord, 70, &cfg, false).await.unwrap();
            let post_l4 = coord.current().await;
            let t3_bytes: u64 = post_l4.l0_ssts.iter().chain(post_l4.levels.iter().flatten())
                .map(|s| s.tenant_bytes.get(&3).copied().unwrap_or(0)).sum();
            assert_eq!(t3_bytes, 0, "dropped tenant 3 bytes must be physically purged even from bottommost L4");
        });
    }

    // Bug fixes: MemTable::count_visible_sorted_slices duplicate-key tombstone resurrection (both <8 and >=8),
    // CompactionIoLimiter GCRA rate bound & immediate cancel, fenced coordinator run_gc guard, and dropped_tenants preservation!
    #[test]
    fn prop_memtable_sorted_count_tombstone_gcra_and_fenced_gc(
        entries in prop::collection::vec((1u8..=16, 1u64..=8, prop::option::of(any::<u8>())), 4..32),
        mut query_keys in prop::collection::vec(1u8..=18, 1..24),
        read_ts in 1u64..=8,
    ) {
        use simpledb_storage::compaction::{CompactionIoLimiter, run_gc};
        use simpledb_storage::manifest::{ManifestCoordinator, RetiredObject};
        use simpledb_storage::memtable::{EntryValue, MemTable};
        use simpledb_storage::store::ObjectStoreClient;
        use std::sync::atomic::{AtomicBool, Ordering};

        // 1. count_visible_sorted_slices with duplicate keys & tombstones matches get_visible oracle!
        let mem = MemTable::new();
        for (k, ts, val) in &entries {
            let uk = encode_row_key(1, 1, &[Datum::Int64(*k as i64)]);
            let ev = match val { Some(v) => EntryValue::Put(Bytes::from(vec![*v])), None => EntryValue::Delete };
            mem.insert(&uk, *ts, ev, *ts);
        }
        query_keys.sort();
        let encoded_keys: Vec<Bytes> = query_keys.iter().map(|&k| encode_row_key(1, 1, &[Datum::Int64(k as i64)])).collect();
        let slices: Vec<&[u8]> = encoded_keys.iter().map(|b| b.as_ref()).collect();
        let got = mem.count_visible_sorted_slices(&slices, read_ts, |_, _| false);
        let expected: u64 = encoded_keys.iter().filter(|k| matches!(mem.get_visible(k, read_ts), Some((_, EntryValue::Put(_))))).count() as u64;
        prop_assert_eq!(got, expected, "count_visible_sorted_slices must match get_visible oracle even with duplicates & tombstones");

        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            // 2. CompactionIoLimiter cancels immediately when cancel() is true
            let lim = CompactionIoLimiter::new(100); // tiny rate: 100 B/s
            let cancelled = AtomicBool::new(true);
            let t0 = Instant::now();
            lim.throttle(10_000, &|| cancelled.load(Ordering::Relaxed)).await;
            assert!(t0.elapsed() < Duration::from_millis(50), "cancelled GCRA limiter must not sleep");

            // 3. Fenced ManifestCoordinator MUST fail run_gc BEFORE deleting retired objects!
            let store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
            let retired_path = "sst/retired_check.sst".to_string();
            store.put(&retired_path, Bytes::from_static(b"keep-me")).await.unwrap();
            let coord = ManifestCoordinator::open_and_fence(store.clone(), Arc::new(AtomicBool::new(false))).await.unwrap();
            coord.update(|m| { m.retired_objects.push(RetiredObject { path: retired_path.clone(), retired_at_unix_secs: 0 }); }).await.unwrap();
            coord.mark_fenced();
            assert!(run_gc(&store, &coord, 0).await.is_err());
            assert!(store.get(&retired_path).await.unwrap().is_some(), "fenced run_gc must NOT delete retired object!");

            // 4. PrimaryStorage::drop_tenant persists dropped_tenants even across flush + compaction!
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, memtable_size_bytes: 256, ..StorageConfig::default() };
            let p = PrimaryStorage::open(cfg).await.unwrap();
            let rk = encode_row_key(9, 1, &[Datum::Int64(1)]);
            p.commit_batch(9, vec![WriteOp::Put { key: rk.clone(), value: Bytes::from_static(b"v") }], Durability::Sync).await.unwrap();
            p.drop_tenant(9).await.unwrap();
            p.flush_memtable().await.unwrap();
            assert_eq!(p.get_raw(&rk, p.visible_lsn()).await.unwrap(), None);
            p.graceful_shutdown().await.unwrap();
        });
    }
}
