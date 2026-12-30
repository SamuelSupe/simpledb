use std::time::Duration;
use bytes::Bytes;
use simpledb_common::codec::encode_row_key;
use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
use simpledb_common::{Datum, DbError, DbResult, Durability, Lsn, TenantId};
use simpledb_storage::bloom::BloomFilter;
use simpledb_storage::{PrimaryStorage, ReplicaStorage, StorageEngine, TenantScopedStorage, WriteOp};
fn test_cfg(dir: &std::path::Path) -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: dir.to_string_lossy().into() }, group_commit_interval_ms: 2,
        memtable_size_bytes: 64 * 1024, gc_grace_period_secs: 0, replica_poll_interval_ms: 20,..StorageConfig::default()
    }
}
async fn put_one(p: &PrimaryStorage, tid: TenantId, key: Bytes, val: &'static [u8]) -> DbResult<Lsn> {
    p.commit_batch(tid, vec![WriteOp::Put { key, value: Bytes::from_static(val) }], Durability::Sync).await
}

#[test]
fn bloom_zero_false_negatives_and_low_fpr() {
    let owned: Vec<String> = (0..10_000).map(|i| format!("tenant1:row:{i:08}")).collect(); let refs: Vec<&[u8]> = owned.iter().map(|s| s.as_bytes()).collect();
    let decoded = BloomFilter::decode(BloomFilter::build(&refs, 10).encode()).unwrap(); for s in &owned { assert!(decoded.may_contain(s.as_bytes())); }
    let fps = (10_000..20_000).filter(|i| decoded.may_contain(format!("tenant1:row:{i:08}").as_bytes())).count();
    assert!(fps < 250, "unexpectedly high bloom FPR: {fps}/10000");
}

#[tokio::test]
async fn crash_recovery_zero_data_loss_from_wal() {
    let tmp = tempfile::tempdir().unwrap(); let (k1, k2) = (encode_row_key(1, 1, &[Datum::Int64(101)]), encode_row_key(1, 1, &[Datum::Int64(102)])); {
        let p1 = PrimaryStorage::open(test_cfg(tmp.path())).await.unwrap(); let l1 = put_one(&p1, 1, k1.clone(), b"alice").await.unwrap();
        assert!(put_one(&p1, 1, k2.clone(), b"bob").await.unwrap() > l1);
    }
    let p2 = PrimaryStorage::open(test_cfg(tmp.path())).await.unwrap(); let lsn = p2.visible_lsn();
    assert_eq!((p2.get_raw(&k1, lsn).await.unwrap(), p2.get_raw(&k2, lsn).await.unwrap()), (Some(Bytes::from_static(b"alice")), Some(Bytes::from_static(b"bob"))));
    assert!(p2.writer_epoch() >= 2);
}

#[tokio::test]
async fn dual_fencing_blocks_zombie_primary() {
    let tmp = tempfile::tempdir().unwrap(); let cfg = test_cfg(tmp.path());
    let (p1, k1) = (PrimaryStorage::open(cfg.clone()).await.unwrap(), encode_row_key(1, 1, &[Datum::Int64(1)])); put_one(&p1, 1, k1.clone(), b"v1").await.unwrap();
    let p2 = PrimaryStorage::open(cfg).await.unwrap();
    assert!(p2.writer_epoch() > p1.writer_epoch() && matches!(put_one(&p1, 1, k1.clone(), b"zombie").await, Err(DbError::WriterFenced)) && p1.is_fenced());
    let lsn = put_one(&p2, 1, k1.clone(), b"v2").await.unwrap(); assert_eq!(p2.get_raw(&k1, lsn).await.unwrap(), Some(Bytes::from_static(b"v2")));
}

#[tokio::test]
async fn flush_compaction_mvcc_gc_and_tenant_drop() {
    let tmp = tempfile::tempdir().unwrap(); let p = PrimaryStorage::open(test_cfg(tmp.path())).await.unwrap();
    let (t1_k, t2_k) = (encode_row_key(1, 1, &[Datum::Int64(1)]), encode_row_key(2, 1, &[Datum::Int64(1)]));
    let l1 = put_one(&p, 1, t1_k.clone(), b"old").await.unwrap(); p.pin_snapshot("backup_v1".into(), l1).await.unwrap();
    p.flush_memtable().await.unwrap(); let (l2, l3) = (put_one(&p, 1, t1_k.clone(), b"new").await.unwrap(), put_one(&p, 2, t2_k.clone(), b"t2").await.unwrap());
    p.flush_memtable().await.unwrap(); p.drop_tenant(2).await.unwrap(); let cur = p.visible_lsn(); p.compact_now(cur).await.unwrap();
    // P1-14 / INV-NEW-03: historical snapshot at `l3 < drop_lsn` still sees tenant 2; `cur >= drop_lsn` sees None!
    assert_eq!(
        (p.get_raw(&t1_k, l1).await.unwrap(), p.get_raw(&t1_k, l2).await.unwrap(), p.get_raw(&t2_k, l3).await.unwrap(), p.get_raw(&t2_k, cur).await.unwrap()),
        (Some(Bytes::from_static(b"old")), Some(Bytes::from_static(b"new")), Some(Bytes::from_static(b"t2")), None),
    ); assert!(TenantScopedStorage::new(p, 1).get(&t2_k, cur).await.is_err());
}

#[tokio::test]
async fn missing_mvcc_data_fails_point_scan_and_history_reads() -> DbResult<()> {
    use simpledb_common::codec::{encode_mvcc_data_key, encode_mvcc_row_logical_key, encode_mvcc_write_table_prefix, prefix_end};
    use simpledb_storage::percolator::MVCC_INLINE_VALUE_THRESHOLD;
    use simpledb_storage::{MutationKind, PercolatorMutation, PercolatorStorage};
    let tmp = tempfile::tempdir().unwrap(); let store = PrimaryStorage::open(test_cfg(tmp.path())).await?;
    let mvcc = PercolatorStorage::new(store.clone()); let (tid, table, start) = (1, 2, 10);
    let first = encode_mvcc_row_logical_key(b"a"); let broken = encode_mvcc_row_logical_key(b"b");
    let value = Bytes::from(vec![7; MVCC_INLINE_VALUE_THRESHOLD + 1]); let puts = [&first, &broken]
        .into_iter().map(|key| PercolatorMutation { logical_key: key.clone(), kind: MutationKind::Put(value.clone()) }).collect();
    let commit = mvcc.commit_1pc(tid, table, start, puts).await?; let read = commit + 1;
    assert_eq!(mvcc.mvcc_get_versioned(tid, table, &broken, read).await?, Some((commit, value.clone())));
    // Leave the committed write intact and remove only its external payload.
    let key = encode_mvcc_data_key(tid, table, &broken, start); store.commit_batch(tid, vec![WriteOp::Delete { key }], Durability::Sync).await?;
    store.set_global_gc_safepoint(commit); assert!(matches!(mvcc.mvcc_get_versioned(tid, table, &broken, read).await, Err(DbError::Corruption(_))));
    assert!(matches!(mvcc.row_history_page(tid, table, read, read + 1, None).await, Err(DbError::Corruption(_))));
    let lo = encode_mvcc_write_table_prefix(tid, table); let hi = prefix_end(&lo).unwrap(); let mut seen = Vec::new(); let scan = mvcc
        .mvcc_visit_puts(tid, table, &lo, &hi, read, |k, v| { seen.push((Bytes::copy_from_slice(k), v.clone())); Ok(true) }).await;
    assert!(matches!(scan, Err(DbError::Corruption(_)))); assert_eq!(seen, [(first.clone(), value.clone())]);
    // A LIMIT that stops on the first row never consumes the broken reference.
    mvcc.mvcc_visit_puts(tid, table, &lo, &hi, read, |_, _| Ok(false)).await?;
    // Advance GC during delivery, before the missing reference is consumed.
    let scan = mvcc.mvcc_visit_puts(tid, table, &lo, &hi, read, |_, _| { store.set_global_gc_safepoint(read); Ok(true) }).await;
    assert!(matches!(scan, Err(DbError::TransactionAborted(_))));
    assert!(matches!(mvcc.mvcc_get(tid, table, &broken, read).await, Err(DbError::TransactionAborted(_))));
    assert!(matches!(mvcc.row_history(tid, table, read, read + 1, usize::MAX).await, Err(DbError::TransactionAborted(_))));
    let delete = PercolatorMutation { logical_key: broken.clone(), kind: MutationKind::Delete };
    let deleted = mvcc.commit_1pc(tid, table, read + 2, vec![delete]).await?; assert_eq!(mvcc.mvcc_get(tid, table, &broken, deleted).await?, None);
    let rows = mvcc.row_history(tid, table, deleted, deleted, usize::MAX).await?; assert_eq!(rows.len(), 2);
    assert_eq!((&rows[1].key, &rows[1].value), (&broken, &None)); let mut visible = Vec::new();
    mvcc.mvcc_visit_puts(tid, table, &lo, &hi, deleted, |k, _| { visible.push(Bytes::copy_from_slice(k)); Ok(true) }).await?; assert_eq!(visible, [first]); Ok(())
}

#[tokio::test]
async fn point_snapshots_across_overlapping_files_and_split_versions() {
    let tmp = tempfile::tempdir().unwrap(); let mut cfg = test_cfg(tmp.path()); cfg.sst_block_size_bytes = 4096; cfg.sst_small_whole_read_bytes = 0;
    let db = PrimaryStorage::open(cfg.clone()).await.unwrap(); let keys: Vec<_> = (1..=42).map(|id| encode_row_key(1, 1, &[Datum::Int64(id)])).collect();
    let old = db.commit_batch(1, keys.iter().map(|key| WriteOp::Put { key: key.clone(), value: Bytes::from_static(b"old") }).collect(), Durability::Sync)
        .await.unwrap();
    db.pin_snapshot("before".into(), old).await.unwrap(); db.flush_memtable().await.unwrap();
    // Two versions of the first key fall in different blocks. The second
    // key falls within both file ranges but only exists in the older file.
    let large = Bytes::from(vec![7; 4096]);
    let mut changes = vec![WriteOp::Put { key: keys[0].clone(), value: large.clone() }, WriteOp::Delete { key: keys[2].clone() }];
    changes.extend(keys[3..].iter().enumerate().map(|(id, key)| WriteOp::Put { key: key.clone(), value: Bytes::from(vec![id as u8]) }));
    let mid = db.commit_batch(1, changes, Durability::Sync).await.unwrap();
    let mut changes = vec![WriteOp::Put { key: keys[0].clone(), value: Bytes::from(vec![8; 4096]) }];
    changes.extend(keys[3..].iter().step_by(3).map(|key| WriteOp::Delete { key: key.clone() }));
    let new = db.commit_batch(1, changes, Durability::Sync).await.unwrap(); db.flush_memtable().await.unwrap(); let check = async |p: &PrimaryStorage| {
        assert_eq!(p.get_raw(&keys[0], mid).await.unwrap(), Some(large.clone()));
        assert_eq!(p.get_raw(&keys[0], new).await.unwrap(), Some(Bytes::from(vec![8; 4096])));
        assert_eq!(p.get_raw(&keys[1], new).await.unwrap().as_deref(), Some(b"old".as_slice()));
        assert_eq!(p.get_raw(&keys[2], old).await.unwrap().as_deref(), Some(b"old".as_slice())); assert_eq!(p.get_raw(&keys[2], new).await.unwrap(), None);
        // Alternate snapshots on a warm block. Every third key is shadowed
        // by a tombstone in that same block. Other keys have distinct values.
        for (i, key) in keys[3..].iter().enumerate() {
            let value = Bytes::from(vec![i as u8]); for ts in [new, mid, old, new] {
                let expected = if ts == old { Some(Bytes::from_static(b"old")) } else if ts == new && i % 3 == 0 { None } else { Some(value.clone()) };
                assert_eq!(p.get_raw(key, ts).await.unwrap(), expected);
            }
        }
    }; check(&db).await; db.graceful_shutdown().await.unwrap(); let reopened = PrimaryStorage::open(cfg).await.unwrap();
    check(&reopened).await; reopened.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn replica_hybrid_push_and_opendal_pull_sync() {
    let tmp = tempfile::tempdir().unwrap(); let cfg = test_cfg(tmp.path());
    let (primary, replica) = (PrimaryStorage::open(cfg.clone()).await.unwrap(), ReplicaStorage::open(cfg).await.unwrap());
    let (mut rx, k, k2) = (primary.subscribe_replication(), encode_row_key(1, 1, &[Datum::Int64(42)]), encode_row_key(1, 1, &[Datum::Int64(43)]));
    let lsn = put_one(&primary, 1, k.clone(), b"fast-push").await.unwrap();
    assert_eq!(replica.apply_pushed_wal(rx.recv().await.unwrap().inline_wal_bytes.unwrap()).await.unwrap(), lsn);
    assert_eq!(replica.get_raw(&k, lsn).await.unwrap(), Some(Bytes::from_static(b"fast-push"))); let lsn2 = put_one(&primary, 1, k2.clone(), b"pull-fallback")
        .await.unwrap();
    let synced = replica.wait_for_lsn(lsn2, Duration::from_secs(2)).await.unwrap();
    assert!(synced >= lsn2 && replica.get_raw(&k2, synced).await.unwrap() == Some(Bytes::from_static(b"pull-fallback")));
}

#[tokio::test]
async fn tenant_storage_bytes_survives_flush_compact_and_cold_restart() {
    let tmp = tempfile::tempdir().unwrap(); let cfg = test_cfg(tmp.path());
    let (k1, k2, k3) = (encode_row_key(1, 1, &[Datum::Int64(1)]), encode_row_key(1, 1, &[Datum::Int64(2)]), encode_row_key(2, 1, &[Datum::Int64(1)]));
    let (expected_t1, expected_t2) = ((k1.len() + 100 + k2.len() + 200) as u64, (k3.len() + 150) as u64); {
        let p1 = PrimaryStorage::open(cfg.clone()).await.unwrap();
        p1.commit_batch(1, vec![WriteOp::Put { key: k1.clone(), value: Bytes::from(vec![b'a'; 100]) }], Durability::Sync).await
        .unwrap(); p1.flush_memtable().await.unwrap();
        p1.commit_batch(1, vec![WriteOp::Put { key: k2.clone(), value: Bytes::from(vec![b'b'; 200]) }], Durability::Sync).await
        .unwrap(); p1.commit_batch(2, vec![WriteOp::Put { key: k3.clone(), value: Bytes::from(vec![b'c'; 150]) }], Durability::Sync).await.unwrap();
        assert_eq!((p1.tenant_storage_bytes(1), p1.tenant_storage_bytes(2)), (expected_t1, expected_t2)); p1.compact_now(p1.visible_lsn()).await.unwrap();
        assert_eq!((p1.tenant_storage_bytes(1), p1.tenant_storage_bytes(2)), (expected_t1, expected_t2));
    }
    let p2 = PrimaryStorage::open(cfg.clone()).await.unwrap(); assert_eq!((p2.tenant_storage_bytes(1), p2.tenant_storage_bytes(2)), (expected_t1, expected_t2));
    let rep = ReplicaStorage::open(cfg).await.unwrap(); assert_eq!((rep.tenant_storage_bytes(1), rep.tenant_storage_bytes(2)), (expected_t1, expected_t2));
    p2.drop_tenant(2).await.unwrap(); assert_eq!((p2.tenant_storage_bytes(2), p2.tenant_storage_bytes(1)), (0, expected_t1));
}

#[tokio::test]
async fn audit_round3_wait_lsn_fencing_replica_cow_and_lease_toctou_regressions() {
    use simpledb_common::DbError;
    use simpledb_storage::{LeaseCoordinator, ObjectStoreClient};
    let tmp = tempfile::tempdir().unwrap(); let store_cfg = ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() };
    let cfg = StorageConfig { object_store: store_cfg.clone(), group_commit_interval_ms: 2,..StorageConfig::default() };
    let p = PrimaryStorage::open(cfg.clone()).await.unwrap(); let lsn1 = p
        .commit_batch(1, vec![WriteOp::Put { key: encode_row_key(1, 1, &[Datum::Int64(1)]), value: Bytes::from_static(b"v1") }], Durability::Sync).await.unwrap();
    // BUG-S4: PrimaryStorage::wait_for_lsn MUST reject future LSN > visible_lsn and reject fenced primaries!
    assert_eq!(p.wait_for_lsn(lsn1, std::time::Duration::from_millis(50)).await.unwrap(), lsn1);
    assert!(matches!(p.wait_for_lsn(lsn1 + 100, std::time::Duration::from_millis(50)).await, Err(DbError::ReplicaStale {.. })));
    // BUG-S6: flush_memtable drains Async WALs before flushing
    let lsn_a = p.commit_batch(1, vec![WriteOp::Put { key: encode_row_key(1, 1, &[Datum::Int64(2)]), value: Bytes::from_static(b"v2") }], Durability::Async)
        .await.unwrap();
    p.flush_memtable().await.unwrap();
    // BUG-S3: Replica pull_newer_manifest uses copy-on-write MemTable (never mutates shared MemTable in-place)
    let rep = ReplicaStorage::open(cfg.clone()).await.unwrap();
    assert_eq!(rep.get_raw(&encode_row_key(1, 1, &[Datum::Int64(2)]), lsn_a).await.unwrap(), Some(Bytes::from_static(b"v2"))); let lsn3 = p
        .commit_batch(1, vec![WriteOp::Put { key: encode_row_key(1, 1, &[Datum::Int64(3)]), value: Bytes::from_static(b"v3") }], Durability::Sync).await.unwrap();
    rep.sync_once().await.unwrap(); p.flush_memtable().await.unwrap();
    rep.sync_once().await.unwrap(); assert_eq!(rep.get_raw(&encode_row_key(1, 1, &[Datum::Int64(3)]), lsn3).await.unwrap(), Some(Bytes::from_static(b"v3")));
    p.mark_fenced(); assert!(matches!(p.wait_for_lsn(lsn1, std::time::Duration::from_millis(50)).await, Err(DbError::WriterFenced)));
    // BUG-S7: ObjectStore LeaseCoordinator per-term lease file prevents stale-term overwrite from blackholing read_published_lease!
    let ltmp = tempfile::tempdir().unwrap();
    let lc = LeaseCoordinator::new(ObjectStoreClient::new(&ObjectStoreConfig::LocalFs { root: ltmp.path().to_string_lossy().into() }).unwrap()); let rec1 = lc
        .try_claim_next_term("n1".into(), "http://127.0.0.1:8081".into(), 1, 1500).await.unwrap().unwrap();
    let rec2 = lc.try_claim_next_term("n2".into(), "http://127.0.0.1:8082".into(), 2, 1500).await.unwrap().unwrap();
    // Simulate a paused term-1 leader overwriting the legacy `leader/lease.json`
    let raw_store = ObjectStoreClient::new(&ObjectStoreConfig::LocalFs { root: ltmp.path().to_string_lossy().into() }).unwrap();
    raw_store.put("leader/lease.json", simpledb_common::enc_json(&rec1).unwrap()).await.unwrap();
    // read_published_lease MUST still return term 2 from `leader/lease_term_00000000000000000002.json`!
    let pub_l = lc.read_published_lease().await.unwrap().expect("must NOT blackhole term 2!");
    assert_eq!(pub_l.term, rec2.term); assert_eq!(pub_l.advertise_url, "http://127.0.0.1:8082");
}

#[tokio::test]
async fn audit_round4_atomic_localfs_drop_wal_sstable_corrupt_and_gc_clamp_regressions() {
    // R4-S3: LocalFs atomic put & put_if_not_exists never expose 0-byte torn files or temp files in list_prefix
    let dir = tempfile::tempdir().unwrap();
    let store = simpledb_storage::ObjectStoreClient::new(&ObjectStoreConfig::LocalFs { root: dir.path().to_string_lossy().into() }).unwrap();
    let payload_a = Bytes::from(vec![b'A'; 4096]); let payload_b = Bytes::from(vec![b'B'; 4096]); store.put_if_not_exists("atomic/obj1", payload_a.clone())
        .await.unwrap();
    assert!(matches!(store.put_if_not_exists("atomic/obj1", payload_b.clone()).await, Err(simpledb_storage::store::ConditionalPutError::AlreadyExists)));
    assert_eq!(store.get("atomic/obj1").await.unwrap(), Some(payload_a.clone()));
    // Concurrent overwrites via atomic rename must NEVER be observed as 0-byte or partial
    let s_w = store.clone(); let pb = payload_b.clone(); let writer = tokio::spawn(async move {
        for i in 0..40 { s_w.put("atomic/obj1", if i % 2 == 0 { pb.clone() } else { Bytes::from(vec![b'A'; 4096]) }).await.unwrap(); }
    }); for _ in 0..40 {
        let got = store.get("atomic/obj1").await.unwrap().unwrap(); assert_eq!(got.len(), 4096, "LocalFs atomic put must never expose partial/0-byte file");
        assert!(got.iter().all(|&b| b == got[0]));
    }
    writer.await.unwrap(); let listed = store.list_prefix("atomic/").await.unwrap();
    assert_eq!(listed, vec!["atomic/obj1".to_string()], "temp files must never leak into list_prefix");
    // R4-S4 + R4-S5: Replica applying drop_tenant WAL directly (even BEFORE pulling manifest!) MUST NOT resurrect dropped tenant data
    let sdir = tempfile::tempdir().unwrap(); let cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: sdir.path().to_string_lossy().into() }, group_commit_interval_ms: 2,..Default::default()
    }; let p = PrimaryStorage::open(cfg.clone()).await.unwrap(); let k1 = encode_row_key(2, 1, &[Datum::Int64(1)]); let lsn1 = p
        .commit_batch(2, vec![WriteOp::Put { key: k1.clone(), value: Bytes::from_static(b"secret") }], Durability::Sync).await.unwrap();
    let rep = ReplicaStorage::open(cfg.clone()).await.unwrap(); assert_eq!(rep.get_raw(&k1, lsn1).await.unwrap(), Some(Bytes::from_static(b"secret")));
    let mut sub = p.subscribe_replication(); p.drop_tenant(2).await.unwrap(); let drop_lsn = p.visible_lsn();
    // Apply ONLY the pushed drop WAL directly (without pulling manifest!)
    let mut applied_drop_wal = false;
    while let Ok(ev) = sub.try_recv() { if let Some(raw) = ev.inline_wal_bytes { rep.apply_pushed_wal(raw).await.unwrap(); applied_drop_wal = true; } }
    assert!(applied_drop_wal); assert_eq!(rep.wait_for_lsn(drop_lsn, std::time::Duration::from_millis(50)).await.unwrap(), drop_lsn);
    assert_eq!(rep.get_raw(&k1, drop_lsn).await.unwrap(), None, "R4-S4: dropped tenant data must NEVER be resurrected on Replica!");
    // R4-S10: compact_now(u64::MAX) clamps min_retained_gc_ts to visible_lsn (never u64::MAX!)
    let lsn_live = p.commit_batch(1, vec![WriteOp::Put { key: encode_row_key(1, 1, &[Datum::Int64(9)]), value: Bytes::from_static(b"v9") }], Durability::Sync)
        .await.unwrap();
    p.compact_now(u64::MAX).await.unwrap();
    assert!(p.min_retained_gc_ts() <= lsn_live, "R4-S10: compact_now(u64::MAX) must clamp min_retained_gc_ts <= visible_lsn, got {}", p.min_retained_gc_ts());
    p.graceful_shutdown().await.unwrap();
    // R4-S9: decode_data_block rejects u32::MAX entry count without OOM and rejects invalid block kind
    let make_raw_block = |plain: &[u8]| -> Vec<u8> {
        let mut framed = vec![simpledb_storage::sstable::block::CODEC_LZ4];
        framed.extend_from_slice(&lz4_flex::compress_prepend_size(plain));
        let crc = crc32fast::hash(&framed);
        framed.extend_from_slice(&crc.to_le_bytes());
        framed
    };
    let mut oom_plain = vec![simpledb_storage::sstable::block::BLOCK_KIND_KV];
    oom_plain.extend_from_slice(&u32::MAX.to_le_bytes()); // count = u32::MAX
    oom_plain.extend_from_slice(&16u16.to_le_bytes()); // restart_interval
    oom_plain.extend_from_slice(&1u32.to_le_bytes()); // restart_count
    assert!(matches!(simpledb_storage::sstable::decode_data_block(&make_raw_block(&oom_plain)), Err(DbError::Corruption(_))));
    let mut bad_kind_plain = vec![99u8]; // invalid SST v4 block kind
    bad_kind_plain.extend_from_slice(&1u32.to_le_bytes());
    assert!(matches!(simpledb_storage::sstable::decode_data_block(&make_raw_block(&bad_kind_plain)), Err(DbError::Corruption(_))));
}

#[tokio::test]
async fn fenced_primary_rejects_reads_and_compaction_physically_reclaims_expired_idem_keys() {
    use simpledb_common::codec::{encode_idem_key, encode_idem_value};
    let tmp = tempfile::tempdir().unwrap(); let p = PrimaryStorage::open(test_cfg(tmp.path())).await.unwrap(); let k_expired = encode_idem_key(1, "req-expired");
    let v_expired = encode_idem_value(1, b"expired-payload"); // expires_at = 1ms (already expired)
    let k_live = encode_idem_key(1, "req-live"); let v_live = encode_idem_value(u64::MAX, b"live-payload");
    let k_row = encode_row_key(1, 1, &[Datum::Int64(42)]); let v_row = Bytes::from_static(b"row-payload"); p.commit_batch(
        1, vec![
            WriteOp::Put { key: k_expired.clone(), value: v_expired.clone() }, WriteOp::Put { key: k_live.clone(), value: v_live.clone() },
            WriteOp::Put { key: k_row.clone(), value: v_row.clone() },
        ], Durability::Sync,
    ).await.unwrap(); let expected_data_bytes = (k_row.len() + v_row.len()) as u64; assert_eq!(p.tenant_storage_bytes(1), expected_data_bytes);
    let store = simpledb_storage::ObjectStoreClient::new(&ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }).unwrap();
    let meta = simpledb_storage::coord::object_store::ObjectStoreMetadataBackend::new(store);
    use simpledb_storage::coord::MetadataCommitBackend;
    // Flush to L0 (3 physical entries) and compact into bottommost L1:
    // expired idem/ entry must be physically purged (L1 entry_count == 2, zero tombstones)!
    p.flush_memtable().await.unwrap(); let m_flushed = meta.load_latest_manifest().await.unwrap().unwrap();
    assert_eq!(m_flushed.l0_ssts.iter().map(|s| s.entry_count).sum::<u64>(), 3); let cur = p.visible_lsn(); p.compact_now(cur).await.unwrap();
    let m_compacted = meta.load_latest_manifest().await.unwrap().unwrap(); assert!(m_compacted.l0_ssts.is_empty()); assert_eq!(
        m_compacted.levels[0].iter().map(|s| s.entry_count).sum::<u64>(),
        2, "expired idem/ entry must be physically dropped from bottommost L1 SSTable without writing a tombstone"
    ); assert_eq!(p.get_raw(&k_expired, cur).await.unwrap(), None, "expired idem/ key must be physically reclaimed by L1 compaction");
    assert_eq!(p.get_raw(&k_live, cur).await.unwrap(), Some(v_live)); assert_eq!(p.get_raw(&k_row, cur).await.unwrap(), Some(v_row));
    assert_eq!(p.tenant_storage_bytes(1), expected_data_bytes);
    // Once fenced, PrimaryStorage must reject all point/range/change reads with WriterFenced
    p.mark_fenced(); assert!(matches!(p.get_raw(&k_row, cur).await, Err(DbError::WriterFenced)));
    assert!(matches!(p.get_raw_with_ts(&k_row, cur).await, Err(DbError::WriterFenced)));
    assert!(matches!(p.get_latest_commit_ts(&k_row, cur).await, Err(DbError::WriterFenced)));
    assert!(matches!(p.scan_raw(&k_row, b"\xff", cur).await, Err(DbError::WriterFenced)));
    assert!(matches!(p.scan_raw_limit(&k_row, b"\xff", cur, 10).await, Err(DbError::WriterFenced)));
    assert!(matches!(p.scan_changes_since(&k_row, b"\xff", 0, cur).await, Err(DbError::WriterFenced)));
}

#[tokio::test]
async fn streaming_kway_merge_limit_early_stop_l2_sharded_cache_and_tenant_catalog_isolation() {
    use simpledb_common::codec::encode_table_key;
    let data_dir = tempfile::tempdir().unwrap(); let l2_dir = tempfile::tempdir().unwrap();
    // Create a stale `.tmp` file in L2 cache dir to verify startup cleanup
    std::fs::write(l2_dir.path().join(".orphan_123.tmp"), b"stale").unwrap(); let cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: data_dir.path().to_string_lossy().into() }, group_commit_interval_ms: 2, sst_block_size_bytes: 4096,
        sst_small_whole_read_bytes: 0, // Force lazy per-block Range-Get reads!
        block_cache_bytes: 1024 * 1024, local_disk_cache_dir: Some(l2_dir.path().to_string_lossy().into()),..StorageConfig::default()
    }; let p = PrimaryStorage::open(cfg.clone()).await.unwrap();
    assert!(!l2_dir.path().join(".orphan_123.tmp").exists(), "TieredCache startup must clean stale .tmp files");
    // 1. Per-tenant catalog epoch/LSN isolation: tenant 1 DDL key does NOT bump tenant 2!
    let t2_meta_before = p.tenant_catalog_meta(2); let t1_meta_before = p.tenant_catalog_meta(1);
    p.commit_batch(1, vec![WriteOp::Put { key: encode_table_key(1, 1, "orders"), value: Bytes::from_static(b"{}") }], Durability::Sync).await
    .unwrap(); assert!(p.tenant_catalog_meta(1).0 > t1_meta_before.0);
    assert_eq!(p.tenant_catalog_meta(2), t2_meta_before, "tenant 1 catalog mutation must never invalidate tenant 2 catalog meta");
    // 2. Write two multi-block L0 SSTables (~16 blocks each) + active MemTable entries
    let pad_a = vec![b'A'; 180]; let pad_b = vec![b'B'; 180];
    let ops_sst1: Vec<WriteOp> = (0..350i64).map(|i| WriteOp::Put { key: encode_row_key(1, 10, &[Datum::Int64(i * 2)]), value: Bytes::from(pad_a.clone()) })
        .collect();
    let earlier = p.commit_batch(1, ops_sst1, Durability::Sync).await.unwrap(); p.flush_memtable().await.unwrap();
    let deleted = encode_row_key(1, 10, &[Datum::Int64(600)]); let mut ops_sst2: Vec<WriteOp> = (0..350i64)
        .map(|i| WriteOp::Put { key: encode_row_key(1, 10, &[Datum::Int64(i * 2 + 1)]), value: Bytes::from(pad_b.clone()) }).collect();
    ops_sst2.push(WriteOp::Delete { key: deleted.clone() }); let later = p.commit_batch(1, ops_sst2, Durability::Sync).await.unwrap();
    p.flush_memtable().await.unwrap();
    // Also mutate active MemTable (delete key 1, overwrite key 2, insert negative key -1) so K-Way Merge spans MemTable + 2 SSTs!
    p.commit_batch(
        1, vec![
            WriteOp::Put { key: encode_row_key(1, 10, &[Datum::Int64(-1)]), value: Bytes::from_static(b"mem-neg1") },
            WriteOp::Delete { key: encode_row_key(1, 10, &[Datum::Int64(1)]) },
            WriteOp::Put { key: encode_row_key(1, 10, &[Datum::Int64(2)]), value: Bytes::from_static(b"mem-override-2") },
        ], Durability::Sync,
    ).await.unwrap(); let start = encode_row_key(1, 10, &[Datum::Int64(-10)]); let end = encode_row_key(1, 10, &[Datum::Int64(10_000)]);
    // Open a cold Replica (empty L1 block cache, sst_small_whole_read_bytes=0) to measure exact block Range-Gets on LIMIT 4!
    let rep_cfg = StorageConfig { local_disk_cache_dir: None,..cfg.clone() }; let rep = ReplicaStorage::open(rep_cfg).await.unwrap();
    let range_ops_before = rep.metrics_snapshot().object_store.range_gets; let top4 = rep.scan_raw_limit(&start, &end, rep.visible_lsn(), 4).await.unwrap();
    let range_ops_delta = rep.metrics_snapshot().object_store.range_gets - range_ops_before;
    // Expected keys: -1 (mem), 0 (sst1), [1 deleted in mem!], 2 (mem-override-2), 3 (sst2)
    assert_eq!(top4.len(), 4); assert_eq!(top4[0], (encode_row_key(1, 10, &[Datum::Int64(-1)]), Bytes::from_static(b"mem-neg1")));
    assert_eq!(top4[1].0, encode_row_key(1, 10, &[Datum::Int64(0)]));
    assert_eq!(top4[2], (encode_row_key(1, 10, &[Datum::Int64(2)]), Bytes::from_static(b"mem-override-2")));
    assert_eq!(top4[3].0, encode_row_key(1, 10, &[Datum::Int64(3)]));
    // 2 footer tail Range-Gets + at most 1 first-block Range-Get per SST = <= 4 Range-Gets (vs >30 blocks if full SSTs were read!)
    assert!(range_ops_delta <= 6, "streaming K-Way Merge LIMIT 4 must stop after reading only the first block of each SST, but did {range_ops_delta} range gets");
    // Both footers are warm, but neither block near key 600 has been fetched.
    let before = rep.metrics_snapshot().object_store.range_gets; assert_eq!(rep.get_raw(&deleted, later).await.unwrap(), None);
    assert_eq!(rep.metrics_snapshot().object_store.range_gets - before, 1);
    assert_eq!(rep.get_raw(&deleted, earlier).await.unwrap().as_deref(), Some(pad_a.as_slice())); p.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn round3_multilevel_leveled_compaction_streaming_pitr_and_durable_lsn() {
    let src_dir = tempfile::tempdir().unwrap(); let dst_dir = tempfile::tempdir().unwrap();
    let src_store = ObjectStoreConfig::LocalFs { root: src_dir.path().to_string_lossy().into() };
    let dst_store = ObjectStoreConfig::LocalFs { root: dst_dir.path().to_string_lossy().into() }; let cfg = StorageConfig {
        object_store: src_store.clone(), group_commit_interval_ms: 2, memtable_size_bytes: 64 * 1024, sst_block_size_bytes: 4096,
        gc_grace_period_secs: 300,..StorageConfig::default()
    }; let p = PrimaryStorage::open(cfg.clone()).await.unwrap();
    // 1. Write 3 overlapping generations & flush to L0 -> compact L0->L1 -> force cascade L1->L2->L3!
    let batch1: Vec<WriteOp> = (1..=60i64)
        .map(|i| WriteOp::Put { key: encode_row_key(1, 20, &[Datum::Int64(i)]), value: Bytes::from(format!("v1-{i:04}-{}", "x".repeat(64))) }).collect();
    let l1 = p.commit_batch(1, batch1, Durability::Sync).await.unwrap(); assert_eq!(p.durable_lsn(), l1, "Sync commit must advance durable_lsn to visible_lsn");
    assert_eq!(p.metrics_snapshot().durable_lsn, l1); p.flush_memtable().await.unwrap(); p.compact_now(l1).await.unwrap();
    // Push L1 (levels[0]) down to L2 (levels[1]), then L2 (levels[1]) down to L3 (levels[2]) using a tiny budget!
    assert!(p.compact_level_with_budget(0, 1, l1).await.unwrap(), "L1 -> L2 compaction must run when over budget");
    assert!(p.compact_level_with_budget(1, 1, l1).await.unwrap(), "L2 -> L3 compaction must run when over budget");
    assert!(p.metrics_snapshot().l2_plus_sst_count > 0, "L2/L3 levels must contain compacted SSTables");
    // 2. Write a second generation & flush to L0 (overwriting even keys 2..=40 and deleting keys 51..=60)
    //    so MemTable + L0 + L3 are all populated simultaneously!
    let mut batch2 = Vec::new();
    for i in (2..=40i64).step_by(2) { batch2.push(WriteOp::Put { key: encode_row_key(1, 20, &[Datum::Int64(i)]), value: Bytes::from(format!("v2-{i:04}")) }); }
    for i in 51..=60i64 { batch2.push(WriteOp::Delete { key: encode_row_key(1, 20, &[Datum::Int64(i)]) }); }
    let _l2 = p.commit_batch(1, batch2, Durability::Sync).await.unwrap(); p.flush_memtable().await.unwrap();
    let m_multi = p.metrics_snapshot(); assert!(m_multi.l0_sst_count > 0 && m_multi.l2_plus_sst_count > 0, "both L0 and L2/L3 must be populated before PITR");
    // 3. Write an incremental WAL-only batch (key 10 -> v3-0010, key 61 -> v3-0061, delete key 5) and capture PITR target LSN
    let pitr_lsn = p.commit_batch(
            1, vec![
                WriteOp::Put { key: encode_row_key(1, 20, &[Datum::Int64(10)]), value: Bytes::from_static(b"v3-0010") },
                WriteOp::Put { key: encode_row_key(1, 20, &[Datum::Int64(61)]), value: Bytes::from_static(b"v3-0061") },
                WriteOp::Delete { key: encode_row_key(1, 20, &[Datum::Int64(5)]) },
            ], Durability::Sync,
        ).await.unwrap();
    // Verify reads & scans across MemTable + L0 + L3 simultaneously
    let start = encode_row_key(1, 20, &[Datum::Int64(0)]); let end = encode_row_key(1, 20, &[Datum::Int64(100)]);
    assert_eq!(p.get_raw(&encode_row_key(1, 20, &[Datum::Int64(10)]), pitr_lsn).await.unwrap(), Some(Bytes::from_static(b"v3-0010")));
    assert_eq!(p.get_raw(&encode_row_key(1, 20, &[Datum::Int64(5)]), pitr_lsn).await.unwrap(), None);
    assert_eq!(p.get_raw(&encode_row_key(1, 20, &[Datum::Int64(55)]), pitr_lsn).await.unwrap(), None);
    assert!(p.get_raw(&encode_row_key(1, 20, &[Datum::Int64(3)]), pitr_lsn).await.unwrap().unwrap().starts_with(b"v1-0003-"));
    let expected_at_pitr = p.scan_raw(&start, &end, pitr_lsn).await.unwrap();
    // 60 initial - 10 deleted (51..=60) - 1 deleted (5) + 1 added (61) = 50 keys
    assert_eq!(expected_at_pitr.len(), 50);
    // 4. Commit a post-PITR accidental wipe & compact (exercising full bottommost tombstone sweep!) so live DB diverges from pitr_lsn
    let wipe_ops: Vec<WriteOp> = (1..=30i64).map(|i| WriteOp::Delete { key: encode_row_key(1, 20, &[Datum::Int64(i)]) }).collect();
    let wipe_lsn = p.commit_batch(1, wipe_ops, Durability::Sync).await.unwrap(); p.flush_memtable().await.unwrap(); p.compact_now(wipe_lsn).await.unwrap();
    assert_eq!(p.scan_raw(&start, &end, wipe_lsn).await.unwrap().len(), 21); // 31..=50 (20) + 61 (1)
    p.graceful_shutdown().await.unwrap();
    // 5. Streaming O(1)-memory PITR restore across multi-level SSTables (L0 + L3) + incremental WAL!
    let report = simpledb_storage::restore_pitr(&src_store, &dst_store, simpledb_storage::PitrTarget::Lsn(pitr_lsn)).await
    .unwrap(); assert_eq!(report.resolved_target_lsn, pitr_lsn); assert_eq!(report.keys_restored, 50);
    let restored = PrimaryStorage::open(StorageConfig { object_store: dst_store,..cfg }).await.unwrap(); let actual = restored
        .scan_raw(&start, &end, restored.visible_lsn()).await.unwrap();
    assert_eq!(actual, expected_at_pitr, "streaming PITR restore must match multi-level snapshot byte-for-byte"); restored.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn round4_reverse_kway_merge_limit_early_stop_and_elr_pipelined_commit() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let tmp = tempfile::tempdir().unwrap(); let cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }, group_commit_interval_ms: 2,
        memtable_size_bytes: 512 * 1024, sst_block_size_bytes: 4096,
        sst_small_whole_read_bytes: 0, // Force per-block Range-Gets so we can verify O(LIMIT) reverse tail reads!
        block_cache_bytes: 1024 * 1024,..StorageConfig::default()
    }; let p = PrimaryStorage::open(cfg.clone()).await.unwrap(); let pad = vec![b'R'; 180];
    // 1. Build multi-block SST in L2 (even keys 0..700) + multi-block SST in L0 (odd keys 1..700)
    let even_ops: Vec<WriteOp> = (0..350i64).map(|i| WriteOp::Put { key: encode_row_key(1, 30, &[Datum::Int64(i * 2)]), value: Bytes::from(pad.clone()) }).collect();
    let l_even = p.commit_batch(1, even_ops, Durability::Sync).await.unwrap(); p.flush_memtable().await.unwrap();
    p.compact_now(l_even).await.unwrap(); assert!(p.compact_level_with_budget(0, 1, l_even).await.unwrap(), "push even SST to L2");
    let odd_ops: Vec<WriteOp> = (0..350i64).map(|i| WriteOp::Put { key: encode_row_key(1, 30, &[Datum::Int64(i * 2 + 1)]), value: Bytes::from(pad.clone()) })
        .collect();
    p.commit_batch(1, odd_ops, Durability::Sync).await.unwrap(); p.flush_memtable().await.unwrap();
    // Mutate active MemTable near the high tail: delete 698, overwrite 697, add 705
    p.commit_batch(
        1, vec![
            WriteOp::Put { key: encode_row_key(1, 30, &[Datum::Int64(705)]), value: Bytes::from_static(b"top-705") },
            WriteOp::Delete { key: encode_row_key(1, 30, &[Datum::Int64(698)]) },
            WriteOp::Put { key: encode_row_key(1, 30, &[Datum::Int64(697)]), value: Bytes::from_static(b"override-697") },
        ], Durability::Sync,
    ).await.unwrap(); let start = encode_row_key(1, 30, &[Datum::Int64(-10)]); let end = encode_row_key(1, 30, &[Datum::Int64(10_000)]);
    // Verify Primary reverse scan across MemTable + L0 + L2
    let top4_p = p.scan_raw_ordered(&start, &end, p.visible_lsn(), Some(4), true).await.unwrap();
    assert_eq!(top4_p.len(), 4); assert_eq!(top4_p[0], (encode_row_key(1, 30, &[Datum::Int64(705)]), Bytes::from_static(b"top-705")));
    assert_eq!(top4_p[1].0, encode_row_key(1, 30, &[Datum::Int64(699)]));
    assert_eq!(top4_p[2], (encode_row_key(1, 30, &[Datum::Int64(697)]), Bytes::from_static(b"override-697")));
    assert_eq!(top4_p[3].0, encode_row_key(1, 30, &[Datum::Int64(696)]));
    // Cold Replica reverse scan LIMIT 4 must read ONLY SST footers + 1 tail block per SST (<= 6 Range-Gets vs >30 blocks!)
    let rep = ReplicaStorage::open(cfg.clone()).await.unwrap(); let rg_before = rep.metrics_snapshot().object_store.range_gets;
    let top4_r = rep.scan_raw_ordered(&start, &end, rep.visible_lsn(), Some(4), true).await.unwrap();
    let rg_delta = rep.metrics_snapshot().object_store.range_gets - rg_before; assert_eq!(top4_r, top4_p);
    assert!(rg_delta <= 6, "reverse K-Way Merge LIMIT 4 must read only tail blocks, got {rg_delta} range_gets");
    // 2. Early Lock Release (`commit_batch_elr`) + Pipelined Group Commit concurrency
    let elr_fired = Arc::new(AtomicUsize::new(0)); let mut handles = Vec::new(); for i in 0..24i64 {
        let ps = p.clone(); let cnt = elr_fired.clone(); handles.push(tokio::spawn(async move {
            let cb = Box::new(move || { cnt.fetch_add(1, Ordering::AcqRel); }); ps.commit_batch_elr(
                1, vec![WriteOp::Put { key: encode_row_key(1, 31, &[Datum::Int64(i)]), value: Bytes::from(format!("elr-{i}")) }], Durability::Sync, Some(cb),
            ).await.unwrap()
        }));
    }
    for h in handles { h.await.unwrap(); }
    assert_eq!(elr_fired.load(Ordering::Acquire), 24, "every Sync ELR commit must invoke its on_ordered lock-release callback");
    assert_eq!(p.durable_lsn(), p.visible_lsn()); p.ensure_external_read_durable(p.visible_lsn()).await.unwrap(); p.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn deep_audit_object_store_idempotent_retry_and_catalog_drop_compaction() {
    use simpledb_common::codec::encode_db_key;
    use simpledb_storage::coord::{WalEntryRef, build_metadata_backend};
    use simpledb_storage::manifest::Manifest;
    use simpledb_storage::store::{ConditionalPutError, ObjectStoreClient};
    let tmp = tempfile::tempdir().unwrap(); let cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }, group_commit_interval_ms: 2,
        gc_grace_period_secs: 0,..StorageConfig::default()
    }; let store = ObjectStoreClient::new(&cfg.object_store).unwrap(); let backend = build_metadata_backend(store.clone());
    // 1. Idempotent retry on AlreadyExists succeeds when bytes match, fences when bytes differ!
    let wref = WalEntryRef {
        wal_seq: 1, writer_epoch: 1, max_ts: 1, commit_unix_ms: 1000,
        object_path: "wal/00000000000000000001.wal".into(), is_fence_marker: false, content_digest: None,
    }; let payload_a = Bytes::from_static(b"same-wal-bytes-epoch-1"); let payload_b = Bytes::from_static(b"other-primary-wal-epoch-2"); backend
        .commit_wal_segment(&wref, payload_a.clone(), 1).await.unwrap();
    assert!(backend.commit_wal_segment(&wref, payload_a, 1).await.is_ok(), "identical WAL retry must be idempotent");
    assert!(matches!(backend.commit_wal_segment(&wref, payload_b, 1).await, Err(ConditionalPutError::AlreadyExists)), "different WAL bytes must fence");
    let m1 = Manifest { manifest_id: 1, writer_epoch: 1,..Manifest::initial() }; let m1_other = Manifest { manifest_id: 1, writer_epoch: 2,..Manifest::initial() };
    backend.commit_manifest(&m1, 1, 0).await.unwrap(); assert!(backend.commit_manifest(&m1, 1, 0).await.is_ok(), "identical manifest retry must be idempotent");
    assert!(matches!(backend.commit_manifest(&m1_other, 2, 0).await, Err(ConditionalPutError::AlreadyExists)), "different manifest bytes must fence");
    // 2. Catalog-only dropped tenant in L2+ SST is physically purged during sweep_deeper compaction!
    let tmp2 = tempfile::tempdir().unwrap(); let cfg2 = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp2.path().to_string_lossy().into() }, group_commit_interval_ms: 2,
        gc_grace_period_secs: 0,..StorageConfig::default()
    }; let p = PrimaryStorage::open(cfg2).await.unwrap(); let cat_key = encode_db_key(77, "only_catalog_db"); let l1 = p
        .commit_batch(77, vec![WriteOp::Put { key: cat_key.clone(), value: Bytes::from_static(b"{}") }], Durability::Sync).await.unwrap();
    p.flush_memtable().await.unwrap(); p.compact_now(l1).await.unwrap();
    assert!(p.compact_level_with_budget(0, 1, l1).await.unwrap(), "push catalog-only tenant SST to L2"); p.drop_tenant(77).await.unwrap();
    let after_drop = p.visible_lsn(); p.compact_now(after_drop).await.unwrap(); assert_eq!(p.get_raw(&cat_key, after_drop).await.unwrap(), None);
    // Physical SST purge confirmed + historical snapshot below compacted GC watermark fails closed!
    let m_purged = p.metrics_snapshot(); assert_eq!((m_purged.l0_sst_count, m_purged.l1_sst_count, m_purged.l2_plus_sst_count), (0, 0, 0));
    assert!(matches!(p.get_raw(&cat_key, l1).await, Err(DbError::Storage(_)))); p.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn v13_multicloud_uri_configs_and_compaction_io_throttling() {
    // 1. Multi-cloud ObjectStoreConfig URI parsing & JSON serialization round-trip
    let gcs = ObjectStoreConfig::from_uri("gs://prod-bucket/simpledb/cell1?endpoint=https://storage.googleapis.com&credential_path=/etc/gcp.json").unwrap();
    match &gcs {
        ObjectStoreConfig::Gcs(c) => {
            assert_eq!(c.bucket, "prod-bucket"); assert_eq!(c.prefix, "simpledb/cell1");
            assert_eq!(c.endpoint.as_deref(), Some("https://storage.googleapis.com")); assert_eq!(c.credential_path.as_deref(), Some("/etc/gcp.json"));
        }
        other => panic!("expected Gcs, got {other:?}"),
    }
    let gcs_alias = ObjectStoreConfig::from_uri("gcs://b2/root2").unwrap();
    assert!(matches!(gcs_alias, ObjectStoreConfig::Gcs(ref c) if c.bucket == "b2" && c.prefix == "root2"));
    let az = ObjectStoreConfig::from_uri("azblob://my-container/prefix?endpoint=https://acct.blob.core.windows.net&account_name=acct&account_key=c2VjcmV0").unwrap();
    match &az {
        ObjectStoreConfig::Azblob(c) => {
            assert_eq!(c.container, "my-container"); assert_eq!(c.prefix, "prefix");
            assert_eq!(c.account_name.as_deref(), Some("acct")); assert_eq!(c.account_key.as_deref(), Some("c2VjcmV0"));
        }
        other => panic!("expected Azblob, got {other:?}"),
    }
    let oss = ObjectStoreConfig::from_uri("oss://cn-bucket/db?endpoint=https://oss-cn-hangzhou.aliyuncs.com&access_key_id=ak&access_key_secret=sk").unwrap();
    match &oss {
        ObjectStoreConfig::Oss(c) => {
            assert_eq!(c.bucket, "cn-bucket"); assert_eq!(c.prefix, "db");
            assert_eq!(c.endpoint.as_deref(), Some("https://oss-cn-hangzhou.aliyuncs.com")); assert_eq!(c.access_key_id.as_deref(), Some("ak"));
            assert_eq!(c.access_key_secret.as_deref(), Some("sk"));
        }
        other => panic!("expected Oss, got {other:?}"),
    }
    let r2 = ObjectStoreConfig::from_uri("r2://edge-db/cell-a?account_id=acct1234&access_key_id=r2ak&secret_access_key=r2sk").unwrap(); match &r2 {
        ObjectStoreConfig::R2(c) => {
            assert_eq!(c.bucket, "edge-db"); assert_eq!(c.account_id.as_deref(), Some("acct1234"));
            assert_eq!(c.endpoint.as_deref(), Some("https://acct1234.r2.cloudflarestorage.com")); assert_eq!(c.prefix, "cell-a");
        }
        other => panic!("expected R2, got {other:?}"),
    }
    // R2 without account_id or endpoint fails cleanly when constructing ObjectStoreClient
    let r2_missing = ObjectStoreConfig::from_uri("r2://edge-db/no-acct").unwrap(); assert!(simpledb_storage::ObjectStoreClient::new(&r2_missing).is_err());
    // Verify OpenDAL clients construct cleanly for all 4 cloud providers (without issuing network calls)
    for cfg in [&gcs, &az, &oss, &r2] {
        let json = serde_json::to_string(cfg).unwrap(); let back: ObjectStoreConfig = serde_json::from_str(&json).unwrap();
        let _client = simpledb_storage::ObjectStoreClient::new(&back).unwrap();
    }
    // 2. Background compaction I/O throttling limits throughput while preserving exact key durability
    let tmp = tempfile::tempdir().unwrap(); let throttled_cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }, group_commit_interval_ms: 2, gc_grace_period_secs: 0,
        compaction_io_limit_bytes_per_sec: 128 * 1024, // 128 KiB/s
        ..StorageConfig::default()
    }; let p = PrimaryStorage::open(throttled_cfg).await.unwrap();
    // Write ~60 KiB of incompressible-ish data across 2 L0 SSTs so compaction must read + write > 80 KiB
    let mut expected = Vec::new(); for batch in 0..2u32 {
        let mut ops = Vec::new(); for i in 0..100u32 {
            let k = Bytes::from(format!("t1/row/{batch:02}/{i:04}")); let mut val = vec![0u8; 400];
            for (j, b) in val.iter_mut().enumerate() { *b = ((i.wrapping_mul(31) ^ (j as u32).wrapping_mul(17) ^ batch.wrapping_mul(7)) & 0xff) as u8; }
            let v = Bytes::from(val); expected.push((k.clone(), v.clone())); ops.push(WriteOp::Put { key: k, value: v });
        }
        p.commit_batch(1, ops, Durability::Sync).await.unwrap(); p.flush_memtable().await.unwrap();
    }
    let lsn = p.visible_lsn(); let t0 = std::time::Instant::now(); p.compact_now(lsn).await.unwrap(); let elapsed = t0.elapsed();
    assert!(elapsed >= Duration::from_millis(120), "expected throttled compaction to take >= 120ms at 128 KiB/s, took {elapsed:?}");
    for (k, v) in expected { assert_eq!(p.get_raw(&k, lsn).await.unwrap(), Some(v)); }
    p.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn v16_storage_manifest_v2_shutdown_async_elr_pitr_and_gc_safety() {
    use serde::Serialize;
    use simpledb_common::now_unix_ms;
    use simpledb_storage::manifest::{EpochWalRange, Manifest, SstMeta};
    use simpledb_storage::pitr::{PitrTarget, restore_pitr};
    use simpledb_storage::wal::WalSegment;
    // 1. Manifest::decode must seamlessly decode V2 (without trailing last_flushed_unix_ms)
    #[derive(Serialize)]
    struct ManifestV2Compat {
        manifest_id: u64, writer_epoch: u64, compactor_epoch: u64, last_flushed_wal_seq: u64,
        last_flushed_ts: u64, l0_ssts: Vec<SstMeta>, levels: Vec<Vec<SstMeta>>, dropped_tenants: std::collections::BTreeMap<u64, u64>,
        pinned_snapshots: std::collections::BTreeMap<String, u64>, retired_objects: Vec<simpledb_storage::manifest::RetiredObject>,
        lease_term: u64, min_retained_gc_ts: u64, prev_manifest_path: Option<String>, epoch_wal_history: Vec<EpochWalRange>,
    }
    let v2 = ManifestV2Compat {
        manifest_id: 7, writer_epoch: 3, compactor_epoch: 2, last_flushed_wal_seq: 9,
        last_flushed_ts: 42, l0_ssts: vec![], levels: vec![vec![]; 4], dropped_tenants: std::collections::BTreeMap::new(),
        pinned_snapshots: std::collections::BTreeMap::new(), retired_objects: vec![], lease_term: 5, min_retained_gc_ts: 10,
        prev_manifest_path: Some("manifest/e0000000003_m00000000000000000006.manifest".into()),
        epoch_wal_history: vec![EpochWalRange { writer_epoch: 3, first_wal_seq: 1, last_wal_seq: 9 }],
    }; let raw_v2 = bincode::serialize(&v2).unwrap(); let decoded = Manifest::decode(&raw_v2).unwrap(); assert_eq!(decoded.manifest_id, 7);
    assert_eq!(decoded.writer_epoch, 3); assert_eq!(decoded.last_flushed_ts, 42); assert_eq!(decoded.last_flushed_unix_ms, 0); assert_eq!(decoded.lease_term, 5);
    // 2. Durability::Async commits wait for external-read durability barrier before returning,
    //    and graceful_shutdown rejects subsequent writes.
    let tmp_async = tempfile::tempdir().unwrap(); let cfg_async = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp_async.path().to_string_lossy().into() }, group_commit_interval_ms: 2,
        gc_grace_period_secs: 0,..StorageConfig::default()
    }; let p_async = PrimaryStorage::open(cfg_async.clone()).await.unwrap();
    let sk = encode_row_key(1, 1, &[Datum::Int64(98)]); let sv = Bytes::from_static(b"sync-elr-val");
    let s_lsn = p_async.commit_batch(1, vec![WriteOp::Put { key: sk.clone(), value: sv.clone() }], Durability::Sync).await.unwrap();
    let ak = encode_row_key(1, 1, &[Datum::Int64(99)]); let av = Bytes::from_static(b"async-durable-val");
    let a_lsn = p_async.commit_batch(1, vec![WriteOp::Put { key: ak.clone(), value: av.clone() }], Durability::Async).await.unwrap();
    assert!(a_lsn > s_lsn); assert!(p_async.durable_lsn() >= s_lsn, "Async commit return must satisfy prior Sync ELR durability barrier");
    p_async.graceful_shutdown().await.unwrap(); let post_sd = p_async
        .commit_batch(1, vec![WriteOp::Put { key: encode_row_key(1, 1, &[Datum::Int64(100)]), value: Bytes::from_static(b"nope") }], Durability::Sync).await;
    assert!(post_sd.is_err(), "writes after graceful_shutdown must be rejected"); drop(p_async);
    let p_reopen = PrimaryStorage::open(cfg_async).await.unwrap(); assert_eq!(p_reopen.get_raw(&sk, p_reopen.visible_lsn()).await.unwrap(), Some(sv));
    assert_eq!(p_reopen.get_raw(&ak, p_reopen.visible_lsn()).await.unwrap(), Some(av)); p_reopen.graceful_shutdown().await.unwrap();
    // 3. PITR TimestampMs resolves accurately via manifest.last_flushed_unix_ms even after all WALs are GC'd,
    //    and PITR rejects missing WAL objects & required_manifest_id violations.
    let src_dir = tempfile::tempdir().unwrap(); let src_cfg = ObjectStoreConfig::LocalFs { root: src_dir.path().to_string_lossy().into() };
    let scfg = StorageConfig { object_store: src_cfg.clone(), group_commit_interval_ms: 1, gc_grace_period_secs: 0,..StorageConfig::default() };
    let p = PrimaryStorage::open(scfg).await.unwrap(); let k1 = encode_row_key(1, 1, &[Datum::Int64(1)]); let v1 = Bytes::from_static(b"v1-before-gc"); let lsn1 = p
        .commit_batch(1, vec![WriteOp::Put { key: k1.clone(), value: v1.clone() }], Durability::Sync).await.unwrap();
    p.flush_memtable().await.unwrap(); let ts_after_flush = now_unix_ms() + 10; let store = simpledb_storage::ObjectStoreClient::new(&src_cfg).unwrap();
    // Delete all flushed WAL files to simulate completed WAL GC
    for wp in store.list_prefix("wal/").await.unwrap() { let _ = store.delete(&wp).await; }
    p.graceful_shutdown().await.unwrap(); drop(p);
    // Restore by TimestampMs when WALs were already GC'd -> must resolve via manifest.last_flushed_unix_ms!
    let dst_dir = tempfile::tempdir().unwrap(); let dst_cfg = ObjectStoreConfig::LocalFs { root: dst_dir.path().to_string_lossy().into() };
    let report = restore_pitr(&src_cfg, &dst_cfg, PitrTarget::TimestampMs(ts_after_flush)).await.unwrap();
    assert!(report.resolved_target_lsn >= lsn1); let p_restored = PrimaryStorage::open(StorageConfig { object_store: dst_cfg,..StorageConfig::default() })
    .await.unwrap(); assert_eq!(p_restored.get_raw(&k1, p_restored.visible_lsn()).await.unwrap(), Some(v1)); p_restored.graceful_shutdown().await.unwrap();
    // 4. PITR required_manifest_id violation: craft a WAL with required_manifest_id > chosen_manifest.manifest_id
    let dst_dir2 = tempfile::tempdir().unwrap(); let dst_cfg2 = ObjectStoreConfig::LocalFs { root: dst_dir2.path().to_string_lossy().into() };
    let bad_wal = WalSegment {
        wal_seq: 999, writer_epoch: 1, min_ts: lsn1 + 1, max_ts: lsn1 + 1,
        commit_unix_ms: ts_after_flush + 100, is_fence_marker: false, records: vec![], dropped_tenants: vec![], required_manifest_id: 99999,
    }; store.put("wal/00000000000000000999.wal", bad_wal.encode().unwrap()).await.unwrap();
    let err_req = restore_pitr(&src_cfg, &dst_cfg2, PitrTarget::Lsn(lsn1 + 1)).await;
    assert!(err_req.is_err(), "PITR must reject WAL whose required_manifest_id exceeds chosen manifest");
}

#[tokio::test]
async fn audit_round5_same_epoch_orphan_gc_and_pitr_tiebreak() {
    use async_trait::async_trait;
    use parking_lot::Mutex;
    use simpledb_common::{DbResult, Epoch};
    use simpledb_storage::compaction::run_gc;
    use simpledb_storage::coord::{ManifestEntryRef, MetadataCommitBackend, WalEntryRef};
    use simpledb_storage::manifest::{Manifest, ManifestCoordinator, epoch_manifest_path_unique};
    use simpledb_storage::pitr::{PitrTarget, restore_pitr};
    use simpledb_storage::store::{ConditionalPutError, ObjectStoreClient};
    use simpledb_storage::wal::epoch_wal_path_unique;
    use std::sync::Arc;
    struct MemEpochMetaBackend {
        store: ObjectStoreClient, epoch: Mutex<Epoch>, head: Mutex<Option<(ManifestEntryRef, u64)>>, manifest_log: Mutex<Vec<ManifestEntryRef>>,
        wal_log: Mutex<Vec<WalEntryRef>>, rev: Mutex<u64>,
    }
    #[async_trait]
    impl MetadataCommitBackend for MemEpochMetaBackend {
        fn uses_epoch_paths(&self) -> bool { true }
        async fn load_latest_manifest(&self) -> DbResult<Option<Manifest>> {
            let href = self.head.lock().as_ref().map(|(h, _)| h.clone());
            match href { None => Ok(None), Some(h) => Ok(self.store.get(&h.object_path).await?.map(|b| Manifest::decode(&b)).transpose()?) }
        }
        async fn open_and_fence_manifest(&self, lease_term: u64, _ha_lease_id: Option<i64>) -> DbResult<(Manifest, u64)> {
            let next_ep = { let mut ep = self.epoch.lock(); *ep += 1; *ep }; let m = Manifest { writer_epoch: next_ep, lease_term,..Manifest::initial() };
            let path = epoch_manifest_path_unique(next_ep, m.manifest_id); self.store.put(&path, m.encode()?).await?;
            let r = { let mut rev = self.rev.lock(); *rev += 1; *rev }; let href = ManifestEntryRef {
                manifest_id: m.manifest_id, writer_epoch: m.writer_epoch, lease_term: m.lease_term, object_path: path,
                last_flushed_wal_seq: m.last_flushed_wal_seq, last_flushed_ts: m.last_flushed_ts, content_digest: None,
            }; *self.head.lock() = Some((href.clone(), r)); self.manifest_log.lock().push(href); Ok((m, r))
        }
        async fn commit_manifest(&self, next: &Manifest, expected_epoch: Epoch, _expected_rev: u64) -> Result<u64, ConditionalPutError> {
            let path = epoch_manifest_path_unique(expected_epoch, next.manifest_id); let enc = next.encode().map_err(ConditionalPutError::Other)?;
            self.store.put(&path, enc).await.map_err(ConditionalPutError::Other)?;
            let r = { let mut rev = self.rev.lock(); *rev += 1; *rev }; let href = ManifestEntryRef {
                manifest_id: next.manifest_id, writer_epoch: next.writer_epoch, lease_term: next.lease_term, object_path: path,
                last_flushed_wal_seq: next.last_flushed_wal_seq, last_flushed_ts: next.last_flushed_ts, content_digest: None,
            }; *self.head.lock() = Some((href.clone(), r)); self.manifest_log.lock().push(href); Ok(r)
        }
        async fn load_latest_manifest_after(&self, after_id: u64) -> DbResult<Option<Manifest>> {
            let href = self.head.lock().as_ref().map(|(h, _)| h.clone());
            match href { Some(h) if h.manifest_id > after_id => Ok(self.store.get(&h.object_path).await?.map(|b| Manifest::decode(&b)).transpose()?), _ => Ok(None) }
        }
        async fn list_manifest_refs(&self) -> DbResult<Vec<ManifestEntryRef>> { Ok(self.manifest_log.lock().clone()) }
        async fn commit_wal_segment(&self, seg_meta: &WalEntryRef, encoded_bytes: Bytes, expected_epoch: Epoch) -> Result<(), ConditionalPutError> {
            let path = epoch_wal_path_unique(expected_epoch, seg_meta.wal_seq); self.store.put(&path, encoded_bytes).await.map_err(ConditionalPutError::Other)?;
            let mut s = seg_meta.clone(); s.object_path = path; self.wal_log.lock().push(s); Ok(())
        }
        async fn list_wal_refs_after(&self, after_seq: u64) -> DbResult<Vec<WalEntryRef>> {
            Ok(self.wal_log.lock().iter().filter(|w| w.wal_seq > after_seq).cloned().collect())
        }
        async fn get_wal_ref(&self, seq: u64) -> DbResult<Option<WalEntryRef>> { Ok(self.wal_log.lock().iter().find(|w| w.wal_seq == seq).cloned()) }
        async fn prune_wal_index_le(&self, max_wal_seq: u64, _expected_epoch: Epoch) -> DbResult<()> { self.wal_log.lock().retain(|w| w.wal_seq > max_wal_seq); Ok(()) }
        async fn prune_manifest_index_le(&self, max_manifest_id: u64, _expected_epoch: Epoch) -> DbResult<()> { self.manifest_log.lock().retain(|m| m.manifest_id > max_manifest_id); Ok(()) }
    }
    let src_dir = tempfile::tempdir().unwrap(); let dst_dir = tempfile::tempdir().unwrap();
    let src_cfg = ObjectStoreConfig::LocalFs { root: src_dir.path().to_string_lossy().into() };
    let dst_cfg = ObjectStoreConfig::LocalFs { root: dst_dir.path().to_string_lossy().into() }; let store = ObjectStoreClient::new(&src_cfg).unwrap();
    let backend = Arc::new(MemEpochMetaBackend {
        store: store.clone(), epoch: Mutex::new(0), head: Mutex::new(None), manifest_log: Mutex::new(Vec::new()),
        wal_log: Mutex::new(Vec::new()), rev: Mutex::new(0),
    }); let coord = ManifestCoordinator::open_with_backend(backend.clone(), Arc::new(std::sync::atomic::AtomicBool::new(false)), 1, None).await.unwrap();
    let wref = WalEntryRef {
        wal_seq: 1, writer_epoch: 1, max_ts: 1, commit_unix_ms: 1000, object_path: String::new(), is_fence_marker: false, content_digest: None,
    }; backend.commit_wal_segment(&wref, Bytes::from_static(b"canon-wal"), 1).await.unwrap();
    let orphan_same_ep_wal = epoch_wal_path_unique(1, 1); store.put(&orphan_same_ep_wal, Bytes::from_static(b"orphan-wal")).await.unwrap();
    // A younger sequence can finish its PUT while the index for an earlier one is stalled.
    let pending_tail = epoch_wal_path_unique(1, 2); store.put(&pending_tail, Bytes::from_static(b"unpublished")).await.unwrap();
    let old = std::time::SystemTime::now() - Duration::from_secs(120); std::fs::File::open(src_dir.path().join(&pending_tail)).unwrap().set_modified(old).unwrap();
    let orphan_same_ep_manifest = epoch_manifest_path_unique(1, 2); let mut bad_m = coord.current().await; bad_m.manifest_id = 2;
    bad_m.last_flushed_ts = 9999; // Artificially high ts on an older uncommitted ULID
    store.put(&orphan_same_ep_manifest, bad_m.encode().unwrap()).await.unwrap(); tokio::time::sleep(Duration::from_millis(5)).await;
    // Commit canonical manifest id=2 (newer ULID, real last_flushed_ts=0)
    coord.update(|m| { m.last_flushed_ts = 0; }).await.unwrap();
    // Offline PITR must tie-break same (writer_epoch, manifest_id) by newer ULID, NOT higher last_flushed_ts
    let pitr_rep = restore_pitr(&src_cfg, &dst_cfg, PitrTarget::Lsn(0)).await.unwrap(); assert_eq!(pitr_rep.resolved_target_lsn, 0);
    // run_gc(grace=0) must delete both same-epoch non-canonical WAL and manifest blobs
    let deleted = run_gc(&store, &coord, 0).await.unwrap(); assert!(store.get(&pending_tail).await.unwrap().is_some(), "GC must preserve the pending index tail");
    assert!(deleted >= 2, "expected >=2 same-epoch orphans deleted, got {deleted}");
    assert!(store.get(&orphan_same_ep_wal).await.unwrap().is_none(), "same-epoch orphan WAL must be GC'd");
    assert!(store.get(&orphan_same_ep_manifest).await.unwrap().is_none(), "same-epoch orphan manifest must be GC'd");
}

#[tokio::test]
async fn test_scan_raw_budgeted_memtable_sst_and_merge() {
    use simpledb_common::codec::{encode_table_row_prefix, prefix_end};
    let dir = tempfile::tempdir().unwrap(); let cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: dir.path().to_string_lossy().into() }, group_commit_interval_ms: 1,
        gc_grace_period_secs: 0,..StorageConfig::default()
    }; let p = PrimaryStorage::open(cfg).await.unwrap(); let pfx = encode_table_row_prefix(1, 77); let end = prefix_end(&pfx).unwrap();
    // Helper to collect all entries via scan_raw_budgeted pagination
    async fn scan_all_pages(p: &PrimaryStorage, pfx: &Bytes, end: &Bytes, ts: u64, max_rows: usize, max_bytes: usize) -> (Vec<(Bytes, Bytes)>, usize) {
        let mut cursor = pfx.clone(); let mut all = Vec::new(); let mut pages = 0usize; loop {
            let page = p.scan_raw_budgeted(&cursor, end, ts, max_rows, max_bytes).await.unwrap();
            pages += 1; let last = page.entries.last().map(|(k, _)| k.clone()); all.extend(page.entries); if !page.has_more { break; }
            let lk = last.expect("has_more=true must return at least one entry"); let mut next = Vec::with_capacity(lk.len() + 1);
            next.extend_from_slice(&lk); next.push(0); cursor = Bytes::from(next);
        }
        (all, pages)
    }
    // 1. MemTable-only fast path: 20 rows, some ~512B, row 10 is oversized (4096B > max_bytes=1024B)
    let mut ops = Vec::new(); let mut expected_v1 = Vec::new(); for i in 1..=20i64 {
        let k = encode_row_key(1, 77, &[Datum::Int64(i)]);
        let v = if i == 10 { Bytes::from(vec![b'X'; 4096]) } else { Bytes::from(vec![b'a' + (i as u8 % 26); 400]) };
        ops.push(WriteOp::Put { key: k.clone(), value: v.clone() }); expected_v1.push((k, v));
    }
    let lsn1 = p.commit_batch(1, ops, Durability::Sync).await.unwrap(); let (got_mem, pages_mem) = scan_all_pages(&p, &pfx, &end, lsn1, 5, 1024).await;
    assert_eq!(got_mem, expected_v1, "memtable budgeted scan must match exact rows in order");
    assert!(pages_mem >= 8, "byte budget should split 20x400B + 4KiB into multiple pages, got {pages_mem}");
    // Exact row boundary: max_rows=20, huge max_bytes -> 1 page with has_more=false
    let exact_page = p.scan_raw_budgeted(&pfx, &end, lsn1, 20, 1 << 20).await.unwrap();
    assert_eq!(exact_page.entries.len(), 20); assert!(!exact_page.has_more, "exact boundary must report has_more=false");
    // 2. Single SST fast path (flush memtable, active is empty)
    p.flush_memtable().await.unwrap(); let (got_sst, pages_sst) = scan_all_pages(&p, &pfx, &end, lsn1, 5, 1024).await;
    assert_eq!(got_sst, expected_v1, "single-SST budgeted scan must match exact rows in order"); assert!(pages_sst >= 8);
    // 3. Multi-source LSM merge path (SST + new MemTable updates/deletes/inserts at lsn2 > lsn1)
    let mut ops2 = Vec::new();
    // Delete even rows 2,4,6; update odd rows 1,3,5; insert 21..=25
    for i in [2i64, 4, 6] { ops2.push(WriteOp::Delete { key: encode_row_key(1, 77, &[Datum::Int64(i)]) }); }
    for i in [1i64, 3, 5] { ops2.push(WriteOp::Put { key: encode_row_key(1, 77, &[Datum::Int64(i)]), value: Bytes::from(vec![b'U'; 600]) }); }
    for i in 21..=25i64 { ops2.push(WriteOp::Put { key: encode_row_key(1, 77, &[Datum::Int64(i)]), value: Bytes::from(vec![b'N'; 400]) }); }
    let lsn2 = p.commit_batch(1, ops2, Durability::Sync).await.unwrap();
    // Historical read at lsn1 across SST + MemTable merge must still match expected_v1!
    let (got_merge_v1, _) = scan_all_pages(&p, &pfx, &end, lsn1, 4, 1024).await;
    assert_eq!(got_merge_v1, expected_v1, "merge-path historical scan at lsn1 must match v1");
    // Current read at lsn2 must reflect deletes, updates, and inserts cleanly
    let (got_merge_v2, pages_v2) = scan_all_pages(&p, &pfx, &end, lsn2, 4, 1024).await; assert_eq!(got_merge_v2.len(), 20 - 3 + 5);
    assert!(pages_v2 >= 8); assert_eq!(got_merge_v2[0].1.len(), 600); assert!(got_merge_v2[0].1.iter().all(|&b| b == b'U'));
    // 4. Pin snapshot inspection
    p.pin_snapshot("dump_unit_test".into(), lsn1).await.unwrap(); assert!(p.pinned_snapshots().iter().any(|(n, l)| n == "dump_unit_test" && *l == lsn1));
    p.unpin_snapshot("dump_unit_test").await.unwrap(); assert!(!p.pinned_snapshots().iter().any(|(n, _)| n == "dump_unit_test"));
    p.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn phase0_wal_v5_single_flight_cache_and_lock_table_invariants() {
    use simpledb_common::codec::{encode_mvcc_lock_key, encode_row_key};
    use simpledb_storage::cache::TieredCache;
    use simpledb_storage::mvcc_lock::{CellLockTable, LockKind, MvccLock};
    use simpledb_storage::sstable::{SstBuilder, SstReader};
    use simpledb_storage::store::ObjectStoreClient;
    use simpledb_storage::wal::{TxnWalRecord, WalSegment};
    // 1. SMDBWAL5 zero-decode header + large (>64 KiB compressed) batch round-trip & tamper detection.
    let mut rng: u64 = 0x9e37_79b9_7f4a_7c15; let big_ops: Vec<WriteOp> = (0..32u64).map(|i| {
            let mut val = vec![0u8; 4096]; for b in &mut val { rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17; *b = (rng & 0xff) as u8; }
            WriteOp::Put { key: encode_row_key(1, 9, &[Datum::Int64(i as i64)]), value: Bytes::from(val) }
        }).collect();
    let seg = WalSegment {
        writer_epoch: 5, wal_seq: 42, min_ts: 100, max_ts: 163, commit_unix_ms: 1_700_000_000_000, is_fence_marker: false,
        records: vec![TxnWalRecord { commit_ts: 163, tenant_id: 1, ops: big_ops }], dropped_tenants: vec![], required_manifest_id: 0,
    }; let enc = seg.encode().unwrap();
    assert_eq!(&enc[..8], b"SMDBWAL5"); assert!(enc.len() > 64 * 1024, "test segment must exceed legacy 64 KiB cliff, got {} bytes", enc.len());
    let hdr = WalSegment::peek_header(&enc).unwrap(); assert_eq!(hdr.writer_epoch, 5); assert_eq!(hdr.wal_seq, 42); assert_eq!(hdr.max_ts, 163);
    assert_eq!(hdr.commit_unix_ms, 1_700_000_000_000); assert_eq!(hdr.record_count, 1); assert!(!hdr.is_fence_marker); let dec = WalSegment::decode(&enc).unwrap();
    assert_eq!(dec.wal_seq, 42); assert_eq!(dec.records.len(), 1); let mut tampered = enc.to_vec(); tampered[20] ^= 0x01;
    assert!(WalSegment::peek_header(&tampered).is_err()); assert!(WalSegment::decode(&tampered).is_err());
    // 2. TieredCache Single-Flight deduplicates concurrent cold SST reads to 1 S3 GET.
    let store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap(); let mut builder = SstBuilder::new(4096, 10);
    let key0 = encode_row_key(1, 10, &[Datum::Int64(1)]); for i in 1..=200i64 {
        let k = encode_row_key(1, 10, &[Datum::Int64(i)]); let ik = simpledb_common::codec::encode_mvcc_key(&k, 10);
        builder.add(ik, simpledb_storage::memtable::EntryValue::Put(Bytes::from(vec![b'V'; 512]))).unwrap();
    }
    let built = builder.finish().unwrap(); let sst_meta = simpledb_storage::manifest::SstMeta {
        id: ulid::Ulid::new().to_string(), path: "sst/l1/phase0_sf.sst".into(), level: 1, file_size: built.bytes.len() as u64,
        meta_tail_offset: built.meta_tail_offset, min_user_key: built.bounds.min_user_key, max_user_key: built.bounds.max_user_key, min_ts: built.bounds.min_ts,
        max_ts: built.bounds.max_ts, entry_count: built.bounds.entry_count, tenant_bytes: built.tenant_bytes,
    }; store.put(&sst_meta.path, built.bytes).await.unwrap(); let cache = TieredCache::new(8 << 20, None); let before_gets = store.metrics().range_gets;
    let futs = (0..64).map(|_| {
        let (st, ca, meta, k) = (store.clone(), cache.clone(), sst_meta.clone(), key0.clone()); async move {
            let reader = SstReader::open(st, ca, &meta, 0).await.unwrap(); let got = reader.get_latest_visible(&k, 10).await.unwrap(); assert!(got.is_some());
        }
    }); futures::future::join_all(futs).await; let delta_gets = store.metrics().range_gets - before_gets;
    assert_eq!(delta_gets, 2, "64 concurrent cold reads must coalesce to exactly 1 footer Range-GET + 1 block Range-GET, got {delta_gets}");
    // 3. O(1) min_active_lock_start_ts & 64-slot sharded max_read_ts invariants.
    let lt = CellLockTable::new(); let lk = |id: u8| encode_mvcc_lock_key(1, 5, &[id]); let mk = |sts: u64, k: u8| MvccLock {
        lock_type: LockKind::Put, start_ts: sts, primary_key: Bytes::copy_from_slice(&[k]), primary_partition: 0,
        ttl_ms: 3_000, created_unix_ms: 1, min_commit_ts: sts + 1, use_async_commit: false, secondaries: vec![], short_value: None,
    }; assert_eq!(lt.min_active_lock_start_ts(), None); lt.try_insert_tentative(lk(1), mk(200, 1)).unwrap(); lt.try_insert_tentative(lk(2), mk(100, 2)).unwrap();
    lt.try_insert_tentative(lk(3), mk(100, 3)).unwrap(); assert_eq!(lt.min_active_lock_start_ts(), Some(100));
    lt.remove_if_owned(&lk(2), 100); assert_eq!(lt.min_active_lock_start_ts(), Some(100));
    lt.remove_if_owned(&lk(3), 100); assert_eq!(lt.min_active_lock_start_ts(), Some(200));
    lt.stage_wal_lock_put(&lk(1), &mk(50, 1).encode().unwrap()); assert_eq!(lt.min_active_lock_start_ts(), Some(50));
    lt.apply_wal_lock_op(&lk(1), None); assert_eq!(lt.min_active_lock_start_ts(), None); let lt = std::sync::Arc::new(lt); let handles: Vec<_> = (1..=8u64)
        .map(|tid| { let lt = lt.clone(); std::thread::spawn(move || { lt.observe_ts(tid * 1_000); }) }).collect();
    for h in handles { h.join().unwrap(); }
    assert_eq!(lt.max_read_ts(), 8_000);
    // 4. Compaction does not pollute L1 block cache by default (`compaction_warm_l1_cache == false`).
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory, l0_compaction_trigger: 100, sst_small_whole_read_bytes: 0, compaction_io_limit_bytes_per_sec: 0,
        ..StorageConfig::default()
    }; assert!(!cfg.compaction_warm_l1_cache); let primary = PrimaryStorage::open(cfg).await.unwrap(); for b in 0..2i64 {
        let ops: Vec<_> = (0..16i64).map(|i| WriteOp::Put { key: encode_row_key(1, 22, &[Datum::Int64(b * 100 + i)]), value: Bytes::from(vec![b'C'; 256]) })
            .collect();
        primary.commit_batch(1, ops, Durability::Sync).await.unwrap(); primary.flush_memtable().await.unwrap();
    }
    let lsn = primary.visible_lsn(); primary.compact_now(lsn).await.unwrap();
    let k_check = encode_row_key(1, 22, &[Datum::Int64(105)]); assert!(primary.get_raw(&k_check, lsn).await.unwrap().is_some());
    assert!(primary.metrics_snapshot().cache.block_misses >= 1); primary.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn wave2_wave4_htap_overlay_pax_footer_l2_and_coalesced_multi_get() {
    use simpledb_common::codec::{
        MVCC_SUBTAG_ROW, decode_row_into_slice, encode_mvcc_row_logical_key,
        encode_mvcc_write_subtag_prefix, encode_pk_suffix, encode_row_inline_datums, prefix_end,
    };
    use simpledb_storage::cache::TieredCache;
    use simpledb_storage::sstable::{PaxOrRaw, ScanOpts, SstBuilder, SstReader};
    use simpledb_storage::store::ObjectStoreClient;
    use simpledb_storage::{MutationKind, PercolatorMutation, PercolatorStorage};

    // 1. HTAP Delta-Overlay PAX: compacted PAX L1 SST + un-flushed active MemTable
    //    (10 updates + 10 deletes + 10 new inserts) must take PAX fast path & match oracle!
    let tmp = tempfile::tempdir().unwrap();
    let l2_dir = tmp.path().join("l2");
    let mut cfg = test_cfg(tmp.path());
    cfg.sst_block_size_bytes = 4096;
    cfg.sst_small_whole_read_bytes = 0;
    cfg.local_disk_cache_dir = Some(l2_dir.to_string_lossy().into());
    cfg.local_disk_cache_bytes = 8 << 20;
    let primary = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let perc = PercolatorStorage::new(primary.clone());
    let (tid, tbl) = (1u64, 55u32);
    let mk_lk = |id: i64| encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)]));
    let mk_val = |id: i64, v: i64| encode_row_inline_datums(&[Datum::Int64(id), Datum::Int64(v), Datum::String(format!("row-{id:04}"))]);
    let base_muts: Vec<_> = (0..600i64)
        .map(|i| PercolatorMutation { logical_key: mk_lk(i), kind: MutationKind::Put(mk_val(i, i * 10)) })
        .collect();
    let base_cts = perc.commit_1pc(tid, tbl, 10, base_muts).await.unwrap();
    primary.flush_memtable().await.unwrap();
    primary.compact_now(base_cts).await.unwrap();

    // Write HTAP delta directly into active MemTable (NOT flushed!):
    let mut delta_muts = Vec::new();
    for i in 0..10i64 {
        delta_muts.push(PercolatorMutation { logical_key: mk_lk(i * 10), kind: MutationKind::Put(mk_val(i * 10, 999_000 + i)) });
    }
    for i in 0..10i64 {
        delta_muts.push(PercolatorMutation { logical_key: mk_lk(i * 10 + 5), kind: MutationKind::Delete });
    }
    for i in 600..610i64 {
        delta_muts.push(PercolatorMutation { logical_key: mk_lk(i), kind: MutationKind::Put(mk_val(i, i * 100)) });
    }
    let delta_cts = perc.commit_1pc(tid, tbl, base_cts + 10, delta_muts).await.unwrap();
    let read_ts = delta_cts + 1;
    let swk = encode_mvcc_write_subtag_prefix(tid, tbl, MVCC_SUBTAG_ROW);
    let ewk = prefix_end(&swk).unwrap();

    let mut pax_blocks = 0usize;
    let mut pax_rows = std::collections::BTreeMap::<i64, i64>::new();
    let mut row_buf = Vec::new();
    let mut blobs = Vec::new();
    let pax_opts = ScanOpts { unordered: true, ..ScanOpts::default() };
    perc.mvcc_visit_pax_or_raw_opts(tid, tbl, &swk, &ewk, read_ts, false, &pax_opts, |item| {
        match item {
            PaxOrRaw::Pax(pax, sel) => {
                pax_blocks += 1;
                let (_, _, c0_raw) = pax.fixed_col_raw(0).unwrap();
                let (_, _, c1_raw) = pax.fixed_col_raw(1).unwrap();
                for &r in sel {
                    let ri = r as usize;
                    let k = i64::from_le_bytes(c0_raw[ri * 8..ri * 8 + 8].try_into().unwrap());
                    let v = i64::from_le_bytes(c1_raw[ri * 8..ri * 8 + 8].try_into().unwrap());
                    assert!(pax_rows.insert(k, v).is_none(), "duplicate PK in HTAP PAX overlay!");
                }
            }
            PaxOrRaw::Raw(raw) => {
                decode_row_into_slice(raw, 3, None, &mut row_buf, &mut blobs)?;
                let (Datum::Int64(id), Datum::Int64(v)) = (&row_buf[0], &row_buf[1]) else { panic!("bad row") };
                assert!(pax_rows.insert(*id, *v).is_none(), "duplicate PK in HTAP overlay raw!");
            }
        }
        Ok(true)
    })
    .await
    .unwrap();
    assert!(pax_blocks > 0, "HTAP delta overlay must still hit bottom PAX blocks!");

    let mut oracle_rows = std::collections::BTreeMap::<i64, i64>::new();
    perc.mvcc_visit_raw_values_opts(tid, tbl, &swk, &ewk, read_ts, false, &ScanOpts::default(), |raw| {
        decode_row_into_slice(raw, 3, None, &mut row_buf, &mut blobs)?;
        let (Datum::Int64(id), Datum::Int64(v)) = (&row_buf[0], &row_buf[1]) else { panic!("bad row") };
        oracle_rows.insert(*id, *v);
        Ok(true)
    })
    .await
    .unwrap();
    assert_eq!(pax_rows.len(), 600); // 600 - 10 deleted + 10 inserted
    assert_eq!(pax_rows, oracle_rows, "HTAP Delta-Overlay PAX must match ordered merge oracle 100%!");
    primary.graceful_shutdown().await.unwrap();

    // 2. Footer L2 persistence (0 S3 range_gets after restart) + coalesced multi_get_raw.
    let store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let mut b = SstBuilder::new(4096, 10);
    let mut keys = Vec::new();
    for i in 0..400i64 {
        let k = encode_row_key(1, 88, &[Datum::Int64(i)]);
        let ik = simpledb_common::codec::encode_mvcc_key(&k, 10);
        b.add(ik, simpledb_storage::memtable::EntryValue::Put(Bytes::from(format!("val-{i:04}-{}", "x".repeat(120))))).unwrap();
        if i % 6 == 0 { keys.push(k); }
    }
    let built = b.finish().unwrap();
    let meta = simpledb_storage::manifest::SstMeta {
        id: ulid::Ulid::new().to_string(), path: "sst/l1/w4_footer_l2.sst".into(), level: 1,
        file_size: built.bytes.len() as u64, meta_tail_offset: built.meta_tail_offset,
        min_user_key: built.bounds.min_user_key, max_user_key: built.bounds.max_user_key,
        min_ts: built.bounds.min_ts, max_ts: built.bounds.max_ts,
        entry_count: built.bounds.entry_count, tenant_bytes: built.tenant_bytes,
    };
    store.put(&meta.path, built.bytes).await.unwrap();
    let l2_footer_dir = tmp.path().join("l2_footer");
    let c1 = TieredCache::open_async_with_l2_cap(4 << 20, Some(l2_footer_dir.to_string_lossy().into()), 8 << 20).await;
    let r1 = SstReader::open(store.clone(), c1.clone(), &meta, 0).await.unwrap();
    assert!(r1.get_latest_visible(&keys[0], 10).await.unwrap().is_some());
    // Let background batched L2 writer flush queued footer & block to disk before reopening.
    tokio::time::sleep(Duration::from_millis(80)).await;
    drop(r1);
    drop(c1);
    let c2 = TieredCache::open_async_with_l2_cap(4 << 20, Some(l2_footer_dir.to_string_lossy().into()), 8 << 20).await;
    let before = store.metrics().range_gets;
    let r2 = SstReader::open(store.clone(), c2, &meta, 0).await.unwrap();
    assert_eq!(store.metrics().range_gets, before, "SST footer must hydrate from L2 with 0 S3 tail GETs!");
    assert!(r2.get_latest_visible(&keys[0], 10).await.unwrap().is_some());
    assert_eq!(store.metrics().range_gets, before, "cached block must also hydrate from L2 with 0 S3 GETs!");

    // 3. Coalesced multi_get_raw across cold SST blocks.
    let tmp3 = tempfile::tempdir().unwrap();
    let mut cfg3 = test_cfg(tmp3.path());
    cfg3.sst_block_size_bytes = 4096;
    cfg3.sst_small_whole_read_bytes = 0;
    let p3 = PrimaryStorage::open(cfg3.clone()).await.unwrap();
    let ops3: Vec<_> = (0..300i64)
        .map(|i| WriteOp::Put { key: encode_row_key(1, 99, &[Datum::Int64(i)]), value: Bytes::from(format!("v{i:04}-{}", "y".repeat(120))) })
        .collect();
    let l3 = p3.commit_batch(1, ops3, Durability::Sync).await.unwrap();
    p3.flush_memtable().await.unwrap();
    p3.graceful_shutdown().await.unwrap();
    let p3_cold = PrimaryStorage::open(cfg3).await.unwrap();
    let probe_keys: Vec<_> = (0..300i64).step_by(5).map(|i| encode_row_key(1, 99, &[Datum::Int64(i)])).collect();
    let before_rg = p3_cold.metrics_snapshot().object_store.range_gets;
    let vals = p3_cold.multi_get_raw(&probe_keys, l3).await.unwrap();
    let used_rg = p3_cold.metrics_snapshot().object_store.range_gets - before_rg;
    assert_eq!(vals.len(), 60);
    for (idx, val) in vals.iter().enumerate() {
        let i = (idx * 5) as i64;
        assert_eq!(val.as_deref(), Some(format!("v{i:04}-{}", "y".repeat(120)).as_bytes()));
    }
    assert!(used_rg <= 4, "60 cold multi_get keys should coalesce into <=4 S3 Range GETs (1 footer + 1-2 coalesced spans), got {used_rg}");
    p3_cold.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn sec_cd18_split_source_validation_no_mkdir_no_symlink_and_non_local_guard() {
    use simpledb_storage::manifest::SstMeta;
    use simpledb_storage::split::SplitSnapshotDescriptor;
    use simpledb_storage::store::ObjectStoreClient;
    use std::collections::BTreeMap;

    let root = tempfile::tempdir().unwrap();
    let cluster_dir = root.path().join("cluster");
    let dst_dir = cluster_dir.join("cell_dst");
    let ok_src_dir = cluster_dir.join("cell_src");
    let outside_dir = root.path().join("outside_evil");
    std::fs::create_dir_all(ok_src_dir.join("sst")).unwrap();
    std::fs::create_dir_all(outside_dir.join("sst")).unwrap();
    std::fs::write(ok_src_dir.join("sst/valid.sst"), b"legit-sst-bytes").unwrap();
    std::fs::write(outside_dir.join("sst/secret.sst"), b"secret-bytes").unwrap();

    let dst_cfg = test_cfg(&dst_dir);
    let dst_primary = PrimaryStorage::open(dst_cfg.clone()).await.unwrap();
    let dst_store = ObjectStoreClient::new(&dst_cfg.object_store).unwrap();

    // 1. Non-LocalFs destination (Memory) MUST reject LocalFs source descriptor!
    let mem_cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, ..StorageConfig::default() };
    let mem_primary = PrimaryStorage::open(mem_cfg).await.unwrap();
    let mem_store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let ok_src_cfg = ObjectStoreConfig::LocalFs { root: ok_src_dir.to_string_lossy().into() };
    assert!(matches!(
        mem_store.ensure_sst_from_source("sst/valid.sst", Some(&ok_src_cfg)).await,
        Err(DbError::Forbidden(_))
    ));
    let mk_desc = |path: &str, src_json: Option<String>| SplitSnapshotDescriptor {
        split_id: "sp-cd18".into(),
        source_cell_id: "src".into(),
        tenant_id: 1,
        table_id: 10,
        cutover_lsn: 1,
        clip_start: None,
        clip_end: None,
        shared_ssts: vec![SstMeta {
            id: "s1".into(),
            path: path.into(),
            level: 0,
            file_size: 16,
            meta_tail_offset: 0,
            min_user_key: Bytes::from_static(b"a"),
            max_user_key: Bytes::from_static(b"z"),
            min_ts: 1,
            max_ts: 1,
            entry_count: 1,
            tenant_bytes: BTreeMap::new(),
        }],
        source_object_store_json: src_json,
        per_sst_clips: BTreeMap::new(),
    };
    let desc_local_to_mem = mk_desc("sst/valid.sst", Some(serde_json::to_string(&ok_src_cfg).unwrap()));
    assert!(matches!(
        mem_primary.install_zero_copy_split_ssts(&desc_local_to_mem).await,
        Err(DbError::Forbidden(_))
    ));

    // 2. Nonexistent LocalFs source MUST fail WITHOUT creating the directory!
    let ghost_dir = cluster_dir.join("must_not_be_created");
    let ghost_cfg = ObjectStoreConfig::LocalFs { root: ghost_dir.to_string_lossy().into() };
    assert!(!ghost_dir.exists());
    assert!(matches!(
        dst_store.ensure_sst_from_source("sst/valid.sst", Some(&ghost_cfg)).await,
        Err(DbError::Forbidden(_))
    ));
    assert!(!ghost_dir.exists(), "ensure_sst_from_source must never create missing source directory");
    assert!(ObjectStoreClient::open_read_only(&ghost_cfg).is_err());
    assert!(!ghost_dir.exists(), "open_read_only must never create missing directory");

    // 3. Arbitrary unrelated filesystem roots (`/etc` and `outside_evil`) MUST be rejected!
    let etc_cfg = ObjectStoreConfig::LocalFs { root: "/etc".into() };
    assert!(matches!(
        dst_store.ensure_sst_from_source("sst/valid.sst", Some(&etc_cfg)).await,
        Err(DbError::Forbidden(_))
    ));
    let outside_cfg = ObjectStoreConfig::LocalFs { root: outside_dir.to_string_lossy().into() };
    assert!(matches!(
        dst_store.ensure_sst_from_source("sst/secret.sst", Some(&outside_cfg)).await,
        Err(DbError::Forbidden(_))
    ));

    // 4. Symlink source root AND symlink SST file MUST be rejected!
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let sym_root = cluster_dir.join("sym_src");
        symlink(&outside_dir, &sym_root).unwrap();
        let sym_root_cfg = ObjectStoreConfig::LocalFs { root: sym_root.to_string_lossy().into() };
        assert!(matches!(
            dst_store.ensure_sst_from_source("sst/secret.sst", Some(&sym_root_cfg)).await,
            Err(DbError::Forbidden(_))
        ));

        symlink(outside_dir.join("sst/secret.sst"), ok_src_dir.join("sst/linked.sst")).unwrap();
        assert!(matches!(
            dst_store.ensure_sst_from_source("sst/linked.sst", Some(&ok_src_cfg)).await,
            Err(DbError::Forbidden(_))
        ));
    }

    // 5. Legitimate sibling LocalFs source succeeds cleanly!
    assert!(dst_store.ensure_sst_from_source("sst/valid.sst", Some(&ok_src_cfg)).await.unwrap());
    assert_eq!(dst_store.get("sst/valid.sst").await.unwrap().unwrap(), Bytes::from_static(b"legit-sst-bytes"));

    dst_primary.graceful_shutdown().await.unwrap();
    mem_primary.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn sec_cd20_pitr_rejects_invalid_prev_path_and_non_decreasing_manifest_id() {
    use simpledb_storage::manifest::{Manifest, epoch_manifest_path};
    use simpledb_storage::pitr::{PitrTarget, restore_pitr_with_backends};
    use simpledb_storage::store::ObjectStoreClient;

    // Case 1: Tip manifest points to invalid `prev_manifest_path` outside `manifest/` -> Corruption!
    let src1 = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let dst1 = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let mut m_tip = Manifest::initial();
    m_tip.manifest_id = 2;
    m_tip.writer_epoch = 1;
    m_tip.prev_manifest_path = Some("../evil/secret.manifest".into());
    src1.put(&epoch_manifest_path(1, 2), m_tip.encode().unwrap()).await.unwrap();
    let res1 = restore_pitr_with_backends(src1, None, dst1, PitrTarget::Lsn(1)).await;
    assert!(matches!(res1, Err(DbError::Corruption(_))), "expected Corruption for invalid PITR prev_manifest_path, got {res1:?}");

    // Case 2: Tip manifest (id=2) points to valid path whose decoded manifest_id is 2 (non-decreasing!) -> Corruption!
    let src2 = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let dst2 = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let mut m2 = Manifest::initial();
    m2.manifest_id = 2;
    m2.writer_epoch = 1;
    m2.prev_manifest_path = Some(epoch_manifest_path(1, 1));
    let mut m1_bad = Manifest::initial();
    m1_bad.manifest_id = 2; // non-decreasing!
    m1_bad.writer_epoch = 1;
    src2.put(&epoch_manifest_path(1, 2), m2.encode().unwrap()).await.unwrap();
    src2.put(&epoch_manifest_path(1, 1), m1_bad.encode().unwrap()).await.unwrap();
    let res2 = restore_pitr_with_backends(src2, None, dst2, PitrTarget::Lsn(1)).await;
    assert!(matches!(res2, Err(DbError::Corruption(_))), "expected Corruption for non-decreasing PITR manifest_id, got {res2:?}");
}

#[test]
fn sec_cd25_cell_lock_table_concurrent_replace_all_preserves_shard_count() {
    use simpledb_common::codec::encode_mvcc_lock_key;
    use simpledb_storage::{CellLockTable, LockKind, MvccLock};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let lt = Arc::new(CellLockTable::new());
    let stop = Arc::new(AtomicBool::new(false));
    let (tid, tbl) = (1u64, 42u32);
    let mk_lock = |sts: u64, pk: &[u8]| MvccLock {
        lock_type: LockKind::Put,
        start_ts: sts,
        primary_key: Bytes::copy_from_slice(pk),
        primary_partition: 0,
        ttl_ms: 60_000,
        created_unix_ms: 1,
        min_commit_ts: sts + 1,
        use_async_commit: false,
        secondaries: Vec::new(),
        short_value: None,
    };

    let mut handles = Vec::new();
    // Writer 1: repeated `try_insert_tentative` + `remove_if_owned` on overlapping keys.
    {
        let lt = lt.clone();
        let stop = stop.clone();
        handles.push(std::thread::spawn(move || {
            for i in 0..800u64 {
                if stop.load(Ordering::Relaxed) { break; }
                let pk = format!("k{}", i % 8);
                let lk = encode_mvcc_lock_key(tid, tbl, pk.as_bytes());
                if let Ok(Some(_)) = lt.try_insert_tentative(lk.clone(), mk_lock(100 + i, pk.as_bytes())) {
                    let _ = lt.remove_if_owned(&lk, 100 + i);
                }
            }
        }));
    }
    // Writer 2: repeated `apply_wal_lock_op` put/delete on same shard.
    {
        let lt = lt.clone();
        let stop = stop.clone();
        handles.push(std::thread::spawn(move || {
            for i in 0..800u64 {
                if stop.load(Ordering::Relaxed) { break; }
                let pk = format!("k{}", i % 8);
                let lk = encode_mvcc_lock_key(tid, tbl, pk.as_bytes());
                let raw = mk_lock(200 + i, pk.as_bytes()).encode().unwrap();
                lt.apply_wal_lock_op(&lk, Some(&raw));
                lt.apply_wal_lock_op(&lk, None);
            }
        }));
    }
    // Writer 3: concurrent `replace_all` resetting shard with a known set of live locks.
    {
        let lt = lt.clone();
        handles.push(std::thread::spawn(move || {
            for i in 0..300u64 {
                let entries: Vec<_> = (0..4u64)
                    .map(|j| {
                        let pk = format!("k{j}");
                        (encode_mvcc_lock_key(tid, tbl, pk.as_bytes()), Arc::new(mk_lock(10 + i, pk.as_bytes())))
                    })
                    .collect();
                lt.replace_all(entries);
            }
        }));
    }
    handles.pop().unwrap().join().unwrap();
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }
    // Shard count MUST NEVER underflow (e.g. usize::MAX) and MUST stay consistent with live entries!
    let len_after = lt.len();
    assert!(len_after <= 16, "CellLockTable shard count corrupted/underflowed: {len_after}");
    // Clearing all keys via replace_all(vec![]) must leave len() == 0, and re-inserting 1 lock must be visible!
    lt.replace_all(Vec::new());
    assert_eq!(lt.len(), 0);
    let k_live = encode_mvcc_lock_key(tid, tbl, b"live");
    lt.try_insert_tentative(k_live.clone(), mk_lock(999, b"live")).unwrap();
    assert_eq!(lt.len(), 1);
    assert!(lt.get_lock(&k_live).is_some());
}

#[tokio::test]
async fn sec_cd24_gc_now_serializes_and_respects_pinned_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_cfg(dir.path());
    cfg.gc_grace_period_secs = 0;
    let p = PrimaryStorage::open(cfg).await.unwrap();
    for i in 0..4i64 {
        p.commit_batch(
            1,
            vec![WriteOp::Put {
                key: encode_row_key(1, 31, &[Datum::Int64(i)]),
                value: Bytes::from(vec![b'Z'; 128]),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
        p.flush_memtable().await.unwrap();
    }
    p.compact_now(0).await.unwrap();
    let snap_lsn = p.visible_lsn();
    p.pin_snapshot("hold-gc".into(), snap_lsn).await.unwrap();
    // Write & compact again so retired objects exist while snapshot is pinned.
    p.commit_batch(
        1,
        vec![WriteOp::Put {
            key: encode_row_key(1, 31, &[Datum::Int64(99)]),
            value: Bytes::from(vec![b'Q'; 128]),
        }],
        Durability::Sync,
    )
    .await
    .unwrap();
    p.flush_memtable().await.unwrap();
    p.compact_now(0).await.unwrap();
    let retired_before = p.current_manifest_snapshot().retired_objects.len();
    assert!(retired_before > 0);

    // Concurrent `gc_now_with_sst_grace` calls must serialize cleanly under L_GC and delete 0 objects while pinned!
    let (r1, r2) = tokio::join!(p.gc_now_with_sst_grace(0, 0), p.gc_now_with_sst_grace(0, 0));
    assert_eq!(r1.unwrap(), 0);
    assert_eq!(r2.unwrap(), 0);
    assert_eq!(p.current_manifest_snapshot().retired_objects.len(), retired_before);

    p.unpin_snapshot("hold-gc").await.unwrap();
    let deleted = p.gc_now_with_sst_grace(0, 0).await.unwrap();
    assert!(deleted >= retired_before);
    p.graceful_shutdown().await.unwrap();
}
