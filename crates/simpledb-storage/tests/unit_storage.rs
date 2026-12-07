use std::time::Duration;

use bytes::Bytes;
use simpledb_common::codec::encode_row_key;
use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
use simpledb_common::{Datum, DbError, DbResult, Durability, Lsn, TenantId};
use simpledb_storage::bloom::BloomFilter;
use simpledb_storage::{PrimaryStorage, ReplicaStorage, StorageEngine, TenantScopedStorage, WriteOp};

fn test_cfg(dir: &std::path::Path) -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: dir.to_string_lossy().into() },
        group_commit_interval_ms: 2, memtable_size_bytes: 64 * 1024, gc_grace_period_secs: 0, replica_poll_interval_ms: 20, ..StorageConfig::default()
    }
}
async fn put_one(p: &PrimaryStorage, tid: TenantId, key: Bytes, val: &'static [u8]) -> DbResult<Lsn> {
    p.commit_batch(tid, vec![WriteOp::Put { key, value: Bytes::from_static(val) }], Durability::Sync).await
}

#[test]
fn bloom_zero_false_negatives_and_low_fpr() {
    let owned: Vec<String> = (0..10_000).map(|i| format!("tenant1:row:{i:08}")).collect();
    let refs: Vec<&[u8]> = owned.iter().map(|s| s.as_bytes()).collect();
    let decoded = BloomFilter::decode(BloomFilter::build(&refs, 10).encode()).unwrap();
    for s in &owned { assert!(decoded.may_contain(s.as_bytes())); }
    let fps = (10_000..20_000).filter(|i| decoded.may_contain(format!("tenant1:row:{i:08}").as_bytes())).count();
    assert!(fps < 250, "unexpectedly high bloom FPR: {fps}/10000");
}

#[tokio::test]
async fn crash_recovery_zero_data_loss_from_wal() {
    let tmp = tempfile::tempdir().unwrap();
    let (k1, k2) = (encode_row_key(1, 1, &[Datum::Int64(101)]), encode_row_key(1, 1, &[Datum::Int64(102)]));
    { let p1 = PrimaryStorage::open(test_cfg(tmp.path())).await.unwrap(); let l1 = put_one(&p1, 1, k1.clone(), b"alice").await.unwrap(); assert!(put_one(&p1, 1, k2.clone(), b"bob").await.unwrap() > l1); }
    let p2 = PrimaryStorage::open(test_cfg(tmp.path())).await.unwrap();
    let lsn = p2.visible_lsn();
    assert_eq!((p2.get_raw(&k1, lsn).await.unwrap(), p2.get_raw(&k2, lsn).await.unwrap()), (Some(Bytes::from_static(b"alice")), Some(Bytes::from_static(b"bob"))));
    assert!(p2.writer_epoch() >= 2);
}

#[tokio::test]
async fn dual_fencing_blocks_zombie_primary() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_cfg(tmp.path());
    let (p1, k1) = (PrimaryStorage::open(cfg.clone()).await.unwrap(), encode_row_key(1, 1, &[Datum::Int64(1)]));
    put_one(&p1, 1, k1.clone(), b"v1").await.unwrap();
    let p2 = PrimaryStorage::open(cfg).await.unwrap();
    assert!(p2.writer_epoch() > p1.writer_epoch() && matches!(put_one(&p1, 1, k1.clone(), b"zombie").await, Err(DbError::WriterFenced)) && p1.is_fenced());
    let lsn = put_one(&p2, 1, k1.clone(), b"v2").await.unwrap();
    assert_eq!(p2.get_raw(&k1, lsn).await.unwrap(), Some(Bytes::from_static(b"v2")));
}

#[tokio::test]
async fn flush_compaction_mvcc_gc_and_tenant_drop() {
    let tmp = tempfile::tempdir().unwrap();
    let p = PrimaryStorage::open(test_cfg(tmp.path())).await.unwrap();
    let (t1_k, t2_k) = (encode_row_key(1, 1, &[Datum::Int64(1)]), encode_row_key(2, 1, &[Datum::Int64(1)]));
    let l1 = put_one(&p, 1, t1_k.clone(), b"old").await.unwrap();
    p.pin_snapshot("backup_v1".into(), l1).await.unwrap();
    p.flush_memtable().await.unwrap();
    let (l2, l3) = (put_one(&p, 1, t1_k.clone(), b"new").await.unwrap(), put_one(&p, 2, t2_k.clone(), b"t2").await.unwrap());
    p.flush_memtable().await.unwrap();
    p.drop_tenant(2).await.unwrap();
    let cur = p.visible_lsn();
    p.compact_now(cur).await.unwrap();
    // P1-14 / INV-NEW-03: historical snapshot at `l3 < drop_lsn` still sees tenant 2; `cur >= drop_lsn` sees None!
    assert_eq!(
        (p.get_raw(&t1_k, l1).await.unwrap(), p.get_raw(&t1_k, l2).await.unwrap(), p.get_raw(&t2_k, l3).await.unwrap(), p.get_raw(&t2_k, cur).await.unwrap()),
        (Some(Bytes::from_static(b"old")), Some(Bytes::from_static(b"new")), Some(Bytes::from_static(b"t2")), None),
    );
    assert!(TenantScopedStorage::new(p, 1).get(&t2_k, cur).await.is_err());
}

#[tokio::test]
async fn replica_hybrid_push_and_opendal_pull_sync() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_cfg(tmp.path());
    let (primary, replica) = (PrimaryStorage::open(cfg.clone()).await.unwrap(), ReplicaStorage::open(cfg).await.unwrap());
    let (mut rx, k, k2) = (primary.subscribe_replication(), encode_row_key(1, 1, &[Datum::Int64(42)]), encode_row_key(1, 1, &[Datum::Int64(43)]));
    let lsn = put_one(&primary, 1, k.clone(), b"fast-push").await.unwrap();
    assert_eq!(replica.apply_pushed_wal(rx.recv().await.unwrap().inline_wal_bytes.unwrap()).await.unwrap(), lsn);
    assert_eq!(replica.get_raw(&k, lsn).await.unwrap(), Some(Bytes::from_static(b"fast-push")));
    let lsn2 = put_one(&primary, 1, k2.clone(), b"pull-fallback").await.unwrap();
    let synced = replica.wait_for_lsn(lsn2, Duration::from_secs(2)).await.unwrap();
    assert!(synced >= lsn2 && replica.get_raw(&k2, synced).await.unwrap() == Some(Bytes::from_static(b"pull-fallback")));
}

#[tokio::test]
async fn tenant_storage_bytes_survives_flush_compact_and_cold_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_cfg(tmp.path());
    let (k1, k2, k3) = (encode_row_key(1, 1, &[Datum::Int64(1)]), encode_row_key(1, 1, &[Datum::Int64(2)]), encode_row_key(2, 1, &[Datum::Int64(1)]));
    let (expected_t1, expected_t2) = ((k1.len() + 100 + k2.len() + 200) as u64, (k3.len() + 150) as u64);
    {
        let p1 = PrimaryStorage::open(cfg.clone()).await.unwrap();
        p1.commit_batch(1, vec![WriteOp::Put { key: k1.clone(), value: Bytes::from(vec![b'a'; 100]) }], Durability::Sync).await.unwrap();
        p1.flush_memtable().await.unwrap();
        p1.commit_batch(1, vec![WriteOp::Put { key: k2.clone(), value: Bytes::from(vec![b'b'; 200]) }], Durability::Sync).await.unwrap();
        p1.commit_batch(2, vec![WriteOp::Put { key: k3.clone(), value: Bytes::from(vec![b'c'; 150]) }], Durability::Sync).await.unwrap();
        assert_eq!((p1.tenant_storage_bytes(1), p1.tenant_storage_bytes(2)), (expected_t1, expected_t2));
        p1.compact_now(p1.visible_lsn()).await.unwrap();
        assert_eq!((p1.tenant_storage_bytes(1), p1.tenant_storage_bytes(2)), (expected_t1, expected_t2));
    }
    let p2 = PrimaryStorage::open(cfg.clone()).await.unwrap();
    assert_eq!((p2.tenant_storage_bytes(1), p2.tenant_storage_bytes(2)), (expected_t1, expected_t2));
    let rep = ReplicaStorage::open(cfg).await.unwrap();
    assert_eq!((rep.tenant_storage_bytes(1), rep.tenant_storage_bytes(2)), (expected_t1, expected_t2));
    p2.drop_tenant(2).await.unwrap();
    assert_eq!((p2.tenant_storage_bytes(2), p2.tenant_storage_bytes(1)), (0, expected_t1));
}
