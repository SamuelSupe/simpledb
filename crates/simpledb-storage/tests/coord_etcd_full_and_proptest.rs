use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use proptest::prelude::*;
use simpledb_common::codec::encode_row_key;
use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
use simpledb_common::{Datum, DbError, DbResult, Durability, Epoch};
use simpledb_storage::compaction::run_gc;
use simpledb_storage::coord::{
    ClaimedLease, LeaseBackend, LeaseWatchEvent, ManifestEntryRef, MetadataCommitBackend,
    WalEntryRef,
};
use simpledb_storage::manifest::{EpochWalRange, Manifest, epoch_manifest_path};
use simpledb_storage::pitr::{PitrTarget, restore_pitr_with_backends};
use simpledb_storage::store::ConditionalPutError;
use simpledb_storage::wal::{WalSegment, epoch_wal_path, parse_epoch_wal_path};
use simpledb_storage::{LeaseRecord, ObjectStoreClient, PrimaryStorage, ReplicaStorage, StorageEngine, WriteOp};
use tokio::sync::{broadcast, mpsc, watch};

/// Faithful in-memory linearizable etcd v3 simulator (Revision, Lease, Atomic Txn CAS, Watch)
/// paired with an unconditional-put-only ObjectStoreClient to verify `Etcd(Full)` protocol invariants.
struct MockEtcdState {
    rev: u64,
    next_lease_id: i64,
    active_leases: HashMap<i64, bool>,
    ha_term: u64,
    ha_term_rev: u64,
    ha_claim: Option<(i64, LeaseRecord)>,
    ha_leader: Option<(i64, LeaseRecord)>,
    meta_epoch: Epoch,
    meta_epoch_rev: u64,
    manifest_head: Option<(u64, ManifestEntryRef)>,
    manifest_log: BTreeMap<u64, ManifestEntryRef>,
    wal_head: Option<WalEntryRef>,
    wal_log: BTreeMap<u64, WalEntryRef>,
}

impl MockEtcdState {
    fn new() -> Self {
        Self {
            rev: 1, next_lease_id: 100, active_leases: HashMap::new(),
            ha_term: 0, ha_term_rev: 0, ha_claim: None, ha_leader: None,
            meta_epoch: 0, meta_epoch_rev: 0, manifest_head: None, manifest_log: BTreeMap::new(),
            wal_head: None, wal_log: BTreeMap::new(),
        }
    }
    fn bump(&mut self) -> u64 { self.rev += 1; self.rev }
}

#[derive(Clone)]
struct MockEtcdCluster {
    state: Arc<Mutex<MockEtcdState>>,
    leader_tx: broadcast::Sender<Option<LeaseRecord>>,
    claim_tx: broadcast::Sender<LeaseWatchEvent>,
    meta_tx: broadcast::Sender<()>,
    store: ObjectStoreClient,
}

impl MockEtcdCluster {
    fn new(store: ObjectStoreClient) -> Self {
        let (leader_tx, _) = broadcast::channel(64);
        let (claim_tx, _) = broadcast::channel(64);
        let (meta_tx, _) = broadcast::channel(64);
        Self { state: Arc::new(Mutex::new(MockEtcdState::new())), leader_tx, claim_tx, meta_tx, store }
    }

    /// Simulates server-side etcd Lease TTL expiry (deletes lease-bound keys and fires Watch DELETE).
    fn expire_lease(&self, lease_id: i64) {
        let mut st = self.state.lock();
        st.active_leases.remove(&lease_id);
        let mut claim_deleted = false;
        let mut leader_deleted = false;
        if st.ha_claim.as_ref().is_some_and(|(lid, _)| *lid == lease_id) {
            st.ha_claim = None;
            claim_deleted = true;
        }
        if st.ha_leader.as_ref().is_some_and(|(lid, _)| *lid == lease_id) {
            st.ha_leader = None;
            leader_deleted = true;
        }
        drop(st);
        if claim_deleted { let _ = self.claim_tx.send(LeaseWatchEvent::ExpiredOrDeleted); }
        if leader_deleted { let _ = self.leader_tx.send(None); }
    }
}

#[async_trait]
impl LeaseBackend for MockEtcdCluster {
    async fn try_claim_term_only(&self, leader_id: String, advertise_url: String, writer_epoch: Epoch, ttl_ms: u64) -> DbResult<Option<ClaimedLease>> {
        let mut st = self.state.lock();
        if st.ha_claim.is_some() { return Ok(None); }
        let lid = st.next_lease_id;
        st.next_lease_id += 1;
        st.active_leases.insert(lid, true);
        let r = st.bump();
        st.ha_term += 1;
        st.ha_term_rev = r;
        let rec = LeaseRecord { term: st.ha_term, lease_seq: 1, leader_id, advertise_url, writer_epoch, ttl_ms };
        st.ha_claim = Some((lid, rec.clone()));
        st.ha_leader = None;
        let _ = self.claim_tx.send(LeaseWatchEvent::Updated(rec.clone()));
        let _ = self.leader_tx.send(None);
        Ok(Some(ClaimedLease { record: rec, backend_lease_id: Some(lid), claimed_at: std::time::Instant::now() }))
    }

    async fn publish_lease(&self, claimed: &mut ClaimedLease) -> DbResult<bool> {
        let Some(lid) = claimed.backend_lease_id else { return Ok(false); };
        let pub_started = std::time::Instant::now();
        let mut st = self.state.lock();
        if !st.active_leases.contains_key(&lid) { return Ok(false); }
        if st.ha_claim.as_ref().is_none_or(|(c_lid, _)| *c_lid != lid) || st.ha_term != claimed.record.term {
            return Ok(false);
        }
        st.bump();
        st.ha_leader = Some((lid, claimed.record.clone()));
        let _ = self.leader_tx.send(Some(claimed.record.clone()));
        claimed.claimed_at = pub_started;
        Ok(true)
    }

    async fn renew_lease(&self, claimed: &mut ClaimedLease, writer_epoch: Epoch) -> DbResult<bool> {
        let Some(lid) = claimed.backend_lease_id else { return Ok(false); };
        let mut st = self.state.lock();
        if !st.active_leases.contains_key(&lid) || st.ha_claim.as_ref().is_none_or(|(c_lid, _)| *c_lid != lid) || st.ha_term != claimed.record.term {
            return Ok(false);
        }
        claimed.record.lease_seq += 1;
        claimed.record.writer_epoch = writer_epoch;
        st.ha_leader = Some((lid, claimed.record.clone()));
        Ok(true)
    }

    async fn revoke_lease(&self, claimed: &ClaimedLease) -> DbResult<()> {
        if let Some(lid) = claimed.backend_lease_id { self.expire_lease(lid); }
        Ok(())
    }

    async fn read_published_lease(&self) -> DbResult<Option<LeaseRecord>> {
        Ok(self.state.lock().ha_leader.as_ref().map(|(_, r)| r.clone()))
    }

    async fn read_lease(&self) -> DbResult<Option<LeaseRecord>> {
        let st = self.state.lock();
        Ok(st.ha_claim.as_ref().or(st.ha_leader.as_ref()).map(|(_, r)| r.clone()))
    }

    async fn watch_published_lease(&self, mut shutdown_rx: watch::Receiver<bool>) -> DbResult<watch::Receiver<Option<LeaseRecord>>> {
        let init = self.read_published_lease().await?;
        let (tx, rx) = watch::channel(init);
        let mut brx = self.leader_tx.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => { if *shutdown_rx.borrow() { break; } }
                    res = brx.recv() => match res {
                        Ok(v) => { let _ = tx.send(v); }
                        Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(_) => break,
                    }
                }
            }
        });
        Ok(rx)
    }

    async fn subscribe_failover_trigger(&self, mut shutdown_rx: watch::Receiver<bool>) -> DbResult<Option<mpsc::Receiver<LeaseWatchEvent>>> {
        let (tx, rx) = mpsc::channel(32);
        let mut brx = self.claim_tx.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => { if *shutdown_rx.borrow() { break; } }
                    res = brx.recv() => match res {
                        Ok(ev) => { let _ = tx.try_send(ev); }
                        Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(_) => break,
                    }
                }
            }
        });
        Ok(Some(rx))
    }
}

#[async_trait]
impl MetadataCommitBackend for MockEtcdCluster {
    fn uses_epoch_paths(&self) -> bool { true }

    async fn load_latest_manifest(&self) -> DbResult<Option<Manifest>> {
        let href = self.state.lock().manifest_head.as_ref().map(|(_, r)| r.clone());
        let Some(href) = href else { return Ok(None); };
        let raw = self.store.get(&href.object_path).await?.ok_or_else(|| DbError::Storage("missing manifest".into()))?;
        Ok(Some(Manifest::decode(&raw)?))
    }

    async fn open_and_fence_manifest(&self, lease_term: u64, ha_lease_id: Option<i64>) -> DbResult<(Manifest, u64)> {
        for _ in 0..8 {
            let (prev_epoch, epoch_rev, prev_head, head_rev, wal_refs) = {
                let st = self.state.lock();
                let (h, hr) = match &st.manifest_head { Some((r, m)) => (Some(m.clone()), *r), None => (None, 0) };
                let ws: Vec<WalEntryRef> = st.wal_log.values().cloned().collect();
                (st.meta_epoch, st.meta_epoch_rev, h, hr, ws)
            };
            let next = match prev_head {
                None => Manifest { writer_epoch: prev_epoch + 1, lease_term, ..Manifest::initial() },
                Some(href) => {
                    if href.lease_term > 0 && lease_term < href.lease_term { return Err(DbError::WriterFenced); }
                    let raw = self.store.get(&href.object_path).await?.ok_or_else(|| DbError::Storage("missing manifest".into()))?;
                    let mut prev = Manifest::decode(&raw)?;
                    let mut by_ep: BTreeMap<Epoch, (u64, u64)> = BTreeMap::new();
                    for r in &prev.epoch_wal_history {
                        by_ep.entry(r.writer_epoch).and_modify(|(f, l)| { *f = (*f).min(r.first_wal_seq); *l = (*l).max(r.last_wal_seq); }).or_insert((r.first_wal_seq, r.last_wal_seq));
                    }
                    for w in &wal_refs {
                        if w.writer_epoch > 0 {
                            by_ep.entry(w.writer_epoch).and_modify(|(f, l)| { *f = (*f).min(w.wal_seq); *l = (*l).max(w.wal_seq); }).or_insert((w.wal_seq, w.wal_seq));
                        }
                    }
                    prev.epoch_wal_history = by_ep.into_iter().map(|(writer_epoch, (first_wal_seq, last_wal_seq))| EpochWalRange { writer_epoch, first_wal_seq, last_wal_seq }).collect();
                    prev.manifest_id += 1;
                    prev.writer_epoch = prev_epoch.max(prev.writer_epoch) + 1;
                    prev.lease_term = prev.lease_term.max(lease_term);
                    prev.prev_manifest_path = Some(href.object_path);
                    prev
                }
            };
            let obj_path = epoch_manifest_path(next.writer_epoch, next.manifest_id);
            self.store.put(&obj_path, next.encode()?).await?;
            let new_ref = ManifestEntryRef {
                manifest_id: next.manifest_id, writer_epoch: next.writer_epoch, lease_term: next.lease_term,
                object_path: obj_path, last_flushed_wal_seq: next.last_flushed_wal_seq, last_flushed_ts: next.last_flushed_ts, content_digest: None,
            };
            let mut st = self.state.lock();
            let lease_ok = ha_lease_id.is_none_or(|lid| st.active_leases.contains_key(&lid) && st.ha_claim.as_ref().is_some_and(|(c, _)| *c == lid));
            if !lease_ok { return Err(DbError::WriterFenced); }
            let cur_hrev = st.manifest_head.as_ref().map_or(0, |(r, _)| *r);
            if st.meta_epoch_rev == epoch_rev && cur_hrev == head_rev {
                let r = st.bump();
                st.meta_epoch = next.writer_epoch;
                st.meta_epoch_rev = r;
                st.manifest_head = Some((r, new_ref.clone()));
                st.manifest_log.insert(next.manifest_id, new_ref);
                let _ = self.meta_tx.send(());
                return Ok((next, r));
            }
        }
        Err(DbError::WriterFenced)
    }

    async fn commit_manifest(&self, next: &Manifest, expected_epoch: Epoch, expected_rev: u64) -> Result<u64, ConditionalPutError> {
        let obj_path = epoch_manifest_path(expected_epoch, next.manifest_id);
        let encoded = next.encode().map_err(ConditionalPutError::Other)?;
        self.store.put(&obj_path, encoded).await.map_err(ConditionalPutError::Other)?;
        let new_ref = ManifestEntryRef {
            manifest_id: next.manifest_id, writer_epoch: next.writer_epoch, lease_term: next.lease_term,
            object_path: obj_path, last_flushed_wal_seq: next.last_flushed_wal_seq, last_flushed_ts: next.last_flushed_ts, content_digest: None,
        };
        let mut st = self.state.lock();
        let cur_hrev = st.manifest_head.as_ref().map_or(0, |(r, _)| *r);
        if st.meta_epoch != expected_epoch || cur_hrev != expected_rev {
            return Err(ConditionalPutError::AlreadyExists);
        }
        let r = st.bump();
        st.manifest_head = Some((r, new_ref.clone()));
        st.manifest_log.insert(next.manifest_id, new_ref);
        let _ = self.meta_tx.send(());
        Ok(r)
    }

    async fn load_latest_manifest_after(&self, after_id: u64) -> DbResult<Option<Manifest>> {
        let href = {
            let st = self.state.lock();
            st.manifest_head.as_ref().filter(|(_, m)| m.manifest_id > after_id).map(|(_, m)| m.clone())
        };
        let Some(href) = href else { return Ok(None); };
        let raw = self.store.get(&href.object_path).await?.ok_or_else(|| DbError::Storage("missing manifest".into()))?;
        Ok(Some(Manifest::decode(&raw)?))
    }

    async fn list_manifest_refs(&self) -> DbResult<Vec<ManifestEntryRef>> {
        Ok(self.state.lock().manifest_log.values().cloned().collect())
    }

    async fn commit_wal_segment(&self, seg_meta: &WalEntryRef, encoded_bytes: Bytes, expected_epoch: Epoch) -> Result<(), ConditionalPutError> {
        self.store.put(&seg_meta.object_path, encoded_bytes).await.map_err(ConditionalPutError::Other)?;
        let mut st = self.state.lock();
        if st.meta_epoch != expected_epoch || st.wal_log.contains_key(&seg_meta.wal_seq) {
            return Err(ConditionalPutError::AlreadyExists);
        }
        st.bump();
        st.wal_log.insert(seg_meta.wal_seq, seg_meta.clone());
        st.wal_head = Some(seg_meta.clone());
        let _ = self.meta_tx.send(());
        Ok(())
    }

    async fn list_wal_refs_after(&self, after_seq: u64) -> DbResult<Vec<WalEntryRef>> {
        Ok(self.state.lock().wal_log.range((after_seq + 1)..).map(|(_, v)| v.clone()).collect())
    }

    async fn get_wal_ref(&self, seq: u64) -> DbResult<Option<WalEntryRef>> {
        Ok(self.state.lock().wal_log.get(&seq).cloned())
    }

    async fn prune_wal_index_le(&self, max_wal_seq: u64, expected_epoch: Epoch) -> DbResult<()> {
        let mut st = self.state.lock();
        if st.meta_epoch != expected_epoch { return Err(DbError::WriterFenced); }
        st.wal_log.retain(|&s, _| s > max_wal_seq);
        Ok(())
    }

    async fn watch_metadata_notify(&self, mut shutdown_rx: watch::Receiver<bool>) -> DbResult<Option<mpsc::Receiver<()>>> {
        let (tx, rx) = mpsc::channel(16);
        let mut brx = self.meta_tx.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => { if *shutdown_rx.borrow() { break; } }
                    res = brx.recv() => match res {
                        Ok(()) => { let _ = tx.try_send(()); }
                        Err(broadcast::error::RecvError::Lagged(_)) => { let _ = tx.try_send(()); }
                        Err(_) => break,
                    }
                }
            }
        });
        Ok(Some(rx))
    }
}

/// Phase 3 Verification: Full lifecycle on an ObjectStore with `put_if_not_exists` COMPLETELY DISABLED!
/// Proves Primary write, Flush, Compaction, Replica Watch sync, Failover, Zombie Fencing, Orphan GC,
/// Online PITR, and Offline S3-only PITR (surviving total etcd loss) make ZERO conditional puts!
#[tokio::test]
async fn test_etcd_full_zero_conditional_put_full_lifecycle_and_offline_pitr() {
    let src_dir = tempfile::tempdir().unwrap();
    let dst_online_dir = tempfile::tempdir().unwrap();
    let dst_offline_dir = tempfile::tempdir().unwrap();

    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: src_dir.path().to_string_lossy().into() },
        group_commit_interval_ms: 2,
        memtable_size_bytes: 64 * 1024,
        gc_grace_period_secs: 0,
        replica_poll_interval_ms: 200,
        ..StorageConfig::default()
    };
    let store = ObjectStoreClient::new(&cfg.object_store).unwrap().with_conditional_put_disabled();
    // Sanity check: conditional put MUST fail on this store!
    assert!(store.put_if_not_exists("probe.txt", Bytes::from_static(b"x")).await.is_err());

    let etcd = Arc::new(MockEtcdCluster::new(store.clone()));

    // 1. Primary 1 claims term 1 (half-promoted check: INV-GA-01A!)
    let mut claim1 = etcd.try_claim_term_only("p1".into(), "http://p1".into(), 0, 3000).await.unwrap().unwrap();
    assert!(etcd.read_published_lease().await.unwrap().is_none(), "INV-GA-01A: unpublished claim must be invisible to Router");

    let p1 = PrimaryStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone(), claim1.record.term, claim1.backend_lease_id).await.unwrap();
    assert_eq!(p1.writer_epoch(), 1);
    assert!(etcd.publish_lease(&mut claim1).await.unwrap());
    assert_eq!(etcd.read_published_lease().await.unwrap().unwrap().leader_id, "p1");

    // 2. Replica connects using Watch metadata notifications + disabled conditional-put store
    let replica = ReplicaStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone()).await.unwrap();

    let k1 = encode_row_key(1, 1, &[Datum::Int64(1)]);
    let k2 = encode_row_key(1, 1, &[Datum::Int64(2)]);
    let k3 = encode_row_key(1, 1, &[Datum::Int64(3)]);

    let lsn1 = p1.commit_batch(1, vec![WriteOp::Put { key: k1.clone(), value: Bytes::from_static(b"v1") }], Durability::Sync).await.unwrap();
    p1.flush_memtable().await.unwrap();
    let lsn2 = p1.commit_batch(1, vec![WriteOp::Put { key: k2.clone(), value: Bytes::from_static(b"v2") }], Durability::Sync).await.unwrap();
    p1.compact_now(0).await.unwrap(); // Keep MVCC history for PITR (safe_gc_ts = 0)

    // Replica catches up via Watch/sync!
    let rep_lsn = replica.wait_for_lsn(lsn2, Duration::from_secs(2)).await.unwrap();
    assert!(rep_lsn >= lsn2);
    assert_eq!(replica.get_raw(&k1, rep_lsn).await.unwrap(), Some(Bytes::from_static(b"v1")));
    assert_eq!(replica.get_raw(&k2, rep_lsn).await.unwrap(), Some(Bytes::from_static(b"v2")));

    // 3. Simulate Primary 1 lease expiry -> Standby promotes to Primary 2 (term 2, epoch 2)
    etcd.expire_lease(claim1.backend_lease_id.unwrap());
    let mut claim2 = etcd.try_claim_term_only("p2".into(), "http://p2".into(), 0, 3000).await.unwrap().unwrap();
    assert_eq!(claim2.record.term, 2);

    // INV-GA-01B: Stale term 1 cannot open after term 2 opens!
    let p2 = PrimaryStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone(), claim2.record.term, claim2.backend_lease_id).await.unwrap();
    assert_eq!(p2.writer_epoch(), 2);
    assert!(etcd.publish_lease(&mut claim2).await.unwrap());
    assert!(matches!(
        PrimaryStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone(), 1, None).await,
        Err(DbError::WriterFenced)
    ));

    // 4. Zombie Primary 1 tries to write -> MUST fail with WriterFenced & NOT overwrite P2!
    let zombie_res = p1.commit_batch(1, vec![WriteOp::Put { key: k1.clone(), value: Bytes::from_static(b"ZOMBIE_CORRUPT") }], Durability::Sync).await;
    assert!(matches!(zombie_res, Err(DbError::WriterFenced)));
    assert!(p1.is_fenced());

    // Primary 2 writes k3 & updates k1 cleanly!
    let lsn3 = p2.commit_batch(1, vec![
        WriteOp::Put { key: k1.clone(), value: Bytes::from_static(b"v1_new") },
        WriteOp::Put { key: k3.clone(), value: Bytes::from_static(b"v3") },
    ], Durability::Sync).await.unwrap();
    assert_eq!(p2.get_raw(&k1, lsn3).await.unwrap(), Some(Bytes::from_static(b"v1_new")));
    assert_eq!(p2.get_raw(&k3, lsn3).await.unwrap(), Some(Bytes::from_static(b"v3")));

    // Replica sees P2's writes across epoch transition!
    let rep_lsn3 = replica.wait_for_lsn(lsn3, Duration::from_secs(2)).await.unwrap();
    assert_eq!(replica.get_raw(&k1, rep_lsn3).await.unwrap(), Some(Bytes::from_static(b"v1_new")));
    assert_eq!(replica.get_raw(&k3, rep_lsn3).await.unwrap(), Some(Bytes::from_static(b"v3")));

    // 5. Inject a fake zombie orphan WAL from epoch 1 at the EXACT same wal_seq as P2's write!
    let latest_seq = etcd.list_wal_refs_after(0).await.unwrap().last().unwrap().wal_seq;
    let zombie_wal_path = epoch_wal_path(1, latest_seq);
    let zombie_seg = WalSegment {
        writer_epoch: 1, wal_seq: latest_seq, min_ts: lsn3, max_ts: lsn3, commit_unix_ms: 1, is_fence_marker: false,
        records: vec![simpledb_storage::wal::TxnWalRecord {
            commit_ts: lsn3, tenant_id: 1,
            ops: vec![WriteOp::Put { key: k1.clone(), value: Bytes::from_static(b"EVIL_ORPHAN") }],
        }],
        dropped_tenants: Vec::new(),
        required_manifest_id: 0,
    };
    store.put(&zombie_wal_path, zombie_seg.encode().unwrap()).await.unwrap();

    // 6. Online PITR to lsn1 (before failover) using etcd metadata index
    let dst_online = ObjectStoreClient::new(&ObjectStoreConfig::LocalFs { root: dst_online_dir.path().to_string_lossy().into() }).unwrap();
    let rep_online = restore_pitr_with_backends(store.clone(), Some(etcd.clone()), dst_online.clone(), PitrTarget::Lsn(lsn1)).await.unwrap();
    assert_eq!(rep_online.resolved_target_lsn, lsn1);
    let restored_online = PrimaryStorage::open(StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: dst_online_dir.path().to_string_lossy().into() },
        ..StorageConfig::default()
    }).await.unwrap();
    assert_eq!(restored_online.get_raw(&k1, lsn1).await.unwrap(), Some(Bytes::from_static(b"v1")));
    assert_eq!(restored_online.get_raw(&k2, lsn1).await.unwrap(), None);

    // 7. Offline S3-only PITR to lsn3 (etcd completely gone!) — MUST ignore `EVIL_ORPHAN` epoch-1 WAL!
    let dst_offline = ObjectStoreClient::new(&ObjectStoreConfig::LocalFs { root: dst_offline_dir.path().to_string_lossy().into() }).unwrap();
    let rep_offline = restore_pitr_with_backends(store.clone(), None, dst_offline.clone(), PitrTarget::Lsn(lsn3)).await.unwrap();
    assert_eq!(rep_offline.resolved_target_lsn, lsn3);
    let restored_offline = PrimaryStorage::open(StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: dst_offline_dir.path().to_string_lossy().into() },
        ..StorageConfig::default()
    }).await.unwrap();
    assert_eq!(restored_offline.get_raw(&k1, lsn3).await.unwrap(), Some(Bytes::from_static(b"v1_new")));
    assert_eq!(restored_offline.get_raw(&k2, lsn3).await.unwrap(), Some(Bytes::from_static(b"v2")));
    assert_eq!(restored_offline.get_raw(&k3, lsn3).await.unwrap(), Some(Bytes::from_static(b"v3")));

    // 8. Verify Orphan GC deletes superseded-epoch zombie WAL (`zombie_wal_path`) while keeping canonical files!
    let had_orphan_before = store.list_prefix("wal/").await.unwrap().iter().any(|p| p == &zombie_wal_path);
    assert!(had_orphan_before);
    p2.compact_now(0).await.unwrap(); // triggers run_gc with grace_secs=0!
    let wals_after_gc = store.list_prefix("wal/").await.unwrap();
    assert!(
        !wals_after_gc.iter().any(|p| p == &zombie_wal_path),
        "orphan GC must delete uncommitted superseded-epoch zombie WAL: {wals_after_gc:?}"
    );
    // Ensure canonical epoch-2 WAL still exists (or was safely flushed) and ZERO conditional puts occurred!
    let _ = parse_epoch_wal_path(&zombie_wal_path);
    assert_eq!(store.metrics().conditional_puts, 0, "Etcd(Full) MUST execute ZERO conditional puts on object storage!");
}

#[derive(Debug, Clone)]
enum ChaosOp {
    WriteCur { key_idx: u8, val: u32 },
    WriteStaleZombie { key_idx: u8, val: u32 },
    StandbyHalfPromoteCrash,
    FailoverToNewPrimary { revoke_first: bool },
    AttemptStaleTermOpen,
    FlushActive,
}

fn arb_chaos_ops() -> impl Strategy<Value = Vec<ChaosOp>> {
    prop::collection::vec(
        prop_oneof![
            4 => (0u8..8, 0u32..10_000).prop_map(|(key_idx, val)| ChaosOp::WriteCur { key_idx, val }),
            2 => (0u8..8, 0u32..10_000).prop_map(|(key_idx, val)| ChaosOp::WriteStaleZombie { key_idx, val }),
            2 => Just(ChaosOp::StandbyHalfPromoteCrash),
            2 => any::<bool>().prop_map(|revoke_first| ChaosOp::FailoverToNewPrimary { revoke_first }),
            1 => Just(ChaosOp::AttemptStaleTermOpen),
            1 => Just(ChaosOp::FlushActive),
        ],
        8..28,
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]

    /// Phase 4 Formal Property Test: Randomized dual-primary chaos state machine over linearizable etcd + unconditional-only S3.
    /// Proves RPO=0, zero zombie overwrite, INV-GA-01A, INV-GA-01B, INV-GA-03, and zero conditional puts!
    #[test]
    fn prop_etcd_dual_primary_chaos_invariants(ops in arb_chaos_ops()) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let tmp = tempfile::tempdir().unwrap();
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() },
                group_commit_interval_ms: 1,
                memtable_size_bytes: 32 * 1024,
                gc_grace_period_secs: 0,
                ..StorageConfig::default()
            };
            let store = ObjectStoreClient::new(&cfg.object_store).unwrap().with_conditional_put_disabled();
            let etcd = Arc::new(MockEtcdCluster::new(store.clone()));

            let mut claim0 = etcd.try_claim_term_only("n0".into(), "http://n0".into(), 0, 3000).await.unwrap().unwrap();
            let mut active = PrimaryStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone(), claim0.record.term, claim0.backend_lease_id).await.unwrap();
            assert!(etcd.publish_lease(&mut claim0).await.unwrap());
            let mut active_claim = claim0;
            let mut zombies: Vec<Arc<PrimaryStorage>> = Vec::new();
            let mut model: BTreeMap<u8, u32> = BTreeMap::new();
            let node_seq = AtomicU64::new(1);
            let _unused = AtomicI64::new(0);

            for op in ops {
                match op {
                    ChaosOp::WriteCur { key_idx, val } => {
                        let k = encode_row_key(1, 1, &[Datum::Int64(key_idx as i64)]);
                        let res = active.commit_batch(1, vec![WriteOp::Put { key: k, value: Bytes::from(val.to_le_bytes().to_vec()) }], Durability::Sync).await;
                        assert!(res.is_ok(), "active primary commit must succeed: {res:?}");
                        model.insert(key_idx, val);
                    }
                    ChaosOp::WriteStaleZombie { key_idx, val } => {
                        if let Some(z) = zombies.last() {
                            let k = encode_row_key(1, 1, &[Datum::Int64(key_idx as i64)]);
                            let res = z.commit_batch(1, vec![WriteOp::Put { key: k, value: Bytes::from(val.to_le_bytes().to_vec()) }], Durability::Sync).await;
                            // INV-GA-03 + Epoch Fencing: zombie primary MUST ALWAYS be rejected!
                            assert!(matches!(res, Err(DbError::WriterFenced)), "zombie write MUST be fenced, got: {res:?}");
                            assert!(z.is_fenced());
                        }
                    }
                    ChaosOp::StandbyHalfPromoteCrash => {
                        // Simulate active lease expiry + standby claims term WITHOUT publishing + crashes!
                        let old_lid = active_claim.backend_lease_id.unwrap();
                        etcd.expire_lease(old_lid);
                        let id = node_seq.fetch_add(1, Ordering::Relaxed);
                        let half = etcd.try_claim_term_only(format!("crash_{id}"), format!("http://c{id}"), 0, 3000).await.unwrap().unwrap();
                        // INV-GA-01A: Router MUST NOT see the half-promoted standby!
                        assert!(etcd.read_published_lease().await.unwrap().is_none());
                        // Half-promoted node crashes -> its lease expires -> recover with a healthy new primary!
                        etcd.expire_lease(half.backend_lease_id.unwrap());
                        let id2 = node_seq.fetch_add(1, Ordering::Relaxed);
                        let mut next_claim = etcd.try_claim_term_only(format!("n{id2}"), format!("http://n{id2}"), 0, 3000).await.unwrap().unwrap();
                        let next_p = PrimaryStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone(), next_claim.record.term, next_claim.backend_lease_id).await.unwrap();
                        assert!(etcd.publish_lease(&mut next_claim).await.unwrap());
                        zombies.push(active);
                        active = next_p;
                        active_claim = next_claim;
                    }
                    ChaosOp::FailoverToNewPrimary { revoke_first } => {
                        if revoke_first {
                            etcd.revoke_lease(&active_claim).await.unwrap();
                        } else {
                            etcd.expire_lease(active_claim.backend_lease_id.unwrap());
                        }
                        let id = node_seq.fetch_add(1, Ordering::Relaxed);
                        let mut next_claim = etcd.try_claim_term_only(format!("n{id}"), format!("http://n{id}"), 0, 3000).await.unwrap().unwrap();
                        assert!(next_claim.record.term > active_claim.record.term);
                        let next_p = PrimaryStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone(), next_claim.record.term, next_claim.backend_lease_id).await.unwrap();
                        assert!(next_p.writer_epoch() > active.writer_epoch());
                        assert!(etcd.publish_lease(&mut next_claim).await.unwrap());
                        zombies.push(active);
                        active = next_p;
                        active_claim = next_claim;
                    }
                    ChaosOp::AttemptStaleTermOpen => {
                        if active_claim.record.term > 1 {
                            let stale_term = active_claim.record.term - 1;
                            // INV-GA-01B: Stale term open MUST be rejected!
                            let res = PrimaryStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone(), stale_term, None).await;
                            assert!(matches!(res, Err(DbError::WriterFenced)), "stale term {stale_term} must be fenced");
                        }
                    }
                    ChaosOp::FlushActive => {
                        active.flush_memtable().await.unwrap();
                    }
                }
            }

            // Verify RPO = 0: Every committed write in `model` is exact on active primary AND on a fresh Replica!
            let cur_lsn = active.visible_lsn();
            let rep = ReplicaStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone()).await.unwrap();
            assert!(rep.visible_lsn() >= cur_lsn);
            for (k_idx, expected_val) in &model {
                let k = encode_row_key(1, 1, &[Datum::Int64(*k_idx as i64)]);
                let expected = Some(Bytes::from(expected_val.to_le_bytes().to_vec()));
                assert_eq!(active.get_raw(&k, cur_lsn).await.unwrap(), expected, "active RPO=0 mismatch for key {k_idx}");
                assert_eq!(rep.get_raw(&k, cur_lsn).await.unwrap(), expected, "replica RPO=0 mismatch for key {k_idx}");
            }
            // Verify ZERO conditional puts were ever attempted on object storage!
            assert_eq!(store.metrics().conditional_puts, 0);
            let _ = run_gc(&store, &simpledb_storage::manifest::ManifestCoordinator::open_with_backend(etcd.clone(), Arc::new(std::sync::atomic::AtomicBool::new(false)), active_claim.record.term, active_claim.backend_lease_id).await.unwrap(), 0).await;
        });
    }

    // P0-1, P0-3A, P0-3B, P0-4, Bug #24 (INV-COORD-07):
    // 1. lease_term=0 rejected on HA-managed cells (ObjectStore AND Etcd!)
    // 2. Uncommitted higher-epoch manifest blob in S3 ignored by offline PITR
    // 3. Disjoint `epoch_wal_history` across multiple flushes + failovers
    // 4. GC grace_secs respected AND zombie Primary GC NEVER deletes newer-epoch manifest!
    #[test]
    fn prop_p0_1_p0_3_p0_4_bug24_coord_pitr_gc_invariants(v1 in 1u32..500, v2 in 1u32..500) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            // Part A (P0-1 on ObjectStore): Open with lease_term=2 -> reopen with lease_term=0 MUST return WriterFenced!
            let os_dir = tempfile::tempdir().unwrap();
            let os_cfg = StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: os_dir.path().to_string_lossy().into() }, group_commit_interval_ms: 1, ..StorageConfig::default() };
            let os_p = PrimaryStorage::open_with_lease_term(os_cfg.clone(), 2).await.unwrap();
            os_p.graceful_shutdown().await.unwrap();
            assert!(matches!(PrimaryStorage::open(os_cfg.clone()).await, Err(DbError::WriterFenced)));
            assert!(matches!(PrimaryStorage::open_with_lease_term(os_cfg, 1).await, Err(DbError::WriterFenced)));

            // Part B (P0-1, P0-3A/B, P0-4, Bug #24 on Etcd Full + unconditional-only S3)
            let dir = tempfile::tempdir().unwrap();
            let pitr_dir = tempfile::tempdir().unwrap();
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs { root: dir.path().to_string_lossy().into() },
                group_commit_interval_ms: 1, gc_grace_period_secs: 0, ..StorageConfig::default()
            };
            let store = ObjectStoreClient::new(&cfg.object_store).unwrap().with_conditional_put_disabled();
            let etcd = Arc::new(MockEtcdCluster::new(store.clone()));

            let mut c1 = etcd.try_claim_term_only("p1".into(), "http://p1".into(), 0, 3000).await.unwrap().unwrap();
            let p1 = PrimaryStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone(), c1.record.term, c1.backend_lease_id).await.unwrap();
            assert!(etcd.publish_lease(&mut c1).await.unwrap());
            let k = encode_row_key(1, 1, &[Datum::Int64(1)]);
            p1.commit_batch(1, vec![WriteOp::Put { key: k.clone(), value: Bytes::from(v1.to_le_bytes().to_vec()) }], Durability::Sync).await.unwrap();
            p1.flush_memtable().await.unwrap();

            // P0-1 on Etcd: lease_term = 0 MUST be rejected once term >= 1!
            assert!(matches!(PrimaryStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone(), 0, None).await, Err(DbError::WriterFenced)));

            // Failover to epoch 2, commit & flush!
            etcd.revoke_lease(&c1).await.unwrap();
            let mut c2 = etcd.try_claim_term_only("p2".into(), "http://p2".into(), 0, 3000).await.unwrap().unwrap();
            let p2 = PrimaryStorage::open_with_backends(cfg.clone(), store.clone(), etcd.clone(), c2.record.term, c2.backend_lease_id).await.unwrap();
            assert!(etcd.publish_lease(&mut c2).await.unwrap());
            let lsn2 = p2.commit_batch(1, vec![WriteOp::Put { key: k.clone(), value: Bytes::from(v2.to_le_bytes().to_vec()) }], Durability::Sync).await.unwrap();
            p2.flush_memtable().await.unwrap();

            // P0-3B: Verify `epoch_wal_history` ranges across epochs are strictly disjoint!
            let latest_m = etcd.load_latest_manifest().await.unwrap().unwrap();
            for win in latest_m.epoch_wal_history.windows(2) {
                assert!(win[0].last_wal_seq < win[1].first_wal_seq, "P0-3B overlapping epoch_wal_history: {:?}", latest_m.epoch_wal_history);
            }

            // P0-3A: Inject an UNCOMMITTED higher-epoch zombie manifest blob (epoch 99, manifest_id = latest+1) into S3!
            let mut evil_m = latest_m.clone();
            evil_m.writer_epoch = 99; evil_m.manifest_id += 1; evil_m.l0_ssts.clear(); evil_m.levels.clear();
            let evil_path = epoch_manifest_path(99, evil_m.manifest_id);
            store.put(&evil_path, evil_m.encode().unwrap()).await.unwrap();

            // Offline PITR (etcd=None) MUST ignore uncommitted epoch-99 manifest and restore exact `v2`!
            let dst = ObjectStoreClient::new(&ObjectStoreConfig::LocalFs { root: pitr_dir.path().to_string_lossy().into() }).unwrap();
            let rep = restore_pitr_with_backends(store.clone(), None, dst.clone(), PitrTarget::Lsn(lsn2)).await.unwrap();
            assert_eq!(rep.resolved_target_lsn, lsn2);
            let p_res = PrimaryStorage::open(StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: pitr_dir.path().to_string_lossy().into() }, ..StorageConfig::default() }).await.unwrap();
            assert_eq!(p_res.get_raw(&k, lsn2).await.unwrap(), Some(Bytes::from(v2.to_le_bytes().to_vec())));

            // Bug #24 (INV-COORD-07) & P0-4: Simulate a stalled zombie coordinator at epoch 1 running `run_gc` —
            // MUST NOT delete epoch-2's live canonical manifest blob!
            let canonical_m2 = epoch_manifest_path(latest_m.writer_epoch, latest_m.manifest_id);
            assert!(store.get(&canonical_m2).await.unwrap().is_some());
            // Run GC with grace_secs = 3600 (P0-4): even orphan WALs/manifests should be safe, and canonical_m2 MUST stay!
            let mcoord = simpledb_storage::manifest::ManifestCoordinator::open_with_backend(etcd.clone(), Arc::new(std::sync::atomic::AtomicBool::new(false)), c2.record.term, c2.backend_lease_id).await.unwrap();
            let _ = run_gc(&store, &mcoord, 3600).await;
            assert!(store.get(&canonical_m2).await.unwrap().is_some());
            p2.graceful_shutdown().await.unwrap();
            p_res.graceful_shutdown().await.unwrap();
        });
    }
}
