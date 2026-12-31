use std::sync::Arc;
use std::time::Duration;
use bytes::Bytes;
use simpledb_common::codec::encode_row_key;
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, Durability, IsolationLevel, TenantContext};
use simpledb_storage::{PrimaryStorage, WriteOp};
use simpledb_txn::{LockMode, TxnManager};
async fn make_mgr(ttl_secs: u64) -> (tempfile::TempDir, Arc<TxnManager>) {
    let tmp = tempfile::tempdir().unwrap(); let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }, group_commit_interval_ms: 2,..Default::default()
    }; let storage = PrimaryStorage::open(scfg).await.unwrap(); (
        tmp, TxnManager::new(
            "cell-1", TxnConfig { lock_wait_timeout_ms: 2000, interactive_tx_idle_ttl_secs: ttl_secs, idempotency_ttl_secs: 600,..TxnConfig::default() }, storage,
        ),
    )
}

#[tokio::test]
async fn deadlock_detected_immediately() {
    let (_tmp, mgr) = make_mgr(30).await; let t = TenantContext::default_tenant();
    let ((ta, _), (tb, _)) = (mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap(), mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap());
    let (k1, k2) = (encode_row_key(1, 1, &[Datum::Int64(1)]), encode_row_key(1, 1, &[Datum::Int64(2)])); mgr.lock_manager()
        .lock(ta.tx_id, k1.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();
    mgr.lock_manager().lock(tb.tx_id, k2.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();
    let (lm, a_id, b_id, k1c, k2c) = (mgr.lock_manager().clone(), ta.tx_id, tb.tx_id, k1.clone(), k2.clone());
    let h_a = tokio::spawn(async move { lm.lock(a_id, k2c, LockMode::Exclusive, Duration::from_secs(2)).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(matches!(mgr.lock_manager().lock(b_id, k1c, LockMode::Exclusive, Duration::from_secs(2)).await, Err(DbError::Deadlock)));
    mgr.lock_manager().release_all(b_id, &[k2]); h_a.await.unwrap().unwrap(); mgr.lock_manager().release_all(a_id, &[k1]);
}

#[tokio::test]
async fn concurrent_bank_transfers_preserve_total_balance() {
    let (_tmp, mgr) = make_mgr(30).await; let (t, scoped) = (TenantContext::default_tenant(), mgr.scoped_storage(1));
    let keys: Vec<Bytes> = (0..10).map(|i| encode_row_key(1, 1, &[Datum::Int64(i)])).collect();
    scoped.commit_ops(keys.iter().map(|k| WriteOp::Put { key: k.clone(), value: Bytes::from(1000i64.to_le_bytes().to_vec()) }).collect(), Durability::Sync)
        .await.unwrap();
    let mut handles = Vec::new(); for w in 0..40usize {
        let (m, ks, tc) = (mgr.clone(), keys.clone(), t.clone()); handles.push(tokio::spawn(async move {
            let sc = m.scoped_storage(1); for s in 0..5usize {
                let (a, b) = ((w + s) % 10, (w * 3 + s + 1) % 10); if a == b { continue; }
                let (lo, hi) = if a < b { (a, b) } else { (b, a) }; let mut tx = m.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap();
                let ba = i64::from_le_bytes(
                    tx.explicit_lock_and_get(m.engine(), &sc, m.lock_manager(), ks[lo].clone(), LockMode::Exclusive).await.unwrap().unwrap()
                    .as_ref().try_into().unwrap(),
                ); let bb = i64::from_le_bytes(
                    tx.explicit_lock_and_get(m.engine(), &sc, m.lock_manager(), ks[hi].clone(), LockMode::Exclusive).await.unwrap().unwrap()
                    .as_ref().try_into().unwrap(),
                ); tx.put(m.engine(), &sc, m.lock_manager(), ks[lo].clone(), Bytes::from((ba - 1).to_le_bytes().to_vec())).await.unwrap();
                tx.put(m.engine(), &sc, m.lock_manager(), ks[hi].clone(), Bytes::from((bb + 1).to_le_bytes().to_vec())).await
                .unwrap(); m.commit_ephemeral(tx, Durability::Sync, None).await.unwrap();
            }
        }));
    }
    for h in handles { h.await.unwrap(); }
    let lsn = mgr.engine().visible_lsn(); let mut total = 0i64;
    for k in &keys { total += i64::from_le_bytes(scoped.get(k, lsn).await.unwrap().unwrap().as_ref().try_into().unwrap()); }
    assert_eq!(total, 10_000); assert_eq!(mgr.lock_manager().held_entry_count(), 0);
}

#[tokio::test]
async fn cross_tenant_tx_hijack_blocked_and_idempotency_works() {
    let (_tmp, mgr) = make_mgr(30).await; let (t1, payload) = (TenantContext::default_tenant(), Bytes::from_static(br#"{"ok":true}"#));
    let (tok, _) = mgr.begin(&t1, IsolationLevel::RepeatableRead, false).unwrap(); assert!(matches!(mgr.get_tx(2, tok.tx_id).await, Err(DbError::Forbidden(_))));
    mgr.commit(1, tok.tx_id, Durability::Sync, Some(("order-123".into(), payload.clone()))).await
    .unwrap(); assert_eq!(mgr.lookup_idempotency(1, "order-123").await.unwrap(), Some(payload));
    assert_eq!(mgr.lookup_idempotency(2, "order-123").await.unwrap(), None);
}

#[tokio::test]
async fn audit_round3_lock_graph_cancel_upgrade_and_tenant_isolation_regressions() {
    let (_tmp, mgr) = make_mgr(30).await; let lm = mgr.lock_manager().clone(); let tx = |n: u128| simpledb_common::TxId::from_u128(n);
    // BUG-T2a: cancelling a waiter must remove its wait-for edges so a later reverse
    // lock request does NOT trigger a false Deadlock.
    let k1 = encode_row_key(1, 1, &[Datum::Int64(101)]); let k2 = encode_row_key(1, 1, &[Datum::Int64(102)]);
    lm.lock(tx(1), k1.clone(), LockMode::Exclusive, Duration::from_secs(5)).await.unwrap(); lm.lock(tx(2), k2.clone(), LockMode::Exclusive, Duration::from_secs(5))
    .await.unwrap(); let lm_b = lm.clone(); let k1_b = k1.clone();
    let h_b = tokio::spawn(async move { lm_b.lock(tx(2), k1_b, LockMode::Exclusive, Duration::from_secs(5)).await });
    tokio::time::sleep(Duration::from_millis(25)).await; h_b.abort(); let _ = h_b.await;
    // Wait briefly for drop/cancel to settle; then tx 1 requests k2 held by tx 2.
    // Because tx 2 is no longer waiting on tx 1, tx 1 must wait (not Deadlock) and succeed once tx 2 releases k2.
    let lm_rel = lm.clone(); let k2_rel = k2.clone();
    tokio::spawn(async move { tokio::time::sleep(Duration::from_millis(30)).await; lm_rel.release_all(tx(2), &[k2_rel]); });
    lm.lock(tx(1), k2.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap(); lm.release_all(tx(1), &[k1, k2]);
    // BUG-T2b: 3-way deadlock after lock upgrade push_front + intermediate waiter cancel
    // T1 & T2 hold S(ka); T4 waits X(ka); T3 holds X(kb) and waits S(ka) behind T4;
    // T1 upgrades S->X(ka) (pushed to front ahead of T4 & T3); T4 cancels;
    // T2 requests X(kb) => cycle T2 -> T3 -> T1 -> T2 MUST be detected immediately.
    let ka = encode_row_key(1, 1, &[Datum::Int64(201)]); let kb = encode_row_key(1, 1, &[Datum::Int64(202)]);
    lm.lock(tx(11), ka.clone(), LockMode::Shared, Duration::from_secs(5)).await.unwrap();
    lm.lock(tx(12), ka.clone(), LockMode::Shared, Duration::from_secs(5)).await.unwrap();
    lm.lock(tx(13), kb.clone(), LockMode::Exclusive, Duration::from_secs(5)).await.unwrap();
    let h_t4 = { let (lm, ka) = (lm.clone(), ka.clone()); tokio::spawn(async move { lm.lock(tx(14), ka, LockMode::Exclusive, Duration::from_secs(5)).await }) };
    tokio::time::sleep(Duration::from_millis(20)).await;
    let h_t3 = { let (lm, ka) = (lm.clone(), ka.clone()); tokio::spawn(async move { lm.lock(tx(13), ka, LockMode::Shared, Duration::from_secs(5)).await }) };
    tokio::time::sleep(Duration::from_millis(20)).await;
    let h_t1 = { let (lm, ka) = (lm.clone(), ka.clone()); tokio::spawn(async move { lm.lock(tx(11), ka, LockMode::Exclusive, Duration::from_secs(5)).await }) };
    tokio::time::sleep(Duration::from_millis(20)).await; h_t4.abort(); let _ = h_t4.await; tokio::time::sleep(Duration::from_millis(20)).await;
    let res = lm.lock(tx(12), kb.clone(), LockMode::Exclusive, Duration::from_secs(5)).await;
    assert!(matches!(res, Err(DbError::Deadlock)), "expected 3-way deadlock, got {res:?}"); lm.release_all(tx(12), std::slice::from_ref(&ka));
    h_t1.await.unwrap().unwrap(); lm.release_all(tx(11), std::slice::from_ref(&ka)); h_t3.await.unwrap().unwrap(); lm.release_all(tx(13), &[ka, kb]);
    assert_eq!(lm.held_entry_count(), 0);
    // BUG-T4 & BUG-N4: read-only tx commit skips WAL write & abort_tenant_txns only aborts target tenant
    let t1 = TenantContext::default_tenant(); let t2 = TenantContext { tenant_id: 2, tenant_slug: "t2".into(),..TenantContext::default_tenant() };
    let (tok_ro, _) = mgr.begin(&t1, IsolationLevel::RepeatableRead, true).unwrap();
    assert!(mgr.is_tx_read_only(1, tok_ro.tx_id).await.unwrap()); let lsn_before = mgr.engine().visible_lsn();
    let commit_lsn = mgr.commit(1, tok_ro.tx_id, Durability::Sync, Some(("ro-idem".into(), Bytes::from_static(b"{}")))).await.unwrap();
    assert_eq!(commit_lsn, lsn_before, "read-only commit must not append a WAL record"); let (tok_t1, _) = mgr.begin(&t1, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let (tok_t2, _) = mgr.begin(&t2, IsolationLevel::RepeatableRead, false).unwrap();
    mgr.abort_tenant_txns(1).await; assert!(mgr.get_tx(1, tok_t1.tx_id).await.is_err());
    assert!(mgr.get_tx(2, tok_t2.tx_id).await.is_ok()); mgr.rollback(2, tok_t2.tx_id).await.unwrap();
}

#[tokio::test]
async fn audit_round4_cancel_guard_no_ghost_holder_and_rw_txn_counter_regressions() {
    let (_tmp, mgr) = make_mgr(30).await; let lm = mgr.lock_manager().clone(); let tx = |n: u128| simpledb_common::TxId::from_u128(n);
    // R4-T2: If tx1 is aborted mid-upgrade AND release_all(tx1) runs BEFORE CancelLockGuard::drop,
    // CancelLockGuard::drop MUST NOT re-insert tx1 as a ghost Shared holder alongside tx3's Exclusive lock!
    let k = encode_row_key(1, 1, &[Datum::Int64(9001)]); lm.lock(tx(1), k.clone(), LockMode::Shared, Duration::from_secs(5)).await.unwrap();
    lm.lock(tx(2), k.clone(), LockMode::Shared, Duration::from_secs(5)).await.unwrap();
    let upg_fut = lm.lock(tx(1), k.clone(), LockMode::Exclusive, Duration::from_secs(5)); let mut upg_box = Box::pin(upg_fut);
    // Poll once so tx1 registers as waiting for upgrade & arms CancelLockGuard with prev_held = Some(Shared)
    let waker = std::task::Waker::noop(); let mut cx = std::task::Context::from_waker(waker);
    assert!(std::future::Future::poll(upg_box.as_mut(), &mut cx).is_pending());
    // Now release_all(tx1) and release_all(tx2) run BEFORE upg_box (CancelLockGuard) is dropped,
    // and tx3 acquires Exclusive lock on k!
    lm.release_all(tx(1), std::slice::from_ref(&k)); lm.release_all(tx(2), std::slice::from_ref(&k));
    lm.lock(tx(3), k.clone(), LockMode::Exclusive, Duration::from_secs(5)).await.unwrap();
    // Now drop the cancelled upgrade future (triggers CancelLockGuard::drop)!
    drop(upg_box);
    // Release tx3; key k MUST have zero holders (no ghost tx1 Shared holder!)
    lm.release_all(tx(3), std::slice::from_ref(&k)); assert_eq!(lm.held_entry_count(), 0, "R4-T2: CancelLockGuard::drop must never re-insert a released holder!");
    // And tx4 must be able to acquire Exclusive(k) immediately
    lm.lock(tx(4), k.clone(), LockMode::Exclusive, Duration::from_secs(1)).await.unwrap(); lm.release_all(tx(4), std::slice::from_ref(&k));
    // R4-N10: active_tenant_rw_txn_count tracks only read-write transactions (not read-only)
    let t1 = TenantContext::default_tenant(); let (tok_ro, _) = mgr.begin(&t1, IsolationLevel::RepeatableRead, true).unwrap();
    assert_eq!(mgr.active_tenant_txn_count(1), 1); assert_eq!(mgr.active_tenant_rw_txn_count(1), 0);
    let (tok_rw, _) = mgr.begin(&t1, IsolationLevel::RepeatableRead, false).unwrap();
    assert_eq!(mgr.active_tenant_txn_count(1), 2); assert_eq!(mgr.active_tenant_rw_txn_count(1), 1);
    mgr.rollback(1, tok_rw.tx_id).await.unwrap(); assert_eq!(mgr.active_tenant_rw_txn_count(1), 0);
    mgr.rollback(1, tok_ro.tx_id).await.unwrap(); assert_eq!(mgr.active_tenant_txn_count(1), 0);
}

#[tokio::test]
async fn idempotency_ttl_expiration_and_provisional_lock_release() {
    use simpledb_common::codec::encode_idem_key;
    use simpledb_storage::StorageEngine;
    let tmp = tempfile::tempdir().unwrap(); let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }, group_commit_interval_ms: 2,
        gc_grace_period_secs: 0,..Default::default()
    }; let storage = PrimaryStorage::open(scfg).await.unwrap(); let mgr = TxnManager::new(
        "cell-ttl", TxnConfig { lock_wait_timeout_ms: 500, interactive_tx_idle_ttl_secs: 30, idempotency_ttl_secs: 1,..TxnConfig::default() }, storage.clone(),
    ); let t = TenantContext::default_tenant(); let sc = mgr.scoped_storage(1);
    // 1. Legacy unprefixed idempotency record remains readable (backward compatibility)
    let legacy_payload = Bytes::from_static(br#"{"legacy":true}"#);
    sc.commit_ops(vec![WriteOp::Put { key: encode_idem_key(1, "legacy-order"), value: legacy_payload.clone() }], Durability::Sync).await
    .unwrap(); assert_eq!(mgr.lookup_idempotency(1, "legacy-order").await.unwrap(), Some(legacy_payload));
    // 2. Commit with TTL=1s returns unwrapped payload immediately, expires after TTL, and is physically dropped on compaction
    let payload = Bytes::from_static(br#"{"rows_affected":1}"#); let (tok, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    let k1 = encode_row_key(1, 1, &[Datum::Int64(1)]); {
        let arc = mgr.get_tx(1, tok.tx_id).await.unwrap(); let mut tx = arc.lock().await;
        tx.put(mgr.engine(), &sc, mgr.lock_manager(), k1.clone(), Bytes::from_static(b"v1")).await.unwrap();
    }
    let commit_lsn = mgr.commit(1, tok.tx_id, Durability::Sync, Some(("ttl-order-1".into(), payload.clone()))).await.unwrap();
    assert_eq!(mgr.lookup_idempotency_with_lsn(1, "ttl-order-1").await.unwrap(), Some((payload, commit_lsn))); tokio::time::sleep(Duration::from_millis(1150)).await;
    assert_eq!(mgr.lookup_idempotency_with_lsn(1, "ttl-order-1").await.unwrap(), None, "expired idempotency key must return None");
    storage.flush_memtable().await.unwrap(); let gc_lsn = storage.visible_lsn(); storage.compact_now(gc_lsn).await.unwrap(); assert_eq!(
        storage.get_raw(&encode_idem_key(1, "ttl-order-1"), gc_lsn).await.unwrap(),
        None, "expired idempotency key must be physically deleted from bottommost SSTable"
    );
    // 3. Provisional lock acquisition and release (semi-consistent read unlock)
    let k2 = encode_row_key(1, 1, &[Datum::Int64(2)]); let (tok_a, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap(); {
        let arc = mgr.get_tx(1, tok_a.tx_id).await.unwrap(); let mut tx = arc.lock().await;
        let (_, newly_locked_1) = tx.lock_and_get_latest_provisional(mgr.engine(), &sc, mgr.lock_manager(), k1.clone(), LockMode::Exclusive).await.unwrap();
        assert!(newly_locked_1); let (_, newly_locked_again) = tx
            .lock_and_get_latest_provisional(mgr.engine(), &sc, mgr.lock_manager(), k1.clone(), LockMode::Exclusive).await.unwrap();
        assert!(!newly_locked_again, "re-locking an already held key must report newly_locked=false");
        let (_, newly_locked_k2) = tx.lock_and_get_latest_provisional(mgr.engine(), &sc, mgr.lock_manager(), k2.clone(), LockMode::Exclusive).await.unwrap();
        assert!(newly_locked_k2);
        // Release provisional lock on k2 (simulating post-lock predicate miss); must NOT keep k2 locked
        if newly_locked_k2 { tx.unlock_provisional(mgr.lock_manager(), &k2); }
    }
    // Another transaction can immediately acquire Exclusive lock on k2 while tok_a is still open!
    let (tok_b, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    mgr.lock_manager().lock(tok_b.tx_id, k2.clone(), LockMode::Exclusive, Duration::from_millis(100)).await.unwrap();
    mgr.lock_manager().release_all(tok_b.tx_id, &[k2]); mgr.rollback(1, tok_b.tx_id).await.unwrap();
    mgr.rollback(1, tok_a.tx_id).await.unwrap(); assert_eq!(mgr.lock_manager().held_entry_count(), 0);
}

#[tokio::test]
async fn sharded_deadlock_graphs_and_rw_snapshot_watermark_isolation() {
    let (_tmp, mgr) = make_mgr(30).await; let t1 = TenantContext::default_tenant();
    let t2 = TenantContext { tenant_id: 2, tenant_slug: "t2".into(),..TenantContext::default_tenant() };
    // 1. Read-only interactive snapshot holds min_active_snapshot_lsn for MVCC GC,
    //    but MUST NOT hold back min_active_rw_snapshot_lsn (used by online CREATE INDEX)!
    let (tok_ro, ro_lsn) = mgr.begin(&t1, IsolationLevel::RepeatableRead, true).unwrap(); let sc1 = mgr.scoped_storage(1); let new_lsn = sc1
        .commit_ops(vec![WriteOp::Put { key: encode_row_key(1, 1, &[Datum::Int64(1)]), value: Bytes::from_static(b"v") }], Durability::Sync).await.unwrap();
    assert!(new_lsn > ro_lsn); assert_eq!(mgr.min_active_snapshot_lsn(), ro_lsn); assert_eq!(mgr.min_active_rw_snapshot_lsn(), mgr.engine().visible_lsn());
    let (tok_rw, rw_lsn) = mgr.begin(&t1, IsolationLevel::RepeatableRead, false).unwrap();
    let newer_lsn = sc1.commit_ops(vec![WriteOp::Put { key: encode_row_key(1, 1, &[Datum::Int64(2)]), value: Bytes::from_static(b"v2") }], Durability::Sync)
        .await.unwrap();
    assert!(newer_lsn > rw_lsn); assert_eq!(mgr.min_active_rw_snapshot_lsn(), rw_lsn);
    mgr.rollback(1, tok_rw.tx_id).await.unwrap(); assert_eq!(mgr.min_active_rw_snapshot_lsn(), newer_lsn); mgr.rollback(1, tok_ro.tx_id).await.unwrap();
    // 2. Per-tenant sharded deadlock graphs detect deadlocks independently on tenant 1 & tenant 2 and aggregate diagnostics!
    for tc in [&t1, &t2] {
        let ((ta, _), (tb, _)) = (mgr.begin(tc, IsolationLevel::RepeatableRead, false).unwrap(), mgr.begin(tc, IsolationLevel::RepeatableRead, false).unwrap());
        let ka = encode_row_key(tc.tenant_id, 1, &[Datum::Int64(10)]); let kb = encode_row_key(tc.tenant_id, 1, &[Datum::Int64(20)]);
        let lm = mgr.lock_manager().clone(); lm.lock(ta.tx_id, ka.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();
        lm.lock(tb.tx_id, kb.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap(); let (lm_bg, a_id, kb_bg) = (lm.clone(), ta.tx_id, kb.clone());
        let h = tokio::spawn(async move { lm_bg.lock(a_id, kb_bg, LockMode::Exclusive, Duration::from_secs(2)).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(matches!(lm.lock(tb.tx_id, ka.clone(), LockMode::Exclusive, Duration::from_secs(2)).await, Err(DbError::Deadlock))); lm.release_all(tb.tx_id, &[kb]);
        h.await.unwrap().unwrap(); lm.release_all(ta.tx_id, &[ka]);
        mgr.rollback(tc.tenant_id, ta.tx_id).await.unwrap(); mgr.rollback(tc.tenant_id, tb.tx_id).await.unwrap();
    }
    assert_eq!(mgr.lock_manager().deadlocks_total(), 2); assert_eq!(mgr.lock_manager().recent_deadlocks().len(), 2);
}

#[tokio::test]
async fn test_elr_empty_write_commit_waits_for_max_observed_read_ts_and_orphan_spill_cleanup() {
    let tmp = tempfile::tempdir().unwrap(); let spill_dir = tempfile::tempdir().unwrap(); let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }, group_commit_interval_ms: 2,..Default::default()
    }; let storage = PrimaryStorage::open(scfg).await.unwrap(); let mgr = TxnManager::new(
        "cell-1", TxnConfig {
            lock_wait_timeout_ms: 2000, write_buffer_spill_threshold_bytes: 1024, spill_dir: Some(spill_dir.path().to_string_lossy().into()),..TxnConfig::default()
        }, storage.clone(),
    ); let t = TenantContext::default_tenant(); let sc = mgr.scoped_storage(1); let k1 = encode_row_key(1, 1, &[Datum::Int64(1)]);
    // 1. ReadCommitted empty-write commit must track & wait on the newer visible_lsn read (not stale tx.read_ts)
    let (tok_rc, rc_start_lsn) = mgr.begin(&t, IsolationLevel::ReadCommitted, false).unwrap(); let lsn_after = sc
        .commit_ops(vec![WriteOp::Put { key: k1.clone(), value: Bytes::from_static(b"v_new") }], Durability::Sync).await.unwrap();
    assert!(lsn_after > rc_start_lsn); {
        let arc = mgr.get_tx(1, tok_rc.tx_id).await.unwrap(); let tx = arc.lock().await;
        let got = tx.get_snapshot(mgr.engine(), &sc, &k1).await.unwrap(); assert_eq!(got, Some(Bytes::from_static(b"v_new")));
        assert_eq!(tx.max_observed_read_ts(), lsn_after);
    }
    let commit_lsn = mgr.commit(1, tok_rc.tx_id, Durability::Sync, None).await.unwrap();
    assert_eq!(commit_lsn, lsn_after, "empty-write RC commit must return & ensure durability up to observed LSN");
    // 2. RepeatableRead current-read (0-row DML / lock_and_get_latest) empty-write commit must also wait on newer visible_lsn
    let (tok_rr, rr_start_lsn) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    let k2 = encode_row_key(1, 1, &[Datum::Int64(2)]); let lsn_after2 = sc
        .commit_ops(vec![WriteOp::Put { key: k2.clone(), value: Bytes::from_static(b"v2") }], Durability::Sync).await.unwrap();
    assert!(lsn_after2 > rr_start_lsn); {
        let arc = mgr.get_tx(1, tok_rr.tx_id).await.unwrap(); let mut tx = arc.lock().await;
        let got = tx.lock_and_get_latest(mgr.engine(), &sc, mgr.lock_manager(), k2.clone(), LockMode::Exclusive).await.unwrap();
        assert_eq!(got, Some(Bytes::from_static(b"v2"))); assert_eq!(tx.max_observed_read_ts(), lsn_after2);
    }
    let commit_lsn_rr = mgr.commit(1, tok_rr.tx_id, Durability::Sync, None).await.unwrap();
    assert_eq!(commit_lsn_rr, lsn_after2, "empty-write RR current-read commit must cover observed visible_lsn");
    // 3. Startup orphan `.spill` cleanup removes unlocked SIGKILL leftovers while preserving live locked `.spill` files
    let orphan_path = spill_dir.path().join("simpledb-tx-deadbeef000011112222333344445555-deadbeef.spill");
    std::fs::write(&orphan_path, b"orphaned-crash-bytes").unwrap(); assert!(orphan_path.exists());
    let (tok_live, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap(); let live_spill_path = {
        let arc = mgr.get_tx(1, tok_live.tx_id).await.unwrap(); let mut tx = arc.lock().await; for i in 0..8i64 {
            let k = encode_row_key(1, 2, &[Datum::Int64(i)]); tx.put(mgr.engine(), &sc, mgr.lock_manager(), k, Bytes::from(vec![b'X'; 512])).await.unwrap();
        }
        assert!(tx.write_buffer.is_spilled()); tx.write_buffer.spill_file_path().unwrap().to_path_buf()
    }; assert!(live_spill_path.exists());
    // Starting a new TxnManager on the same spill_dir must delete the orphan while sparing the live locked file!
    let _mgr2 = TxnManager::new("cell-1", TxnConfig { spill_dir: Some(spill_dir.path().to_string_lossy().into()),..TxnConfig::default() }, storage.clone());
    assert!(!orphan_path.exists(), "orphan .spill file from crashed process must be removed on startup");
    assert!(live_spill_path.exists(), "active locked .spill file must NOT be deleted by startup sweep");
    mgr.rollback(1, tok_live.tx_id).await.unwrap(); assert!(!live_spill_path.exists(), "live .spill file must be unlinked on rollback");
}

#[tokio::test]
async fn phase0_incremental_wait_graph_detects_cycles_and_cleans_up() {
    let (_tmp, mgr) = make_mgr(30).await; let lm = mgr.lock_manager().clone();
    let tx = |n: u128| simpledb_common::TxId::from_u128(n); let k1 = encode_row_key(1, 99, &[Datum::Int64(1)]);
    let k2 = encode_row_key(1, 99, &[Datum::Int64(2)]); let k3 = encode_row_key(1, 99, &[Datum::Int64(3)]);
    // Build 3-way wait chain: tx1 holds k1, tx2 holds k2, tx3 holds k3.
    lm.lock(tx(1), k1.clone(), LockMode::Exclusive, Duration::from_secs(5)).await.unwrap();
    lm.lock(tx(2), k2.clone(), LockMode::Exclusive, Duration::from_secs(5)).await.unwrap();
    lm.lock(tx(3), k3.clone(), LockMode::Exclusive, Duration::from_secs(5)).await.unwrap();
    // tx1 waits on k2 (tx1 -> tx2), tx2 waits on k3 (tx2 -> tx3).
    let (lm1, lm2) = (lm.clone(), lm.clone()); let (k2c, k3c) = (k2.clone(), k3.clone());
    let w1 = tokio::spawn(async move { lm1.lock(tx(1), k2c, LockMode::Exclusive, Duration::from_secs(5)).await });
    let w2 = tokio::spawn(async move { lm2.lock(tx(2), k3c, LockMode::Exclusive, Duration::from_secs(5)).await });
    tokio::time::sleep(Duration::from_millis(40)).await;
    // tx3 requesting k1 closes 3-node cycle tx3 -> tx1 -> tx2 -> tx3.
    let err = lm.lock(tx(3), k1.clone(), LockMode::Exclusive, Duration::from_secs(5)).await.unwrap_err();
    assert!(matches!(err, simpledb_common::DbError::Deadlock), "expected deadlock, got {err:?}");
    // Release tx3 -> wakes tx2 -> release tx2 -> wakes tx1 -> release all cleanly.
    lm.release_all(tx(3), std::slice::from_ref(&k3)); w2.await.unwrap().unwrap(); lm.release_all(tx(2), &[k2.clone(), k3.clone()]); w1.await.unwrap().unwrap();
    lm.release_all(tx(1), &[k1, k2]);
}

#[tokio::test]
async fn a7_default_tenant_quota_shard_leasing_and_dynamic_shrink() {
    let (_tmp, mgr) = make_mgr(30).await;
    let mut t = TenantContext::default_tenant();
    t.quota.max_active_txns = 32;
    let mut toks = Vec::new();
    for _ in 0..32 {
        let (tok, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
        toks.push(tok.tx_id);
    }
    // 33rd transaction must be rejected with RateLimited (no over-admission across shards).
    let err = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap_err();
    assert!(matches!(err, simpledb_common::DbError::RateLimited(_)), "expected RateLimited, got {err:?}");
    // Roll back half across various shards -> next 16 must succeed by reclaiming shard reserves.
    for id in toks.drain(..16) {
        mgr.rollback(t.tenant_id, id).await.unwrap();
    }
    for _ in 0..16 {
        let (tok, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
        toks.push(tok.tx_id);
    }
    assert_eq!(toks.len(), 32);
    // Shrink quota dynamically below current active count -> new begin must fail immediately.
    t.quota.max_active_txns = 8;
    assert!(matches!(
        mgr.begin(&t, IsolationLevel::RepeatableRead, false),
        Err(simpledb_common::DbError::RateLimited(_))
    ));
    // Roll back down to 7 -> 8th succeeds, 9th fails.
    for id in toks.drain(..25) {
        mgr.rollback(t.tenant_id, id).await.unwrap();
    }
    let (tok8, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    toks.push(tok8.tx_id);
    assert!(matches!(
        mgr.begin(&t, IsolationLevel::RepeatableRead, false),
        Err(simpledb_common::DbError::RateLimited(_))
    ));
    for id in toks {
        mgr.rollback(t.tenant_id, id).await.unwrap();
    }
}

#[tokio::test]
async fn per_session_and_per_call_lock_wait_timeout_overrides() {
    use simpledb_txn::SESSION_LOCK_WAIT_TIMEOUT_MS;
    let (_tmp, mgr) = make_mgr(30).await;
    assert_eq!(mgr.default_lock_wait_timeout_ms(), 2000);
    let t = TenantContext::default_tenant();
    let k = encode_row_key(1, 77, &[Datum::Int64(1)]);
    let (holder, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    {
        let mut tx = mgr.lock_tx(1, holder.tx_id).await.unwrap();
        tx.acquire_lock(mgr.lock_manager(), k.clone(), LockMode::Exclusive).await.unwrap();
    }

    // 1. Per-transaction override via begin_with_lock_timeout(Some(45ms)) times out fast (< 500ms),
    //    instead of waiting the 2000ms server default.
    let (waiter_tok, _) = mgr
        .begin_with_lock_timeout(&t, IsolationLevel::RepeatableRead, false, Some(45))
        .unwrap();
    let t0 = std::time::Instant::now();
    {
        let mut tx = mgr.lock_tx(1, waiter_tok.tx_id).await.unwrap();
        assert_eq!(tx.lock_wait_timeout(), Duration::from_millis(45));
        let err = tx
            .acquire_lock(mgr.lock_manager(), k.clone(), LockMode::Exclusive)
            .await
            .unwrap_err();
        assert!(matches!(err, DbError::LockWaitTimeout));
    }
    assert!(t0.elapsed() < Duration::from_millis(600));

    // 2. Updating timeout on an active interactive tx via set_tx_lock_wait_timeout_ms(None)
    //    resets back to default; per-call override acquire_lock_with_timeout(Some(35)) overrides it.
    mgr.set_tx_lock_wait_timeout_ms(1, waiter_tok.tx_id, None).await.unwrap();
    let t1 = std::time::Instant::now();
    {
        let mut tx = mgr.lock_tx(1, waiter_tok.tx_id).await.unwrap();
        assert_eq!(tx.lock_wait_timeout(), Duration::from_millis(2000));
        let err = tx
            .acquire_lock_with_timeout(mgr.lock_manager(), k.clone(), LockMode::Exclusive, Some(35))
            .await
            .unwrap_err();
        assert!(matches!(err, DbError::LockWaitTimeout));
    }
    assert!(t1.elapsed() < Duration::from_millis(500));
    mgr.rollback(1, waiter_tok.tx_id).await.unwrap();

    // 3. Task-local SESSION_LOCK_WAIT_TIMEOUT_MS applies cleanly to ephemeral & interactive txns
    //    when no explicit per-tx override is set.
    let t2 = std::time::Instant::now();
    SESSION_LOCK_WAIT_TIMEOUT_MS
        .scope(40, async {
            let mut eph = mgr.begin_ephemeral(&t, IsolationLevel::RepeatableRead, false).unwrap();
            assert_eq!(eph.lock_wait_timeout(), Duration::from_millis(40));
            let err = eph
                .acquire_lock(mgr.lock_manager(), k.clone(), LockMode::Exclusive)
                .await
                .unwrap_err();
            assert!(matches!(err, DbError::LockWaitTimeout));
            mgr.rollback_ephemeral(eph);
        })
        .await;
    assert!(t2.elapsed() < Duration::from_millis(500));

    // 4. LockManager::lock_with_timeout_ms honors Some(ms) and falls back to default when None.
    let t3 = std::time::Instant::now();
    let err = mgr
        .lock_manager()
        .lock_with_timeout_ms(
            uuid::Uuid::new_v4(),
            k.clone(),
            LockMode::Exclusive,
            Some(30),
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DbError::LockWaitTimeout));
    assert!(t3.elapsed() < Duration::from_millis(500));

    mgr.rollback(1, holder.tx_id).await.unwrap();
}

#[tokio::test]
async fn write_baselines_track_rc_and_rr_for_update_and_rewind_on_savepoint() {
    let (_tmp, mgr) = make_mgr(30).await;
    let t = TenantContext::default_tenant();
    let sc = mgr.scoped_storage(1);
    let k1 = encode_row_key(1, 88, &[Datum::Int64(1)]);
    let k2 = encode_row_key(1, 88, &[Datum::Int64(2)]);

    // 1. READ COMMITTED records stmt_ts > read_ts per key and rewinds on ROLLBACK TO SAVEPOINT.
    let (tok_rc, rc_start) = mgr.begin(&t, IsolationLevel::ReadCommitted, false).unwrap();
    let newer_lsn = sc
        .commit_ops(
            vec![WriteOp::Put { key: k1.clone(), value: Bytes::from_static(b"v1") }],
            Durability::Sync,
        )
        .await
        .unwrap();
    assert!(newer_lsn > rc_start);
    {
        let mut tx = mgr.lock_tx(1, tok_rc.tx_id).await.unwrap();
        let stmt_ts = tx.begin_statement_snapshot(mgr.engine());
        assert_eq!(stmt_ts, newer_lsn);
        tx.put(mgr.engine(), &sc, mgr.lock_manager(), k1.clone(), Bytes::from_static(b"v2"))
            .await
            .unwrap();
        assert_eq!(tx.write_conflict_baseline(&k1), newer_lsn);
        tx.set_named_savepoint("sp1".into());
        tx.put(mgr.engine(), &sc, mgr.lock_manager(), k2.clone(), Bytes::from_static(b"v2"))
            .await
            .unwrap();
        assert_eq!(tx.write_conflict_baseline(&k2), newer_lsn);
        tx.rollback_to_named_savepoint("sp1").unwrap();
        assert_eq!(tx.write_conflict_baseline(&k1), newer_lsn);
        assert_eq!(tx.write_conflict_baseline(&k2), rc_start);
    }
    mgr.commit(1, tok_rc.tx_id, Durability::Sync, None).await.unwrap();

    // 2. REPEATABLE READ + FOR UPDATE records verified_ts > read_ts only for explicitly locked key.
    let (tok_rr, rr_start) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    let after_rr = sc
        .commit_ops(
            vec![WriteOp::Put { key: k1.clone(), value: Bytes::from_static(b"v3") }],
            Durability::Sync,
        )
        .await
        .unwrap();
    assert!(after_rr > rr_start);
    {
        let mut tx = mgr.lock_tx(1, tok_rr.tx_id).await.unwrap();
        let got = tx
            .explicit_lock_and_get(mgr.engine(), &sc, mgr.lock_manager(), k1.clone(), LockMode::Exclusive)
            .await
            .unwrap();
        assert_eq!(got, Some(Bytes::from_static(b"v3")));
        tx.put(mgr.engine(), &sc, mgr.lock_manager(), k1.clone(), Bytes::from_static(b"v4"))
            .await
            .unwrap();
        assert_eq!(tx.write_conflict_baseline(&k1), after_rr);
        tx.put(mgr.engine(), &sc, mgr.lock_manager(), k2.clone(), Bytes::from_static(b"new_k2"))
            .await
            .unwrap();
        assert_eq!(tx.write_conflict_baseline(&k2), rr_start);
    }
    mgr.commit(1, tok_rr.tx_id, Durability::Sync, None).await.unwrap();
}

#[tokio::test]
async fn distributed_lock_client_enforces_cross_node_mutex_and_skip_locked() {
    use simpledb_txn::{DistributedLockClient, LockManager};
    use std::future::Future;
    use std::pin::Pin;

    struct SharedLeaderClient(Arc<LockManager>);
    impl DistributedLockClient for SharedLeaderClient {
        fn acquire<'a>(
            &'a self,
            tx_id: simpledb_common::TxId,
            key: Bytes,
            mode: LockMode,
            timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = simpledb_common::DbResult<()>> + Send + 'a>> {
            Box::pin(async move { self.0.lock(tx_id, key, mode, timeout).await })
        }
        fn try_acquire<'a>(
            &'a self,
            tx_id: simpledb_common::TxId,
            key: Bytes,
            mode: LockMode,
        ) -> Pin<Box<dyn Future<Output = simpledb_common::DbResult<bool>> + Send + 'a>> {
            Box::pin(async move { Ok(self.0.try_lock(tx_id, key, mode)) })
        }
        fn release<'a>(
            &'a self,
            tx_id: simpledb_common::TxId,
            keys: Vec<Bytes>,
        ) -> Pin<Box<dyn Future<Output = simpledb_common::DbResult<()>> + Send + 'a>> {
            Box::pin(async move {
                self.0.release_all(tx_id, &keys);
                Ok(())
            })
        }
    }

    let leader = Arc::new(LockManager::new());
    let node_a = Arc::new(LockManager::with_distributed(Arc::new(SharedLeaderClient(leader.clone()))));
    let node_b = Arc::new(LockManager::with_distributed(Arc::new(SharedLeaderClient(leader.clone()))));
    let tx_a = uuid::Uuid::new_v4();
    let tx_b = uuid::Uuid::new_v4();
    let k1 = encode_row_key(1, 5, &[Datum::Int64(1)]);
    let k2 = encode_row_key(1, 5, &[Datum::Int64(2)]);

    // Node A acquires FOR UPDATE on k1.
    node_a.lock(tx_a, k1.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();

    // Node B's SKIP LOCKED (try_lock_async) skips k1 and does not leak a local lock on Node B!
    assert!(!node_b.try_lock_async(tx_b, k1.clone(), LockMode::Exclusive).await.unwrap());
    assert_eq!(node_b.held_entry_count(), 0);
    // Node B can immediately claim unlocked k2.
    assert!(node_b.try_lock_async(tx_b, k2.clone(), LockMode::Exclusive).await.unwrap());

    // Node B's blocking FOR UPDATE on k1 waits until Node A releases.
    let node_b_clone = node_b.clone();
    let k1_clone = k1.clone();
    let waiter = tokio::spawn(async move {
        node_b_clone.lock(tx_b, k1_clone, LockMode::Exclusive, Duration::from_secs(2)).await
    });
    tokio::time::sleep(Duration::from_millis(35)).await;
    assert!(!waiter.is_finished(), "Node B must remain blocked while Node A holds leader lock");

    node_a.release_all_async(tx_a, std::slice::from_ref(&k1)).await;
    waiter.await.unwrap().unwrap();
    node_b.release_all_async(tx_b, &[k1, k2]).await;
    assert_eq!(leader.held_entry_count(), 0);
    assert_eq!(node_a.held_entry_count(), 0);
    assert_eq!(node_b.held_entry_count(), 0);
}

#[tokio::test]
async fn txn1_txn2_remote_downgrade_non_tokio_release_adaptive_reaper_and_receipt_ttl() {
    use simpledb_txn::{DistributedLockClient, LockManager, Transaction};
    use std::future::Future;
    use std::pin::Pin;

    struct SharedLeaderClient(Arc<LockManager>);
    impl DistributedLockClient for SharedLeaderClient {
        fn acquire<'a>(
            &'a self,
            tx_id: simpledb_common::TxId,
            key: Bytes,
            mode: LockMode,
            timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = simpledb_common::DbResult<()>> + Send + 'a>> {
            Box::pin(async move { self.0.lock(tx_id, key, mode, timeout).await })
        }
        fn try_acquire<'a>(
            &'a self,
            tx_id: simpledb_common::TxId,
            key: Bytes,
            mode: LockMode,
        ) -> Pin<Box<dyn Future<Output = simpledb_common::DbResult<bool>> + Send + 'a>> {
            Box::pin(async move { Ok(self.0.try_lock(tx_id, key, mode)) })
        }
        fn release<'a>(
            &'a self,
            tx_id: simpledb_common::TxId,
            keys: Vec<Bytes>,
        ) -> Pin<Box<dyn Future<Output = simpledb_common::DbResult<()>> + Send + 'a>> {
            Box::pin(async move {
                self.0.release_all(tx_id, &keys);
                Ok(())
            })
        }
        fn downgrade<'a>(
            &'a self,
            tx_id: simpledb_common::TxId,
            key: Bytes,
            to_mode: LockMode,
        ) -> Pin<Box<dyn Future<Output = simpledb_common::DbResult<()>> + Send + 'a>> {
            Box::pin(async move {
                self.0.downgrade(tx_id, &key, to_mode);
                Ok(())
            })
        }
    }

    // 1. TXN-1: Statement rollback downgrades upgraded remote lock (Exclusive -> Shared)
    //    AND releases newly acquired remote locks!
    let leader = Arc::new(LockManager::new());
    let node_a = Arc::new(LockManager::with_distributed(Arc::new(SharedLeaderClient(
        leader.clone(),
    ))));
    let node_b = Arc::new(LockManager::with_distributed(Arc::new(SharedLeaderClient(
        leader.clone(),
    ))));
    let k1 = encode_row_key(1, 9, &[Datum::Int64(1)]);
    let k2 = encode_row_key(1, 9, &[Datum::Int64(2)]);
    let mut tx_a = Transaction::new(
        uuid::Uuid::new_v4(),
        1,
        10,
        IsolationLevel::RepeatableRead,
        false,
        Duration::from_secs(2),
    );
    let tx_b_id = uuid::Uuid::new_v4();

    // Acquire Shared(k1) before statement savepoint.
    tx_a.acquire_lock(&node_a, k1.clone(), LockMode::Shared).await.unwrap();
    let wsp = tx_a.savepoint();
    let lsp = tx_a.lock_savepoint();
    // Statement upgrades k1 -> Exclusive and acquires new Exclusive(k2).
    tx_a.acquire_lock(&node_a, k1.clone(), LockMode::Exclusive).await.unwrap();
    tx_a.acquire_lock(&node_a, k2.clone(), LockMode::Exclusive).await.unwrap();
    assert!(!node_b.try_lock_async(tx_b_id, k1.clone(), LockMode::Shared).await.unwrap());
    assert!(!node_b.try_lock_async(tx_b_id, k2.clone(), LockMode::Exclusive).await.unwrap());

    // Statement rollback reverts k1 -> Shared remotely AND releases k2 remotely!
    tx_a.rollback_statement_async(wsp, lsp, &node_a).await;
    assert!(
        node_b.try_lock_async(tx_b_id, k1.clone(), LockMode::Shared).await.unwrap(),
        "TXN-1: remote downgrade Exclusive -> Shared must allow Node B Shared lock"
    );
    assert!(
        node_b.try_lock_async(tx_b_id, k2.clone(), LockMode::Exclusive).await.unwrap(),
        "TXN-1: newly acquired lock k2 must be released remotely on statement rollback"
    );
    node_b.release_all_async(tx_b_id, &[k1.clone(), k2.clone()]).await;
    node_a.release_all_async(tx_a.tx_id, std::slice::from_ref(&k1)).await;
    assert_eq!(leader.held_entry_count(), 0);

    // 2. TXN-1: `release_all` invoked on a plain non-Tokio OS thread still releases remote locks!
    let leader_sync = Arc::new(LockManager::new());
    let client_sync = Arc::new(SharedLeaderClient(leader_sync.clone()));
    let tx_ext = uuid::Uuid::new_v4();
    let k_ext = encode_row_key(1, 9, &[Datum::Int64(99)]);
    let lm_ext = std::thread::spawn(move || {
        // Constructed completely outside any Tokio runtime (runtime_handle == None).
        LockManager::with_distributed(client_sync)
    })
    .join()
    .unwrap();
    lm_ext
        .lock(tx_ext, k_ext.clone(), LockMode::Exclusive, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(leader_sync.held_entry_count(), 1);
    let k_ext_clone = k_ext.clone();
    std::thread::spawn(move || {
        lm_ext.release_all(tx_ext, &[k_ext_clone]);
    })
    .join()
    .unwrap();
    assert_eq!(
        leader_sync.held_entry_count(),
        0,
        "TXN-1: release_all outside Tokio runtime must still release remote locks"
    );

    // 3. TXN-2: interactive_tx_idle_ttl_secs=1 is NOT clamped to 5s, and receipt TTL reads TxnConfig!
    let tmp = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: tmp.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        ..Default::default()
    };
    let storage = PrimaryStorage::open(scfg).await.unwrap();
    let mgr = TxnManager::new(
        "cell-reap",
        TxnConfig {
            lock_wait_timeout_ms: 500,
            interactive_tx_idle_ttl_secs: 1,
            idempotency_ttl_secs: 120,
            ..TxnConfig::default()
        },
        storage,
    );
    assert_eq!(mgr.effective_tx_receipt_ttl_ms(), 120_000);
    let t = TenantContext::default_tenant();
    let (tok, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    assert_eq!(mgr.active_txn_count(), 1);
    // Must be reaped well before the old 5s floor + 5s tick (= 10s)!
    let mut reaped = false;
    for _ in 0..30 {
        if mgr.active_txn_count() == 0 {
            reaped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        reaped,
        "TXN-2: idle tx with ttl=1s must be reaped within ~2s (no 5s floor)"
    );
    assert!(mgr.get_tx(1, tok.tx_id).await.is_err());
}

#[tokio::test]
async fn cd04_cd05_cd06_cd07_cd08_distributed_lock_safety_regressions() {
    use simpledb_common::{DbResult, Lsn, TenantId};
    use simpledb_storage::{ElrReleaseFn, StorageEngine, StorageMetricsSnapshot, WriteOp};
    use simpledb_txn::{DistributedLockClient, LockManager};
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::sync::Notify;

    struct SharedLeaderClient {
        leader: Arc<LockManager>,
        slow_release: Arc<AtomicBool>,
        release_count: Arc<AtomicUsize>,
    }
    impl DistributedLockClient for SharedLeaderClient {
        fn acquire<'a>(
            &'a self,
            tx_id: simpledb_common::TxId,
            key: Bytes,
            mode: LockMode,
            timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
            Box::pin(async move { self.leader.lock(tx_id, key, mode, timeout).await })
        }
        fn try_acquire<'a>(
            &'a self,
            tx_id: simpledb_common::TxId,
            key: Bytes,
            mode: LockMode,
        ) -> Pin<Box<dyn Future<Output = DbResult<bool>> + Send + 'a>> {
            Box::pin(async move { Ok(self.leader.try_lock(tx_id, key, mode)) })
        }
        fn release<'a>(
            &'a self,
            tx_id: simpledb_common::TxId,
            keys: Vec<Bytes>,
        ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
            Box::pin(async move {
                if self.slow_release.load(Ordering::Acquire) {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                self.release_count.fetch_add(1, Ordering::AcqRel);
                self.leader.release_all(tx_id, &keys);
                Ok(())
            })
        }
        fn downgrade<'a>(
            &'a self,
            tx_id: simpledb_common::TxId,
            key: Bytes,
            to_mode: LockMode,
        ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
            Box::pin(async move {
                self.leader.downgrade(tx_id, &key, to_mode);
                Ok(())
            })
        }
    }

    // 1. CD-08: 3-way cross-node deadlock on same leader MUST be detected immediately (no local-before-remote hide)!
    let leader = Arc::new(LockManager::new());
    let slow_rel = Arc::new(AtomicBool::new(false));
    let rel_cnt = Arc::new(AtomicUsize::new(0));
    let mk_node = || {
        Arc::new(LockManager::with_distributed(Arc::new(SharedLeaderClient {
            leader: leader.clone(),
            slow_release: slow_rel.clone(),
            release_count: rel_cnt.clone(),
        })))
    };
    let node_a = mk_node();
    let node_b = mk_node();
    let (t1, t2, t3) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
    let k1 = encode_row_key(1, 30, &[Datum::Int64(1)]);
    let k2 = encode_row_key(1, 30, &[Datum::Int64(2)]);
    let k3 = encode_row_key(1, 30, &[Datum::Int64(3)]);
    node_a.lock(t1, k1.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();
    node_a.lock(t2, k2.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();
    node_b.lock(t3, k3.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();

    // T1 (Node A) waits for K3 (held by T3 on Node B): T1 -> T3 on leader.
    let na1 = node_a.clone();
    let k3_1 = k3.clone();
    let h1 = tokio::spawn(async move {
        na1.lock(t1, k3_1, LockMode::Exclusive, Duration::from_secs(3)).await
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    // T2 (Node A) also waits for K3: with remote-first, T2 waits on leader (T2 -> T1 -> T3), NOT hidden locally!
    let na2 = node_a.clone();
    let k3_2 = k3.clone();
    let h2 = tokio::spawn(async move {
        na2.lock(t2, k3_2, LockMode::Exclusive, Duration::from_secs(3)).await
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    // T3 (Node B) requests K2 (held by T2): leader immediately detects cycle T3 -> T2 -> T1 -> T3!
    let t0 = std::time::Instant::now();
    let dl_err = node_b
        .lock(t3, k2.clone(), LockMode::Exclusive, Duration::from_secs(3))
        .await
        .unwrap_err();
    assert!(
        matches!(dl_err, DbError::Deadlock),
        "CD-08: 3-way cross-node deadlock must return Deadlock immediately, got {dl_err:?}"
    );
    assert!(t0.elapsed() < Duration::from_secs(1), "deadlock must not hang until timeout");
    node_b.release_all_async(t3, std::slice::from_ref(&k3)).await;
    h1.await.unwrap().unwrap();
    node_a.release_all_async(t1, &[k1.clone(), k3.clone()]).await;
    h2.await.unwrap().unwrap();
    node_a.release_all_async(t2, &[k2.clone(), k3.clone()]).await;
    assert_eq!(leader.held_entry_count(), 0);

    // 2. CD-07: LockManager::downgrade rejects illegal Shared -> Exclusive upgrade!
    let (s1, s2, s3) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
    let ks = encode_row_key(1, 30, &[Datum::Int64(50)]);
    node_a.lock(s1, ks.clone(), LockMode::Shared, Duration::from_secs(1)).await.unwrap();
    node_b.lock(s2, ks.clone(), LockMode::Shared, Duration::from_secs(1)).await.unwrap();
    node_a.downgrade(s1, &ks, LockMode::Exclusive);
    node_a.downgrade_async(s1, &ks, LockMode::Exclusive).await;
    assert!(
        node_b.try_lock_async(s3, ks.clone(), LockMode::Shared).await.unwrap(),
        "CD-07: illegal downgrade(Exclusive) must NOT upgrade Shared holder"
    );
    node_a.release_all_async(s1, std::slice::from_ref(&ks)).await;
    node_b.release_all_async(s2, std::slice::from_ref(&ks)).await;
    node_b.release_all_async(s3, std::slice::from_ref(&ks)).await;
    assert_eq!(leader.held_entry_count(), 0);

    // 3. CD-06: Fire-and-forget synchronous `release_all` followed immediately by `lock` on same key
    //    must serialize so the old release NEVER revokes the newly re-acquired lock!
    slow_rel.store(true, Ordering::Release);
    let tx_seq = uuid::Uuid::new_v4();
    let tx_other = uuid::Uuid::new_v4();
    let kr = encode_row_key(1, 30, &[Datum::Int64(60)]);
    node_a.lock(tx_seq, kr.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();
    node_a.release_all(tx_seq, std::slice::from_ref(&kr));
    node_a.lock(tx_seq, kr.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();
    // Wait past slow_release delay: tx_seq MUST still hold exclusive lock on leader!
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        !node_b.try_lock_async(tx_other, kr.clone(), LockMode::Exclusive).await.unwrap(),
        "CD-06: delayed fire-and-forget release must never revoke re-acquired exclusive lock"
    );
    slow_rel.store(false, Ordering::Release);
    node_a.release_all_async(tx_seq, std::slice::from_ref(&kr)).await;
    assert_eq!(leader.held_entry_count(), 0);

    // 4. CD-05: Cancelling `release_all_async` mid-remote-RPC immediately releases local locks
    //    AND dispatches remote release on Drop!
    slow_rel.store(true, Ordering::Release);
    let tx_c = uuid::Uuid::new_v4();
    let kc = encode_row_key(1, 30, &[Datum::Int64(70)]);
    node_a.lock(tx_c, kc.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();
    let _ = tokio::time::timeout(
        Duration::from_millis(15),
        node_a.release_all_async(tx_c, std::slice::from_ref(&kc)),
    )
    .await;
    assert_eq!(node_a.held_entry_count(), 0, "CD-05: local lock must be freed immediately even if remote RPC cancelled");
    // Wait for Drop fallback remote release to complete.
    let mut leader_cleared = false;
    for _ in 0..30 {
        if leader.held_entry_count() == 0 {
            leader_cleared = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(leader_cleared, "CD-05: cancelled release_all_async must still release remote lock via Drop");
    slow_rel.store(false, Ordering::Release);

    // 5. CD-04 + CD-05 (ELR commit cancellation):
    //    - `RemoteReleaseGuard` releases remote locks when commit future is cancelled AFTER `on_ord()`!
    //    - `TxnManager::abort_lost_lease` fences active interactive tx so subsequent ops & commit return WriterFenced!
    struct DistElrEngine {
        inner: Arc<PrimaryStorage>,
        leader: Arc<LockManager>,
        ord_fired: Arc<Notify>,
        block_after_ord: Arc<AtomicBool>,
        remote_release_calls: Arc<AtomicUsize>,
    }
    impl StorageEngine for DistElrEngine {
        fn has_distributed_row_locks(&self) -> bool { true }
        fn acquire_distributed_row_lock<'life0, 'async_trait>(
            &'life0 self,
            tx_id: uuid::Uuid,
            key: Bytes,
            exclusive: bool,
            timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let mode = if exclusive { LockMode::Exclusive } else { LockMode::Shared };
                self.leader.lock(tx_id, key, mode, timeout).await
            })
        }
        fn try_acquire_distributed_row_lock<'life0, 'async_trait>(
            &'life0 self,
            tx_id: uuid::Uuid,
            key: Bytes,
            exclusive: bool,
        ) -> Pin<Box<dyn Future<Output = DbResult<bool>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let mode = if exclusive { LockMode::Exclusive } else { LockMode::Shared };
                Ok(self.leader.try_lock(tx_id, key, mode))
            })
        }
        fn release_distributed_row_locks<'life0, 'async_trait>(
            &'life0 self,
            tx_id: uuid::Uuid,
            keys: Vec<Bytes>,
        ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                self.remote_release_calls.fetch_add(1, Ordering::AcqRel);
                if keys.is_empty() {
                    let all_keys: Vec<Bytes> = self
                        .leader
                        .snapshot_diagnostics()
                        .entries
                        .into_iter()
                        .filter(|e| e.holders.iter().any(|h| h.tx_id == tx_id))
                        .filter_map(|e| hex::decode(&e.key_hex).ok().map(Bytes::from))
                        .collect();
                    self.leader.release_all(tx_id, &all_keys);
                } else {
                    self.leader.release_all(tx_id, &keys);
                }
                Ok(())
            })
        }
        fn commit_batch_elr<'life0, 'async_trait>(
            &'life0 self,
            tid: TenantId,
            ops: Vec<WriteOp>,
            dur: Durability,
            on_ordered: Option<ElrReleaseFn>,
        ) -> Pin<Box<dyn Future<Output = DbResult<Lsn>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                if let Some(cb) = on_ordered {
                    cb();
                }
                self.ord_fired.notify_waiters();
                if self.block_after_ord.load(Ordering::Acquire) {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
                self.inner.commit_batch(tid, ops, dur).await
            })
        }
        fn visible_lsn(&self) -> Lsn { self.inner.visible_lsn() }
        fn writer_epoch(&self) -> u64 { self.inner.writer_epoch() }
        fn is_read_only(&self) -> bool { self.inner.is_read_only() }
        fn cluster_meta_epoch(&self) -> u64 { self.inner.cluster_meta_epoch() }
        fn catalog_meta_epoch(&self) -> u64 { self.inner.catalog_meta_epoch() }
        fn catalog_meta_lsn(&self) -> Lsn { self.inner.catalog_meta_lsn() }
        fn commit_batch<'life0, 'async_trait>(
            &'life0 self,
            tid: TenantId,
            ops: Vec<WriteOp>,
            dur: Durability,
        ) -> Pin<Box<dyn Future<Output = DbResult<Lsn>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            self.inner.commit_batch(tid, ops, dur)
        }
        fn get_raw_with_ts<'life0, 'life1, 'async_trait>(
            &'life0 self,
            uk: &'life1 [u8],
            ts: Lsn,
        ) -> Pin<Box<dyn Future<Output = DbResult<Option<(Lsn, Bytes)>>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            self.inner.get_raw_with_ts(uk, ts)
        }
        fn get_latest_commit_ts<'life0, 'life1, 'async_trait>(
            &'life0 self,
            uk: &'life1 [u8],
            ts: Lsn,
        ) -> Pin<Box<dyn Future<Output = DbResult<Option<Lsn>>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            self.inner.get_latest_commit_ts(uk, ts)
        }
        fn scan_raw<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            s: &'life1 [u8],
            e: &'life2 [u8],
            ts: Lsn,
        ) -> Pin<Box<dyn Future<Output = DbResult<Vec<(Bytes, Bytes)>>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            self.inner.scan_raw(s, e, ts)
        }
        fn scan_changes_since<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            s: &'life1 [u8],
            e: &'life2 [u8],
            a: Lsn,
            u: Lsn,
        ) -> Pin<Box<dyn Future<Output = DbResult<Vec<(Bytes, Option<Bytes>)>>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            self.inner.scan_changes_since(s, e, a, u)
        }
        fn scan_changes_since_page<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            s: &'life1 [u8],
            e: &'life2 [u8],
            a: Lsn,
            u: Lsn,
            n: usize,
            b: usize,
        ) -> Pin<Box<dyn Future<Output = DbResult<(Vec<(Bytes, Option<Bytes>)>, bool)>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            self.inner.scan_changes_since_page(s, e, a, u, n, b)
        }
        fn wait_for_lsn<'life0, 'async_trait>(
            &'life0 self,
            min_lsn: Lsn,
            timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = DbResult<Lsn>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            self.inner.wait_for_lsn(min_lsn, timeout)
        }
        fn metrics_snapshot(&self) -> StorageMetricsSnapshot {
            self.inner.metrics_snapshot()
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let inner = PrimaryStorage::open(StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() },
        group_commit_interval_ms: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    let dist_leader = Arc::new(LockManager::new());
    let ord_fired = Arc::new(Notify::new());
    let block_after_ord = Arc::new(AtomicBool::new(true));
    let remote_rel_calls = Arc::new(AtomicUsize::new(0));
    let eng: Arc<dyn StorageEngine> = Arc::new(DistElrEngine {
        inner,
        leader: dist_leader.clone(),
        ord_fired: ord_fired.clone(),
        block_after_ord: block_after_ord.clone(),
        remote_release_calls: remote_rel_calls.clone(),
    });
    let tm = TxnManager::new("cd05-cell", TxnConfig::default(), eng.clone());
    let tenant = TenantContext::default_tenant();
    let sc = tm.scoped_storage(1);
    let k_elr = encode_row_key(1, 31, &[Datum::Int64(1)]);
    let mut tx_elr = tm.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false).unwrap();
    tx_elr.put(tm.engine(), &sc, tm.lock_manager(), k_elr.clone(), Bytes::from_static(b"v1")).await.unwrap();
    assert_eq!(dist_leader.held_entry_count(), 1);

    // Spawn commit_ephemeral, wait for ELR `on_ord()` to empty local LockGuard, then ABORT future!
    let tm_c = tm.clone();
    let commit_task = tokio::spawn(async move {
        tm_c.commit_ephemeral(tx_elr, Durability::Sync, None).await
    });
    ord_fired.notified().await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    commit_task.abort();
    let _ = commit_task.await;

    // CD-05: RemoteReleaseGuard::drop MUST have dispatched remote release so leader clears k_elr!
    let mut cleared = false;
    for _ in 0..40 {
        if dist_leader.held_entry_count() == 0 && remote_rel_calls.load(Ordering::Acquire) >= 1 {
            cleared = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(cleared, "CD-05: cancelling commit after ELR on_ord() must still release remote locks");

    // CD-04: `TxnManager::abort_lost_lease` fences active interactive tx -> subsequent lock/commit returns WriterFenced!
    block_after_ord.store(false, Ordering::Release);
    let (tok, _) = tm.begin(&tenant, IsolationLevel::RepeatableRead, false).unwrap();
    {
        let mut tx = tm.lock_tx(1, tok.tx_id).await.unwrap();
        tx.acquire_lock(tm.lock_manager(), k_elr.clone(), LockMode::Exclusive).await.unwrap();
    }
    tm.abort_lost_lease(tok.tx_id);
    assert!(tm.is_tx_fenced(tok.tx_id));
    let commit_err = tm.commit(1, tok.tx_id, Durability::Sync, None).await.unwrap_err();
    assert!(
        matches!(commit_err, DbError::WriterFenced),
        "CD-04: committing lost-lease transaction must return WriterFenced, got {commit_err:?}"
    );
}

#[tokio::test]
async fn non_default_tenant_sharded_quota_leasing_shrink_growth_and_zero_cap() {
    let (_tmp, mgr) = make_mgr(30).await;
    let mut t = TenantContext::default_tenant();
    t.tenant_id = 42;
    t.tenant_slug = "acme".into();
    t.quota.max_active_txns = 32;

    // 1. Exact cap enforcement at 32 (mixed RO + RW).
    let mut toks = Vec::new();
    for i in 0..32usize {
        let ro = i % 2 == 0;
        let (tok, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, ro).unwrap();
        toks.push(tok.tx_id);
    }
    assert_eq!(mgr.active_tenant_txn_count(42), 32);
    assert_eq!(mgr.active_tenant_rw_txn_count(42), 16);
    assert!(matches!(
        mgr.begin(&t, IsolationLevel::RepeatableRead, false),
        Err(DbError::RateLimited(_))
    ));

    // 2. Roll back 16 (8 RO + 8 RW) -> next 16 succeed via reserve reuse/reclamation.
    for id in toks.drain(..16) {
        mgr.rollback(42, id).await.unwrap();
    }
    assert_eq!(mgr.active_tenant_txn_count(42), 16);
    assert_eq!(mgr.active_tenant_rw_txn_count(42), 8);
    for _ in 0..16 {
        let (tok, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
        toks.push(tok.tx_id);
    }
    assert_eq!(mgr.active_tenant_txn_count(42), 32);
    assert_eq!(mgr.active_tenant_rw_txn_count(42), 24);
    assert!(matches!(
        mgr.begin(&t, IsolationLevel::RepeatableRead, true),
        Err(DbError::RateLimited(_))
    ));

    // 3. Dynamic quota shrink (32 -> 8): immediate rejection, then exact cap at 8 once drained below.
    t.quota.max_active_txns = 8;
    assert!(matches!(
        mgr.begin(&t, IsolationLevel::RepeatableRead, false),
        Err(DbError::RateLimited(_))
    ));
    for id in toks.drain(..25) {
        mgr.rollback(42, id).await.unwrap();
    }
    assert_eq!(mgr.active_tenant_txn_count(42), 7);
    let (tok8, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
    toks.push(tok8.tx_id);
    assert_eq!(mgr.active_tenant_txn_count(42), 8);
    assert!(matches!(
        mgr.begin(&t, IsolationLevel::RepeatableRead, false),
        Err(DbError::RateLimited(_))
    ));

    // 4. Dynamic quota growth (8 -> 64): admit 56 more up to exact cap 64.
    t.quota.max_active_txns = 64;
    for _ in 0..56 {
        let (tok, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, true).unwrap();
        toks.push(tok.tx_id);
    }
    assert_eq!(mgr.active_tenant_txn_count(42), 64);
    assert!(matches!(
        mgr.begin(&t, IsolationLevel::RepeatableRead, true),
        Err(DbError::RateLimited(_))
    ));

    // 5. Dynamic shrink to 0: rejects normal txns, bypass still works, and growth back to 16 has no reserve leak.
    t.quota.max_active_txns = 0;
    assert!(matches!(
        mgr.begin(&t, IsolationLevel::RepeatableRead, true),
        Err(DbError::RateLimited(_))
    ));
    for id in toks.drain(..) {
        mgr.rollback(42, id).await.unwrap();
    }
    assert_eq!(mgr.active_tenant_txn_count(42), 0);
    assert_eq!(mgr.active_tenant_rw_txn_count(42), 0);
    assert!(matches!(
        mgr.begin(&t, IsolationLevel::RepeatableRead, false),
        Err(DbError::RateLimited(_))
    ));
    let bypass = mgr
        .begin_ephemeral_internal(&t, IsolationLevel::RepeatableRead, false)
        .unwrap();
    assert_eq!(mgr.active_tenant_txn_count(42), 1);
    assert_eq!(mgr.active_tenant_rw_txn_count(42), 1);
    mgr.rollback_ephemeral(bypass);
    assert_eq!(mgr.active_tenant_txn_count(42), 0);
    assert_eq!(mgr.active_tenant_rw_txn_count(42), 0);

    t.quota.max_active_txns = 16;
    for _ in 0..16 {
        let (tok, _) = mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
        toks.push(tok.tx_id);
    }
    assert!(matches!(
        mgr.begin(&t, IsolationLevel::RepeatableRead, false),
        Err(DbError::RateLimited(_))
    ));
    for id in toks {
        mgr.rollback(42, id).await.unwrap();
    }
    assert_eq!(mgr.active_txn_count(), 0);
    assert_eq!(mgr.active_tenant_txn_count(42), 0);
    assert_eq!(mgr.active_tenant_rw_txn_count(42), 0);
}

#[tokio::test]
async fn multithreaded_non_default_tenant_quota_stress_exact_cap_and_watermarks() {
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

    let (_tmp, mgr) = make_mgr(30).await;
    let tenants: Vec<TenantContext> = [1u64, 10, 20, 30]
        .into_iter()
        .map(|tid| {
            let mut tc = TenantContext::default_tenant();
            tc.tenant_id = tid;
            tc.tenant_slug = format!("t-{tid}");
            tc.quota.max_active_txns = 128;
            tc
        })
        .collect();

    // Phase 1: Multi-threaded exact cap & full utilization across default + 3 non-default tenants.
    for tc in &tenants {
        let barrier = Arc::new(Barrier::new(16));
        let mut handles = Vec::new();
        for w in 0..16usize {
            let m = mgr.clone();
            let t = tc.clone();
            let b = barrier.clone();
            handles.push(std::thread::spawn(move || {
                b.wait();
                let mut admitted = Vec::new();
                for i in 0..32usize {
                    let ro = (w + i) % 3 == 0;
                    if let Ok((tok, _)) = m.begin(&t, IsolationLevel::RepeatableRead, ro) {
                        admitted.push((tok.tx_id, ro));
                    }
                }
                admitted
            }));
        }
        let mut all = Vec::new();
        for h in handles {
            all.extend(h.join().unwrap());
        }
        let rw_expected = all.iter().filter(|(_, ro)| !*ro).count() as u32;
        assert_eq!(
            all.len(),
            128,
            "tenant {} must utilize full quota=128 without over-admission (got {})",
            tc.tenant_id,
            all.len()
        );
        assert_eq!(mgr.active_tenant_txn_count(tc.tenant_id), 128);
        assert_eq!(mgr.active_tenant_rw_txn_count(tc.tenant_id), rw_expected);
        for (id, _) in all {
            mgr.rollback(tc.tenant_id, id).await.unwrap();
        }
        assert_eq!(mgr.active_tenant_txn_count(tc.tenant_id), 0);
        assert_eq!(mgr.active_tenant_rw_txn_count(tc.tenant_id), 0);
    }

    // Phase 2: Independent per-tenant min_active_rw_snapshot_lsn_for_tenant & global min_active_snapshot_lsn.
    let sc10 = mgr.scoped_storage(10);
    let sc20 = mgr.scoped_storage(20);
    let (tok_ro_10, ro_10_lsn) = mgr
        .begin(&tenants[1], IsolationLevel::RepeatableRead, true)
        .unwrap();
    let lsn1 = sc10
        .commit_ops(
            vec![WriteOp::Put {
                key: encode_row_key(10, 1, &[Datum::Int64(1)]),
                value: Bytes::from_static(b"v1"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    assert!(lsn1 > ro_10_lsn);
    // RO tx on tenant 10 pins global snapshot watermark, but NOT RW watermark for tenant 10 or 20!
    assert_eq!(mgr.min_active_snapshot_lsn(), ro_10_lsn);
    assert_eq!(mgr.min_active_rw_snapshot_lsn_for_tenant(10), lsn1);
    assert_eq!(mgr.min_active_rw_snapshot_lsn_for_tenant(20), lsn1);

    let (tok_rw_10, rw_10_lsn) = mgr
        .begin(&tenants[1], IsolationLevel::RepeatableRead, false)
        .unwrap();
    let lsn2 = sc20
        .commit_ops(
            vec![WriteOp::Put {
                key: encode_row_key(20, 1, &[Datum::Int64(2)]),
                value: Bytes::from_static(b"v2"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    assert!(lsn2 > rw_10_lsn);
    let (tok_rw_20, rw_20_lsn) = mgr
        .begin(&tenants[2], IsolationLevel::RepeatableRead, false)
        .unwrap();
    let lsn3 = sc20
        .commit_ops(
            vec![WriteOp::Put {
                key: encode_row_key(20, 1, &[Datum::Int64(3)]),
                value: Bytes::from_static(b"v3"),
            }],
            Durability::Sync,
        )
        .await
        .unwrap();
    assert!(lsn3 > rw_20_lsn);

    // Tenant 10 RW pinned at rw_10_lsn; tenant 20 RW pinned at rw_20_lsn; tenant 30 unpinned at lsn3!
    assert_eq!(mgr.min_active_rw_snapshot_lsn_for_tenant(10), rw_10_lsn);
    assert_eq!(mgr.min_active_rw_snapshot_lsn_for_tenant(20), rw_20_lsn);
    assert_eq!(mgr.min_active_rw_snapshot_lsn_for_tenant(30), lsn3);
    assert_eq!(mgr.min_active_rw_snapshot_lsn(), rw_10_lsn);
    assert_eq!(mgr.min_active_snapshot_lsn(), ro_10_lsn);

    mgr.rollback(10, tok_rw_10.tx_id).await.unwrap();
    assert_eq!(mgr.min_active_rw_snapshot_lsn_for_tenant(10), lsn3);
    assert_eq!(mgr.min_active_rw_snapshot_lsn(), rw_20_lsn);
    mgr.rollback(20, tok_rw_20.tx_id).await.unwrap();
    assert_eq!(mgr.min_active_rw_snapshot_lsn_for_tenant(20), lsn3);
    assert_eq!(mgr.min_active_rw_snapshot_lsn(), lsn3);
    mgr.rollback(10, tok_ro_10.tx_id).await.unwrap();
    assert_eq!(mgr.min_active_snapshot_lsn(), lsn3);

    // Phase 3: Heavy multi-threaded churn with dynamic quota oscillation + remove_tenant races.
    let stop = Arc::new(AtomicBool::new(false));
    let dyn_quota = Arc::new(AtomicU32::new(64));
    let mut churn = Vec::new();
    for worker in 0..12usize {
        let m = mgr.clone();
        let stop_c = stop.clone();
        let q_c = dyn_quota.clone();
        churn.push(std::thread::spawn(move || {
            let tid = 100 + (worker as u64 % 4);
            let mut tc = TenantContext::default_tenant();
            tc.tenant_id = tid;
            tc.tenant_slug = format!("churn-{tid}");
            for iter in 0..400usize {
                if stop_c.load(Ordering::Relaxed) {
                    break;
                }
                tc.quota.max_active_txns = q_c.load(Ordering::Acquire);
                let ro = (worker + iter) % 2 == 0;
                let tx = if iter % 17 == 0 {
                    m.begin_ephemeral_internal(&tc, IsolationLevel::RepeatableRead, ro)
                        .ok()
                } else {
                    m.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, ro)
                        .ok()
                };
                if let Some(tx) = tx {
                    let rts = tx.read_ts;
                    assert!(
                        m.active_tenant_txn_count(tid) >= 1,
                        "active tx must be counted for tenant {tid}"
                    );
                    if !ro {
                        assert!(
                            m.active_tenant_rw_txn_count(tid) >= 1,
                            "active rw tx must be counted for tenant {tid}"
                        );
                        assert!(
                            m.min_active_rw_snapshot_lsn_for_tenant(tid) <= rts,
                            "tenant RW watermark must not advance past active tx read_ts"
                        );
                    }
                    assert!(
                        m.min_active_snapshot_lsn() <= rts,
                        "global snapshot watermark must not advance past active tx read_ts"
                    );
                    if iter % 53 == 0 {
                        m.remove_tenant(tid);
                    }
                    m.rollback_ephemeral(tx);
                }
            }
        }));
    }
    // Concurrently oscillate quota across shrink/growth/zero boundaries while workers churn.
    let q_sched = [64u32, 8, 128, 0, 16, 4, 96, 1, 32];
    for &q in q_sched.iter().cycle().take(36) {
        dyn_quota.store(q, Ordering::Release);
        std::thread::yield_now();
    }
    for h in churn {
        h.join().unwrap();
    }
    stop.store(true, Ordering::Release);

    // Phase 4: Strict linearizable simultaneous cap proof under heavy 16-thread churn for BOTH
    // chunk == 1 (`quota = 8 < 16 threads`) and chunk > 1 (`quota = 128`, 16 threads x 12-tx batches).
    for (cap_tid, cap_limit, batch_size, rounds) in [(200u64, 8u32, 1usize, 400usize), (201u64, 128u32, 12usize, 60usize)] {
        let in_flight = Arc::new(AtomicU32::new(0));
        let peak_in_flight = Arc::new(AtomicU32::new(0));
        let barrier4 = Arc::new(Barrier::new(16));
        let mut cap_workers = Vec::new();
        for w in 0..16usize {
            let m = mgr.clone();
            let inf = in_flight.clone();
            let peak = peak_in_flight.clone();
            let b = barrier4.clone();
            cap_workers.push(std::thread::spawn(move || {
                let mut tc = TenantContext::default_tenant();
                tc.tenant_id = cap_tid;
                tc.tenant_slug = format!("cap-{cap_tid}");
                tc.quota.max_active_txns = cap_limit;
                b.wait();
                for r in 0..rounds {
                    let mut held = Vec::with_capacity(batch_size);
                    for i in 0..batch_size {
                        let ro = (w + r + i) % 2 == 0;
                        if let Ok(tx) = m.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, ro) {
                            let cur = inf.fetch_add(1, Ordering::AcqRel) + 1;
                            peak.fetch_max(cur, Ordering::AcqRel);
                            assert!(
                                cur <= cap_limit,
                                "non-default tenant {cap_tid} exceeded quota {cap_limit}: simultaneous in_flight={cur}"
                            );
                            held.push(tx);
                        }
                    }
                    if r % 7 == 0 {
                        std::thread::yield_now();
                    }
                    for tx in held {
                        inf.fetch_sub(1, Ordering::AcqRel);
                        m.rollback_ephemeral(tx);
                    }
                }
            }));
        }
        for h in cap_workers {
            h.join().unwrap();
        }
        assert_eq!(in_flight.load(Ordering::Acquire), 0);
        assert!(peak_in_flight.load(Ordering::Acquire) <= cap_limit);
        assert!(peak_in_flight.load(Ordering::Acquire) >= 1);
    }

    let vis = mgr.engine().visible_lsn();
    assert_eq!(mgr.active_txn_count(), 0);
    for tid in [100u64, 101, 102, 103, 200, 201] {
        assert_eq!(mgr.active_tenant_txn_count(tid), 0);
        assert_eq!(mgr.active_tenant_rw_txn_count(tid), 0);
        assert_eq!(mgr.min_active_rw_snapshot_lsn_for_tenant(tid), vis);
        mgr.remove_tenant(tid);
    }
    assert_eq!(mgr.min_active_snapshot_lsn(), vis);
    assert_eq!(mgr.min_active_rw_snapshot_lsn(), vis);
}
