use std::sync::Arc;
use std::time::Duration;
use bytes::Bytes;
use proptest::prelude::*;
use simpledb_common::codec::encode_row_key;
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, Durability, IsolationLevel, TenantContext, TxId};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::{LockManager, LockMode, TxnManager};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]
    // Bug #4 & C-4.1, C-4.2: Random concurrent locks, upgrades, timeouts, and cancelled futures NEVER leak locks!
    #[test]
    fn prop_lock_manager_cancel_timeout_upgrade_no_leak(ops in prop::collection::vec((0u8..4, any::<bool>(), any::<bool>()), 6..18)) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap(); rt.block_on(async move {
            let lm = Arc::new(LockManager::new()); let mut handles = Vec::new(); for (k_id, exclusive, cancel_early) in ops {
                let lm = lm.clone(); handles.push(tokio::spawn(async move {
                    let tx = TxId::new_v4(); let key = Bytes::from(vec![k_id]);
                    let mode = if exclusive { LockMode::Exclusive } else { LockMode::Shared }; if cancel_early {
                        let _ = tokio::time::timeout(Duration::from_millis(2), lm.lock(tx, key.clone(), mode, Duration::from_millis(50))).await;
                    } else if lm.lock(tx, key.clone(), mode, Duration::from_millis(30)).await.is_ok() {
                        if !exclusive { let _ = lm.lock(tx, key.clone(), LockMode::Exclusive, Duration::from_millis(20)).await; }
                        tokio::task::yield_now().await;
                    }
                    lm.release_all(tx, std::slice::from_ref(&key));
                }));
            }
            for h in handles { h.await.unwrap(); }
            assert_eq!(lm.held_entry_count(), 0, "leaked lock entries after cancel/timeout/upgrade");
        });
    }
    // Bug #11 & C-4.3: StrictSnapshot detects concurrent DELETE conflicts; concurrent bank transfers conserve exact total!
    #[test]
    fn prop_strict_snapshot_delete_and_bank_conservation(transfers in prop::collection::vec((1i64..=5, 1i64..=5, 1i64..=50, any::<bool>()), 8..20)) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap(); rt.block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, ..StorageConfig::default() };
            let storage = PrimaryStorage::open(cfg).await.unwrap(); let eng: Arc<dyn simpledb_storage::StorageEngine> = storage.clone();
            let mgr = Arc::new(TxnManager::new("c", TxnConfig::default(), storage.clone())); let tenant = TenantContext::default_tenant();
            let scoped = mgr.scoped_storage(tenant.tenant_id);
            // Seed 5 accounts with 1000 each (total = 5000) + key 99 for StrictSnapshot DELETE conflict test (C-4.3)
            let mut seed = mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false).unwrap(); for id in 1..=5i64 {
                seed.put(&eng, &scoped, mgr.lock_manager(), encode_row_key(1, 1, &[Datum::Int64(id)]), Bytes::copy_from_slice(&1000i64.to_le_bytes())).await.unwrap();
            }
            let dk = encode_row_key(1, 1, &[Datum::Int64(99)]); seed.put(&eng, &scoped, mgr.lock_manager(), dk.clone(), Bytes::from_static(b"alive")).await.unwrap();
            mgr.commit_ephemeral(seed, Durability::Sync, None).await.unwrap();
            // C-4.3: StrictSnapshot tx1 reads key 99, tx2 deletes key 99 and commits -> tx1 write MUST get WriteConflict!
            let mut tx1 = mgr.begin_ephemeral(&tenant, IsolationLevel::StrictSnapshot, false).unwrap();
            let mut tx2 = mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false).unwrap();
            tx2.delete(&eng, &scoped, mgr.lock_manager(), dk.clone()).await.unwrap(); mgr.commit_ephemeral(tx2, Durability::Sync, None).await.unwrap();
            let conflict = tx1.put(&eng, &scoped, mgr.lock_manager(), dk, Bytes::from_static(b"stale")).await;
            assert!(matches!(conflict, Err(DbError::WriteConflict(_)))); mgr.rollback_ephemeral(tx1);
            // Concurrent mixed ephemeral + interactive transfers conserving total = 5000
            let mut handles = Vec::new(); for (a, b, amt, ephemeral) in transfers {
                if a == b { continue; }
                let (mgr, eng, tenant) = (mgr.clone(), eng.clone(), tenant.clone()); handles.push(tokio::spawn(async move {
                    let scoped = mgr.scoped_storage(tenant.tenant_id); let (lo, hi) = if a < b { (a, b) } else { (b, a) };
                    let (k1, k2) = (encode_row_key(1, 1, &[Datum::Int64(lo)]), encode_row_key(1, 1, &[Datum::Int64(hi)])); if ephemeral {
                        let mut tx = mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false).unwrap();
                        let b1 = i64::from_le_bytes(tx.explicit_lock_and_get(&eng, &scoped, mgr.lock_manager(), k1.clone(), LockMode::Exclusive).await.unwrap().unwrap().as_ref().try_into().unwrap());
                        let b2 = i64::from_le_bytes(tx.explicit_lock_and_get(&eng, &scoped, mgr.lock_manager(), k2.clone(), LockMode::Exclusive).await.unwrap().unwrap().as_ref().try_into().unwrap());
                        tx.put(&eng, &scoped, mgr.lock_manager(), k1, Bytes::copy_from_slice(&(b1 - amt).to_le_bytes())).await.unwrap();
                        tx.put(&eng, &scoped, mgr.lock_manager(), k2, Bytes::copy_from_slice(&(b2 + amt).to_le_bytes())).await.unwrap();
                        mgr.commit_ephemeral(tx, Durability::Async, None).await.unwrap();
                    } else {
                        let (tok, _) = mgr.begin(&tenant, IsolationLevel::RepeatableRead, false).unwrap();
                        let tx_arc = mgr.get_tx(tenant.tenant_id, tok.tx_id).await.unwrap(); {
                            let mut tx = tx_arc.lock().await;
                            let b1 = i64::from_le_bytes(tx.explicit_lock_and_get(&eng, &scoped, mgr.lock_manager(), k1.clone(), LockMode::Exclusive).await.unwrap().unwrap().as_ref().try_into().unwrap());
                            let b2 = i64::from_le_bytes(tx.explicit_lock_and_get(&eng, &scoped, mgr.lock_manager(), k2.clone(), LockMode::Exclusive).await.unwrap().unwrap().as_ref().try_into().unwrap());
                            tx.put(&eng, &scoped, mgr.lock_manager(), k1, Bytes::copy_from_slice(&(b1 - amt).to_le_bytes())).await.unwrap();
                            tx.put(&eng, &scoped, mgr.lock_manager(), k2, Bytes::copy_from_slice(&(b2 + amt).to_le_bytes())).await.unwrap();
                        }
                        mgr.commit(tenant.tenant_id, tok.tx_id, Durability::Async, None).await.unwrap();
                    }
                }));
            }
            for h in handles { h.await.unwrap(); }
            let lsn = eng.visible_lsn(); let mut sum = 0i64; for id in 1..=5i64 {
                let raw = scoped.get(&encode_row_key(1, 1, &[Datum::Int64(id)]), lsn).await.unwrap().unwrap();
                sum += i64::from_le_bytes(raw.as_ref().try_into().unwrap());
            }
            assert_eq!(sum, 5000); assert_eq!((mgr.active_txn_count(), mgr.lock_manager().held_entry_count()), (0, 0));
        });
    }
    // P0-9 / INV-NEW-06: Cancelled lock upgrade MUST preserve holder's existing Shared lock (mutual exclusion!)
    // and MUST NOT erase incoming deadlock wait-for edges from other blocked transactions!
    #[test]
    fn prop_p0_9_upgrade_cancel_preserves_shared_lock_and_deadlock_edges(key_byte in any::<u8>(), kill_waiter in any::<bool>()) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap(); rt.block_on(async move {
            let lm = Arc::new(LockManager::new()); let k1 = Bytes::from(vec![key_byte, 1]);
            let k2 = Bytes::from(vec![key_byte, 2]); let (tx_a, tx_b, tx_c) = (TxId::new_v4(), TxId::new_v4(), TxId::new_v4());
            // Part 1: tx_a and tx_b both hold Shared lock on k1. tx_a attempts upgrade S->X and times out / is aborted.
            lm.lock(tx_a, k1.clone(), LockMode::Shared, Duration::from_secs(1)).await.unwrap();
            lm.lock(tx_b, k1.clone(), LockMode::Shared, Duration::from_secs(1)).await.unwrap(); let lm_a = lm.clone();
            let k1_a = k1.clone(); let upg = tokio::spawn(async move { lm_a.lock(tx_a, k1_a, LockMode::Exclusive, Duration::from_millis(20)).await });
            tokio::time::sleep(Duration::from_millis(5)).await; if kill_waiter { lm.abort_waiters(tx_a); }
            assert!(upg.await.unwrap().is_err());
            // Release tx_b: tx_a MUST STILL HOLD Shared on k1, so tx_c MUST NOT acquire Exclusive on k1!
            lm.release_all(tx_b, std::slice::from_ref(&k1)); let c_excl = lm.lock(tx_c, k1.clone(), LockMode::Exclusive, Duration::from_millis(20)).await;
            assert!(matches!(c_excl, Err(DbError::LockWaitTimeout)), "INV-NEW-06 violated: Exclusive granted while tx_a still holds Shared!");
            // Part 2: Incoming deadlock edges preserved when tx_a has an aborted wait on k2!
            // tx_a holds Shared on k1, tx_c holds Exclusive on k2. tx_c waits on k1 (-> tx_a).
            lm.lock(tx_c, k2.clone(), LockMode::Exclusive, Duration::from_secs(1)).await.unwrap(); let (lm_c, k1_c) = (lm.clone(), k1.clone());
            let c_wait = tokio::spawn(async move { lm_c.lock(tx_c, k1_c, LockMode::Exclusive, Duration::from_millis(250)).await });
            tokio::time::sleep(Duration::from_millis(10)).await;
            // Even if tx_a previously called abort_waiters(tx_a), incoming edge (tx_c -> tx_a) MUST remain intact!
            lm.abort_waiters(tx_a); let dl = lm.lock(tx_a, k2.clone(), LockMode::Exclusive, Duration::from_millis(100)).await;
            assert!(matches!(dl, Err(DbError::Deadlock)), "INV-NEW-06 violated: missed deadlock cycle after abort_waiters(tx_a), got {dl:?}");
            lm.release_all(tx_a, std::slice::from_ref(&k1)); let _ = c_wait.await; lm.release_all(tx_c, &[k1, k2]); assert_eq!(lm.held_entry_count(), 0);
        });
    }
    // Spill-to-disk TxnWriteBuffer range_resolved + savepoint/rollback oracle matches in-memory BTreeMap!
    #[test]
    fn prop_write_buf_spill_savepoint_range_oracle(
        ops in prop::collection::vec((0u8..20, prop::option::of(prop::collection::vec(any::<u8>(), 64..200)), any::<bool>()), 10..35), lo in 0u8..20, hi in 0u8..21,
    ) {
        let dir = tempfile::tempdir().unwrap(); let mut wb = simpledb_txn::TxnWriteBuffer::new(TxId::new_v4(), 1024, Some(dir.path().to_path_buf()));
        let mut model: std::collections::BTreeMap<Bytes, Option<Bytes>> = std::collections::BTreeMap::new(); for (i, (k, v, do_sp)) in ops.into_iter().enumerate() {
            let key = Bytes::from(vec![k]); let val = v.map(Bytes::from);
            if do_sp && i % 5 == 0 { let sp = wb.savepoint(); wb.insert(key.clone(), val).unwrap(); wb.rollback_to(sp); } else { wb.insert(key.clone(), val.clone()).unwrap(); model.insert(key, val); }
        }
        let got = wb.range_resolved(&[lo], &[hi]).unwrap(); let exp: Vec<(Bytes, Option<Bytes>)> = if lo >= hi { Vec::new() } else {
            model.range(Bytes::from(vec![lo])..Bytes::from(vec![hi])).map(|(k, v)| (k.clone(), v.clone())).collect()
        }; prop_assert_eq!(got, exp);
    }
    // Bug fixes: StrictSnapshot WriteConflict releases newly acquired lock immediately (zero lock leak before rollback),
    // and concurrent init_tx CAS never exceeds max_active_txns!
    #[test]
    fn prop_strict_snapshot_conflict_no_lock_leak_and_init_tx_quota(key_id in 1i64..=100, max_txns in 1u32..=4, use_put in any::<bool>()) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap(); rt.block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, ..StorageConfig::default() };
            let storage = PrimaryStorage::open(cfg).await.unwrap(); let eng: Arc<dyn simpledb_storage::StorageEngine> = storage.clone();
            let mgr = Arc::new(TxnManager::new("c", TxnConfig::default(), storage.clone())); let mut tenant = TenantContext::default_tenant();
            let scoped = mgr.scoped_storage(tenant.tenant_id); let k = encode_row_key(1, 1, &[Datum::Int64(key_id)]);
            // Seed key
            let mut seed = mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false).unwrap();
            seed.put(&eng, &scoped, mgr.lock_manager(), k.clone(), Bytes::from_static(b"v0")).await.unwrap();
            mgr.commit_ephemeral(seed, Durability::Sync, None).await.unwrap();
            // StrictSnapshot tx1 starts BEFORE tx2 updates k and commits
            let mut tx1 = mgr.begin_ephemeral(&tenant, IsolationLevel::StrictSnapshot, false).unwrap();
            let mut tx2 = mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false).unwrap();
            tx2.put(&eng, &scoped, mgr.lock_manager(), k.clone(), Bytes::from_static(b"v1")).await.unwrap();
            mgr.commit_ephemeral(tx2, Durability::Sync, None).await.unwrap();
            // tx1 hits WriteConflict on lock_and_get_latest OR put/delete -> lock MUST be released immediately (BEFORE rollback)!
            let r1 = tx1.lock_and_get_latest(&eng, &scoped, mgr.lock_manager(), k.clone(), LockMode::Exclusive).await;
            assert!(matches!(r1, Err(DbError::WriteConflict(_))));
            assert_eq!(mgr.lock_manager().held_entry_count(), 0, "StrictSnapshot lock_and_get_latest leaked lock on WriteConflict!");
            let r2 = if use_put { tx1.put(&eng, &scoped, mgr.lock_manager(), k.clone(), Bytes::from_static(b"v2")).await } else { tx1.delete(&eng, &scoped, mgr.lock_manager(), k.clone()).await };
            assert!(matches!(r2, Err(DbError::WriteConflict(_))));
            assert_eq!(mgr.lock_manager().held_entry_count(), 0, "StrictSnapshot stage leaked lock on WriteConflict!"); mgr.rollback_ephemeral(tx1);
            // Concurrent begin() storm MUST NEVER exceed max_active_txns (even for max_active_txns == 1)!
            tenant.quota.max_active_txns = max_txns; let mut handles = Vec::new(); for _ in 0..(max_txns as usize + 6) {
                let (m, tc) = (mgr.clone(), tenant.clone()); handles.push(tokio::spawn(async move { m.begin(&tc, IsolationLevel::RepeatableRead, true) }));
            }
            let mut ok_txns = Vec::new(); for h in handles { if let Ok((tok, _)) = h.await.unwrap() { ok_txns.push(tok.tx_id); } }
            assert!(ok_txns.len() <= max_txns as usize, "active txns {} exceeded quota {}", ok_txns.len(), max_txns);
            assert_eq!(mgr.active_txn_count(), ok_txns.len()); for id in ok_txns { mgr.rollback(tenant.tenant_id, id).await.unwrap(); }
            assert_eq!(mgr.active_txn_count(), 0);
        });
    }
    // Unified per-tenant sharded quota leasing: arbitrary default & non-default tenants enforce
    // exact caps across concurrent threads, dynamic shrink/growth, and exact RO/RW counts.
    #[test]
    fn prop_per_tenant_sharded_quota_cap_shrink_growth_and_counts(
        tid in prop_oneof![Just(1u64), 2u64..=1000u64],
        q1 in 0u32..=12,
        q2 in 0u32..=12,
        rw_flags in prop::collection::vec(any::<bool>(), 4..24),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
        rt.block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, ..StorageConfig::default() };
            let storage = PrimaryStorage::open(cfg).await.unwrap();
            let mgr = TxnManager::new("prop-quota", TxnConfig::default(), storage);
            let mut tc = TenantContext::default_tenant();
            tc.tenant_id = tid;
            tc.tenant_slug = format!("pt-{tid}");
            tc.quota.max_active_txns = q1;

            let mut handles = Vec::new();
            for &is_rw in &rw_flags {
                let (m, t) = (mgr.clone(), tc.clone());
                handles.push(tokio::spawn(async move {
                    m.begin(&t, IsolationLevel::RepeatableRead, !is_rw).map(|(tok, _)| (tok.tx_id, is_rw))
                }));
            }
            let mut active = Vec::new();
            for h in handles {
                if let Ok(item) = h.await.unwrap() {
                    active.push(item);
                }
            }
            let exp_admitted = rw_flags.len().min(q1 as usize);
            prop_assert!(active.len() <= q1 as usize);
            prop_assert_eq!(active.len(), exp_admitted);
            let rw_active = active.iter().filter(|(_, rw)| *rw).count() as u32;
            prop_assert_eq!(mgr.active_tenant_txn_count(tid), active.len() as u32);
            prop_assert_eq!(mgr.active_tenant_rw_txn_count(tid), rw_active);

            // Transition dynamically to q2 (shrink, grow, or equal) and verify strict cap.
            tc.quota.max_active_txns = q2;
            let mut more = Vec::new();
            for i in 0..(q2 as usize + 4) {
                let ro = i % 2 == 0;
                if let Ok((tok, _)) = mgr.begin(&tc, IsolationLevel::RepeatableRead, ro) {
                    more.push((tok.tx_id, !ro));
                }
            }
            let expected_more = (q2 as usize).saturating_sub(active.len());
            prop_assert_eq!(more.len(), expected_more);
            active.extend(more);
            let total_rw = active.iter().filter(|(_, rw)| *rw).count() as u32;
            prop_assert_eq!(mgr.active_tenant_txn_count(tid), active.len() as u32);
            prop_assert_eq!(mgr.active_tenant_rw_txn_count(tid), total_rw);

            for (id, _) in active {
                mgr.rollback(tid, id).await.unwrap();
            }
            prop_assert_eq!(mgr.active_txn_count(), 0);
            prop_assert_eq!(mgr.active_tenant_txn_count(tid), 0);
            prop_assert_eq!(mgr.active_tenant_rw_txn_count(tid), 0);
            mgr.remove_tenant(tid);
            Ok(())
        })?;
    }
}
