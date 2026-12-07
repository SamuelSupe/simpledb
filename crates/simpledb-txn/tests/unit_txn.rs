use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use simpledb_common::codec::encode_row_key;
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, DbError, Durability, IsolationLevel, TenantContext};
use simpledb_storage::{PrimaryStorage, WriteOp};
use simpledb_txn::{LockMode, TxnManager};

async fn make_mgr(ttl_secs: u64) -> (tempfile::TempDir, Arc<TxnManager>) {
    let tmp = tempfile::tempdir().unwrap();
    let scfg = StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }, group_commit_interval_ms: 2, ..Default::default() };
    let storage = PrimaryStorage::open(scfg).await.unwrap();
    (tmp, TxnManager::new("cell-1", TxnConfig { lock_wait_timeout_ms: 2000, interactive_tx_idle_ttl_secs: ttl_secs, idempotency_ttl_secs: 600, ..TxnConfig::default() }, storage))
}

#[tokio::test]
async fn deadlock_detected_immediately() {
    let (_tmp, mgr) = make_mgr(30).await;
    let t = TenantContext::default_tenant();
    let ((ta, _), (tb, _)) = (mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap(), mgr.begin(&t, IsolationLevel::RepeatableRead, false).unwrap());
    let (k1, k2) = (encode_row_key(1, 1, &[Datum::Int64(1)]), encode_row_key(1, 1, &[Datum::Int64(2)]));
    mgr.lock_manager().lock(ta.tx_id, k1.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();
    mgr.lock_manager().lock(tb.tx_id, k2.clone(), LockMode::Exclusive, Duration::from_secs(2)).await.unwrap();
    let (lm, a_id, b_id, k1c, k2c) = (mgr.lock_manager().clone(), ta.tx_id, tb.tx_id, k1.clone(), k2.clone());
    let h_a = tokio::spawn(async move { lm.lock(a_id, k2c, LockMode::Exclusive, Duration::from_secs(2)).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(matches!(mgr.lock_manager().lock(b_id, k1c, LockMode::Exclusive, Duration::from_secs(2)).await, Err(DbError::Deadlock)));
    mgr.lock_manager().release_all(b_id, &[k2]);
    h_a.await.unwrap().unwrap();
    mgr.lock_manager().release_all(a_id, &[k1]);
}

#[tokio::test]
async fn concurrent_bank_transfers_preserve_total_balance() {
    let (_tmp, mgr) = make_mgr(30).await;
    let (t, scoped) = (TenantContext::default_tenant(), mgr.scoped_storage(1));
    let keys: Vec<Bytes> = (0..10).map(|i| encode_row_key(1, 1, &[Datum::Int64(i)])).collect();
    scoped.commit_ops(keys.iter().map(|k| WriteOp::Put { key: k.clone(), value: Bytes::from(1000i64.to_le_bytes().to_vec()) }).collect(), Durability::Sync).await.unwrap();
    let mut handles = Vec::new();
    for w in 0..40usize {
        let (m, ks, tc) = (mgr.clone(), keys.clone(), t.clone());
        handles.push(tokio::spawn(async move {
            let sc = m.scoped_storage(1);
            for s in 0..5usize {
                let (a, b) = ((w + s) % 10, (w * 3 + s + 1) % 10);
                if a == b { continue; }
                let (lo, hi) = if a < b { (a, b) } else { (b, a) };
                let mut tx = m.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap();
                let ba = i64::from_le_bytes(tx.lock_and_get_latest(m.engine(), &sc, m.lock_manager(), ks[lo].clone(), LockMode::Exclusive).await.unwrap().unwrap().as_ref().try_into().unwrap());
                let bb = i64::from_le_bytes(tx.lock_and_get_latest(m.engine(), &sc, m.lock_manager(), ks[hi].clone(), LockMode::Exclusive).await.unwrap().unwrap().as_ref().try_into().unwrap());
                tx.put(m.engine(), &sc, m.lock_manager(), ks[lo].clone(), Bytes::from((ba - 1).to_le_bytes().to_vec())).await.unwrap();
                tx.put(m.engine(), &sc, m.lock_manager(), ks[hi].clone(), Bytes::from((bb + 1).to_le_bytes().to_vec())).await.unwrap();
                m.commit_ephemeral(tx, Durability::Sync, None).await.unwrap();
            }
        }));
    }
    for h in handles { h.await.unwrap(); }
    let lsn = mgr.engine().visible_lsn();
    let mut total = 0i64;
    for k in &keys { total += i64::from_le_bytes(scoped.get(k, lsn).await.unwrap().unwrap().as_ref().try_into().unwrap()); }
    assert_eq!(total, 10_000);
    assert_eq!(mgr.lock_manager().held_entry_count(), 0);
}

#[tokio::test]
async fn cross_tenant_tx_hijack_blocked_and_idempotency_works() {
    let (_tmp, mgr) = make_mgr(30).await;
    let (t1, payload) = (TenantContext::default_tenant(), Bytes::from_static(br#"{"ok":true}"#));
    let (tok, _) = mgr.begin(&t1, IsolationLevel::RepeatableRead, false).unwrap();
    assert!(matches!(mgr.get_tx(2, tok.tx_id).await, Err(DbError::Forbidden(_))));
    mgr.commit(1, tok.tx_id, Durability::Sync, Some(("order-123".into(), payload.clone()))).await.unwrap();
    assert_eq!(mgr.lookup_idempotency(1, "order-123").await.unwrap(), Some(payload));
    assert_eq!(mgr.lookup_idempotency(2, "order-123").await.unwrap(), None);
}
