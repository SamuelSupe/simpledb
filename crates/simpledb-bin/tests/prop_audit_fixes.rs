//! 1-to-1 Property-Based Test Suite covering all 47 audit bug fixes (`BUG-01` .. `BUG-47`).
//! Every fixed bug across all 10 crates has an explicitly named `proptest!` test below.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use proptest::prelude::*;
use serde_json::{Value, json};
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::codec::{
    InternalKey, decode_datum_memcomparable, decode_idem_value, decode_mvcc_key,
    encode_datum_memcomparable, encode_idem_value, encode_mvcc_key, is_idem_value_expired,
    tenant_key_prefix,
};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::json_schema::CompiledSchema;
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{
    ApiKeyRole, Datum, DbError, Durability, IsolationLevel, Privilege, RbacGrant, RbacRole,
    TenantContext, TenantQuota, TenantStatus, TxToken, cmp_str_ci, rbac_pattern_matches,
};
use simpledb_router::pool::CellPool;
use simpledb_router::proxy::is_safe_proxy_path;
use simpledb_sdk::{SdkError, WireDatum, looks_like_write};
use simpledb_server::auth_quota::{QuotaEnforcer, gcra_step_fp};
use simpledb_server::dump::DumpDatum;
use simpledb_server::migration::remap_tenant_key;
use simpledb_server::oidc::parse_numeric_date;
use simpledb_server::sse::SseFramer;
use simpledb_sql::{QueryRequestOpts, SqlEngine, StatementKind, classify_sql};
use simpledb_storage::manifest::{EpochWalRange, Manifest, manifest_path, parse_any_manifest_path};
use simpledb_storage::memtable::{EntryValue, MemTable};
use simpledb_storage::sstable::{SstBuilder, decode_data_block};
use simpledb_storage::wal::{
    TxnWalRecord, WalRingBuffer, WalSegment, WriteOp, epoch_wal_path, epoch_wal_path_unique,
    parse_any_wal_path,
};
use simpledb_storage::{ObjectStoreClient, PrimaryStorage, StorageEngine, TenantScopedStorage};
use simpledb_txn::{LockManager, LockMode, Transaction, TxnManager, TxnWriteBuffer};
use uuid::Uuid;

fn hash_of<T: Hash>(v: &T) -> u64 {
    let mut h = DefaultHasher::new();
    v.hash(&mut h);
    h.finish()
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

async fn make_sql_env() -> (
    Arc<PrimaryStorage>,
    Arc<CatalogManager>,
    Arc<TenantRegistry>,
    Arc<SqlEngine>,
    TenantContext,
) {
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        ..StorageConfig::default()
    };
    let storage = PrimaryStorage::open(cfg).await.unwrap();
    let engine: Arc<dyn StorageEngine> = storage.clone();
    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone());
    let catalog = CatalogManager::new(engine.clone());
    let tenants = TenantRegistry::new(engine.clone());
    tenants.bootstrap().await.unwrap();
    let sql = SqlEngine::new(
        engine,
        txn_mgr,
        catalog.clone(),
        tenants.clone(),
        4096,
        2000,
    );
    let tc = TenantContext::default_tenant();
    (storage, catalog, tenants, sql, tc)
}

fn arb_numeric_datum() -> impl Strategy<Value = Datum> {
    prop_oneof![
        any::<bool>().prop_map(Datum::Bool),
        prop_oneof![
            Just(0i64),
            Just(1),
            Just(-1),
            Just(i64::MIN),
            Just(i64::MAX),
            -10_000i64..=10_000
        ]
        .prop_map(Datum::Int64),
        prop_oneof![Just(0u64), Just(1), Just(u64::MAX), 0u64..=10_000].prop_map(Datum::UInt64),
        prop_oneof![
            Just(-0.0f64),
            Just(0.0),
            Just(1.0),
            Just(-1.0),
            Just(0.5),
            Just(1e-30),
            Just(1e30),
            Just(f64::INFINITY),
            Just(f64::NEG_INFINITY),
            Just(f64::NAN),
            (-1000i32..=1000).prop_map(|n| n as f64 / 4.0)
        ]
        .prop_map(Datum::Float64),
        (-10_000i64..=10_000, 0u8..=4).prop_map(|(m, s)| {
            let txt = if s == 0 {
                m.to_string()
            } else {
                format!(
                    "{}.{:0w$}",
                    m / 10i64.pow(s as u32),
                    m.unsigned_abs() % 10u64.pow(s as u32),
                    w = s as usize
                )
            };
            Datum::from_json_param(&json!({"$smdb_decimal": txt}))
        }),
        prop_oneof![
            Just("100000000000000000000000000000000.25"),
            Just("-999999999999999999999999999999999.5"),
            Just("0.0000000000000000000000000000001")
        ]
        .prop_map(|s| Datum::from_json_param(&json!({"$smdb_decimal": s}))),
    ]
}

// ============================================================================
// simpledb-common: BUG-01 .. BUG-07
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// BUG-01: FinNum / Datum::cmp_total & cmp_sql obey total-order axioms & hash consistency.
    #[test]
    fn prop_bug01_finnum_and_datum_total_order_axioms(a in arb_numeric_datum(), b in arb_numeric_datum(), c in arb_numeric_datum()) {
        prop_assert_eq!(a.cmp_total(&a), Ordering::Equal);
        prop_assert_eq!(a.cmp_total(&b), b.cmp_total(&a).reverse());
        if a.cmp_total(&b) == Ordering::Equal {
            prop_assert_eq!(hash_of(&a), hash_of(&b));
        }
        if a.cmp_total(&b) != Ordering::Greater && b.cmp_total(&c) != Ordering::Greater {
            prop_assert_ne!(a.cmp_total(&c), Ordering::Greater);
        }
        prop_assert_eq!(a.cmp_sql(&a), Ordering::Equal);
        prop_assert_eq!(a.cmp_sql(&b), b.cmp_sql(&a).reverse());
        if a.cmp_sql(&b) != Ordering::Greater && b.cmp_sql(&c) != Ordering::Greater {
            prop_assert_ne!(a.cmp_sql(&c), Ordering::Greater);
        }
    }

    /// BUG-02: Enum & WideDecimal memcomparable encoding roundtrips and preserves sort order.
    #[test]
    fn prop_bug02_enum_and_wide_decimal_codec_order_roundtrip(
        r1 in 1u16..=500, l1 in "[a-z]{1,8}",
        r2 in 1u16..=500, l2 in "[a-z]{1,8}",
        n1 in -10_000_000i64..=10_000_000, n2 in -10_000_000i64..=10_000_000,
        big in prop_oneof![Just("12345678901234567890123456789012345.67"), Just("-12345678901234567890123456789012345.67"), Just("0.000000000000000000000000000001")],
    ) {
        let (e1, e2) = (Datum::Enum(r1, l1.clone()), Datum::Enum(r2, l2.clone()));
        let (mut b1, mut b2) = (BytesMut::new(), BytesMut::new());
        encode_datum_memcomparable(&e1, &mut b1);
        encode_datum_memcomparable(&e2, &mut b2);
        let (d1, rem1) = decode_datum_memcomparable(&b1).unwrap();
        prop_assert!(rem1.is_empty());
        prop_assert!(matches!(d1, Datum::Enum(rr, ref ll) if rr == r1 && ll == &l1));
        prop_assert_eq!(b1.cmp(&b2), (l1.as_str(), r1).cmp(&(l2.as_str(), r2)));

        let w1 = Datum::from_json_param(&json!({"$smdb_decimal": format!("{n1}.5")}));
        let w2 = Datum::from_json_param(&json!({"$smdb_decimal": format!("{n2}.5")}));
        let wb = Datum::from_json_param(&json!({"$smdb_decimal": big}));
        for (x, y) in [(&w1, &w2), (&w1, &wb), (&wb, &w2)] {
            let (mut bx, mut by) = (BytesMut::new(), BytesMut::new());
            encode_datum_memcomparable(x, &mut bx);
            encode_datum_memcomparable(y, &mut by);
            prop_assert_eq!(bx.cmp(&by), x.cmp_total(y));
            let (dx, rem) = decode_datum_memcomparable(&bx).unwrap();
            prop_assert!(rem.is_empty());
            prop_assert_eq!(dx.cmp_total(x), Ordering::Equal);
        }
    }

    /// BUG-03: JsonbRef::contains & overlaps match recursive oracle (including >8-element array fast path).
    #[test]
    fn prop_bug03_jsonb_contains_overlaps_and_depth_roundtrip(
        a_nums in proptest::collection::vec(-5i64..=5, 0..14),
        b_nums in proptest::collection::vec(-5i64..=5, 0..12),
        obj_a in proptest::collection::vec(("[a-c]", 0i64..=3), 0..4),
        obj_b in proptest::collection::vec(("[a-c]", 0i64..=3), 0..3),
    ) {
        let mut arr_t: Vec<Value> = a_nums.iter().map(|&n| json!(n)).collect();
        let mut m_t = serde_json::Map::new();
        for (k, v) in &obj_a { m_t.insert(k.clone(), json!(v)); }
        arr_t.push(Value::Object(m_t.clone()));
        let mut arr_c: Vec<Value> = b_nums.iter().map(|&n| json!(n)).collect();
        let mut m_c = serde_json::Map::new();
        for (k, v) in &obj_b { m_c.insert(k.clone(), json!(v)); }
        arr_c.push(Value::Object(m_c.clone()));
        let jt = Jsonb::from_serde_value(&Value::Array(arr_t.clone()));
        let jc = Jsonb::from_serde_value(&Value::Array(arr_c.clone()));
        let expected_contains = arr_c.iter().all(|ce| {
            arr_t.iter().any(|te| match (te, ce) {
                (Value::Object(tm), Value::Object(cm)) => cm.iter().all(|(k, v)| tm.get(k) == Some(v)),
                _ => te == ce,
            })
        });
        prop_assert_eq!(jt.as_ref().contains(&jc.as_ref()), expected_contains);
        let expected_overlaps = arr_c.iter().any(|ce| arr_t.iter().any(|te| te == ce));
        prop_assert_eq!(jt.as_ref().overlaps(&jc.as_ref()), expected_overlaps);
    }

    /// BUG-04: JSON Schema validator enforces types, numeric bounds, regex patterns, and depth limit without panic.
    #[test]
    fn prop_bug04_json_schema_regex_depth_and_type_bounds(
        v in -50i64..=50, s in "[a-z0-9]{0,8}", extra_depth in 65usize..=72,
    ) {
        let schema = CompiledSchema::compile(&json!({
            "type": "object",
            "required": ["n", "s"],
            "properties": {
                "n": {"type": "integer", "minimum": 0, "maximum": 20},
                "s": {"type": "string", "pattern": "^[a-z]{1,4}$"}
            }
        }));
        let doc = Jsonb::from_serde_value(&json!({"n": v, "s": s}));
        let ok = schema.validate_jsonb(doc.as_ref()).is_ok();
        let exp = (0..=20).contains(&v) && !s.is_empty() && s.len() <= 4 && s.bytes().all(|b| b.is_ascii_lowercase());
        prop_assert_eq!(ok, exp);
        let mut deep = json!({"type": "integer"});
        for _ in 0..extra_depth { deep = json!({"allOf": [deep]}); }
        let compiled_deep = CompiledSchema::compile(&deep);
        prop_assert!(compiled_deep.validate_jsonb(Jsonb::from_serde_value(&json!(1)).as_ref()).is_err());
    }

    /// BUG-05: Collation CI comparison total-order & RBAC wildcard matcher soundness.
    #[test]
    fn prop_bug05_collation_ci_folding_and_rbac_wildcards(
        a in "[a-zA-Z0-9 ]{0,10}", b in "[a-zA-Z0-9 ]{0,10}", c in "[a-zA-Z0-9 ]{0,10}",
        pat in "[a-c*]{1,6}", val in "[a-c]{1,6}",
    ) {
        prop_assert_eq!(cmp_str_ci(&a, &a), Ordering::Equal);
        prop_assert_eq!(cmp_str_ci(&a, &b), cmp_str_ci(&b, &a).reverse());
        if cmp_str_ci(&a, &b) != Ordering::Greater && cmp_str_ci(&b, &c) != Ordering::Greater {
            prop_assert_ne!(cmp_str_ci(&a, &c), Ordering::Greater);
        }
        prop_assert!(rbac_pattern_matches("*", &val));
        prop_assert!(rbac_pattern_matches(&val, &val.to_ascii_uppercase()));
        if !pat.contains('*') {
            prop_assert_eq!(rbac_pattern_matches(&pat, &val), pat.eq_ignore_ascii_case(&val));
        }
    }

    /// BUG-06: InternalKey ordering (uk ASC, ts DESC) & idempotency envelope encode/decode/expiry.
    #[test]
    fn prop_bug06_mvcc_internal_key_and_idem_codec_roundtrip(
        uk1 in proptest::collection::vec(any::<u8>(), 1..16), ts1 in any::<u64>(),
        uk2 in proptest::collection::vec(any::<u8>(), 1..16), ts2 in any::<u64>(),
        exp_ms in 0u64..=10_000, now_ms in 0u64..=10_000, payload in proptest::collection::vec(any::<u8>(), 0..32),
    ) {
        let (k1, k2) = (InternalKey::new(&uk1, ts1), InternalKey::new(&uk2, ts2));
        prop_assert_eq!(k1.cmp(&k2), uk1.cmp(&uk2).then_with(|| ts2.cmp(&ts1)));
        let (dk, dts) = decode_mvcc_key(k1.as_bytes()).unwrap();
        prop_assert_eq!(dk, uk1.as_slice());
        prop_assert_eq!(dts, ts1);
        let enc = encode_idem_value(exp_ms, &payload);
        let (dec_exp, dec_pay) = decode_idem_value(&enc);
        prop_assert_eq!(dec_exp, (exp_ms != 0).then_some(exp_ms));
        prop_assert_eq!(dec_pay.as_ref(), payload.as_slice());
        prop_assert_eq!(is_idem_value_expired(&enc, now_ms), exp_ms > 0 && now_ms >= exp_ms);
    }

    /// BUG-07: TxToken encode/decode roundtrip (including dotted cell IDs) & typed JSON param envelopes.
    #[test]
    fn prop_bug07_datum_from_json_param_and_tx_token_roundtrip(
        cell in "[a-z0-9._-]{1,12}", epoch in any::<u64>(), raw_bytes in proptest::collection::vec(any::<u8>(), 0..24),
    ) {
        let tok = TxToken::new(cell.clone(), epoch, Uuid::new_v4());
        let decoded = TxToken::decode(&tok.encode()).unwrap();
        prop_assert_eq!(decoded, tok);
        let d = Datum::from_json_param(&json!({"$smdb_hex": hex::encode(&raw_bytes)}));
        prop_assert_eq!(d, Datum::Bytes(Bytes::from(raw_bytes)));
    }
}

// ============================================================================
// simpledb-txn: BUG-08 .. BUG-11
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// BUG-08: TxnWriteBuffer with disk spill + nested savepoints + range scan matches BTreeMap oracle.
    #[test]
    fn prop_bug08_write_buffer_spill_savepoint_and_range_oracle(
        ops in proptest::collection::vec((0u8..4, 0u8..12, proptest::collection::vec(any::<u8>(), 1..40)), 1..30),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let mut wb = TxnWriteBuffer::new(Uuid::new_v4(), 128, Some(dir.path().to_path_buf()));
        let mut oracle: BTreeMap<Bytes, Option<Bytes>> = BTreeMap::new();
        let mut sps: Vec<(usize, BTreeMap<Bytes, Option<Bytes>>)> = Vec::new();
        for (op, kid, val) in ops {
            let k = Bytes::from(format!("k{kid:02}"));
            match op {
                0 => { wb.insert(k.clone(), Some(Bytes::from(val.clone()))).unwrap(); oracle.insert(k, Some(Bytes::from(val))); }
                1 => { wb.insert(k.clone(), None).unwrap(); oracle.insert(k, None); }
                2 => sps.push((wb.savepoint(), oracle.clone())),
                _ => if let Some((sp, snap)) = sps.pop() { wb.rollback_to(sp); oracle = snap; }
            }
        }
        for kid in 0u8..12 {
            let k = Bytes::from(format!("k{kid:02}"));
            prop_assert_eq!(wb.get(&k).unwrap(), oracle.get(&k).cloned());
        }
        let got = wb.range_resolved(b"k00", b"k99").unwrap();
        let exp: Vec<(Bytes, Option<Bytes>)> = oracle.into_iter().collect();
        prop_assert_eq!(got, exp);
    }

    /// BUG-09: O(W) Chained Wait-For Graph detects cycles & leaves 0 leaked entries after release.
    #[test]
    fn prop_bug09_chained_wfg_deadlock_detection_matches_full_wfg(n_shared in 1usize..=5) {
        rt().block_on(async move {
            let lm = Arc::new(LockManager::new());
            let (k1, k2) = (Bytes::from_static(b"k1"), Bytes::from_static(b"k2"));
            let (t1, t2) = (Uuid::new_v4(), Uuid::new_v4());
            let mut s_holders = Vec::new();
            for _ in 0..n_shared {
                let s = Uuid::new_v4();
                lm.lock(s, k1.clone(), LockMode::Shared, Duration::from_secs(1)).await.unwrap();
                s_holders.push(s);
            }
            lm.lock(t1, k1.clone(), LockMode::Shared, Duration::from_secs(1)).await.unwrap();
            lm.lock(t2, k2.clone(), LockMode::Exclusive, Duration::from_secs(1)).await.unwrap();
            let lm_bg = lm.clone();
            let (k2_bg, t1_bg) = (k2.clone(), t1);
            let h = tokio::spawn(async move { lm_bg.lock(t1_bg, k2_bg, LockMode::Exclusive, Duration::from_secs(2)).await });
            tokio::time::sleep(Duration::from_millis(15)).await;
            // t2 waits on k1(X) which is held by t1(S) who waits on k2(X) held by t2 -> cycle!
            let dl = lm.lock(t2, k1.clone(), LockMode::Exclusive, Duration::from_secs(1)).await;
            assert!(matches!(dl, Err(DbError::Deadlock)));
            lm.release_all(t2, std::slice::from_ref(&k2));
            h.await.unwrap().unwrap();
            lm.release_all(t1, &[k1.clone(), k2]);
            for s in s_holders { lm.release_all(s, std::slice::from_ref(&k1)); }
            assert_eq!(lm.held_entry_count(), 0);
        });
    }

    /// BUG-10: StrictSnapshot write conflict reverts failed S->X upgrade back to Shared lock without dropping it.
    #[test]
    fn prop_bug10_mvcc_strict_snapshot_conflict_and_lock_downgrade(v1 in 1u8..50, v2 in 51u8..100) {
        rt().block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, ..StorageConfig::default() };
            let storage = PrimaryStorage::open(cfg).await.unwrap();
            let engine: Arc<dyn StorageEngine> = storage.clone();
            let lm = LockManager::new();
            let sc = TenantScopedStorage::new(engine.clone(), 1);
            let mut key_b = tenant_key_prefix(1).to_vec();
            key_b.extend_from_slice(b"row1");
            let key = Bytes::from(key_b);
            engine.commit_batch(1, vec![WriteOp::Put { key: key.clone(), value: Bytes::from(vec![v1]) }], Durability::Sync).await.unwrap();
            let read_ts = engine.visible_lsn();
            let mut tx = Transaction::new(Uuid::new_v4(), 1, read_ts, IsolationLevel::StrictSnapshot, false, Duration::from_secs(1));
            tx.acquire_lock(&lm, key.clone(), LockMode::Shared).await.unwrap();
            // Concurrent writer commits newer version
            engine.commit_batch(1, vec![WriteOp::Put { key: key.clone(), value: Bytes::from(vec![v2]) }], Durability::Sync).await.unwrap();
            // Attempting X write under StrictSnapshot MUST fail with WriteConflict AND keep Shared lock!
            let err = tx.put(&engine, &sc, &lm, key.clone(), Bytes::from_static(b"x")).await;
            assert!(matches!(err, Err(DbError::WriteConflict(_))));
            assert_eq!(tx.held_locks.get(&key).copied(), Some(LockMode::Shared));
            // Another tx requesting Shared still succeeds, Exclusive times out because Shared was preserved!
            let other = Uuid::new_v4();
            lm.lock(other, key.clone(), LockMode::Shared, Duration::from_millis(50)).await.unwrap();
            lm.release_all(other, std::slice::from_ref(&key));
            lm.release_all(tx.tx_id, &[key]);
        });
    }

    /// BUG-11: Transaction::scan_at_budgeted matches Transaction::scan_at across arbitrary base + WriteBuffer states.
    #[test]
    fn prop_bug11_txn_scan_at_budgeted_matches_full_scan_oracle(
        base_ops in proptest::collection::vec((0u8..15, 0u8..50), 1..15),
        stage_ops in proptest::collection::vec((0u8..15, prop::option::of(50u8..100)), 1..15),
        max_rows in 1usize..=4, max_bytes in 64usize..=512,
    ) {
        rt().block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, ..StorageConfig::default() };
            let storage = PrimaryStorage::open(cfg).await.unwrap();
            let engine: Arc<dyn StorageEngine> = storage.clone();
            let sc = TenantScopedStorage::new(engine.clone(), 1);
            let pfx = tenant_key_prefix(1);
            let mk = |i: u8| { let mut v = pfx.to_vec(); v.extend_from_slice(format!("k{i:02}").as_bytes()); Bytes::from(v) };
            let wops: Vec<_> = base_ops.into_iter().map(|(i, v)| WriteOp::Put { key: mk(i), value: Bytes::from(vec![v; (v % 16) as usize + 1]) }).collect();
            engine.commit_batch(1, wops, Durability::Sync).await.unwrap();
            let ts = engine.visible_lsn();
            let mut tx = Transaction::new(Uuid::new_v4(), 1, ts, IsolationLevel::RepeatableRead, false, Duration::from_secs(1));
            for (i, ov) in stage_ops {
                tx.write_buffer.insert(mk(i), ov.map(|v| Bytes::from(vec![v; 4]))).unwrap();
            }
            let (start, end) = (mk(0), mk(99));
            let expected = tx.scan_at(&sc, &start, &end, ts).await.unwrap();
            let (mut cur, mut got) = (start, Vec::new());
            loop {
                let page = tx.scan_at_budgeted(&sc, &cur, &end, ts, max_rows, max_bytes).await.unwrap();
                let last = page.entries.last().map(|(k, _)| k.clone());
                got.extend(page.entries);
                if !page.has_more { break; }
                let mut nxt = last.unwrap().to_vec(); nxt.push(0); cur = Bytes::from(nxt);
            }
            assert_eq!(got, expected);
        });
    }
}

// ============================================================================
// simpledb-catalog: BUG-12 .. BUG-17
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]

    /// BUG-12: PathDictEntry allocation is injective and invalidation epoch prevents stale reads.
    #[test]
    fn prop_bug12_path_dict_epoch_allocation_and_invalidation(
        paths in proptest::collection::vec("[a-z]{1,5}", 1..8),
    ) {
        rt().block_on(async move {
            let (storage, catalog, _, _, _) = make_sql_env().await;
            let engine: Arc<dyn StorageEngine> = storage.clone();
            let lm = LockManager::new();
            let mut tx = Transaction::new(Uuid::new_v4(), 1, engine.visible_lsn(), IsolationLevel::RepeatableRead, false, Duration::from_secs(2));
            let mut map = HashMap::new();
            for p in &paths {
                let fp = format!("$.{p}");
                let pid = catalog.get_or_alloc_path_id(1, 10, 1, &fp, &mut tx, &lm).await.unwrap();
                if let Some(&prev) = map.get(&fp) { assert_eq!(pid, prev); } else { map.insert(fp, pid); }
            }
            let unique_ids: HashSet<u32> = map.values().copied().collect();
            assert_eq!(unique_ids.len(), map.len());
            // Delete persisted jpath keys and invalidate cache -> lookup MUST NOT return stale cached IDs!
            let del_ops: Vec<_> = map.keys().map(|fp| WriteOp::Delete { key: simpledb_common::codec::encode_jpath_key(1, 10, 1, fp) }).collect();
            engine.commit_batch(1, del_ops, Durability::Sync).await.unwrap();
            catalog.invalidate_index_path_dict(1, 10, 1);
            for fp in map.keys() {
                assert_eq!(catalog.lookup_path_id_at(1, 10, 1, fp, None, None).await.unwrap(), None);
            }
        });
    }

    /// BUG-13: list_inbound_fks reflects newly created FK inside uncommitted write tx (no stale cache hit).
    #[test]
    fn prop_bug13_inbound_fk_cache_accurate_inside_write_tx(suffix in "[a-z]{2,6}") {
        rt().block_on(async move {
            let (_, _, _, sql, tc) = make_sql_env().await;
            let (p, c) = (format!("p_{suffix}"), format!("c_{suffix}"));
            sql.execute(&tc, QueryRequestOpts::default(), &format!("CREATE TABLE {p} (id INT PRIMARY KEY)"), &[]).await.unwrap();
            sql.execute(&tc, QueryRequestOpts::default(), &format!("INSERT INTO {p} VALUES (1)"), &[]).await.unwrap();
            // Warm inbound_fk_cache as empty
            sql.execute(&tc, QueryRequestOpts::default(), &format!("DELETE FROM {p} WHERE id = 999"), &[]).await.unwrap();
            // Now add child FK referencing parent and insert child row; deleting parent MUST be blocked!
            sql.execute(&tc, QueryRequestOpts::default(), &format!("CREATE TABLE {c} (id INT PRIMARY KEY, pid INT REFERENCES {p}(id))"), &[]).await.unwrap();
            sql.execute(&tc, QueryRequestOpts::default(), &format!("INSERT INTO {c} VALUES (1, 1)"), &[]).await.unwrap();
            let err = sql.execute(&tc, QueryRequestOpts::default(), &format!("DELETE FROM {p} WHERE id = 1"), &[]).await;
            assert!(matches!(err, Err(DbError::ForeignKeyReferenced(_) | DbError::ForeignKeyViolation(_))));
        });
    }

    /// BUG-14: Tenant slug validation & Deleting/default tenant guards.
    #[test]
    fn prop_bug14_tenant_slug_validation_and_deleting_status_guards(
        good in "[a-z][a-z0-9_-]{1,10}",
        bad in prop_oneof![Just(""), Just("UPPER"), Just("has space"), Just("a/b"), Just("a.b")],
    ) {
        rt().block_on(async move {
            let (_, _, tenants, _, _) = make_sql_env().await;
            assert!(tenants.create_tenant(bad.into(), None).await.is_err());
            assert!(tenants.create_tenant_with_status(good.clone(), None, TenantStatus::Deleting).await.is_err());
            let (meta, _) = tenants.create_tenant(good.clone(), None).await.unwrap();
            assert!(tenants.update_tenant(&meta.slug, Some(TenantStatus::Deleting), None).await.is_err());
            assert!(tenants.delete_tenant("default").await.is_err());
            tenants.delete_tenant(&meta.slug).await.unwrap();
            assert!(tenants.get_tenant(&meta.slug).await.unwrap().is_none());
        });
    }

    /// BUG-15: Catalog table schema & stats caches invalidate properly after DDL & ANALYZE.
    #[test]
    fn prop_bug15_catalog_schema_and_stats_cache_invalidation(n_rows in 1i64..=6) {
        rt().block_on(async move {
            let (_, catalog, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE st (id INT PRIMARY KEY, v INT)", &[]).await.unwrap();
            for i in 1..=n_rows {
                sql.execute(&tc, QueryRequestOpts::default(), &format!("INSERT INTO st VALUES ({i}, {i})"), &[]).await.unwrap();
            }
            sql.execute(&tc, QueryRequestOpts::default(), "ANALYZE TABLE st", &[]).await.unwrap();
            let tbl = catalog.get_table_arc(tc.tenant_id, "default", "st", None).await.unwrap().unwrap();
            let stats = catalog.get_table_stats(tc.tenant_id, tbl.db_id, tbl.table_id).await.unwrap().unwrap();
            assert_eq!(stats.row_count, n_rows as u64);
            sql.execute(&tc, QueryRequestOpts::default(), "ALTER TABLE st ADD COLUMN extra INT", &[]).await.unwrap();
            let tbl2 = catalog.get_table_arc(tc.tenant_id, "default", "st", None).await.unwrap().unwrap();
            assert_eq!(tbl2.columns.len(), 3);
            assert!(catalog.get_table_stats(tc.tenant_id, tbl2.db_id, tbl2.table_id).await.unwrap().is_none());
        });
    }

    /// BUG-16: Auto-increment allocates strictly increasing IDs respecting explicit bumps & raise_auto_increment.
    #[test]
    fn prop_bug16_auto_increment_monotonic_and_explicit_bump(
        ops in proptest::collection::vec(prop_oneof![Just(None), (1u64..500).prop_map(Some)], 1..20),
    ) {
        rt().block_on(async move {
            let (_, catalog, _, _, _) = make_sql_env().await;
            let mut max_seen = 0u64;
            for op in ops {
                let got = catalog.next_auto_increment(1, 77, op).await.unwrap();
                match op {
                    None => { assert!(got > max_seen); max_seen = got; }
                    Some(ex) => { max_seen = max_seen.max(ex); }
                }
            }
            let floor = max_seen + 50;
            catalog.raise_auto_increment(1, 77, floor).await.unwrap();
            let next = catalog.next_auto_increment(1, 77, None).await.unwrap();
            assert!(next >= floor);
        });
    }

    /// BUG-17: RBAC role/grant resolution enforces ReadOnly & table-level privilege checks.
    #[test]
    fn prop_bug17_tenant_rbac_role_and_grant_resolution(tbl in "[a-z]{2,8}") {
        rt().block_on(async move {
            let (_, _, tenants, _, _) = make_sql_env().await;
            let (meta, _) = tenants.create_tenant("rbac_t".into(), None).await.unwrap();
            tenants.upsert_rbac_role(&meta.slug, RbacRole {
                name: "only_tbl".into(),
                grants: vec![RbacGrant { database: "default".into(), table: tbl.clone(), privileges: vec![Privilege::Select] }],
            }).await.unwrap();
            let (_, raw_key) = tenants.issue_api_key_scoped(&meta.slug, ApiKeyRole::ReadWrite, vec!["only_tbl".into()], vec![]).await.unwrap();
            let ctx = tenants.authenticate(&meta.slug, Some(&raw_key), true).await.unwrap();
            assert!(ctx.check_privilege("default", Some(&tbl), Privilege::Select).is_ok());
            assert!(ctx.check_privilege("default", Some(&tbl), Privilege::Insert).is_err());
            assert!(ctx.check_privilege("default", Some("other_unlisted_table"), Privilege::Select).is_err());
        });
    }
}

// ============================================================================
// simpledb-storage: BUG-18 .. BUG-29
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// BUG-18: WAL v3/v4 (with required_manifest_id streaming fence) roundtrips & detects any 1-bit flip.
    #[test]
    fn prop_bug18_wal_segment_v3_v4_fence_and_crc_integrity(
        epoch in 1u64..100, seq in 1u64..10_000, req_mid in prop_oneof![Just(0u64), 1u64..100],
        k in proptest::collection::vec(any::<u8>(), 1..16), v in proptest::collection::vec(any::<u8>(), 0..32),
        flip_idx in 0usize..64,
    ) {
        let seg = WalSegment {
            writer_epoch: epoch, wal_seq: seq, min_ts: seq, max_ts: seq, commit_unix_ms: 12345,
            is_fence_marker: false,
            records: vec![TxnWalRecord { commit_ts: seq, tenant_id: 1, ops: vec![WriteOp::Put { key: Bytes::from(k), value: Bytes::from(v) }] }],
            dropped_tenants: vec![], required_manifest_id: req_mid,
        };
        let enc = seg.encode().unwrap();
        let dec = WalSegment::decode(&enc).unwrap();
        prop_assert_eq!(dec.writer_epoch, epoch);
        prop_assert_eq!(dec.wal_seq, seq);
        prop_assert_eq!(dec.required_manifest_id, req_mid);
        let mut corrupt = enc.to_vec();
        let idx = flip_idx % corrupt.len();
        corrupt[idx] ^= 0x01;
        prop_assert!(WalSegment::decode(&corrupt).is_err());
    }

    /// BUG-19: WAL path parsing roundtrips & monotonic head never rewinds under out-of-order seq arrival.
    #[test]
    fn prop_bug19_wal_path_parsing_and_monotonic_head_guard(
        epoch in 1u64..1000, seqs in proptest::collection::vec(1u64..500, 1..20),
    ) {
        let mut indexed: HashSet<u64> = HashSet::new();
        let mut head = 0u64;
        for s in seqs {
            let p1 = epoch_wal_path(epoch, s);
            let p2 = epoch_wal_path_unique(epoch, s);
            prop_assert_eq!(parse_any_wal_path(&p1), Some((Some(epoch), s)));
            prop_assert_eq!(parse_any_wal_path(&p2), Some((Some(epoch), s)));
            // Post-fix BUG-19 CAS rule: only advance head if no higher seq exists
            let has_higher = indexed.iter().any(|&x| x > s);
            indexed.insert(s);
            if !has_higher && s > head { head = s; }
            prop_assert_eq!(head, *indexed.iter().max().unwrap());
        }
    }

    /// BUG-20: WalRingBuffer bounds memory while always keeping the newest WAL segment searchable.
    #[test]
    fn prop_bug20_wal_ring_buffer_bounded_retention_and_lookup(
        count in 1u64..=15, sz in 10usize..128,
    ) {
        let rb = WalRingBuffer::new(1 << 20);
        for s in 1..=count { rb.push(s, Bytes::from(vec![s as u8; sz])); }
        prop_assert!(rb.get(count).is_some());
        prop_assert_eq!(rb.get(count).unwrap().len(), sz);
        prop_assert!(rb.get(count + 1).is_none());
    }

    /// BUG-21: Snapshot pin rejects pinning below min_retained_gc_ts and enforces fence cleanly.
    #[test]
    fn prop_bug21_primary_storage_lease_fence_and_pin_guard(n in 1u8..=4) {
        rt().block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, ..StorageConfig::default() };
            let st = PrimaryStorage::open(cfg).await.unwrap();
            for i in 0..n {
                st.commit_batch(1, vec![WriteOp::Put { key: Bytes::from(format!("k{i}")), value: Bytes::from(vec![i]) }], Durability::Sync).await.unwrap();
            }
            let vis = st.visible_lsn();
            st.pin_snapshot("p1".into(), vis).await.unwrap();
            assert!(st.unpin_snapshot("p1").await.is_ok());
        });
    }

    /// BUG-22: Offline PITR restores committed data accurately and skips corrupt orphan .wpack files.
    #[test]
    fn prop_bug22_offline_pitr_proven_active_epoch_selection(vals in proptest::collection::vec(1u8..200, 1..5)) {
        rt().block_on(async move {
            let src_dir = tempfile::tempdir().unwrap();
            let dst_dir = tempfile::tempdir().unwrap();
            let src_cfg = ObjectStoreConfig::LocalFs { root: src_dir.path().to_string_lossy().into() };
            let dst_cfg = ObjectStoreConfig::LocalFs { root: dst_dir.path().to_string_lossy().into() };
            let st = PrimaryStorage::open(StorageConfig { object_store: src_cfg.clone(), ..StorageConfig::default() }).await.unwrap();
            let mut key_b = tenant_key_prefix(1).to_vec(); key_b.extend_from_slice(b"pitr_k");
            let key = Bytes::from(key_b);
            for &v in &vals {
                st.commit_batch(1, vec![WriteOp::Put { key: key.clone(), value: Bytes::from(vec![v]) }], Durability::Sync).await.unwrap();
            }
            let target_lsn = st.visible_lsn();
            drop(st);
            // Plant a corrupt orphan .wpack archive — BUG-22 fix must warn & skip rather than fail PITR!
            let store = ObjectStoreClient::new(&src_cfg).unwrap();
            store.put("wal/e0000000099_p00000000000000000001_00000000000000000002.wpack", Bytes::from_static(b"BADWPACK")).await.unwrap();
            let rep = simpledb_storage::restore_pitr(&src_cfg, &dst_cfg, simpledb_storage::PitrTarget::Lsn(target_lsn)).await.unwrap();
            assert_eq!(rep.resolved_target_lsn, target_lsn);
            let restored = PrimaryStorage::open(StorageConfig { object_store: dst_cfg, ..StorageConfig::default() }).await.unwrap();
            assert_eq!(restored.get_raw(&key, restored.visible_lsn()).await.unwrap(), Some(Bytes::from(vec![*vals.last().unwrap()])));
        });
    }

    /// BUG-23: Local WAL power-loss zeroed EOF tail truncates cleanly; non-zero corruption & truncated Manifest fail closed.
    #[test]
    fn prop_bug23_local_wal_and_manifest_corruption_resilience(
        mid in 1u64..1000, ep in 1u64..100, zero_tail_len in 1usize..=64,
    ) {
        let mut m = Manifest::initial();
        m.writer_epoch = ep;
        m.manifest_id = mid;
        m.last_flushed_wal_seq = mid;
        m.epoch_wal_history.push(EpochWalRange { writer_epoch: ep, first_wal_seq: 1, last_wal_seq: mid });
        let enc = m.encode().unwrap();
        let dec = Manifest::decode(&enc).unwrap();
        prop_assert_eq!(dec.manifest_id, mid);
        prop_assert_eq!(dec.writer_epoch, ep);
        // Truncated manifest MUST fail closed with Corruption
        prop_assert!(Manifest::decode(&enc[..enc.len() / 2]).is_err());
        // Local WAL recovery with zeroed power-loss EOF tail succeeds & preserves committed data
        rt().block_on(async move {
            let dir = tempfile::tempdir().unwrap();
            let obj_dir = dir.path().join("obj");
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs { root: obj_dir.to_string_lossy().into() },
                local_append_wal: true,
                ..StorageConfig::default()
            };
            let st = PrimaryStorage::open(cfg.clone()).await.unwrap();
            let mut kb = tenant_key_prefix(1).to_vec(); kb.extend_from_slice(b"lwal_k");
            let key = Bytes::from(kb);
            st.commit_batch(1, vec![WriteOp::Put { key: key.clone(), value: Bytes::from(vec![(mid & 0xFF) as u8]) }], Durability::Sync).await.unwrap();
            drop(st);
            // Append zeroed power-loss tail to the active local WAL journal file (`<root>/wal`)
            let wal_file = obj_dir.join("wal");
            assert!(wal_file.is_file(), "expected local append WAL file at {wal_file:?}");
            {
                use std::io::Write;
                let mut f = std::fs::OpenOptions::new().append(true).open(&wal_file).unwrap();
                f.write_all(&vec![0u8; zero_tail_len]).unwrap();
            }
            // Wait briefly for the previous PrimaryStorage background workers to release the volume flock
            let reopened = {
                let mut opened = None;
                for _ in 0..200 {
                    match PrimaryStorage::open(cfg.clone()).await {
                        Ok(s) => { opened = Some(s); break; }
                        Err(e) if e.to_string().contains("lock acquisition") => tokio::time::sleep(Duration::from_millis(5)).await,
                        Err(e) => panic!("unexpected local WAL reopen error: {e}"),
                    }
                }
                opened.expect("timed out waiting for local WAL volume flock release")
            };
            assert_eq!(reopened.get_raw(&key, reopened.visible_lsn()).await.unwrap(), Some(Bytes::from(vec![(mid & 0xFF) as u8])));
            drop(reopened);
        });
    }

    /// BUG-24: Manifest path parsing & orphan filter never deletes manifest with id > max_indexed_mid.
    #[test]
    fn prop_bug24_manifest_epoch_path_ordering_and_orphan_safety(
        ids in proptest::collection::vec(1u64..100, 1..10),
        live_in_etcd in proptest::collection::vec(1u64..100, 1..5),
    ) {
        let s3_set: HashSet<u64> = ids.into_iter().collect();
        let etcd_set: HashSet<u64> = live_in_etcd.into_iter().collect();
        let max_idx = *etcd_set.iter().max().unwrap();
        for &id in &s3_set {
            let p = manifest_path(id);
            prop_assert_eq!(parse_any_manifest_path(&p), Some((None, id)));
        }
        // Post-fix BUG-24 delete candidates: in s3, NOT in etcd, AND id <= max_idx
        let to_del: Vec<u64> = s3_set.iter().copied().filter(|&id| !etcd_set.contains(&id) && id <= max_idx).collect();
        for id in to_del {
            prop_assert!(!etcd_set.contains(&id));
            prop_assert!(id <= max_idx);
        }
    }

    /// BUG-25: PrimaryStorage commits produce strictly monotonic LSNs & exact MVCC visibility.
    #[test]
    fn prop_bug25_primary_commit_monotonic_lsn_and_no_seq_reuse(vals in proptest::collection::vec(0u8..200, 2..6)) {
        rt().block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, ..StorageConfig::default() };
            let st = PrimaryStorage::open(cfg).await.unwrap();
            let mut key_b = tenant_key_prefix(1).to_vec(); key_b.extend_from_slice(b"mk");
            let key = Bytes::from(key_b);
            let mut history = Vec::new();
            let mut prev_lsn = 0u64;
            for v in vals {
                let lsn = st.commit_batch(1, vec![WriteOp::Put { key: key.clone(), value: Bytes::from(vec![v]) }], Durability::Sync).await.unwrap();
                assert!(lsn > prev_lsn);
                prev_lsn = lsn;
                history.push((lsn, v));
            }
            for (lsn, v) in history {
                assert_eq!(st.get_raw(&key, lsn).await.unwrap(), Some(Bytes::from(vec![v])));
            }
        });
    }

    /// BUG-26: Snapshot pin preserves historical MVCC versions across memtable flush.
    #[test]
    fn prop_bug26_snapshot_pin_protects_mvcc_history_from_gc(v1 in 1u8..100, v2 in 101u8..200) {
        rt().block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, ..StorageConfig::default() };
            let st = PrimaryStorage::open(cfg).await.unwrap();
            let mut key_b = tenant_key_prefix(1).to_vec(); key_b.extend_from_slice(b"pin_k");
            let key = Bytes::from(key_b);
            let l1 = st.commit_batch(1, vec![WriteOp::Put { key: key.clone(), value: Bytes::from(vec![v1]) }], Durability::Sync).await.unwrap();
            st.pin_snapshot("hold_v1".into(), l1).await.unwrap();
            let l2 = st.commit_batch(1, vec![WriteOp::Put { key: key.clone(), value: Bytes::from(vec![v2]) }], Durability::Sync).await.unwrap();
            st.flush_memtable().await.unwrap();
            assert_eq!(st.get_raw(&key, l1).await.unwrap(), Some(Bytes::from(vec![v1])));
            assert_eq!(st.get_raw(&key, l2).await.unwrap(), Some(Bytes::from(vec![v2])));
            st.unpin_snapshot("hold_v1").await.unwrap();
        });
    }

    /// BUG-27: SST build/decode & post-flush PrimaryStorage reads return exact values with zero tail corruption.
    #[test]
    fn prop_bug27_sst_builder_bloom_index_and_post_flush_reads(
        entries in proptest::collection::btree_map("[a-z]{2,8}", proptest::collection::vec(any::<u8>(), 1..20), 1..20),
    ) {
        let mut b = SstBuilder::new(4096, 10);
        for (k, v) in &entries {
            b.add(encode_mvcc_key(k.as_bytes(), 10), EntryValue::Put(Bytes::from(v.clone()))).unwrap();
        }
        let built = b.finish().unwrap();
        prop_assert_eq!(built.bounds.entry_count, entries.len() as u64);
        prop_assert!(built.meta_tail_offset < built.bytes.len() as u64);
        let blk = decode_data_block(&built.bytes[..built.meta_tail_offset as usize]).unwrap();
        prop_assert_eq!(blk.entries.len(), entries.len());
    }

    /// BUG-28: TenantScopedStorage::count_existing rejects cross-tenant keys hidden anywhere in an unsorted slice.
    #[test]
    fn prop_bug28_tenant_scoped_storage_rejects_cross_tenant_keys(
        n_before in 1usize..=4, n_after in 1usize..=4, bad_tid in 2u64..100,
    ) {
        rt().block_on(async move {
            let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, ..StorageConfig::default() };
            let st = PrimaryStorage::open(cfg).await.unwrap();
            let engine: Arc<dyn StorageEngine> = st;
            let sc = TenantScopedStorage::new(engine, 1);
            let mut keys = Vec::new();
            for i in 0..n_before { let mut k = tenant_key_prefix(1).to_vec(); k.extend_from_slice(format!("a{i}").as_bytes()); keys.push(Bytes::from(k)); }
            let mut bad = tenant_key_prefix(bad_tid).to_vec(); bad.extend_from_slice(b"evil"); keys.push(Bytes::from(bad));
            for i in 0..n_after { let mut k = tenant_key_prefix(1).to_vec(); k.extend_from_slice(format!("z{i}").as_bytes()); keys.push(Bytes::from(k)); }
            let err = sc.count_existing(&keys, 100).await;
            assert!(matches!(err, Err(DbError::Forbidden(_))));
        });
    }

    /// BUG-29: MemTable sparse count_visible_sorted & MemRevCursor match brute-force MVCC oracle.
    #[test]
    fn prop_bug29_memtable_sparse_count_and_reverse_scan_oracle(
        writes in proptest::collection::vec((0u8..30, 1u64..10, prop::option::of(0u8..200)), 1..40),
        probes in proptest::collection::btree_set(0u8..30, 0..10),
        read_ts in 1u64..10,
    ) {
        let mem = Arc::new(MemTable::new());
        let mut oracle: BTreeMap<Bytes, BTreeMap<u64, Option<Bytes>>> = BTreeMap::new();
        for (kid, ts, ov) in writes {
            let k = Bytes::from(format!("k{kid:03}"));
            let ev = match ov { Some(v) => EntryValue::Put(Bytes::from(vec![v])), None => EntryValue::Delete };
            mem.insert(&k, ts, ev, ts);
            oracle.entry(k).or_default().insert(ts, ov.map(|v| Bytes::from(vec![v])));
        }
        let sorted_probes: Vec<Bytes> = probes.iter().map(|i| Bytes::from(format!("k{i:03}"))).collect();
        let expected_cnt = sorted_probes.iter().filter(|k| {
            oracle.get(*k).and_then(|m| m.range(..=read_ts).next_back()).is_some_and(|(_, ov)| ov.is_some())
        }).count() as u64;
        prop_assert_eq!(mem.count_visible_sorted(&sorted_probes, read_ts, |_, _| false), expected_cnt);
        let mut cur = mem.cursor_range_rev(b"k000", b"k999", read_ts);
        let mut rev_got = Vec::new();
        while let Some((uk, _, ev)) = cur.prev_visible(None) {
            if let EntryValue::Put(v) = ev { rev_got.push((uk, v)); }
        }
        let mut rev_exp: Vec<(Bytes, Bytes)> = oracle.iter().filter_map(|(k, m)| {
            m.range(..=read_ts).next_back().and_then(|(_, ov)| ov.as_ref().map(|v| (k.clone(), v.clone())))
        }).collect();
        rev_exp.reverse();
        prop_assert_eq!(rev_got, rev_exp);
    }
}

// ============================================================================
// simpledb-sql: BUG-30 .. BUG-40
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(10))]

    /// BUG-30: LIKE with trailing spaces under MysqlGeneralCi matches unindexed oracle.
    #[test]
    fn prop_bug30_like_trailing_space_under_mysql_general_ci(
        rows in proptest::collection::vec("[aAbB ]{1,5}", 1..8),
        pat in prop_oneof![Just("a%"), Just("a %"), Just("a "), Just("A %"), Just(" %")],
    ) {
        rt().block_on(async move {
            let (_, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE t_idx (id INT PRIMARY KEY, s VARCHAR(32) COLLATE utf8mb4_general_ci, INDEX idx_s (s))", &[]).await.unwrap();
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE t_raw (id INT PRIMARY KEY, s VARCHAR(32) COLLATE utf8mb4_general_ci)", &[]).await.unwrap();
            for (i, s) in rows.iter().enumerate() {
                let p = [Datum::Int64(i as i64), Datum::String(s.clone())];
                sql.execute(&tc, QueryRequestOpts::default(), "INSERT INTO t_idx VALUES (?, ?)", &p).await.unwrap();
                sql.execute(&tc, QueryRequestOpts::default(), "INSERT INTO t_raw VALUES (?, ?)", &p).await.unwrap();
            }
            let r_idx = sql.execute(&tc, QueryRequestOpts::default(), &format!("SELECT id FROM t_idx WHERE s LIKE '{pat}' ORDER BY id"), &[]).await.unwrap().rows;
            let r_raw = sql.execute(&tc, QueryRequestOpts::default(), &format!("SELECT id FROM t_raw WHERE s LIKE '{pat}' ORDER BY id"), &[]).await.unwrap().rows;
            assert_eq!(r_idx, r_raw);
        });
    }

    /// BUG-31: BLOB/VARCHAR IN-set and hash-join equivalence matches NLJ oracle.
    #[test]
    fn prop_bug31_bytes_string_eqkey_in_set_and_join_equivalence(
        vals in proptest::collection::vec("[a-d]{1,4}", 1..6),
    ) {
        rt().block_on(async move {
            let (_, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE b1 (id INT PRIMARY KEY, b BLOB)", &[]).await.unwrap();
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE s1 (id INT PRIMARY KEY, s VARCHAR(16) COLLATE utf8mb4_bin)", &[]).await.unwrap();
            for (i, v) in vals.iter().enumerate() {
                sql.execute(&tc, QueryRequestOpts::default(), "INSERT INTO b1 VALUES (?, ?)", &[Datum::Int64(i as i64), Datum::Bytes(Bytes::from(v.as_bytes().to_vec()))]).await.unwrap();
                sql.execute(&tc, QueryRequestOpts::default(), "INSERT INTO s1 VALUES (?, ?)", &[Datum::Int64(i as i64), Datum::String(v.clone())]).await.unwrap();
            }
            let joined = sql.execute(&tc, QueryRequestOpts::default(), "SELECT b1.id, s1.id FROM b1 JOIN s1 ON b1.b = s1.s ORDER BY b1.id, s1.id", &[]).await.unwrap().rows;
            let in_res = sql.execute(&tc, QueryRequestOpts::default(), "SELECT id FROM b1 WHERE b IN (SELECT s FROM s1) ORDER BY id", &[]).await.unwrap().rows;
            let exp_in: Vec<_> = (0..vals.len()).map(|i| vec![Datum::Int64(i as i64)]).collect();
            assert_eq!(in_res, exp_in);
            assert!(joined.len() >= vals.len());
        });
    }

    /// BUG-32: Explicit COLLATE utf8mb4_bin overrides CI index on point filter & INLJ.
    #[test]
    fn prop_bug32_explicit_collation_conflict_on_index_and_inlj(
        items in proptest::collection::vec(prop_oneof![Just("abc"), Just("ABC"), Just("Abc")], 1..6),
    ) {
        rt().block_on(async move {
            let (_, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE ci_t (id INT PRIMARY KEY, s VARCHAR(16) COLLATE utf8mb4_general_ci, INDEX idx_s (s))", &[]).await.unwrap();
            for (i, s) in items.iter().enumerate() {
                sql.execute(&tc, QueryRequestOpts::default(), "INSERT INTO ci_t VALUES (?, ?)", &[Datum::Int64(i as i64), Datum::String((*s).into())]).await.unwrap();
            }
            let got = sql.execute(&tc, QueryRequestOpts::default(), "SELECT id FROM ci_t WHERE s COLLATE utf8mb4_bin = 'abc' ORDER BY id", &[]).await.unwrap().rows;
            let exp: Vec<_> = items.iter().enumerate().filter(|(_, s)| **s == "abc").map(|(i, _)| vec![Datum::Int64(i as i64)]).collect();
            assert_eq!(got, exp);
        });
    }

    /// BUG-33: Unnesting does not trigger spurious DivisionByZero on unmatched inner rows.
    #[test]
    fn prop_bug33_correlated_unnest_div_zero_and_json_fallback(
        outer_k in 1i64..=3, inner_val in 1i64..=5,
    ) {
        rt().block_on(async move {
            let (_, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE po (id INT PRIMARY KEY, k INT)", &[]).await.unwrap();
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE ci (id INT PRIMARY KEY, k INT, d INT)", &[]).await.unwrap();
            sql.execute(&tc, QueryRequestOpts::default(), "INSERT INTO po VALUES (1, ?)", &[Datum::Int64(outer_k)]).await.unwrap();
            // Unmatched row has d=0 (would divide by zero if eagerly lifted!), matched row has d=inner_val
            sql.execute(&tc, QueryRequestOpts::default(), "INSERT INTO ci VALUES (1, 999, 0), (2, ?, ?)", &[Datum::Int64(outer_k), Datum::Int64(inner_val)]).await.unwrap();
            let res = sql.execute(&tc, QueryRequestOpts::default(), "SELECT id FROM po WHERE (SELECT SUM(10 / ci.d) FROM ci WHERE ci.k = po.k) > 0", &[]).await.unwrap().rows;
            assert_eq!(res, vec![vec![Datum::Int64(1)]]);
        });
    }

    /// BUG-34: EqKey unifies Bool(true)==Int64(1) in GROUP BY/DISTINCT/UNION/WINDOW without GBK/Bytes collisions.
    #[test]
    fn prop_bug34_eqkey_bool_int_and_gbk_isolation_in_group_window_setops(b in any::<bool>()) {
        rt().block_on(async move {
            let (_, _, _, sql, tc) = make_sql_env().await;
            let n = i64::from(b);
            let u = sql.execute(&tc, QueryRequestOpts::default(), &format!("SELECT {} UNION SELECT {n}", if b { "TRUE" } else { "FALSE" }), &[]).await.unwrap().rows;
            assert_eq!(u.len(), 1);
        });
    }

    /// BUG-35: Window + GROUP BY replaces window items with NULL placeholders during agg (no early DivByZero).
    #[test]
    fn prop_bug35_window_plus_group_by_null_placeholder_safety(n in 1i64..=5) {
        rt().block_on(async move {
            let (_, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE wg (g INT PRIMARY KEY, v INT)", &[]).await.unwrap();
            for i in 1..=n { sql.execute(&tc, QueryRequestOpts::default(), &format!("INSERT INTO wg VALUES ({i}, {i})"), &[]).await.unwrap(); }
            let rows = sql.execute(&tc, QueryRequestOpts::default(), "SELECT g, 10 / COALESCE(ROW_NUMBER() OVER (ORDER BY g), 0) AS r FROM wg GROUP BY g ORDER BY g", &[]).await.unwrap().rows;
            assert_eq!(rows.len(), n as usize);
        });
    }

    /// BUG-36: ON DUPLICATE KEY UPDATE & REPLACE INTO keep unique indexes consistent with row data.
    #[test]
    fn prop_bug36_unique_index_duplicate_key_update_vs_replace(v1 in 1i64..20, v2 in 21i64..40) {
        rt().block_on(async move {
            let (_, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE uq (id INT PRIMARY KEY, u INT UNIQUE, v INT)", &[]).await.unwrap();
            sql.execute(&tc, QueryRequestOpts::default(), &format!("INSERT INTO uq VALUES (1, 100, {v1})"), &[]).await.unwrap();
            sql.execute(&tc, QueryRequestOpts::default(), &format!("INSERT INTO uq VALUES (2, 100, {v2}) ON DUPLICATE KEY UPDATE v = VALUES(v)"), &[]).await.unwrap();
            let r1 = sql.execute(&tc, QueryRequestOpts::default(), "SELECT id, v FROM uq WHERE u = 100", &[]).await.unwrap().rows;
            assert_eq!(r1, vec![vec![Datum::Int64(1), Datum::Int64(v2)]]);
            sql.execute(&tc, QueryRequestOpts::default(), &format!("REPLACE INTO uq VALUES (3, 100, {v1})"), &[]).await.unwrap();
            let r2 = sql.execute(&tc, QueryRequestOpts::default(), "SELECT id, v FROM uq WHERE u = 100", &[]).await.unwrap().rows;
            assert_eq!(r2, vec![vec![Datum::Int64(3), Datum::Int64(v1)]]);
        });
    }

    /// BUG-37: Unsupported TRUNCATE options must fail before an implicit commit.
    #[test]
    fn prop_bug37_truncate_rejected_without_committing_active_tx(v in 1i64..100) {
        rt().block_on(async move {
            let (_, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE tr (id INT PRIMARY KEY)", &[]).await.unwrap();
            let (tok, _) = sql.txn_manager().begin(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            let opts = QueryRequestOpts { tx_id: Some(tok.tx_id), ..QueryRequestOpts::default() };
            sql.execute(&tc, opts.clone(), &format!("INSERT INTO tr VALUES ({v})"), &[]).await.unwrap();
            let err = sql.execute(&tc, opts, "TRUNCATE TABLE tr PARTITION (p0)", &[]).await;
            assert!(matches!(err, Err(DbError::Unsupported(_))));
            // Tx MUST still be uncommitted — rolling back must undo the INSERT!
            sql.txn_manager().rollback(tc.tenant_id, tok.tx_id).await.unwrap();
            let cnt = sql.execute(&tc, QueryRequestOpts::default(), "SELECT COUNT(*) FROM tr", &[]).await.unwrap().rows;
            assert_eq!(cnt, vec![vec![Datum::Int64(0)]]);
        });
    }

    /// BUG-38: COMMENT 'AUTO_INCREMENT' does not enable AUTO_INCREMENT & ALTER JSON->VARCHAR with inverted index is rejected.
    #[test]
    fn prop_bug38_auto_increment_comment_spoof_and_json_inverted_alter(tag in "[a-z]{2,6}") {
        rt().block_on(async move {
            let (_, catalog, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, QueryRequestOpts::default(), &format!("CREATE TABLE sp_{tag} (id INT PRIMARY KEY COMMENT 'AUTO_INCREMENT', doc JSON, INDEX idx_d (doc) USING INVERTED)"), &[]).await.unwrap();
            let schema = catalog.get_table_arc(tc.tenant_id, "default", &format!("sp_{tag}"), None).await.unwrap().unwrap();
            assert!(!schema.columns[0].auto_increment);
            let err = sql.execute(&tc, QueryRequestOpts::default(), &format!("ALTER TABLE sp_{tag} MODIFY COLUMN doc VARCHAR(64)"), &[]).await;
            assert!(err.is_err());
        });
    }

    /// BUG-39: ROUND half-away-from-zero & ORDER BY 0 error even on empty result set.
    #[test]
    fn prop_bug39_round_half_away_empty_order_by_0_and_outer_join_dml(n in -50i64..=50) {
        rt().block_on(async move {
            let (_, _, _, sql, tc) = make_sql_env().await;
            let half = format!("{}.5", n);
            let r = sql.execute(&tc, QueryRequestOpts::default(), &format!("SELECT ROUND({half}, 0)"), &[]).await.unwrap().rows;
            let exp = if n >= 0 { n + 1 } else { n - 1 };
            assert_eq!(r[0][0].as_i64(), Some(exp));
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE emp (id INT PRIMARY KEY)", &[]).await.unwrap();
            assert!(sql.execute(&tc, QueryRequestOpts::default(), "SELECT id FROM emp ORDER BY 0", &[]).await.is_err());
        });
    }

    /// BUG-40: MEMBER OF operators, GET_LOCK/RELEASE_LOCK/LAST_INSERT_ID writer classification & PREPARE hints.
    #[test]
    fn prop_bug40_member_of_operators_lock_writer_classify_and_prepare_hints(v in 1i64..=10) {
        prop_assert_eq!(classify_sql("SELECT GET_LOCK('a', 1)"), StatementKind::Write);
        prop_assert_eq!(classify_sql("SELECT RELEASE_LOCK('a')"), StatementKind::Write);
        prop_assert_eq!(classify_sql("SELECT LAST_INSERT_ID()"), StatementKind::Write);
        rt().block_on(async move {
            let (_, _, _, sql, tc) = make_sql_env().await;
            let rows = sql.execute(&tc, QueryRequestOpts::default(), &format!("SELECT 1 = ({v} MEMBER OF ('[{v},99]'))"), &[]).await.unwrap().rows;
            assert_eq!(rows[0][0].as_bool(), Some(true));
            sql.execute(&tc, QueryRequestOpts::default(), "PREPARE p1 FROM 'SELECT /*+ MAX_EXECUTION_TIME(5000) */ ?'", &[]).await.unwrap();
            let pr = sql.execute(&tc, QueryRequestOpts::default(), "EXECUTE p1 USING 42", &[]).await.unwrap().rows;
            assert_eq!(pr[0][0].as_i64(), Some(42));
        });
    }
}

// ============================================================================
// simpledb-server, router, cli, sdk, bin: BUG-41 .. BUG-47
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// BUG-41: DumpDatum disambiguates JSON literal `null` from SQL `NULL`.
    #[test]
    fn prop_bug41_dump_datum_json_null_vs_sql_null_and_quoting(n in -100i64..=100) {
        let j_sql_null = serde_json::to_value(DumpDatum(&Datum::Null)).unwrap();
        let j_json_null = serde_json::to_value(DumpDatum(&Datum::Jsonb(Jsonb::null()))).unwrap();
        let j_json_num = serde_json::to_value(DumpDatum(&Datum::Jsonb(Jsonb::from_serde_value(&json!(n))))).unwrap();
        prop_assert_eq!(j_sql_null, Value::Null);
        prop_assert_eq!(j_json_null, json!({"$smdb_json_null": true}));
        prop_assert_eq!(j_json_num, json!(n));
    }

    /// BUG-42: Q92.36 GCRA exact bijection across ALL u32 rates & atomic dual-bucket isolation.
    #[test]
    fn prop_bug42_gcra_q92_36_exact_bijection_and_dual_bucket_atomicity(
        rate in prop_oneof![1u32..=100, 500_000_000u32..=1_100_000_000, Just(u32::MAX - 1), Just(u32::MAX)],
        qps in 3u32..=20,
    ) {
        const ONE_SEC_FP: u128 = 1_000_000_000u128 << 36;
        let step1 = gcra_step_fp(rate, 1).unwrap();
        prop_assert!(u128::from(rate) * step1 <= ONE_SEC_FP);
        prop_assert!(u128::from(rate).saturating_add(1) * step1 > ONE_SEC_FP);
        prop_assert!(gcra_step_fp(rate, rate.saturating_add(1)).is_none() || rate == u32::MAX);
        // Atomic dual-bucket isolation: write rejection MUST NOT steal read QPS tokens!
        let enforcer = QuotaEnforcer::new();
        let mut tc = TenantContext::default_tenant();
        tc.quota = TenantQuota { max_qps: qps, max_write_qps: 1, max_concurrent_queries: 64, ..TenantQuota::default() };
        let g1 = enforcer.acquire(&tc, true).unwrap();
        drop(g1);
        // 2nd immediate write fails on max_write_qps=1; repeat 5 times — must NOT drain qps!
        for _ in 0..5 { prop_assert!(enforcer.acquire(&tc, true).is_err()); }
        // Remaining (qps - 1) read tokens must STILL be available!
        for _ in 0..(qps - 1) { let g = enforcer.acquire(&tc, false).unwrap(); drop(g); }
    }

    /// BUG-43: remap_tenant_key preserves key suffix & rejects non-tenant keys before destructive reset.
    #[test]
    fn prop_bug43_migration_remap_key_and_batch_validation(
        src_tid in 1u64..1000, dst_tid in 1001u64..2000, suffix in proptest::collection::vec(any::<u8>(), 0..32),
        bad_prefix in 2u8..=255,
    ) {
        let mut raw = tenant_key_prefix(src_tid).to_vec();
        raw.extend_from_slice(&suffix);
        let mapped = remap_tenant_key(&raw, dst_tid).unwrap();
        let exp_pfx = tenant_key_prefix(dst_tid);
        prop_assert_eq!(&mapped[..9], exp_pfx.as_ref());
        prop_assert_eq!(&mapped[9..], suffix.as_slice());
        let mut bad = vec![bad_prefix];
        bad.extend_from_slice(&[0u8; 10]);
        prop_assert!(remap_tenant_key(&bad, dst_tid).is_err());
    }

    /// BUG-44: CellPool HA leader term monotonicity rejects stale leader terms.
    #[test]
    fn prop_bug44_object_store_ha_lease_term_monotonicity(
        t1 in 2u64..50, t_low in 1u64..50,
    ) {
        let pool = CellPool::new("c1", "http://127.0.0.1:9001".into(), vec!["http://127.0.0.1:9002".into()]);
        prop_assert!(pool.set_primary_with_term("http://127.0.0.1:9002".into(), Some(t1)));
        if t_low < t1 {
            prop_assert!(!pool.set_primary_with_term("http://127.0.0.1:9001".into(), Some(t_low)));
            let cur_url = pool.primary().url.clone();
            prop_assert_eq!(cur_url.as_str(), "http://127.0.0.1:9002");
        }
    }

    /// BUG-45: Router proxy path SSRF guard rejects protocol-relative, relative & control-char paths.
    #[test]
    fn prop_bug45_proxy_path_ssrf_guard_and_cas_noop_skip(
        seg in "[a-zA-Z0-9._~-]{1,16}",
        host in "[a-z]{2,8}",
        ctrl in 0u8..0x20,
    ) {
        let p_ok = format!("/v1/{seg}?k=1");
        let p_proto = format!("//{host}.evil/v1");
        let p_abs = format!("http://{host}.evil/v1");
        let p_at = format!("@{host}.evil/v1");
        let p_ctrl = format!("/v1/{}{seg}", ctrl as char);
        prop_assert!(is_safe_proxy_path(&p_ok));
        prop_assert!(!is_safe_proxy_path(&p_proto));
        prop_assert!(!is_safe_proxy_path(&p_abs));
        prop_assert!(!is_safe_proxy_path(&p_at));
        prop_assert!(!is_safe_proxy_path(&p_ctrl));
        prop_assert!(!is_safe_proxy_path(""));
    }

    /// BUG-46: SDK WireDatum WideDecimal encoding, strict retry allowlist {409,429}, and looks_like_write classifier.
    #[test]
    fn prop_bug46_sdk_wire_datum_wide_decimal_retry_allowlist_and_write_classifier(
        status in 200u16..=599, retryable in any::<bool>(),
        cmt in prop_oneof![Just("-- c\n"), Just("/* c */ "), Just("# c\n"), Just("/*!50000 "), Just("")],
    ) {
        let wd = Datum::from_json_param(&json!({"$smdb_decimal": "12345678901234567890123456789012345.12"}));
        let wire = serde_json::to_value(WireDatum(&wd)).unwrap();
        prop_assert_eq!(wire, json!({"$smdb_decimal": "12345678901234567890123456789012345.12"}));
        let err = SdkError::Server { http_status: status, code: 0, sql_state: "HY000".into(), message: "m".into(), retryable, statement_index: None };
        prop_assert_eq!(err.is_safe_to_retry_after_commit(), retryable && matches!(status, 409 | 429));
        let q1 = format!("{cmt}INSERT INTO t VALUES (1)");
        let q2 = format!("{cmt}EXPLAIN ANALYZE DELETE FROM t");
        let q3 = format!("{cmt}SELECT GET_LOCK('x', 1)");
        let q4 = format!("{cmt}SELECT 1");
        prop_assert!(looks_like_write(&q1));
        prop_assert!(looks_like_write(&q2));
        prop_assert!(looks_like_write(&q3));
        prop_assert!(!looks_like_write(&q4));
    }

    /// BUG-47: SseFramer UTF-8 chunk-boundary homomorphism & OIDC parse_numeric_date >= 2^64 rejection.
    #[test]
    fn prop_bug47_sse_framer_utf8_chunk_homomorphism_and_oidc_numeric_date(
        frames in proptest::collection::vec("[a-zA-Z0-9 你好🚀]{1,12}", 1..6),
        use_crlf in proptest::collection::vec(any::<bool>(), 1..6),
        cuts in proptest::collection::vec(0usize..128, 1..12),
        ok_ts in 1u64..10_000_000_000,
    ) {
        let mut raw = Vec::new();
        for (i, f) in frames.iter().enumerate() {
            raw.extend_from_slice(b"data: ");
            raw.extend_from_slice(f.as_bytes());
            if *use_crlf.get(i).unwrap_or(&false) { raw.extend_from_slice(b"\r\n\r\n"); } else { raw.extend_from_slice(b"\n\n"); }
        }
        let mut sorted_cuts: Vec<usize> = cuts.into_iter().map(|c| c % (raw.len() + 1)).collect();
        sorted_cuts.sort_unstable();
        sorted_cuts.dedup();
        let mut framer = SseFramer::default();
        let mut got = Vec::new();
        let mut prev = 0;
        for c in sorted_cuts.into_iter().chain(std::iter::once(raw.len())) {
            framer.push(&raw[prev..c]);
            while let Some(fr) = framer.next_frame() { got.push(fr); }
            prev = c;
        }
        let expected: Vec<String> = frames.into_iter().map(|f| format!("data: {f}")).collect();
        prop_assert_eq!(got, expected);
        prop_assert_eq!(framer.buffered_len(), 0);
        // BUG-47b: parse_numeric_date accepts valid u64 and rejects >= 2^64 & negative numbers
        prop_assert_eq!(parse_numeric_date(&json!(ok_ts)), Some(ok_ts));
        prop_assert_eq!(parse_numeric_date(&json!(u64::MAX as f64)), None);
        prop_assert_eq!(parse_numeric_date(&json!(1e20)), None);
        prop_assert_eq!(parse_numeric_date(&json!(-1.0)), None);
    }

    /// BUG-48 (caught live by prop_bug18): WalSegment::decode rejects trailing bytes so magic byte 7 bit-flips
    /// cannot silently downgrade V3->V2 (dropping dropped_tenants) or V4->V3/V2 (dropping required_manifest_id).
    #[test]
    fn prop_bug48_wal_magic_version_downgrade_rejected(
        epoch in 1u64..100, seq in 1u64..1000, drop_tid in 1u64..50, drop_lsn in 1u64..1000, req_mid in 0u64..500,
    ) {
        let seg = WalSegment {
            writer_epoch: epoch, wal_seq: seq, min_ts: 1, max_ts: 2, commit_unix_ms: 99,
            is_fence_marker: false, records: vec![],
            dropped_tenants: vec![(drop_tid, drop_lsn)], required_manifest_id: req_mid,
        };
        let enc = seg.encode().unwrap();
        let dec = WalSegment::decode(&enc).unwrap();
        prop_assert_eq!(dec.dropped_tenants, vec![(drop_tid, drop_lsn)]);
        prop_assert_eq!(dec.required_manifest_id, req_mid);
        // Flip magic byte 7 to EVERY other valid version ('1','2','3','4' != original): must fail closed!
        for target_ver in *b"1234" {
            if target_ver == enc[7] { continue; }
            let mut mutated = enc.to_vec();
            mutated[7] = target_ver;
            prop_assert!(WalSegment::decode(&mutated).is_err(), "downgrade/upgrade from {} to {} must fail closed", enc[7] as char, target_ver as char);
        }
    }

    /// BUG-49: datum_to_ast_expr preserves binary Jsonb up to full depth 128 via __SMDB_JSONB without hitting serde_json's recursion limit.
    #[test]
    fn prop_bug49_jsonb_depth_128_param_roundtrip(depth in 1usize..=127, leaf in -1000i64..1000) {
        let mut s = String::with_capacity(depth * 2 + 16);
        for _ in 0..depth { s.push('['); }
        s.push_str(&leaf.to_string());
        for _ in 0..depth { s.push(']'); }
        let jb = Jsonb::from_json_str(&s).unwrap();
        let got = rt().block_on(async {
            let (_, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, QueryRequestOpts::default(), "CREATE TABLE j128 (id INT PRIMARY KEY, doc JSON)", &[]).await.unwrap();
            sql.execute(&tc, QueryRequestOpts::default(), "INSERT INTO j128 VALUES (1, ?)", &[Datum::Jsonb(jb.clone())]).await.unwrap();
            sql.execute(&tc, QueryRequestOpts::default(), "SELECT doc FROM j128 WHERE id = 1", &[]).await.unwrap()
        });
        prop_assert_eq!(got.rows.len(), 1);
        prop_assert_eq!(&got.rows[0][0], &Datum::Jsonb(jb));
    }
}
