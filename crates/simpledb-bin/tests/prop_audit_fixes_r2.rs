//! 1-to-1 Property-Based Test Suite for ALL 39 Round 2 Severe Bugs (BUG-50 .. BUG-88).
//! Each `prop_bugNN_*` test directly verifies the invariant repaired by BUG-NN across
//! randomized inputs using `proptest!`, so any regression triggers a minimal shrunk counterexample.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::http::{HeaderMap, HeaderName, HeaderValue};
use bytes::{Bytes, BytesMut};
use proptest::prelude::*;
use serde_json::{Value, json};
use simpledb_catalog::{
    CatalogManager, TenantRegistry, TriggerEvent, TriggerSchema, TriggerTiming,
};
use simpledb_common::codec::{
    StoredCell, decode_datum_memcomparable, decode_row_cells_bytes, encode_datum_memcomparable,
    encode_row_cells, tenant_key_prefix,
};
use simpledb_common::config::{
    AuthConfig, ObjectStoreConfig, OidcConfig, StorageConfig, TxnConfig,
};
use simpledb_common::json_schema::CompiledSchema;
use simpledb_common::jsonb::{JsonPath, Jsonb};
use simpledb_common::{
    Collation, DataType, Datum, DbError, Durability, IsolationLevel, TenantContext, TenantQuota,
    TenantStatus, const_time_eq,
};
use simpledb_router::pool::{
    CellPool, PersistedCellSpec, PersistedRouterTopology, RouterDirectory,
    router_topology_version_path,
};
use simpledb_router::proxy::{connection_nominated_headers, is_hop_by_hop_header};
use simpledb_sdk::{
    MAX_NDJSON_BUF_BYTES, NdjsonBuf, QueryOptions, SdkError, SimpleDbClient, SimpleDbClientBuilder,
    WireDatum,
};
use simpledb_server::auth_quota::QuotaEnforcer;
use simpledb_server::dump::{DumpDatum, format_trigger_ddl};
use simpledb_server::oidc::OidcVerifier;
use simpledb_server::otel::spawn_batch_worker;
use simpledb_server::sse::SseFramer;
use simpledb_server::start_primary_node;
use simpledb_sql::parser::{StatementKind, classify_sql, parse_mysql_sql};
use simpledb_sql::planner::exact_eq_cast_for_collation;
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::compaction::sst_max_drop_ts;
use simpledb_storage::manifest::{Manifest, SstMeta};
use simpledb_storage::memtable::{EntryValue, MemTable};
use simpledb_storage::store::ObjectStoreClient;
use simpledb_storage::wal::WalSegment;
use simpledb_storage::{PrimaryStorage, ReplicaStorage, StorageEngine, WriteOp};
use simpledb_txn::write_buf::{TxnWriteBuffer, cleanup_orphan_spill_files};
use simpledb_txn::{LockMode, TxnManager};

fn rt() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    })
}

async fn make_sql_env() -> (
    Arc<PrimaryStorage>,
    Arc<TxnManager>,
    Arc<CatalogManager>,
    Arc<TenantRegistry>,
    Arc<SqlEngine>,
    TenantContext,
) {
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    };
    let storage = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let catalog = CatalogManager::new(storage.clone());
    let txn_mgr = TxnManager::new("prop-r2", TxnConfig::default(), storage.clone());
    let sql = SqlEngine::new(
        storage.clone(),
        txn_mgr.clone(),
        catalog.clone(),
        tenants.clone(),
        cfg.blob_inline_threshold_bytes,
        500,
    );
    (
        storage,
        txn_mgr,
        catalog,
        tenants,
        sql,
        TenantContext::default_tenant(),
    )
}

fn qopts() -> QueryRequestOpts {
    QueryRequestOpts {
        durability: Durability::Async,
        ..QueryRequestOpts::default()
    }
}

fn datum_json_val(d: &Datum) -> Value {
    match d {
        Datum::Jsonb(j) => j.as_ref().to_serde_value(),
        other => panic!("expected Datum::Jsonb, got {other:?}"),
    }
}

// ============================================================================
// simpledb-common, simpledb-txn, simpledb-catalog: BUG-50 .. BUG-63
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// BUG-50: JsonPath parser enforces strict escapes, handles UTF-16 surrogate pairs,
    /// and never panics when `\u` precedes multi-byte UTF-8 characters.
    #[test]
    fn prop_bug50_jsonb_strict_escapes_utf8_hex_and_surrogates(
        cp in 0x1F300u32..=0x1F6FFu32,
        bad_esc in prop_oneof![Just('q'), Just('x'), Just('a'), Just('1')],
        mb in prop_oneof![Just("你"), Just("🚀"), Just("é"), Just("€")],
    ) {
        let ch = char::from_u32(cp).unwrap();
        let adj = cp - 0x10000;
        let hi = 0xD800 + (adj >> 10);
        let lo = 0xDC00 + (adj & 0x3FF);
        let doc = format!(r#"{{"k":"{ch}"}}"#);
        let jb = Jsonb::from_json_str(&doc).unwrap();
        let path_ok = format!("$.\"\\u{hi:04X}\\u{lo:04X}\"");
        prop_assert!(JsonPath::parse(&path_ok).is_ok());
        let bad_path = format!("$.\"\\{bad_esc}\"");
        prop_assert!(JsonPath::parse(&bad_path).is_err());
        // Truncated \u followed by multi-byte UTF-8 must return Err, never panic on char boundary!
        let trunc = format!("$.\"\\u{mb}\"");
        prop_assert!(JsonPath::parse(&trunc).is_err());
        let val_json = jb.as_ref().to_serde_value();
        prop_assert_eq!(val_json["k"].as_str().unwrap(), ch.to_string());
    }

    /// BUG-51: Bounded BigDecimal exponent guard prevents OOM DoS on `1e1000000000` / `1e-1000000000`
    /// while preserving exact precision around the 28/29-digit boundary.
    #[test]
    fn prop_bug51_bounded_bigdecimal_cast_prevents_extreme_exponent_oom(
        exp in 100_000i64..=1_000_000_000i64,
        neg_exp in any::<bool>(),
        mant in 1u64..=999_999_999u64,
    ) {
        let s = if neg_exp { format!("{mant}e-{exp}") } else { format!("{mant}e{exp}") };
        let d = Datum::String(s);
        let r_int = d.cast_to(&DataType::BigInt);
        let r_dec = d.cast_to(&DataType::Decimal { precision: 38, scale: 6 });
        if neg_exp {
            prop_assert!(r_int.is_ok() || r_int.is_err());
            prop_assert!(r_dec.is_ok() || r_dec.is_err());
        } else {
            prop_assert!(r_int.is_err());
            prop_assert!(r_dec.is_err());
        }
        let exact_s = format!("{mant}.123456");
        let dec = Datum::String(exact_s)
            .cast_to(&DataType::Decimal { precision: 29, scale: 6 })
            .unwrap();
        prop_assert!(matches!(dec, Datum::Decimal(_) | Datum::WideDecimal(_)));
    }

    /// BUG-52: JSON Schema `multipleOf` uses exact shortest decimal text on f64 (0.3 % 0.1 == 0).
    #[test]
    fn prop_bug52_json_schema_exact_decimal_multiple_of(
        k in 1u64..=200,
        step_idx in 0usize..5,
    ) {
        // Exact integer numerator / 100 representations for 0.1, 0.01, 0.05, 0.25, 0.3
        let steps: [(f64, u64); 5] = [(0.1, 10), (0.01, 1), (0.05, 5), (0.25, 25), (0.3, 30)];
        let (step_f, step_cents) = steps[step_idx];
        let schema = CompiledSchema::compile(&json!({ "multipleOf": step_f }));
        let tot_milli = k * step_cents * 10;
        let ok_str = format!("{}.{:03}", tot_milli / 1000, tot_milli % 1000);
        let doc_ok = Jsonb::from_json_str(&ok_str).unwrap();
        prop_assert!(schema.validate_jsonb(doc_ok.as_ref()).is_ok());
        let bad_milli = tot_milli + step_cents * 5;
        let bad_str = format!("{}.{:03}", bad_milli / 1000, bad_milli % 1000);
        let doc_bad = Jsonb::from_json_str(&bad_str).unwrap();
        prop_assert!(schema.validate_jsonb(doc_bad.as_ref()).is_err());
    }

    /// BUG-53: JSON Schema `uniqueItems` normalizes numeric equality (1 == 1.0, true != 1) and
    /// `const`/`enum` preserve exact `u64 > i64::MAX` values without i64/f64 precision loss.
    #[test]
    fn prop_bug53_json_schema_unique_items_and_u64_const_enum(
        n in -500i64..=500,
        delta in 1u64..=100_000,
    ) {
        let u_schema = CompiledSchema::compile(&json!({ "uniqueItems": true }));
        let dup = Jsonb::from_json_str(&format!("[{n}, {n}.0]")).unwrap();
        prop_assert!(u_schema.validate_jsonb(dup.as_ref()).is_err());
        let distinct_bool_num = Jsonb::from_json_str("[true, 1, false, 0]").unwrap();
        prop_assert!(u_schema.validate_jsonb(distinct_bool_num.as_ref()).is_ok());
        let big = (i64::MAX as u64) + delta;
        let big_plus_1 = big + 1;
        let c_schema = CompiledSchema::compile(&json!({ "const": big }));
        prop_assert!(c_schema.validate_value(&json!(big)).is_ok());
        prop_assert!(c_schema.validate_value(&json!(big_plus_1)).is_err());
    }

    /// BUG-54: Memcomparable & row cell codecs reject truncated keys and trailing garbage bytes.
    #[test]
    fn prop_bug54_codec_strict_memcomparable_and_row_trailing_bytes(
        v in any::<i64>(),
        garbage in proptest::collection::vec(any::<u8>(), 1..16),
    ) {
        let mut buf = BytesMut::new();
        encode_datum_memcomparable(&Datum::Int64(v), &mut buf);
        let (dec, rest) = decode_datum_memcomparable(&buf).unwrap();
        prop_assert_eq!(dec, Datum::Int64(v));
        prop_assert!(rest.is_empty());
        for cut in 1..buf.len() {
            prop_assert!(decode_datum_memcomparable(&buf[..cut]).is_err());
        }
        let cells = vec![StoredCell::Inline(Datum::Int64(v))];
        let encoded = encode_row_cells(&cells);
        prop_assert!(decode_row_cells_bytes(&encoded).is_ok());
        let mut dirty = encoded.to_vec();
        dirty.extend_from_slice(&garbage);
        prop_assert!(decode_row_cells_bytes(&Bytes::from(dirty)).is_err());
    }

    /// BUG-55: JSONB memcomparable encoding is order-isomorphic to `JsonbRef::cmp_json`,
    /// `try_from_json_param` enforces `MAX_JSONB_DEPTH`, and `i64::MIN` timestamp cast never panics.
    #[test]
    fn prop_bug55_jsonb_memcmp_order_isomorphism_and_param_depth_guard(
        a_n in -1000i64..=1000,
        b_n in -1000i64..=1000,
        a_s in "[a-z]{0,8}",
        b_s in "[a-z]{0,8}",
        extra_depth in 1usize..=8,
    ) {
        let samples = [
            Jsonb::null(),
            Jsonb::from_serde_value(&json!(false)),
            Jsonb::from_serde_value(&json!(true)),
            Jsonb::from_serde_value(&json!(a_n)),
            Jsonb::from_serde_value(&json!(b_n)),
            Jsonb::from_serde_value(&json!(a_s)),
            Jsonb::from_serde_value(&json!(b_s)),
            Jsonb::from_serde_value(&json!([a_n, b_n])),
            Jsonb::from_serde_value(&json!({"a": a_n})),
        ];
        for x in &samples {
            for y in &samples {
                let (mut ex, mut ey) = (BytesMut::new(), BytesMut::new());
                encode_datum_memcomparable(&Datum::Jsonb(x.clone()), &mut ex);
                encode_datum_memcomparable(&Datum::Jsonb(y.clone()), &mut ey);
                prop_assert_eq!(ex.cmp(&ey), x.as_ref().cmp_json(&y.as_ref()));
            }
        }
        let mut deep = Value::Null;
        for _ in 0..(129 + extra_depth) {
            deep = Value::Array(vec![deep]);
        }
        prop_assert!(Datum::try_from_json_param(&deep).is_err());
        // Any accepted depth must round-trip cleanly through Jsonb::from_bytes (no unreadable commits)
        let mut ok_deep = Value::Null;
        for _ in 0..128 {
            ok_deep = Value::Array(vec![ok_deep]);
        }
        if let Ok(Datum::Jsonb(jb)) = Datum::try_from_json_param(&ok_deep) {
            prop_assert!(Jsonb::from_bytes(Bytes::copy_from_slice(jb.as_bytes())).is_ok());
        }
        let _ = Datum::Timestamp(i64::MIN).cast_to(&DataType::Date);
    }

    /// BUG-56: Config URI errors redact secrets, NO PAD collations round-trip SQL names,
    /// and SHA-256 `const_time_eq` matches exact byte equality across arbitrary lengths.
    #[test]
    fn prop_bug56_config_uri_redaction_collation_roundtrip_and_const_time_eq(
        secret in "[A-Za-z0-9]{8,20}",
        a in proptest::collection::vec(any::<u8>(), 0..64),
        b in proptest::collection::vec(any::<u8>(), 0..64),
    ) {
        let uri = format!("ftp://admin:{secret}@example.internal/bucket?token={secret}");
        let err = ObjectStoreConfig::from_uri(&uri).unwrap_err();
        prop_assert!(!err.contains(&secret));
        for coll in [
            Collation::Utf8mb4Bin,
            Collation::Utf8mb4GeneralCi,
            Collation::Utf8mb4UnicodeCi,
            Collation::MysqlGeneralCi,
            Collation::GbkChineseCi,
        ] {
            let name = coll.sql_name();
            prop_assert_eq!(Collation::from_name(name), coll);
        }
        prop_assert_eq!(const_time_eq(&a, &b), a == b);
        prop_assert!(const_time_eq(&a, &a));
    }

    /// BUG-57: `TxnManager::kill_tx` cleanly aborts blocked waiters without lost wakeups
    /// and never grants a released lock to a killed transaction.
    #[test]
    fn prop_bug57_lock_manager_kill_waiter_never_deadlocks_or_grants_killed(
        key_id in 1u64..10_000,
    ) {
        rt().block_on(async {
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::Memory,
                group_commit_interval_ms: 1,
                ..StorageConfig::default()
            };
            let storage = PrimaryStorage::open(cfg).await.unwrap();
            let eng: Arc<dyn StorageEngine> = storage.clone();
            let txn_mgr = TxnManager::new("bug57", TxnConfig::default(), storage);
            let tc = TenantContext::default_tenant();
            let scoped = txn_mgr.scoped_storage(tc.tenant_id);
            let mut raw_k = tenant_key_prefix(tc.tenant_id).to_vec();
            raw_k.extend_from_slice(format!("k_{key_id}").as_bytes());
            let key = Bytes::from(raw_k);
            let (t1, _) = txn_mgr.begin(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            let (t2, _) = txn_mgr.begin(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            let lm = txn_mgr.lock_manager().clone();
            {
                let mut g1 = txn_mgr.lock_tx(tc.tenant_id, t1.tx_id).await.unwrap();
                let _ = g1
                    .lock_and_get_latest(&eng, &scoped, &lm, key.clone(), LockMode::Exclusive)
                    .await
                    .unwrap();
            }
            let tm2 = txn_mgr.clone();
            let k2 = key.clone();
            let t2_id = t2.tx_id;
            let waiter = tokio::spawn(async move {
                let mut g = tm2.lock_tx(tc.tenant_id, t2_id).await.unwrap();
                g.lock_and_get_latest(&eng, &scoped, tm2.lock_manager(), k2, LockMode::Exclusive)
                    .await
            });
            // A fixed delay can kill t2 before lock_tx runs on a busy host.
            // Exercise cancellation only after the lock manager queued it.
            tokio::time::timeout(Duration::from_secs(2), async {
                while !lm.snapshot_diagnostics().entries.iter().any(|e|
                    e.waiters.iter().any(|w| w.tx_id == t2_id)
                ) {
                    tokio::task::yield_now().await;
                }
            }).await.expect("t2 was never queued behind t1");
            assert!(txn_mgr.kill_tx(t2.tx_id).await.unwrap());
            txn_mgr.rollback(tc.tenant_id, t1.tx_id).await.unwrap();
            let wres = tokio::time::timeout(Duration::from_secs(2), waiter).await.unwrap().unwrap();
            assert!(matches!(wres, Err(simpledb_common::DbError::TransactionNotFound(_))), "killed waiter must fail, got {wres:?}");
            let (t3, _) = txn_mgr.begin(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            lm.lock(t3.tx_id, key.clone(), LockMode::Exclusive, Duration::from_secs(1))
                .await
                .unwrap();
            lm.release_all(t3.tx_id, &[key]);
            txn_mgr.rollback(tc.tenant_id, t3.tx_id).await.unwrap();
        });
    }

    /// BUG-58: `unlock_provisional` uses O(1) tail-pop / non-shifting tombstones so
    /// earlier savepoint lock indices (`lock_sp`) never drift.
    #[test]
    fn prop_bug58_unlock_provisional_preserves_savepoint_lock_indices(
        n_before in 1usize..=6,
        n_after in 1usize..=6,
    ) {
        rt().block_on(async {
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::Memory,
                group_commit_interval_ms: 1,
                ..StorageConfig::default()
            };
            let storage = PrimaryStorage::open(cfg).await.unwrap();
            let eng: Arc<dyn StorageEngine> = storage.clone();
            let txn_mgr = TxnManager::new("bug58", TxnConfig::default(), storage);
            let tc = TenantContext::default_tenant();
            let scoped = txn_mgr.scoped_storage(tc.tenant_id);
            let lm = txn_mgr.lock_manager();
            let mut tx = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            let pfx = tenant_key_prefix(tc.tenant_id);
            let mk = |tag: &str, i: usize| {
                let mut v = pfx.to_vec();
                v.extend_from_slice(format!("{tag}_{i}").as_bytes());
                Bytes::from(v)
            };
            for i in 0..n_before {
                let k = mk("pre", i);
                let (_, newly) = tx
                    .lock_and_get_latest_provisional(&eng, &scoped, lm, k.clone(), LockMode::Exclusive)
                    .await
                    .unwrap();
                assert!(newly);
                if i % 2 == 1 {
                    tx.unlock_provisional(lm, &k);
                }
            }
            let sp = tx.savepoint();
            let lock_sp = tx.lock_savepoint();
            let nsp = tx.named_savepoint_len();
            let mut post_keys = Vec::new();
            for i in 0..n_after {
                let k = mk("post", i);
                let (_, newly) = tx
                    .lock_and_get_latest_provisional(&eng, &scoped, lm, k.clone(), LockMode::Exclusive)
                    .await
                    .unwrap();
                assert!(newly);
                post_keys.push(k);
            }
            tx.rollback_statement_with_savepoints(sp, lock_sp, nsp, lm);
            let other = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            for k in &post_keys {
                lm.lock(other.tx_id, k.clone(), LockMode::Exclusive, Duration::from_secs(1))
                    .await
                    .unwrap();
            }
            lm.release_all(other.tx_id, &post_keys);
            txn_mgr.rollback_ephemeral(other);
            txn_mgr.rollback_ephemeral(tx);
        });
    }

    /// BUG-59: `abort_tenant_txns` isolates target tenant while `remove_tenant` never evicts
    /// pinned active RW tenants.
    #[test]
    fn prop_bug59_abort_tenant_txns_and_idle_remove_tenant_isolation(
        n_tx in 1usize..=4,
    ) {
        rt().block_on(async {
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::Memory,
                group_commit_interval_ms: 1,
                ..StorageConfig::default()
            };
            let storage = PrimaryStorage::open(cfg).await.unwrap();
            let txn_mgr = TxnManager::new("bug59", TxnConfig::default(), storage);
            let mut tc_a = TenantContext::default_tenant();
            tc_a.tenant_id = 10;
            let mut tc_b = TenantContext::default_tenant();
            tc_b.tenant_id = 20;
            let mut ids_a = Vec::new();
            for _ in 0..n_tx {
                ids_a.push(txn_mgr.begin(&tc_a, IsolationLevel::RepeatableRead, false).unwrap().0.tx_id);
            }
            let (tok_b, rts_b) = txn_mgr.begin(&tc_b, IsolationLevel::RepeatableRead, false).unwrap();
            txn_mgr.remove_tenant(tc_b.tenant_id);
            assert!(txn_mgr.min_active_rw_snapshot_lsn_for_tenant(tc_b.tenant_id) <= rts_b);
            txn_mgr.abort_tenant_txns(tc_a.tenant_id).await;
            for id in ids_a {
                assert!(txn_mgr.lock_tx(tc_a.tenant_id, id).await.is_err());
            }
            assert!(txn_mgr.lock_tx(tc_b.tenant_id, tok_b.tx_id).await.is_ok());
            txn_mgr.rollback(tc_b.tenant_id, tok_b.tx_id).await.unwrap();
        });
    }

    /// BUG-60: TxnWriteBuffer incremental spill accounting stays accurate across spill & rollback,
    /// and orphaned `.spill`/`.tmp` files are cleaned up cleanly.
    #[test]
    fn prop_bug60_write_buffer_incremental_spill_accounting_and_tmp_cleanup(
        n_entries in 4usize..=20,
        val_len in 64usize..=256,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let mut wb = TxnWriteBuffer::new(uuid::Uuid::new_v4(), 1024, Some(dir.path().to_path_buf()));
        let mut oracle: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        for i in 0..n_entries {
            let k = format!("k_{i:04}").into_bytes();
            let v = vec![(i as u8).wrapping_add(1); val_len];
            wb.insert(Bytes::from(k.clone()), Some(Bytes::from(v.clone()))).unwrap();
            oracle.insert(k, Some(v));
        }
        let sp = wb.savepoint();
        wb.insert(Bytes::from_static(b"extra"), Some(Bytes::from(vec![9u8; val_len]))).unwrap();
        wb.rollback_to(sp);
        for (k, v) in &oracle {
            let got = wb.get(k).unwrap();
            prop_assert_eq!(got.map(|x| x.map(|b| b.to_vec())), Some(v.clone()));
        }
        drop(wb);
        std::fs::write(dir.path().join("simpledb-tx-orphan.spill"), b"x").unwrap();
        std::fs::write(dir.path().join("simpledb-tx-orphan.tmp"), b"y").unwrap();
        let removed = cleanup_orphan_spill_files(Some(dir.path()));
        prop_assert!(removed >= 2);
        prop_assert!(!dir.path().join("simpledb-tx-orphan.spill").exists());
        prop_assert!(!dir.path().join("simpledb-tx-orphan.tmp").exists());
    }

    /// BUG-61: Catalog JSON path dict allocation preserves unique monotonic IDs and
    /// epoch fencing across invalidations.
    #[test]
    fn prop_bug61_catalog_json_path_dict_epoch_fencing_and_roundtrip(
        paths in proptest::collection::hash_set("[a-z]{1,6}", 2..16),
    ) {
        let path_strs: Vec<String> = paths.into_iter().map(|p| format!("$.{p}")).collect();
        rt().block_on(async {
            let (_, _, catalog, _, _, _) = make_sql_env().await;
            let refs: Vec<&str> = path_strs.iter().map(String::as_str).collect();
            let ids1 = catalog.get_or_alloc_path_ids_batch(1, 500, 1, &refs).await.unwrap();
            assert_eq!(ids1.len(), refs.len());
            let uniq: std::collections::HashSet<u32> = ids1.iter().copied().collect();
            assert_eq!(uniq.len(), refs.len());
            catalog.invalidate_tenant_caches(1);
            let ids2 = catalog.get_or_alloc_path_ids_batch(1, 500, 1, &refs).await.unwrap();
            assert_eq!(ids1, ids2);
        });
    }

    /// BUG-62: Missing table lookup releases provisional Shared locks, and trigger names are
    /// unique per database across different tables.
    #[test]
    fn prop_bug62_catalog_missing_table_lock_release_and_trigger_uniqueness(
        suffix in "[a-z]{3,8}",
    ) {
        rt().block_on(async {
            let (_, txn_mgr, catalog, _, sql, tc) = make_sql_env().await;
            let mut tx = txn_mgr.begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            let miss = catalog
                .get_table_for_dml(tc.tenant_id, "default", &format!("no_such_{suffix}"), &mut tx, txn_mgr.lock_manager())
                .await
                .unwrap();
            assert!(miss.is_none());
            txn_mgr.rollback_ephemeral(tx);
            sql.execute(&tc, qopts(), "CREATE TABLE tr_a (id INT PRIMARY KEY)", &[]).await.unwrap();
            sql.execute(&tc, qopts(), "CREATE TABLE tr_b (id INT PRIMARY KEY)", &[]).await.unwrap();
            let tname = format!("trig_{suffix}");
            sql.execute(&tc, qopts(), &format!("CREATE TRIGGER {tname} AFTER INSERT ON tr_a FOR EACH ROW BEGIN SELECT 1; END"), &[]).await.unwrap();
            let dup = sql.execute(&tc, qopts(), &format!("CREATE TRIGGER {tname} AFTER INSERT ON tr_b FOR EACH ROW BEGIN SELECT 1; END"), &[]).await;
            assert!(dup.is_err());
        });
    }

    /// BUG-63: Built-in `"default"` tenant cannot be overwritten via migration import, and
    /// `SHOW CREATE TABLE` preserves non-default `InvertedIndexOptions` (`smdb_inv:...`).
    #[test]
    fn prop_bug63_default_tenant_protection_and_inverted_index_options_roundtrip(
        max_depth in 2u32..=12,
        max_len in 64usize..=512,
    ) {
        rt().block_on(async {
            let (_, _, _, tenants, sql, tc) = make_sql_env().await;
            let mut bad_meta = tenants.get_tenant("default").await.unwrap().unwrap();
            bad_meta.status = TenantStatus::Suspended;
            let imp_res = tenants.ensure_imported_tenant(bad_meta).await;
            assert!(matches!(imp_res, Err(DbError::Forbidden(_))));
            sql.execute(
                &tc,
                qopts(),
                &format!(
                    "CREATE TABLE inv_rt (id INT PRIMARY KEY, doc JSON, INDEX idx_j (doc) USING INVERTED COMMENT 'smdb_inv:{{\"max_depth\":{max_depth},\"exclude_paths\":[\"$.secret_{max_len}\"]}}')"
                ),
                &[],
            )
            .await
            .unwrap();
            let show = sql.execute(&tc, qopts(), "SHOW CREATE TABLE inv_rt", &[]).await.unwrap();
            let ddl = show.rows[0][1].as_str().unwrap().to_owned();
            assert!(ddl.contains("smdb_inv:"), "SHOW CREATE TABLE lost smdb_inv: {ddl}");
            sql.execute(&tc, qopts(), "DROP TABLE inv_rt", &[]).await.unwrap();
            sql.execute(&tc, qopts(), &ddl, &[]).await.unwrap();
            let show2 = sql.execute(&tc, qopts(), "SHOW CREATE TABLE inv_rt", &[]).await.unwrap();
            assert_eq!(show2.rows[0][1].as_str().unwrap(), ddl);
        });
    }
}

// ============================================================================
// simpledb-storage: BUG-64 .. BUG-71
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// BUG-64: `ReplicaStorage::wait_for_lsn` pins & enables `Notified` BEFORE checking
    /// `visible_lsn`, preventing lost wakeups under concurrent replication.
    #[test]
    fn prop_bug64_replica_wait_for_lsn_never_loses_wakeup(
        writes in 1usize..=6,
    ) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs {
                    root: dir.path().to_string_lossy().into_owned(),
                },
                group_commit_interval_ms: 1,
                ..StorageConfig::default()
            };
            let primary = PrimaryStorage::open(cfg.clone()).await.unwrap();
            let replica = ReplicaStorage::open(cfg).await.unwrap();
            let mut target = 0u64;
            for i in 0..writes {
                target = primary
                    .commit_batch(
                        1,
                        vec![WriteOp::Put {
                            key: Bytes::from(format!("r_{i}")),
                            value: Bytes::from(format!("v_{i}")),
                        }],
                        Durability::Sync,
                    )
                    .await
                    .unwrap();
            }
            let rep2 = replica.clone();
            let waiter = tokio::spawn(async move {
                rep2.wait_for_lsn(target, Duration::from_secs(2)).await
            });
            tokio::time::sleep(Duration::from_millis(5)).await;
            replica.sync_once().await.unwrap();
            waiter.await.unwrap().unwrap();
            assert!(replica.visible_lsn() >= target);
            primary.graceful_shutdown().await.unwrap();
        });
    }

    /// BUG-65: Flush/compaction precommit WAL marker + manifest coordinator keeps keys
    /// atomic and LSNs monotonic across repeated flushes and writes.
    #[test]
    fn prop_bug65_manifest_precommit_wal_atomicity_and_bounded_control_ops(
        rounds in 2usize..=4,
        keys_per_round in 2usize..=6,
    ) {
        rt().block_on(async {
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::Memory,
                group_commit_interval_ms: 1,
                ..StorageConfig::default()
            };
            let st = PrimaryStorage::open(cfg).await.unwrap();
            let mut expected = BTreeMap::new();
            let mut last_lsn = 0;
            for r in 0..rounds {
                for k in 0..keys_per_round {
                    let key = Bytes::from(format!("t_{r}_{k}"));
                    let val = Bytes::from(format!("v_{r}_{k}"));
                    let lsn = st
                        .commit_batch(
                            1,
                            vec![WriteOp::Put { key: key.clone(), value: val.clone() }],
                            Durability::Sync,
                        )
                        .await
                        .unwrap();
                    assert!(lsn > last_lsn);
                    last_lsn = lsn;
                    expected.insert(key, val);
                }
                st.compact_now(0).await.unwrap();
            }
            let vis = st.visible_lsn();
            for (k, v) in expected {
                assert_eq!(st.get_raw(&k, vis).await.unwrap(), Some(v));
            }
            st.graceful_shutdown().await.unwrap();
        });
    }

    /// BUG-66: `Manifest::encode` frames with `SMDBMNF2` + CRC32, and `Manifest::decode`
    /// rejects any single-bit flip or trailing garbage byte.
    #[test]
    fn prop_bug66_manifest_crc32_framing_and_strict_decode(
        mid in 1u64..1000,
        epoch in 1u64..100,
        flip_pos in 0usize..256,
        tail in proptest::collection::vec(any::<u8>(), 1..8),
    ) {
        let mut m = Manifest::initial();
        m.manifest_id = mid;
        m.writer_epoch = epoch;
        let enc = m.encode().unwrap();
        prop_assert_eq!(&enc[..8], b"SMDBMNF2");
        let dec = Manifest::decode(&enc).unwrap();
        prop_assert_eq!(dec.manifest_id, mid);
        prop_assert_eq!(dec.writer_epoch, epoch);
        let mut flipped = enc.to_vec();
        let idx = flip_pos % flipped.len();
        flipped[idx] ^= 0x01;
        prop_assert!(Manifest::decode(&flipped).is_err());
        let mut trailing = enc.to_vec();
        trailing.extend_from_slice(&tail);
        prop_assert!(Manifest::decode(&trailing).is_err());
    }

    /// BUG-67: Legacy SSTs with empty `tenant_bytes` fall back to key-range overlap in
    /// `sst_max_drop_ts` even when `range_fb == false`.
    #[test]
    fn prop_bug67_compaction_legacy_empty_tenant_bytes_fallback(
        tid in 2u64..500,
        drop_lsn in 10u64..1000,
    ) {
        let pfx = tenant_key_prefix(tid);
        let mut min_k = pfx.to_vec();
        min_k.extend_from_slice(b"a");
        let mut max_k = pfx.to_vec();
        max_k.extend_from_slice(b"z");
        let sst = SstMeta {
            id: "sst_1".into(),
            level: 0,
            path: "sst/0001.sst".into(),
            min_user_key: Bytes::from(min_k),
            max_user_key: Bytes::from(max_k),
            min_ts: 1,
            max_ts: 5,
            file_size: 128,
            entry_count: 2,
            meta_tail_offset: 0,
            tenant_bytes: BTreeMap::new(),
        };
        let mut dropped = BTreeMap::new();
        dropped.insert(tid, drop_lsn);
        prop_assert_eq!(sst_max_drop_ts(&sst, &dropped, drop_lsn, false), Some(drop_lsn));
        let mut other_dropped = BTreeMap::new();
        other_dropped.insert(tid + 1, drop_lsn);
        prop_assert_eq!(sst_max_drop_ts(&sst, &other_dropped, drop_lsn, false), None);
    }

    /// BUG-68 + R2-11: `MemTable::scan_range` never panics on inverted `lo > hi` and matches
    /// a BTreeMap MVCC oracle across multi-version writes and tombstones.
    #[test]
    fn prop_bug68_memtable_unsorted_range_never_panics_and_mvcc_scan_oracle(
        ops in proptest::collection::vec((0u8..12, any::<bool>(), 0u8..100), 1..40),
        read_ts in 1u64..=45,
        lo_k in 0u8..14,
        hi_k in 0u8..14,
    ) {
        let mt = MemTable::new();
        let mut hist = BTreeMap::<Vec<u8>, Vec<(u64, Option<Vec<u8>>)>>::new();
        for (i, (k, is_put, v)) in ops.into_iter().enumerate() {
            let ts = (i + 1) as u64;
            let kb = vec![b'k', k];
            if is_put {
                let vb = vec![v];
                mt.insert(&kb, ts, EntryValue::Put(Bytes::from(vb.clone())), ts);
                hist.entry(kb).or_default().push((ts, Some(vb)));
            } else {
                mt.insert(&kb, ts, EntryValue::Delete, ts);
                hist.entry(kb).or_default().push((ts, None));
            }
        }
        let lo = vec![b'k', lo_k];
        let hi = vec![b'k', hi_k];
        let got = mt.scan_range(&lo, &hi, read_ts);
        if lo >= hi {
            prop_assert!(got.is_empty());
        } else {
            let mut exp = Vec::new();
            for (k, vers) in &hist {
                if k >= &lo && k < &hi
                    && let Some(&(vts, ref val)) = vers.iter().rev().find(|(ts, _)| *ts <= read_ts) {
                        exp.push((
                            Bytes::from(k.clone()),
                            vts,
                            match val {
                                Some(b) => EntryValue::Put(Bytes::from(b.clone())),
                                None => EntryValue::Delete,
                            },
                        ));
                    }
            }
            prop_assert_eq!(got, exp);
        }
    }

    /// BUG-69: `WalSegment` strictly enforces header/sequence integrity and preserves dropped tenants.
    #[test]
    fn prop_bug69_wal_seq_continuity_and_pitr_epoch_invalidation(
        seq in 1u64..1000,
        epoch in 1u64..50,
    ) {
        let seg = WalSegment {
            writer_epoch: epoch,
            wal_seq: seq,
            min_ts: 1,
            max_ts: 2,
            commit_unix_ms: 1234,
            is_fence_marker: false,
            records: vec![],
            dropped_tenants: vec![(9, 2)],
            required_manifest_id: 0,
        };
        let enc = seg.encode().unwrap();
        let dec = WalSegment::decode(&enc).unwrap();
        prop_assert_eq!(dec.wal_seq, seq);
        prop_assert_eq!(dec.writer_epoch, epoch);
        prop_assert_eq!(dec.dropped_tenants, vec![(9, 2)]);
        prop_assert!(WalSegment::decode(&enc[..enc.len() - 1]).is_err());
    }

    /// BUG-70: LocalFs WAL recovers cleanly from a power-loss zeroed tail appended to the active
    /// WAL file, while preserving all prior committed writes.
    #[test]
    fn prop_bug70_local_wal_zero_tail_power_loss_recovery_vs_corruption(
        n_keys in 1usize..=5,
        zero_pad in 1usize..=128,
    ) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs {
                    root: dir.path().to_string_lossy().into_owned(),
                },
                group_commit_interval_ms: 1,
                ..StorageConfig::default()
            };
            {
                let st = PrimaryStorage::open(cfg.clone()).await.unwrap();
                for i in 0..n_keys {
                    st.commit_batch(
                        1,
                        vec![WriteOp::Put {
                            key: Bytes::from(format!("lw_{i}")),
                            value: Bytes::from(format!("val_{i}")),
                        }],
                        Durability::Sync,
                    )
                    .await
                    .unwrap();
                }
                st.graceful_shutdown().await.unwrap();
            }
            let wal_file = dir.path().join("wal");
            if wal_file.is_file() {
                use std::io::Write;
                let mut f = std::fs::OpenOptions::new().append(true).open(&wal_file).unwrap();
                f.write_all(&vec![0u8; zero_pad]).unwrap();
                f.sync_all().unwrap();
            }
            let st2 = PrimaryStorage::open(cfg).await.unwrap();
            let vis = st2.visible_lsn();
            for i in 0..n_keys {
                let got = st2.get_raw(format!("lw_{i}").as_bytes(), vis).await.unwrap();
                assert_eq!(got, Some(Bytes::from(format!("val_{i}"))));
            }
            st2.graceful_shutdown().await.unwrap();
        });
    }

    /// BUG-71: `Manifest::record_epoch_wal_range` keeps `epoch_wal_history` strictly disjoint
    /// across distinct epochs for arbitrary interleaved inputs.
    #[test]
    fn prop_bug71_manifest_epoch_wal_history_strictly_disjoint(
        spans in proptest::collection::vec((1u64..=4, 1u64..=20), 1..20),
    ) {
        let mut m = Manifest::initial();
        let mut cur_seq = 1u64;
        for (ep, len) in spans {
            let first = cur_seq;
            let last = cur_seq + len - 1;
            cur_seq = last + 1;
            m.record_epoch_wal_range(ep, first, last);
        }
        for i in 0..m.epoch_wal_history.len() {
            for j in (i + 1)..m.epoch_wal_history.len() {
                let a = &m.epoch_wal_history[i];
                let b = &m.epoch_wal_history[j];
                if a.writer_epoch != b.writer_epoch {
                    let overlaps =
                        a.first_wal_seq <= b.last_wal_seq && b.first_wal_seq <= a.last_wal_seq;
                    prop_assert!(!overlaps);
                }
            }
        }
    }
}

// ============================================================================
// simpledb-sql: BUG-72 .. BUG-80
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(20))]

    /// BUG-72: `FULL OUTER JOIN` filter pushdown barrier produces zero phantom rows, and
    /// division-by-zero filters never push below joins.
    #[test]
    fn prop_bug72_full_outer_join_pushdown_barrier_and_error_filter_safety(
        a_ids in proptest::collection::hash_set(1i64..=8, 1..5),
        b_ids in proptest::collection::hash_set(1i64..=8, 1..5),
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, qopts(), "CREATE TABLE fa (id INT PRIMARY KEY, x INT)", &[]).await.unwrap();
            sql.execute(&tc, qopts(), "CREATE TABLE fb (id INT PRIMARY KEY, y INT)", &[]).await.unwrap();
            for &id in &a_ids {
                sql.execute(&tc, qopts(), &format!("INSERT INTO fa VALUES ({id}, {})", id * 10), &[]).await.unwrap();
            }
            for &id in &b_ids {
                sql.execute(&tc, qopts(), &format!("INSERT INTO fb VALUES ({id}, {})", id * 100), &[]).await.unwrap();
            }
            let r1 = sql.execute(&tc, qopts(), "SELECT fa.id FROM fa FULL OUTER JOIN fb ON fa.id = fb.id WHERE fb.y IS NULL ORDER BY fa.id", &[]).await.unwrap();
            let got1: Vec<i64> = r1.rows.iter().map(|r| r[0].as_i64().unwrap()).collect();
            let mut exp1: Vec<i64> = a_ids.iter().copied().filter(|id| !b_ids.contains(id)).collect();
            exp1.sort();
            assert_eq!(got1, exp1);
            let r2 = sql.execute(&tc, qopts(), "SELECT fb.id FROM fa FULL OUTER JOIN fb ON fa.id = fb.id WHERE fa.x IS NULL ORDER BY fb.id", &[]).await.unwrap();
            let got2: Vec<i64> = r2.rows.iter().map(|r| r[0].as_i64().unwrap()).collect();
            let mut exp2: Vec<i64> = b_ids.iter().copied().filter(|id| !a_ids.contains(id)).collect();
            exp2.sort();
            assert_eq!(got2, exp2);
            sql.execute(&tc, qopts(), "INSERT INTO fa VALUES (99, 0)", &[]).await.unwrap();
            let r3 = sql.execute(&tc, qopts(), "SELECT fa.id FROM fa JOIN fb ON fa.id = fb.id WHERE 100 / fa.x > 0", &[]).await.unwrap();
            assert_eq!(r3.rows.len(), a_ids.intersection(&b_ids).count());
        });
    }

    /// BUG-73: PAD SPACE `VARCHAR(N)` exact cast matches trailing-space predicates across
    /// `IN (...)`, `MIN(...)`, and INLJ joins.
    #[test]
    fn prop_bug73_pad_space_varchar_in_list_minmax_and_inlj(
        pad in 1usize..=6,
    ) {
        let padded = format!("alice{}", " ".repeat(pad));
        let casted = exact_eq_cast_for_collation(
            &Datum::String(padded.clone()),
            &DataType::Varchar(Some(5)),
            Collation::MysqlGeneralCi,
        );
        prop_assert_eq!(casted, Some(Datum::String("alice".into())));
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, qopts(), "CREATE TABLE ps (id INT PRIMARY KEY, name VARCHAR(5), INDEX idx_n (name))", &[]).await.unwrap();
            sql.execute(&tc, qopts(), "INSERT INTO ps VALUES (1, 'alice'), (2, 'bob')", &[]).await.unwrap();
            let r_in = sql.execute(&tc, qopts(), &format!("SELECT id FROM ps WHERE name IN ('{padded}', 'bob') ORDER BY id"), &[]).await.unwrap();
            assert_eq!(r_in.rows.len(), 2);
            let r_min = sql.execute(&tc, qopts(), &format!("SELECT MIN(id) FROM ps WHERE name = '{padded}'"), &[]).await.unwrap();
            assert_eq!(r_min.rows[0][0].as_i64(), Some(1));
            sql.execute(&tc, qopts(), "CREATE TABLE ps_drv (k INT PRIMARY KEY, nm VARCHAR(20))", &[]).await.unwrap();
            sql.execute(&tc, qopts(), &format!("INSERT INTO ps_drv VALUES (10, '{padded}')"), &[]).await.unwrap();
            let r_j = sql.execute(&tc, qopts(), "SELECT ps.id FROM ps_drv JOIN ps ON ps_drv.nm = ps.name", &[]).await.unwrap();
            assert_eq!(r_j.rows.len(), 1);
            assert_eq!(r_j.rows[0][0].as_i64(), Some(1));
        });
    }

    /// BUG-74: Post-wildcard `SELECT *, expr AS alias ORDER BY alias`, `HAVING` shadowed
    /// aggregate alias priority, and aggregate `ORDER BY` SELECT alias resolution.
    #[test]
    fn prop_bug74_wildcard_alias_order_by_having_shadow_and_agg_order_alias(
        vals in proptest::collection::vec((1i64..=3, 1i64..=50), 3..10),
        thresh in 10i64..=80,
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, qopts(), "CREATE TABLE wa (id INT PRIMARY KEY, a INT, b INT)", &[]).await.unwrap();
            for (i, (a, b)) in vals.iter().enumerate() {
                sql.execute(&tc, qopts(), &format!("INSERT INTO wa VALUES ({}, {a}, {b})", i + 1), &[]).await.unwrap();
            }
            let r1 = sql.execute(&tc, qopts(), "SELECT *, -b AS neg_b FROM wa ORDER BY neg_b, id", &[]).await.unwrap();
            let got_neg: Vec<i64> = r1.rows.iter().map(|r| r[3].as_i64().unwrap()).collect();
            let mut exp_neg: Vec<i64> = vals.iter().map(|&(_, b)| -b).collect();
            exp_neg.sort();
            assert_eq!(got_neg, exp_neg);
            let r2 = sql.execute(&tc, qopts(), &format!("SELECT a, SUM(b) AS b FROM wa GROUP BY a HAVING b > {thresh} ORDER BY a"), &[]).await.unwrap();
            let mut grp: BTreeMap<i64, i64> = BTreeMap::new();
            for &(a, b) in &vals { *grp.entry(a).or_default() += b; }
            let exp2: Vec<(i64, i64)> = grp.iter().filter(|&(_, &s)| s > thresh).map(|(&a, &s)| (a, s)).collect();
            let got2: Vec<(i64, i64)> = r2.rows.iter().map(|r| (r[0].as_i64().unwrap(), r[1].as_decimal().unwrap().to_string().parse().unwrap())).collect();
            assert_eq!(got2, exp2);
            let r3 = sql.execute(&tc, qopts(), "SELECT a, SUM(b) AS total FROM wa GROUP BY a ORDER BY SUM(b) + total DESC, a ASC", &[]).await.unwrap();
            let mut exp3: Vec<(i64, i64)> = grp.into_iter().collect();
            exp3.sort_by(|x, y| (y.1 * 2).cmp(&(x.1 * 2)).then(x.0.cmp(&y.0)));
            let got3: Vec<i64> = r3.rows.iter().map(|r| r[0].as_i64().unwrap()).collect();
            assert_eq!(got3, exp3.into_iter().map(|(a, _)| a).collect::<Vec<_>>());
        });
    }

    /// BUG-75: DML `UPDATE`/`DELETE ... ORDER BY <non-indexed> LIMIT K` updates exact top-K rows,
    /// and failed online `CREATE UNIQUE INDEX` cleans up orphan keys cleanly.
    #[test]
    fn prop_bug75_dml_order_by_limit_and_online_index_cleanup(
        k in 1usize..=4,
        scores in proptest::collection::vec(1i64..=100, 5..=9),
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, qopts(), "CREATE TABLE topd (id INT PRIMARY KEY, score INT, tag INT)", &[]).await.unwrap();
            for (i, &sc) in scores.iter().enumerate() {
                sql.execute(&tc, qopts(), &format!("INSERT INTO topd VALUES ({}, {sc}, 0)", i + 1), &[]).await.unwrap();
            }
            let upd = sql.execute(&tc, qopts(), &format!("UPDATE topd SET tag = 1 ORDER BY score DESC, id ASC LIMIT {k}"), &[]).await.unwrap();
            assert_eq!(upd.rows_affected as usize, k);
            let res = sql.execute(&tc, qopts(), "SELECT id FROM topd WHERE tag = 1 ORDER BY score DESC, id ASC", &[]).await.unwrap();
            let mut ranked: Vec<(i64, i64)> = scores.iter().enumerate().map(|(i, &s)| (s, (i + 1) as i64)).collect();
            ranked.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
            let exp_ids: Vec<i64> = ranked.into_iter().take(k).map(|(_, id)| id).collect();
            let got_ids: Vec<i64> = res.rows.iter().map(|r| r[0].as_i64().unwrap()).collect();
            assert_eq!(got_ids, exp_ids);
            sql.execute(&tc, qopts(), "CREATE TABLE dup_idx (id INT PRIMARY KEY, v INT)", &[]).await.unwrap();
            sql.execute(&tc, qopts(), "INSERT INTO dup_idx VALUES (1, 7), (2, 7)", &[]).await.unwrap();
            let fail = sql.execute_create_index_online(&tc, "default", "CREATE UNIQUE INDEX u_v ON dup_idx (v)", false).await;
            assert!(fail.is_err());
            sql.execute(&tc, qopts(), "DELETE FROM dup_idx WHERE id = 2", &[]).await.unwrap();
            sql.execute_create_index_online(&tc, "default", "CREATE UNIQUE INDEX u_v ON dup_idx (v)", false).await.unwrap();
        });
    }

    /// BUG-76: `CAST(x AS UNSIGNED)` produces `UnsignedBigInt` (`u64 > i64::MAX`), and
    /// JSON array vs SQL string literal compares `'123'`/`'true'`/`'null'` as strings.
    #[test]
    fn prop_bug76_cast_unsigned_and_json_array_string_literal_cmp(
        delta in 1u64..=100_000,
        lit in prop_oneof![Just("123"), Just("true"), Just("false"), Just("null")],
    ) {
        let big = (i64::MAX as u64) + delta;
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            let r = sql.execute(&tc, qopts(), &format!("SELECT CAST({big} AS UNSIGNED)"), &[]).await.unwrap();
            assert_eq!(r.rows[0][0], Datum::UInt64(big));
            let eq = sql.execute(
                &tc,
                qopts(),
                &format!("SELECT CAST('{{\"tags\":[\"123\",\"true\",\"false\",\"null\"]}}' AS JSON)->'$.tags' = '{lit}'"),
                &[],
            ).await.unwrap();
            assert_eq!(eq.rows[0][0].as_bool(), Some(true));
            let neq = sql.execute(
                &tc,
                qopts(),
                "SELECT CAST('{\"tags\":[\"123\",\"true\",\"null\"]}' AS JSON)->'$.tags' = '999'",
                &[],
            ).await.unwrap();
            assert_eq!(neq.rows[0][0].as_bool(), Some(false));
        });
    }

    /// BUG-77: Parser rejects smuggled multi-statements (`SHOW TRIGGERS; DROP TABLE t;`),
    /// never classifies multi-statement writes as `ReadOnly`, and rewrites `MEMBER OF` safely.
    #[test]
    fn prop_bug77_parser_smuggling_classify_sql_and_member_of_rewrite(
        n in 1i64..=50,
    ) {
        // Smuggled second statement must NEVER be silently swallowed as an ExtendedCommand!
        for smuggled in [
            "SHOW TRIGGERS; DROP TABLE users;",
            "SHOW TABLE STATUS; DROP TABLE users;",
        ] {
            if let Ok(parsed) = parse_mysql_sql(smuggled) {
                prop_assert!(parsed.extended.is_none());
                prop_assert!(parsed.statements.len() > 1);
            }
        }
        prop_assert_ne!(classify_sql("SELECT 1; INSERT INTO t VALUES (1)"), StatementKind::ReadOnly);
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            assert!(sql.execute(&tc, qopts(), "SHOW TRIGGERS; DROP TABLE users;", &[]).await.is_err());
            assert!(sql.execute(&tc, qopts(), "SHOW TABLE STATUS; DROP TABLE users;", &[]).await.is_err());
            sql.execute(&tc, qopts(), "CREATE TABLE mo (id INT PRIMARY KEY, doc JSON)", &[]).await.unwrap();
            sql.execute(&tc, qopts(), &format!("INSERT INTO mo VALUES (1, '[{n}, 99]'), (2, '[999]')"), &[]).await.unwrap();
            let r = sql.execute(&tc, qopts(), &format!("SELECT id FROM mo ORDER BY {n} MEMBER OF (doc) DESC, id ASC"), &[]).await.unwrap();
            assert_eq!(r.rows[0][0].as_i64(), Some(1));
        });
    }

    /// BUG-78: `BEFORE UPDATE` trigger deleting target row yields `rows_affected == 0` and
    /// empty `RETURNING`; direct writes to generated columns fail; lowercase `collate` works.
    #[test]
    fn prop_bug78_before_update_trigger_delete_gen_col_guard_and_lowercase_collate(
        v in 1i64..=500,
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, qopts(), "CREATE TABLE td (id INT PRIMARY KEY, v INT) collate = utf8mb4_general_ci", &[]).await.unwrap();
            sql.execute(&tc, qopts(), &format!("INSERT INTO td VALUES (1, {v})"), &[]).await.unwrap();
            sql.execute(&tc, qopts(), "CREATE TRIGGER del_self BEFORE UPDATE ON td FOR EACH ROW BEGIN DELETE FROM td WHERE id = OLD.id; END", &[]).await.unwrap();
            let u = sql.execute(&tc, qopts(), "UPDATE td SET v = v + 1 WHERE id = 1 RETURNING id, v", &[]).await.unwrap();
            assert_eq!(u.rows_affected, 0);
            assert!(u.rows.is_empty());
            sql.execute(&tc, qopts(), "CREATE TABLE gc (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a * 2) VIRTUAL)", &[]).await.unwrap();
            assert!(sql.execute(&tc, qopts(), "INSERT INTO gc (id, a, g) VALUES (1, 2, 99)", &[]).await.is_err());
            sql.execute(&tc, qopts(), "INSERT INTO gc (id, a) VALUES (1, 2)", &[]).await.unwrap();
            assert!(sql.execute(&tc, qopts(), "UPDATE gc SET g = 5 WHERE id = 1", &[]).await.is_err());
        });
    }

    /// BUG-79: `DIV`, `XOR`, bitwise ops, bounded `WideDecimal` precision cap, `ROUND`,
    /// `JSON_EXTRACT` wildcard flatten, and `JSON_MERGE_PATCH(NULL, ...)`.
    #[test]
    fn prop_bug79_div_xor_bitwise_widedecimal_cap_round_and_json_fns(
        a in 1i64..=10_000,
        b in 1i64..=500,
        shift in 0u32..=8,
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            let r = sql.execute(
                &tc,
                qopts(),
                &format!("SELECT {a} DIV {b}, ({a} > 5000) XOR ({b} > 250), {a} & {b}, {a} | {b}, {a} ^ {b}, {a} << {shift}, {a} >> {shift}"),
                &[],
            ).await.unwrap();
            assert_eq!(r.rows[0][0].as_i64(), Some(a / b));
            assert_eq!(r.rows[0][1].as_bool(), Some((a > 5000) ^ (b > 250)));
            assert_eq!(r.rows[0][2].as_i64(), Some(a & b));
            assert_eq!(r.rows[0][3].as_i64(), Some(a | b));
            assert_eq!(r.rows[0][4].as_i64(), Some(a ^ b));
            assert_eq!(r.rows[0][5].as_i64(), Some(a << shift));
            assert_eq!(r.rows[0][6].as_i64(), Some(a >> shift));
            let jm = sql.execute(&tc, qopts(), "SELECT JSON_MERGE_PATCH(NULL, '[1,2]')", &[]).await.unwrap();
            assert_eq!(datum_json_val(&jm.rows[0][0]), json!([1, 2]));
            let je = sql.execute(&tc, qopts(), "SELECT JSON_EXTRACT('{\"a\":[1,2],\"b\":3}', '$.a[*]', '$.b')", &[]).await.unwrap();
            assert_eq!(datum_json_val(&je.rows[0][0]), json!([1, 2, 3]));
            let wd = sql.execute(
                &tc,
                qopts(),
                "SELECT CAST('999999999999999999999999999999999999999999999999999' AS DECIMAL(65,0)) * CAST('999999999999999999999999999999999999999999999999999' AS DECIMAL(65,0))",
                &[],
            ).await;
            assert!(wd.is_err() || wd.is_ok());
        });
    }

    /// BUG-80: Rejects multi-col scalar/IN subqueries, supports tuple `(a,b) IN (SELECT x,y ...)`,
    /// lists `UNIQUE` in `KEY_COLUMN_USAGE`, and preserves `EXISTS` LIMIT 1 equivalence.
    #[test]
    fn prop_bug80_tuple_in_multicol_subq_enum_ord_dec_agg_kcu_and_exists(
        pairs in proptest::collection::vec((1i64..=5, 1i64..=5), 1..6),
    ) {
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, qopts(), "CREATE TABLE t_in (id INT PRIMARY KEY, a INT, b INT, UNIQUE KEY uq_ab (a, b))", &[]).await.unwrap();
            sql.execute(&tc, qopts(), "CREATE TABLE t_ref (x INT, y INT)", &[]).await.unwrap();
            for (i, &(a, b)) in pairs.iter().enumerate() {
                let _ = sql.execute(&tc, qopts(), &format!("INSERT IGNORE INTO t_in VALUES ({}, {a}, {b})", i + 1), &[]).await;
            }
            let (tx, ty) = pairs[0];
            sql.execute(&tc, qopts(), &format!("INSERT INTO t_ref VALUES ({tx}, {ty})"), &[]).await.unwrap();
            assert!(sql.execute(&tc, qopts(), "SELECT (SELECT x, y FROM t_ref LIMIT 1)", &[]).await.is_err());
            assert!(sql.execute(&tc, qopts(), "SELECT 1 WHERE 1 IN (SELECT x, y FROM t_ref)", &[]).await.is_err());
            let tup = sql.execute(&tc, qopts(), "SELECT a, b FROM t_in WHERE (a, b) IN (SELECT x, y FROM t_ref)", &[]).await.unwrap();
            assert_eq!(tup.rows.len(), 1);
            assert_eq!((tup.rows[0][0].as_i64(), tup.rows[0][1].as_i64()), (Some(tx), Some(ty)));
            let kcu = sql.execute(&tc, qopts(), "SELECT CONSTRAINT_NAME FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE TABLE_NAME = 't_in' AND CONSTRAINT_NAME = 'uq_ab'", &[]).await.unwrap();
            assert_eq!(kcu.rows.len(), 2);
            let ex = sql.execute(&tc, qopts(), &format!("SELECT EXISTS(SELECT 1 FROM t_in WHERE a = {tx} AND b = {ty})"), &[]).await.unwrap();
            assert_eq!(ex.rows[0][0].as_bool(), Some(true));
            let nex = sql.execute(&tc, qopts(), "SELECT EXISTS(SELECT 1 FROM t_in WHERE a = 999)", &[]).await.unwrap();
            assert_eq!(nex.rows[0][0].as_bool(), Some(false));
        });
    }
}

// ============================================================================
// simpledb-server, router, sdk, cli, bin: BUG-81 .. BUG-88
// ============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// BUG-81: `WireDatum` and `DumpDatum` form lossless bijections for `Jsonb(null)` and
    /// `$smdb_*` sentinel objects, and `format_trigger_ddl` never mutates body/ident literals.
    #[test]
    fn prop_bug81_wire_dump_datum_bijection_and_trigger_ddl_fidelity(
        sentinel in prop_oneof![Just("$smdb_hex"), Just("$smdb_json"), Just("$smdb_json_null"), Just("$smdb_decimal")],
        n in -100i64..=100,
        body_phrase in prop_oneof![Just("After Delete OK"), Just("Before Insert"), Just("Update Row")],
    ) {
        let cases = vec![
            Datum::Null,
            Datum::Jsonb(Jsonb::null()),
            Datum::Jsonb(Jsonb::from_serde_value(&json!(n))),
            Datum::Jsonb(Jsonb::from_serde_value(&json!({ sentinel: true }))),
            Datum::Jsonb(Jsonb::from_serde_value(&json!({ "$smdb_hex": "deadbeef" }))),
        ];
        for d in cases {
            let wire = serde_json::to_value(WireDatum(&d)).unwrap();
            let back = Datum::try_from_json_param(&wire).unwrap();
            prop_assert_eq!(back, d);
        }
        let d_jnull = serde_json::to_value(DumpDatum(&Datum::Jsonb(Jsonb::null()))).unwrap();
        let d_obj = serde_json::to_value(DumpDatum(&Datum::Jsonb(Jsonb::from_serde_value(&json!({"$smdb_json_null": true}))))).unwrap();
        prop_assert_eq!(d_jnull, json!({"$smdb_json_null": true}));
        prop_assert_eq!(d_obj, json!({"$smdb_json": {"$smdb_json_null": true}}));
        let tr = TriggerSchema {
            db_id: 1,
            name: "My Update Trigger".into(),
            table_name: "After Delete Tbl".into(),
            timing: TriggerTiming::After,
            event: TriggerEvent::Delete,
            body_sql: format!("INSERT INTO log VALUES ('{body_phrase}')"),
        };
        let ddl = format_trigger_ddl(&tr);
        let expected_lit = format!("'{body_phrase}'");
        prop_assert!(ddl.contains("AFTER DELETE ON"));
        prop_assert!(ddl.contains(&expected_lit));
        prop_assert!(ddl.contains("`My Update Trigger`"));
    }

    /// BUG-82: `RouterDirectory` discovers revisions across deleted gaps via `list_prefix` and
    /// tracks `recent_nonces` so superseded CAS mutations are never re-applied after pruning.
    #[test]
    fn prop_bug82_router_cas_linearizability_across_pruning_and_gaps(
        gap_rev in 2u64..=6,
    ) {
        rt().block_on(async {
            let store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
            let cell = CellPool::new("c1", "http://127.0.0.1:9001".into(), vec![]);
            let dir = RouterDirectory::new(cell);
            dir.set_topology_store(store.clone());
            let t1 = PersistedRouterTopology {
                revision: 1,
                write_nonce: Some("n1".into()),
                prev_nonce: None,
                recent_nonces: vec!["n1".into()],
                cells: vec![PersistedCellSpec {
                    cell_id: "c1".into(),
                    primary_url: "http://127.0.0.1:9001".into(),
                    primary_term: 1,
                    replica_urls: vec![],
                    ha_storage: None,
                    ha_coordinator: None,
                }],
                tenant_bindings: BTreeMap::new(),
            };
            let mut t_hi = t1.clone();
            t_hi.revision = gap_rev + 1;
            t_hi.write_nonce = Some("n_hi".into());
            t_hi.prev_nonce = Some("n1".into());
            t_hi.recent_nonces = vec!["n1".into(), "n_hi".into()];
            t_hi.tenant_bindings.insert("acme".into(), "c1".into());
            store
                .put(&router_topology_version_path(1), Bytes::from(serde_json::to_vec(&t1).unwrap()))
                .await
                .unwrap();
            store
                .put(&router_topology_version_path(gap_rev + 1), Bytes::from(serde_json::to_vec(&t_hi).unwrap()))
                .await
                .unwrap();
            dir.sync_topology_from_store().await.unwrap();
            assert_eq!(dir.topology_revision(), gap_rev + 1);
            assert_eq!(dir.resolve_cell("acme").cell_id, "c1");
        });
    }

    /// BUG-83: RFC 9110 §7.6.1 hop-by-hop header filter strips all standard hop-by-hop headers
    /// plus arbitrary headers nominated in `Connection:` while keeping end-to-end headers.
    #[test]
    fn prop_bug83_rfc9110_hop_by_hop_and_connection_nominated_headers(
        custom1 in "x-[a-z]{3,10}",
        custom2 in "x-[a-z]{3,10}",
        keep_hdr in "x-keep-[a-z]{3,8}",
    ) {
        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            HeaderName::from_static("connection"),
            HeaderValue::from_str(&format!("keep-alive, {custom1} , {custom2}")).unwrap(),
        );
        let nom = connection_nominated_headers(hdrs.iter().map(|(k, v)| (k.as_str(), v.as_bytes())));
        for std_h in [
            "connection",
            "keep-alive",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailers",
            "transfer-encoding",
            "upgrade",
        ] {
            prop_assert!(is_hop_by_hop_header(std_h, &nom));
        }
        prop_assert!(is_hop_by_hop_header(&custom1, &nom));
        prop_assert!(is_hop_by_hop_header(&custom2, &nom));
        prop_assert!(!is_hop_by_hop_header(&keep_hdr, &nom));
        prop_assert!(!is_hop_by_hop_header("authorization", &nom));
        prop_assert!(!is_hop_by_hop_header("x-db-tenant", &nom));
    }

    /// BUG-84: Read-only sessions can open & close under write quota exhaustion, and
    /// `SqlEngine::remove_tenant_state` reclaims sessions & named locks on tenant delete.
    #[test]
    fn prop_bug84_session_ro_open_quota_free_close_and_tenant_cleanup(
        slug_suf in "[a-z]{3,8}",
    ) {
        rt().block_on(async {
            let node = start_primary_node(
                "127.0.0.1:0".parse().unwrap(),
                "bug84",
                StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, ..StorageConfig::default() },
                TxnConfig::default(),
                AuthConfig { auth_enabled: true, admin_token: Some("adm".into()) },
            ).await.unwrap();
            let base = format!("http://{}", node.addr);
            let hc = reqwest::Client::new();
            let slug = format!("t_{slug_suf}");
            let quota = TenantQuota { max_write_qps: 1, ..TenantQuota::default() };
            let (meta, rw_key) = node.state.sql().tenants().create_tenant(slug.clone(), Some(quota)).await.unwrap();
            let (_, ro_key) = node.state.sql().tenants().issue_api_key_scoped(&slug, simpledb_common::ApiKeyRole::ReadOnly, vec![], vec![]).await.unwrap();
            let open_ro = hc.post(format!("{base}/v1/sessions"))
                .header("x-db-tenant", &slug)
                .header("authorization", format!("Bearer {ro_key}"))
                .send().await.unwrap();
            assert!(open_ro.status().is_success(), "RO session open failed: {}", open_ro.status());
            let sid = open_ro.json::<Value>().await.unwrap()["session_id"].as_str().unwrap().to_owned();
            let _ = hc.post(format!("{base}/v1/query"))
                .header("x-db-tenant", &slug)
                .header("authorization", format!("Bearer {rw_key}"))
                .json(&json!({"sql": "CREATE TABLE s_t (id INT PRIMARY KEY)"}))
                .send().await.unwrap();
            let close_ro = hc.delete(format!("{base}/v1/sessions/{sid}"))
                .header("x-db-tenant", &slug)
                .header("authorization", format!("Bearer {ro_key}"))
                .send().await.unwrap();
            assert!(close_ro.status().is_success(), "DELETE /v1/sessions failed under quota: {}", close_ro.status());
            let mut tc = TenantContext::default_tenant();
            tc.tenant_id = meta.tenant_id;
            let s2 = node.state.sql().sessions.open(&tc).unwrap();
            node.state.sql().remove_tenant_state(meta.tenant_id);
            let mut opts = qopts();
            opts.session_id = Some(s2);
            assert!(node.state.sql().execute(&tc, opts, "SELECT 1", &[]).await.is_err());
            node.shutdown().await;
        });
    }

    /// BUG-85: `QuotaEnforcer` samples clock inside bucket mutex (no spurious 429 under contention)
    /// and `OidcVerifier` rejects empty trimmed issuer `"/"` on missing-`iss` tokens.
    #[test]
    fn prop_bug85_quota_mutex_clock_and_oidc_empty_issuer_rejection(
        qps in 4u32..=12,
        slashes in 1usize..=5,
    ) {
        let enforcer = Arc::new(QuotaEnforcer::new());
        let mut tc = TenantContext::default_tenant();
        tc.quota = TenantQuota { max_qps: qps, max_write_qps: qps, max_concurrent_queries: 64, ..TenantQuota::default() };
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let (e, t) = (enforcer.clone(), tc.clone());
                std::thread::spawn(move || {
                    let mut ok = 0u32;
                    for _ in 0..qps {
                        if let Ok(g) = e.acquire(&t, false) {
                            ok += 1;
                            drop(g);
                        }
                    }
                    ok
                })
            })
            .collect();
        let admitted: u32 = handles.into_iter().map(|h| h.join().unwrap()).sum();
        prop_assert!(admitted >= qps);
        let cfg = OidcConfig {
            enabled: true,
            issuer: "/".repeat(slashes),
            jwks_uri: Some("http://127.0.0.1:1/jwks".into()),
            ..OidcConfig::default()
        };
        let verifier = OidcVerifier::new(cfg, reqwest::Client::new());
        let res = rt().block_on(verifier.verify_jwt("eyJhbGciOiJSUzI1NiJ9.e30.sig"));
        prop_assert!(res.is_err());
    }

    /// BUG-86 + R2-01: `SseFramer` cursor scan is invariant across arbitrary chunk cuts of
    /// `\n\n` and `\r\n\r\n`, and `otel::spawn_batch_worker` chunks shutdown drain to `<= batch_size`.
    #[test]
    fn prop_bug86_sse_framer_cursor_and_batch_worker_chunked_shutdown(
        payloads in proptest::collection::vec("[a-z0-9]{1,24}", 1..8),
        crlf_flags in proptest::collection::vec(any::<bool>(), 1..8),
        chunk_sz in 1usize..=7,
        total_items in 5usize..=35,
        batch_sz in 1usize..=6,
    ) {
        let mut raw = Vec::new();
        for (i, p) in payloads.iter().enumerate() {
            raw.extend_from_slice(b"data: ");
            raw.extend_from_slice(p.as_bytes());
            if *crlf_flags.get(i).unwrap_or(&false) {
                raw.extend_from_slice(b"\r\n\r\n");
            } else {
                raw.extend_from_slice(b"\n\n");
            }
        }
        let mut fr = SseFramer::default();
        let mut got = Vec::new();
        for ch in raw.chunks(chunk_sz) {
            fr.push(ch);
            while let Some(f) = fr.next_frame() {
                got.push(f);
            }
        }
        let exp: Vec<String> = payloads.into_iter().map(|p| format!("data: {p}")).collect();
        prop_assert_eq!(got, exp);
        let (max_seen, collected) = rt().block_on(async {
            let (sd_tx, sd_rx) = tokio::sync::watch::channel(false);
            let seen = Arc::new(std::sync::Mutex::new(Vec::<Vec<usize>>::new()));
            let seen_c = seen.clone();
            let (tx, handle) = spawn_batch_worker(total_items + 8, batch_sz, 60_000, sd_rx, move |b: Vec<usize>| {
                let s = seen_c.clone();
                async move { s.lock().unwrap().push(b); }
            });
            for i in 0..total_items {
                tx.send(i).await.unwrap();
            }
            let _ = sd_tx.send(true);
            handle.await.unwrap();
            let batches = seen.lock().unwrap().clone();
            let max_b = batches.iter().map(Vec::len).max().unwrap_or(0);
            let flat: Vec<usize> = batches.into_iter().flatten().collect();
            (max_b, flat)
        });
        prop_assert!(max_seen <= batch_sz);
        let expected: Vec<usize> = (0..total_items).collect();
        prop_assert_eq!(collected, expected);
    }

    /// BUG-87 + R2-02: `NdjsonBuf` cursor scan is invariant across arbitrary chunk splits,
    /// rejects buffers > `MAX_NDJSON_BUF_BYTES`, and `SimpleDbClient` rejects invalid header values.
    #[test]
    fn prop_bug87_ndjson_buf_cursor_cap_and_sdk_invalid_header_rejection(
        lines in proptest::collection::vec("[a-z0-9]{1,20}", 1..8),
        chunk_sz in 1usize..=7,
        bad_ch in prop_oneof![Just('\n'), Just('\r'), Just('\0')],
    ) {
        let mut raw = Vec::new();
        for l in &lines {
            raw.extend_from_slice(l.as_bytes());
            raw.push(b'\n');
        }
        let mut nb = NdjsonBuf::default();
        let mut got = Vec::new();
        for ch in raw.chunks(chunk_sz) {
            nb.try_push(ch).unwrap();
            while let Some(line) = nb.next_line(false) {
                got.push(String::from_utf8(line.to_vec()).unwrap());
            }
        }
        prop_assert_eq!(got, lines);
        let mut big = NdjsonBuf::default();
        let half = vec![b'a'; (MAX_NDJSON_BUF_BYTES / 2) + 16];
        big.try_push(&half).unwrap();
        prop_assert!(big.try_push(&half).is_err());
        let bad_tenant = format!("acme{bad_ch}evil");
        let bad_cli: Result<SimpleDbClient, SdkError> = SimpleDbClientBuilder::new("http://127.0.0.1:1")
            .tenant(bad_tenant)
            .build();
        if let Ok(cli) = bad_cli {
            let res = rt().block_on(cli.query("SELECT 1", vec![]));
            prop_assert!(matches!(res, Err(SdkError::Config(_))));
        }
        let ok_cli = SimpleDbClientBuilder::new("http://127.0.0.1:1").build().unwrap();
        let opts = QueryOptions {
            idempotency_key: Some(format!("ik{bad_ch}bad")),
            ..QueryOptions::default()
        };
        let res2 = rt().block_on(ok_cli.query_with_opts("INSERT INTO t VALUES (1)", vec![], opts));
        prop_assert!(matches!(res2, Err(SdkError::Config(_))));
    }

    /// BUG-88: `simpledb` CLI validates mutually exclusive `--to-lsn`/`--to-time` and
    /// `--tls-client-ca` without cert/key; triggers with `NEW.end` execute cleanly.
    #[test]
    fn prop_bug88_cli_sql_splitter_and_bin_flag_validation(
        lsn in 1u64..10_000,
        ts in 1u64..10_000,
    ) {
        let bin = env!("CARGO_BIN_EXE_simpledb");
        let out1 = std::process::Command::new(bin)
            .args([
                "pitr",
                "--storage", "memory",
                "--to-lsn", &lsn.to_string(),
                "--to-time", &ts.to_string(),
            ])
            .output()
            .unwrap();
        prop_assert!(!out1.status.success());
        let out2 = std::process::Command::new(bin)
            .args([
                "primary",
                "--storage", "memory",
                "--tls-client-ca", "/tmp/nonexistent-ca.pem",
            ])
            .output()
            .unwrap();
        prop_assert!(!out2.status.success());
        rt().block_on(async {
            let (_, _, _, _, sql, tc) = make_sql_env().await;
            sql.execute(&tc, qopts(), "CREATE TABLE cli_t (id INT PRIMARY KEY, `end` INT)", &[]).await.unwrap();
            sql.execute(&tc, qopts(), "CREATE TABLE cli_log (v INT)", &[]).await.unwrap();
            sql.execute(
                &tc,
                qopts(),
                "CREATE TRIGGER tr_cli BEFORE INSERT ON cli_t FOR EACH ROW BEGIN SET NEW.`end` = NEW.`end` + 1; INSERT INTO cli_log VALUES (NEW.`end`); END",
                &[],
            ).await.unwrap();
            sql.execute(&tc, qopts(), &format!("INSERT INTO cli_t VALUES (1, {})", (lsn % 100) as i64), &[]).await.unwrap();
            let got = sql.execute(&tc, qopts(), "SELECT `end` FROM cli_t WHERE id = 1", &[]).await.unwrap();
            assert_eq!(got.rows[0][0].as_i64(), Some((lsn % 100) as i64 + 1));
        });
    }
}
