//! Honest, reproducible HEAD-vs-optimized release benchmark suite.
//! Run before and after optimizations with:
//! `cargo test --release -p simpledb-bin --test bench_head_vs_opt -- --ignored --nocapture`

use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::codec::{encode_row_key, prefix_end};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{Datum, Durability, IsolationLevel, TenantContext};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::memtable::{EntryValue, MemTable};
use simpledb_storage::{PrimaryStorage, StorageEngine, TenantScopedStorage};
use simpledb_txn::{LockManager, LockMode, TxnManager};
use uuid::Uuid;

fn qopts() -> QueryRequestOpts {
    QueryRequestOpts {
        durability: Durability::Async,
        ..QueryRequestOpts::default()
    }
}

async fn new_sql_env() -> (
    Arc<PrimaryStorage>,
    Arc<TxnManager>,
    Arc<CatalogManager>,
    Arc<SqlEngine>,
    TenantContext,
) {
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        memtable_size_bytes: 128 << 20,
        ..StorageConfig::default()
    };
    let storage = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let catalog = CatalogManager::new(storage.clone());
    let txn_mgr = TxnManager::new("bench", TxnConfig::default(), storage.clone());
    let sql = SqlEngine::new(
        storage.clone(),
        txn_mgr.clone(),
        catalog.clone(),
        tenants,
        cfg.blob_inline_threshold_bytes,
        500,
    );
    (
        storage,
        txn_mgr,
        catalog,
        sql,
        TenantContext::default_tenant(),
    )
}

#[tokio::test]
#[ignore = "Release benchmark: run via cargo test --release -p simpledb-bin --test bench_head_vs_opt -- --ignored --nocapture"]
async fn bench_head_vs_opt_suite() {
    println!("\n=== SimpleDB Release Workload Benchmark Suite ===");
    println!("{:<50} | {:>14}", "Workload", "Latency (us)");
    println!("{}", "-".repeat(67));

    let (storage, txn_mgr, catalog, sql, tc) = new_sql_env().await;

    // 1. Sliding window COUNT(DISTINCT grp) OVER (ORDER BY id) on 6,000 rows
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE wtab (id BIGINT PRIMARY KEY, grp BIGINT)",
            &[],
        )
        .await
        .unwrap();
        for c in 0..12i64 {
            let vals: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {})", id % 200)
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO wtab VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let iters = 3usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT COUNT(DISTINCT grp) OVER (ORDER BY id) FROM wtab",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows.len(), 6_000);
            assert_eq!(r.rows[5_999][0], Datum::Int64(200));
            black_box(r);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<50} | {:>11.2} us",
            "01. Window COUNT(DISTINCT) OVER (6k rows)", us
        );
    }

    // 2. Expression equi-join (ja.k + 0 = jb.k) on 3,000 x 3,000 rows
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE ja (id BIGINT PRIMARY KEY, k BIGINT)",
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE jb (id BIGINT PRIMARY KEY, k BIGINT, v BIGINT)",
            &[],
        )
        .await
        .unwrap();
        for c in 0..6i64 {
            let va: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {id})")
                })
                .collect();
            let vb: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {id}, {})", id * 2)
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO ja VALUES {}", va.join(",")),
                &[],
            )
            .await
            .unwrap();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO jb VALUES {}", vb.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let iters = 3usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT COUNT(*) FROM ja JOIN jb ON ja.k + 0 = jb.k",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows[0][0], Datum::Int64(3_000));
            black_box(r);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<50} | {:>11.2} us",
            "02. Expression Equi-Join (3k x 3k rows)", us
        );
    }

    // 3. DELETE ... WHERE v >= 0 ORDER BY id LIMIT 5 on 25,000 rows
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE dtab (id BIGINT PRIMARY KEY, v BIGINT)",
            &[],
        )
        .await
        .unwrap();
        for c in 0..50i64 {
            let vals: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {id})")
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO dtab VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let iters = 5usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    "DELETE FROM dtab WHERE v >= 0 ORDER BY id LIMIT 5",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows_affected, 5);
            black_box(r);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<50} | {:>11.2} us",
            "03. DELETE ORDER BY id LIMIT 5 (25k rows)", us
        );
    }

    // 4. Correlated scalar lookup subquery on 1,500 x 1,500 rows
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE sa (id BIGINT PRIMARY KEY, b_id BIGINT)",
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE sb (id BIGINT PRIMARY KEY, val BIGINT)",
            &[],
        )
        .await
        .unwrap();
        for c in 0..3i64 {
            let va: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {id})")
                })
                .collect();
            let vb: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {})", id * 10)
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO sa VALUES {}", va.join(",")),
                &[],
            )
            .await
            .unwrap();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO sb VALUES {}", vb.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let iters = 2usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT a.id, (SELECT b.val FROM sb b WHERE b.id = a.b_id) FROM sa a",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows.len(), 1_500);
            assert_eq!(r.rows[0][1], Datum::Int64(10));
            black_box(r);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<50} | {:>11.2} us",
            "04. Correlated Scalar Lookup (1.5k x 1.5k)", us
        );
    }

    // Seed 40,000 rows in composite-indexed table `orders`
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, grp BIGINT, b BIGINT, INDEX idx_gb (grp, b))",
        &[],
    )
    .await
    .unwrap();
    for c in 0..80i64 {
        let vals: Vec<String> = (1..=500)
            .map(|j| {
                let id = c * 500 + j;
                format!("({id}, 1, {id})")
            })
            .collect();
        sql.execute(
            &tc,
            qopts(),
            &format!("INSERT INTO orders VALUES {}", vals.join(",")),
            &[],
        )
        .await
        .unwrap();
    }

    // 5. Filtered index MAX(b) WHERE grp = 1 on 40,000 rows
    {
        let iters = 10usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(&tc, qopts(), "SELECT MAX(b) FROM orders WHERE grp = 1", &[])
                .await
                .unwrap();
            assert_eq!(r.rows[0][0], Datum::Int64(40_000));
            black_box(r);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<50} | {:>11.2} us",
            "05. Filtered Index MAX(b) WHERE grp=1 (40k)", us
        );
    }

    // 6. Bulk DELETE on FK parent (800 rows) with unindexed child table (10,000 rows)
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE fk_p (id BIGINT PRIMARY KEY)",
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE fk_c (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES fk_p(id))",
            &[],
        )
        .await
        .unwrap();
        for c in 0..4i64 {
            let vp: Vec<String> = (1..=500).map(|j| format!("({})", c * 500 + j)).collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO fk_p VALUES {}", vp.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        for c in 0..20i64 {
            let vc: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {})", 1001 + (id % 1000))
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO fk_c VALUES {}", vc.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let t0 = Instant::now();
        let r = sql
            .execute(&tc, qopts(), "DELETE FROM fk_p WHERE id <= 800", &[])
            .await
            .unwrap();
        let us = t0.elapsed().as_secs_f64() * 1e6;
        assert_eq!(r.rows_affected, 800);
        println!(
            "{:<50} | {:>11.2} us",
            "06. Bulk FK Parent DELETE (800p x 10k unidx c)", us
        );
    }

    // 7. OR PK disjunction + Join LIMIT 5 on 40,000 rows
    {
        let iters = 10usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT id FROM orders WHERE id = 10 OR id = 39990",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows.len(), 2);
            black_box(r);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<50} | {:>11.2} us",
            "07a. OR PK Disjunction (40k rows)", us
        );

        let t1 = Instant::now();
        for _ in 0..3 {
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT a.id, b.id FROM orders a JOIN orders b ON a.id = b.id LIMIT 5",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows.len(), 5);
            black_box(r);
        }
        let us2 = t1.elapsed().as_secs_f64() * 1e6 / 3.0;
        println!(
            "{:<50} | {:>11.2} us",
            "07b. Join LIMIT 5 (40k x 40k rows)", us2
        );
    }

    // 8. Case-insensitive LOCATE with distinct needles on 8,000 rows
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE ltab (id BIGINT PRIMARY KEY, ndl VARCHAR(32), txt VARCHAR(64))",
            &[],
        )
        .await
        .unwrap();
        for c in 0..16i64 {
            let vals: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, 'KEY_{id}', 'prefix_key_{id}_suffix')")
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO ltab VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let iters = 3usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT COUNT(*) FROM ltab WHERE LOCATE(ndl, txt) > 0",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows[0][0], Datum::Int64(8_000));
            black_box(r);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<50} | {:>11.2} us",
            "08. CI LOCATE distinct needles (8k rows)", us
        );
    }

    // 9. Txn scan_at_budgeted paginating 12,000 staged writes (page=100)
    {
        let (tok, _) = txn_mgr
            .begin(&tc, IsolationLevel::RepeatableRead, false)
            .unwrap();
        let mut guard = txn_mgr.lock_tx(tc.tenant_id, tok.tx_id).await.unwrap();
        let sc = TenantScopedStorage::new(storage.clone(), tc.tenant_id);
        let lm = txn_mgr.lock_manager();
        for i in 1..=12_000i64 {
            let k = encode_row_key(tc.tenant_id, 9999, &[Datum::Int64(i)]);
            guard
                .put_metadata_unchecked(lm, k, Bytes::from_static(b"payload_value_bytes"))
                .await
                .unwrap();
        }
        let start = encode_row_key(tc.tenant_id, 9999, &[Datum::Int64(0)]);
        let end = encode_row_key(tc.tenant_id, 9999, &[Datum::Int64(20_000)]);
        let ts = guard.read_ts;
        let t0 = Instant::now();
        let mut cur = start;
        let mut total = 0usize;
        loop {
            let page = guard
                .scan_at_budgeted(&sc, &cur, &end, ts, 100, 1 << 20)
                .await
                .unwrap();
            total += page.entries.len();
            if !page.has_more {
                break;
            }
            let mut next = page.entries.last().unwrap().0.to_vec();
            next.push(0);
            cur = Bytes::from(next);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6;
        assert_eq!(total, 12_000);
        drop(guard);
        let _ = txn_mgr.rollback(tc.tenant_id, tok.tx_id).await;
        println!(
            "{:<50} | {:>11.2} us",
            "09. Txn scan_at_budgeted (12k staged, p=100)", us
        );
    }

    // 10. Catalog list_inbound_fks inside write tx (1 staged row, 40 tables in DB)
    {
        for i in 0..40 {
            sql.execute(
                &tc,
                qopts(),
                &format!("CREATE TABLE cat_t{i} (id BIGINT PRIMARY KEY, v BIGINT)"),
                &[],
            )
            .await
            .unwrap();
        }
        let (tok, _) = txn_mgr
            .begin(&tc, IsolationLevel::RepeatableRead, false)
            .unwrap();
        let mut guard = txn_mgr.lock_tx(tc.tenant_id, tok.tx_id).await.unwrap();
        let k = encode_row_key(tc.tenant_id, 8888, &[Datum::Int64(1)]);
        guard
            .put_metadata_unchecked(txn_mgr.lock_manager(), k, Bytes::from_static(b"v"))
            .await
            .unwrap();
        let iters = 200usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let fks = catalog
                .list_inbound_fks(tc.tenant_id, "default", "cat_t0", Some(&*guard))
                .await
                .unwrap();
            black_box(fks);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        drop(guard);
        let _ = txn_mgr.rollback(tc.tenant_id, tok.tx_id).await;
        println!(
            "{:<50} | {:>11.2} us",
            "10. Catalog list_inbound_fks in write tx (40t)", us
        );
    }

    // 11. MemTable count_visible_sorted_slices sparse K=16 over 100,000 keys
    {
        let mt = MemTable::new();
        for i in 0..100_000i64 {
            let k = encode_row_key(1, 500, &[Datum::Int64(i)]);
            mt.insert(&k, 1, EntryValue::Put(Bytes::from_static(b"x")), 1);
        }
        let probe_keys: Vec<Bytes> = (0..16i64)
            .map(|i| encode_row_key(1, 500, &[Datum::Int64(i * 6_000)]))
            .collect();
        let refs: Vec<&[u8]> = probe_keys.iter().map(Bytes::as_ref).collect();
        let iters = 200usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let c = mt.count_visible_sorted_slices(black_box(&refs), 1, |_, _| false);
            assert_eq!(c, 16);
            black_box(c);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<50} | {:>11.2} us",
            "11. MemTable sparse sorted count (16 in 100k)", us
        );
    }

    // 12. LockManager hot-row wait graph (250 concurrent waiters + cascade release)
    {
        let lm = Arc::new(LockManager::new());
        let key = encode_row_key(1, 777, &[Datum::Int64(1)]);
        let _ = prefix_end(&key);
        let t0 = Instant::now();
        let t1 = Uuid::from_u128(1);
        lm.lock(t1, key.clone(), LockMode::Exclusive, Duration::from_secs(5))
            .await
            .unwrap();
        let mut handles = Vec::with_capacity(250);
        for tx_n in 2..=251u128 {
            let lm2 = lm.clone();
            let k2 = key.clone();
            let tx_id = Uuid::from_u128(tx_n);
            handles.push(tokio::spawn(async move {
                lm2.lock(
                    tx_id,
                    k2.clone(),
                    LockMode::Exclusive,
                    Duration::from_secs(10),
                )
                .await
                .unwrap();
                lm2.release_all(tx_id, &[k2]);
            }));
        }
        // Let all waiters enqueue
        tokio::time::sleep(Duration::from_millis(5)).await;
        lm.release_all(t1, &[key]);
        for h in handles {
            h.await.unwrap();
        }
        let us = t0.elapsed().as_secs_f64() * 1e6;
        println!(
            "{:<50} | {:>11.2} us",
            "12. LockManager hot-row cascade (250 waiters)", us
        );
    }

    // 13. JsonbRef::contains on 3,000-elem array with 1 object + 500 scalars
    {
        let mut arr: Vec<serde_json::Value> = (0..3_000).map(|i| serde_json::json!(i)).collect();
        arr.push(serde_json::json!({"tag": "hit"}));
        let target = Jsonb::from_serde_value(&serde_json::Value::Array(arr));
        let mut cand_arr: Vec<serde_json::Value> =
            (0..500).map(|i| serde_json::json!(i * 5)).collect();
        cand_arr.push(serde_json::json!({"tag": "hit"}));
        let cand = Jsonb::from_serde_value(&serde_json::Value::Array(cand_arr));
        let iters = 5usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            assert!(target.as_ref().contains(black_box(&cand.as_ref())));
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<50} | {:>11.2} us",
            "13. JsonbRef::contains (3k x 500 w/ obj)", us
        );
    }

    // 14. Default-config post-flush point read on LocalFs (cache warming off vs on)
    {
        let dir = std::env::temp_dir().join(format!("smdb_bench_sst_{}", Uuid::new_v4()));
        let scfg = StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: dir.to_string_lossy().into(),
            },
            group_commit_interval_ms: 1,
            ..StorageConfig::default()
        };
        let ps = PrimaryStorage::open(scfg).await.unwrap();
        let mut ops = Vec::with_capacity(500);
        for i in 1..=500i64 {
            ops.push(simpledb_storage::WriteOp::Put {
                key: encode_row_key(1, 1, &[Datum::Int64(i)]),
                value: Bytes::from(vec![b'v'; 256]),
            });
        }
        ps.commit_batch(1, ops, Durability::Sync).await.unwrap();
        ps.flush_memtable().await.unwrap();
        let target_k = encode_row_key(1, 1, &[Datum::Int64(250)]);
        let vis = ps.visible_lsn();
        let t0 = Instant::now();
        let got = ps.get_raw(black_box(&target_k), vis).await.unwrap();
        let us = t0.elapsed().as_secs_f64() * 1e6;
        assert!(got.is_some());
        let _ = ps.graceful_shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
        println!(
            "{:<50} | {:>11.2} us",
            "14. Post-flush 1st SST read (default cfg)", us
        );
    }

    println!("{}\n", "-".repeat(67));
}
