//! Honest, reproducible Round 2 Before-vs-After release benchmark suite.
//! Measures 12 NEW bottlenecks discovered in Round 2 (all distinct from `bench_head_vs_opt`).
//! Run with:
//! `cargo test --release -p simpledb-bin --test bench_round2 -- --ignored --nocapture`

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use serde_json::{Map, Value, json};
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::codec::encode_row_key;
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{Datum, Durability, TenantContext};
use simpledb_sdk::NdjsonBuf;
use simpledb_server::sse::SseFramer;
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::PrimaryStorage;
use simpledb_storage::memtable::{EntryValue, MemTable};
use simpledb_txn::TxnManager;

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
    Arc<TenantRegistry>,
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
    let txn_mgr = TxnManager::new("bench-r2", TxnConfig::default(), storage.clone());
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

#[tokio::test]
#[ignore = "Release benchmark: run via cargo test --release -p simpledb-bin --test bench_round2 -- --ignored --nocapture"]
async fn bench_round2_suite() {
    println!("\n=== SimpleDB Round 2 Release Workload Benchmark Suite ===");
    println!("{:<52} | {:>14}", "Workload", "Latency (us)");
    println!("{}", "-".repeat(69));

    let (_storage, _txn_mgr, catalog, _tenants, sql, tc) = new_sql_env().await;

    // R2-01: SseFramer chunked 2 MiB frame arriving in 1 KiB chunks (O(N^2) rescanning)
    {
        let mut raw = Vec::with_capacity((2 << 20) + 16);
        raw.extend_from_slice(b"data: ");
        raw.resize((2 << 20) + 6, b'x');
        raw.extend_from_slice(b"\n\n");
        let iters = 3u32;
        let t0 = Instant::now();
        for _ in 0..iters {
            let mut fr = SseFramer::default();
            let mut got = 0usize;
            for ch in raw.chunks(1024) {
                fr.push(ch);
                while let Some(f) = fr.next_frame() {
                    got += black_box(f.len());
                }
            }
            assert_eq!(got, (2 << 20) + 6);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<52} | {:>11.2} us",
            "R2-01. SseFramer 2 MiB frame (1 KiB chunks)", us
        );
    }

    // R2-02: NdjsonBuf chunked 2 MiB line arriving in 1 KiB chunks (O(N^2) rescanning)
    {
        let mut raw = Vec::with_capacity((2 << 20) + 16);
        raw.extend_from_slice(b"{\"v\":\"");
        raw.resize((2 << 20) + 6, b'a');
        raw.extend_from_slice(b"\"}\n");
        let iters = 3u32;
        let t0 = Instant::now();
        for _ in 0..iters {
            let mut nb = NdjsonBuf::default();
            let mut got = 0usize;
            for ch in raw.chunks(1024) {
                nb.push(ch);
                while let Some(line) = nb.next_line(false) {
                    got += black_box(line.len());
                }
            }
            assert_eq!(got, (2 << 20) + 8);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<52} | {:>11.2} us",
            "R2-02. NdjsonBuf 2 MiB row (1 KiB chunks)", us
        );
    }

    // R2-03: UPDATE half-matching 12k rows (unlock_provisional O(N^2) lock_log.retain)
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE upd_half (id BIGINT PRIMARY KEY, v BIGINT)",
            &[],
        )
        .await
        .unwrap();
        for c in 0..24i64 {
            let vals: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {id})")
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO upd_half VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let t0 = Instant::now();
        let r = sql
            .execute(
                &tc,
                qopts(),
                "UPDATE upd_half SET v = v + 1 WHERE v % 2 = 0",
                &[],
            )
            .await
            .unwrap();
        let us = t0.elapsed().as_secs_f64() * 1e6;
        assert_eq!(r.rows_affected, 6000);
        println!(
            "{:<52} | {:>11.2} us",
            "R2-03. UPDATE half-match 12k (unlock_provisional)", us
        );
    }

    // R2-04: Catalog JSON path allocation (600 distinct paths, O(P^2) HashMap clone)
    {
        let paths: Vec<String> = (0..600).map(|i| format!("$.field_{i:04}.sub")).collect();
        let t0 = Instant::now();
        for p in &paths {
            let pid = catalog
                .get_or_alloc_path_ids_batch(1, 9001, 1, &[p.as_str()])
                .await
                .unwrap();
            black_box(pid);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6;
        println!(
            "{:<52} | {:>11.2} us",
            "R2-04. Catalog JSON path alloc (600 paths)", us
        );
    }

    // R2-05: Window SUM(DISTINCT float) OVER (ORDER BY id) on 5,000 distinct floats (O(N^2) map sum)
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE wf (id BIGINT PRIMARY KEY, x DOUBLE)",
            &[],
        )
        .await
        .unwrap();
        for c in 0..10i64 {
            let vals: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {id}.25)")
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO wf VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let t0 = Instant::now();
        let r = sql
            .execute(
                &tc,
                qopts(),
                "SELECT SUM(DISTINCT x) OVER (ORDER BY id) FROM wf",
                &[],
            )
            .await
            .unwrap();
        let us = t0.elapsed().as_secs_f64() * 1e6;
        assert_eq!(r.rows.len(), 5000);
        println!(
            "{:<52} | {:>11.2} us",
            "R2-05. Window SUM(DISTINCT float) OVER (5k uniq)", us
        );
    }

    // R2-06: EXISTS (SELECT 1 FROM 25k-row table) without LIMIT 1
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE ex_big (id BIGINT PRIMARY KEY, v BIGINT)",
            &[],
        )
        .await
        .unwrap();
        for c in 0..50i64 {
            let vals: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {})", id % 10)
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO ex_big VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let iters = 10u32;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT EXISTS(SELECT 1 FROM ex_big WHERE v = 5)",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows.len(), 1);
            black_box(&r.rows);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<52} | {:>11.2} us",
            "R2-06. EXISTS (SELECT 1 FROM 25k-row table)", us
        );
    }

    // R2-07: Multi-row INSERT with uncorrelated scalar subquery (250 rows x 4k lookup table)
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE ins_src (id BIGINT PRIMARY KEY, v BIGINT)",
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE ins_dst (id BIGINT PRIMARY KEY, v BIGINT)",
            &[],
        )
        .await
        .unwrap();
        for c in 0..6i64 {
            let vals: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {id})")
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO ins_src VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let rows_sql: Vec<String> = (1..=150)
            .map(|i| format!("({i}, (SELECT SUM(v) FROM ins_src))"))
            .collect();
        let stmt = format!("INSERT INTO ins_dst VALUES {}", rows_sql.join(","));
        let t0 = Instant::now();
        let r = sql.execute(&tc, qopts(), &stmt, &[]).await.unwrap();
        let us = t0.elapsed().as_secs_f64() * 1e6;
        assert_eq!(r.rows_affected, 150);
        println!(
            "{:<52} | {:>11.2} us",
            "R2-07. Multi-row INSERT w/ scalar subq (150 x 3k)", us
        );
    }

    // R2-08: Generated columns per-row eval (8k rows, 4 generated cols)
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE gtab (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, \
             g1 BIGINT GENERATED ALWAYS AS (a + b) VIRTUAL, \
             g2 BIGINT GENERATED ALWAYS AS (g1 * 2) VIRTUAL, \
             g3 BIGINT GENERATED ALWAYS AS (g2 + a) VIRTUAL, \
             g4 BIGINT GENERATED ALWAYS AS (g3 - b) VIRTUAL)",
            &[],
        )
        .await
        .unwrap();
        for c in 0..16i64 {
            let vals: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {id}, {})", id * 3)
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO gtab (id, a, b) VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let iters = 3u32;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(&tc, qopts(), "SELECT SUM(g4) FROM gtab", &[])
                .await
                .unwrap();
            black_box(&r.rows);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<52} | {:>11.2} us",
            "R2-08. Generated columns scan (8k rows x 4 cols)", us
        );
    }

    // R2-09: Jsonb::try_json_merge_patch on 3,000-key doc (100 patches of 1 field)
    {
        let mut m = Map::new();
        for i in 0..3000 {
            m.insert(
                format!("k{i:04}"),
                json!({"v": i, "s": "payload_text_value"}),
            );
        }
        let doc = Jsonb::from_serde_value(&Value::Object(m));
        let patch = Jsonb::from_serde_value(&json!({"k1500": {"v": 99999}}));
        let iters = 50u32;
        let t0 = Instant::now();
        for _ in 0..iters {
            let out = doc.try_json_merge_patch(&patch).unwrap();
            black_box(out.as_bytes().len());
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<52} | {:>11.2} us",
            "R2-09. Jsonb::try_json_merge_patch (3k-key doc)", us
        );
    }

    // R2-10: Jsonb::diff_leaves on 4,000-element array with 1 changed element
    {
        let mut a1: Vec<Value> = (0..4000).map(|i| json!(i)).collect();
        let j1 = Jsonb::from_serde_value(&json!({"tags": a1}));
        a1[2000] = json!(999999);
        let j2 = Jsonb::from_serde_value(&json!({"tags": a1}));
        let iters = 20u32;
        let t0 = Instant::now();
        for _ in 0..iters {
            let (ins, del) = Jsonb::diff_leaves(&j1, &j2, 16, &[]);
            assert_eq!(ins.len(), 1);
            assert_eq!(del.len(), 1);
            black_box((ins, del));
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<52} | {:>11.2} us",
            "R2-10. Jsonb::diff_leaves (4k-elem array, 1 diff)", us
        );
    }

    // R2-11: MemTable MVCC scan over 30 keys x 400 superseded historical versions
    {
        let mt = MemTable::new();
        let mut lo = Vec::new();
        let mut hi = Vec::new();
        for k in 0..30u64 {
            let rk = encode_row_key(1, 777, &[Datum::Int64(k as i64)]);
            if k == 0 {
                lo = rk.to_vec();
            }
            if k == 29 {
                hi = rk.to_vec();
                hi.push(0xFF);
            }
            for ts in 1..=400u64 {
                mt.insert(
                    &rk,
                    ts,
                    EntryValue::Put(Bytes::from_static(b"val_payload_0123456789")),
                    ts,
                );
            }
        }
        let iters = 100u32;
        let t0 = Instant::now();
        for _ in 0..iters {
            let rows = mt.scan_range(&lo, &hi, 400);
            assert_eq!(rows.len(), 30);
            black_box(rows);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<52} | {:>11.2} us",
            "R2-11. MemTable MVCC scan (30 keys x 400 vers)", us
        );
    }

    // R2-12: GROUP BY with wrapped aggregate COALESCE(SUM(v), 0) over 6,000 distinct groups
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE gb_wrap (id BIGINT PRIMARY KEY, g BIGINT, v BIGINT)",
            &[],
        )
        .await
        .unwrap();
        for c in 0..24i64 {
            let vals: Vec<String> = (1..=500)
                .map(|j| {
                    let id = c * 500 + j;
                    format!("({id}, {}, {id})", id % 6000)
                })
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO gb_wrap VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let iters = 5u32;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT g, COALESCE(SUM(v), 0) + 1 FROM gb_wrap GROUP BY g",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows.len(), 6000);
            black_box(&r.rows);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "{:<52} | {:>11.2} us",
            "R2-12. GROUP BY COALESCE(SUM(v),0)+1 (6k groups)", us
        );
    }

    println!("{}", "-".repeat(69));
}
