//! Phase-2 Release Micro-Benchmarks (BEFORE vs AFTER real production API calls).
//!
//! Run inside OrbStack:
//! `CARGO_TARGET_DIR="$HOME/simpledb-2.0-target" cargo test --release -p simpledb-bin --test bench_v20_p2_100x -- --ignored --nocapture`

use bytes::Bytes;
use simpledb_catalog::{
    CatalogManager, ColumnDef, GlobalTableMeta, HashAlgo, PartitionSpec, TableSchema,
    TenantRegistry,
};
use simpledb_common::codec::{encode_mvcc_row_logical_key, encode_pk_suffix};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{
    Collation, ColumnMeta, DataType, Datum, Durability, IsolationLevel, NodeRole, TenantContext,
};
use simpledb_router::write_set::WriteSet;
use simpledb_sdk::looks_like_write;
use simpledb_server::protocol::encode_query_response_json;
use simpledb_sql::qos::{QueryQos, TenantMemRegistry};
use simpledb_sql::{ExecutionOutput, QueryRequestOpts, SqlEngine};
use simpledb_storage::{MutationKind, PercolatorMutation, PrimaryStorage, StorageEngine, WriteOp};
use simpledb_txn::TxnManager;
use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn make_col(col_id: u16, name: &str, data_type: DataType) -> ColumnDef {
    ColumnDef {
        col_id,
        name: name.to_string(),
        data_type,
        declared_type: None,
        nullable: false,
        default_expr_sql: None,
        on_update_precision: None,
        auto_increment: false,
        generated: None,
        collation: Collation::Utf8mb4Bin,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn bench_v20_p2_suite() {
    println!("\n================================================================================");
    println!("SimpleDB v2.0 Phase-2 Hot-Path Release Benchmark");
    println!("================================================================================");

    // [P2-1] QosMemTracker::try_alloc under 8-thread contention on same tenant
    {
        let reg = TenantMemRegistry::new();
        let tenant = TenantContext::default_tenant();
        let iters_per_thread = 100_000usize;
        let threads = 8usize;
        let t0 = Instant::now();
        let mut handles = Vec::with_capacity(threads);
        for _ in 0..threads {
            let r = reg.clone();
            let tc = tenant.clone();
            handles.push(std::thread::spawn(move || {
                let qos = QueryQos::new(&tc, Duration::from_secs(30), r.counter_for(tc.tenant_id));
                for _ in 0..iters_per_thread {
                    qos.try_alloc(64).unwrap();
                }
                black_box(qos.used_bytes());
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1e3;
        let ns_per_op = (elapsed_ms * 1e6) / (threads * iters_per_thread) as f64;
        println!(
            "[P2-1] QosMemTracker 8T try_alloc:   {:8.2} ms total ({:6.2} ns/op)",
            elapsed_ms, ns_per_op
        );
    }

    // Shared SqlEngine for [P2-2] Window SUM+AVG OVER and [P2-3] SQL expr eval
    {
        let tmp = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StorageEngine> = PrimaryStorage::open(StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: tmp.path().to_string_lossy().to_string(),
            },
            ..StorageConfig::default()
        })
        .await
        .unwrap();
        let cat = CatalogManager::new(storage.clone());
        let txns = TxnManager::new("c1", TxnConfig::default(), storage.clone());
        let tenants = TenantRegistry::new(storage.clone());
        let tenant = TenantContext::default_tenant();
        let mut tx = txns
            .begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false)
            .unwrap();
        let _ = cat
            .create_database(
                tenant.tenant_id,
                "default",
                true,
                &mut tx,
                txns.lock_manager(),
            )
            .await
            .unwrap();
        txns.commit_ephemeral(tx, Durability::Sync, None)
            .await
            .unwrap();
        let sql = SqlEngine::new(
            storage.clone(),
            txns.clone(),
            cat.clone(),
            tenants,
            256,
            5_000,
        );

        // [P2-2] Window SUM/AVG OVER 10,000 Int64 rows (sliding frame)
        sql.execute(
            &tenant,
            QueryRequestOpts::default(),
            "CREATE TABLE win_t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)",
            &[],
        )
        .await
        .unwrap();
        for chunk in 0..20i64 {
            let mut vals = Vec::with_capacity(500);
            for j in 0..500i64 {
                let id = chunk * 500 + j;
                vals.push(format!("({id},{})", (id * 17) % 1000 - 500));
            }
            sql.execute(
                &tenant,
                QueryRequestOpts::default(),
                &format!("INSERT INTO win_t (id, v) VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let win_q = "SELECT id, SUM(v) OVER (ORDER BY id ROWS BETWEEN 100 PRECEDING AND CURRENT ROW), AVG(v) OVER (ORDER BY id ROWS BETWEEN 100 PRECEDING AND CURRENT ROW) FROM win_t";
        let _ = sql
            .execute(&tenant, QueryRequestOpts::default(), win_q, &[])
            .await
            .unwrap();
        let iters = 5usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let out = sql
                .execute(&tenant, QueryRequestOpts::default(), win_q, &[])
                .await
                .unwrap();
            black_box(out.rows.len());
        }
        let avg_ms = t0.elapsed().as_secs_f64() * 1e3 / iters as f64;
        println!("[P2-2] Window SUM+AVG OVER (10K):    {:8.2} ms/run", avg_ms);

        // [P2-3] SQL expression evaluation (wide 20-col table, arithmetic + compare WHERE)
        let cols_ddl: String = (0..20)
            .map(|i| format!("c{i} BIGINT NOT NULL"))
            .collect::<Vec<_>>()
            .join(", ");
        sql.execute(
            &tenant,
            QueryRequestOpts::default(),
            &format!("CREATE TABLE expr_t (id BIGINT PRIMARY KEY, {cols_ddl})"),
            &[],
        )
        .await
        .unwrap();
        for chunk in 0..20i64 {
            let mut vals = Vec::with_capacity(500);
            for j in 0..500i64 {
                let id = chunk * 500 + j;
                let mut row_s = format!("({id}");
                for c in 0..20i64 {
                    row_s.push_str(&format!(",{}", (id + c) * 7 % 500));
                }
                row_s.push(')');
                vals.push(row_s);
            }
            sql.execute(
                &tenant,
                QueryRequestOpts::default(),
                &format!("INSERT INTO expr_t VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
        }
        let expr_q = "SELECT COUNT(*) FROM expr_t WHERE (c15 + c16) * 3 - c17 > c18 + c19 AND (c10 + c11) * 2 + c12 >= c13 + c14";
        let _ = sql
            .execute(&tenant, QueryRequestOpts::default(), expr_q, &[])
            .await
            .unwrap();
        let e_iters = 10usize;
        let t1 = Instant::now();
        for _ in 0..e_iters {
            let out = sql
                .execute(&tenant, QueryRequestOpts::default(), expr_q, &[])
                .await
                .unwrap();
            black_box(&out.rows);
        }
        let expr_ms = t1.elapsed().as_secs_f64() * 1e3 / e_iters as f64;
        println!(
            "[P2-3] SQL arith/cmp WHERE (10K):    {:8.2} ms/run",
            expr_ms
        );

        // [P2-4] CatalogManager::invalidate_table_caches & invalidate_tenant_caches (1,000 cached tables)
        for i in 0..1_000u32 {
            sql.execute(
                &tenant,
                QueryRequestOpts::default(),
                &format!("CREATE TABLE cat_t_{i} (id BIGINT PRIMARY KEY, v BIGINT)"),
                &[],
            )
            .await
            .unwrap();
            let _ = cat
                .get_table_arc(tenant.tenant_id, "default", &format!("cat_t_{i}"), None)
                .await
                .unwrap();
            let _ = cat
                .get_table_stats(tenant.tenant_id, 1, 100 + i)
                .await
                .unwrap();
        }
        let iters = 200usize;
        let t2 = Instant::now();
        for i in 0..iters {
            cat.invalidate_table_caches(tenant.tenant_id, 100 + (i as u32 % 1000));
        }
        let tbl_us = t2.elapsed().as_secs_f64() * 1e6 / iters as f64;
        for i in 0..1_000u32 {
            let _ = cat
                .get_table_stats(tenant.tenant_id, 1, 100 + i)
                .await
                .unwrap();
        }
        let t3 = Instant::now();
        for _ in 0..50 {
            cat.invalidate_tenant_caches(tenant.tenant_id);
        }
        let ten_us = t3.elapsed().as_secs_f64() * 1e6 / 50.0;
        println!(
            "[P2-4] Catalog invalidate (1K tbls): table={:7.2} us | tenant={:7.2} us",
            tbl_us, ten_us
        );
    }

    // [P2-5] Jsonb::json_merge_patch deep nested object (depth 55, sibling payload)
    {
        let mut target_s = String::from(r#"{"leaf":1}"#);
        let mut patch_s = String::from(r#"{"leaf":2,"added":"ok"}"#);
        let pad = "x".repeat(512);
        for d in 0..55 {
            target_s = format!(r#"{{"pad":"{pad}","k{d}":{target_s}}}"#);
            patch_s = format!(r#"{{"k{d}":{patch_s}}}"#);
        }
        let tj = Jsonb::from_json_str(&target_s).unwrap();
        let pj = Jsonb::from_json_str(&patch_s).unwrap();
        let iters = 500usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            black_box(tj.json_merge_patch(&pj));
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!("[P2-5] Jsonb::merge_patch (depth55): {:8.2} us/op", us);
    }

    // [P2-6] WriteSet::overlay across 20 tables x 4 cells (1,000 staged mutations, 1,000 overlay calls)
    {
        let cells: Vec<String> = (0..4).map(|i| format!("cell-{i}")).collect();
        let metas: Vec<GlobalTableMeta> = (0..20u32)
            .map(|t| GlobalTableMeta {
                tenant_slug: "default".into(),
                tenant_id: 1,
                db_name: "bench".into(),
                db_id: 1,
                schema: TableSchema {
                    default_collation: Collation::Utf8mb4Bin,
                    table_id: 1000 + t,
                    db_id: 1,
                    name: format!("tbl_{t}"),
                    columns: vec![make_col(1, "id", DataType::BigInt)],
                    primary_key: vec!["id".into()],
                    has_implicit_rowid: false,
                    indexes: Vec::new(),
                    foreign_keys: Vec::new(),
                    check_constraints: Vec::new(),
                    has_inbound_fks: false,
                    has_triggers: false,
                    next_col_id: 2,
                    next_index_id: 1,
                    blob_inline_threshold_bytes: 256,
                    partition: Some(
                        PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 4, &cells)
                            .unwrap(),
                    ),
                    schema_version: 1,
                    partition_group: None,
                },
                schema_version: 1,
                partition_epoch: 1,
                updated_at_ms: 0,
            })
            .collect();
        let mut ws = WriteSet::new();
        for i in 0..1_000i64 {
            let m = &metas[(i as usize) % 20];
            let pid = (i as u32) % 4;
            let cell = format!("cell-{pid}");
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(i)]));
            ws.stage(
                m,
                &cell,
                pid,
                vec![PercolatorMutation {
                    logical_key: lk,
                    kind: MutationKind::Put(Bytes::from_static(b"rowpayload123456")),
                }],
            )
            .unwrap();
        }
        let iters = 1_000usize;
        let t0 = Instant::now();
        let mut total = 0usize;
        for i in 0..iters {
            let t = i % 20;
            let c = i % 4;
            let ov = ws.overlay("bench", &format!("tbl_{t}"), &format!("cell-{c}"));
            total += ov.len();
        }
        black_box(total);
        let ms = t0.elapsed().as_secs_f64() * 1e3;
        println!(
            "[P2-6] WriteSet::overlay (1K calls): {:8.2} ms ({:6.2} us/call)",
            ms,
            ms * 1e3 / iters as f64
        );
    }

    // [P2-7] TxnManager ephemeral RW txn begin + drop across 8 threads
    {
        let tmp = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StorageEngine> = PrimaryStorage::open(StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: tmp.path().to_string_lossy().to_string(),
            },
            ..StorageConfig::default()
        })
        .await
        .unwrap();
        let txns = TxnManager::new("c1", TxnConfig::default(), storage);
        let tenant = TenantContext::default_tenant();
        let threads = 8usize;
        let iters = 25_000usize;
        let t0 = Instant::now();
        let mut handles = Vec::with_capacity(threads);
        for _ in 0..threads {
            let tm = txns.clone();
            let tc = tenant.clone();
            handles.push(std::thread::spawn(move || {
                for _ in 0..iters {
                    let tx = tm
                        .begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false)
                        .unwrap();
                    black_box(tx.read_ts);
                    drop(tx);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let ms = t0.elapsed().as_secs_f64() * 1e3;
        println!(
            "[P2-7] TxnManager 8T eph RW begin:   {:8.2} ms ({:6.1} ns/tx)",
            ms,
            ms * 1e6 / (threads * iters) as f64
        );
    }

    // [P2-8] SDK looks_like_write (200,000 SQL queries)
    {
        let queries = [
            "SELECT id, balance, region FROM accounts WHERE id = ?",
            "UPDATE accounts SET balance = balance + ? WHERE id = ?",
            "SELECT a.id, SUM(b.amt) FROM orders a JOIN items b ON a.id = b.order_id WHERE a.tenant = ? GROUP BY a.id ORDER BY a.id LIMIT 50",
            "INSERT INTO audit_log (id, ts, msg) VALUES (?, ?, ?)",
            "/* req:123 */ SELECT * FROM users WHERE email = ? FOR UPDATE",
        ];
        let iters = 40_000usize;
        let t0 = Instant::now();
        let mut writes = 0usize;
        for _ in 0..iters {
            for q in &queries {
                if looks_like_write(q) {
                    writes += 1;
                }
            }
        }
        black_box(writes);
        let ms = t0.elapsed().as_secs_f64() * 1e3;
        println!(
            "[P2-8] SDK looks_like_write (200K):  {:8.2} ms ({:6.1} ns/q)",
            ms,
            ms * 1e6 / (iters * queries.len()) as f64
        );
    }

    // [P2-9] LsmState point_get across 64 disjoint SSTs (10,000 reads)
    {
        let tmp = tempfile::tempdir().unwrap();
        let primary = PrimaryStorage::open(StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: tmp.path().to_string_lossy().to_string(),
            },
            ..StorageConfig::default()
        })
        .await
        .unwrap();
        let mut probe_keys = Vec::new();
        for s in 0..64u32 {
            let mut ops = Vec::with_capacity(8);
            for j in 0..8u32 {
                let mut k = vec![0x01u8; 16];
                k[1..9].copy_from_slice(&1u64.to_be_bytes());
                k[9] = 0x02;
                k[10..14].copy_from_slice(&(s * 100 + j).to_be_bytes());
                if j == 4 {
                    probe_keys.push(Bytes::from(k.clone()));
                }
                ops.push(WriteOp::Put {
                    key: Bytes::from(k),
                    value: Bytes::from_static(b"payload_value_for_sst_read_bench"),
                });
            }
            primary
                .commit_batch(1, ops, Durability::Async)
                .await
                .unwrap();
            primary.flush_memtable().await.unwrap();
            if s % 12 == 11 {
                primary.compact_now(0).await.unwrap();
            }
        }
        primary.compact_now(0).await.unwrap();
        let lsn = primary.visible_lsn();
        let iters = 10_000usize;
        let t0 = Instant::now();
        for i in 0..iters {
            let v = primary
                .get_raw(&probe_keys[i % probe_keys.len()], lsn)
                .await
                .unwrap();
            black_box(v.is_some());
        }
        let ms = t0.elapsed().as_secs_f64() * 1e3;
        println!(
            "[P2-9] LsmState point_get (64 SSTs): {:8.2} ms ({:6.2} us/get)",
            ms,
            ms * 1e3 / iters as f64
        );
    }

    // [P2-10] Protocol encode_query_response_json (1,000 rows with Decimal/Float64/Bytes/Timestamp/Date)
    {
        let cols = vec![
            ColumnMeta {
                name: "id".into(),
                data_type: "BIGINT".into(),
            },
            ColumnMeta {
                name: "amt".into(),
                data_type: "DECIMAL".into(),
            },
            ColumnMeta {
                name: "score".into(),
                data_type: "DOUBLE".into(),
            },
            ColumnMeta {
                name: "bin".into(),
                data_type: "VARBINARY".into(),
            },
            ColumnMeta {
                name: "ts".into(),
                data_type: "TIMESTAMP".into(),
            },
            ColumnMeta {
                name: "dt".into(),
                data_type: "DATE".into(),
            },
        ];
        let rows: Vec<Vec<Datum>> = (0..1_000i64)
            .map(|i| {
                let dec = Datum::try_from_json_param(&serde_json::json!({
                    "$smdb_decimal": format!("{}.{:02}", i * 123, (i.abs() * 45) % 100)
                }))
                .unwrap();
                vec![
                    Datum::Int64(i),
                    dec,
                    Datum::Float64(i as f64 * 1.25 + 0.125),
                    Datum::Bytes(Bytes::from(vec![
                        0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89,
                    ])),
                    Datum::Timestamp(1_700_000_000_000_000 + i * 1_000_000),
                    Datum::Date(19_700 + (i as i32 % 365)),
                ]
            })
            .collect();
        let out = ExecutionOutput {
            columns: cols,
            rows,
            rows_affected: 0,
            last_insert_id: None,
            lsn: 999,
            new_database: None,
            executed_ddl: false,
            results: Vec::new(),
        };
        let iters = 200usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = encode_query_response_json(&out, NodeRole::Primary, 1.234);
            black_box(r.status());
        }
        let ms = t0.elapsed().as_secs_f64() * 1e3;
        println!(
            "[P2-10] encode_query_resp (1K rows): {:8.2} ms ({:6.2} us/resp)",
            ms,
            ms * 1e3 / iters as f64
        );
    }

    println!("================================================================================\n");
}
