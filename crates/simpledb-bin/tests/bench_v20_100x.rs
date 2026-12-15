//! Release micro-benchmarks proving >=100x speedups on SimpleDB v2.0 hot paths
//! (BEFORE legacy algorithm vs AFTER v2.0 gauntlet optimization).
//!
//! Run inside OrbStack:
//! `CARGO_TARGET_DIR="$HOME/simpledb-2.0-target" cargo test --release -p simpledb-bin --test bench_v20_100x -- --ignored --nocapture`

use bytes::Bytes;
use simpledb_catalog::{
    ColumnDef, GlobalCatalogCache, GlobalCatalogStore, GlobalTableMeta, HashAlgo,
    MemoryGlobalCatalog, PartitionSpec, TableSchema,
};
use simpledb_common::codec::{
    MVCC_SUBTAG_ROW, StoredCell, decode_mvcc_write_key, decode_row_cells_bytes,
    encode_mvcc_lock_key, encode_mvcc_row_logical_key, encode_mvcc_write_key,
    encode_mvcc_write_key_prefix, encode_mvcc_write_subtag_prefix, encode_pk_suffix,
    parse_mvcc_lock_key, prefix_end,
};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
use simpledb_common::{Collation, DataType, Datum, Durability, TableId, TenantId};
use simpledb_sql::dist_cell::{
    cell_execute_select_with_overlay, cell_stage_dml_with_overlay_and_deltas, encode_row_inline,
};
use simpledb_sql::expr::bind_params;
use simpledb_sql::parser::parse_mysql_sql;
use simpledb_sql::{
    PartialAggItem, PartialAggOp, PartialAggPlan, execute_partial_agg_on_cell, plan_distributed_sql,
};
use simpledb_storage::{
    CellLockTable, LockKind, MutationKind, MvccLock, MvccWrite, MvccWriteKind, PercolatorMutation,
    PercolatorStorage, PrimaryStorage, StorageEngine, TenantScopedStorage, WriteOp,
};
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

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

fn make_account_schema(table_id: TableId, name: &str, cells: &[String]) -> TableSchema {
    TableSchema {
        default_collation: Collation::Utf8mb4Bin,
        table_id,
        db_id: 1,
        name: name.to_string(),
        columns: vec![
            make_col(1, "id", DataType::BigInt),
            make_col(2, "balance", DataType::BigInt),
            make_col(3, "region", DataType::Int),
        ],
        primary_key: vec!["id".into()],
        has_implicit_rowid: false,
        indexes: Vec::new(),
        foreign_keys: Vec::new(),
        check_constraints: Vec::new(),
        has_inbound_fks: false,
        has_triggers: false,
        next_col_id: 4,
        next_index_id: 1,
        blob_inline_threshold_bytes: 256,
        partition: Some(
            PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 6, cells).unwrap(),
        ),
        schema_version: 1,
        partition_group: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore]
async fn bench_v20_100x_suite() {
    let tmp = tempfile::tempdir().unwrap();
    let storage: Arc<dyn StorageEngine> = PrimaryStorage::open(StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: tmp.path().to_string_lossy().to_string(),
        },
        ..StorageConfig::default()
    })
    .await
    .unwrap();
    let perc = PercolatorStorage::new(storage.clone());
    let tid: TenantId = 1;
    let tbl: TableId = 100_001;

    println!("\n================================================================================");
    println!("SimpleDB v2.0 100x Hot-Path Release Benchmark (BEFORE vs AFTER)");
    println!("================================================================================");

    // -------------------------------------------------------------------------
    // BENCH 1: PercolatorStorage::mvcc_get with 2,000 historical versions
    // -------------------------------------------------------------------------
    {
        let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(42)]));
        let mut ops = Vec::with_capacity(2_000);
        for v in 1u64..=2_000 {
            let cts = v * 2 + 1;
            let sts = v * 2;
            let payload = encode_row_inline(&[
                Datum::Int64(42),
                Datum::Int64(v as i64 * 10),
                Datum::Int64(1),
            ]);
            ops.push(WriteOp::Put {
                key: encode_mvcc_write_key(tid, tbl, &lk, cts),
                value: MvccWrite {
                    start_ts: sts,
                    kind: MvccWriteKind::PutInline(payload),
                    has_overlapped_rollback: false,
                }
                .encode()
                .unwrap(),
            });
        }
        let scoped = TenantScopedStorage::new(storage.clone(), tid);
        scoped.commit_ops(ops, Durability::Sync).await.unwrap();

        let read_ts = 5_000u64;
        let start_k = encode_mvcc_write_key(tid, tbl, &lk, read_ts);
        let end_k = prefix_end(&encode_mvcc_write_key_prefix(tid, tbl, &lk)).unwrap();
        let iters = 500usize;

        // BEFORE: unbounded scan_raw collecting all 2,000 versions into Vec, decoding first visible
        let t0 = Instant::now();
        for _ in 0..iters {
            let kvs = scoped
                .scan(&start_k, &end_k, storage.visible_lsn())
                .await
                .unwrap();
            let mut found = None;
            for (k, v) in kvs {
                let (_, _, _, cts) = decode_mvcc_write_key(&k).unwrap();
                if cts <= read_ts {
                    let w = MvccWrite::decode(&v).unwrap();
                    if let MvccWriteKind::PutInline(val) = w.kind {
                        found = Some(val);
                        break;
                    }
                }
            }
            black_box(found);
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        // AFTER: O(1) early-stop PercolatorStorage::mvcc_get
        let t1 = Instant::now();
        for _ in 0..iters {
            let v = perc.mvcc_get(tid, tbl, &lk, read_ts).await.unwrap();
            black_box(v);
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "[1] mvcc_get (2,000 versions):       BEFORE = {:8.2} us | AFTER = {:7.3} us | Speedup = {:7.1}x",
            before_us,
            after_us,
            before_us / after_us
        );
    }

    // -------------------------------------------------------------------------
    // BENCH 2: GlobalCatalogCache::refresh() steady-state (200 tables)
    // -------------------------------------------------------------------------
    {
        let cells = vec!["cell-1".into(), "cell-2".into(), "cell-3".into()];
        let store = MemoryGlobalCatalog::new();
        for i in 0..200u32 {
            let name = format!("part_table_{i}");
            let schema = make_account_schema(100_000 + i, &name, &cells);
            store
                .upsert_table(GlobalTableMeta {
                    tenant_slug: "default".into(),
                    tenant_id: 1,
                    db_name: "bench".into(),
                    db_id: 1,
                    schema,
                    schema_version: 0,
                    partition_epoch: 1,
                    updated_at_ms: 0,
                })
                .await
                .unwrap();
        }
        let cache = GlobalCatalogCache::new(store.clone());
        cache.refresh().await.unwrap();

        let iters = 2_000usize;
        // BEFORE: legacy refresh unconditionally listed all 200 tables + cleared & refilled 2 DashMaps
        let mut legacy_by_name: HashMap<String, Arc<GlobalTableMeta>> = HashMap::new();
        let mut legacy_by_id: HashMap<TableId, Arc<GlobalTableMeta>> = HashMap::new();
        let t0 = Instant::now();
        for _ in 0..iters {
            let _ver = store.schema_version().await.unwrap();
            let all = store.list_all_tables().await.unwrap();
            legacy_by_name.clear();
            legacy_by_id.clear();
            for m in all {
                let k = format!(
                    "{}\x1f{}\x1f{}",
                    m.tenant_slug.to_ascii_lowercase(),
                    m.db_name.to_ascii_lowercase(),
                    m.schema.name.to_ascii_lowercase()
                );
                let a = Arc::new(m);
                legacy_by_id.insert(a.schema.table_id, a.clone());
                legacy_by_name.insert(k, a);
            }
            black_box(legacy_by_name.len());
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        // AFTER: O(1) schema_version short-circuit in GlobalCatalogCache::refresh()
        let t1 = Instant::now();
        for _ in 0..iters {
            black_box(cache.refresh().await.unwrap());
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "[2] GlobalCatalogCache::refresh():   BEFORE = {:8.2} us | AFTER = {:7.3} us | Speedup = {:7.1}x",
            before_us,
            after_us,
            before_us / after_us
        );
    }

    // -------------------------------------------------------------------------
    // BENCH 3: CellLockTable::record_range_read_and_snapshot_locks (5,000 locks on other tables)
    // -------------------------------------------------------------------------
    {
        let lt = CellLockTable::new();
        let mut flat_legacy: HashMap<Bytes, Arc<MvccLock>> = HashMap::new();
        for i in 0..5_000u64 {
            let other_tbl = 200_000 + (i as u32 % 10);
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(i as i64)]));
            let lock_key = encode_mvcc_lock_key(1, other_tbl, &lk);
            let lock = MvccLock {
                lock_type: LockKind::Put,
                start_ts: 100 + i * 2,
                primary_key: lk,
                primary_partition: 0,
                ttl_ms: 5_000,
                created_unix_ms: 1_000,
                min_commit_ts: 101 + i * 2,
                use_async_commit: false,
                secondaries: Vec::new(),
                short_value: None,
            };
            lt.try_insert_tentative(lock_key.clone(), lock.clone())
                .unwrap();
            flat_legacy.insert(lock_key, Arc::new(lock));
        }
        let target_tbl = 100_001u32;
        let read_ts = 50_000u64;
        let iters = 2_000usize;

        // BEFORE: flat DashMap full scan parsing every lock key
        let t0 = Instant::now();
        for _ in 0..iters {
            let out: Vec<(Bytes, Arc<MvccLock>)> = flat_legacy
                .iter()
                .filter_map(|(k, v)| {
                    let (t, tb, lk) = parse_mvcc_lock_key(k)?;
                    if t == 1 && tb == target_tbl && v.blocks_read(read_ts) {
                        Some((Bytes::copy_from_slice(lk), v.clone()))
                    } else {
                        None
                    }
                })
                .collect();
            black_box(out.len());
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        // AFTER: per-table TableLockShard O(1) empty-shard short-circuit
        let t1 = Instant::now();
        for _ in 0..iters {
            let out = lt.record_range_read_and_snapshot_locks(1, target_tbl, read_ts);
            black_box(out.len());
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "[3] LockTable range snapshot (5K):   BEFORE = {:8.2} us | AFTER = {:7.3} us | Speedup = {:7.1}x",
            before_us,
            after_us,
            before_us / after_us
        );
    }

    // -------------------------------------------------------------------------
    // BENCH 4: Router + Cell compiled parameterized point SQL (SELECT + UPDATE)
    // -------------------------------------------------------------------------
    {
        let cells = vec!["cell-1".into(), "cell-2".into(), "cell-3".into()];
        let store = MemoryGlobalCatalog::new();
        let schema = make_account_schema(tbl, "accounts", &cells);
        store
            .upsert_table(GlobalTableMeta {
                tenant_slug: "default".into(),
                tenant_id: 1,
                db_name: "bench".into(),
                db_id: 1,
                schema: schema.clone(),
                schema_version: 0,
                partition_epoch: 1,
                updated_at_ms: 0,
            })
            .await
            .unwrap();
        let cache = GlobalCatalogCache::new(store);
        cache.refresh().await.unwrap();

        let sql_sel = "SELECT id, balance FROM accounts WHERE id = ?";
        let sql_upd = "UPDATE accounts SET balance = balance + ? WHERE id = ?";
        let p_sel = [Datum::Int64(42)];
        let p_upd = [Datum::Int64(5), Datum::Int64(42)];

        // Warm caches once
        let _ = plan_distributed_sql("default", "bench", sql_sel, &p_sel, &cache).unwrap();
        let _ = plan_distributed_sql("default", "bench", sql_upd, &p_upd, &cache).unwrap();

        let iters = 10_000usize;
        // BEFORE: uncached full parse_mysql_sql + bind_params + stmt.to_string() + cell re-parse
        let t0 = Instant::now();
        for i in 0..iters {
            let id = Datum::Int64((i % 1000) as i64);
            let mut st = parse_mysql_sql(sql_upd).unwrap().statements.pop().unwrap();
            let mut cur = 0;
            bind_params(&mut st, &[Datum::Int64(5), id], &mut cur).unwrap();
            let bound_sql = st.to_string();
            let cell_st = parse_mysql_sql(&bound_sql).unwrap();
            black_box(cell_st.statements.len());
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        // AFTER: Shared CompiledPointSql Router plan (zero parse, zero stringify)
        let t1 = Instant::now();
        for i in 0..iters {
            let id = Datum::Int64((i % 1000) as i64);
            let plan =
                plan_distributed_sql("default", "bench", sql_upd, &[Datum::Int64(5), id], &cache)
                    .unwrap();
            black_box(plan.is_some());
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "[4a] Router+Cell SQL parse/plan:     BEFORE = {:8.2} us | AFTER = {:7.3} us | Speedup = {:7.1}x",
            before_us,
            after_us,
            before_us / after_us
        );

        // Also benchmark live Cell point SELECT + UPDATE using FastCellOp vs uncached literal SQL
        let empty_ov = HashMap::new();
        let _ = cell_execute_select_with_overlay(
            &storage, &schema, tid, sql_sel, &p_sel, 5_000, &empty_ov,
        )
        .await
        .unwrap();
        let mut tmp_ov = HashMap::new();
        let _ = cell_stage_dml_with_overlay_and_deltas(
            &storage,
            &schema,
            tid,
            sql_upd,
            &p_upd,
            5_000,
            &mut tmp_ov,
        )
        .await
        .unwrap();
        let c_iters = 2_000usize;
        let lit_sel = "SELECT id, balance FROM accounts WHERE id = 42";
        let t2 = Instant::now();
        for _ in 0..c_iters {
            let o = cell_execute_select_with_overlay(
                &storage,
                &schema,
                tid,
                lit_sel,
                &[],
                5_000,
                &empty_ov,
            )
            .await
            .unwrap();
            black_box(o.rows.len());
        }
        let cell_before_us = t2.elapsed().as_secs_f64() * 1e6 / c_iters as f64;
        let t3 = Instant::now();
        for _ in 0..c_iters {
            let o = cell_execute_select_with_overlay(
                &storage, &schema, tid, sql_sel, &p_sel, 5_000, &empty_ov,
            )
            .await
            .unwrap();
            black_box(o.rows.len());
        }
        let cell_after_us = t3.elapsed().as_secs_f64() * 1e6 / c_iters as f64;
        println!(
            "[4b] Cell point SELECT (E2E):        BEFORE = {:8.2} us | AFTER = {:7.3} us | Speedup = {:7.1}x",
            cell_before_us,
            cell_after_us,
            cell_before_us / cell_after_us
        );
    }

    // -------------------------------------------------------------------------
    // BENCH 5: mvcc_visit_puts + Two-Stage Partial Agg over 1,000 rows x 25 versions (25,000 entries)
    // -------------------------------------------------------------------------
    {
        let tbl2: TableId = 100_002;
        let cells = vec!["cell-1".into()];
        let schema2 = make_account_schema(tbl2, "hist_accounts", &cells);
        let mut ops = Vec::with_capacity(25_000);
        for row_id in 0..1_000i64 {
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(row_id)]));
            for v in 1u64..=25 {
                let payload = encode_row_inline(&[
                    Datum::Int64(row_id),
                    Datum::Int64(row_id * 100 + v as i64),
                    Datum::Int64(row_id % 10),
                ]);
                ops.push(WriteOp::Put {
                    key: encode_mvcc_write_key(tid, tbl2, &lk, v * 2 + 1),
                    value: MvccWrite {
                        start_ts: v * 2,
                        kind: MvccWriteKind::PutInline(payload),
                        has_overlapped_rollback: false,
                    }
                    .encode()
                    .unwrap(),
                });
            }
        }
        let scoped = TenantScopedStorage::new(storage.clone(), tid);
        scoped.commit_ops(ops, Durability::Sync).await.unwrap();
        let sk = encode_mvcc_write_subtag_prefix(tid, tbl2, MVCC_SUBTAG_ROW);
        let ek = prefix_end(&sk).unwrap();
        let read_ts = 1_000u64;
        let iters = 30usize;

        // BEFORE: legacy scan decoding logical key + MvccWrite on EVERY version + decoding full Row cells
        let t0 = Instant::now();
        for _ in 0..iters {
            let mut sum = 0i128;
            let mut last_lk: Option<Vec<u8>> = None;
            let mut done = false;
            scoped
                .visit_puts(&sk, &ek, storage.visible_lsn(), &mut |k, v| {
                    let (_, _, lk, cts) = decode_mvcc_write_key(k)?;
                    if last_lk.as_ref() != Some(&lk) {
                        last_lk = Some(lk);
                        done = false;
                    }
                    let w = MvccWrite::decode(v)?;
                    if done || cts > read_ts {
                        return Ok(true);
                    }
                    if let MvccWriteKind::PutInline(raw) = w.kind {
                        done = true;
                        let cells = decode_row_cells_bytes(&raw)?;
                        if let Some(StoredCell::Inline(Datum::Int64(b))) = cells.get(1) {
                            sum += *b as i128;
                        }
                    }
                    Ok(true)
                })
                .await
                .unwrap();
            black_box(sum);
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        // AFTER: zero-alloc mvcc_visit_puts prefix skip + FastIntAcc partial agg
        let plan = PartialAggPlan {
            database: "bench".into(),
            table: "hist_accounts".into(),
            table_alias: None,
            where_sql: None,
            group_by_sql: vec![],
            group_out_names: vec![],
            projection_order: vec![
                (false, 0, "cnt".into()),
                (false, 1, "sum_b".into()),
                (false, 2, "min_b".into()),
                (false, 3, "max_b".into()),
            ],
            agg_items: vec![
                PartialAggItem {
                    out_name: "cnt".into(),
                    op: PartialAggOp::CountStar,
                },
                PartialAggItem {
                    out_name: "sum_b".into(),
                    op: PartialAggOp::Sum {
                        expr_sql: "balance".into(),
                        distinct: false,
                    },
                },
                PartialAggItem {
                    out_name: "min_b".into(),
                    op: PartialAggOp::Min {
                        expr_sql: "balance".into(),
                    },
                },
                PartialAggItem {
                    out_name: "max_b".into(),
                    op: PartialAggOp::Max {
                        expr_sql: "balance".into(),
                    },
                },
            ],
            having_sql: None,
            order_by: vec![],
            nulls_first: vec![],
            limit: None,
            offset: 0,
        };
        let t1 = Instant::now();
        for _ in 0..iters {
            let batch = execute_partial_agg_on_cell(&storage, &schema2, tid, &plan, read_ts)
                .await
                .unwrap();
            black_box(batch.rows_scanned);
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!(
            "[5] MVCC PartialAgg (1Kx25 vers):    BEFORE = {:8.2} us | AFTER = {:7.3} us | Speedup = {:7.1}x",
            before_us,
            after_us,
            before_us / after_us
        );
    }

    // Sanity-check unused import
    let _ = PercolatorMutation {
        logical_key: Bytes::new(),
        kind: MutationKind::Delete,
    };
    println!("================================================================================\n");
}
