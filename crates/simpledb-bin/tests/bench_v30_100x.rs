//! SimpleDB v3.0 Honest Before-vs-After Release Benchmark Suite.
//! Run inside OrbStack Linux:
//! `CARGO_TARGET_DIR="$HOME/simpledb-2.0-target" cargo test --release -p simpledb-bin --test bench_v30_100x -- --ignored --nocapture`
use bytes::Bytes;
use simpledb_catalog::{
    CatalogManager, ColumnDef, GlobalCatalogCache, GlobalCatalogStore, GlobalTableMeta, HashAlgo, MemoryGlobalCatalog, PartitionSpec, TableSchema, TenantRegistry,
};
use simpledb_common::codec::{encode_mvcc_row_logical_key, encode_mvcc_write_table_prefix, encode_pk_suffix, prefix_end};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Collation, DataType, Datum, Durability, TableId, TenantContext, TenantId};
use simpledb_sql::dist_cell::{cell_execute_select_with_overlay, encode_row_inline};
use simpledb_sql::parser::parse_mysql_sql;
use simpledb_sql::{QueryRequestOpts, SqlEngine, plan_distributed_sql};
use simpledb_storage::{MutationKind, PercolatorMutation, PercolatorStorage, PrimaryStorage, StorageEngine};
use simpledb_txn::TxnManager;
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;
fn qopts() -> QueryRequestOpts { QueryRequestOpts { durability: Durability::Async,..QueryRequestOpts::default() } }
fn make_col(col_id: u16, name: &str, data_type: DataType) -> ColumnDef {
    ColumnDef {
        col_id, name: name.to_string(), data_type, declared_type: None, nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: false,
        generated: None, collation: Collation::Utf8mb4Bin,
    }
}
async fn new_sql_env() -> (Arc<PrimaryStorage>, Arc<SqlEngine>, TenantContext) {
    let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, memtable_size_bytes: 128 << 20,..StorageConfig::default() };
    let storage = PrimaryStorage::open(cfg.clone()).await.unwrap(); let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap(); let catalog = CatalogManager::new(storage.clone());
    let txn_mgr = TxnManager::new("bench-v30", TxnConfig::default(), storage.clone());
    let sql = SqlEngine::new(storage.clone(), txn_mgr, catalog, tenants, cfg.blob_inline_threshold_bytes, 500); (storage, sql, TenantContext::default_tenant())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Release benchmark: run inside OrbStack Linux with --release -- --ignored --nocapture"]
async fn bench_v30_100x_suite() {
    println!("\n================================================================================"); println!("SimpleDB v3.0 Release Hot-Path Benchmark Suite");
    println!("================================================================================");
    // B1: 3-CF Range Pruning on CF_WRITE scan across 16 flushed L0 SSTs with 8 KiB CF_DEFAULT values
    {
        let storage = PrimaryStorage::open(StorageConfig {
            object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, memtable_size_bytes: 64 << 20, block_cache_bytes: 0,
            l0_compaction_trigger: 64, l0_slowdown_trigger: 64, l0_stop_trigger: 64,..StorageConfig::default()
        }).await.unwrap(); let perc = PercolatorStorage::new(storage.clone()); let tid: TenantId = 1; let tbl: TableId = 500_001;
        // Realistic incompressible 8 KiB payloads (e.g. JSON/embedding/blob data) so LZ4 doesn't collapse 8 KiB -> 40 B
        let make_blob = |seed: u64| -> Bytes {
            let mut v = vec![0u8; 8 * 1024]; let mut s = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            for chunk in v.as_chunks_mut::<8>().0 {
                s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); chunk.copy_from_slice(&s.to_le_bytes());
            }
            Bytes::from(v)
        }; for batch in 0u64..16 {
            let mut muts = Vec::with_capacity(64); for j in 0u64..64 {
                let id = (batch * 64 + j) as i64; muts.push(PercolatorMutation {
                    logical_key: encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)])), kind: MutationKind::Put(make_blob(id as u64 + 1)),
                });
            }
            let sts = (batch + 1) * 10; perc.commit_local(tid, sts, vec![(tbl, 0, muts)]).await.unwrap(); storage.flush_memtable().await.unwrap();
        }
        let swk = encode_mvcc_write_table_prefix(tid, tbl); let ewk = prefix_end(&swk).unwrap(); let vis = storage.visible_lsn(); let iters = 20usize;
        let t0 = Instant::now(); let mut total_rows = 0usize; for _ in 0..iters {
            let mut n = 0usize; storage.visit_raw_puts(&swk, &ewk, vis, &mut |_, _| { n += 1; Ok(true) }).await.unwrap(); total_rows += black_box(n);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64; assert_eq!(total_rows, iters * 1024);
        println!("[B1] 3-CF CF_WRITE scan (16x 8KiB SSTs):        {:9.2} us/scan", us);
    }
    // B2: PercolatorStorage::mvcc_get on 2 KiB inline rows
    {
        let storage = PrimaryStorage::open(StorageConfig {
            object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, memtable_size_bytes: 64 << 20,..StorageConfig::default()
        }).await.unwrap(); let perc = PercolatorStorage::new(storage.clone());
        let tid: TenantId = 1; let tbl: TableId = 500_002; let inline_val = Bytes::from(vec![b'A'; 2048]); let lks: Vec<Bytes> = (0i64..64)
            .map(|i| encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(i)]))).collect();
        let muts: Vec<PercolatorMutation> = lks.iter()
            .map(|lk| PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(inline_val.clone()) }).collect();
        perc.commit_local(tid, 10, vec![(tbl, 0, muts)]).await.unwrap(); let iters = 50_000usize; let t0 = Instant::now(); let mut bytes_sum = 0usize;
        for i in 0..iters { let v = perc.mvcc_get(tid, tbl, &lks[i & 63], 100).await.unwrap().unwrap(); bytes_sum += black_box(v.len()); }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64; assert_eq!(bytes_sum, iters * 2048);
        println!("[B2] Percolator mvcc_get (2KiB inline):         {:9.2} us/op", us);
    }
    // B3: PercolatorStorage::commit_local (100-key 1PC batch — isolates Percolator conflict/rollback/encode CPU)
    {
        let storage = PrimaryStorage::open(StorageConfig {
            object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 0, memtable_size_bytes: 64 << 20,..StorageConfig::default()
        }).await.unwrap(); let perc = PercolatorStorage::new(storage.clone()); let tid: TenantId = 1; let tbl: TableId = 500_003;
        let payload = encode_row_inline(&[Datum::Int64(1), Datum::Int64(100), Datum::String("hello".into())]); let iters = 100u64;
        let t0 = Instant::now(); for i in 0..iters {
            let muts: Vec<PercolatorMutation> = (0..100i64).map(|j| PercolatorMutation {
                    logical_key: encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(j)])), kind: MutationKind::Put(payload.clone()),
                }).collect();
            let sts = (i + 1) * 10; perc.commit_local(tid, sts, vec![(tbl, 0, muts)]).await.unwrap();
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64; println!("[B3] Percolator commit_local (100-key batch):   {:9.2} us/batch", us);
    }
    // Shared SqlEngine for B4, B5, B6, B7
    let (_storage, sql, tc) = new_sql_env().await;
    // B4: SQL WHERE arithmetic + COALESCE expression scan over 10,000 rows
    {
        sql.execute(&tc, qopts(), "CREATE TABLE expr_t (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, c BIGINT, d BIGINT, e BIGINT, f BIGINT, g BIGINT)", &[]).await
        .unwrap(); for chunk in 0..100 {
            let mut s = String::from("INSERT INTO expr_t VALUES "); for j in 0..100 {
                if j > 0 { s.push(','); }
                let id = chunk * 100 + j; let c_val = if id % 5 == 0 { "NULL".to_string() } else { (id % 10_000).to_string() };
                s.push_str(&format!("({id},{},{},{c_val},1,2,3,4)", id * 2, id % 3000));
            }
            sql.execute(&tc, qopts(), &s, &[]).await.unwrap();
        }
        let query = "SELECT COUNT(*) FROM expr_t WHERE (a + b * 2) > 15000 AND COALESCE(c, 0) < 5000"; let iters = 20usize;
        let t0 = Instant::now(); let mut last = Datum::Null;
        for _ in 0..iters { let out = sql.execute(&tc, qopts(), query, &[]).await.unwrap(); last = black_box(out.rows[0][0].clone()); }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64; println!("[B4] SQL WHERE arith+COALESCE (10K rows):       {:9.2} us/query (count={last:?})", us);
    }
    // B5: try_execute_stream over 6,000 wide 20-column rows
    {
        let mut cols = String::from("id BIGINT PRIMARY KEY"); for i in 1..20 { cols.push_str(&format!(", c{i} BIGINT")); }
        sql.execute(&tc, qopts(), &format!("CREATE TABLE wide_t ({cols})"), &[]).await.unwrap(); for chunk in 0..60 {
            let mut s = String::from("INSERT INTO wide_t VALUES "); for j in 0..100 {
                if j > 0 { s.push(','); }
                let id = chunk * 100 + j; s.push_str(&format!("({id}")); for c in 1..20 { s.push_str(&format!(",{}", id + c)); }
                s.push(')');
            }
            sql.execute(&tc, qopts(), &s, &[]).await.unwrap();
        }
        let query = "SELECT id, c1 FROM wide_t WHERE c2 > 500"; let iters = 10usize; let t0 = Instant::now(); let mut got = 0usize; for _ in 0..iters {
            let mut h = sql.try_execute_stream(&tc, &qopts(), query, &[]).await.unwrap().unwrap();
            let mut n = h.first_batch.take().map_or(0, |b| b.rows.len()); while let Some(batch) = h.rx.recv().await { n += batch.unwrap().rows.len(); }
            got = black_box(n);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64; assert_eq!(got, 5501);
        println!("[B5] stream_scan 6K x 20-col wide table:        {:9.2} us/stream (rows={got})", us);
    }
    // B6: Single-node SQL PK point UPDATE t SET v = v + 1 WHERE id = ?
    {
        sql.execute(&tc, qopts(), "CREATE TABLE pt_upd (id BIGINT PRIMARY KEY, v BIGINT, pad VARCHAR(64))", &[]).await.unwrap();
        for i in 0..100 { sql.execute(&tc, qopts(), &format!("INSERT INTO pt_upd VALUES ({i}, 0, 'payload-string-padding-0123456789')"), &[]).await.unwrap(); }
        let iters = 500usize; let t0 = Instant::now();
        for i in 0..iters { let id = Datum::Int64((i % 100) as i64); sql.execute(&tc, qopts(), "UPDATE pt_upd SET v = v + 1 WHERE id = ?", &[id]).await.unwrap(); }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64; println!("[B6] SQL PK point UPDATE (v=v+1 WHERE id=?):    {:9.2} us/op", us);
    }
    // B7: Batch multi-row INSERT with SQL DEFAULT expressions (500 rows)
    {
        sql.execute(
            &tc, qopts(),
            "CREATE TABLE ins_def (id BIGINT PRIMARY KEY, a BIGINT DEFAULT (10 + 20 * 3), b VARCHAR(32) DEFAULT 'standard_default_val', c BIGINT DEFAULT (100 - 5), d BIGINT DEFAULT 42)",
            &[],
        ).await.unwrap(); let iters = 10usize; let t0 = Instant::now(); for iter in 0..iters {
            let mut s = String::from("INSERT INTO ins_def (id) VALUES ");
            for j in 0..500 { if j > 0 { s.push(','); } let id = iter * 1000 + j; s.push_str(&format!("({id})")); }
            sql.execute(&tc, qopts(), &s, &[]).await.unwrap();
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64; println!("[B7] Multi-row INSERT 500 rows w/ DEFAULTs:     {:9.2} us/batch", us);
    }
    // B8: Wide 32-column distributed cell_execute_select_with_overlay + plan_distributed_sql
    {
        let cells = vec!["cell-1".to_string(), "cell-2".to_string()]; let mut cols = vec![make_col(1, "id", DataType::BigInt)];
        for c in 2..=32u16 { cols.push(make_col(c, &format!("c{c}"), DataType::BigInt)); }
        let schema = TableSchema {
            default_collation: Collation::Utf8mb4Bin, table_id: 700_001, db_id: 1, name: "wide_dist".into(),
            columns: cols, primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![],
            foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false, next_col_id: 33, next_index_id: 1,
            blob_inline_threshold_bytes: 256, partition: Some(PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 4, &cells).unwrap()),
            schema_version: 1, partition_group: None,
        }; let store = MemoryGlobalCatalog::new(); store.upsert_table(GlobalTableMeta {
                tenant_id: 1, tenant_slug: "default".into(), db_name: "default".into(), db_id: 1,
                schema: schema.clone(), schema_version: 1, partition_epoch: 1, updated_at_ms: 0, state: Default::default(), index_states: Default::default(),
            }).await.unwrap();
        let cat = GlobalCatalogCache::new(store); cat.refresh().await.unwrap(); let storage: Arc<dyn StorageEngine> = PrimaryStorage::open(StorageConfig {
            object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, memtable_size_bytes: 64 << 20,..StorageConfig::default()
        }).await.unwrap(); let perc = PercolatorStorage::new(storage.clone());
        let mut row = Vec::with_capacity(32); row.push(Datum::Int64(42)); for c in 2..=32i64 { row.push(Datum::Int64(c * 100)); }
        let raw_row = encode_row_inline(&row); let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(42)]));
        perc.commit_local(1, 10, vec![(700_001, 0, vec![PercolatorMutation { logical_key: lk.clone(), kind: MutationKind::Put(raw_row) }])]).await.unwrap();
        // B8a: plan_batch (BEFORE unguarded parse_mysql_sql vs AFTER classify_sql == UseDatabase guard)
        let sql_str = "SELECT id, c2 FROM wide_dist WHERE id = ?"; let p = [Datum::Int64(42)]; let plan_iters = 20_000usize; let t0 = Instant::now();
        for _ in 0..plan_iters {
            let plan = plan_distributed_sql("default", "default", sql_str, &p, &cat).unwrap(); black_box(&plan);
            let parsed = parse_mysql_sql(sql_str).unwrap(); black_box(&parsed);
        }
        let us_plan_before = t0.elapsed().as_secs_f64() * 1e6 / plan_iters as f64; let t0a = Instant::now(); for _ in 0..plan_iters {
            let plan = plan_distributed_sql("default", "default", sql_str, &p, &cat).unwrap(); if plan.is_none() && simpledb_sql::parser::classify_sql(sql_str)
                    == simpledb_sql::parser::StatementKind::UseDatabase
            { let parsed = parse_mysql_sql(sql_str).unwrap(); black_box(&parsed); }
            black_box(&plan);
        }
        let us_plan_after = t0a.elapsed().as_secs_f64() * 1e6 / plan_iters as f64;
        println!("[B8a] plan_batch: BEFORE={:6.2} us | AFTER={:6.3} us | speedup={:6.1}x", us_plan_before, us_plan_after, us_plan_before / us_plan_after.max(1e-9));
        // B8b: cell_execute_select_with_overlay on 32-col wide row (projecting 2 cols)
        let sel_iters = 20_000usize; let empty_ov = HashMap::new(); let t1 = Instant::now(); for _ in 0..sel_iters {
            let out = cell_execute_select_with_overlay(&storage, &schema, 1, sql_str, &p, 100, &empty_ov).await
            .unwrap(); black_box((out.columns.len(), out.rows.len()));
        }
        let us_sel = t1.elapsed().as_secs_f64() * 1e6 / sel_iters as f64; println!("[B8b] dist_cell point SELECT (32-col -> 2-col): {:9.2} us/op", us_sel);
        // B9: MvccWrite zero-copy decode_bytes vs legacy bincode::deserialize (2 KiB inline payload)
        {
            use simpledb_storage::{MvccWrite, MvccWriteKind};
            let w = MvccWrite { start_ts: 123456, kind: MvccWriteKind::PutInline(Bytes::from(vec![b'Q'; 2048])), has_overlapped_rollback: false };
            let encoded = w.encode().unwrap();
            // Verify byte-for-byte wire compatibility with bincode
            assert_eq!(encoded.as_ref(), bincode::serialize(&w).unwrap().as_slice()); let iters = 200_000usize;
            let tb = Instant::now(); for _ in 0..iters { let d: MvccWrite = bincode::deserialize(&encoded).unwrap(); black_box(d.start_ts); }
            let b_ns = tb.elapsed().as_secs_f64() * 1e9 / iters as f64; let ta = Instant::now();
            for _ in 0..iters { let d = MvccWrite::decode_bytes(&encoded).unwrap(); black_box(d.start_ts); }
            let a_ns = ta.elapsed().as_secs_f64() * 1e9 / iters as f64;
            println!("[B9] MvccWrite decode 2KiB: BEFORE={:6.1} ns | AFTER={:5.1} ns | speedup={:6.1}x", b_ns, a_ns, b_ns / a_ns.max(1e-9));
        }
        // B10: D4 min_active_tx_ts under 2,000 concurrent active transactions
        // (BEFORE O(N) full-map scan vs AFTER O(1) BTreeMap multiset min lookup)
        {
            use std::collections::BTreeMap;
            let mut map: HashMap<u64, u64> = HashMap::with_capacity(2_000); let mut btm: BTreeMap<u64, usize> = BTreeMap::new();
            for i in 1u64..=2_000 { map.insert(i * 2, i * 2); *btm.entry(i * 2).or_insert(0) += 1; }
            let btm_lock = std::sync::Mutex::new(btm); let iters = 10_000usize;
            let tb = Instant::now(); for _ in 0..iters { let m = map.values().copied().min().unwrap_or(0); black_box(m); }
            let b_us = tb.elapsed().as_secs_f64() * 1e6 / iters as f64; let ta = Instant::now();
            for _ in 0..iters { let m = btm_lock.lock().unwrap().keys().next().copied().unwrap_or(0); black_box(m); }
            let a_us = ta.elapsed().as_secs_f64() * 1e6 / iters as f64;
            println!("[B10] min_active_tx_ts (2K txns): BEFORE={:6.2} us | AFTER={:6.4} us | speedup={:6.1}x", b_us, a_us, b_us / a_us.max(1e-9));
        }
        // B11: D1 resolve_tbl physical TableSchema cache vs legacy Arc::make_mut deep-clone (32 cols)
        {
            let shared = Arc::new(schema.clone());
            let _hold = shared.clone(); // strong_count == 2, matching CatalogManager cache
            let iters = 100_000usize; let tb = Instant::now();
            for _ in 0..iters { let mut s = shared.clone(); Arc::make_mut(&mut s).table_id = 700_001; black_box(s.table_id); }
            type PhysMap = HashMap<(u64, u32, u64, u64, u32), Arc<TableSchema>>;
            let b_ns = tb.elapsed().as_secs_f64() * 1e9 / iters as f64; let cache: std::sync::RwLock<PhysMap> = std::sync::RwLock::new(HashMap::new());
            let k = (1u64, 700_001u32, 1u64, 1u64, 700_001u32); cache.write().unwrap().insert(k, shared.clone());
            let ta = Instant::now(); for _ in 0..iters { let s = cache.read().unwrap().get(&k).unwrap().clone(); black_box(s.table_id); }
            let a_ns = ta.elapsed().as_secs_f64() * 1e9 / iters as f64;
            println!("[B11] resolve_tbl (32-col schema): BEFORE={:6.1} ns | AFTER={:5.1} ns | speedup={:6.1}x", b_ns, a_ns, b_ns / a_ns.max(1e-9));
        }
        // B12: D5 is_safe_proxy_path fast ASCII route vs legacy Url::parse
        {
            let paths = ["/v1/query", "/v1/tx/batch", "/v1/tx/begin", "/v1/tx/commit"]; let iters = 200_000usize; let tb = Instant::now(); for i in 0..iters {
                let pq = paths[i & 3]; let ok = reqwest::Url::parse(&format!("http://simpledb.invalid{pq}"))
                    .is_ok_and(|u| u.host_str() == Some("simpledb.invalid") && u.path() == pq);
                black_box(ok);
            }
            let b_ns = tb.elapsed().as_secs_f64() * 1e9 / iters as f64; let ta = Instant::now();
            for i in 0..iters { let ok = simpledb_router::proxy::is_safe_proxy_path(black_box(paths[i & 3])); black_box(ok); }
            let a_ns = ta.elapsed().as_secs_f64() * 1e9 / iters as f64;
            println!("[B12] is_safe_proxy_path: BEFORE={:6.1} ns | AFTER={:5.1} ns | speedup={:6.1}x", b_ns, a_ns, b_ns / a_ns.max(1e-9));
        }
    }
    println!("================================================================================\n");
}
