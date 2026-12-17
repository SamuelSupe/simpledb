//! Phase 1 architecture verification suite:
//! - 1.1: F1 table-level online DDL state machine, SchemaLeaseTracker, and incremental GlobalCatalogCache deltas.
//! - 1.2: AuthDecisionCache + HMAC-SHA256 SignedTenantContext propagation (zero double-auth + instant revocation).
//! - 1.3: Multiplexed `tonic` gRPC on existing `--listen` HTTP/2 port (`DistDataService::{Unary,ScanStream,LoadStream}`,
//!   `TsoService::StreamTso`, `ReplicationService::SubscribeWal` binary stream + piggybacked `SafeTs`).
//! - 1.4: True backpressured `/v1/query/stream` with zero-copy `BytesMut` NDJSON and parity with `/v1/query`.
use serde_json::{Value, json};
use simpledb_catalog::{
    ColumnDef, GlobalCatalogCache, GlobalTableMeta, HashAlgo, MemoryGlobalCatalog, PartitionSpec,
    SchemaLeaseTracker, SchemaState, TableDdlJob, TableDdlKind, TableRouteMeta, TableSchema,
};
use simpledb_common::config::{AuthConfig, DistributedConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Collation, DataType, Datum};
use simpledb_proto::replication_service_client::ReplicationServiceClient;
use simpledb_proto::tso_service_client::TsoServiceClient;
use simpledb_proto::{ReplSubscribeReq, TsoBatchReq, attach_internal_token, connect_channel, tso_batch_req};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_server::{start_primary_node, start_replica_node};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
fn local_storage(root: &std::path::Path) -> StorageConfig {
    StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: root.to_string_lossy().into() }, group_commit_interval_ms: 2,..StorageConfig::default() }
}

#[tokio::test]
async fn phase1_incremental_catalog_cache_and_f1_ddl_state_machine() {
    let store = MemoryGlobalCatalog::new(); let cache = GlobalCatalogCache::new(store);
    let tracker = SchemaLeaseTracker::new("router-phase1", Duration::from_secs(15)); assert!(!tracker.is_lease_valid());
    let spec_v1 = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 2, &["c1".into()]).unwrap(); let schema = TableSchema {
        default_collation: Collation::Utf8mb4Bin, table_id: (1 << 31) | 42, db_id: 1, name: "orders".into(), columns: vec![ColumnDef {
            col_id: 1, name: "id".into(), data_type: DataType::BigInt, declared_type: None,
            nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: false, generated: None, collation: Collation::Utf8mb4Bin, comment: None,
        }], primary_key: vec!["id".into()], has_implicit_rowid: false, indexes: vec![],
        foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false,
        next_col_id: 2, next_index_id: 1, blob_inline_threshold_bytes: 4096, partition: Some(spec_v1), schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
    };
    // Incremental PUT (O(1) single-table Watch delta).
    let meta = GlobalTableMeta {
        tenant_slug: "acme".into(), tenant_id: 1, db_name: "default".into(), db_id: 1,
        schema: schema.clone(), schema_version: 5, partition_epoch: 1, updated_at_ms: 100, state: SchemaState::Public, index_states: Default::default(),
    }; cache.apply_incremental_put(meta); tracker.record_sync(cache.cached_version()); assert!(tracker.is_lease_valid());
    assert_eq!(cache.cached_version(), 5); assert!(cache.get_cached("acme", "default", "orders").is_some());
    // Metadata split: dynamic route update updates partition_epoch without transferring column schema.
    let mut spec_v2 = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 2, &["c1".into(), "c2".into()]).unwrap();
    spec_v2.epoch = 2; let route = TableRouteMeta {
        table_id: schema.table_id, tenant_slug: "acme".into(), db_name: "default".into(), table_name: "orders".into(),
        partition_epoch: 2, schema_version: 6, partition: Some(spec_v2), updated_at_ms: 200,
    }; assert!(cache.apply_route_update(route));
    assert_eq!(cache.cached_version(), 6); assert_eq!(cache.get_cached("acme", "default", "orders").unwrap().partition_epoch, 2);
    // Table-level F1 DDL job tracking on tracker does not interfere with unrelated tables.
    let mut job = TableDdlJob {
        job_id: 77, tenant_slug: "acme".into(), db_name: "default".into(), table_name: "orders".into(),
        table_id: schema.table_id, physical_id: 0, action: TableDdlKind::AddGlobalIndex { index_name: "idx_ts".into() }, state: SchemaState::Absent, schema_version: 6,
        target_cells: vec!["c1".into(), "c2".into()], owner_node: "router-phase1".into(), updated_at_ms: 200,
    }; job.advance_state(SchemaState::DeleteOnly, 7).unwrap(); tracker.set_table_job(job.clone()); assert_eq!(tracker.active_job_count(), 1);
    assert!(tracker.active_table_job("acme", "default", "orders").is_some()); assert!(tracker.active_table_job("acme", "default", "other").is_none());
    tracker.remove_table_job("acme", "default", "orders"); assert_eq!(tracker.active_job_count(), 0);
    // Incremental DELETE via etcd key suffix.
    assert!(cache.apply_incremental_delete_suffix("acme/default/orders")); assert!(cache.get_cached("acme", "default", "orders").is_none());
}

#[tokio::test]
async fn phase1_multiplexed_grpc_services_streaming_join_wal_and_true_query_stream() {
    let dir1 = tempfile::tempdir().unwrap(); let dir2 = tempfile::tempdir().unwrap(); let token = "phase1-internal-secret".to_string();
    let auth = AuthConfig { auth_enabled: true, admin_token: Some(token.clone()) };
    let c1_primary = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-1", local_storage(dir1.path()), TxnConfig::default(), auth.clone()).await
    .unwrap(); let c1_replica = start_replica_node(
        "127.0.0.1:0".parse().unwrap(), "cell-1", local_storage(dir1.path()), TxnConfig::default(), auth.clone(), Some(c1_primary.url()),
    ).await.unwrap(); let c2_primary = start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-2", local_storage(dir2.path()), TxnConfig::default(), auth.clone())
    .await.unwrap(); let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), c1_primary.url(), vec![c1_replica.url()], RouterOptions {
            admin_token: Some(token.clone()), auth_enabled: true, default_cell_id: Some("cell-1".into()),
            distributed: Some(DistributedConfig { enabled: true, internal_auth_token: Some(token.clone()),..DistributedConfig::default() }),
            ..RouterOptions::default()
        },
    ).await.unwrap(); router.state.directory.upsert_cell("cell-2".into(), c2_primary.url(), vec![]); let http = reqwest::Client::new();
    // Create a tenant + API key on both Cells (and exercise Router AuthDecisionCache + SignedTenantContext).
    let mut tenant_key = String::new(); let mut tenant_key_id = String::new(); for (idx, cell_url) in [c1_primary.url(), c2_primary.url()].iter().enumerate() {
        let r = http.post(format!("{cell_url}/v1/admin/tenants")).bearer_auth(&token).json(&json!({ "slug": "default" })).send().await.unwrap();
        let _ = r.bytes().await; if idx == 0 {
            let kr = http.post(format!("{cell_url}/v1/admin/tenants/default/keys")).bearer_auth(&token).json(&json!({ "role": "read_write" })).send().await.unwrap();
            assert!(kr.status().is_success(), "key create status {}", kr.status()); let kv: Value = kr.json().await.unwrap();
            tenant_key = kv["api_key"].as_str().unwrap().to_owned(); tenant_key_id = kv["key_id"].as_str().unwrap().to_owned();
        }
    }
    // 1. Test multiplexed `TsoService::StreamTso` bidirectional gRPC stream on Router's HTTP/2 port!
    {
        let ch = connect_channel(&router.url(), None).await.unwrap(); let mut tso_cli = TsoServiceClient::new(ch);
        let (tx, rx) = mpsc::channel(8); let mut req = tonic::Request::new(ReceiverStream::new(rx));
        attach_internal_token(&mut req, Some(&token)); let mut stream = tso_cli.stream_tso(req).await.unwrap().into_inner();
        tx.send(TsoBatchReq { req_id: 1, op: Some(tso_batch_req::Op::AllocCount(8)) }).await.unwrap(); let r1 = stream.message().await.unwrap().unwrap();
        assert_eq!(r1.req_id, 1); assert!(r1.error.is_empty()); assert_eq!(r1.count, 8); assert!(r1.ts > 0);
        tx.send(TsoBatchReq { req_id: 2, op: Some(tso_batch_req::Op::AdvanceMinTs(r1.ts + 100)) }).await.unwrap(); let r2 = stream.message().await.unwrap().unwrap();
        assert_eq!(r2.req_id, 2); assert!(r2.error.is_empty()); drop(tx);
    }
    // 2. Test multiplexed `ReplicationService::SubscribeWal` binary stream directly on Primary!
    let repl_ch = connect_channel(&c1_primary.url(), None).await.unwrap(); let mut repl_cli = ReplicationServiceClient::new(repl_ch);
    let mut repl_req = tonic::Request::new(ReplSubscribeReq { from_wal_seq: 0, from_lsn: 0 }); attach_internal_token(&mut repl_req, Some(&token));
    let mut repl_stream = repl_cli.subscribe_wal(repl_req).await.unwrap().into_inner();
    // 3. Run distributed DDL + multi-Cell INSERT + concurrent ScanStream shuffle JOIN over gRPC!
    let exec_sql = |sql: &str| {
        let http = http.clone(); let url = format!("{}/v1/query", router.url()); let key = tenant_key.clone(); let sql = sql.to_owned(); async move {
            let r = http.post(&url).bearer_auth(&key).json(&json!({ "sql": sql })).send().await.unwrap();
            let st = r.status(); let body: Value = r.json().await.unwrap(); assert_eq!(st, 200, "SQL `{sql}` failed: {body}"); body
        }
    }; exec_sql("CREATE TABLE p1_left (id BIGINT PRIMARY KEY, k BIGINT) PARTITION BY HASH(id) PARTITIONS 4").await;
    exec_sql("CREATE TABLE p1_right (id BIGINT PRIMARY KEY, k BIGINT, v VARCHAR(32)) PARTITION BY HASH(id) PARTITIONS 4").await;
    exec_sql("INSERT INTO p1_left VALUES (1,10),(2,20),(3,30),(4,40),(5,10)").await;
    exec_sql("INSERT INTO p1_right VALUES (101,10,'a'),(102,20,'b'),(103,30,'c')").await;
    // Create a global index to exercise streaming `DistDataService::LoadStream` generation backfill!
    exec_sql("CREATE GLOBAL INDEX idx_p1_k ON p1_left (k)").await;
    let join_res = exec_sql("SELECT l.id, r.v FROM p1_left l JOIN p1_right r ON l.k = r.k ORDER BY l.id").await;
    assert_eq!(join_res["rows"], json!([[1, "a"], [2, "b"], [3, "c"], [5, "a"]]));
    // Verify gRPC Unary + ScanStream + LoadStream + AuthDecisionCache hit metrics on Router!
    let metrics = http.get(format!("{}/v1/metrics", router.url())).send().await.unwrap().text().await.unwrap();
    let metric_val = |name: &str| -> u64 { metrics.lines().find_map(|l| l.strip_prefix(name)?.trim().parse().ok()).unwrap_or(0) };
    assert!(metric_val("simpledb_dist_grpc_unary_total") > 0, "expected gRPC Unary RPCs > 0 in metrics:\n{metrics}");
    assert!(metric_val("simpledb_dist_grpc_scan_stream_total") > 0, "expected gRPC ScanStream RPCs > 0 in metrics:\n{metrics}");
    assert!(metric_val("simpledb_dist_grpc_load_stream_total") > 0, "expected gRPC LoadStream RPCs > 0 in metrics:\n{metrics}");
    assert!(metric_val("simpledb_dist_auth_cache_hits_total") > 0, "expected AuthDecisionCache hits > 0 in metrics:\n{metrics}");
    // 4. Verify `ReplicationService::SubscribeWal` received live binary WAL payload frames (zero Base64)!
    let mut saw_binary_wal = false; let deadline = tokio::time::Instant::now() + Duration::from_secs(5); while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now()); match tokio::time::timeout(remaining, repl_stream.message()).await {
            Ok(Ok(Some(f))) if f.wal_seq > 0 && !f.wal_bytes.is_empty() => { saw_binary_wal = true; break; }
            Ok(Ok(Some(_))) => continue, other => panic!("unexpected ReplicationService::SubscribeWal result: {other:?}"),
        }
    }
    assert!(saw_binary_wal, "expected live binary WAL payload frame over gRPC"); drop(repl_stream);
    // 5. Test true streaming `/v1/query/stream` (200 rows > STREAM_BATCH_ROWS=64, WHERE, OFFSET, LIMIT, and pre-flight 400 error)!
    exec_sql("CREATE TABLE p1_stream_local (id BIGINT PRIMARY KEY, grp BIGINT, txt VARCHAR(64))").await; let vals = (1..=200i64)
        .map(|i| format!("({i}, {}, 'row-{i}')", i % 5)).collect::<Vec<_>>().join(",");
    exec_sql(&format!("INSERT INTO p1_stream_local VALUES {vals}")).await;
    // Stream with WHERE + projection + OFFSET + LIMIT -> must match `/v1/query` exactly!
    let stream_sql = "SELECT id, txt FROM p1_stream_local WHERE grp = 2 LIMIT 25 OFFSET 5"; let regular = exec_sql(stream_sql).await;
    let s_resp = http.post(format!("{}/v1/query/stream", router.url())).bearer_auth(&tenant_key).json(&json!({ "sql": stream_sql })).send().await.unwrap();
    assert_eq!(s_resp.status(), 200); let ndjson = s_resp.text().await.unwrap();
    let mut lines = ndjson.lines(); let hdr: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(hdr["columns"].as_array().unwrap().len(), 2); let streamed_rows: Vec<Value> = lines
        .filter(|l| !l.trim().is_empty()).map(|l| serde_json::from_str(l).unwrap()).collect();
    assert_eq!(streamed_rows.len(), 25); assert_eq!(Value::Array(streamed_rows), regular["rows"]);
    // Invalid column reference on `/v1/query/stream` MUST return 400 before emitting HTTP 200!
    let bad_stream = http.post(format!("{}/v1/query/stream", router.url()))
        .bearer_auth(&tenant_key).json(&json!({ "sql": "SELECT missing_col FROM p1_stream_local" })).send().await.unwrap();
    assert_eq!(bad_stream.status(), 400);
    // 6. Verify `c1_replica` synced all 200 rows from `c1_primary` via binary gRPC `SubscribeWal`!
    let mut synced = false; for _ in 0..50 {
        let rr = http.post(format!("{}/v1/query", c1_replica.url())).bearer_auth(&tenant_key).json(&json!({ "sql": "SELECT COUNT(*) FROM p1_stream_local" }))
            .send().await.unwrap();
        if rr.status() == 200 { let v: Value = rr.json().await.unwrap(); if v["rows"] == json!([[200]]) { synced = true; break; } }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(synced, "c1_replica did not replicate 200 rows over gRPC SubscribeWal");
    // 7. Verify instant AuthDecisionCache + SignedTenantContext invalidation on API key revocation!
    let rev = http.delete(format!("{}/v1/admin/tenants/default/keys/{tenant_key_id}", router.url())).bearer_auth(&token).send().await.unwrap();
    assert!(rev.status().is_success(), "revoke failed: {}", rev.status()); let after_rev = http.post(format!("{}/v1/query", router.url())).bearer_auth(&tenant_key)
        .json(&json!({ "sql": "SELECT 1" })).send().await.unwrap();
    assert_eq!(after_rev.status(), 401, "revoked API key must be rejected immediately despite AuthDecisionCache");
    // Suppress unused Datum import warning while keeping test self-contained.
    let _ = Datum::Null; router.shutdown().await; c1_replica.shutdown().await; c1_primary.shutdown().await; c2_primary.shutdown().await;
}
